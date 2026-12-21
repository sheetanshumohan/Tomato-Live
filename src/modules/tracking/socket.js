const { Server } = require('socket.io');
const { verifyToken } = require('../../utils/jwt');
const { getOutstandingOffersForSync } = require('../riders/riders.service');
const trackingService = require('./tracking.service');

let ioInstance = null;
const roomUnsubscribers = new Map();
const roomPending = new Map();

const riderOfferUnsubscribers = new Map();
const riderOfferPending = new Map();

async function ensureRoomRedisSubscription(orderId) {
  if (roomUnsubscribers.has(orderId)) return;
  if (roomPending.has(orderId)) {
    await roomPending.get(orderId);
    return;
  }

  const promise = (async () => {
    const unsubscribe = await trackingService.subscribeToOrderTracking(orderId, (event) => {
      if (ioInstance) {
        ioInstance.to(`order:${orderId}`).emit('order:tracking', event);
      }
    });
    roomUnsubscribers.set(orderId, unsubscribe);
  })();

  roomPending.set(orderId, promise);
  try {
    await promise;
  } finally {
    roomPending.delete(orderId);
  }
}

async function cleanupRoomRedisSubscriptionIfEmpty(orderId) {
  if (!ioInstance) return;
  if (roomPending.has(orderId)) {
    await roomPending.get(orderId).catch(() => {});
  }
  const room = ioInstance.sockets.adapter.rooms.get(`order:${orderId}`);
  if (!room || room.size === 0) {
    const unsub = roomUnsubscribers.get(orderId);
    if (unsub) {
      roomUnsubscribers.delete(orderId);
      await unsub();
    }
  }
}

async function ensureRiderOfferSubscription(riderId) {
  if (riderOfferUnsubscribers.has(riderId)) return;
  if (riderOfferPending.has(riderId)) {
    await riderOfferPending.get(riderId);
    return;
  }

  const promise = (async () => {
    const unsubscribe = await trackingService.subscribeToRiderOffers(riderId, (event) => {
      if (ioInstance) {
        ioInstance.to(`rider:${riderId}`).emit('offer:created', event);
      }
    });
    riderOfferUnsubscribers.set(riderId, unsubscribe);
  })();

  riderOfferPending.set(riderId, promise);
  try {
    await promise;
  } finally {
    riderOfferPending.delete(riderId);
  }
}

async function cleanupRiderOfferSubscriptionIfEmpty(riderId) {
  if (!ioInstance) return;
  if (riderOfferPending.has(riderId)) {
    await riderOfferPending.get(riderId).catch(() => {});
  }
  const room = ioInstance.sockets.adapter.rooms.get(`rider:${riderId}`);
  if (!room || room.size === 0) {
    const unsub = riderOfferUnsubscribers.get(riderId);
    if (unsub) {
      riderOfferUnsubscribers.delete(riderId);
      await unsub();
    }
  }
}

function initSocketIO(httpServer) {
  const io = new Server(httpServer, {
    cors: {
      origin: '*',
      methods: ['GET', 'POST'],
    },
  });

  ioInstance = io;

  io.use((socket, next) => {
    try {
      let token = socket.handshake.auth && socket.handshake.auth.token;
      if (!token && socket.handshake.headers && socket.handshake.headers.authorization) {
        const authHeader = socket.handshake.headers.authorization;
        if (authHeader.startsWith('Bearer ')) {
          token = authHeader.slice(7).trim();
        }
      }

      if (!token) {
        return next(new Error('UNAUTHORIZED'));
      }

      const decoded = verifyToken(token);
      socket.user = {
        id: decoded.sub || decoded.id,
        role: decoded.role,
        email: decoded.email,
      };
      return next();
    } catch {
      return next(new Error('INVALID_TOKEN'));
    }
  });

  io.on('connection', (socket) => {
    const subscribedOrders = new Set();

    socket.on('order:subscribe', async (payload, ack) => {
      let initUnsubscribe = null;
      try {
        const orderId = payload && typeof payload.orderId === 'string' ? payload.orderId.trim() : '';
        if (!orderId) {
          const err = { ok: false, error: { code: 'VALIDATION_ERROR', message: 'orderId is required' } };
          if (typeof ack === 'function') ack(err);
          else socket.emit('order:error', err.error);
          return;
        }

        // 1. Verify permission before subscribing to Redis
        await trackingService.assertOrderTrackingAccess(orderId, socket.user);

        // 2. Establish temporary buffered Redis subscription BEFORE snapshot retrieval
        const buffer = [];
        initUnsubscribe = await trackingService.subscribeToOrderTracking(orderId, (event) => {
          buffer.push(event);
        });

        if (socket.disconnected) {
          return;
        }

        // 3. Retrieve snapshot while incoming events are safely buffered
        const snapshot = await trackingService.getInitialTrackingSnapshot(orderId, socket.user);

        if (socket.disconnected) {
          return;
        }

        // 4. Join room & ensure shared room subscription before releasing init buffer
        await ensureRoomRedisSubscription(orderId);
        socket.join(`order:${orderId}`);
        subscribedOrders.add(orderId);

        // 5. Detach init buffer listener, emit snapshot first, then flush buffered events
        await initUnsubscribe();
        initUnsubscribe = null;

        socket.emit('order:snapshot', snapshot);
        if (typeof ack === 'function') {
          ack({ ok: true, snapshot });
        }

        for (const bufferedEvent of buffer) {
          socket.emit('order:tracking', bufferedEvent);
        }
      } catch (err) {
        const errPayload = {
          ok: false,
          error: {
            code: err.code || 'SUBSCRIPTION_ERROR',
            message: err.message || 'Failed to subscribe to order',
          },
        };
        if (typeof ack === 'function') ack(errPayload);
        else socket.emit('order:error', errPayload.error);
      } finally {
        if (initUnsubscribe) {
          await initUnsubscribe().catch(() => {});
        }
      }
    });

    socket.on('order:unsubscribe', async (payload, ack) => {
      const orderId = payload && typeof payload.orderId === 'string' ? payload.orderId.trim() : '';
      if (orderId) {
        socket.leave(`order:${orderId}`);
        subscribedOrders.delete(orderId);
        await cleanupRoomRedisSubscriptionIfEmpty(orderId);
      }
      if (typeof ack === 'function') ack({ ok: true });
    });

    socket.on('disconnect', async () => {
      for (const orderId of subscribedOrders) {
        await cleanupRoomRedisSubscriptionIfEmpty(orderId);
      }
      subscribedOrders.clear();

      if (socket.user.role === 'rider') {
        await cleanupRiderOfferSubscriptionIfEmpty(socket.user.id);
      }
    });

    // Rider live offer bridge + reconnect synchronization
    if (socket.user.role === 'rider') {
      const riderId = socket.user.id;
      socket.join(`rider:${riderId}`);

      ensureRiderOfferSubscription(riderId)
        .then(async () => {
          if (socket.disconnected) {
            await cleanupRiderOfferSubscriptionIfEmpty(riderId);
          }
        })
        .catch(() => {});

      getOutstandingOffersForSync(riderId)
        .then((offers) => {
          if (!socket.disconnected) {
            socket.emit('offers:sync', { offers });
          }
        })
        .catch(() => {
          if (!socket.disconnected) {
            socket.emit('offers:sync', { offers: [] });
          }
        });
    }
  });

  return io;
}

async function closeSocketIO() {
  for (const unsub of roomUnsubscribers.values()) {
    await unsub();
  }
  roomUnsubscribers.clear();
  roomPending.clear();

  for (const unsub of riderOfferUnsubscribers.values()) {
    await unsub();
  }
  riderOfferUnsubscribers.clear();
  riderOfferPending.clear();

  if (ioInstance) {
    await new Promise((resolve) => ioInstance.close(resolve));
    ioInstance = null;
  }
}

module.exports = {
  initSocketIO,
  closeSocketIO,
};
