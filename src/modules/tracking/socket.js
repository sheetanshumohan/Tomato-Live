const { Server } = require('socket.io');
const env = require('../../config/env');
const { verifyToken } = require('../../utils/jwt');
const ridersService = require('../riders/riders.service');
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
      if (!ioInstance) return;
      const room = ioInstance.sockets.adapter.rooms.get(`rider:${riderId}`);
      if (!room) return;
      for (const socketId of room) {
        const target = ioInstance.sockets.sockets.get(socketId);
        // Only forward live events to sockets that have completed offers:sync
        if (target && target.data && target.data.riderSyncReady === true) {
          target.emit('offer:created', event);
        }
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

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function initializeRiderSocket(socket, options = {}) {
  const riderId = socket.user.id;
  const maxRetries = options.maxRetries ?? env.RIDER_SYNC_MAX_RETRIES;
  const retryDelayMs = options.retryDelayMs ?? env.RIDER_SYNC_RETRY_DELAY_MS;

  socket.data.riderSyncReady = false;

  // 2. Join the rider-specific room
  socket.join(`rider:${riderId}`);

  try {
    for (let attempt = 0; attempt <= maxRetries; attempt += 1) {
      if (socket.disconnected) {
        return;
      }

      let initOfferUnsub = null;
      let buffActive = true;
      const offerBuffer = [];

      try {
        // 3 & 4. Establish Redis offer subscription and buffer incoming offer events during init
        initOfferUnsub = await trackingService.subscribeToRiderOffers(riderId, (event) => {
          if (buffActive) {
            offerBuffer.push(event);
          }
        });

        await ensureRiderOfferSubscription(riderId);

        if (socket.disconnected) {
          return;
        }

        // 5. Query MongoDB for outstanding PENDING offers
        const offers = await ridersService.getOutstandingOffersForSync(riderId);

        if (socket.disconnected) {
          return;
        }

        // 6, 7, 8, 9. Synchronously emit offers:sync, deduplicate & flush buffer, enable live forwarding
        socket.emit('offers:sync', { offers });

        const seenOfferIds = new Set(offers.map((o) => o.offer_id));
        for (const bufferedOffer of offerBuffer) {
          if (bufferedOffer && bufferedOffer.offer_id && !seenOfferIds.has(bufferedOffer.offer_id)) {
            seenOfferIds.add(bufferedOffer.offer_id);
            socket.emit('offer:created', bufferedOffer);
          }
        }

        buffActive = false;
        socket.data.riderSyncReady = true;

        const unsub = initOfferUnsub;
        initOfferUnsub = null;
        if (unsub) {
          unsub().catch(() => {});
        }
        return;
      } catch {
        buffActive = false;
        socket.data.riderSyncReady = false;
        if (initOfferUnsub) {
          await initOfferUnsub().catch(() => {});
          initOfferUnsub = null;
        }
        if (attempt < maxRetries && !socket.disconnected) {
          const delay = retryDelayMs * Math.pow(2, attempt);
          await sleep(delay);
        }
      } finally {
        buffActive = false;
        if (initOfferUnsub) {
          await initOfferUnsub().catch(() => {});
        }
      }
    }

    // All retries exhausted: never emit empty offers:sync or set riderSyncReady=true
    if (!socket.disconnected) {
      socket.data.riderSyncReady = false;
      socket.emit('offers:sync:error', {
        code: 'RIDER_SYNC_FAILED',
        message: 'Unable to synchronize outstanding offers; please reconnect',
      });
      socket.disconnect(true);
    }
  } finally {
    if (socket.disconnected) {
      await cleanupRiderOfferSubscriptionIfEmpty(riderId);
    }
  }
}

function initSocketIO(httpServer) {
  const io = new Server(httpServer, {
    cors: {
      origin: env.SOCKET_ALLOWED_ORIGINS_LIST,
      methods: ['GET', 'POST'],
      credentials: true,
    },
    allowRequest: (req, callback) => {
      const origin = req.headers.origin;
      if (!origin || env.SOCKET_ALLOWED_ORIGINS_LIST.includes(origin)) {
        return callback(null, true);
      }
      return callback('Origin not allowed by CORS', false);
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
      let buffActive = true;
      const buffer = [];

      try {
        const orderId = payload && typeof payload.orderId === 'string' ? payload.orderId.trim() : '';
        if (!orderId) {
          const err = { ok: false, error: { code: 'VALIDATION_ERROR', message: 'orderId is required' } };
          if (typeof ack === 'function') ack(err);
          else socket.emit('order:error', err.error);
          return;
        }

        // 1. Verify access
        await trackingService.assertOrderTrackingAccess(orderId, socket.user);

        // 2. Establish temporary Redis subscription and buffer events
        initUnsubscribe = await trackingService.subscribeToOrderTracking(orderId, (event) => {
          if (buffActive) {
            buffer.push(event);
          }
        });

        if (socket.disconnected) {
          return;
        }

        // 3. Retrieve initial snapshot
        const snapshot = await trackingService.getInitialTrackingSnapshot(orderId, socket.user);

        if (socket.disconnected) {
          return;
        }

        // 4. Ensure shared room subscription is ready BEFORE synchronous handoff
        await ensureRoomRedisSubscription(orderId);

        if (socket.disconnected) {
          return;
        }

        // 5, 6, 7, 8. Synchronous handoff in a single event-loop turn (zero async gap):
        // Emit snapshot first -> flush buffer -> join room -> detach temporary listener
        socket.emit('order:snapshot', snapshot);
        if (typeof ack === 'function') {
          ack({ ok: true, snapshot });
        }

        for (const bufferedEvent of buffer) {
          socket.emit('order:tracking', bufferedEvent);
        }

        socket.join(`order:${orderId}`);
        subscribedOrders.add(orderId);

        buffActive = false;
        const unsub = initUnsubscribe;
        initUnsubscribe = null;
        if (unsub) {
          unsub().catch(() => {});
        }
      } catch (err) {
        buffActive = false;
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
        buffActive = false;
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

    if (socket.user.role === 'rider') {
      initializeRiderSocket(socket);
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
