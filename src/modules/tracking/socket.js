const { Server } = require('socket.io');
const { verifyToken } = require('../../utils/jwt');
const { getOutstandingOffersForSync } = require('../riders/riders.service');
const trackingService = require('./tracking.service');

let ioInstance = null;
const roomUnsubscribers = new Map();

async function ensureRoomRedisSubscription(orderId) {
  if (roomUnsubscribers.has(orderId)) return;

  const unsubscribe = await trackingService.subscribeToOrderTracking(orderId, (event) => {
    if (ioInstance) {
      ioInstance.to(`order:${orderId}`).emit('order:tracking', event);
    }
  });
  roomUnsubscribers.set(orderId, unsubscribe);
}

async function cleanupRoomRedisSubscriptionIfEmpty(orderId) {
  if (!ioInstance) return;
  const room = ioInstance.sockets.adapter.rooms.get(`order:${orderId}`);
  if (!room || room.size === 0) {
    const unsub = roomUnsubscribers.get(orderId);
    if (unsub) {
      roomUnsubscribers.delete(orderId);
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

  // JWT authentication middleware for every Socket.IO handshake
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

    // Register event listeners synchronously before any async work so early emits are never missed
    socket.on('order:subscribe', async (payload, ack) => {
      try {
        const orderId = payload && typeof payload.orderId === 'string' ? payload.orderId.trim() : '';
        if (!orderId) {
          const err = { ok: false, error: { code: 'VALIDATION_ERROR', message: 'orderId is required' } };
          if (typeof ack === 'function') ack(err);
          else socket.emit('order:error', err.error);
          return;
        }

        const snapshot = await trackingService.getInitialTrackingSnapshot(orderId, socket.user);
        await ensureRoomRedisSubscription(orderId);
        socket.join(`order:${orderId}`);
        subscribedOrders.add(orderId);

        socket.emit('order:snapshot', snapshot);
        if (typeof ack === 'function') {
          ack({ ok: true, snapshot });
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
    });

    // Rider reconnect synchronization: send authoritative outstanding PENDING offers
    if (socket.user.role === 'rider') {
      socket.join(`rider:${socket.user.id}`);
      getOutstandingOffersForSync(socket.user.id)
        .then((offers) => socket.emit('offers:sync', { offers }))
        .catch(() => socket.emit('offers:sync', { offers: [] }));
    }
  });

  return io;
}

async function closeSocketIO() {
  for (const unsub of roomUnsubscribers.values()) {
    await unsub();
  }
  roomUnsubscribers.clear();
  if (ioInstance) {
    await new Promise((resolve) => ioInstance.close(resolve));
    ioInstance = null;
  }
}

module.exports = {
  initSocketIO,
  closeSocketIO,
};
