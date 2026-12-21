const crypto = require('crypto');
const env = require('../../config/env');
const { getRedisClient, createRedisClient } = require('../../config/redis');
const { Order } = require('../../models/Order');
const { AppError } = require('../../middleware/errorHandler');
const etaService = require('./eta.service');

const TRACKING_CHANNEL_PREFIX = 'tracking:order:';
const RIDER_OFFER_CHANNEL_PREFIX = 'rider:offers:';
const SSE_TICKET_PREFIX = 'sse:ticket:';

let subscriberClient = null;
const channelListeners = new Map();

function getOrderTrackingChannel(orderId) {
  return `${TRACKING_CHANNEL_PREFIX}${orderId}`;
}

function getRiderOfferChannel(riderId) {
  return `${RIDER_OFFER_CHANNEL_PREFIX}${riderId}`;
}

function getSubscriberClient() {
  if (!subscriberClient) {
    subscriberClient = createRedisClient();
    subscriberClient.on('message', (channel, message) => {
      const listeners = channelListeners.get(channel);
      if (!listeners || listeners.size === 0) return;

      let parsed;
      try {
        parsed = JSON.parse(message);
      } catch {
        return;
      }

      for (const listener of listeners) {
        try {
          listener(parsed);
        } catch (err) {
          if (env.NODE_ENV !== 'test') {
            console.error('[Tracking] Listener error:', err.message);
          }
        }
      }
    });
  }
  return subscriberClient;
}

async function publishTrackingEvent(orderId, eventPayload, options = {}) {
  try {
    const redis = getRedisClient();
    const channel = getOrderTrackingChannel(orderId);
    const payload = {
      ...eventPayload,
      order_id: orderId,
      timestamp: eventPayload.timestamp || new Date().toISOString(),
    };
    return await redis.publish(channel, JSON.stringify(payload));
  } catch (err) {
    if (options.throwOnError) {
      throw err;
    }
    if (env.NODE_ENV !== 'test') {
      console.error('[Tracking] Publish error:', err.message);
    }
    return 0;
  }
}

async function subscribeToChannel(channel, listener) {
  const sub = getSubscriberClient();

  let listeners = channelListeners.get(channel);
  const isFirst = !listeners || listeners.size === 0;
  if (!listeners) {
    listeners = new Set();
    channelListeners.set(channel, listeners);
  }
  listeners.add(listener);

  if (isFirst) {
    await sub.subscribe(channel);
  }

  let unsubscribed = false;
  return async () => {
    if (unsubscribed) return;
    unsubscribed = true;

    const current = channelListeners.get(channel);
    if (current) {
      current.delete(listener);
      if (current.size === 0) {
        channelListeners.delete(channel);
        try {
          await sub.unsubscribe(channel);
        } catch {
          // Ignore unsubscribe errors during shutdown
        }
      }
    }
  };
}

async function subscribeToOrderTracking(orderId, listener) {
  return subscribeToChannel(getOrderTrackingChannel(orderId), listener);
}

async function subscribeToRiderOffers(riderId, listener) {
  return subscribeToChannel(getRiderOfferChannel(riderId), listener);
}

async function closeTrackingSubscriber() {
  channelListeners.clear();
  if (subscriberClient) {
    await subscriberClient.quit();
    subscriberClient = null;
  }
}

function assertTrackingAccess(order, user) {
  if (user.role === 'admin') return;
  if (user.role === 'customer' && order.customerId === user.id) return;
  if (user.role === 'restaurant' && order.restaurantId === user.id) return;
  if (user.role === 'rider' && order.assignedRiderId === user.id) return;
  throw new AppError('You do not have permission to track this order', 403, 'FORBIDDEN');
}

async function assertOrderTrackingAccess(orderId, user) {
  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    throw new AppError('Order not found', 404, 'ORDER_NOT_FOUND');
  }
  assertTrackingAccess(order, user);
  return order;
}

async function getInitialTrackingSnapshot(orderId, user) {
  const order = await assertOrderTrackingAccess(orderId, user);

  const riderLoc = order.assignedRiderId
    ? await etaService.getRiderCurrentLocation(order.assignedRiderId)
    : { available: false, reason: 'RIDER_NOT_ASSIGNED' };

  const eta = await etaService.calculateOrderEta(order, riderLoc);

  return {
    type: 'TRACKING_SNAPSHOT',
    order_id: order.id,
    status: order.status,
    assigned_rider_id: order.assignedRiderId,
    rider_location: riderLoc.available ? riderLoc.location : null,
    eta,
    timestamp: new Date().toISOString(),
  };
}

async function createSseTicket(user, orderId) {
  const ticket = crypto.randomUUID();
  const redis = getRedisClient();
  await redis.set(
    `${SSE_TICKET_PREFIX}${ticket}`,
    JSON.stringify({ id: user.id, role: user.role, email: user.email, orderId }),
    'EX',
    env.SSE_TICKET_TTL_SECONDS
  );
  return ticket;
}

async function consumeSseTicket(ticket, expectedOrderId) {
  if (!ticket) return null;
  const redis = getRedisClient();
  const key = `${SSE_TICKET_PREFIX}${ticket}`;
  const raw = await redis.getdel(key);
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw);
    if (expectedOrderId && parsed.orderId !== expectedOrderId) {
      throw new AppError('SSE ticket is not valid for this order', 403, 'FORBIDDEN');
    }
    return parsed;
  } catch (err) {
    if (err instanceof AppError) throw err;
    return null;
  }
}

module.exports = {
  getOrderTrackingChannel,
  getRiderOfferChannel,
  publishTrackingEvent,
  subscribeToOrderTracking,
  subscribeToRiderOffers,
  closeTrackingSubscriber,
  assertTrackingAccess,
  assertOrderTrackingAccess,
  getInitialTrackingSnapshot,
  createSseTicket,
  consumeSseTicket,
  getActiveSubscriptionCount: () => {
    let count = 0;
    for (const ch of channelListeners.keys()) {
      if (ch.startsWith(TRACKING_CHANNEL_PREFIX)) count += 1;
    }
    return count;
  },
  getActiveRiderOfferSubscriptionCount: () => {
    let count = 0;
    for (const ch of channelListeners.keys()) {
      if (ch.startsWith(RIDER_OFFER_CHANNEL_PREFIX)) count += 1;
    }
    return count;
  },
};
