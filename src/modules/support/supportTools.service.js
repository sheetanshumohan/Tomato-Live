const { Order } = require('../../models/Order');
const { Offer } = require('../../models/Offer');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { getRedisClient } = require('../../config/redis');
const etaService = require('../tracking/eta.service');

const RIDER_HEARTBEAT_PREFIX = 'rider:heartbeat:';

async function getOrderDetails(orderId) {
  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    return { found: false, orderId };
  }

  return {
    found: true,
    orderId: order.id,
    status: order.status,
    paymentStatus: order.paymentStatus,
    total: order.total,
    assignedRiderId: order.assignedRiderId || null,
    hasDeliveryLocation: etaService.hasValidCoords(order.deliveryLocation),
    createdAt: order.createdAt ? new Date(order.createdAt).toISOString() : null,
    updatedAt: order.updatedAt ? new Date(order.updatedAt).toISOString() : null,
  };
}

async function getRiderLocation(orderId) {
  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    return { found: false, orderId };
  }

  if (!order.assignedRiderId) {
    return {
      found: true,
      assigned: false,
      riderId: null,
      available: false,
      reason: 'RIDER_NOT_ASSIGNED',
      eta: await etaService.calculateOrderEta(order),
    };
  }

  const riderLoc = await etaService.getRiderCurrentLocation(order.assignedRiderId);
  const eta = await etaService.calculateOrderEta(order, riderLoc);

  let heartbeatTtlSeconds = null;
  try {
    const redis = getRedisClient();
    const ttl = await redis.ttl(`${RIDER_HEARTBEAT_PREFIX}${order.assignedRiderId}`);
    heartbeatTtlSeconds = ttl >= 0 ? ttl : null;
  } catch {
    heartbeatTtlSeconds = null;
  }

  return {
    found: true,
    assigned: true,
    riderId: order.assignedRiderId,
    available: riderLoc.available,
    reason: riderLoc.available ? null : riderLoc.reason,
    location: riderLoc.available ? riderLoc.location : null,
    heartbeatTtlSeconds,
    eta,
  };
}

async function getOrderTimeline(orderId) {
  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    return { found: false, orderId, events: [] };
  }

  const outboxEvents = await OutboxEvent.find({
    aggregateId: orderId,
    eventType: { $in: ['ORDER_STATUS_UPDATED', 'RIDER_ASSIGNED'] },
  })
    .sort({ createdAt: 1 })
    .lean();

  const events = [
    {
      type: 'ORDER_PLACED',
      status: 'PLACED',
      assignedRiderId: null,
      timestamp: order.createdAt ? new Date(order.createdAt).toISOString() : null,
    },
  ];

  for (const ev of outboxEvents) {
    const payload = ev.payload || {};
    events.push({
      type: ev.eventType,
      status: payload.status || null,
      assignedRiderId: payload.assigned_rider_id || null,
      timestamp: payload.timestamp || (ev.createdAt ? new Date(ev.createdAt).toISOString() : null),
    });
  }

  return {
    found: true,
    orderId: order.id,
    events,
  };
}

async function classifyDelay(orderId) {
  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    return {
      reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
      evidence: ['Order record not found'],
      timestamps: {},
      confidence: 'LOW',
      sufficientData: false,
    };
  }

  const timestamps = {
    createdAt: order.createdAt ? new Date(order.createdAt).toISOString() : null,
    updatedAt: order.updatedAt ? new Date(order.updatedAt).toISOString() : null,
  };

  if (order.status === 'PLACED' && order.paymentStatus !== 'SUCCEEDED') {
    return {
      reason: 'AWAITING_PAYMENT',
      evidence: [
        `Order status is PLACED`,
        `Payment status is ${order.paymentStatus}`,
      ],
      timestamps,
      confidence: 'HIGH',
      sufficientData: true,
    };
  }

  if (
    (order.status === 'PLACED' && order.paymentStatus === 'SUCCEEDED') ||
    order.status === 'ACCEPTED'
  ) {
    return {
      reason: 'RESTAURANT_PREPARATION',
      evidence: [
        `Order status is ${order.status}`,
        `Payment status is ${order.paymentStatus}`,
      ],
      timestamps,
      confidence: 'HIGH',
      sufficientData: true,
    };
  }

  if (order.status === 'READY' && !order.assignedRiderId) {
    const offers = await Offer.find({ orderId }).sort({ attemptNumber: 1 }).lean();
    const expiredCount = offers.filter((o) => o.status === 'EXPIRED').length;
    const pendingCount = offers.filter((o) => o.status === 'PENDING').length;

    return {
      reason: 'AWAITING_RIDER_ASSIGNMENT',
      evidence: [
        'Order status is READY with no assigned rider',
        `Dispatch attempts: ${offers.length} (pending: ${pendingCount}, expired: ${expiredCount})`,
      ],
      timestamps,
      confidence: 'HIGH',
      sufficientData: true,
    };
  }

  if (order.assignedRiderId && (order.status === 'READY' || order.status === 'PICKED_UP')) {
    const riderLoc = await etaService.getRiderCurrentLocation(order.assignedRiderId);
    if (!riderLoc.available) {
      return {
        reason: 'RIDER_LOCATION_STALE',
        evidence: [
          `Order status is ${order.status} with assigned rider ${order.assignedRiderId}`,
          `Rider location status: ${riderLoc.reason}`,
        ],
        timestamps,
        confidence: 'HIGH',
        sufficientData: true,
      };
    }

    const eta = await etaService.calculateOrderEta(order, riderLoc);
    const evidence = [
      `Order status is ${order.status} with assigned rider ${order.assignedRiderId}`,
      `Rider has active heartbeat and coordinates`,
    ];
    if (eta.available) {
      evidence.push(`Straight-line distance ${eta.distanceKm} km, estimated ${eta.etaMinutes} min`);
    }

    return {
      reason: 'RIDER_EN_ROUTE',
      evidence,
      timestamps,
      confidence: eta.available ? 'HIGH' : 'MEDIUM',
      sufficientData: true,
    };
  }

  return {
    reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
    evidence: [
      `Order is in ${order.status} state with insufficient delay indicators`,
    ],
    timestamps,
    confidence: 'LOW',
    sufficientData: false,
  };
}

module.exports = {
  getOrderDetails,
  getRiderLocation,
  getOrderTimeline,
  classifyDelay,
};
