const env = require('../../config/env');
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

function extractTransitionTimestamps(outboxEvents) {
  const timestamps = {
    acceptedAt: null,
    readyAt: null,
    assignedAt: null,
    pickedUpAt: null,
  };

  for (const ev of outboxEvents) {
    const ts = ev.payload?.timestamp || (ev.createdAt ? new Date(ev.createdAt).toISOString() : null);
    if (!ts) continue;

    if (ev.eventType === 'ORDER_STATUS_UPDATED') {
      if (ev.payload?.status === 'ACCEPTED') timestamps.acceptedAt = ts;
      if (ev.payload?.status === 'READY') timestamps.readyAt = ts;
      if (ev.payload?.status === 'PICKED_UP') timestamps.pickedUpAt = ts;
    } else if (ev.eventType === 'RIDER_ASSIGNED') {
      timestamps.assignedAt = ts;
    }
  }

  return timestamps;
}

async function classifyDelay(orderId, options = {}) {
  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    return {
      reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
      stage: null,
      isDelayed: false,
      evidence: ['Order record not found'],
      timestamps: {},
      confidence: 'LOW',
      sufficientData: false,
    };
  }

  const prepThreshold =
    options.prepDelayThresholdSeconds ?? env.SUPPORT_PREP_DELAY_THRESHOLD_SECONDS;
  const dispatchThreshold =
    options.dispatchDelayThresholdSeconds ?? env.SUPPORT_DISPATCH_DELAY_THRESHOLD_SECONDS;
  const pickupThreshold =
    options.pickupDelayThresholdSeconds ?? env.SUPPORT_PICKUP_DELAY_THRESHOLD_SECONDS;
  const deliveryBuffer =
    options.deliveryDelayBufferSeconds ?? env.SUPPORT_DELIVERY_DELAY_BUFFER_SECONDS;
  const nowMs = options.now ? new Date(options.now).getTime() : Date.now();

  const outboxEvents = await OutboxEvent.find({
    aggregateId: orderId,
    eventType: { $in: ['ORDER_STATUS_UPDATED', 'RIDER_ASSIGNED'] },
  })
    .sort({ createdAt: 1 })
    .lean();

  const transitionTs = extractTransitionTimestamps(outboxEvents);
  const timestamps = {
    createdAt: order.createdAt ? new Date(order.createdAt).toISOString() : null,
    updatedAt: order.updatedAt ? new Date(order.updatedAt).toISOString() : null,
    ...transitionTs,
  };

  if (order.status === 'PLACED' && order.paymentStatus !== 'SUCCEEDED') {
    return {
      reason: 'AWAITING_PAYMENT',
      stage: 'PLACED',
      isDelayed: false,
      evidence: ['Order status is PLACED', `Payment status is ${order.paymentStatus}`],
      timestamps,
      confidence: 'HIGH',
      sufficientData: true,
    };
  }

  if (order.status === 'PLACED' && order.paymentStatus === 'SUCCEEDED') {
    return {
      reason: 'AWAITING_RESTAURANT_ACCEPTANCE',
      stage: 'PLACED',
      isDelayed: false,
      evidence: [
        'Order status is PLACED',
        'Payment status is SUCCEEDED',
        'Awaiting restaurant acceptance',
      ],
      timestamps,
      confidence: 'HIGH',
      sufficientData: true,
    };
  }

  if (order.status === 'ACCEPTED') {
    if (!transitionTs.acceptedAt) {
      return {
        reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
        stage: 'ACCEPTED',
        isDelayed: false,
        evidence: [
          'Order is ACCEPTED, but the ACCEPTED transition timestamp is missing',
        ],
        timestamps,
        confidence: 'LOW',
        sufficientData: false,
      };
    }

    const acceptedMs = new Date(transitionTs.acceptedAt).getTime();
    const elapsedSeconds = Math.max(0, Math.round((nowMs - acceptedMs) / 1000));
    const isDelayed = elapsedSeconds > prepThreshold;

    return {
      reason: 'RESTAURANT_PREPARATION',
      stage: 'ACCEPTED',
      isDelayed,
      evidence: [
        `Order accepted ${elapsedSeconds}s ago (preparation threshold: ${prepThreshold}s)`,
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

    if (!transitionTs.readyAt) {
      return {
        reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
        stage: 'READY',
        isDelayed: false,
        evidence: [
          'Order is READY without an assigned rider, but the READY transition timestamp is missing',
        ],
        timestamps,
        confidence: 'LOW',
        sufficientData: false,
      };
    }

    const readyMs = new Date(transitionTs.readyAt).getTime();
    const elapsedSeconds = Math.max(0, Math.round((nowMs - readyMs) / 1000));
    const isDelayed = elapsedSeconds > dispatchThreshold;

    return {
      reason: 'AWAITING_RIDER_ASSIGNMENT',
      stage: 'READY',
      isDelayed,
      evidence: [
        `Order has been READY for ${elapsedSeconds}s (dispatch threshold: ${dispatchThreshold}s)`,
        `Dispatch attempts: ${offers.length} (pending: ${pendingCount}, expired: ${expiredCount})`,
      ],
      timestamps,
      confidence: 'HIGH',
      sufficientData: true,
    };
  }

  if (order.status === 'READY' && order.assignedRiderId) {
    if (!transitionTs.assignedAt) {
      return {
        reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
        stage: 'READY',
        isDelayed: false,
        evidence: [
          `Order is READY with assigned rider ${order.assignedRiderId}, but RIDER_ASSIGNED timestamp is missing`,
        ],
        timestamps,
        confidence: 'LOW',
        sufficientData: false,
      };
    }

    const assignedMs = new Date(transitionTs.assignedAt).getTime();
    const elapsedSeconds = Math.max(0, Math.round((nowMs - assignedMs) / 1000));
    const isDelayed = elapsedSeconds > pickupThreshold;

    const riderLoc = await etaService.getRiderCurrentLocation(order.assignedRiderId);
    const eta = await etaService.calculateOrderEta(order, riderLoc);
    const evidence = [
      `Rider ${order.assignedRiderId} assigned ${elapsedSeconds}s ago (pickup threshold: ${pickupThreshold}s)`,
    ];
    if (riderLoc.available && eta.available) {
      evidence.push(
        `Rider pickup ETA (${eta.estimateType}): ${eta.distanceKm} km, ~${eta.etaMinutes} min`
      );
    } else {
      evidence.push(`Rider location status: ${riderLoc.reason || eta.reason}`);
    }

    return {
      reason: 'RIDER_ASSIGNED_AWAITING_PICKUP',
      stage: 'READY',
      isDelayed,
      evidence,
      timestamps,
      confidence: 'HIGH',
      sufficientData: true,
    };
  }

  if (order.status === 'PICKED_UP' && order.assignedRiderId) {
    if (!transitionTs.pickedUpAt) {
      return {
        reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
        stage: 'PICKED_UP',
        isDelayed: false,
        evidence: [
          `Order is PICKED_UP with assigned rider ${order.assignedRiderId}, but PICKED_UP transition timestamp is missing`,
        ],
        timestamps,
        confidence: 'LOW',
        sufficientData: false,
      };
    }

    const pickedUpMs = new Date(transitionTs.pickedUpAt).getTime();
    const elapsedSincePickup = Math.max(0, Math.round((nowMs - pickedUpMs) / 1000));

    const riderLoc = await etaService.getRiderCurrentLocation(order.assignedRiderId);
    if (!riderLoc.available) {
      return {
        reason: 'RIDER_LOCATION_STALE',
        stage: 'PICKED_UP',
        isDelayed: elapsedSincePickup > deliveryBuffer,
        evidence: [
          `Order picked up ${elapsedSincePickup}s ago; rider location is unavailable (${riderLoc.reason})`,
        ],
        timestamps,
        confidence: 'HIGH',
        sufficientData: true,
      };
    }

    const eta = await etaService.calculateOrderEta(order, riderLoc);
    const expectedWindowSeconds = (eta.available ? eta.etaSeconds : 0) + deliveryBuffer;
    const isDelayed = elapsedSincePickup > expectedWindowSeconds;

    const evidence = [
      `Order picked up ${elapsedSincePickup}s ago (ETA + buffer threshold: ${expectedWindowSeconds}s)`,
    ];
    if (eta.available) {
      evidence.push(
        `Delivery ETA (${eta.estimateType}): ${eta.distanceKm} km, ~${eta.etaMinutes} min`
      );
    }

    return {
      reason: 'RIDER_EN_ROUTE',
      stage: 'PICKED_UP',
      isDelayed,
      evidence,
      timestamps,
      confidence: eta.available ? 'HIGH' : 'MEDIUM',
      sufficientData: true,
    };
  }

  return {
    reason: 'UNKNOWN_OR_INSUFFICIENT_DATA',
    stage: order.status,
    isDelayed: false,
    evidence: [`Order is in ${order.status} state with insufficient delay indicators`],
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
