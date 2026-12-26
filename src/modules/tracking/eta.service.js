const env = require('../../config/env');
const { getRedisClient } = require('../../config/redis');
const { User } = require('../../models/User');
const { Batch } = require('../../models/Batch');

const EARTH_RADIUS_KM = 6371;
const RIDERS_GEO_KEY = 'riders:geo';
const RIDER_HEARTBEAT_PREFIX = 'rider:heartbeat:';

function toRadians(deg) {
  return (deg * Math.PI) / 180;
}

function hasValidCoords(loc) {
  return (
    loc &&
    typeof loc.lat === 'number' &&
    typeof loc.lng === 'number' &&
    Number.isFinite(loc.lat) &&
    Number.isFinite(loc.lng) &&
    loc.lat >= -90 &&
    loc.lat <= 90 &&
    loc.lng >= -180 &&
    loc.lng <= 180
  );
}

function calculateHaversineDistanceKm(lat1, lng1, lat2, lng2) {
  const dLat = toRadians(lat2 - lat1);
  const dLng = toRadians(lng2 - lng1);
  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos(toRadians(lat1)) *
      Math.cos(toRadians(lat2)) *
      Math.sin(dLng / 2) *
      Math.sin(dLng / 2);
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return EARTH_RADIUS_KM * c;
}

async function getRiderCurrentLocation(riderId) {
  if (!riderId) {
    return { available: false, reason: 'RIDER_NOT_ASSIGNED' };
  }

  try {
    const redis = getRedisClient();
    const heartbeatExists = await redis.exists(`${RIDER_HEARTBEAT_PREFIX}${riderId}`);
    if (heartbeatExists !== 1) {
      return { available: false, reason: 'RIDER_LOCATION_STALE' };
    }

    const pos = await redis.geopos(RIDERS_GEO_KEY, riderId);
    if (!pos || !pos[0]) {
      return { available: false, reason: 'RIDER_LOCATION_UNAVAILABLE' };
    }

    const lng = Number.parseFloat(pos[0][0]);
    const lat = Number.parseFloat(pos[0][1]);
    if (!Number.isFinite(lat) || !Number.isFinite(lng)) {
      return { available: false, reason: 'RIDER_LOCATION_UNAVAILABLE' };
    }

    return {
      available: true,
      location: { lat, lng },
    };
  } catch {
    return { available: false, reason: 'REDIS_UNAVAILABLE' };
  }
}

async function resolveTargetLocationForOrder(order, options = {}) {
  // Case A: READY + assigned rider -> travel towards restaurant pickup location
  if (order.status === 'READY') {
    let restLoc = options.restaurantLocation || order.restaurantLocation || null;
    if (!restLoc && order.restaurantId) {
      const restaurant = await User.findOne({ id: order.restaurantId, role: 'restaurant' })
        .select('location')
        .lean();
      restLoc = restaurant?.location || null;
    }
    if (!hasValidCoords(restLoc)) {
      return {
        ok: false,
        reason: 'RESTAURANT_LOCATION_MISSING',
        targetType: 'restaurant_pickup',
      };
    }
    return { ok: true, location: restLoc, targetType: 'restaurant_pickup' };
  }

  // Case B: PICKED_UP -> travel towards customer delivery destination
  if (order.status === 'PICKED_UP') {
    if (!hasValidCoords(order.deliveryLocation)) {
      return {
        ok: false,
        reason: 'DELIVERY_LOCATION_MISSING',
        targetType: 'customer_delivery',
      };
    }
    return { ok: true, location: order.deliveryLocation, targetType: 'customer_delivery' };
  }

  if (order.status === 'DELIVERED' || order.status === 'CANCELLED') {
    return {
      ok: false,
      reason: `ORDER_${order.status}`,
      targetType: null,
    };
  }

  if (!hasValidCoords(order.deliveryLocation)) {
    return {
      ok: false,
      reason: 'DELIVERY_LOCATION_MISSING',
      targetType: 'customer_delivery',
    };
  }

  return { ok: true, location: order.deliveryLocation, targetType: 'customer_delivery' };
}

async function calculateOrderEta(order, riderLocationOverride = null, options = {}) {
  const calculatedAt = new Date().toISOString();
  const averageSpeedKmh = options.averageSpeedKmh ?? env.AVERAGE_RIDER_SPEED_KMH;

  if (!order) {
    return {
      available: false,
      reason: 'ORDER_NOT_FOUND',
      targetType: null,
      estimateType: 'straight_line_haversine',
      calculatedAt,
    };
  }

  if (!order.assignedRiderId) {
    return {
      available: false,
      reason: 'RIDER_NOT_ASSIGNED',
      targetType: null,
      estimateType: 'straight_line_haversine',
      calculatedAt,
    };
  }

  const target = await resolveTargetLocationForOrder(order, options);
  if (!target.ok) {
    return {
      available: false,
      reason: target.reason,
      targetType: target.targetType,
      estimateType: 'straight_line_haversine',
      calculatedAt,
    };
  }

  const riderLoc = riderLocationOverride || (await getRiderCurrentLocation(order.assignedRiderId));
  if (!riderLoc || !riderLoc.available || !hasValidCoords(riderLoc.location)) {
    return {
      available: false,
      reason: riderLoc?.reason || 'RIDER_LOCATION_UNAVAILABLE',
      targetType: target.targetType,
      estimateType: 'straight_line_haversine',
      calculatedAt,
    };
  }

  let distanceKm = calculateHaversineDistanceKm(
    riderLoc.location.lat,
    riderLoc.location.lng,
    target.location.lat,
    target.location.lng
  );
  let routeMode = 'direct';

  if (order.batchId && order.status === 'PICKED_UP' && order.batchStopSequence === 2) {
    const batch = await Batch.findOne({ batchId: order.batchId }).lean();
    const stop1 = batch?.stops?.find((s) => s.sequence === 1);
    if (
      stop1 &&
      stop1.status !== 'DELIVERED' &&
      stop1.status !== 'CANCELLED' &&
      hasValidCoords(stop1.location)
    ) {
      const leg1 = calculateHaversineDistanceKm(
        riderLoc.location.lat,
        riderLoc.location.lng,
        stop1.location.lat,
        stop1.location.lng
      );
      const leg2 = calculateHaversineDistanceKm(
        stop1.location.lat,
        stop1.location.lng,
        target.location.lat,
        target.location.lng
      );
      distanceKm = leg1 + leg2;
      routeMode = 'batched_multi_stop';
    }
  }

  const hours = distanceKm / averageSpeedKmh;
  const etaSeconds = Math.round(hours * 3600);
  const etaMinutes = distanceKm < 0.05 ? 0 : Math.max(1, Math.round(hours * 60));

  return {
    available: true,
    targetType: target.targetType,
    distanceKm: Number(distanceKm.toFixed(3)),
    etaMinutes,
    etaSeconds,
    averageSpeedKmh,
    estimateType: 'straight_line_haversine',
    ...(order.batchId ? { routeMode, batchStopSequence: order.batchStopSequence || null } : {}),
    calculatedAt,
  };
}

module.exports = {
  hasValidCoords,
  calculateHaversineDistanceKm,
  getRiderCurrentLocation,
  calculateOrderEta,
};
