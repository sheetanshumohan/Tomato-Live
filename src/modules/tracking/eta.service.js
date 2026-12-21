const env = require('../../config/env');
const { getRedisClient } = require('../../config/redis');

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

async function calculateOrderEta(order, riderLocationOverride = null, options = {}) {
  const calculatedAt = new Date().toISOString();
  const averageSpeedKmh = options.averageSpeedKmh ?? env.AVERAGE_RIDER_SPEED_KMH;

  if (!order || !hasValidCoords(order.deliveryLocation)) {
    return {
      available: false,
      reason: 'DELIVERY_LOCATION_MISSING',
      estimateType: 'straight_line_haversine',
      calculatedAt,
    };
  }

  if (!order.assignedRiderId) {
    return {
      available: false,
      reason: 'RIDER_NOT_ASSIGNED',
      estimateType: 'straight_line_haversine',
      calculatedAt,
    };
  }

  const riderLoc = riderLocationOverride || (await getRiderCurrentLocation(order.assignedRiderId));
  if (!riderLoc || !riderLoc.available || !hasValidCoords(riderLoc.location)) {
    return {
      available: false,
      reason: riderLoc?.reason || 'RIDER_LOCATION_UNAVAILABLE',
      estimateType: 'straight_line_haversine',
      calculatedAt,
    };
  }

  const distanceKm = calculateHaversineDistanceKm(
    riderLoc.location.lat,
    riderLoc.location.lng,
    order.deliveryLocation.lat,
    order.deliveryLocation.lng
  );

  const hours = distanceKm / averageSpeedKmh;
  const etaSeconds = Math.round(hours * 3600);
  const etaMinutes = distanceKm < 0.05 ? 0 : Math.max(1, Math.round(hours * 60));

  return {
    available: true,
    distanceKm: Number(distanceKm.toFixed(3)),
    etaMinutes,
    etaSeconds,
    averageSpeedKmh,
    estimateType: 'straight_line_haversine',
    calculatedAt,
  };
}

module.exports = {
  hasValidCoords,
  calculateHaversineDistanceKm,
  getRiderCurrentLocation,
  calculateOrderEta,
};
