const env = require('../../config/env');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { findNearbyOnlineRiders } = require('../riders/riders.service');
const { calculateHaversineDistanceKm, hasValidCoords } = require('../tracking/eta.service');

const SURGE_LEVELS = {
  NORMAL: 'NORMAL',
  ELEVATED: 'ELEVATED',
  HIGH: 'HIGH',
};

async function findLocalRestaurantIds({ restaurantId, lat, lng, localityRadiusKm }) {
  const latDelta = localityRadiusKm / 111;
  const cosLat = Math.max(0.1, Math.cos((lat * Math.PI) / 180));
  const lngDelta = localityRadiusKm / (111 * cosLat);

  const candidates = await User.find({
    role: 'restaurant',
    'location.lat': { $gte: lat - latDelta, $lte: lat + latDelta },
    'location.lng': { $gte: lng - lngDelta, $lte: lng + lngDelta },
  })
    .select('id location')
    .lean();

  const ids = new Set([restaurantId]);
  for (const r of candidates) {
    if (!hasValidCoords(r.location)) continue;
    const dist = calculateHaversineDistanceKm(lat, lng, r.location.lat, r.location.lng);
    if (dist <= localityRadiusKm) {
      ids.add(r.id);
    }
  }
  return Array.from(ids);
}

async function estimateLocalDemand({ restaurantId, lat, lng, localityRadiusKm }) {
  const localRestaurantIds = await findLocalRestaurantIds({
    restaurantId,
    lat,
    lng,
    localityRadiusKm,
  });

  const localDemandCount = await Order.countDocuments({
    restaurantId: { $in: localRestaurantIds },
    status: 'READY',
    assignedRiderId: null,
  });

  return {
    localDemandCount,
    localRestaurantCount: localRestaurantIds.length,
  };
}

async function estimateLocalSupply({ lat, lng, radiusKm }) {
  const nearbyOnline = await findNearbyOnlineRiders({ lng, lat, radiusKm });
  if (nearbyOnline.length === 0) {
    return 0;
  }

  const nearbyIds = nearbyOnline.map((r) => r.riderId);
  return User.countDocuments({
    id: { $in: nearbyIds },
    role: 'rider',
    isAvailable: true,
    $expr: {
      $lt: [{ $add: ['$activeOrderCount', '$reservedOrderCount'] }, '$riderCapacity'],
    },
  });
}

function classifySurgeLevel(surgeRatio, elevatedRatio, highRatio) {
  if (surgeRatio >= highRatio) return SURGE_LEVELS.HIGH;
  if (surgeRatio >= elevatedRatio) return SURGE_LEVELS.ELEVATED;
  return SURGE_LEVELS.NORMAL;
}

async function evaluateLocalSurge({ restaurantId, lat, lng, baseRadiusKm, ...options }) {
  const surgeEnabled = options.surgeEnabled ?? env.DISPATCH_SURGE_ENABLED;
  const maxRadiusKm = Math.max(
    baseRadiusKm,
    options.maxSearchRadiusKm ?? env.DISPATCH_MAX_SEARCH_RADIUS_KM
  );

  if (!surgeEnabled) {
    return {
      surgeLevel: SURGE_LEVELS.NORMAL,
      surgeRatio: null,
      localDemandCount: null,
      localSupplyCount: null,
      baseRadiusKm,
      effectiveRadiusKm: baseRadiusKm,
      fallbackUsed: false,
      surgeEnabled: false,
    };
  }

  const elevatedRatio = options.elevatedRatio ?? env.DISPATCH_SURGE_ELEVATED_RATIO;
  const highRatio = options.highRatio ?? env.DISPATCH_SURGE_HIGH_RATIO;
  const elevatedMultiplier =
    options.elevatedMultiplier ?? env.DISPATCH_SURGE_ELEVATED_MULTIPLIER;
  const highMultiplier = options.highMultiplier ?? env.DISPATCH_SURGE_HIGH_MULTIPLIER;

  try {
    const [{ localDemandCount }, localSupplyCount] = await Promise.all([
      estimateLocalDemand({ restaurantId, lat, lng, localityRadiusKm: baseRadiusKm }),
      estimateLocalSupply({ lat, lng, radiusKm: baseRadiusKm }),
    ]);

    const surgeRatio = Number((localDemandCount / Math.max(localSupplyCount, 1)).toFixed(2));
    // Zero available base-radius supply with positive demand triggers HIGH expansion;
    // zero demand with zero supply stays NORMAL without unnecessary expansion.
    const surgeLevel =
      localDemandCount > 0 && localSupplyCount === 0
        ? SURGE_LEVELS.HIGH
        : localDemandCount === 0
          ? SURGE_LEVELS.NORMAL
          : classifySurgeLevel(surgeRatio, elevatedRatio, highRatio);

    let multiplier = 1;
    if (surgeLevel === SURGE_LEVELS.HIGH) {
      multiplier = highMultiplier;
    } else if (surgeLevel === SURGE_LEVELS.ELEVATED) {
      multiplier = elevatedMultiplier;
    }

    const effectiveRadiusKm = Number(
      Math.min(maxRadiusKm, baseRadiusKm * multiplier).toFixed(3)
    );

    return {
      surgeLevel,
      surgeRatio,
      localDemandCount,
      localSupplyCount,
      baseRadiusKm,
      effectiveRadiusKm,
      fallbackUsed: false,
      surgeEnabled: true,
    };
  } catch (err) {
    if (env.NODE_ENV !== 'test') {
      console.warn('[Surge] Estimation failed, falling back to base radius:', err.message);
    }
    return {
      surgeLevel: SURGE_LEVELS.NORMAL,
      surgeRatio: null,
      localDemandCount: null,
      localSupplyCount: null,
      baseRadiusKm,
      effectiveRadiusKm: baseRadiusKm,
      fallbackUsed: true,
      surgeEnabled: true,
    };
  }
}

module.exports = {
  SURGE_LEVELS,
  findLocalRestaurantIds,
  estimateLocalDemand,
  estimateLocalSupply,
  classifySurgeLevel,
  evaluateLocalSurge,
};
