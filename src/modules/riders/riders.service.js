const env = require('../../config/env');
const { getRedisClient } = require('../../config/redis');
const { Offer } = require('../../models/Offer');
const { Batch } = require('../../models/Batch');
const { Order } = require('../../models/Order');
const { AppError } = require('../../middleware/errorHandler');
const etaService = require('../tracking/eta.service');
const trackingService = require('../tracking/tracking.service');

const RIDERS_GEO_KEY = 'riders:geo';
const RIDER_HEARTBEAT_PREFIX = 'rider:heartbeat:';

function assertRiderSelfOrAdmin(riderId, user) {
  if (user.role === 'admin') return;
  if (user.role === 'rider' && user.id === riderId) return;
  throw new AppError('You are not authorized to access or update this rider', 403, 'FORBIDDEN');
}

async function updateRiderLocation(riderId, { lat, lng }, user, options = {}) {
  assertRiderSelfOrAdmin(riderId, user);

  const redis = getRedisClient();
  const ttlSeconds = options.heartbeatTtlSeconds || env.RIDER_HEARTBEAT_TTL_SECONDS;
  const heartbeatKey = `${RIDER_HEARTBEAT_PREFIX}${riderId}`;

  // Redis GEOADD expects: key, longitude, latitude, member
  const pipeline = redis.pipeline();
  pipeline.geoadd(RIDERS_GEO_KEY, lng, lat, riderId);
  pipeline.set(heartbeatKey, String(Date.now()), 'EX', ttlSeconds);
  const results = await pipeline.exec();

  if (!results || results.length < 2) {
    console.error('[Riders] Redis location pipeline returned incomplete results', { riderId, results });
    throw new AppError('Failed to persist rider location', 503, 'REDIS_LOCATION_ERROR');
  }

  const [[geoErr], [hbErr, hbRes]] = results;
  if (geoErr || hbErr || hbRes !== 'OK') {
    console.error('[Riders] Redis location pipeline command failed', {
      riderId,
      geoError: geoErr ? geoErr.message : null,
      heartbeatError: hbErr ? hbErr.message : null,
      heartbeatResult: hbRes,
    });
    throw new AppError('Failed to persist rider location', 503, 'REDIS_LOCATION_ERROR');
  }

  // Broadcast location + updated ETA only for this rider's active assigned orders
  const activeOrders = await Order.find({
    assignedRiderId: riderId,
    status: { $in: ['ACCEPTED', 'READY', 'PICKED_UP'] },
  }).lean();

  if (activeOrders.length > 0) {
    const timestamp = new Date().toISOString();
    const riderLocationOverride = { available: true, location: { lat, lng } };

    await Promise.all(
      activeOrders.map(async (order) => {
        const eta = await etaService.calculateOrderEta(order, riderLocationOverride);
        await trackingService.publishTrackingEvent(order.id, {
          type: 'RIDER_LOCATION_UPDATED',
          order_id: order.id,
          rider_id: riderId,
          location: { lat, lng },
          eta,
          timestamp,
        });
      })
    );
  }

  return {
    status: 'ok',
    riderId,
    lat,
    lng,
    heartbeatTtlSeconds: ttlSeconds,
  };
}

async function findNearbyOnlineRiders({ lng, lat, radiusKm = env.DISPATCH_SEARCH_RADIUS_KM }) {
  const redis = getRedisClient();

  // GEOSEARCH riders:geo FROMLONLAT <lng> <lat> BYRADIUS <radiusKm> km ASC WITHDIST
  const results = await redis.geosearch(
    RIDERS_GEO_KEY,
    'FROMLONLAT',
    lng,
    lat,
    'BYRADIUS',
    radiusKm,
    'km',
    'ASC',
    'WITHDIST'
  );

  if (!results || results.length === 0) {
    return [];
  }

  const pipeline = redis.pipeline();
  for (const [riderId] of results) {
    pipeline.exists(`${RIDER_HEARTBEAT_PREFIX}${riderId}`);
  }
  const heartbeatChecks = await pipeline.exec();

  const onlineRiders = [];
  for (let i = 0; i < results.length; i += 1) {
    const [riderId, distStr] = results[i];
    const [err, exists] = heartbeatChecks[i];
    if (!err && exists === 1) {
      onlineRiders.push({
        riderId,
        distanceKm: Number.parseFloat(distStr),
      });
    }
  }

  return onlineRiders;
}

async function formatOffersWithBatchMetadata(offers) {
  const batchIds = [...new Set(offers.map((o) => o.batchId).filter(Boolean))];
  const batches =
    batchIds.length > 0
      ? await Batch.find({ batchId: { $in: batchIds } }).lean()
      : [];
  const batchMap = new Map(batches.map((b) => [b.batchId, b]));

  return offers.map((o) => {
    const base = {
      offer_id: o.offerId,
      order_id: o.orderId,
    };
    if (o.batchId && batchMap.has(o.batchId)) {
      const b = batchMap.get(o.batchId);
      base.batch_id = b.batchId;
      base.order_ids = b.orderIds;
      base.stops = b.stops;
      base.total_route_distance_km = b.totalRouteDistanceKm;
    }
    return base;
  });
}

async function getRiderPendingOffers(riderId, user) {
  assertRiderSelfOrAdmin(riderId, user);

  const now = new Date();
  const offers = await Offer.find({
    riderId,
    status: 'PENDING',
    expiresAt: { $gt: now },
  })
    .sort({ createdAt: -1 })
    .lean();

  return {
    offers: await formatOffersWithBatchMetadata(offers),
  };
}

async function getOutstandingOffersForSync(riderId) {
  const now = new Date();
  const offers = await Offer.find({
    riderId,
    status: 'PENDING',
    expiresAt: { $gt: now },
  })
    .sort({ createdAt: 1 })
    .lean();

  return offers.map((o) => ({
    offer_id: o.offerId,
    order_id: o.orderId,
    expires_at: o.expiresAt,
    attempt_number: o.attemptNumber,
  }));
}

module.exports = {
  RIDERS_GEO_KEY,
  RIDER_HEARTBEAT_PREFIX,
  assertRiderSelfOrAdmin,
  updateRiderLocation,
  findNearbyOnlineRiders,
  getRiderPendingOffers,
  getOutstandingOffersForSync,
};
