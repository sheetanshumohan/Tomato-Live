import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase5_2_surge';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const env = require('../src/config/env');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis, getRedisClient } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { Offer } = require('../src/models/Offer');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { OutboxEvent } = require('../src/models/OutboxEvent');
const ridersService = require('../src/modules/riders/riders.service');
const dispatchService = require('../src/modules/dispatch/dispatch.service');
const surgeService = require('../src/modules/dispatch/surge.service');

const BASE_COORDS = { lat: 27.1767, lng: 78.0081 };
// ~0.1035 deg lat ≈ 11.51 km north of BASE_COORDS (outside 10 km, inside 12.5 km)
const EXPANDED_COORDS = { lat: 27.2802, lng: 78.0081 };

async function clearRedisKeys() {
  const redis = getRedisClient();
  await redis.del(ridersService.RIDERS_GEO_KEY);
  const hbKeys = await redis.keys(`${ridersService.RIDER_HEARTBEAT_PREFIX}*`);
  if (hbKeys.length > 0) {
    await redis.del(...hbKeys);
  }
  const rlKeys = await redis.keys('ratelimit:*');
  if (rlKeys.length > 0) {
    await redis.del(...rlKeys);
  }
}

async function setupActors(riderCount = 2) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: riderCount,
    restaurants: 1,
    customers: 1,
    near: BASE_COORDS,
    rider_capacity: 2,
  });
  expect(evalRes.status).toBe(201);
  const restaurant = evalRes.body.restaurants[0];
  await User.updateOne({ id: restaurant.id }, { $set: { location: BASE_COORDS } });
  return {
    riders: evalRes.body.riders,
    restaurant,
    customer: evalRes.body.customers[0],
  };
}

async function setRiderLocation(rider, coords) {
  const res = await request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send(coords);
  expect(res.status).toBe(200);
}

async function createReadyOrder({ customer, restaurant, key }) {
  const res = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      deliveryLocation: { lat: 27.19, lng: 78.02 },
    });
  expect(res.status).toBe(201);
  const orderId = res.body.id;

  await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });
  await request(app)
    .post(`/api/orders/${orderId}/status`)
    .set('Authorization', `Bearer ${restaurant.token}`)
    .send({ status: 'ACCEPTED' });
  await request(app)
    .post(`/api/orders/${orderId}/status`)
    .set('Authorization', `Bearer ${restaurant.token}`)
    .send({ status: 'READY' });

  return orderId;
}

describe('Phase 5.2 — Surge-Aware Rider Assignment', () => {
  beforeAll(async () => {
    await connectDB();
    await connectRedis();
    await Promise.all([
      User.syncIndexes(),
      Order.syncIndexes(),
      Offer.syncIndexes(),
      IdempotencyKey.syncIndexes(),
      OutboxEvent.syncIndexes(),
    ]);
  });

  beforeEach(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      Offer.deleteMany({}),
      IdempotencyKey.deleteMany({}),
      OutboxEvent.deleteMany({}),
    ]);
    await clearRedisKeys();
  });

  afterAll(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      Offer.deleteMany({}),
      IdempotencyKey.deleteMany({}),
      OutboxEvent.deleteMany({}),
    ]);
    await clearRedisKeys();
    await disconnectRedis();
    await disconnectDB();
  });

  it('Scenario A: uses base 10 km search radius under NORMAL demand (ratio < 1.5)', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    await setRiderLocation(riders[0], BASE_COORDS);
    await setRiderLocation(riders[1], BASE_COORDS);

    const orderId = await createReadyOrder({ customer, restaurant, key: 'srg-a-1' });
    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });

    expect(res.dispatched).toBe(true);
    expect(res.surge.surgeLevel).toBe('NORMAL');
    expect(res.surge.surgeRatio).toBe(0.5);
    expect(res.surge.effectiveRadiusKm).toBe(10);
  });

  it('Scenario B: expands radius to 12.5 km under ELEVATED demand (1.5 <= ratio < 2.5)', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    await setRiderLocation(riders[0], BASE_COORDS);
    await setRiderLocation(riders[1], BASE_COORDS);

    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-b-1' });
    await createReadyOrder({ customer, restaurant, key: 'srg-b-2' });
    await createReadyOrder({ customer, restaurant, key: 'srg-b-3' });

    const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.surge.localDemandCount).toBe(3);
    expect(res.surge.localSupplyCount).toBe(2);
    expect(res.surge.surgeRatio).toBe(1.5);
    expect(res.surge.surgeLevel).toBe('ELEVATED');
    expect(res.surge.effectiveRadiusKm).toBe(12.5);
  });

  it('Scenario C: expands radius to 15 km cap under HIGH demand (ratio >= 2.5)', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    await setRiderLocation(riders[0], BASE_COORDS);

    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-c-1' });
    await createReadyOrder({ customer, restaurant, key: 'srg-c-2' });
    await createReadyOrder({ customer, restaurant, key: 'srg-c-3' });

    const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.surge.localDemandCount).toBe(3);
    expect(res.surge.localSupplyCount).toBe(1);
    expect(res.surge.surgeRatio).toBe(3);
    expect(res.surge.surgeLevel).toBe('HIGH');
    expect(res.surge.effectiveRadiusKm).toBe(15);
  });

  it('Scenario D: still prefers the nearest eligible rider within expanded surge radius', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    const [nearRider, farRider] = riders;
    await setRiderLocation(nearRider, { lat: BASE_COORDS.lat + 0.005, lng: BASE_COORDS.lng });
    await setRiderLocation(farRider, EXPANDED_COORDS);

    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-d-1' });
    await createReadyOrder({ customer, restaurant, key: 'srg-d-2' });
    await createReadyOrder({ customer, restaurant, key: 'srg-d-3' });

    const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.surge.surgeLevel).toBe('HIGH');
    expect(res.offer.riderId).toBe(nearRider.id);
    expect(res.selectedRiderDistanceKm).toBeLessThan(1);
  });

  it('Scenario E: expanded-radius rider (~11.5 km) is unreachable in NORMAL mode but assigned during ELEVATED surge', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    const expandedRider = riders[0];
    await setRiderLocation(expandedRider, EXPANDED_COORDS);

    // 1 READY order, 0 riders in 10 km -> ratio = 1/1 = 1.0 (NORMAL, 10 km) -> not found
    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-e-1' });
    const resNormal = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(resNormal.dispatched).toBe(false);
    expect(resNormal.surge.surgeLevel).toBe('NORMAL');
    expect(resNormal.surge.effectiveRadiusKm).toBe(10);

    // Clear cooldown, add a 2nd READY order -> ratio = 2/1 = 2.0 (ELEVATED, 12.5 km) -> reaches 11.5 km rider
    await Order.updateOne({ id: o1 }, { $set: { nextDispatchRetryAt: null } });
    await createReadyOrder({ customer, restaurant, key: 'srg-e-2' });

    const resSurge = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(resSurge.dispatched).toBe(true);
    expect(resSurge.surge.surgeLevel).toBe('ELEVATED');
    expect(resSurge.surge.effectiveRadiusKm).toBe(12.5);
    expect(resSurge.offer.riderId).toBe(expandedRider.id);
  });

  it('Scenario F & G: excludes offline and full-capacity riders from supply and dispatch even in HIGH surge', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    const [offlineRider, fullRider] = riders;
    const redis = getRedisClient();

    await setRiderLocation(offlineRider, BASE_COORDS);
    await redis.del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${offlineRider.id}`);

    await setRiderLocation(fullRider, BASE_COORDS);
    await User.updateOne({ id: fullRider.id }, { $set: { activeOrderCount: 2 } });

    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-fg-1' });
    await createReadyOrder({ customer, restaurant, key: 'srg-fg-2' });
    await createReadyOrder({ customer, restaurant, key: 'srg-fg-3' });

    const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(false);
    expect(res.surge.localSupplyCount).toBe(0);
    expect(res.surge.surgeLevel).toBe('HIGH');
    expect(await Offer.countDocuments({ orderId: o1 })).toBe(0);
  });

  it('Scenario H: preserves READY state and retry scheduling when no rider exists within max radius', async () => {
    const { restaurant, customer } = await setupActors(0);
    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-h-1' });
    await createReadyOrder({ customer, restaurant, key: 'srg-h-2' });
    await createReadyOrder({ customer, restaurant, key: 'srg-h-3' });

    const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(false);
    expect(res.reason).toBe('NO_ONLINE_RIDERS');
    expect(res.surge.effectiveRadiusKm).toBe(15);

    const orderDoc = await Order.findOne({ id: o1 }).lean();
    expect(orderDoc.status).toBe('READY');
    expect(orderDoc.assignedRiderId).toBeNull();
    expect(orderDoc.nextDispatchRetryAt).not.toBeNull();
  });

  it('Scenario I: concurrent surge dispatches never double-assign or violate rider capacity', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    await setRiderLocation(riders[0], BASE_COORDS);

    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-i-1' });
    const o2 = await createReadyOrder({ customer, restaurant, key: 'srg-i-2' });
    const o3 = await createReadyOrder({ customer, restaurant, key: 'srg-i-3' });

    // Concurrent dispatch for same order o1 + competing orders o2, o3 (rider capacity = 2)
    await Promise.all([
      dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(o2, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(o3, { scheduleQueueJobs: false }),
    ]);

    expect(await Offer.countDocuments({ orderId: o1, status: 'PENDING' })).toBeLessThanOrEqual(1);
    const riderDoc = await User.findOne({ id: riders[0].id }).lean();
    expect(riderDoc.reservedOrderCount).toBeLessThanOrEqual(riderDoc.riderCapacity);
    expect(riderDoc.reservedOrderCount).toBe(2);
  });

  it('Scenario J: dynamically recalculates surge level as riders come online or orders are accepted', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    await setRiderLocation(riders[0], BASE_COORDS);

    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-j-1' });
    const o2 = await createReadyOrder({ customer, restaurant, key: 'srg-j-2' });
    const o3 = await createReadyOrder({ customer, restaurant, key: 'srg-j-3' });

    const evalHigh = await surgeService.evaluateLocalSurge({
      restaurantId: restaurant.id,
      lat: BASE_COORDS.lat,
      lng: BASE_COORDS.lng,
      baseRadiusKm: 10,
    });
    expect(evalHigh.surgeLevel).toBe('HIGH'); // 3 / 1 = 3.0

    // Second rider comes online -> 3 / 2 = 1.5 (ELEVATED)
    await setRiderLocation(riders[1], BASE_COORDS);
    const evalElevated = await surgeService.evaluateLocalSurge({
      restaurantId: restaurant.id,
      lat: BASE_COORDS.lat,
      lng: BASE_COORDS.lng,
      baseRadiusKm: 10,
    });
    expect(evalElevated.surgeLevel).toBe('ELEVATED');

    // One order gets assigned -> 2 / 2 = 1.0 (NORMAL)
    await Order.updateOne({ id: o2 }, { $set: { assignedRiderId: riders[0].id } });
    const evalNormal = await surgeService.evaluateLocalSurge({
      restaurantId: restaurant.id,
      lat: BASE_COORDS.lat,
      lng: BASE_COORDS.lng,
      baseRadiusKm: 10,
    });
    expect(evalNormal.surgeLevel).toBe('NORMAL');
    expect(o1).toBeTruthy();
    expect(o3).toBeTruthy();
  });

  it('Scenario K: rejects invalid surge thresholds, negative multipliers, and max radius < base radius', () => {
    const base = {
      MONGO_URI: 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0',
      REDIS_URL: 'redis://127.0.0.1:6379',
    };

    expect(
      env.validateEnv({
        ...base,
        DISPATCH_SEARCH_RADIUS_KM: '10',
        DISPATCH_MAX_SEARCH_RADIUS_KM: '8',
      }).success
    ).toBe(false);

    expect(
      env.validateEnv({
        ...base,
        DISPATCH_SURGE_ELEVATED_RATIO: '2.5',
        DISPATCH_SURGE_HIGH_RATIO: '1.5',
      }).success
    ).toBe(false);

    expect(
      env.validateEnv({
        ...base,
        DISPATCH_SURGE_ELEVATED_MULTIPLIER: '-1.2',
      }).success
    ).toBe(false);

    expect(
      env.validateEnv({
        ...base,
        DISPATCH_SURGE_ELEVATED_MULTIPLIER: '1.5',
        DISPATCH_SURGE_HIGH_MULTIPLIER: '1.2',
      }).success
    ).toBe(false);
  });

  it('Scenario L: falls back safely to NORMAL base radius when demand estimation fails', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    await setRiderLocation(riders[0], BASE_COORDS);
    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg-l-1' });

    const countSpy = vi.spyOn(Order, 'countDocuments').mockRejectedValueOnce(new Error('DB error'));
    try {
      const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
      expect(res.dispatched).toBe(true);
      expect(res.surge.fallbackUsed).toBe(true);
      expect(res.surge.surgeLevel).toBe('NORMAL');
      expect(res.surge.effectiveRadiusKm).toBe(10);
    } finally {
      countSpy.mockRestore();
    }
  });
});
