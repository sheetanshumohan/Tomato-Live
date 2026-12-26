import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase5_2_1_hardening';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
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
// ~11 km north of BASE_COORDS (outside 10 km base, inside 15 km max)
const ELEVEN_KM_COORDS = { lat: 27.2756, lng: 78.0081 };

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

describe('Phase 5.2.1 — Surge Dispatch Edge-Case Hardening', () => {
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

  it('Scenario A: 1 READY order + 0 riders in 10 km expands to 15 km and assigns 11 km rider', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    await setRiderLocation(riders[0], ELEVEN_KM_COORDS);

    const orderId = await createReadyOrder({ customer, restaurant, key: 'srg521-a-1' });
    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });

    expect(res.dispatched).toBe(true);
    expect(res.surge.localDemandCount).toBe(1);
    expect(res.surge.localSupplyCount).toBe(0);
    expect(res.surge.surgeLevel).toBe('HIGH');
    expect(res.surge.effectiveRadiusKm).toBe(15);
    expect(res.offer.riderId).toBe(riders[0].id);
    expect(res.selectedRiderDistanceKm).toBeGreaterThan(10);
    expect(res.selectedRiderDistanceKm).toBeLessThanOrEqual(15);
  });

  it('Scenario B: 1 READY order + 0 riders inside 15 km max preserves READY status and schedules retry', async () => {
    const { restaurant, customer } = await setupActors(0);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'srg521-b-1' });

    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(false);
    expect(res.reason).toBe('NO_ONLINE_RIDERS');
    expect(res.surge.surgeLevel).toBe('HIGH');
    expect(res.surge.effectiveRadiusKm).toBe(15);

    const orderDoc = await Order.findOne({ id: orderId }).lean();
    expect(orderDoc.status).toBe('READY');
    expect(orderDoc.assignedRiderId).toBeNull();
    expect(orderDoc.nextDispatchRetryAt).not.toBeNull();
  });

  it('Scenario C: selects nearer eligible rider even when nearer rider has a more recent lastOfferedAt', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    const [nearRider, farRider] = riders;

    await setRiderLocation(nearRider, { lat: BASE_COORDS.lat + 0.005, lng: BASE_COORDS.lng }); // ~0.55 km
    await setRiderLocation(farRider, { lat: BASE_COORDS.lat + 0.04, lng: BASE_COORDS.lng }); // ~4.45 km

    const orderId = await createReadyOrder({ customer, restaurant, key: 'srg521-c-1' });

    // Seed an expired offer from round 0 for nearRider (more recent) and farRider (older)
    await Offer.create({
      orderId,
      riderId: farRider.id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 60000),
      attemptNumber: 1,
      dispatchRound: 0,
      createdAt: new Date(Date.now() - 60000),
    });
    await Offer.create({
      orderId,
      riderId: nearRider.id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 10000),
      attemptNumber: 2,
      dispatchRound: 0,
      createdAt: new Date(Date.now() - 10000),
    });

    // Advance to round 1 so both are eligible again in the new round
    await Order.updateOne({ id: orderId }, { $set: { dispatchRound: 1 } });

    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.offer.riderId).toBe(nearRider.id);
    expect(res.selectedRiderDistanceKm).toBeLessThan(1);
  });

  it('Scenario D: equal-distance riders break ties deterministically using lastOfferedAt then riderId', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    const [riderA, riderB] = riders;

    // Exact same coordinates -> identical Haversine distance
    await setRiderLocation(riderA, BASE_COORDS);
    await setRiderLocation(riderB, BASE_COORDS);

    const orderId = await createReadyOrder({ customer, restaurant, key: 'srg521-d-1' });

    // riderA was offered more recently in round 0; riderB was offered earlier
    await Offer.create({
      orderId,
      riderId: riderB.id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 60000),
      attemptNumber: 1,
      dispatchRound: 0,
      createdAt: new Date(Date.now() - 60000),
    });
    await Offer.create({
      orderId,
      riderId: riderA.id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 10000),
      attemptNumber: 2,
      dispatchRound: 0,
      createdAt: new Date(Date.now() - 10000),
    });
    await Order.updateOne({ id: orderId }, { $set: { dispatchRound: 1 } });

    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.offer.riderId).toBe(riderB.id);
  });

  it('Scenario E: concurrent orders preserve capacity and single assignment under zero-supply surge', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    await setRiderLocation(riders[0], ELEVEN_KM_COORDS);

    const o1 = await createReadyOrder({ customer, restaurant, key: 'srg521-e-1' });
    const o2 = await createReadyOrder({ customer, restaurant, key: 'srg521-e-2' });
    const o3 = await createReadyOrder({ customer, restaurant, key: 'srg521-e-3' });

    await Promise.all([
      dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(o2, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(o3, { scheduleQueueJobs: false }),
    ]);

    expect(await Offer.countDocuments({ orderId: o1, status: 'PENDING' })).toBeLessThanOrEqual(1);
    const riderDoc = await User.findOne({ id: riders[0].id }).lean();
    expect(riderDoc.reservedOrderCount).toBe(2);
    expect(riderDoc.reservedOrderCount).toBeLessThanOrEqual(riderDoc.riderCapacity);
  });

  it('Scenario F: zero demand and zero supply stays NORMAL without unnecessary radius expansion', async () => {
    const { restaurant } = await setupActors(0);

    const evalRes = await surgeService.evaluateLocalSurge({
      restaurantId: restaurant.id,
      lat: BASE_COORDS.lat,
      lng: BASE_COORDS.lng,
      baseRadiusKm: 10,
    });

    expect(evalRes.localDemandCount).toBe(0);
    expect(evalRes.localSupplyCount).toBe(0);
    expect(evalRes.surgeLevel).toBe('NORMAL');
    expect(evalRes.effectiveRadiusKm).toBe(10);
  });
});
