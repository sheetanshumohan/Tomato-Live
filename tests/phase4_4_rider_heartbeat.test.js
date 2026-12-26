import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_4_heartbeat';
process.env.RIDER_HEARTBEAT_TTL_SECONDS = '60';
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

async function clearRedisKeys() {
  const redis = getRedisClient();
  await redis.del(ridersService.RIDERS_GEO_KEY);
  const hbKeys = await redis.keys(`${ridersService.RIDER_HEARTBEAT_PREFIX}*`);
  if (hbKeys.length > 0) {
    await redis.del(...hbKeys);
  }
}

async function setupActors(riderCount = 2) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: riderCount,
    restaurants: 1,
    customers: 1,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 2,
  });
  expect(evalRes.status).toBe(201);
  const restaurant = evalRes.body.restaurants[0];
  const restDoc = await User.findOne({ id: restaurant.id }).lean();
  return {
    riders: evalRes.body.riders,
    restaurant,
    restDoc,
    customer: evalRes.body.customers[0],
  };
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

describe('Phase 4.4 — Rider Offline Detection, Heartbeat Expiry & Dispatch Eligibility', () => {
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

  it('Scenario A: stores GEO coordinates, sets 60s heartbeat TTL, and makes rider dispatch-eligible', async () => {
    const { riders, restaurant, restDoc, customer } = await setupActors(1);
    const rider = riders[0];
    const redis = getRedisClient();

    const locRes = await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    expect(locRes.status).toBe(200);
    expect(locRes.body.heartbeatTtlSeconds).toBe(60);

    const pos = await redis.geopos(ridersService.RIDERS_GEO_KEY, rider.id);
    expect(pos[0]).not.toBeNull();

    const ttl = await redis.ttl(`${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`);
    expect(ttl).toBeGreaterThan(50);
    expect(ttl).toBeLessThanOrEqual(60);

    const orderId = await createReadyOrder({ customer, restaurant, key: 'hb-a-1' });
    const dispatchRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(dispatchRes.dispatched).toBe(true);
    expect(dispatchRes.offer.riderId).toBe(rider.id);
  });

  it('Scenario B: repeated location updates refresh heartbeat TTL and preserve eligibility', async () => {
    const { riders, restDoc } = await setupActors(1);
    const rider = riders[0];
    const redis = getRedisClient();
    const hbKey = `${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`;

    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    // Simulate TTL decaying to 5 seconds
    await redis.expire(hbKey, 5);
    expect(await redis.ttl(hbKey)).toBeLessThanOrEqual(5);

    // Send fresh location update before expiry
    const refreshRes = await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat + 0.001, lng: restDoc.location.lng + 0.001 });
    expect(refreshRes.status).toBe(200);

    const refreshedTtl = await redis.ttl(hbKey);
    expect(refreshedTtl).toBeGreaterThan(50);

    const nearby = await ridersService.findNearbyOnlineRiders({
      lat: restDoc.location.lat,
      lng: restDoc.location.lng,
      radiusKm: 10,
    });
    expect(nearby.map((r) => r.riderId)).toContain(rider.id);
  });

  it('Scenario C: expired heartbeat marks rider offline even when stale GEO entry remains', async () => {
    const { riders, restDoc } = await setupActors(1);
    const rider = riders[0];
    const redis = getRedisClient();
    const hbKey = `${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`;

    await ridersService.updateRiderLocation(
      rider.id,
      { lat: restDoc.location.lat, lng: restDoc.location.lng },
      { id: rider.id, role: 'rider' },
      { heartbeatTtlSeconds: 1 }
    );

    const deadline = Date.now() + 8000;
    while (Date.now() < deadline && (await redis.exists(hbKey)) === 1) {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    // Stale GEO entry still exists, but heartbeat key has expired
    const pos = await redis.geopos(ridersService.RIDERS_GEO_KEY, rider.id);
    expect(pos[0]).not.toBeNull();
    expect(await redis.exists(hbKey)).toBe(0);

    const nearby = await ridersService.findNearbyOnlineRiders({
      lat: restDoc.location.lat,
      lng: restDoc.location.lng,
      radiusKm: 10,
    });
    expect(nearby).toEqual([]);
  }, 15000);

  it('Scenario D: offline rider is excluded while eligible online rider receives dispatch', async () => {
    const { riders, restaurant, restDoc, customer } = await setupActors(2);
    const [offlineRider, onlineRider] = riders;
    const redis = getRedisClient();

    // Both riders have GEO entries, but offlineRider's heartbeat is removed
    await request(app)
      .post(`/api/riders/${offlineRider.id}/location`)
      .set('Authorization', `Bearer ${offlineRider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });
    await redis.del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${offlineRider.id}`);

    await request(app)
      .post(`/api/riders/${onlineRider.id}/location`)
      .set('Authorization', `Bearer ${onlineRider.token}`)
      .send({ lat: restDoc.location.lat + 0.005, lng: restDoc.location.lng + 0.005 });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'hb-d-1' });
    const dispatchRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(dispatchRes.dispatched).toBe(true);
    expect(dispatchRes.offer.riderId).toBe(onlineRider.id);
  });

  it('Scenario E & F: all riders offline defers dispatch cleanly; order dispatches once rider returns online', async () => {
    const { riders, restaurant, restDoc, customer } = await setupActors(1);
    const rider = riders[0];
    const redis = getRedisClient();

    // Rider had GEO entry, then heartbeat expired
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });
    await redis.del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`);

    const orderId = await createReadyOrder({ customer, restaurant, key: 'hb-ef-1' });
    const firstAttempt = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(firstAttempt.dispatched).toBe(false);
    expect(firstAttempt.reason).toBe('NO_ONLINE_RIDERS');
    expect(await Offer.countDocuments({ orderId })).toBe(0);

    // Order remains READY and unassigned, ready for recovery when rider returns online
    const orderAfter = await Order.findOne({ id: orderId }).lean();
    expect(orderAfter.status).toBe('READY');
    expect(orderAfter.assignedRiderId).toBeNull();

    // Clear retry cooldown as if retry delay elapsed, then rider sends fresh location
    await Order.updateOne({ id: orderId }, { $set: { nextDispatchRetryAt: null } });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const secondAttempt = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(secondAttempt.dispatched).toBe(true);
    expect(secondAttempt.offer.riderId).toBe(rider.id);
  });

  it('Scenario G: enforces capacity independently of heartbeat and preserves active orders on heartbeat expiry', async () => {
    const { riders, restaurant, restDoc, customer } = await setupActors(1);
    const rider = riders[0];
    const redis = getRedisClient();

    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const order1 = await createReadyOrder({ customer, restaurant, key: 'hb-g-1' });
    const d1 = await dispatchService.dispatchOrder(order1, { scheduleQueueJobs: false });
    await dispatchService.acceptOffer(rider.id, d1.offer.offerId);

    // Fill remaining capacity (capacity = 2)
    await User.updateOne({ id: rider.id }, { $set: { activeOrderCount: 2 } });

    const order2 = await createReadyOrder({ customer, restaurant, key: 'hb-g-2' });
    const d2 = await dispatchService.dispatchOrder(order2, { scheduleQueueJobs: false });
    expect(d2.dispatched).toBe(false);
    expect(d2.reason).toBe('NO_CAPACITY');

    // Expire heartbeat: activeOrderCount and assigned order1 must NOT be cleared
    await redis.del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`);

    const riderDoc = await User.findOne({ id: rider.id }).lean();
    const order1Doc = await Order.findOne({ id: order1 }).lean();
    expect(riderDoc.activeOrderCount).toBe(2);
    expect(order1Doc.assignedRiderId).toBe(rider.id);
  });

  it('Scenario H: invalid or unauthorized location updates do not refresh heartbeat or overwrite GEO', async () => {
    const { riders, restDoc, customer } = await setupActors(2);
    const [riderA, riderB] = riders;
    const redis = getRedisClient();
    const hbKey = `${ridersService.RIDER_HEARTBEAT_PREFIX}${riderA.id}`;

    await request(app)
      .post(`/api/riders/${riderA.id}/location`)
      .set('Authorization', `Bearer ${riderA.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });
    await redis.expire(hbKey, 5);

    const invalidRequests = [
      request(app)
        .post(`/api/riders/${riderA.id}/location`)
        .set('Authorization', `Bearer ${riderA.token}`)
        .send({ lat: 95, lng: 78.0 }), // lat > 90
      request(app)
        .post(`/api/riders/${riderA.id}/location`)
        .set('Authorization', `Bearer ${riderA.token}`)
        .send({ lat: 27.17, lng: -190 }), // lng < -180
      request(app)
        .post(`/api/riders/${riderA.id}/location`)
        .set('Authorization', `Bearer ${riderA.token}`)
        .send({ lat: 'invalid', lng: 78.0 }), // malformed
      request(app)
        .post(`/api/riders/${riderA.id}/location`)
        .set('Authorization', `Bearer ${riderB.token}`)
        .send({ lat: 0, lng: 0 }), // wrong rider
      request(app)
        .post(`/api/riders/${riderA.id}/location`)
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ lat: 0, lng: 0 }), // wrong role
      request(app)
        .post(`/api/riders/${riderA.id}/location`)
        .send({ lat: 0, lng: 0 }), // unauthenticated
    ];

    const responses = await Promise.all(invalidRequests);
    for (const r of responses) {
      expect(r.status).toBeGreaterThanOrEqual(400);
    }

    // Heartbeat TTL was NOT refreshed and GEO location was NOT overwritten to (0, 0)
    expect(await redis.ttl(hbKey)).toBeLessThanOrEqual(5);
    const pos = await redis.geopos(ridersService.RIDERS_GEO_KEY, riderA.id);
    expect(Number.parseFloat(pos[0][1])).toBeCloseTo(restDoc.location.lat, 3);
  });

  it('Scenario I: Redis failure during location update or dispatch never treats offline riders as online', async () => {
    const { riders, restDoc } = await setupActors(1);
    const rider = riders[0];
    const redis = getRedisClient();

    // 1. Redis pipeline failure on location update returns 503
    const pipelineSpy = vi.spyOn(redis, 'pipeline').mockReturnValueOnce({
      geoadd() {
        return this;
      },
      set() {
        return this;
      },
      exec: async () => [[new Error('Redis connection lost'), null], [null, null]],
    });

    try {
      const failRes = await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });
      expect(failRes.status).toBe(503);
      expect(failRes.body.error.code).toBe('REDIS_LOCATION_ERROR');
    } finally {
      pipelineSpy.mockRestore();
    }

    // 2. Redis GEOSEARCH failure in findNearbyOnlineRiders rejects rather than returning optimistic riders
    const geoSpy = vi
      .spyOn(redis, 'geosearch')
      .mockRejectedValueOnce(new Error('Redis unavailable'));

    try {
      await expect(
        ridersService.findNearbyOnlineRiders({
          lat: restDoc.location.lat,
          lng: restDoc.location.lng,
          radiusKm: 10,
        })
      ).rejects.toThrow('Redis unavailable');
    } finally {
      geoSpy.mockRestore();
    }
  });
});
