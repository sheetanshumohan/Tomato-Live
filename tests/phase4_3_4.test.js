import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const http = require('http');
const request = require('supertest');
const crypto = require('crypto');
const { io: ioClient } = require('socket.io-client');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_3_4';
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
const {
  processOutboxOnce,
  reconcileOrphanReadyOrders,
} = require('../src/modules/dispatch/outboxProcessor');
const { createDispatchWorker } = require('../src/modules/dispatch/dispatch.worker');
const { getDispatchQueue, closeDispatchQueue } = require('../src/modules/dispatch/dispatch.queue');
const { initSocketIO, closeSocketIO } = require('../src/modules/tracking/socket');
const { closeTrackingSubscriber } = require('../src/modules/tracking/tracking.service');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function clearRedisKeys() {
  const redis = getRedisClient();
  await redis.del(ridersService.RIDERS_GEO_KEY);
  const hbKeys = await redis.keys(`${ridersService.RIDER_HEARTBEAT_PREFIX}*`);
  if (hbKeys.length > 0) {
    await redis.del(...hbKeys);
  }
  const queue = getDispatchQueue();
  await queue.obliterate({ force: true });
}

async function seedActors({ riders = 2, restaurants = 1, customers = 1, capacity = 2 } = {}) {
  const res = await request(app).post('/api/eval/actors').send({
    riders,
    restaurants,
    customers,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: capacity,
  });
  expect(res.status).toBe(201);
  return res.body;
}

async function createReadyOrder({ customer, restaurant }) {
  const createRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', `p434-${crypto.randomUUID()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Masala Dosa', quantity: 1, price: 200 }],
    });
  expect(createRes.status).toBe(201);
  const orderId = createRes.body.id;

  await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });

  const acceptRes = await request(app)
    .post(`/api/orders/${orderId}/status`)
    .set('Authorization', `Bearer ${restaurant.token}`)
    .send({ status: 'ACCEPTED' });
  expect(acceptRes.status).toBe(200);

  const readyRes = await request(app)
    .post(`/api/orders/${orderId}/status`)
    .set('Authorization', `Bearer ${restaurant.token}`)
    .send({ status: 'READY' });
  expect(readyRes.status).toBe(200);

  return orderId;
}

async function setRiderLocation(rider, lat, lng, options = {}) {
  if (options.heartbeatTtlSeconds) {
    return ridersService.updateRiderLocation(
      rider.id,
      { lat, lng },
      { id: rider.id, role: 'rider' },
      { heartbeatTtlSeconds: options.heartbeatTtlSeconds }
    );
  }
  const res = await request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send({ lat, lng });
  expect(res.status).toBe(200);
  return res.body;
}

describe('Phase 4.3.4 — Round-Based Rider Dispatch & Notification Reliability', () => {
  beforeAll(async () => {
    await connectDB();
    await connectRedis();
    await User.syncIndexes();
    await Order.syncIndexes();
    await Offer.syncIndexes();
    await OutboxEvent.syncIndexes();
    await IdempotencyKey.syncIndexes();
  });

  afterAll(async () => {
    await closeTrackingSubscriber();
    await closeSocketIO();
    await closeDispatchQueue();
    await disconnectRedis();
    await disconnectDB();
  });

  beforeEach(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      Offer.deleteMany({}),
      OutboxEvent.deleteMany({}),
      IdempotencyKey.deleteMany({}),
    ]);
    await clearRedisKeys();
  });

  it('1–7. rotates through all eligible riders in round 0, advances atomically to round 1, and re-offers Rider 1', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 2, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);
    await setRiderLocation(riders[1], 27.1780, 78.0095);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    const queue = getDispatchQueue();
    const workerHandle = createDispatchWorker({ concurrency: 2 });

    try {
      await processOutboxOnce({
        queue,
        offerExpiryMs: 250,
        retryDelayMs: 400,
        maxRetryDelayMs: 1000,
      });

      // Wait for Round 0 offers (Offer 1 & Offer 2) to expire, advance to Round 1, and create Offer 3
      let offers = [];
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        offers = await Offer.find({ orderId }).sort({ attemptNumber: 1 }).lean();
        if (offers.length >= 3) break;
        await sleep(80);
      }

      expect(offers.length).toBeGreaterThanOrEqual(3);
      expect(offers[0].attemptNumber).toBe(1);
      expect(offers[0].dispatchRound).toBe(0);
      expect(offers[0].riderId).toBe(riders[0].id);

      expect(offers[1].attemptNumber).toBe(2);
      expect(offers[1].dispatchRound).toBe(0);
      expect(offers[1].riderId).toBe(riders[1].id);

      // Round 1 re-offers Rider 1 (least recently offered in Round 0)
      expect(offers[2].attemptNumber).toBe(3);
      expect(offers[2].dispatchRound).toBe(1);
      expect(offers[2].riderId).toBe(riders[0].id);

      const orderDoc = await Order.findOne({ id: orderId }).lean();
      expect(orderDoc.dispatchRound).toBeGreaterThanOrEqual(1);
      expect(await Offer.countDocuments({ orderId, status: 'PENDING' })).toBeLessThanOrEqual(1);
    } finally {
      await workerHandle.close();
    }
  });

  it('8. prefers geographically nearest eligible rider over lastOfferedAt in the next round', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 2, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    // Rider 0 is closer, Rider 1 is farther
    await setRiderLocation(riders[0], 27.1768, 78.0082);
    await setRiderLocation(riders[1], 27.1850, 78.0150);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });

    // Seed expired Round 0 offers where Rider 1 was offered earlier (t-5000) and Rider 0 later (t-1000)
    await Offer.create([
      {
        orderId,
        riderId: riders[1].id,
        status: 'EXPIRED',
        expiresAt: new Date(Date.now() - 4000),
        attemptNumber: 1,
        dispatchRound: 0,
        createdAt: new Date(Date.now() - 5000),
      },
      {
        orderId,
        riderId: riders[0].id,
        status: 'EXPIRED',
        expiresAt: new Date(Date.now() - 500),
        attemptNumber: 2,
        dispatchRound: 0,
        createdAt: new Date(Date.now() - 1000),
      },
    ]);

    await Order.updateOne({ id: orderId }, { $set: { dispatchRound: 1 } });

    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    // Rider 0 is geographically closer, so Rider 0 wins despite Rider 1 having an older lastOfferedAt
    expect(res.offer.riderId).toBe(riders[0].id);
    expect(res.offer.dispatchRound).toBe(1);
    expect(res.offer.attemptNumber).toBe(3);
  });

  it('9–12. older expired offer cannot cause duplicate round advancement and concurrent workers advance round once with no capacity overflow', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 2, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);
    await setRiderLocation(riders[1], 27.1780, 78.0095);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    const [offer1, offer2] = await Offer.create([
      {
        orderId,
        riderId: riders[0].id,
        status: 'EXPIRED',
        expiresAt: new Date(Date.now() - 3000),
        attemptNumber: 1,
        dispatchRound: 0,
      },
      {
        orderId,
        riderId: riders[1].id,
        status: 'EXPIRED',
        expiresAt: new Date(Date.now() - 1000),
        attemptNumber: 2,
        dispatchRound: 0,
      },
    ]);

    const queue = getDispatchQueue();
    // Older offer1 is superseded by offer2 and must NOT schedule/advance dispatch
    const olderSched = await dispatchService.scheduleNextDispatchJob(offer1, { queue });
    expect(olderSched.scheduled).toBe(false);
    expect(olderSched.reason).toBe('SUPERSEDED_BY_NEWER_OFFER');

    // Two concurrent dispatchOrder calls when Round 0 is exhausted: only one advances Round 0 -> 1
    const [d1, d2] = await Promise.all([
      dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false }),
    ]);

    const roundExhaustedCount = [d1, d2].filter((r) => r.reason === 'ROUND_EXHAUSTED').length;
    expect(roundExhaustedCount).toBe(1);

    const orderDoc = await Order.findOne({ id: orderId }).lean();
    expect(orderDoc.dispatchRound).toBe(1);
    expect(orderDoc.dispatchRetryCount).toBe(1);
    expect(await Offer.countDocuments({ orderId, status: 'PENDING' })).toBe(0);
    expect(offer2.status).toBe('EXPIRED');
  });

  it('13. newly online eligible rider receives offer in the current round before round exhaustion', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 2, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    await Offer.create({
      orderId,
      riderId: riders[0].id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 1000),
      attemptNumber: 1,
      dispatchRound: 0,
    });

    // Rider 2 comes online
    await setRiderLocation(riders[1], 27.1790, 78.0100);

    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.offer.riderId).toBe(riders[1].id);
    expect(res.offer.dispatchRound).toBe(0);
  });

  it('14–16. offer persists with no Socket.IO subscriber, GET /offers returns it, Socket.IO reconnect syncs it, and rider accepts it', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });

    // Dispatch with NO Socket.IO rider connected
    const dispatchRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(dispatchRes.dispatched).toBe(true);
    const offerId = dispatchRes.offer.offerId;

    const offerDoc = await Offer.findOne({ offerId }).lean();
    expect(offerDoc.status).toBe('PENDING');
    expect(offerDoc.notificationSentAt).toBeNull();

    // Fallback HTTP GET /api/riders/:id/offers returns it
    const offersHttp = await request(app)
      .get(`/api/riders/${riders[0].id}/offers`)
      .set('Authorization', `Bearer ${riders[0].token}`);
    expect(offersHttp.status).toBe(200);
    expect(offersHttp.body.offers).toEqual([{ offer_id: offerId, order_id: orderId }]);

    // Start Socket.IO server and verify rider reconnect recovers pending offer via offers:sync
    const httpServer = http.createServer(app);
    initSocketIO(httpServer);
    await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve));
    const port = httpServer.address().port;

    const socket = ioClient(`http://127.0.0.1:${port}`, {
      auth: { token: riders[0].token },
      transports: ['websocket'],
    });

    try {
      const syncPayload = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('offers:sync timeout')), 5000);
        socket.on('offers:sync', (data) => {
          clearTimeout(timer);
          resolve(data);
        });
        socket.on('connect_error', reject);
      });

      expect(syncPayload.offers.length).toBe(1);
      expect(syncPayload.offers[0].offer_id).toBe(offerId);
      expect(syncPayload.offers[0].order_id).toBe(orderId);

      // Accept the recovered offer
      const acceptRes = await request(app)
        .post(`/api/riders/${riders[0].id}/offers/${offerId}/accept`)
        .set('Authorization', `Bearer ${riders[0].token}`);
      expect(acceptRes.status).toBe(200);
      expect(acceptRes.body.order.assignedRiderId).toBe(riders[0].id);
    } finally {
      socket.disconnect();
      await closeSocketIO();
      await new Promise((resolve) => httpServer.close(resolve));
    }
  });

  it('17 & 18. excludes riders with expired Redis heartbeat without advancing round, and restores eligibility on fresh update', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082, { heartbeatTtlSeconds: 1 });

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    await sleep(1250);

    const noRiderRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(noRiderRes.dispatched).toBe(false);
    expect(noRiderRes.reason).toBe('NO_ONLINE_RIDERS');

    // Must NOT advance dispatchRound when riders are offline
    const orderAfterOffline = await Order.findOne({ id: orderId }).lean();
    expect(orderAfterOffline.dispatchRound).toBe(0);

    // Fresh location update restores eligibility
    await setRiderLocation(riders[0], 27.1768, 78.0082);
    await Order.updateOne({ id: orderId }, { $set: { nextDispatchRetryAt: new Date(Date.now() - 50) } });

    const recoveredRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(recoveredRes.dispatched).toBe(true);
    expect(recoveredRes.offer.riderId).toBe(riders[0].id);
  });

  it('19 & 20. supports legacy MongoDB documents without dispatchRound and preserves round/retry across worker restart', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const legacyOrderId = crypto.randomUUID();
    await Order.collection.insertOne({
      id: legacyOrderId,
      customerId: customers[0].id,
      restaurantId: restaurants[0].id,
      assignedRiderId: null,
      items: [{ name: 'Legacy Curry', quantity: 1, price: 200 }],
      total: 200,
      status: 'READY',
      paymentStatus: 'SUCCEEDED',
      version: 1,
      createdAt: new Date(),
      updatedAt: new Date(),
    });

    await Offer.collection.insertOne({
      offerId: crypto.randomUUID(),
      orderId: legacyOrderId,
      riderId: riders[0].id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 1000),
      attemptNumber: 1,
      createdAt: new Date(Date.now() - 2000),
      updatedAt: new Date(Date.now() - 1000),
    });

    const queue = getDispatchQueue();
    const res1 = await dispatchService.dispatchOrder(legacyOrderId, {
      queue,
      retryDelayMs: 500,
      maxRetryDelayMs: 2000,
    });
    expect(res1.dispatched).toBe(false);
    expect(res1.reason).toBe('ROUND_EXHAUSTED');
    expect(res1.dispatchRound).toBe(1);

    // Simulate queue loss & worker restart
    await queue.obliterate({ force: true });
    await Order.updateOne({ id: legacyOrderId }, { $set: { nextDispatchRetryAt: new Date(Date.now() - 50) } });

    const rec = await reconcileOrphanReadyOrders({ queue });
    expect(rec.reconciled).toBe(1);

    const worker = createDispatchWorker({ concurrency: 1 });
    try {
      let round1Offer = null;
      const deadline = Date.now() + 5000;
      while (Date.now() < deadline) {
        round1Offer = await Offer.findOne({ orderId: legacyOrderId, dispatchRound: 1, status: 'PENDING' }).lean();
        if (round1Offer) break;
        await sleep(50);
      }
      expect(round1Offer).toBeTruthy();
      expect(round1Offer.riderId).toBe(riders[0].id);
      expect(round1Offer.attemptNumber).toBe(2);
    } finally {
      await worker.close();
    }
  });
});
