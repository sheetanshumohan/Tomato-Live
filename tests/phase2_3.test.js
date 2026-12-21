import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');
const { Worker } = require('bullmq');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase2_3';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis, getRedisClient, createRedisClient } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { Offer } = require('../src/models/Offer');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { OutboxEvent } = require('../src/models/OutboxEvent');
const ridersService = require('../src/modules/riders/riders.service');
const ordersService = require('../src/modules/orders/orders.service');
const dispatchService = require('../src/modules/dispatch/dispatch.service');
const { recoverDispatchState } = require('../src/modules/dispatch/outboxProcessor');
const { createDispatchWorker } = require('../src/modules/dispatch/dispatch.worker');
const {
  getDispatchQueue,
  closeDispatchQueue,
  DISPATCH_QUEUE_NAME,
} = require('../src/modules/dispatch/dispatch.queue');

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

async function setupScenario({ riders = 2, capacity = 2 } = {}) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders,
    restaurants: 1,
    customers: 1,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: capacity,
  });
  const restaurant = evalRes.body.restaurants[0];
  const customer = evalRes.body.customers[0];
  const restDoc = await User.findOne({ id: restaurant.id });

  await Promise.all(
    evalRes.body.riders.map((r, idx) =>
      request(app)
        .post(`/api/riders/${r.id}/location`)
        .set('Authorization', `Bearer ${r.token}`)
        .send({
          lat: restDoc.location.lat + idx * 0.005,
          lng: restDoc.location.lng + idx * 0.005,
        })
    )
  );

  return {
    riders: evalRes.body.riders,
    restaurant,
    customer,
    restDoc,
  };
}

async function createReadyOrder({ customer, restaurant, key }) {
  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
    });
  expect(orderRes.status).toBe(201);
  const orderId = orderRes.body.id;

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

describe('Phase 2.3 — Completed BullMQ Job State Verification', () => {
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
    await closeDispatchQueue();
    await disconnectRedis();
    await disconnectDB();
  });

  it('1. early expiration job completes without expiring offer; recovery schedules a replacement', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 2 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'early-exp-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 180,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    // Run an early expire-offer job (before expiresAt): returns { expired: false } and marks BullMQ job completed
    const queue = getDispatchQueue();
    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      await queue.add(
        'expire-offer',
        { offerId, orderId, offerExpiryMs: 180 },
        { jobId: `expire-${offerId}` }
      );

      for (let i = 0; i < 20; i += 1) {
        await sleep(30);
        const j = await queue.getJob(`expire-${offerId}`);
        if (j && (await j.getState()) === 'completed') break;
      }

      const stillPending = await Offer.findOne({ offerId });
      expect(stillPending.status).toBe('PENDING');

      // Wait past expiresAt, then run recovery -> must detect completed job didn't expire PENDING offer & schedule gen-1
      await sleep(200);
      const recovery = await recoverDispatchState({ offerExpiryMs: 180 });
      expect(recovery.recoveredExpiryJobs).toBe(1);

      let nextOffer = null;
      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        nextOffer = await Offer.findOne({ orderId, riderId: riders[1].id, status: 'PENDING' });
        if (nextOffer) break;
      }
      expect(nextOffer).toBeTruthy();

      const oldOffer = await Offer.findOne({ offerId });
      expect(oldOffer.status).toBe('EXPIRED');
      expect(oldOffer.expiryJobGeneration).toBe(1);
    } finally {
      await worker.close();
    }
  });

  it('2. offer already EXPIRED does not receive unnecessary expiry jobs', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'already-exp-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 50,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    await sleep(70);
    await dispatchService.expireOffer(offerId, { scheduleQueueJobs: false });

    const res = await dispatchService.scheduleOfferExpiryJob({ offerId });
    expect(res.scheduled).toBe(false);
    expect(res.skipped).toBe(true);
    expect(res.reason).toBe('OFFER_EXPIRED');

    const queue = getDispatchQueue();
    const active = await queue.getJobs(['waiting', 'delayed', 'active']);
    expect(active.filter((j) => j.name === 'expire-offer' && j.data.offerId === offerId).length).toBe(0);
  });

  it('3. accepted offer never receives a replacement expiration job', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'acc-no-exp-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    await dispatchService.acceptOffer(riders[0].id, offerId);

    const res = await dispatchService.scheduleOfferExpiryJob({ offerId });
    expect(res.scheduled).toBe(false);
    expect(res.skipped).toBe(true);
    expect(res.reason).toBe('OFFER_ACCEPTED');

    const queue = getDispatchQueue();
    const active = await queue.getJobs(['waiting', 'delayed', 'active']);
    expect(active.filter((j) => j.name === 'expire-offer' && j.data.offerId === offerId).length).toBe(0);
  });

  it('4. cancelled offer never receives a replacement expiration job', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'can-no-exp-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    await ordersService.updateOrderStatus(orderId, 'CANCELLED', 'Cancelled', {
      id: restaurant.id,
      role: 'restaurant',
    });

    const res = await dispatchService.scheduleOfferExpiryJob({ offerId });
    expect(res.scheduled).toBe(false);
    expect(res.skipped).toBe(true);
    expect(res.reason).toBe('OFFER_CANCELLED');

    const queue = getDispatchQueue();
    const active = await queue.getJobs(['waiting', 'delayed', 'active']);
    expect(active.filter((j) => j.name === 'expire-offer' && j.data.offerId === offerId).length).toBe(0);
  });

  it('5. completed next-dispatch job with no assignment or pending offer triggers recovery', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 2 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'comp-next-rec-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 50,
      scheduleQueueJobs: false,
    });
    await sleep(70);
    await dispatchService.expireOffer(dispatchRes.offer.offerId, { scheduleQueueJobs: false });

    // Create a completed dispatch-<orderId>-attempt-2 job that did NOT create a pending offer
    const queue = getDispatchQueue();
    const jobId = `dispatch-${orderId}-attempt-2`;
    const noopConn = createRedisClient();
    const noopWorker = new Worker(
      DISPATCH_QUEUE_NAME,
      async () => ({ dispatched: false, simulatedNoop: true }),
      { connection: noopConn }
    );
    await queue.add('dispatch-order', { orderId }, { jobId });
    for (let i = 0; i < 20; i += 1) {
      await sleep(30);
      const j = await queue.getJob(jobId);
      if (j && (await j.getState()) === 'completed') break;
    }
    await noopWorker.close();
    await noopConn.quit();

    await Offer.updateOne(
      { offerId: dispatchRes.offer.offerId },
      { $set: { nextDispatchScheduledAt: new Date() } }
    );

    const recovery = await recoverDispatchState({ offerExpiryMs: 5000 });
    expect(recovery.recoveredNextDispatches).toBe(1);

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      let nextOffer = null;
      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        nextOffer = await Offer.findOne({ orderId, riderId: riders[1].id, status: 'PENDING' });
        if (nextOffer) break;
      }
      expect(nextOffer).toBeTruthy();
    } finally {
      await worker.close();
    }
  });

  it('6. completed next-dispatch job with a valid pending offer does not duplicate dispatch', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 2 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'comp-next-valid-1' });

    const d1 = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 50,
      scheduleQueueJobs: false,
    });
    await sleep(70);
    await dispatchService.expireOffer(d1.offer.offerId, { scheduleQueueJobs: false });

    // Simulate dispatch-<orderId>-attempt-2 completed AND created rider[1] PENDING offer
    const queue = getDispatchQueue();
    const jobId = `dispatch-${orderId}-attempt-2`;
    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      await queue.add('dispatch-order', { orderId, offerExpiryMs: 5000 }, { jobId });
      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        const offer2 = await Offer.findOne({ orderId, riderId: riders[1].id, status: 'PENDING' });
        if (offer2) break;
      }
    } finally {
      await worker.close();
    }

    await Offer.updateOne(
      { offerId: d1.offer.offerId },
      { $set: { nextDispatchScheduledAt: new Date() } }
    );

    const recovery = await recoverDispatchState({ offerExpiryMs: 5000 });
    expect(recovery.recoveredNextDispatches).toBe(0);

    const pendingOffers = await Offer.countDocuments({ orderId, status: 'PENDING' });
    expect(pendingOffers).toBe(1);
  });

  it('7. parallel recovery pollers do not create duplicate active jobs after completed early expiry', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'par-rec-comp-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 120,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    // Simulate completed early expiry job
    const queue = getDispatchQueue();
    const worker = createDispatchWorker({ concurrency: 1 });
    try {
      await queue.add('expire-offer', { offerId, orderId }, { jobId: `expire-${offerId}` });
      for (let i = 0; i < 20; i += 1) {
        await sleep(30);
        const j = await queue.getJob(`expire-${offerId}`);
        if (j && (await j.getState()) === 'completed') break;
      }
    } finally {
      await worker.close();
    }

    // Wait past expiresAt, then run 4 parallel recovery pollers
    await sleep(150);
    const recoveries = await Promise.all([
      recoverDispatchState(),
      recoverDispatchState(),
      recoverDispatchState(),
      recoverDispatchState(),
    ]);

    const totalRecovered = recoveries.reduce((s, r) => s + r.recoveredExpiryJobs, 0);
    expect(totalRecovered).toBe(1);

    const activeExpiryJobs = (await queue.getJobs(['waiting', 'delayed', 'active'])).filter(
      (j) => j.name === 'expire-offer' && j.data.offerId === offerId
    );
    expect(activeExpiryJobs.length).toBe(1);
  });
});
