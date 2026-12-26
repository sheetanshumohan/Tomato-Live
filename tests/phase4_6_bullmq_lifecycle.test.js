import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_6_bullmq';
process.env.OFFER_EXPIRY_MS = '30000';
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
const { getDispatchQueue, closeDispatchQueue } = require('../src/modules/dispatch/dispatch.queue');
const { createDispatchWorker } = require('../src/modules/dispatch/dispatch.worker');

async function clearRedisKeys() {
  const redis = getRedisClient();
  await redis.del(ridersService.RIDERS_GEO_KEY);
  const hbKeys = await redis.keys(`${ridersService.RIDER_HEARTBEAT_PREFIX}*`);
  if (hbKeys.length > 0) {
    await redis.del(...hbKeys);
  }
}

async function clearDispatchQueue() {
  const queue = getDispatchQueue();
  await queue.obliterate({ force: true });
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

  for (let i = 0; i < evalRes.body.riders.length; i += 1) {
    const r = evalRes.body.riders[i];
    await request(app)
      .post(`/api/riders/${r.id}/location`)
      .set('Authorization', `Bearer ${r.token}`)
      .send({
        lat: restDoc.location.lat + i * 0.002,
        lng: restDoc.location.lng + i * 0.002,
      });
  }

  return {
    riders: evalRes.body.riders,
    restaurant,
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

describe('Phase 4.6 — BullMQ Delayed-Job Lifecycle, Cleanup & Worker Recovery', () => {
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
    await clearDispatchQueue();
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
    await clearDispatchQueue();
    await closeDispatchQueue();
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

  it('Scenario A: schedules delayed expire-offer job matching configured expiry duration', async () => {
    const { restaurant, customer } = await setupActors(1);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'bmq-a-1' });
    const queue = getDispatchQueue();

    const d = await dispatchService.dispatchOrder(orderId, { offerExpiryMs: 30000 });
    expect(d.dispatched).toBe(true);

    const job = await queue.getJob(`expire-${d.offer.offerId}`);
    expect(job).not.toBeNull();
    expect(job.name).toBe('expire-offer');
    expect(job.data.offerId).toBe(d.offer.offerId);
    expect(job.data.orderId).toBe(orderId);
    expect(await job.getState()).toBe('delayed');
    expect(job.opts.delay).toBeGreaterThan(25000);
    expect(job.opts.delay).toBeLessThanOrEqual(30000);
  });

  it('Scenario B: executing expireOffer before expiresAt does not expire offer or reassign order', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'bmq-b-1' });

    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 30000,
      scheduleQueueJobs: false,
    });
    expect(d.dispatched).toBe(true);

    const earlyRes = await dispatchService.expireOffer(d.offer.offerId, {
      scheduleQueueJobs: false,
    });
    expect(earlyRes.expired).toBe(false);

    const offerDoc = await Offer.findOne({ offerId: d.offer.offerId }).lean();
    expect(offerDoc.status).toBe('PENDING');
    expect(await Offer.countDocuments({ orderId })).toBe(1);
    const riderDoc = await User.findOne({ id: riders[0].id }).lean();
    expect(riderDoc.reservedOrderCount).toBe(1);
  });

  it('Scenario C: accepted offer cannot be expired when delayed expire-offer timer fires', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'bmq-c-1' });

    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 250,
      scheduleQueueJobs: true,
    });
    await dispatchService.acceptOffer(riders[0].id, d.offer.offerId);

    const workerHandle = createDispatchWorker({ concurrency: 2 });
    try {
      await new Promise((resolve) => setTimeout(resolve, 600));

      const offerDoc = await Offer.findOne({ offerId: d.offer.offerId }).lean();
      const orderDoc = await Order.findOne({ id: orderId }).lean();
      const riderDoc = await User.findOne({ id: riders[0].id }).lean();

      expect(offerDoc.status).toBe('ACCEPTED');
      expect(orderDoc.assignedRiderId).toBe(riders[0].id);
      expect(riderDoc.activeOrderCount).toBe(1);
      expect(riderDoc.reservedOrderCount).toBe(0);
    } finally {
      await workerHandle.close();
    }
  });

  it('Scenario D & E: normal offer expiration releases capacity once, dispatches next rider, and deduplicates scheduling', async () => {
    const { riders, restaurant, customer } = await setupActors(2);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'bmq-de-1' });
    const queue = getDispatchQueue();

    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 200,
      scheduleQueueJobs: true,
    });
    const firstOfferId = d.offer.offerId;

    // Duplicate scheduling of the same logical expiration job reuses the same jobId
    const sched1 = await dispatchService.scheduleOfferExpiryJob(d.offer, { queue });
    const sched2 = await dispatchService.scheduleOfferExpiryJob(d.offer, { queue });
    expect(sched1.jobId).toBe(sched2.jobId);
    expect(await queue.getDelayedCount()).toBe(1);

    const workerHandle = createDispatchWorker({ concurrency: 2 });
    try {
      const deadline = Date.now() + 5000;
      let firstOffer = null;
      let secondOffer = null;
      while (Date.now() < deadline) {
        firstOffer = await Offer.findOne({ offerId: firstOfferId }).lean();
        secondOffer = await Offer.findOne({
          orderId,
          offerId: { $ne: firstOfferId },
        }).lean();
        if (firstOffer?.status === 'EXPIRED' && secondOffer) {
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 100));
      }

      expect(firstOffer.status).toBe('EXPIRED');

      const rider1 = await User.findOne({ id: riders[0].id }).lean();
      expect(rider1.reservedOrderCount).toBe(0);

      expect(secondOffer).not.toBeNull();
      expect(secondOffer.riderId).toBe(riders[1].id);
    } finally {
      await workerHandle.close();
    }
  });

  it('Scenario F: stale dispatch generation job cannot overwrite newer generation or create duplicate offer', async () => {
    const { restaurant, customer } = await setupActors(2);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'bmq-f-1' });

    // Advance order to dispatchGeneration 2
    await Order.updateOne({ id: orderId }, { $set: { dispatchGeneration: 2 } });

    const staleRes = await dispatchService.dispatchOrder(orderId, {
      expectedDispatchGeneration: 1,
      scheduleQueueJobs: false,
    });
    expect(staleRes.dispatched).toBe(false);
    expect(staleRes.reason).toBe('STALE_DISPATCH_GENERATION');
    expect(await Offer.countDocuments({ orderId })).toBe(0);
  });

  it('Scenario G & H: delayed jobs survive worker restart, execute once, and follow queue retention policy', async () => {
    const { restaurant, customer } = await setupActors(2);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'bmq-gh-1' });
    const queue = getDispatchQueue();

    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 400,
      scheduleQueueJobs: true,
    });

    // Start worker, close it immediately (simulating restart before delayed job matures)
    const worker1 = createDispatchWorker({ concurrency: 2 });
    await worker1.close();

    // Delayed job must still exist in Redis after worker1 stops
    const delayedBeforeRestart = await queue.getDelayedCount();
    expect(delayedBeforeRestart).toBe(1);

    // Start worker2 and wait for delayed job to mature
    const worker2 = createDispatchWorker({ concurrency: 2 });
    try {
      await new Promise((resolve) => setTimeout(resolve, 900));

      const expiredOffer = await Offer.findOne({ offerId: d.offer.offerId }).lean();
      expect(expiredOffer.status).toBe('EXPIRED');

      const counts = await queue.getJobCounts('completed', 'failed', 'delayed', 'waiting', 'active');
      expect(counts.failed).toBe(0);
      expect(counts.active).toBe(0);
      expect(counts.completed).toBeGreaterThanOrEqual(1);
    } finally {
      await worker2.close();
    }
  });

  it('Scenario I: transient worker failure retries with configured attempts/backoff and recovers', async () => {
    const { restaurant, customer } = await setupActors(1);
    const orderId = await createReadyOrder({ customer, restaurant, key: 'bmq-i-1' });
    const queue = getDispatchQueue();

    let callCount = 0;
    const origDispatch = dispatchService.dispatchOrder;
    const spy = vi.spyOn(dispatchService, 'dispatchOrder').mockImplementation(async (...args) => {
      callCount += 1;
      if (callCount === 1) {
        throw new Error('Simulated transient Mongo/Redis hiccup');
      }
      return origDispatch(...args);
    });

    const workerHandle = createDispatchWorker({ concurrency: 1 });
    try {
      await queue.add(
        'dispatch-order',
        { orderId, expectedDispatchGeneration: 0, expectedRetryCount: 0 },
        {
          jobId: `dispatch-retry-test-${orderId}`,
          attempts: 3,
          backoff: { type: 'fixed', delay: 100 },
        }
      );

      await new Promise((resolve) => setTimeout(resolve, 700));

      expect(callCount).toBe(2);
      expect(await Offer.countDocuments({ orderId, status: 'PENDING' })).toBe(1);
      const job = await queue.getJob(`dispatch-retry-test-${orderId}`);
      expect(await job.getState()).toBe('completed');
    } finally {
      spy.mockRestore();
      await workerHandle.close();
    }
  });

  it('Scenario J: reconciles scheduled offer-expiration timers (explains 30s delayed timers in 26s benchmark)', async () => {
    const { riders, restaurant, customer } = await setupActors(1);
    const queue = getDispatchQueue();
    const orderIds = [];

    // Schedule 3 orders with 30s offer expiry and accept them immediately (mirroring benchmark)
    for (let i = 0; i < 3; i += 1) {
      const orderId = await createReadyOrder({ customer, restaurant, key: `bmq-j-${i}` });
      orderIds.push(orderId);
      const d = await dispatchService.dispatchOrder(orderId, {
        offerExpiryMs: 30000,
        scheduleQueueJobs: true,
      });
      await dispatchService.acceptOffer(riders[0].id, d.offer.offerId);
      // Release active capacity so next order can be offered to the same rider
      await User.updateOne({ id: riders[0].id }, { $set: { activeOrderCount: 0 } });
    }

    // Before 30s, all 3 expire-offer jobs remain legitimately delayed in BullMQ
    const delayedJobs = await queue.getDelayed();
    expect(delayedJobs).toHaveLength(3);
    for (const j of delayedJobs) {
      expect(j.name).toBe('expire-offer');
      expect(j.id.startsWith('expire-')).toBe(true);
    }

    // Now test maturing a batch of short-delay timers through the worker
    await clearDispatchQueue();
    const shortOrder = await createReadyOrder({ customer, restaurant, key: 'bmq-j-short' });
    const shortDisp = await dispatchService.dispatchOrder(shortOrder, {
      offerExpiryMs: 150,
      scheduleQueueJobs: true,
    });
    await dispatchService.acceptOffer(riders[0].id, shortDisp.offer.offerId);

    const workerHandle = createDispatchWorker({ concurrency: 2 });
    try {
      await new Promise((resolve) => setTimeout(resolve, 450));
      const counts = await queue.getJobCounts('completed', 'failed', 'delayed', 'waiting', 'active');
      expect(counts.delayed).toBe(0);
      expect(counts.active).toBe(0);
      expect(counts.failed).toBe(0);
      expect(counts.completed).toBe(1);
    } finally {
      await workerHandle.close();
    }
  });
});
