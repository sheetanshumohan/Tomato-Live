import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');
const crypto = require('crypto');
const mongoose = require('mongoose');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_3_1';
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
  recoverDispatchState,
  reconcileOrphanReadyOrders,
} = require('../src/modules/dispatch/outboxProcessor');
const { createDispatchWorker } = require('../src/modules/dispatch/dispatch.worker');
const { getDispatchQueue, closeDispatchQueue } = require('../src/modules/dispatch/dispatch.queue');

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
    .set('Idempotency-Key', `p431-${crypto.randomUUID()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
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

async function setRiderLocation(rider, lat, lng) {
  const res = await request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send({ lat, lng });
  expect(res.status).toBe(200);
}

describe('Phase 4.3.1 — Dispatch Retry Generation Churn & Durable Backoff', () => {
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

  it('1–7. two offers expire, no riders remain: schedules exactly one bounded delayed retry without 500ms generation churn across repeated polls', async () => {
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
        retryDelayMs: 3000,
        maxRetryDelayMs: 30000,
      });

      // Wait for Offer 1 + Offer 2 to be created and expire, and attempt-3 to schedule delayed retry
      let offers = [];
      let delayedRetries = [];
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        offers = await Offer.find({ orderId }).sort({ attemptNumber: 1 }).lean();
        const delayed = await queue.getJobs(['delayed']);
        delayedRetries = delayed.filter(
          (j) => j && j.name === 'dispatch-order' && j.data?.orderId === orderId
        );
        if (
          offers.length === 2 &&
          offers.every((o) => o.status === 'EXPIRED') &&
          delayedRetries.length === 1
        ) {
          break;
        }
        await sleep(100);
      }

      expect(offers.length).toBe(2);
      expect(offers[0].attemptNumber).toBe(1);
      expect(offers[0].status).toBe('EXPIRED');
      expect(offers[1].attemptNumber).toBe(2);
      expect(offers[1].status).toBe('EXPIRED');
      expect(delayedRetries.length).toBe(1);

      const orderBeforePolls = await Order.findOne({ id: orderId }).lean();
      const offer2BeforePolls = await Offer.findOne({ offerId: offers[1].offerId }).lean();
      const initialDispatchGen = orderBeforePolls.dispatchGeneration;
      const initialNextGen = offer2BeforePolls.nextDispatchGeneration;
      expect(orderBeforePolls.dispatchRetryCount).toBe(1);
      expect(new Date(orderBeforePolls.nextDispatchRetryAt).getTime()).toBeGreaterThan(Date.now());

      // Simulate 10 consecutive 500ms polling cycles
      for (let i = 0; i < 10; i += 1) {
        await recoverDispatchState({ queue, retryDelayMs: 3000, maxRetryDelayMs: 30000 });
        await reconcileOrphanReadyOrders({ queue, retryDelayMs: 3000, maxRetryDelayMs: 30000 });
      }

      const orderAfterPolls = await Order.findOne({ id: orderId }).lean();
      const offer2AfterPolls = await Offer.findOne({ offerId: offers[1].offerId }).lean();
      const delayedAfterPolls = (await queue.getJobs(['delayed'])).filter(
        (j) => j && j.name === 'dispatch-order' && j.data?.orderId === orderId
      );

      // Generation counters must NOT churn during polling
      expect(orderAfterPolls.dispatchGeneration).toBe(initialDispatchGen);
      expect(offer2AfterPolls.nextDispatchGeneration).toBe(initialNextGen);
      expect(delayedAfterPolls.length).toBe(1);
    } finally {
      await workerHandle.close();
    }
  });

  it('8 & 9. reproduces retained completed retry job in Redis and verifies next exponential backoff retry is actually scheduled', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    const queue = getDispatchQueue();

    // Seed a retained 'completed' legacy retry job AND simulate Offer 1 expired
    const legacyCompletedJob = await queue.add(
      'dispatch-order',
      { orderId, retryCount: 1 },
      { jobId: `dispatch-retry-${orderId}-1` }
    );
    const dummyWorker = createDispatchWorker({ concurrency: 1 });
    try {
      // Wait for dummyWorker to run and complete (creates Offer 1)
      let offer1 = null;
      const deadline = Date.now() + 5000;
      while (Date.now() < deadline) {
        const job = await queue.getJob(legacyCompletedJob.id);
        if (job && (await job.getState()) === 'completed') {
          offer1 = await Offer.findOne({ orderId, status: 'PENDING' }).lean();
          if (offer1) break;
        }
        await sleep(50);
      }
      expect(offer1).toBeTruthy();

      // Expire Offer 1
      await Offer.updateOne({ offerId: offer1.offerId }, { $set: { expiresAt: new Date(Date.now() - 1000) } });
      await dispatchService.expireOffer(offer1.offerId, {
        queue,
        scheduleQueueJobs: false,
      });
    } finally {
      await dummyWorker.close();
    }

    // Rider 1 goes offline so consecutive retries exercise exponential backoff despite retained legacy completed job
    await getRedisClient().del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${riders[0].id}`);

    // Now run dispatchOrder twice with NO_ONLINE_RIDERS
    const res1 = await dispatchService.dispatchOrder(orderId, {
      queue,
      retryDelayMs: 3000,
      maxRetryDelayMs: 30000,
    });
    expect(res1.dispatched).toBe(false);
    expect(res1.reason).toBe('NO_ONLINE_RIDERS');
    expect(res1.retryCount).toBe(1);
    expect(res1.retryDelayMs).toBe(3000);

    // Simulate 3s cooldown elapsing before retry 2 fires
    await Order.updateOne({ id: orderId }, { $set: { nextDispatchRetryAt: new Date(Date.now() - 50) } });

    const res2 = await dispatchService.dispatchOrder(orderId, {
      queue,
      retryDelayMs: 3000,
      maxRetryDelayMs: 30000,
    });
    expect(res2.dispatched).toBe(false);
    expect(res2.retryCount).toBe(2);
    expect(res2.retryDelayMs).toBe(6000); // Exponential backoff preserved!

    const delayedJobs = (await queue.getJobs(['delayed'])).filter(
      (j) => j && j.name === 'dispatch-order' && j.data?.orderId === orderId
    );
    expect(delayedJobs.length).toBe(2);
    expect(delayedJobs.some((j) => j.id === `dispatch-retry-${orderId}-round-0-gen-0-r-1`)).toBe(true);
    expect(delayedJobs.some((j) => j.id === `dispatch-retry-${orderId}-round-0-gen-0-r-2`)).toBe(true);
  });

  it('10. rejects stale dispatchGeneration and stale retryCount jobs without creating offers', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    await Order.updateOne({ id: orderId }, { $set: { dispatchGeneration: 5, dispatchRetryCount: 3 } });

    const staleGenRes = await dispatchService.dispatchOrder(orderId, {
      expectedDispatchGeneration: 4,
      scheduleQueueJobs: false,
    });
    expect(staleGenRes.dispatched).toBe(false);
    expect(staleGenRes.reason).toBe('STALE_DISPATCH_GENERATION');

    const staleRetryRes = await dispatchService.dispatchOrder(orderId, {
      expectedDispatchGeneration: 5,
      expectedRetryCount: 2,
      scheduleQueueJobs: false,
    });
    expect(staleRetryRes.dispatched).toBe(false);
    expect(staleRetryRes.reason).toBe('STALE_RETRY_GENERATION');

    expect(await Offer.countDocuments({ orderId })).toBe(0);
  });

  it('11 & 12. when a new eligible rider appears later, subsequent retry creates a new offer with zero double assignment or capacity overflow', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 2, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    // Only Rider 1 is online initially
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    const queue = getDispatchQueue();
    const workerHandle = createDispatchWorker({ concurrency: 2 });

    try {
      await processOutboxOnce({
        queue,
        offerExpiryMs: 250,
        retryDelayMs: 600,
        maxRetryDelayMs: 2000,
      });

      // Wait for Offer 1 to expire and retry job to be scheduled
      const deadline1 = Date.now() + 5000;
      while (Date.now() < deadline1) {
        const ord = await Order.findOne({ id: orderId }).lean();
        if (ord.dispatchRetryCount >= 1) break;
        await sleep(50);
      }

      // Now Rider 2 comes online!
      await setRiderLocation(riders[1], 27.1770, 78.0085);

      // Wait for delayed retry to fire and create Offer 2 for Rider 2
      let offer2 = null;
      const deadline2 = Date.now() + 5000;
      while (Date.now() < deadline2) {
        offer2 = await Offer.findOne({ orderId, riderId: riders[1].id, status: 'PENDING' }).lean();
        if (offer2) break;
        await sleep(50);
      }

      expect(offer2).toBeTruthy();

      const acceptRes = await request(app)
        .post(`/api/riders/${riders[1].id}/offers/${offer2.offerId}/accept`)
        .set('Authorization', `Bearer ${riders[1].token}`);
      expect(acceptRes.status).toBe(200);

      const finalOrder = await Order.findOne({ id: orderId }).lean();
      const acceptedOffers = await Offer.countDocuments({ orderId, status: 'ACCEPTED' });
      const rider2Doc = await User.findOne({ id: riders[1].id }).lean();

      expect(finalOrder.assignedRiderId).toBe(riders[1].id);
      expect(finalOrder.dispatchRetryCount).toBe(0);
      expect(finalOrder.nextDispatchRetryAt).toBeNull();
      expect(acceptedOffers).toBe(1);
      expect(rider2Doc.activeOrderCount).toBe(1);
      expect(rider2Doc.reservedOrderCount).toBe(0);
    } finally {
      await workerHandle.close();
    }
  });

  it('13. simulates worker restart/recovery preserving persisted retry state without resetting backoff to zero', async () => {
    const { restaurants, customers } = await seedActors({ riders: 0, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    const queue = getDispatchQueue();
    await processOutboxOnce({ queue });

    // Worker 1 processes retry 1 -> retryCount=1, nextDispatchRetryAt in past to simulate elapsed cooldown after restart
    await dispatchService.dispatchOrder(orderId, {
      queue,
      retryDelayMs: 3000,
      maxRetryDelayMs: 30000,
    });
    await queue.obliterate({ force: true }); // Simulate lost queue state before restart
    await Order.updateOne({ id: orderId }, { $set: { nextDispatchRetryAt: new Date(Date.now() - 100) } });

    // Worker 2 restarts and reconciles orphan READY order -> preserves dispatchRetryCount=1!
    const rec = await reconcileOrphanReadyOrders({
      queue,
      retryDelayMs: 3000,
      maxRetryDelayMs: 30000,
    });
    expect(rec.reconciled).toBe(1);

    const worker2 = createDispatchWorker({ concurrency: 1 });
    try {
      const deadline = Date.now() + 5000;
      let updatedOrder = null;
      while (Date.now() < deadline) {
        updatedOrder = await Order.findOne({ id: orderId }).lean();
        if (updatedOrder.dispatchRetryCount >= 2) break;
        await sleep(50);
      }
      expect(updatedOrder.dispatchRetryCount).toBe(2);
    } finally {
      await worker2.close();
    }
  });

  it('14. Phase 4.3.2: raw legacy MongoDB order without dispatchRetryCount or nextDispatchRetryAt safely claims retryCount 1', async () => {
    const { restaurants, customers } = await seedActors({ riders: 0, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });

    const legacyOrderId = crypto.randomUUID();
    // Insert directly into MongoDB collection WITHOUT dispatchRetryCount, nextDispatchRetryAt, or dispatchGeneration
    await Order.collection.insertOne({
      id: legacyOrderId,
      customerId: customers[0].id,
      restaurantId: restaurants[0].id,
      assignedRiderId: null,
      items: [{ name: 'Legacy Meal', quantity: 1, price: 200 }],
      total: 200,
      status: 'READY',
      paymentStatus: 'SUCCEEDED',
      version: 1,
      createdAt: new Date(),
      updatedAt: new Date(),
    });

    const rawBefore = await Order.collection.findOne({ id: legacyOrderId });
    expect('dispatchRetryCount' in rawBefore).toBe(false);
    expect('nextDispatchRetryAt' in rawBefore).toBe(false);

    const queue = getDispatchQueue();
    const res = await dispatchService.dispatchOrder(legacyOrderId, {
      queue,
      retryDelayMs: 3000,
      maxRetryDelayMs: 30000,
    });

    expect(res.dispatched).toBe(false);
    expect(res.reason).toBe('NO_ONLINE_RIDERS');
    expect(res.retryCount).toBe(1);

    const rawAfter = await Order.collection.findOne({ id: legacyOrderId });
    expect(rawAfter.dispatchRetryCount).toBe(1);
    expect(rawAfter.nextDispatchRetryAt).toBeTruthy();

    const delayed = (await queue.getJobs(['delayed'])).filter(
      (j) => j && j.name === 'dispatch-order' && j.data?.orderId === legacyOrderId
    );
    expect(delayed.length).toBe(1);
    expect(delayed[0].id).toBe(`dispatch-retry-${legacyOrderId}-round-0-gen-0-r-1`);
  });

  it('15. Phase 4.3.2: scheduleNextDispatchJob carries expectedDispatchGeneration/expectedRetryCount and premature cooldown is enforced', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    await Order.updateOne({ id: orderId }, { $set: { dispatchGeneration: 4, dispatchRetryCount: 2 } });

    const expiredOffer = await Offer.create({
      orderId,
      riderId: riders[0].id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 1000),
      attemptNumber: 1,
    });

    const queue = getDispatchQueue();
    const schedRes = await dispatchService.scheduleNextDispatchJob(expiredOffer, { queue });
    expect(schedRes.scheduled).toBe(true);

    const job = await queue.getJob(schedRes.jobId);
    expect(job.data.expectedDispatchGeneration).toBe(4);
    expect(job.data.expectedRetryCount).toBe(2);

    // If order dispatchGeneration changes before job runs, stale recovery job is rejected
    await Order.updateOne({ id: orderId }, { $set: { dispatchGeneration: 5 } });
    const staleOutcome = await dispatchService.dispatchOrder(orderId, {
      expectedDispatchGeneration: job.data.expectedDispatchGeneration,
      expectedRetryCount: job.data.expectedRetryCount,
      scheduleQueueJobs: false,
    });
    expect(staleOutcome.dispatched).toBe(false);
    expect(staleOutcome.reason).toBe('STALE_DISPATCH_GENERATION');

    // Premature job cannot bypass active nextDispatchRetryAt cooldown
    await Order.updateOne(
      { id: orderId },
      { $set: { nextDispatchRetryAt: new Date(Date.now() + 10_000) } }
    );
    const cooldownOutcome = await dispatchService.dispatchOrder(orderId, {
      expectedDispatchGeneration: 5,
      expectedRetryCount: 2,
      scheduleQueueJobs: false,
    });
    expect(cooldownOutcome.dispatched).toBe(false);
    expect(cooldownOutcome.reason).toBe('RETRY_COOLDOWN_ACTIVE');
    expect(await Offer.countDocuments({ orderId, status: 'PENDING' })).toBe(0);
  });

  it('16. Phase 4.3.3: atomic transactional fencing rejects dispatchGeneration or retryCount changed after initial read', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    await Order.updateOne({ id: orderId }, { $set: { dispatchGeneration: 2, dispatchRetryCount: 1 } });

    // Case A: dispatchGeneration bumps after initial Order.findOne read, before transaction
    const origStartSession = mongoose.startSession.bind(mongoose);
    const spyA = vi.spyOn(mongoose, 'startSession').mockImplementationOnce(async (...args) => {
      await Order.updateOne({ id: orderId }, { $set: { dispatchGeneration: 3 } });
      return origStartSession(...args);
    });

    const resA = await dispatchService.dispatchOrder(orderId, {
      expectedDispatchGeneration: 2,
      expectedRetryCount: 1,
      scheduleQueueJobs: false,
    });
    spyA.mockRestore();

    expect(resA.dispatched).toBe(false);
    expect(resA.reason).toBe('STALE_DISPATCH_GENERATION');
    expect(await Offer.countDocuments({ orderId })).toBe(0);
    expect((await User.findOne({ id: riders[0].id }).lean()).reservedOrderCount).toBe(0);

    // Case B: dispatchRetryCount bumps after initial Order.findOne read, before transaction
    const spyB = vi.spyOn(mongoose, 'startSession').mockImplementationOnce(async (...args) => {
      await Order.updateOne({ id: orderId }, { $set: { dispatchRetryCount: 2 } });
      return origStartSession(...args);
    });

    const resB = await dispatchService.dispatchOrder(orderId, {
      expectedDispatchGeneration: 3,
      expectedRetryCount: 1,
      scheduleQueueJobs: false,
    });
    spyB.mockRestore();

    expect(resB.dispatched).toBe(false);
    expect(resB.reason).toBe('STALE_RETRY_GENERATION');
    expect(await Offer.countDocuments({ orderId })).toBe(0);
    expect((await User.findOne({ id: riders[0].id }).lean()).reservedOrderCount).toBe(0);
  });

  it('17. Phase 4.3.3: failed rider reservation preserves dispatchRetryCount > 0 and schedules next delayed retry', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    const pastCooldown = new Date(Date.now() - 500);
    await Order.updateOne(
      { id: orderId },
      { $set: { dispatchRetryCount: 1, nextDispatchRetryAt: pastCooldown } }
    );

    // Rider passes initial User.find eligibility, then becomes full before transaction reservation
    const origStartSession = mongoose.startSession.bind(mongoose);
    const spy = vi.spyOn(mongoose, 'startSession').mockImplementationOnce(async (...args) => {
      await User.updateOne({ id: riders[0].id }, { $set: { reservedOrderCount: 1 } });
      return origStartSession(...args);
    });

    const queue = getDispatchQueue();
    const outcome = await dispatchService.dispatchOrder(orderId, {
      queue,
      retryDelayMs: 3000,
      maxRetryDelayMs: 30000,
    });
    spy.mockRestore();

    expect(outcome.dispatched).toBe(false);
    expect(outcome.reason).toBe('NO_ELIGIBLE_RIDERS');
    // Preserved retryCount=1 and incremented to 2 instead of resetting to 0 -> 1!
    expect(outcome.retryCount).toBe(2);
    expect(outcome.retryDelayMs).toBe(6000);

    const updatedOrder = await Order.findOne({ id: orderId }).lean();
    expect(updatedOrder.dispatchRetryCount).toBe(2);
    expect(new Date(updatedOrder.nextDispatchRetryAt).getTime()).toBeGreaterThan(Date.now());
    expect(await Offer.countDocuments({ orderId })).toBe(0);

    const delayed = (await queue.getJobs(['delayed'])).filter(
      (j) => j && j.name === 'dispatch-order' && j.data?.orderId === orderId
    );
    expect(delayed.length).toBe(1);
    expect(delayed[0].id).toBe(`dispatch-retry-${orderId}-round-0-gen-0-r-2`);
  });

  it('18. Phase 4.3.3: concurrent dispatch jobs cannot create duplicate pending offers or over-reserve capacity', async () => {
    const { riders, restaurants, customers } = await seedActors({ riders: 1, capacity: 1 });
    await User.updateOne({ id: restaurants[0].id }, { $set: { location: { lat: 27.1767, lng: 78.0081 } } });
    await setRiderLocation(riders[0], 27.1768, 78.0082);

    const orderId = await createReadyOrder({ customer: customers[0], restaurant: restaurants[0] });
    await Order.updateOne({ id: orderId }, { $set: { dispatchRetryCount: 2 } });

    const [r1, r2] = await Promise.all([
      dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false }),
    ]);

    const dispatchedCount = [r1, r2].filter((r) => r.dispatched).length;
    expect(dispatchedCount).toBe(1);
    expect(await Offer.countDocuments({ orderId, status: 'PENDING' })).toBe(1);

    const riderDoc = await User.findOne({ id: riders[0].id }).lean();
    expect(riderDoc.reservedOrderCount).toBe(1);

    const orderDoc = await Order.findOne({ id: orderId }).lean();
    expect(orderDoc.dispatchRetryCount).toBe(0);
    expect(orderDoc.nextDispatchRetryAt).toBeNull();
  });
});
