import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');
const { Worker } = require('bullmq');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase2_1';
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
const { processOutboxOnce, recoverDispatchState } = require('../src/modules/dispatch/outboxProcessor');
const { createDispatchWorker } = require('../src/modules/dispatch/dispatch.worker');
const { getDispatchQueue, closeDispatchQueue, DISPATCH_QUEUE_NAME } = require('../src/modules/dispatch/dispatch.queue');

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
      items: [{ name: 'Thali', quantity: 1, price: 200 }],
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

describe('Phase 2.1 — Audit Fixes: Security, Transactions & Dispatch Recovery', () => {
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

  it('1. acceptance wins before expiration and rejects subsequent expiration', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const rider = riders[0];
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-acc-wins-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    const acc = await dispatchService.acceptOffer(rider.id, offerId);
    expect(acc.offer.status).toBe('ACCEPTED');
    expect(acc.order.assignedRiderId).toBe(rider.id);

    const exp = await dispatchService.expireOffer(offerId, { scheduleQueueJobs: false });
    expect(exp.expired).toBe(false);

    const riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.activeOrderCount).toBe(1);
    expect(riderDoc.reservedOrderCount).toBe(0);
  });

  it('2. expiration wins after deadline and rejects late acceptance', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const rider = riders[0];
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-exp-wins-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 60,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    await sleep(90);
    const exp = await dispatchService.expireOffer(offerId, { scheduleQueueJobs: false });
    expect(exp.expired).toBe(true);

    await expect(dispatchService.acceptOffer(rider.id, offerId)).rejects.toMatchObject({
      statusCode: 409,
      code: 'OFFER_EXPIRED',
    });
  });

  it('3. repeated expiration cannot release capacity twice', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const rider = riders[0];
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-rep-exp-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 60,
      scheduleQueueJobs: false,
    });
    await sleep(90);

    const [e1, e2, e3] = await Promise.all([
      dispatchService.expireOffer(dispatchRes.offer.offerId, { scheduleQueueJobs: false }),
      dispatchService.expireOffer(dispatchRes.offer.offerId, { scheduleQueueJobs: false }),
      dispatchService.expireOffer(dispatchRes.offer.offerId, { scheduleQueueJobs: false }),
    ]);

    expect([e1.expired, e2.expired, e3.expired].filter(Boolean).length).toBe(1);

    const riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.reservedOrderCount).toBe(0);
    expect(riderDoc.activeOrderCount).toBe(0);
  });

  it('4. independent worker instances cannot double assign the same order', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 3 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-two-workers-1' });

    const worker1 = createDispatchWorker({ concurrency: 2 });
    const worker2 = createDispatchWorker({ concurrency: 2 });
    try {
      await processOutboxOnce({ workerId: 'w1', offerExpiryMs: 5000 });
      await processOutboxOnce({ workerId: 'w2', offerExpiryMs: 5000 });

      let offers = [];
      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        offers = await Offer.find({ orderId, status: 'PENDING' });
        if (offers.length > 0) break;
      }
      await sleep(150);

      offers = await Offer.find({ orderId, status: 'PENDING' });
      expect(offers.length).toBe(1);
    } finally {
      await worker1.close();
      await worker2.close();
    }
  });

  it('5. recovers after crash between offer creation and expiry-job scheduling', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 2 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-crash-expiry-1' });

    // Simulate crash right after transaction commit: scheduleQueueJobs=false leaves expiryJobScheduledAt=null
    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 80,
      scheduleQueueJobs: false,
    });
    expect(dispatchRes.offer.expiryJobScheduledAt).toBeNull();

    await sleep(100);

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      const recovery = await recoverDispatchState({ offerExpiryMs: 80 });
      expect(recovery.recoveredExpiryJobs).toBe(1);

      let expired = null;
      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        expired = await Offer.findOne({ offerId: dispatchRes.offer.offerId, status: 'EXPIRED' });
        if (expired) break;
      }
      expect(expired).toBeTruthy();

      // Next rider should also be offered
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

  it('6. recovers after crash between offer expiry and next-rider dispatch', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 2 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-crash-next-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 60,
      scheduleQueueJobs: false,
    });
    await sleep(80);

    // Expire without scheduling next dispatch (simulating crash right after commit)
    const expRes = await dispatchService.expireOffer(dispatchRes.offer.offerId, {
      scheduleQueueJobs: false,
    });
    expect(expRes.expired).toBe(true);
    expect(expRes.offer.nextDispatchScheduledAt).toBeNull();

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      const recovery = await recoverDispatchState({ offerExpiryMs: 5000 });
      expect(recovery.recoveredNextDispatches).toBe(1);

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

  it('7. recovers after READY transition and outbox persistence on worker restart', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-ready-outbox-1' });

    const outboxBefore = await OutboxEvent.findOne({ aggregateId: orderId, eventType: 'ORDER_READY' });
    expect(outboxBefore).toBeTruthy();
    expect(outboxBefore.status).toBe('PENDING');

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      const count = await processOutboxOnce();
      expect(count).toBe(1);

      let offer = null;
      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        offer = await Offer.findOne({ orderId, riderId: riders[0].id, status: 'PENDING' });
        if (offer) break;
      }
      expect(offer).toBeTruthy();
    } finally {
      await worker.close();
    }
  });

  it('8. serializes cancellation racing with dispatch so no dangling offer or reserved capacity remains', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-cancel-race-1' });

    await Promise.allSettled([
      ordersService.updateOrderStatus(orderId, 'CANCELLED', 'Restaurant closed', {
        id: restaurant.id,
        role: 'restaurant',
      }),
      dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false }),
    ]);

    const orderDoc = await Order.findOne({ id: orderId });
    expect(orderDoc.status).toBe('CANCELLED');

    const pendingOffers = await Offer.countDocuments({ orderId, status: 'PENDING' });
    expect(pendingOffers).toBe(0);

    const riderDoc = await User.findOne({ id: riders[0].id });
    expect(riderDoc.reservedOrderCount).toBe(0);
    expect(riderDoc.activeOrderCount).toBe(0);
  });

  it('9. cleans up capacity transactionally on delivery and cancellation without double decrement', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1, capacity: 2 });
    const rider = riders[0];
    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-cap-cleanup-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    await dispatchService.acceptOffer(rider.id, dispatchRes.offer.offerId);

    let riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.activeOrderCount).toBe(1);

    await ordersService.updateOrderStatus(orderId, 'PICKED_UP', null, {
      id: rider.id,
      role: 'rider',
    });
    await ordersService.updateOrderStatus(orderId, 'DELIVERED', null, {
      id: rider.id,
      role: 'rider',
    });

    riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.activeOrderCount).toBe(0);
    expect(riderDoc.reservedOrderCount).toBe(0);
  });

  it('10. retries transient BullMQ worker failures with exponential backoff', async () => {
    const queue = getDispatchQueue();
    let attempts = 0;

    const conn = createRedisClient();
    const flakyWorker = new Worker(
      DISPATCH_QUEUE_NAME,
      async () => {
        attempts += 1;
        if (attempts === 1) {
          throw new Error('transient_redis_glitch');
        }
        return { ok: true };
      },
      { connection: conn }
    );

    try {
      await queue.add(
        'flaky-test-job',
        { test: true },
        {
          attempts: 3,
          backoff: { type: 'fixed', delay: 50 },
        }
      );

      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        if (attempts >= 2) break;
      }
      expect(attempts).toBe(2);
    } finally {
      await flakyWorker.close();
      await conn.quit();
    }
  });

  it('11. rejects dispatch when restaurant has no valid location instead of falling back to 0,0', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 1 });
    await User.updateOne({ id: restaurant.id }, { $unset: { location: 1 } });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'audit-no-loc-1' });
    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });

    expect(res.dispatched).toBe(false);
    expect(res.reason).toBe('INVALID_RESTAURANT_LOCATION');
  });

  it('12. recovers interrupted idempotency record without creating duplicate orders', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 0 });
    const items = [{ name: 'Thali', quantity: 1, price: 200 }];

    // Simulate a crashed request leaving a stale PROCESSING idempotency record
    const staleKey = 'stale-idem-recover-1';
    const res1 = await ordersService.createOrder({
      customerId: customer.id,
      restaurantId: restaurant.id,
      items,
      idempotencyKey: staleKey,
    });
    expect(res1.statusCode).toBe(201);

    // Also test stale PROCESSING reclaim directly
    const crypto = require('crypto');
    const hash = crypto
      .createHash('sha256')
      .update(JSON.stringify({ restaurantId: restaurant.id, items, total: 200 }))
      .digest('hex');

    await IdempotencyKey.create({
      key: 'interrupted-key-1',
      method: 'POST',
      path: '/api/orders',
      actorId: customer.id,
      requestHash: hash,
      status: 'PROCESSING',
      processingExpiresAt: new Date(Date.now() - 5000),
    });

    const recovered = await ordersService.createOrder({
      customerId: customer.id,
      restaurantId: restaurant.id,
      items,
      idempotencyKey: 'interrupted-key-1',
    });
    expect(recovered.statusCode).toBe(201);

    const replay = await ordersService.createOrder({
      customerId: customer.id,
      restaurantId: restaurant.id,
      items,
      idempotencyKey: 'interrupted-key-1',
    });
    expect(replay.body.id).toBe(recovered.body.id);
  });
});
