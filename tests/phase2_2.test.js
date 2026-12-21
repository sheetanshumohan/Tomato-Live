import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');
const { Worker } = require('bullmq');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase2_2';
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
const {
  recoverDispatchState,
  reconcileOrphanReadyOrders,
} = require('../src/modules/dispatch/outboxProcessor');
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

describe('Phase 2.2 — Idempotency Fencing, Terminal-Job Recovery & Capacity Invariants', () => {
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

  it('1. idempotency fencing prevents stale Worker A from committing after Worker B reclaims expired lease', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 0 });
    const items = [{ name: 'Paneer', quantity: 1, price: 180 }];
    const idempotencyKey = 'fence-race-1';

    let releaseWorkerA;
    const workerAPaused = new Promise((resolve) => {
      releaseWorkerA = resolve;
    });
    let workerABeforeTxReached;
    const workerABeforeTxPromise = new Promise((resolve) => {
      workerABeforeTxReached = resolve;
    });

    // Worker A claims with 80ms lease and pauses before transaction
    const workerAPromise = ordersService.createOrder(
      { customerId: customer.id, restaurantId: restaurant.id, items, idempotencyKey },
      {
        processingTtlMs: 80,
        onBeforeTransaction: async () => {
          workerABeforeTxReached();
          await workerAPaused;
        },
      }
    );

    await workerABeforeTxPromise;
    // Wait past Worker A's 80ms lease
    await sleep(120);

    // Worker B reclaims the expired PROCESSING key and completes
    const workerBResult = await ordersService.createOrder(
      { customerId: customer.id, restaurantId: restaurant.id, items, idempotencyKey },
      { processingTtlMs: 5000 }
    );
    expect(workerBResult.statusCode).toBe(201);

    // Resume Worker A: must fail with IDEMPOTENCY_LEASE_LOST and roll back its Order
    releaseWorkerA();
    await expect(workerAPromise).rejects.toMatchObject({
      statusCode: 409,
      code: 'IDEMPOTENCY_LEASE_LOST',
    });

    const ordersCount = await Order.countDocuments({ customerId: customer.id });
    expect(ordersCount).toBe(1);

    const idemDoc = await IdempotencyKey.findOne({ key: idempotencyKey });
    expect(idemDoc.status).toBe('COMPLETED');
    expect(idemDoc.responseBody.id).toBe(workerBResult.body.id);
  });

  it('2. recovers from permanently failed BullMQ expiration job by retiring and scheduling next generation', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 2 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'term-exp-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 60,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    // Create a permanently failed expire-<offerId> job in BullMQ
    const queue = getDispatchQueue();
    const failConn = createRedisClient();
    const failWorker = new Worker(
      DISPATCH_QUEUE_NAME,
      async () => {
        throw new Error('simulated_permanent_expiry_failure');
      },
      { connection: failConn }
    );

    await queue.add('expire-offer', { offerId }, { jobId: `expire-${offerId}`, attempts: 1 });
    for (let i = 0; i < 20; i += 1) {
      await sleep(50);
      const j = await queue.getJob(`expire-${offerId}`);
      if (j && (await j.getState()) === 'failed') break;
    }
    await failWorker.close();
    await failConn.quit();

    // Mark as if it had been scheduled before failing
    await Offer.updateOne({ offerId }, { $set: { expiryJobScheduledAt: new Date() } });

    await sleep(80);

    // Recovery should detect overdue PENDING offer, retire failed job, and schedule gen-1
    const recovery = await recoverDispatchState({ offerExpiryMs: 60 });
    expect(recovery.recoveredExpiryJobs).toBe(1);

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      let nextOffer = null;
      for (let i = 0; i < 30; i += 1) {
        await sleep(50);
        nextOffer = await Offer.findOne({ orderId, riderId: riders[1].id, status: 'PENDING' });
        if (nextOffer) break;
      }
      expect(nextOffer).toBeTruthy();
      const oldOffer = await Offer.findOne({ offerId });
      expect(oldOffer.status).toBe('EXPIRED');
    } finally {
      await worker.close();
    }
  });

  it('3. recovers from permanently failed BullMQ next-dispatch job after offer expiration', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 2 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'term-next-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 50,
      scheduleQueueJobs: false,
    });
    await sleep(70);
    await dispatchService.expireOffer(dispatchRes.offer.offerId, { scheduleQueueJobs: false });

    const queue = getDispatchQueue();
    const failJobId = `dispatch-${orderId}-attempt-2`;
    const failConn = createRedisClient();
    const failWorker = new Worker(
      DISPATCH_QUEUE_NAME,
      async () => {
        throw new Error('simulated_next_dispatch_failure');
      },
      { connection: failConn }
    );

    await queue.add('dispatch-order', { orderId }, { jobId: failJobId, attempts: 1 });
    for (let i = 0; i < 20; i += 1) {
      await sleep(50);
      const j = await queue.getJob(failJobId);
      if (j && (await j.getState()) === 'failed') break;
    }
    await failWorker.close();
    await failConn.quit();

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

  it('4. recovers marker when BullMQ job was already created before marker update without duplicating job', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'marker-rec-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    // Enqueue the BullMQ job directly, simulating crash before Offer.expiryJobScheduledAt update
    const queue = getDispatchQueue();
    await queue.add(
      'expire-offer',
      { offerId, orderId },
      { delay: 5000, jobId: `expire-${offerId}` }
    );

    await recoverDispatchState();

    const updatedOffer = await Offer.findOne({ offerId });
    expect(updatedOffer.expiryJobScheduledAt).toBeTruthy();
    expect(updatedOffer.expiryJobGeneration).toBe(0);

    const jobs = await queue.getJobs(['delayed', 'waiting']);
    const matching = jobs.filter((j) => j.name === 'expire-offer' && j.data.offerId === offerId);
    expect(matching.length).toBe(1);
  });

  it('5. duplicate recovery from two concurrent pollers does not create duplicate BullMQ jobs', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'dup-rec-1' });

    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    const offerId = dispatchRes.offer.offerId;

    await Promise.all([recoverDispatchState(), recoverDispatchState(), recoverDispatchState()]);

    const queue = getDispatchQueue();
    const jobs = await queue.getJobs(['delayed', 'waiting', 'active']);
    const matching = jobs.filter((j) => j.name === 'expire-offer' && j.data.offerId === offerId);
    expect(matching.length).toBe(1);
  });

  it('6. orphan READY order reconciler recovers READY order whose initial dispatch job failed', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'orphan-rec-1' });

    // Mark outbox PROCESSED and simulate initial dispatch-<orderId> job permanently failed
    await OutboxEvent.updateOne(
      { aggregateId: orderId, eventType: 'ORDER_READY' },
      { $set: { status: 'PROCESSED' } }
    );

    const queue = getDispatchQueue();
    const failConn = createRedisClient();
    const failWorker = new Worker(
      DISPATCH_QUEUE_NAME,
      async () => {
        throw new Error('initial_dispatch_failed');
      },
      { connection: failConn }
    );
    await queue.add('dispatch-order', { orderId }, { jobId: `dispatch-${orderId}`, attempts: 1 });
    for (let i = 0; i < 20; i += 1) {
      await sleep(50);
      const j = await queue.getJob(`dispatch-${orderId}`);
      if (j && (await j.getState()) === 'failed') break;
    }
    await failWorker.close();
    await failConn.quit();

    const rec = await reconcileOrphanReadyOrders({ offerExpiryMs: 5000 });
    expect(rec.reconciled).toBe(1);

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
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

  it('7. orphan READY order reconciler skips cancelled and already-assigned orders', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const cancelledId = await createReadyOrder({ customer, restaurant, key: 'orphan-cancel-1' });
    const assignedId = await createReadyOrder({ customer, restaurant, key: 'orphan-assign-1' });

    await OutboxEvent.updateMany({}, { $set: { status: 'PROCESSED' } });

    await ordersService.updateOrderStatus(cancelledId, 'CANCELLED', 'No stock', {
      id: restaurant.id,
      role: 'restaurant',
    });
    await Order.updateOne({ id: assignedId }, { $set: { assignedRiderId: riders[0].id } });

    const rec = await reconcileOrphanReadyOrders();
    expect(rec.reconciled).toBe(0);
  });

  it('8. parallel reconcilers do not create duplicate active dispatch work', async () => {
    const { restaurant, customer } = await setupScenario({ riders: 1 });
    const orderId = await createReadyOrder({ customer, restaurant, key: 'orphan-par-1' });
    await OutboxEvent.updateOne(
      { aggregateId: orderId, eventType: 'ORDER_READY' },
      { $set: { status: 'PROCESSED' } }
    );

    const results = await Promise.all([
      reconcileOrphanReadyOrders(),
      reconcileOrphanReadyOrders(),
      reconcileOrphanReadyOrders(),
    ]);

    const totalReconciled = results.reduce((sum, r) => sum + r.reconciled, 0);
    expect(totalReconciled).toBe(1);

    const queue = getDispatchQueue();
    const activeJobs = await queue.getJobs(['waiting', 'delayed', 'active']);
    const forOrder = activeJobs.filter((j) => j.data?.orderId === orderId);
    expect(forOrder.length).toBe(1);
  });

  it('9. notificationSentAt stays null without subscribers and getOutstandingOffersForSync returns pending offers', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const rider = riders[0];
    const orderId = await createReadyOrder({ customer, restaurant, key: 'notif-sync-1' });

    // No Redis subscriber listening -> subscriberCount === 0
    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    expect(dispatchRes.offer.notificationSentAt).toBeNull();

    // Outstanding offers sync helper returns authoritative PENDING offer
    const syncOffers = await ridersService.getOutstandingOffersForSync(rider.id);
    expect(syncOffers.length).toBe(1);
    expect(syncOffers[0].offer_id).toBe(dispatchRes.offer.offerId);
    expect(syncOffers[0].order_id).toBe(orderId);

    // With an active Redis subscriber, publish marks notificationSentAt
    const sub = createRedisClient();
    await sub.subscribe(`rider:offers:${rider.id}`);
    try {
      const pubRes = await dispatchService.publishOfferNotification(dispatchRes.offer);
      expect(pubRes.subscriberCount).toBeGreaterThanOrEqual(1);

      const updated = await Offer.findOne({ offerId: dispatchRes.offer.offerId });
      expect(updated.notificationSentAt).toBeTruthy();
    } finally {
      await sub.unsubscribe();
      await sub.quit();
    }
  });

  it('10. enforces capacity invariants and aborts transaction when rider is missing or counters inconsistent', async () => {
    const { riders, restaurant, customer } = await setupScenario({ riders: 1 });
    const rider = riders[0];

    // Case A: expireOffer aborts when rider reservedOrderCount is inconsistent (0)
    const orderId1 = await createReadyOrder({ customer, restaurant, key: 'cap-inv-exp-1' });
    const d1 = await dispatchService.dispatchOrder(orderId1, {
      offerExpiryMs: 50,
      scheduleQueueJobs: false,
    });
    await sleep(70);
    await User.updateOne({ id: rider.id }, { $set: { reservedOrderCount: 0 } });

    await expect(
      dispatchService.expireOffer(d1.offer.offerId, { scheduleQueueJobs: false })
    ).rejects.toMatchObject({
      statusCode: 409,
      code: 'CAPACITY_INVARIANT_VIOLATION',
    });

    // Offer must remain PENDING because transaction aborted
    const offerAfterFail = await Offer.findOne({ offerId: d1.offer.offerId });
    expect(offerAfterFail.status).toBe('PENDING');

    // Case B: delivery aborts when assigned rider is missing; capacityReleased stays false
    const orderId2 = await createReadyOrder({ customer, restaurant, key: 'cap-inv-del-1' });
    await Order.updateOne(
      { id: orderId2 },
      { $set: { status: 'PICKED_UP', assignedRiderId: 'non-existent-rider-id' } }
    );

    await expect(
      ordersService.updateOrderStatus(orderId2, 'DELIVERED', null, {
        id: 'admin-1',
        role: 'admin',
      })
    ).rejects.toMatchObject({
      statusCode: 409,
      code: 'CAPACITY_INVARIANT_VIOLATION',
    });

    const orderAfterFail = await Order.findOne({ id: orderId2 });
    expect(orderAfterFail.status).toBe('PICKED_UP');
    expect(orderAfterFail.capacityReleased).toBe(false);
  });
});
