import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase5_3_batching';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis, getRedisClient } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { Offer } = require('../src/models/Offer');
const { Batch } = require('../src/models/Batch');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { OutboxEvent } = require('../src/models/OutboxEvent');
const ridersService = require('../src/modules/riders/riders.service');
const dispatchService = require('../src/modules/dispatch/dispatch.service');
const batchService = require('../src/modules/dispatch/batch.service');
const trackingService = require('../src/modules/tracking/tracking.service');

const REST_COORDS = { lat: 27.1767, lng: 78.0081 };
const STOP1_COORDS = { lat: 27.1867, lng: 78.0081 }; // ~1.11 km north
const STOP2_COORDS = { lat: 27.1957, lng: 78.0081 }; // ~2.11 km north (~1.0 km from Stop 1)
const FAR_COORDS = { lat: 27.12, lng: 78.0081 }; // ~6.3 km south (~7.4 km from Stop 1 -> incompatible)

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

async function setupActors({ riders = 1, restaurants = 1, customers = 2, capacity = 2 } = {}) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders,
    restaurants,
    customers,
    near: REST_COORDS,
    rider_capacity: capacity,
  });
  expect(evalRes.status).toBe(201);
  for (const r of evalRes.body.restaurants) {
    await User.updateOne({ id: r.id }, { $set: { location: REST_COORDS } });
  }
  for (const rd of evalRes.body.riders) {
    await request(app)
      .post(`/api/riders/${rd.id}/location`)
      .set('Authorization', `Bearer ${rd.token}`)
      .send(REST_COORDS);
  }
  return {
    riders: evalRes.body.riders,
    restaurants: evalRes.body.restaurants,
    customers: evalRes.body.customers,
  };
}

async function createOrder({ customer, restaurant, deliveryLocation = STOP1_COORDS, paid = true, status = 'READY' }) {
  const res = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', `b53-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      deliveryLocation,
    });
  expect(res.status).toBe(201);
  const orderId = res.body.id;

  if (paid) {
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });
  }
  if (status === 'ACCEPTED' || status === 'READY') {
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
  }
  if (status === 'READY') {
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
  }
  return orderId;
}

describe('Phase 5.3 — Two-Order Rider Batching with Shared Delivery Route', () => {
  beforeAll(async () => {
    await connectDB();
    await connectRedis();
    await Promise.all([
      User.syncIndexes(),
      Order.syncIndexes(),
      Offer.syncIndexes(),
      Batch.syncIndexes(),
      IdempotencyKey.syncIndexes(),
      OutboxEvent.syncIndexes(),
    ]);
  });

  beforeEach(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      Offer.deleteMany({}),
      Batch.deleteMany({}),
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
      Batch.deleteMany({}),
      IdempotencyKey.deleteMany({}),
      OutboxEvent.deleteMany({}),
    ]);
    await clearRedisKeys();
    await disconnectRedis();
    await disconnectDB();
  });

  it('Scenario A, F & L: batches 2 compatible paid READY orders atomically with shortest deterministic route', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1, capacity: 2 });
    const oFar = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP2_COORDS });
    const oNear = await createOrder({ customer: customers[1], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });

    const res = await dispatchService.dispatchOrder(oFar, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.batched).toBe(true);
    expect(res.batch.orderIds).toHaveLength(2);
    expect(res.batch.stops[0].orderId).toBe(oNear);
    expect(res.batch.stops[0].sequence).toBe(1);
    expect(res.batch.stops[1].orderId).toBe(oFar);
    expect(res.batch.stops[1].sequence).toBe(2);

    const riderDoc = await User.findOne({ id: riders[0].id }).lean();
    expect(riderDoc.reservedOrderCount).toBe(2);
    expect(await Offer.countDocuments({ batchId: res.batch.batchId, status: 'PENDING' })).toBe(2);
  });

  it('Scenario B, C & D: rejects batching for incompatible routes, different restaurants, or unpaid/ineligible orders', async () => {
    const { restaurants, customers } = await setupActors({ riders: 1, restaurants: 2, capacity: 2 });
    const [rest1, rest2] = restaurants;

    // B. Incompatible route
    const o1 = await createOrder({ customer: customers[0], restaurant: rest1, deliveryLocation: STOP1_COORDS });
    await createOrder({ customer: customers[1], restaurant: rest1, deliveryLocation: FAR_COORDS });
    // C. Different restaurant
    await createOrder({ customer: customers[1], restaurant: rest2, deliveryLocation: STOP2_COORDS });
    // D. Unpaid order at rest1
    await createOrder({ customer: customers[1], restaurant: rest1, deliveryLocation: STOP2_COORDS, paid: false, status: 'PLACED' });

    const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.batched).toBeUndefined();
    expect(await Batch.countDocuments({})).toBe(0);
  });

  it('Scenario E: rider with capacity 1 cannot receive batch and falls back to single-order dispatch', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1, capacity: 1 });
    const o1 = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });
    await createOrder({ customer: customers[1], restaurant: restaurants[0], deliveryLocation: STOP2_COORDS });

    const res = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(res.dispatched).toBe(true);
    expect(res.batched).toBeUndefined();
    expect((await User.findOne({ id: riders[0].id }).lean()).reservedOrderCount).toBe(1);
  });

  it('Scenario G, H & P: accepts batch atomically via API, blocks duplicate/unauthorized acceptance', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 2, capacity: 2 });
    const o1 = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });
    const o2 = await createOrder({ customer: customers[1], restaurant: restaurants[0], deliveryLocation: STOP2_COORDS });

    const d = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    expect(d.batched).toBe(true);

    const assignedRider = riders.find((r) => r.id === d.offer.riderId);
    const otherRider = riders.find((r) => r.id !== d.offer.riderId);

    // P. Other rider cannot view or accept assignedRider's batch
    const wrongView = await request(app)
      .get(`/api/riders/${assignedRider.id}/offers`)
      .set('Authorization', `Bearer ${otherRider.token}`);
    expect(wrongView.status).toBe(403);

    const offersRes = await request(app)
      .get(`/api/riders/${assignedRider.id}/offers`)
      .set('Authorization', `Bearer ${assignedRider.token}`);
    expect(offersRes.status).toBe(200);
    expect(offersRes.body.offers[0].batch_id).toBe(d.batch.batchId);
    expect(offersRes.body.offers[0].order_ids).toHaveLength(2);

    const wrongAccept = await request(app)
      .post(`/api/riders/${assignedRider.id}/offers/${d.offer.offerId}/accept`)
      .set('Authorization', `Bearer ${otherRider.token}`);
    expect(wrongAccept.status).toBe(403);

    // G & H. Concurrent acceptance succeeds once, second gets 409 OFFER_ALREADY_ACCEPTED
    const [acc1, acc2] = await Promise.all([
      request(app)
        .post(`/api/riders/${assignedRider.id}/offers/${d.offer.offerId}/accept`)
        .set('Authorization', `Bearer ${assignedRider.token}`),
      request(app)
        .post(`/api/riders/${assignedRider.id}/offers/${d.offer.offerId}/accept`)
        .set('Authorization', `Bearer ${assignedRider.token}`),
    ]);
    const statuses = [acc1.status, acc2.status].sort();
    expect(statuses).toEqual([200, 409]);

    const riderDoc = await User.findOne({ id: assignedRider.id }).lean();
    expect(riderDoc.reservedOrderCount).toBe(0);
    expect(riderDoc.activeOrderCount).toBe(2);
    expect((await Order.findOne({ id: o1 }).lean()).assignedRiderId).toBe(assignedRider.id);
    expect((await Order.findOne({ id: o2 }).lean()).assignedRiderId).toBe(assignedRider.id);
    expect((await Batch.findOne({ batchId: d.batch.batchId }).lean()).status).toBe('ACCEPTED');
  });

  it('Scenario I, J & K: expires pending batch releasing 2 units, ignores accepted batch expiry, and fences stale generation', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1, capacity: 2 });
    const o1 = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });
    const o2 = await createOrder({ customer: customers[1], restaurant: restaurants[0], deliveryLocation: STOP2_COORDS });

    // K. Stale generation cannot create batch
    await Order.updateOne({ id: o1 }, { $set: { dispatchGeneration: 2 } });
    const stale = await dispatchService.dispatchOrder(o1, {
      expectedDispatchGeneration: 1,
      scheduleQueueJobs: false,
    });
    expect(stale.dispatched).toBe(false);
    expect(stale.reason).toBe('STALE_DISPATCH_GENERATION');

    const d = await dispatchService.dispatchOrder(o1, { offerExpiryMs: 100, scheduleQueueJobs: false });
    expect(d.batched).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 150));

    // I. Expiry releases 2 units
    const exp = await dispatchService.expireOffer(d.offer.offerId, { scheduleQueueJobs: false });
    expect(exp.expired).toBe(true);
    expect((await User.findOne({ id: riders[0].id }).lean()).reservedOrderCount).toBe(0);
    expect((await Batch.findOne({ batchId: d.batch.batchId }).lean()).status).toBe('EXPIRED');

    // J. Advance round & re-dispatch, accept, then expiry is a safe no-op
    await Order.updateOne({ id: o1 }, { $set: { nextDispatchRetryAt: null, dispatchRound: 1 } });
    await Order.updateOne({ id: o2 }, { $set: { nextDispatchRetryAt: null, dispatchRound: 1 } });
    const d2 = await dispatchService.dispatchOrder(o1, { offerExpiryMs: 100, scheduleQueueJobs: false });
    await dispatchService.acceptOffer(riders[0].id, d2.offer.offerId);
    await new Promise((resolve) => setTimeout(resolve, 150));
    const noopExp = await dispatchService.expireOffer(d2.offer.offerId, { scheduleQueueJobs: false });
    expect(noopExp.expired).toBe(false);
    expect((await Batch.findOne({ batchId: d2.batch.batchId }).lean()).status).toBe('ACCEPTED');
  });

  it('Scenario M & O: independent pickup/delivery lifecycle and batch-aware multi-stop ETA switching', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1, capacity: 2 });
    const o1 = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });
    const o2 = await createOrder({ customer: customers[1], restaurant: restaurants[0], deliveryLocation: STOP2_COORDS });

    const d = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    await dispatchService.acceptOffer(riders[0].id, d.offer.offerId);

    // Pick up both orders
    await request(app)
      .post(`/api/orders/${o1}/status`)
      .set('Authorization', `Bearer ${riders[0].token}`)
      .send({ status: 'PICKED_UP' });
    await request(app)
      .post(`/api/orders/${o2}/status`)
      .set('Authorization', `Bearer ${riders[0].token}`)
      .send({ status: 'PICKED_UP' });

    // O. Stop 2 ETA is batched_multi_stop while Stop 1 is still active
    const snap2Before = await trackingService.getInitialTrackingSnapshot(o2, {
      id: customers[1].id,
      role: 'customer',
    });
    expect(snap2Before.eta.routeMode).toBe('batched_multi_stop');
    expect(snap2Before.eta.batchStopSequence).toBe(2);

    // M. Deliver Stop 1 -> activeOrderCount becomes 1, Batch remains ACCEPTED, Stop 2 stays PICKED_UP
    await request(app)
      .post(`/api/orders/${o1}/status`)
      .set('Authorization', `Bearer ${riders[0].token}`)
      .send({ status: 'DELIVERED' });

    expect((await User.findOne({ id: riders[0].id }).lean()).activeOrderCount).toBe(1);
    expect((await Order.findOne({ id: o2 }).lean()).status).toBe('PICKED_UP');
    expect((await Batch.findOne({ batchId: d.batch.batchId }).lean()).status).toBe('ACCEPTED');

    // Stop 2 ETA switches to direct after Stop 1 delivered
    const snap2After = await trackingService.getInitialTrackingSnapshot(o2, {
      id: customers[1].id,
      role: 'customer',
    });
    expect(snap2After.eta.routeMode).toBe('direct');

    // Deliver Stop 2 -> Batch becomes COMPLETED, activeOrderCount becomes 0
    await request(app)
      .post(`/api/orders/${o2}/status`)
      .set('Authorization', `Bearer ${riders[0].token}`)
      .send({ status: 'DELIVERED' });
    expect((await User.findOne({ id: riders[0].id }).lean()).activeOrderCount).toBe(0);
    expect((await Batch.findOne({ batchId: d.batch.batchId }).lean()).status).toBe('COMPLETED');
  });

  it('Scenario N: cancelling one batch order preserves the other order and rider capacity', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1, capacity: 2 });
    const o1 = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });
    const o2 = await createOrder({ customer: customers[1], restaurant: restaurants[0], deliveryLocation: STOP2_COORDS });

    // 1. Cancel while PENDING -> cancels batch, releases 2 reserved units, o2 remains READY
    const d1 = await dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false });
    await request(app)
      .post(`/api/orders/${o1}/status`)
      .set('Authorization', `Bearer ${restaurants[0].token}`)
      .send({ status: 'CANCELLED', reason: 'Out of stock' });

    expect((await User.findOne({ id: riders[0].id }).lean()).reservedOrderCount).toBe(0);
    expect((await Batch.findOne({ batchId: d1.batch.batchId }).lean()).status).toBe('CANCELLED');
    expect((await Order.findOne({ id: o2 }).lean()).status).toBe('READY');

    // 2. Cancel one order after ACCEPTED -> releases 1 activeOrderCount, preserves other order
    const o3 = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });
    const d2 = await dispatchService.dispatchOrder(o2, { scheduleQueueJobs: false });
    await dispatchService.acceptOffer(riders[0].id, d2.offer.offerId);

    await request(app)
      .post(`/api/orders/${o3}/status`)
      .set('Authorization', `Bearer ${restaurants[0].token}`)
      .send({ status: 'CANCELLED', reason: 'Kitchen issue' });

    expect((await User.findOne({ id: riders[0].id }).lean()).activeOrderCount).toBe(1);
    expect((await Order.findOne({ id: o2 }).lean()).assignedRiderId).toBe(riders[0].id);
  });

  it('Scenario Q & R: concurrent batch dispatch creates at most one batch; single-order dispatch regression passes', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1, capacity: 2 });
    const o1 = await createOrder({ customer: customers[0], restaurant: restaurants[0], deliveryLocation: STOP1_COORDS });
    const o2 = await createOrder({ customer: customers[1], restaurant: restaurants[0], deliveryLocation: STOP2_COORDS });

    await Promise.all([
      dispatchService.dispatchOrder(o1, { scheduleQueueJobs: false }),
      dispatchService.dispatchOrder(o2, { scheduleQueueJobs: false }),
    ]);

    expect(await Batch.countDocuments({ status: 'PENDING' })).toBe(1);
    expect((await User.findOne({ id: riders[0].id }).lean()).reservedOrderCount).toBe(2);
    expect(batchService.evaluateRouteCompatibility({ restaurantLocation: REST_COORDS, orderA: { id: o1, deliveryLocation: STOP1_COORDS }, orderB: { id: o2, deliveryLocation: STOP2_COORDS } }).compatible).toBe(true);
  });
});
