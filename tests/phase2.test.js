import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase2';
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
const { processOutboxOnce } = require('../src/modules/dispatch/outboxProcessor');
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

async function createReadyOrder({ customer, restaurant, total = 250, key }) {
  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: total }],
    });
  expect(orderRes.status).toBe(201);
  const orderId = orderRes.body.id;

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

describe('Phase 2 — Rider Location & Concurrency-Safe Dispatch Engine', () => {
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

  it('1. accepts valid rider location updates in Redis GEO + heartbeat', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 0,
      customers: 0,
      rider_capacity: 2,
    });
    const rider = evalRes.body.riders[0];

    const res = await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 27.1767, lng: 78.0081 });

    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
    expect(res.body.riderId).toBe(rider.id);

    const redis = getRedisClient();
    const pos = await redis.geopos(ridersService.RIDERS_GEO_KEY, rider.id);
    expect(pos[0]).toBeTruthy();
    expect(Number(pos[0][0])).toBeCloseTo(78.0081, 3);
    expect(Number(pos[0][1])).toBeCloseTo(27.1767, 3);

    const ttl = await redis.ttl(`${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(60);
  });

  it('2. rejects invalid coordinates with 400 validation error', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 0,
      customers: 0,
    });
    const rider = evalRes.body.riders[0];

    const res = await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 120, lng: -200 });

    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('VALIDATION_ERROR');
  });

  it('3. prevents a rider from updating another rider location', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 2,
      restaurants: 0,
      customers: 0,
    });
    const riderA = evalRes.body.riders[0];
    const riderB = evalRes.body.riders[1];

    const res = await request(app)
      .post(`/api/riders/${riderB.id}/location`)
      .set('Authorization', `Bearer ${riderA.token}`)
      .send({ lat: 27.1767, lng: 78.0081 });

    expect(res.status).toBe(403);
    expect(res.body.error.code).toBe('FORBIDDEN');
  });

  it('4. searches nearby online riders via Redis GEO sorted by distance', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 3,
      restaurants: 0,
      customers: 0,
    });
    const [rClose, rMid, rFar] = evalRes.body.riders;

    // Reference point: (27.1767, 78.0081)
    await request(app)
      .post(`/api/riders/${rClose.id}/location`)
      .set('Authorization', `Bearer ${rClose.token}`)
      .send({ lat: 27.177, lng: 78.0085 });

    await request(app)
      .post(`/api/riders/${rMid.id}/location`)
      .set('Authorization', `Bearer ${rMid.token}`)
      .send({ lat: 27.19, lng: 78.02 });

    // ~150km away (outside 10km radius)
    await request(app)
      .post(`/api/riders/${rFar.id}/location`)
      .set('Authorization', `Bearer ${rFar.token}`)
      .send({ lat: 28.6139, lng: 77.209 });

    const nearby = await ridersService.findNearbyOnlineRiders({
      lat: 27.1767,
      lng: 78.0081,
      radiusKm: 10,
    });

    expect(nearby.map((r) => r.riderId)).toEqual([rClose.id, rMid.id]);
    expect(nearby[0].distanceKm).toBeLessThan(nearby[1].distanceKm);
  });

  it('5. excludes offline riders whose 60s heartbeat has expired even if GEO exists', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 2,
      restaurants: 0,
      customers: 0,
    });
    const [onlineRider, staleRider] = evalRes.body.riders;

    await ridersService.updateRiderLocation(
      onlineRider.id,
      { lat: 27.1767, lng: 78.0081 },
      { id: onlineRider.id, role: 'rider' },
      { heartbeatTtlSeconds: 60 }
    );
    await ridersService.updateRiderLocation(
      staleRider.id,
      { lat: 27.1767, lng: 78.0081 },
      { id: staleRider.id, role: 'rider' },
      { heartbeatTtlSeconds: 1 }
    );

    // Wait for 1s TTL to expire (simulating 60s silence)
    await sleep(1150);

    const nearby = await ridersService.findNearbyOnlineRiders({
      lat: 27.1767,
      lng: 78.0081,
      radiusKm: 10,
    });

    expect(nearby.map((r) => r.riderId)).toEqual([onlineRider.id]);
  });

  it('6. selects the nearest available rider for dispatch', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 2,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const [riderNear, riderFar] = evalRes.body.riders;
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    const rLat = restDoc.location.lat;
    const rLng = restDoc.location.lng;

    await request(app)
      .post(`/api/riders/${riderNear.id}/location`)
      .set('Authorization', `Bearer ${riderNear.token}`)
      .send({ lat: rLat + 0.001, lng: rLng + 0.001 });

    await request(app)
      .post(`/api/riders/${riderFar.id}/location`)
      .set('Authorization', `Bearer ${riderFar.token}`)
      .send({ lat: rLat + 0.03, lng: rLng + 0.03 });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'nearest-1' });
    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });

    expect(res.dispatched).toBe(true);
    expect(res.offer.riderId).toBe(riderNear.id);
  });

  it('7. excludes full-capacity riders and selects the next eligible rider', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 2,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 1,
    });
    const [fullRider, availRider] = evalRes.body.riders;
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await User.updateOne({ id: fullRider.id }, { $set: { activeOrderCount: 1 } });

    await request(app)
      .post(`/api/riders/${fullRider.id}/location`)
      .set('Authorization', `Bearer ${fullRider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    await request(app)
      .post(`/api/riders/${availRider.id}/location`)
      .set('Authorization', `Bearer ${availRider.token}`)
      .send({ lat: restDoc.location.lat + 0.01, lng: restDoc.location.lng + 0.01 });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'full-cap-1' });
    const res = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });

    expect(res.dispatched).toBe(true);
    expect(res.offer.riderId).toBe(availRider.id);
  });

  it('8. creates a PENDING offer and exposes it on GET /api/riders/:id/offers', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const rider = evalRes.body.riders[0];
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'offer-create-1' });
    const dispatchRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    expect(dispatchRes.dispatched).toBe(true);

    const offersRes = await request(app)
      .get(`/api/riders/${rider.id}/offers`)
      .set('Authorization', `Bearer ${rider.token}`);

    expect(offersRes.status).toBe(200);
    expect(offersRes.body).toEqual({
      offers: [
        {
          offer_id: dispatchRes.offer.offerId,
          order_id: orderId,
        },
      ],
    });

    const riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.reservedOrderCount).toBe(1);
    expect(riderDoc.activeOrderCount).toBe(0);
  });

  it('9. allows rider to accept offer and releases active capacity on DELIVERED', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const rider = evalRes.body.riders[0];
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'accept-1' });
    const dispatchRes = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    const offerId = dispatchRes.offer.offerId;

    const acceptRes = await request(app)
      .post(`/api/riders/${rider.id}/offers/${offerId}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);

    expect(acceptRes.status).toBe(200);
    expect(acceptRes.body.offer.status).toBe('ACCEPTED');
    expect(acceptRes.body.order.assignedRiderId).toBe(rider.id);

    let riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.reservedOrderCount).toBe(0);
    expect(riderDoc.activeOrderCount).toBe(1);

    // Complete delivery and verify capacity cleanup
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });

    const delivRes = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'DELIVERED' });
    expect(delivRes.status).toBe(200);

    riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.activeOrderCount).toBe(0);
  });

  it('10. rejects expired offer acceptance', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const rider = evalRes.body.riders[0];
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'expired-reject-1' });
    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 100,
      scheduleQueueJobs: false,
    });

    await sleep(150);

    const acceptRes = await request(app)
      .post(`/api/riders/${rider.id}/offers/${dispatchRes.offer.offerId}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);

    expect(acceptRes.status).toBe(409);
    expect(acceptRes.body.error.code).toBe('OFFER_EXPIRED');
  });

  it('11. expired offer triggers dispatch to next eligible rider via BullMQ worker', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 2,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const [rider1, rider2] = evalRes.body.riders;
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider1.id}/location`)
      .set('Authorization', `Bearer ${rider1.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    await request(app)
      .post(`/api/riders/${rider2.id}/location`)
      .set('Authorization', `Bearer ${rider2.token}`)
      .send({ lat: restDoc.location.lat + 0.01, lng: restDoc.location.lng + 0.01 });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'expire-next-1' });

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      await processOutboxOnce({ offerExpiryMs: 250, searchRadiusKm: 10 });

      // Wait for initial dispatch -> 250ms expiry -> re-dispatch to rider2
      let rider2Offer = null;
      for (let i = 0; i < 30; i += 1) {
        await sleep(100);
        rider2Offer = await Offer.findOne({ orderId, riderId: rider2.id, status: 'PENDING' });
        if (rider2Offer) break;
      }

      expect(rider2Offer).toBeTruthy();

      const rider1Offer = await Offer.findOne({ orderId, riderId: rider1.id });
      expect(rider1Offer.status).toBe('EXPIRED');
    } finally {
      await worker.close();
    }
  });

  it('12. releases rider capacity after offer expiration', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 1,
    });
    const rider = evalRes.body.riders[0];
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'cap-release-exp-1' });
    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 80,
      scheduleQueueJobs: false,
    });

    let riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.reservedOrderCount).toBe(1);

    await sleep(120);
    const expRes = await dispatchService.expireOffer(dispatchRes.offer.offerId, {
      scheduleQueueJobs: false,
    });
    expect(expRes.expired).toBe(true);

    riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.reservedOrderCount).toBe(0);
    expect(riderDoc.activeOrderCount).toBe(0);
  });

  it('13. prevents concurrent orders from overbooking rider capacity', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const rider = evalRes.body.riders[0];
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const orderIds = await Promise.all(
      [1, 2, 3, 4, 5].map((i) =>
        createReadyOrder({ customer, restaurant, key: `overbook-${i}` })
      )
    );

    await Promise.all(
      orderIds.map((id) => dispatchService.dispatchOrder(id, { scheduleQueueJobs: false }))
    );

    const riderDoc = await User.findOne({ id: rider.id });
    expect(riderDoc.reservedOrderCount).toBe(2);
    expect(riderDoc.activeOrderCount + riderDoc.reservedOrderCount).toBeLessThanOrEqual(2);

    const pendingOffers = await Offer.countDocuments({ riderId: rider.id, status: 'PENDING' });
    expect(pendingOffers).toBe(2);
  });

  it('14. prevents two workers from assigning the same order twice', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 3,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];
    const restDoc = await User.findOne({ id: restaurant.id });

    await Promise.all(
      evalRes.body.riders.map((r) =>
        request(app)
          .post(`/api/riders/${r.id}/location`)
          .set('Authorization', `Bearer ${r.token}`)
          .send({ lat: restDoc.location.lat, lng: restDoc.location.lng })
      )
    );

    const orderId = await createReadyOrder({ customer, restaurant, key: 'double-assign-1' });

    // Race 5 concurrent dispatch calls for the same order
    const dispatchResults = await Promise.all(
      Array.from({ length: 5 }, () =>
        dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false })
      )
    );

    const winners = dispatchResults.filter((r) => r.dispatched);
    expect(winners.length).toBe(1);

    const pendingCount = await Offer.countDocuments({ orderId, status: 'PENDING' });
    expect(pendingCount).toBe(1);

    // Race 2 concurrent acceptances on that single offer
    const winningOffer = winners[0].offer;
    const acceptOutcomes = await Promise.allSettled([
      dispatchService.acceptOffer(winningOffer.riderId, winningOffer.offerId),
      dispatchService.acceptOffer(winningOffer.riderId, winningOffer.offerId),
    ]);

    const fulfilled = acceptOutcomes.filter((o) => o.status === 'fulfilled');
    const rejected = acceptOutcomes.filter((o) => o.status === 'rejected');
    expect(fulfilled.length).toBe(1);
    expect(rejected.length).toBe(1);

    const finalOrder = await Order.findOne({ id: orderId });
    expect(finalOrder.assignedRiderId).toBe(winningOffer.riderId);
  });

  it('15. resolves simultaneous acceptance and expiration atomically (only one wins)', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const rider = evalRes.body.riders[0];
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'race-acc-exp-1' });
    const dispatchRes = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 60,
      scheduleQueueJobs: false,
    });

    // Race acceptance and expiration right at the deadline boundary (before expiry completes)
    await sleep(55);
    const [accResult, expResult] = await Promise.allSettled([
      dispatchService.acceptOffer(rider.id, dispatchRes.offer.offerId),
      dispatchService.expireOffer(dispatchRes.offer.offerId, { scheduleQueueJobs: false }),
    ]);

    const acceptWon = accResult.status === 'fulfilled';
    const expireWon = expResult.status === 'fulfilled' && expResult.value.expired === true;

    // Exactly one must win
    expect(acceptWon !== expireWon).toBe(true);

    const offerDoc = await Offer.findOne({ offerId: dispatchRes.offer.offerId });
    const riderDoc = await User.findOne({ id: rider.id });
    const orderDoc = await Order.findOne({ id: orderId });

    if (acceptWon) {
      expect(offerDoc.status).toBe('ACCEPTED');
      expect(orderDoc.assignedRiderId).toBe(rider.id);
      expect(riderDoc.activeOrderCount).toBe(1);
      expect(riderDoc.reservedOrderCount).toBe(0);
    } else {
      expect(offerDoc.status).toBe('EXPIRED');
      expect(orderDoc.assignedRiderId).toBeNull();
      expect(riderDoc.activeOrderCount).toBe(0);
      expect(riderDoc.reservedOrderCount).toBe(0);
    }
  });

  it('16. prevents duplicate dispatch jobs from creating duplicate pending offers', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 2,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];
    const restDoc = await User.findOne({ id: restaurant.id });

    await Promise.all(
      evalRes.body.riders.map((r) =>
        request(app)
          .post(`/api/riders/${r.id}/location`)
          .set('Authorization', `Bearer ${r.token}`)
          .send({ lat: restDoc.location.lat, lng: restDoc.location.lng })
      )
    );

    const orderId = await createReadyOrder({ customer, restaurant, key: 'dup-dispatch-1' });

    const r1 = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
    const r2 = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });

    expect(r1.dispatched).toBe(true);
    expect(r2.dispatched).toBe(false);
    expect(r2.reason).toBe('PENDING_OFFER_EXISTS');

    const pendingCount = await Offer.countDocuments({ orderId, status: 'PENDING' });
    expect(pendingCount).toBe(1);
  });

  it('17. recovers stale PROCESSING outbox events after worker crash/restart', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 27.1767, lng: 78.0081 },
      rider_capacity: 2,
    });
    const rider = evalRes.body.riders[0];
    const restaurant = evalRes.body.restaurants[0];
    const customer = evalRes.body.customers[0];

    const restDoc = await User.findOne({ id: restaurant.id });
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

    const orderId = await createReadyOrder({ customer, restaurant, key: 'outbox-recover-1' });

    // Simulate a crashed worker that claimed the event and left an expired lease
    await OutboxEvent.updateOne(
      { aggregateId: orderId, eventType: 'ORDER_READY' },
      {
        $set: {
          status: 'PROCESSING',
          lockedBy: 'crashed-worker-1',
          leaseExpiresAt: new Date(Date.now() - 5000),
        },
      }
    );

    const worker = createDispatchWorker({ concurrency: 2 });
    try {
      const processed = await processOutboxOnce({ workerId: 'recovered-worker-2' });
      expect(processed).toBe(1);

      const eventDoc = await OutboxEvent.findOne({ aggregateId: orderId, eventType: 'ORDER_READY' });
      expect(eventDoc.status).toBe('PROCESSED');

      let offerDoc = null;
      for (let i = 0; i < 20; i += 1) {
        await sleep(50);
        offerDoc = await Offer.findOne({ orderId, status: 'PENDING' });
        if (offerDoc) break;
      }
      expect(offerDoc).toBeTruthy();
      expect(offerDoc.riderId).toBe(rider.id);
    } finally {
      await worker.close();
    }
  });
});
