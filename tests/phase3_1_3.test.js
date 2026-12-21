import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const http = require('http');
const request = require('supertest');
const { io: ioClient } = require('socket.io-client');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_1_3';
process.env.RIDER_SYNC_MAX_RETRIES = '2';
process.env.RIDER_SYNC_RETRY_DELAY_MS = '40';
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
const trackingService = require('../src/modules/tracking/tracking.service');
const { initSocketIO, closeSocketIO } = require('../src/modules/tracking/socket');
const { getDispatchQueue, closeDispatchQueue } = require('../src/modules/dispatch/dispatch.queue');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

let httpServer;
let baseUrl;
let ioServer;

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

async function setupRiderAndOffer() {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: 1,
    restaurants: 1,
    customers: 1,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 3,
  });
  const rider = evalRes.body.riders[0];
  const restaurant = evalRes.body.restaurants[0];
  const customer = evalRes.body.customers[0];

  const restDoc = await User.findOne({ id: restaurant.id });
  await request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', `sync-fail-ord-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Thali', quantity: 1, price: 200 }],
    });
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

  const d = await dispatchService.dispatchOrder(orderId, {
    offerExpiryMs: 10000,
    scheduleQueueJobs: false,
  });

  return { rider, restaurant, customer, orderId, offer: d.offer };
}

describe('Phase 3.1.3 — Rider Reconnect Failure Handling', () => {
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

    httpServer = http.createServer(app);
    ioServer = initSocketIO(httpServer);
    await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve));
    const addr = httpServer.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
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
    await closeSocketIO();
    await trackingService.closeTrackingSubscriber();
    if (httpServer) {
      await new Promise((resolve) => httpServer.close(resolve));
    }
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

  it('1. recovers when MongoDB outstanding-offer query fails temporarily then succeeds', async () => {
    const { rider, offer } = await setupRiderAndOffer();

    const origSync = ridersService.getOutstandingOffersForSync;
    let calls = 0;
    const spy = vi.spyOn(ridersService, 'getOutstandingOffersForSync').mockImplementation(async (rid) => {
      calls += 1;
      if (calls === 1) {
        throw new Error('temporary_mongo_timeout');
      }
      return origSync(rid);
    });

    try {
      const socket = ioClient(baseUrl, {
        auth: { token: rider.token },
        transports: ['websocket'],
        reconnection: false,
      });

      const syncPayload = await new Promise((resolve, reject) => {
        socket.on('offers:sync', resolve);
        socket.on('offers:sync:error', (err) => reject(new Error(err.code)));
      });

      expect(calls).toBe(2);
      expect(syncPayload.offers.length).toBe(1);
      expect(syncPayload.offers[0].offer_id).toBe(offer.offerId);
      socket.close();
    } finally {
      spy.mockRestore();
    }
  });

  it('2. recovers when Redis subscription fails temporarily then succeeds', async () => {
    const { rider, offer } = await setupRiderAndOffer();

    const origSub = trackingService.subscribeToRiderOffers;
    let calls = 0;
    const spy = vi.spyOn(trackingService, 'subscribeToRiderOffers').mockImplementation(async (rid, fn) => {
      calls += 1;
      if (calls === 1) {
        throw new Error('temporary_redis_conn_reset');
      }
      return origSub(rid, fn);
    });

    try {
      const socket = ioClient(baseUrl, {
        auth: { token: rider.token },
        transports: ['websocket'],
        reconnection: false,
      });

      const syncPayload = await new Promise((resolve, reject) => {
        socket.on('offers:sync', resolve);
        socket.on('offers:sync:error', (err) => reject(new Error(err.code)));
      });

      expect(calls).toBeGreaterThanOrEqual(2);
      expect(syncPayload.offers.length).toBe(1);
      expect(syncPayload.offers[0].offer_id).toBe(offer.offerId);
      socket.close();
    } finally {
      spy.mockRestore();
    }
  });

  it('3. repeated failure keeps riderSyncReady false and does not emit empty offers:sync', async () => {
    const { rider } = await setupRiderAndOffer();

    const spy = vi
      .spyOn(ridersService, 'getOutstandingOffersForSync')
      .mockRejectedValue(new Error('secret_internal_db_uri_mongodb://admin:pass@host'));

    try {
      const socket = ioClient(baseUrl, {
        auth: { token: rider.token },
        transports: ['websocket'],
        reconnection: false,
      });

      const syncSnapshots = [];
      const syncErrors = [];
      socket.on('offers:sync', (p) => syncSnapshots.push(p));
      socket.on('offers:sync:error', (e) => syncErrors.push(e));

      await new Promise((resolve) => {
        socket.on('disconnect', resolve);
      });

      // Must NEVER emit empty offers:sync on failure
      expect(syncSnapshots.length).toBe(0);

      // Must emit safe offers:sync:error without leaking internal error message
      expect(syncErrors.length).toBe(1);
      expect(syncErrors[0].code).toBe('RIDER_SYNC_FAILED');
      expect(JSON.stringify(syncErrors[0])).not.toContain('secret_internal_db_uri');

      // Check server-side sockets never had riderSyncReady = true
      for (const s of ioServer.sockets.sockets.values()) {
        if (s.user?.id === rider.id) {
          expect(s.data.riderSyncReady).toBe(false);
        }
      }
    } finally {
      spy.mockRestore();
    }
  });

  it('4. disconnects socket and cleans up Redis subscriptions after exhausted retries', async () => {
    const { rider } = await setupRiderAndOffer();

    const spy = vi
      .spyOn(ridersService, 'getOutstandingOffersForSync')
      .mockRejectedValue(new Error('persistent_mongo_outage'));

    try {
      const socket = ioClient(baseUrl, {
        auth: { token: rider.token },
        transports: ['websocket'],
        reconnection: false,
      });

      const syncErrors = [];
      socket.on('offers:sync:error', (e) => syncErrors.push(e));

      await new Promise((resolve) => {
        socket.on('disconnect', resolve);
      });

      expect(socket.connected).toBe(false);
      expect(syncErrors.length).toBe(1);
      expect(syncErrors[0].code).toBe('RIDER_SYNC_FAILED');

      for (let i = 0; i < 20; i += 1) {
        if (trackingService.getActiveRiderOfferSubscriptionCount() === 0) break;
        await sleep(25);
      }
      expect(trackingService.getActiveRiderOfferSubscriptionCount()).toBe(0);
    } finally {
      spy.mockRestore();
    }
  });

  it('5. normal rider reconnection still works and delivers outstanding offers + live offers', async () => {
    const { rider, restaurant, customer, offer } = await setupRiderAndOffer();

    const socket = ioClient(baseUrl, {
      auth: { token: rider.token },
      transports: ['websocket'],
      reconnection: false,
    });

    const syncPayload = await new Promise((resolve) => {
      socket.on('offers:sync', resolve);
    });
    expect(syncPayload.offers.length).toBe(1);
    expect(syncPayload.offers[0].offer_id).toBe(offer.offerId);

    const liveOffers = [];
    socket.on('offer:created', (e) => liveOffers.push(e));

    // Dispatch another order and verify live delivery
    const order2Res = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', `normal-live-2-${Date.now()}`)
      .send({
        restaurantId: restaurant.id,
        items: [{ name: 'Dosa', quantity: 1, price: 120 }],
      });
    await Order.updateOne({ id: order2Res.body.id }, { $set: { paymentStatus: 'SUCCEEDED' } });
    await request(app)
      .post(`/api/orders/${order2Res.body.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    await request(app)
      .post(`/api/orders/${order2Res.body.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });

    const d2 = await dispatchService.dispatchOrder(order2Res.body.id, {
      offerExpiryMs: 10000,
      scheduleQueueJobs: false,
    });

    for (let i = 0; i < 20; i += 1) {
      if (liveOffers.length > 0) break;
      await sleep(25);
    }

    expect(liveOffers.length).toBe(1);
    expect(liveOffers[0].offer_id).toBe(d2.offer.offerId);
    socket.close();
  });
});
