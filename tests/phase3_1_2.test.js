import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const http = require('http');
const request = require('supertest');
const { io: ioClient } = require('socket.io-client');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_1_2';
process.env.SOCKET_ALLOWED_ORIGINS = 'http://localhost:3000,http://allowed.tomato.local';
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
const ordersService = require('../src/modules/orders/orders.service');
const dispatchService = require('../src/modules/dispatch/dispatch.service');
const trackingService = require('../src/modules/tracking/tracking.service');
const { initSocketIO, closeSocketIO } = require('../src/modules/tracking/socket');
const { getDispatchQueue, closeDispatchQueue } = require('../src/modules/dispatch/dispatch.queue');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

let httpServer;
let baseUrl;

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

function connectSocket(token, extraOptions = {}) {
  return new Promise((resolve, reject) => {
    const socket = ioClient(baseUrl, {
      auth: token ? { token } : undefined,
      transports: ['websocket'],
      reconnection: false,
      ...extraOptions,
    });
    socket.on('connect', () => resolve(socket));
    socket.on('connect_error', (err) => {
      socket.close();
      reject(err);
    });
  });
}

async function setupActors({ riders = 2, restaurants = 1, customers = 1 } = {}) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders,
    restaurants,
    customers,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 5,
  });
  const restaurant = evalRes.body.restaurants[0];
  const restDoc = await User.findOne({ id: restaurant.id });
  await Promise.all(
    evalRes.body.riders.map((r) =>
      request(app)
        .post(`/api/riders/${r.id}/location`)
        .set('Authorization', `Bearer ${r.token}`)
        .send({ lat: restDoc.location.lat, lng: restDoc.location.lng })
    )
  );
  return {
    riders: evalRes.body.riders,
    restaurants: evalRes.body.restaurants,
    customers: evalRes.body.customers,
    restDoc,
  };
}

async function createReadyOrder({ customer, restaurant, key }) {
  const r = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Thali', quantity: 1, price: 200 }],
      deliveryLocation: { lat: 27.19, lng: 78.02 },
    });
  expect(r.status).toBe(201);
  await Order.updateOne({ id: r.body.id }, { $set: { paymentStatus: 'SUCCEEDED' } });
  await request(app)
    .post(`/api/orders/${r.body.id}/status`)
    .set('Authorization', `Bearer ${restaurant.token}`)
    .send({ status: 'ACCEPTED' });
  await request(app)
    .post(`/api/orders/${r.body.id}/status`)
    .set('Authorization', `Bearer ${restaurant.token}`)
    .send({ status: 'READY' });
  return r.body.id;
}

describe('Phase 3.1.2 — Socket Initialization Race Fixes & CORS', () => {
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
    initSocketIO(httpServer);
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

  it('1. delivers snapshot strictly before tracking events and delivers mid-init events exactly once', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];
    const customer = customers[0];
    const restaurant = restaurants[0];

    const orderId = await createReadyOrder({ customer, restaurant, key: 'seq-order-1' });
    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    await dispatchService.acceptOffer(rider.id, d.offer.offerId);

    const origGetSnap = trackingService.getInitialTrackingSnapshot;
    let initStarted;
    const initStartedPromise = new Promise((resolve) => {
      initStarted = resolve;
    });

    const spy = vi
      .spyOn(trackingService, 'getInitialTrackingSnapshot')
      .mockImplementation(async (oid, user) => {
        initStarted();
        await sleep(120);
        return origGetSnap(oid, user);
      });

    try {
      const socket = await connectSocket(customer.token);
      const timeline = [];
      socket.on('order:snapshot', (s) => timeline.push({ kind: 'snapshot', data: s }));
      socket.on('order:tracking', (e) => timeline.push({ kind: 'tracking', data: e }));

      const subAckPromise = new Promise((resolve) => {
        socket.emit('order:subscribe', { orderId }, resolve);
      });

      await initStartedPromise;

      // Fire location and status events WHILE snapshot is in flight
      await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.185, lng: 78.015 });

      await ordersService.updateOrderStatus(orderId, 'PICKED_UP', null, {
        id: rider.id,
        role: 'rider',
      });

      const ack = await subAckPromise;
      expect(ack.ok).toBe(true);

      // Fire another event immediately AFTER initialization completes (handoff to shared room)
      await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.187, lng: 78.017 });

      for (let i = 0; i < 30; i += 1) {
        const locs = timeline.filter(
          (t) => t.kind === 'tracking' && t.data.type === 'RIDER_LOCATION_UPDATED'
        );
        if (locs.length >= 2) break;
        await sleep(25);
      }

      // 1. First event MUST be snapshot
      expect(timeline[0].kind).toBe('snapshot');

      // 2. Exactly one snapshot
      expect(timeline.filter((t) => t.kind === 'snapshot').length).toBe(1);

      // 3. Mid-init events & post-init events delivered exactly once (no duplicates)
      const locEvents = timeline.filter(
        (t) => t.kind === 'tracking' && t.data.type === 'RIDER_LOCATION_UPDATED'
      );
      expect(locEvents.length).toBe(2);
      expect(locEvents[0].data.location).toEqual({ lat: 27.185, lng: 78.015 });
      expect(locEvents[1].data.location).toEqual({ lat: 27.187, lng: 78.017 });

      const statusEvents = timeline.filter(
        (t) =>
          t.kind === 'tracking' &&
          t.data.type === 'ORDER_STATUS_UPDATED' &&
          t.data.status === 'PICKED_UP'
      );
      expect(statusEvents.length).toBe(1);

      socket.close();
    } finally {
      spy.mockRestore();
    }
  });

  it('2. rider reconnect syncs pre-existing offers, deduplicates mid-sync offers, and delivers post-sync offers', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];
    const restaurant = restaurants[0];
    const customer = customers[0];

    // Offer 1 created BEFORE rider connects
    const order1 = await createReadyOrder({ customer, restaurant, key: 'r-sync-pre-1' });
    const d1 = await dispatchService.dispatchOrder(order1, {
      offerExpiryMs: 10000,
      scheduleQueueJobs: false,
    });

    const origSync = ridersService.getOutstandingOffersForSync;
    let syncStarted;
    const syncStartedPromise = new Promise((resolve) => {
      syncStarted = resolve;
    });

    const spy = vi
      .spyOn(ridersService, 'getOutstandingOffersForSync')
      .mockImplementation(async (rid) => {
        const res = await origSync(rid);
        syncStarted();
        await sleep(120);
        return res;
      });

    try {
      const socket = ioClient(baseUrl, {
        auth: { token: rider.token },
        transports: ['websocket'],
        reconnection: false,
      });

      const syncEvents = [];
      const liveOffers = [];
      socket.on('offers:sync', (p) => syncEvents.push(p));
      socket.on('offer:created', (e) => liveOffers.push(e));

      await syncStartedPromise;

      // Simulate Offer 1 (already in sync result) also arriving on Redis Pub/Sub mid-sync (must be deduplicated)
      await dispatchService.publishOfferNotification(d1.offer);

      // Offer 2 created WHILE sync is executing (must be buffered & emitted once)
      const order2 = await createReadyOrder({ customer, restaurant, key: 'r-sync-mid-2' });
      const d2 = await dispatchService.dispatchOrder(order2, {
        offerExpiryMs: 10000,
        scheduleQueueJobs: false,
      });

      for (let i = 0; i < 30; i += 1) {
        if (syncEvents.length > 0 && liveOffers.some((o) => o.offer_id === d2.offer.offerId)) {
          break;
        }
        await sleep(25);
      }

      // Offer 3 created AFTER sync completes
      const order3 = await createReadyOrder({ customer, restaurant, key: 'r-sync-post-3' });
      const d3 = await dispatchService.dispatchOrder(order3, {
        offerExpiryMs: 10000,
        scheduleQueueJobs: false,
      });

      for (let i = 0; i < 30; i += 1) {
        if (liveOffers.some((o) => o.offer_id === d3.offer.offerId)) break;
        await sleep(25);
      }

      expect(syncEvents.length).toBe(1);
      expect(syncEvents[0].offers.map((o) => o.offer_id)).toEqual([d1.offer.offerId]);

      // Offer 1 was in offers:sync so it must NOT be duplicated in offer:created
      expect(liveOffers.filter((o) => o.offer_id === d1.offer.offerId).length).toBe(0);
      // Offer 2 (mid-sync) and Offer 3 (post-sync) each delivered exactly once
      expect(liveOffers.filter((o) => o.offer_id === d2.offer.offerId).length).toBe(1);
      expect(liveOffers.filter((o) => o.offer_id === d3.offer.offerId).length).toBe(1);

      socket.close();
    } finally {
      spy.mockRestore();
    }
  });

  it('3. supports multiple sockets for one rider without duplicating Redis subscriptions', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];

    const [s1, s2] = await Promise.all([connectSocket(rider.token), connectSocket(rider.token)]);
    const rec1 = [];
    const rec2 = [];
    s1.on('offer:created', (e) => rec1.push(e));
    s2.on('offer:created', (e) => rec2.push(e));

    await sleep(60);
    expect(trackingService.getActiveRiderOfferSubscriptionCount()).toBe(1);

    const orderId = await createReadyOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'multi-r-312',
    });
    await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });

    for (let i = 0; i < 20; i += 1) {
      if (rec1.length > 0 && rec2.length > 0) break;
      await sleep(25);
    }

    expect(rec1.length).toBe(1);
    expect(rec2.length).toBe(1);

    s1.close();
    s2.close();
  });

  it('4. prevents different riders from receiving each other offers', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 2 });
    const [riderA, riderB] = riders;
    await User.updateOne({ id: riderA.id }, { $set: { activeOrderCount: 5 } });

    const sA = await connectSocket(riderA.token);
    const sB = await connectSocket(riderB.token);
    const recA = [];
    const recB = [];
    sA.on('offer:created', (e) => recA.push(e));
    sB.on('offer:created', (e) => recB.push(e));

    await sleep(60);

    const orderId = await createReadyOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'iso-r-312',
    });
    await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });

    for (let i = 0; i < 20; i += 1) {
      if (recB.length > 0) break;
      await sleep(25);
    }
    await sleep(40);

    expect(recB.length).toBe(1);
    expect(recA.length).toBe(0);

    sA.close();
    sB.close();
  });

  it('5. cleans up rider Redis subscription when rider disconnects during initialization', async () => {
    const { riders } = await setupActors({ riders: 1 });
    const rider = riders[0];

    const origSync = ridersService.getOutstandingOffersForSync;
    let syncStarted;
    const syncStartedPromise = new Promise((resolve) => {
      syncStarted = resolve;
    });

    const spy = vi
      .spyOn(ridersService, 'getOutstandingOffersForSync')
      .mockImplementation(async (rid) => {
        syncStarted();
        await sleep(150);
        return origSync(rid);
      });

    try {
      const socket = await connectSocket(rider.token);
      await syncStartedPromise;

      // Disconnect while getOutstandingOffersForSync is still running
      socket.close();

      for (let i = 0; i < 30; i += 1) {
        if (trackingService.getActiveRiderOfferSubscriptionCount() === 0) break;
        await sleep(25);
      }
      expect(trackingService.getActiveRiderOfferSubscriptionCount()).toBe(0);
    } finally {
      spy.mockRestore();
    }
  });

  it('6. enforces SOCKET_ALLOWED_ORIGINS CORS allowlist on Socket.IO', async () => {
    const { customers } = await setupActors({ riders: 0 });
    const customer = customers[0];

    // Allowed origin succeeds
    const allowedSocket = await connectSocket(customer.token, {
      extraHeaders: { origin: 'http://allowed.tomato.local' },
    });
    expect(allowedSocket.connected).toBe(true);
    allowedSocket.close();

    // Disallowed origin is rejected
    await expect(
      connectSocket(customer.token, {
        extraHeaders: { origin: 'http://evil.attacker.example' },
      })
    ).rejects.toThrow();
  });
});
