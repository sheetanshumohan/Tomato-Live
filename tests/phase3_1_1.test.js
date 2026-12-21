import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const http = require('http');
const request = require('supertest');
const { io: ioClient } = require('socket.io-client');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_1_1';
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
const { processTrackingOutboxOnce } = require('../src/modules/dispatch/outboxProcessor');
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

function connectSocket(token) {
  return new Promise((resolve, reject) => {
    const socket = ioClient(baseUrl, {
      auth: token ? { token } : undefined,
      transports: ['websocket'],
      reconnection: false,
    });
    socket.on('connect', () => resolve(socket));
    socket.on('connect_error', (err) => {
      socket.close();
      reject(err);
    });
  });
}

function openSseStream(path, token) {
  return new Promise((resolve, reject) => {
    const req = http.get(
      `${baseUrl}${path}`,
      {
        agent: false,
        headers: token ? { Authorization: `Bearer ${token}` } : {},
      },
      (res) => {
        const events = [];
        let buffer = '';

        res.on('data', (chunk) => {
          buffer += chunk.toString('utf8');
          const parts = buffer.split('\n\n');
          buffer = parts.pop() || '';
          for (const block of parts) {
            if (!block.trim() || block.startsWith(':')) continue;
            const lines = block.split('\n');
            let eventName = 'message';
            let dataStr = '';
            for (const line of lines) {
              if (line.startsWith('event:')) eventName = line.slice(6).trim();
              if (line.startsWith('data:')) dataStr += line.slice(5).trim();
            }
            if (dataStr) {
              events.push({ event: eventName, data: JSON.parse(dataStr) });
            }
          }
        });

        resolve({
          statusCode: res.statusCode,
          headers: res.headers,
          events,
          close: () => {
            if (res.socket) res.socket.destroy();
            req.destroy();
            res.destroy();
          },
        });
      }
    );
    req.on('error', reject);
  });
}

async function setupActors({ riders = 2, restaurants = 1, customers = 1 } = {}) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders,
    restaurants,
    customers,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 3,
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

describe('Phase 3.1.1 — Tracking & Live Notification Reliability Fixes', () => {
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

  it('1. delivers live OFFER_CREATED notification to an already-connected rider socket', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];

    const socket = await connectSocket(rider.token);
    const received = [];
    socket.on('offer:created', (ev) => received.push(ev));

    // Wait briefly for Redis rider offer subscription to settle
    await sleep(50);

    const orderId = await createReadyOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'live-offer-1',
    });
    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    expect(d.dispatched).toBe(true);

    for (let i = 0; i < 20; i += 1) {
      if (received.length > 0) break;
      await sleep(25);
    }

    expect(received.length).toBe(1);
    expect(received[0].type).toBe('OFFER_CREATED');
    expect(received[0].offer_id).toBe(d.offer.offerId);
    expect(received[0].order_id).toBe(orderId);
    socket.close();
  });

  it('2. delivers OFFER_CREATED to two concurrent sockets for the same rider without duplicates', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];

    const [s1, s2] = await Promise.all([connectSocket(rider.token), connectSocket(rider.token)]);
    const rec1 = [];
    const rec2 = [];
    s1.on('offer:created', (ev) => rec1.push(ev));
    s2.on('offer:created', (ev) => rec2.push(ev));

    await sleep(50);

    const orderId = await createReadyOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'multi-sock-offer-1',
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
    expect(trackingService.getActiveRiderOfferSubscriptionCount()).toBe(1);

    s1.close();
    s2.close();
  });

  it('3. prevents Rider A from receiving Rider B offer notifications', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 2 });
    const [riderA, riderB] = riders;

    // Make riderA full so dispatch selects riderB
    await User.updateOne({ id: riderA.id }, { $set: { activeOrderCount: 3 } });

    const sockA = await connectSocket(riderA.token);
    const sockB = await connectSocket(riderB.token);
    const recA = [];
    const recB = [];
    sockA.on('offer:created', (ev) => recA.push(ev));
    sockB.on('offer:created', (ev) => recB.push(ev));

    await sleep(50);

    const orderId = await createReadyOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'iso-offer-1',
    });
    await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });

    for (let i = 0; i < 20; i += 1) {
      if (recB.length > 0) break;
      await sleep(25);
    }
    await sleep(50);

    expect(recB.length).toBe(1);
    expect(recA.length).toBe(0);

    sockA.close();
    sockB.close();
  });

  it('4. cleans up rider offer Redis subscription when last rider socket disconnects', async () => {
    const { riders } = await setupActors({ riders: 1 });
    const rider = riders[0];

    const s1 = await connectSocket(rider.token);
    const s2 = await connectSocket(rider.token);
    await sleep(50);
    expect(trackingService.getActiveRiderOfferSubscriptionCount()).toBe(1);

    s1.close();
    await sleep(50);
    expect(trackingService.getActiveRiderOfferSubscriptionCount()).toBe(1);

    s2.close();
    for (let i = 0; i < 20; i += 1) {
      if (trackingService.getActiveRiderOfferSubscriptionCount() === 0) break;
      await sleep(25);
    }
    expect(trackingService.getActiveRiderOfferSubscriptionCount()).toBe(0);
  });

  it('5. buffers events occurring during snapshot initialization and flushes them after snapshot', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];
    const customer = customers[0];
    const restaurant = restaurants[0];

    const orderId = await createReadyOrder({ customer, restaurant, key: 'buf-race-1' });
    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    await dispatchService.acceptOffer(rider.id, d.offer.offerId);

    // Inject delay into getInitialTrackingSnapshot to simulate slow DB/Redis during init
    const originalGetSnap = trackingService.getInitialTrackingSnapshot;
    let triggerMidInitEvents;
    const midInitPromise = new Promise((resolve) => {
      triggerMidInitEvents = resolve;
    });

    const spy = vi
      .spyOn(trackingService, 'getInitialTrackingSnapshot')
      .mockImplementation(async (oid, user) => {
        triggerMidInitEvents();
        await sleep(120);
        return originalGetSnap(oid, user);
      });

    try {
      const socket = await connectSocket(customer.token);
      const trackingEvents = [];
      const snapshots = [];
      socket.on('order:snapshot', (s) => snapshots.push(s));
      socket.on('order:tracking', (e) => trackingEvents.push(e));

      const subPromise = new Promise((resolve) => {
        socket.emit('order:subscribe', { orderId }, resolve);
      });

      // Wait until snapshot retrieval has started (after Redis subscription is already established)
      await midInitPromise;

      // Publish location + status update WHILE snapshot retrieval is still in flight
      await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.185, lng: 78.015 });

      await ordersService.updateOrderStatus(orderId, 'PICKED_UP', null, {
        id: rider.id,
        role: 'rider',
      });

      const ack = await subPromise;
      expect(ack.ok).toBe(true);

      await sleep(50);
      expect(snapshots.length).toBe(1);
      expect(trackingEvents.some((e) => e.type === 'RIDER_LOCATION_UPDATED')).toBe(true);
      expect(trackingEvents.some((e) => e.type === 'ORDER_STATUS_UPDATED')).toBe(true);
      socket.close();
    } finally {
      spy.mockRestore();
    }
  });

  it('6. persists durable tracking status events when Redis publish fails and recovers via outbox', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];
    const orderId = await createReadyOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'durable-status-1',
    });
    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    await dispatchService.acceptOffer(rider.id, d.offer.offerId);

    // Simulate Redis publish failure during PICKED_UP transition
    const pubSpy = vi
      .spyOn(trackingService, 'publishTrackingEvent')
      .mockRejectedValueOnce(new Error('redis_down'));

    await ordersService.updateOrderStatus(orderId, 'PICKED_UP', null, {
      id: rider.id,
      role: 'rider',
    });
    pubSpy.mockRestore();

    const pendingEv = await OutboxEvent.findOne({
      aggregateId: orderId,
      eventType: 'ORDER_STATUS_UPDATED',
      status: 'PENDING',
    });
    expect(pendingEv).toBeTruthy();

    // Recover via background tracking outbox processor once Redis is back
    const recoveredCount = await processTrackingOutboxOnce();
    expect(recoveredCount).toBeGreaterThanOrEqual(1);

    const processedEv = await OutboxEvent.findOne({ id: pendingEv.id });
    expect(processedEv.status).toBe('PROCESSED');
  });

  it('7. validates Redis pipeline.exec() results and fails cleanly without broadcasting on command error', async () => {
    const { riders, restaurants, customers } = await setupActors({ riders: 1 });
    const rider = riders[0];
    const orderId = await createReadyOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'pipe-err-1',
    });
    const d = await dispatchService.dispatchOrder(orderId, {
      offerExpiryMs: 5000,
      scheduleQueueJobs: false,
    });
    await dispatchService.acceptOffer(rider.id, d.offer.offerId);

    const redis = getRedisClient();
    const origPipeline = redis.pipeline.bind(redis);
    const pubSpy = vi.spyOn(trackingService, 'publishTrackingEvent');
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});

    const pipeSpy = vi.spyOn(redis, 'pipeline').mockImplementation(() => {
      const p = origPipeline();
      p.exec = async () => [
        [new Error('READONLY You cannot write against a read only replica'), null],
        [null, 'OK'],
      ];
      return p;
    });

    try {
      const res = await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.181, lng: 78.011 });

      expect(res.status).toBe(503);
      expect(res.body.error.code).toBe('REDIS_LOCATION_ERROR');
      expect(pubSpy).not.toHaveBeenCalled();
    } finally {
      pipeSpy.mockRestore();
      pubSpy.mockRestore();
      errSpy.mockRestore();
    }
  });

  it('8. binds SSE ticket to user and orderId and enforces single-use GETDEL', async () => {
    const { restaurants, customers } = await setupActors({ riders: 0 });
    const customer = customers[0];
    const restaurant = restaurants[0];

    const orderA = await createReadyOrder({ customer, restaurant, key: 'ticket-a' });
    const orderB = await createReadyOrder({ customer, restaurant, key: 'ticket-b' });

    const ticketRes = await request(app)
      .post(`/api/orders/${orderA}/track-ticket`)
      .set('Authorization', `Bearer ${customer.token}`);
    expect(ticketRes.status).toBe(201);
    const { ticket } = ticketRes.body;

    // Using Order A's ticket on Order B must be rejected with 403 FORBIDDEN
    const crossRes = await request(app).get(`/api/orders/${orderB}/track?ticket=${ticket}`);
    expect(crossRes.status).toBe(403);
    expect(crossRes.body.error.code).toBe('FORBIDDEN');

    // Ticket was already consumed by GETDEL on the rejected attempt, so reuse fails with 401
    const reuseRes = await request(app).get(`/api/orders/${orderA}/track?ticket=${ticket}`);
    expect(reuseRes.status).toBe(401);

    // Fresh ticket works on Order A and cannot be reused a second time
    const ticketRes2 = await request(app)
      .post(`/api/orders/${orderA}/track-ticket`)
      .set('Authorization', `Bearer ${customer.token}`);
    const sse = await openSseStream(
      `/api/orders/${orderA}/track?ticket=${ticketRes2.body.ticket}`,
      null
    );
    expect(sse.statusCode).toBe(200);
    sse.close();

    const reuseRes2 = await request(app).get(
      `/api/orders/${orderA}/track?ticket=${ticketRes2.body.ticket}`
    );
    expect(reuseRes2.status).toBe(401);
  });
});
