import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const http = require('http');
const request = require('supertest');
const { io: ioClient } = require('socket.io-client');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_1';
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
const etaService = require('../src/modules/tracking/eta.service');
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

async function setupAssignedOrder({ withDeliveryLocation = true } = {}) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: 2,
    restaurants: 2,
    customers: 2,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 2,
  });

  const [rider, otherRider] = evalRes.body.riders;
  const [restaurant, otherRestaurant] = evalRes.body.restaurants;
  const [customer, otherCustomer] = evalRes.body.customers;

  const restDoc = await User.findOne({ id: restaurant.id });
  await request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

  const orderPayload = {
    restaurantId: restaurant.id,
    items: [{ name: 'Paneer Biryani', quantity: 1, price: 250 }],
  };
  if (withDeliveryLocation) {
    orderPayload.deliveryLocation = { lat: 27.19, lng: 78.02 };
  }

  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', `track-order-${Date.now()}-${Math.random()}`)
    .send(orderPayload);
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

  const dispatchRes = await dispatchService.dispatchOrder(orderId, {
    offerExpiryMs: 5000,
    scheduleQueueJobs: false,
  });
  expect(dispatchRes.dispatched).toBe(true);

  const acceptRes = await request(app)
    .post(`/api/riders/${rider.id}/offers/${dispatchRes.offer.offerId}/accept`)
    .set('Authorization', `Bearer ${rider.token}`);
  expect(acceptRes.status).toBe(200);

  return {
    orderId,
    rider,
    otherRider,
    restaurant,
    otherRestaurant,
    customer,
    otherCustomer,
  };
}

describe('Phase 3.1 — Real-Time Order Tracking & ETA', () => {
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

  it('1. authenticates Socket.IO connection with valid JWT', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 0,
      restaurants: 0,
      customers: 1,
    });
    const customer = evalRes.body.customers[0];

    const socket = await connectSocket(customer.token);
    expect(socket.connected).toBe(true);
    socket.close();
  });

  it('2. rejects missing or invalid JWT on Socket.IO handshake', async () => {
    await expect(connectSocket(null)).rejects.toThrow();
    await expect(connectSocket('invalid.jwt.token')).rejects.toThrow();
  });

  it('3. rejects unauthorized order subscription on Socket.IO', async () => {
    const { orderId, otherCustomer, otherRider } = await setupAssignedOrder();

    const s1 = await connectSocket(otherCustomer.token);
    const ack1 = await new Promise((resolve) => {
      s1.emit('order:subscribe', { orderId }, resolve);
    });
    expect(ack1.ok).toBe(false);
    expect(ack1.error.code).toBe('FORBIDDEN');
    s1.close();

    const s2 = await connectSocket(otherRider.token);
    const ack2 = await new Promise((resolve) => {
      s2.emit('order:subscribe', { orderId }, resolve);
    });
    expect(ack2.ok).toBe(false);
    expect(ack2.error.code).toBe('FORBIDDEN');
    s2.close();
  });

  it('4. allows authorized customer to subscribe to order on Socket.IO and receive snapshot', async () => {
    const { orderId, customer } = await setupAssignedOrder();

    const socket = await connectSocket(customer.token);
    const ack = await new Promise((resolve) => {
      socket.emit('order:subscribe', { orderId }, resolve);
    });

    expect(ack.ok).toBe(true);
    expect(ack.snapshot.order_id).toBe(orderId);
    expect(ack.snapshot.status).toBe('READY');
    expect(ack.snapshot.eta.available).toBe(true);
    socket.close();
  });

  it('5. allows restaurant and assigned rider to subscribe to order tracking', async () => {
    const { orderId, restaurant, rider, otherRestaurant } = await setupAssignedOrder();

    const restSocket = await connectSocket(restaurant.token);
    const restAck = await new Promise((resolve) => {
      restSocket.emit('order:subscribe', { orderId }, resolve);
    });
    expect(restAck.ok).toBe(true);
    restSocket.close();

    const riderSocket = await connectSocket(rider.token);
    const riderAck = await new Promise((resolve) => {
      riderSocket.emit('order:subscribe', { orderId }, resolve);
    });
    expect(riderAck.ok).toBe(true);
    riderSocket.close();

    const otherRestSocket = await connectSocket(otherRestaurant.token);
    const otherAck = await new Promise((resolve) => {
      otherRestSocket.emit('order:subscribe', { orderId }, resolve);
    });
    expect(otherAck.ok).toBe(false);
    expect(otherAck.error.code).toBe('FORBIDDEN');
    otherRestSocket.close();
  });

  it('6. streams initial tracking snapshot over SSE GET /api/orders/:id/track', async () => {
    const { orderId, customer } = await setupAssignedOrder();

    const sse = await openSseStream(`/api/orders/${orderId}/track`, customer.token);
    try {
      expect(sse.statusCode).toBe(200);
      expect(sse.headers['content-type']).toContain('text/event-stream');

      for (let i = 0; i < 20; i += 1) {
        if (sse.events.length > 0) break;
        await sleep(25);
      }

      expect(sse.events.length).toBeGreaterThanOrEqual(1);
      expect(sse.events[0].event).toBe('TRACKING_SNAPSHOT');
      expect(sse.events[0].data.order_id).toBe(orderId);
      expect(sse.events[0].data.eta.available).toBe(true);
    } finally {
      sse.close();
    }
  });

  it('7. streams RIDER_LOCATION_UPDATED events over SSE when rider updates location', async () => {
    const { orderId, customer, rider } = await setupAssignedOrder();

    const sse = await openSseStream(`/api/orders/${orderId}/track`, customer.token);
    try {
      for (let i = 0; i < 20; i += 1) {
        if (sse.events.length > 0) break;
        await sleep(25);
      }

      await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.185, lng: 78.015 });

      for (let i = 0; i < 20; i += 1) {
        if (sse.events.some((e) => e.event === 'RIDER_LOCATION_UPDATED')) break;
        await sleep(25);
      }

      const locEvent = sse.events.find((e) => e.event === 'RIDER_LOCATION_UPDATED');
      expect(locEvent).toBeTruthy();
      expect(locEvent.data.order_id).toBe(orderId);
      expect(locEvent.data.rider_id).toBe(rider.id);
      expect(locEvent.data.location).toEqual({ lat: 27.185, lng: 78.015 });
      expect(locEvent.data.eta.available).toBe(true);
    } finally {
      sse.close();
    }
  });

  it('8. streams ORDER_STATUS_UPDATED events over SSE when order status changes', async () => {
    const { orderId, customer, rider } = await setupAssignedOrder();

    const sse = await openSseStream(`/api/orders/${orderId}/track`, customer.token);
    try {
      for (let i = 0; i < 20; i += 1) {
        if (sse.events.length > 0) break;
        await sleep(25);
      }

      await request(app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ status: 'PICKED_UP' });

      for (let i = 0; i < 20; i += 1) {
        if (sse.events.some((e) => e.event === 'ORDER_STATUS_UPDATED')) break;
        await sleep(25);
      }

      const statusEvent = sse.events.find((e) => e.event === 'ORDER_STATUS_UPDATED');
      expect(statusEvent).toBeTruthy();
      expect(statusEvent.data.status).toBe('PICKED_UP');
    } finally {
      sse.close();
    }
  });

  it('9. cleans up Redis Pub/Sub subscription when SSE client disconnects', async () => {
    const { orderId, customer } = await setupAssignedOrder();

    const sse = await openSseStream(`/api/orders/${orderId}/track`, customer.token);
    for (let i = 0; i < 20; i += 1) {
      if (sse.events.length > 0) break;
      await sleep(25);
    }
    expect(trackingService.getActiveSubscriptionCount()).toBe(1);

    sse.close();
    for (let i = 0; i < 20; i += 1) {
      if (trackingService.getActiveSubscriptionCount() === 0) break;
      await sleep(25);
    }
    expect(trackingService.getActiveSubscriptionCount()).toBe(0);
  });

  it('10. broadcasts rider location updates to Socket.IO room subscribers', async () => {
    const { orderId, customer, rider } = await setupAssignedOrder();

    const socket = await connectSocket(customer.token);
    const received = [];
    socket.on('order:tracking', (ev) => received.push(ev));

    await new Promise((resolve) => {
      socket.emit('order:subscribe', { orderId }, resolve);
    });

    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 27.186, lng: 78.016 });

    for (let i = 0; i < 20; i += 1) {
      if (received.some((e) => e.type === 'RIDER_LOCATION_UPDATED')) break;
      await sleep(25);
    }

    const locEv = received.find((e) => e.type === 'RIDER_LOCATION_UPDATED');
    expect(locEv).toBeTruthy();
    expect(locEv.location).toEqual({ lat: 27.186, lng: 78.016 });
    expect(locEv.eta.available).toBe(true);
    socket.close();
  });

  it('11. calculates ETA using Haversine distance and configurable speed', async () => {
    const dist = etaService.calculateHaversineDistanceKm(27.1767, 78.0081, 27.19, 78.02);
    expect(dist).toBeGreaterThan(1);
    expect(dist).toBeLessThan(3);

    const eta = await etaService.calculateOrderEta(
      {
        id: 'order-eta-1',
        assignedRiderId: 'rider-1',
        deliveryLocation: { lat: 27.19, lng: 78.02 },
      },
      { available: true, location: { lat: 27.1767, lng: 78.0081 } },
      { averageSpeedKmh: 25 }
    );

    expect(eta.available).toBe(true);
    expect(eta.distanceKm).toBeCloseTo(dist, 2);
    expect(eta.etaSeconds).toBeGreaterThan(0);
    expect(eta.etaMinutes).toBeGreaterThan(0);
    expect(eta.estimateType).toBe('straight_line_haversine');
    expect(eta.calculatedAt).toBeTruthy();
  });

  it('12. recalculates ETA as rider moves closer to delivery destination', async () => {
    const { orderId, rider, customer } = await setupAssignedOrder();

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });

    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 27.17, lng: 78.0 });

    const snap1 = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customer.id,
      role: 'customer',
    });

    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 27.188, lng: 78.018 });

    const snap2 = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customer.id,
      role: 'customer',
    });

    expect(snap2.eta.distanceKm).toBeLessThan(snap1.eta.distanceKm);
    expect(snap2.eta.etaSeconds).toBeLessThan(snap1.eta.etaSeconds);
  });

  it('13. returns ETA unavailable when delivery destination coordinates are missing', async () => {
    const { orderId, rider, customer } = await setupAssignedOrder({ withDeliveryLocation: false });

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });

    const snap = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customer.id,
      role: 'customer',
    });

    expect(snap.eta.available).toBe(false);
    expect(snap.eta.reason).toBe('DELIVERY_LOCATION_MISSING');
  });

  it('14. returns ETA unavailable when rider location is stale (heartbeat expired)', async () => {
    const { orderId, rider, customer } = await setupAssignedOrder();

    // Remove heartbeat key to simulate 60s silence
    const redis = getRedisClient();
    await redis.del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`);

    const snap = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customer.id,
      role: 'customer',
    });

    expect(snap.rider_location).toBeNull();
    expect(snap.eta.available).toBe(false);
    expect(snap.eta.reason).toBe('RIDER_LOCATION_STALE');
  });

  it('15. synchronizes outstanding pending offers on rider Socket.IO reconnect', async () => {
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

    // Create 2 orders: 1 active PENDING offer, 1 EXPIRED offer
    const createReady = async (key) => {
      const r = await request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${customer.token}`)
        .set('Idempotency-Key', key)
        .send({ restaurantId: restaurant.id, items: [{ name: 'Dosa', quantity: 1, price: 100 }] });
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
    };

    const order1 = await createReady('sync-ord-1');
    const order2 = await createReady('sync-ord-2');

    const d1 = await dispatchService.dispatchOrder(order1, {
      offerExpiryMs: 10000,
      scheduleQueueJobs: false,
    });
    const d2 = await dispatchService.dispatchOrder(order2, {
      offerExpiryMs: 50,
      scheduleQueueJobs: false,
    });
    await sleep(70);
    await dispatchService.expireOffer(d2.offer.offerId, { scheduleQueueJobs: false });

    // Connect rider via Socket.IO and listen for offers:sync
    const socket = ioClient(baseUrl, {
      auth: { token: rider.token },
      transports: ['websocket'],
      reconnection: false,
    });

    const syncPayload = await new Promise((resolve, reject) => {
      socket.on('offers:sync', resolve);
      socket.on('connect_error', reject);
    });

    expect(syncPayload.offers.length).toBe(1);
    expect(syncPayload.offers[0].offer_id).toBe(d1.offer.offerId);
    expect(syncPayload.offers[0].order_id).toBe(order1);
    expect(syncPayload.offers[0].expires_at).toBeTruthy();
    socket.close();
  });

  it('16. prevents another customer from accessing SSE tracking or track-ticket', async () => {
    const { orderId, otherCustomer } = await setupAssignedOrder();

    const sseRes = await request(app)
      .get(`/api/orders/${orderId}/track`)
      .set('Authorization', `Bearer ${otherCustomer.token}`);
    expect(sseRes.status).toBe(403);
    expect(sseRes.body.error.code).toBe('FORBIDDEN');

    const ticketRes = await request(app)
      .post(`/api/orders/${orderId}/track-ticket`)
      .set('Authorization', `Bearer ${otherCustomer.token}`);
    expect(ticketRes.status).toBe(403);
    expect(ticketRes.body.error.code).toBe('FORBIDDEN');
  });
});
