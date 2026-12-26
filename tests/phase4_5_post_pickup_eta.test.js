import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const http = require('http');
const request = require('supertest');
const { io: ioClient } = require('socket.io-client');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_5_eta_tracking';
process.env.AVERAGE_RIDER_SPEED_KMH = '25';
process.env.RIDER_HEARTBEAT_TTL_SECONDS = '60';
process.env.SSE_TICKET_TTL_SECONDS = '60';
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

async function clearRedisKeys() {
  const redis = getRedisClient();
  await redis.del(ridersService.RIDERS_GEO_KEY);
  const hbKeys = await redis.keys(`${ridersService.RIDER_HEARTBEAT_PREFIX}*`);
  if (hbKeys.length > 0) {
    await redis.del(...hbKeys);
  }
  const ticketKeys = await redis.keys('sse:ticket:*');
  if (ticketKeys.length > 0) {
    await redis.del(...ticketKeys);
  }
}

async function setupActorsAndAssignedReadyOrder({
  restaurantCoords = { lat: 27.1767, lng: 78.0081 },
  riderCoords = { lat: 27.1867, lng: 78.0181 },
  deliveryCoords = { lat: 27.22, lng: 78.05 },
} = {}) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: 1,
    restaurants: 1,
    customers: 2,
    near: restaurantCoords,
    rider_capacity: 2,
  });
  expect(evalRes.status).toBe(201);

  const rider = evalRes.body.riders[0];
  const restaurant = evalRes.body.restaurants[0];
  const [customerA, customerB] = evalRes.body.customers;

  // Pin deterministic restaurant coordinates
  await User.updateOne({ id: restaurant.id }, { $set: { location: restaurantCoords } });

  // Place rider at deterministic coordinates
  await request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send(riderCoords);

  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customerA.token}`)
    .set('Idempotency-Key', `p45-ord-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      deliveryLocation: deliveryCoords,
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

  const d = await dispatchService.dispatchOrder(orderId, { scheduleQueueJobs: false });
  expect(d.dispatched).toBe(true);
  await dispatchService.acceptOffer(rider.id, d.offer.offerId);

  return {
    orderId,
    rider,
    restaurant,
    customerA,
    customerB,
    restaurantCoords,
    riderCoords,
    deliveryCoords,
  };
}

describe('Phase 4.5 — Post-Pickup ETA Recalculation & Real-Time Tracking Verification', () => {
  let httpServer = null;
  let baseUrl = '';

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
    await new Promise((resolve) => {
      httpServer.listen(0, '127.0.0.1', () => {
        const addr = httpServer.address();
        baseUrl = `http://127.0.0.1:${addr.port}`;
        resolve();
      });
    });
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
    await disconnectRedis();
    await disconnectDB();
  });

  it('Scenario A & B: READY order targets restaurant_pickup and recalculates ETA when rider moves', async () => {
    const { orderId, rider, customerA, restaurantCoords, riderCoords } =
      await setupActorsAndAssignedReadyOrder();

    const snap1 = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customerA.id,
      role: 'customer',
    });

    const expectedDist1 = etaService.calculateHaversineDistanceKm(
      riderCoords.lat,
      riderCoords.lng,
      restaurantCoords.lat,
      restaurantCoords.lng
    );

    expect(snap1.status).toBe('READY');
    expect(snap1.eta.available).toBe(true);
    expect(snap1.eta.targetType).toBe('restaurant_pickup');
    expect(snap1.eta.distanceKm).toBeCloseTo(expectedDist1, 2);

    // Move rider closer to restaurant
    const closerCoords = { lat: 27.179, lng: 78.01 };
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send(closerCoords);

    const snap2 = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customerA.id,
      role: 'customer',
    });

    expect(snap2.rider_location.lat).toBeCloseTo(closerCoords.lat, 3);
    expect(snap2.rider_location.lng).toBeCloseTo(closerCoords.lng, 3);
    expect(snap2.eta.targetType).toBe('restaurant_pickup');
    expect(snap2.eta.distanceKm).toBeLessThan(snap1.eta.distanceKm);
  });

  it('Scenario C, D & E: PICKED_UP switches ETA to customer_delivery and updates as rider moves', async () => {
    const { orderId, rider, customerA, deliveryCoords } = await setupActorsAndAssignedReadyOrder({
      restaurantCoords: { lat: 27.1767, lng: 78.0081 },
      riderCoords: { lat: 27.1768, lng: 78.0082 },
      deliveryCoords: { lat: 27.23, lng: 78.06 },
    });

    const pickupRes = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });
    expect(pickupRes.status).toBe(200);
    expect(pickupRes.body.status).toBe('PICKED_UP');

    const pickedUpOutbox = await OutboxEvent.findOne({
      aggregateId: orderId,
      eventType: 'ORDER_STATUS_UPDATED',
      'payload.status': 'PICKED_UP',
    }).lean();
    expect(pickedUpOutbox).not.toBeNull();
    expect(pickedUpOutbox.payload.timestamp).toBeTruthy();

    const snapAfterPickup = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customerA.id,
      role: 'customer',
    });

    const expectedDist = etaService.calculateHaversineDistanceKm(
      27.1768,
      78.0082,
      deliveryCoords.lat,
      deliveryCoords.lng
    );

    expect(snapAfterPickup.status).toBe('PICKED_UP');
    expect(snapAfterPickup.eta.available).toBe(true);
    expect(snapAfterPickup.eta.targetType).toBe('customer_delivery');
    expect(snapAfterPickup.eta.estimateType).toBe('straight_line_haversine');
    expect(snapAfterPickup.eta.averageSpeedKmh).toBe(25);
    expect(snapAfterPickup.eta.distanceKm).toBeCloseTo(expectedDist, 2);

    // Move rider halfway toward customer
    const midCoords = { lat: 27.205, lng: 78.035 };
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send(midCoords);

    const snapMoved = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customerA.id,
      role: 'customer',
    });
    expect(snapMoved.eta.targetType).toBe('customer_delivery');
    expect(snapMoved.eta.distanceKm).toBeLessThan(snapAfterPickup.eta.distanceKm);
    expect(snapMoved.eta.etaSeconds).toBeLessThan(snapAfterPickup.eta.etaSeconds);
  });

  it('Scenario F & G: stale heartbeat after pickup reports unavailable ETA until rider sends fresh location', async () => {
    const { orderId, rider, customerA } = await setupActorsAndAssignedReadyOrder();
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });

    const redis = getRedisClient();
    await redis.del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`);

    const staleSnap = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customerA.id,
      role: 'customer',
    });
    expect(staleSnap.rider_location).toBeNull();
    expect(staleSnap.eta.available).toBe(false);
    expect(staleSnap.eta.reason).toBe('RIDER_LOCATION_STALE');

    // Rider comes online again with fresh coordinates
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 27.2, lng: 78.03 });

    const freshSnap = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customerA.id,
      role: 'customer',
    });
    expect(freshSnap.rider_location).not.toBeNull();
    expect(freshSnap.eta.available).toBe(true);
    expect(freshSnap.eta.targetType).toBe('customer_delivery');
  });

  it('Scenario H: SSE ticket auth, snapshot, location update, PICKED_UP status, and invalid ticket rejection', async () => {
    const { orderId, rider, customerA, customerB } = await setupActorsAndAssignedReadyOrder();

    // Unauthorized customer cannot mint ticket
    const unauthTicketRes = await request(app)
      .post(`/api/orders/${orderId}/track-ticket`)
      .set('Authorization', `Bearer ${customerB.token}`);
    expect(unauthTicketRes.status).toBe(403);

    const ticketRes = await request(app)
      .post(`/api/orders/${orderId}/track-ticket`)
      .set('Authorization', `Bearer ${customerA.token}`);
    expect(ticketRes.status).toBe(201);
    const ticket = ticketRes.body.ticket;

    // Invalid ticket is rejected
    const badSseRes = await fetch(`${baseUrl}/api/orders/${orderId}/track?ticket=invalid-ticket`);
    expect(badSseRes.status).toBe(401);

    const abortController = new AbortController();
    const sseRes = await fetch(`${baseUrl}/api/orders/${orderId}/track?ticket=${ticket}`, {
      signal: abortController.signal,
    });
    expect(sseRes.status).toBe(200);

    // Reusing single-use ticket is rejected
    const reuseRes = await fetch(`${baseUrl}/api/orders/${orderId}/track?ticket=${ticket}`);
    expect(reuseRes.status).toBe(401);

    const reader = sseRes.body.getReader();
    const decoder = new TextDecoder();
    let collected = '';

    const readUntil = async (predicate, timeoutMs = 4000) => {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        if (predicate(collected)) return;
        const { value, done } = await reader.read();
        if (done) break;
        collected += decoder.decode(value, { stream: true });
      }
      throw new Error(`Timed out waiting for SSE event. Received:\n${collected}`);
    };

    try {
      await readUntil((txt) => txt.includes('TRACKING_SNAPSHOT') && txt.includes('restaurant_pickup'));

      // Transition to PICKED_UP and send a rider location update
      await request(app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ status: 'PICKED_UP' });

      await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.205, lng: 78.035 });

      await readUntil(
        (txt) =>
          txt.includes('RIDER_LOCATION_UPDATED') &&
          txt.includes('customer_delivery') &&
          txt.includes('27.205')
      );
    } finally {
      abortController.abort();
      await reader.cancel().catch(() => {});
    }
  });

  it('Scenario I: Socket.IO delivers snapshot and post-pickup ETA while blocking unauthorized customers', async () => {
    const { orderId, rider, customerA, customerB } = await setupActorsAndAssignedReadyOrder();

    const socketA = ioClient(baseUrl, {
      auth: { token: customerA.token },
      transports: ['websocket'],
    });
    const socketB = ioClient(baseUrl, {
      auth: { token: customerB.token },
      transports: ['websocket'],
    });

    try {
      await Promise.all([
        new Promise((resolve, reject) => {
          socketA.on('connect', resolve);
          socketA.on('connect_error', reject);
        }),
        new Promise((resolve, reject) => {
          socketB.on('connect', resolve);
          socketB.on('connect_error', reject);
        }),
      ]);

      // Customer B cannot subscribe to Customer A's order
      const subB = await new Promise((resolve) => {
        socketB.emit('order:subscribe', { orderId }, resolve);
      });
      expect(subB.ok).toBe(false);
      expect(subB.error.code).toBe('FORBIDDEN');

      const eventsA = [];
      socketA.on('order:tracking', (ev) => eventsA.push(ev));

      const snapshotPromise = new Promise((resolve) => {
        socketA.once('order:snapshot', resolve);
      });

      const subA = await new Promise((resolve) => {
        socketA.emit('order:subscribe', { orderId }, resolve);
      });
      expect(subA.ok).toBe(true);

      const snapshot = await snapshotPromise;
      expect(snapshot.status).toBe('READY');
      expect(snapshot.eta.targetType).toBe('restaurant_pickup');

      await request(app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ status: 'PICKED_UP' });

      await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.205, lng: 78.035 });

      await new Promise((resolve) => setTimeout(resolve, 250));
      const locEv = eventsA.find(
        (e) => e.type === 'RIDER_LOCATION_UPDATED' && e.eta?.targetType === 'customer_delivery'
      );
      expect(locEv).toBeDefined();
      expect(locEv.eta.available).toBe(true);
    } finally {
      socketA.disconnect();
      socketB.disconnect();
    }
  });

  it('Scenario J: DELIVERED terminal order does not expose an active delivery ETA', async () => {
    const { orderId, rider, customerA } = await setupActorsAndAssignedReadyOrder();

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });

    const beforeDeliv = await Order.findOne({ id: orderId }).lean();
    expect(beforeDeliv.assignedRiderId).toBe(rider.id);

    const delivRes = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'DELIVERED' });
    expect(delivRes.status).toBe(200);

    const snap = await trackingService.getInitialTrackingSnapshot(orderId, {
      id: customerA.id,
      role: 'customer',
    });
    expect(snap.status).toBe('DELIVERED');
    expect(snap.eta.available).toBe(false);
    expect(snap.eta.reason).toBe('ORDER_DELIVERED');
    expect(snap.eta.targetType).toBeNull();
  });
});
