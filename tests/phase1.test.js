import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');
const mongoose = require('mongoose');

// Ensure test env is set before loading app/env
process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase1';
process.env.MONGO_URI = process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis, getRedisClient } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { OutboxEvent } = require('../src/models/OutboxEvent');

describe('Phase 1 — Tomato Live Backend Foundation', () => {
  beforeAll(async () => {
    await connectDB();
    await connectRedis();
    await Promise.all([
      User.syncIndexes(),
      Order.syncIndexes(),
      IdempotencyKey.syncIndexes(),
      OutboxEvent.syncIndexes(),
    ]);
  });

  beforeEach(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      IdempotencyKey.deleteMany({}),
      OutboxEvent.deleteMany({}),
    ]);
  });

  afterAll(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      IdempotencyKey.deleteMany({}),
      OutboxEvent.deleteMany({}),
    ]);
    await disconnectRedis();
    await disconnectDB();
  });

  it('1. verifies MongoDB and Redis connectivity via /health', async () => {
    expect(mongoose.connection.readyState).toBe(1);
    const pong = await getRedisClient().ping();
    expect(pong).toBe('PONG');

    const res = await request(app).get('/health');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
    expect(res.body.mongodb).toBe('connected');
    expect(res.body.redis).toBe('connected');
  });

  it('2. supports JWT authentication (register, login, /me)', async () => {
    const regRes = await request(app).post('/api/auth/register').send({
      name: 'Alice Customer',
      email: 'alice@example.com',
      password: 'password123',
      role: 'customer',
    });
    expect(regRes.status).toBe(201);
    expect(regRes.body.token).toBeTruthy();
    expect(regRes.body.user.email).toBe('alice@example.com');
    expect(regRes.body.user.passwordHash).toBeUndefined();

    const loginRes = await request(app).post('/api/auth/login').send({
      email: 'alice@example.com',
      password: 'password123',
    });
    expect(loginRes.status).toBe(200);
    expect(loginRes.body.token).toBeTruthy();

    const meRes = await request(app)
      .get('/api/auth/me')
      .set('Authorization', `Bearer ${loginRes.body.token}`);
    expect(meRes.status).toBe(200);
    expect(meRes.body.user.id).toBe(regRes.body.user.id);
    expect(meRes.body.user.role).toBe('customer');
  });

  it('3. rejects missing and invalid JWT tokens', async () => {
    const missingRes = await request(app).get('/api/auth/me');
    expect(missingRes.status).toBe(401);
    expect(missingRes.body.error.code).toBe('UNAUTHORIZED');

    const invalidRes = await request(app)
      .get('/api/auth/me')
      .set('Authorization', 'Bearer invalid.jwt.token');
    expect(invalidRes.status).toBe(401);
    expect(invalidRes.body.error.code).toBe('INVALID_TOKEN');
  });

  it('4. enforces role-based access control and blocks public privilege escalation', async () => {
    // Public registration must reject admin, rider, and restaurant roles
    for (const forbiddenRole of ['admin', 'rider', 'restaurant']) {
      const escRes = await request(app).post('/api/auth/register').send({
        name: `Escalation ${forbiddenRole}`,
        email: `esc_${forbiddenRole}@example.com`,
        password: 'password123',
        role: forbiddenRole,
      });
      expect(escRes.status).toBe(400);
      expect(escRes.body.error.code).toBe('VALIDATION_ERROR');
    }

    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 0,
      customers: 0,
      rider_capacity: 3,
    });
    const rider = evalRes.body.riders[0];

    // Riders cannot create orders
    const res = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${rider.token}`)
      .set('Idempotency-Key', 'rbac-test-1')
      .send({
        restaurantId: 'some-rest',
        items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      });
    expect(res.status).toBe(403);
    expect(res.body.error.code).toBe('FORBIDDEN');
  });

  it('5. creates evaluation actors with exact response structure and usable tokens', async () => {
    const evalRes = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 5,
        restaurants: 2,
        customers: 3,
        near: { lat: 27.1767, lng: 78.0081 },
        rider_capacity: 4,
      });

    expect(evalRes.status).toBe(201);
    expect(evalRes.body.rider_capacity).toBe(4);
    expect(evalRes.body.riders).toHaveLength(5);
    expect(evalRes.body.restaurants).toHaveLength(2);
    expect(evalRes.body.customers).toHaveLength(3);

    const sampleRider = evalRes.body.riders[0];
    expect(Object.keys(sampleRider).sort()).toEqual(['capacity', 'id', 'token']);
    expect(sampleRider.capacity).toBe(4);
    expect(Object.keys(evalRes.body.restaurants[0]).sort()).toEqual(['id', 'token']);
    expect(Object.keys(evalRes.body.customers[0]).sort()).toEqual(['id', 'token']);

    const dbRider = await User.findOne({ id: sampleRider.id });
    expect(dbRider).toBeTruthy();
    expect(dbRider.role).toBe('rider');
    expect(dbRider.riderCapacity).toBe(4);

    // Verify returned JWT token is usable
    const meRes = await request(app)
      .get('/api/auth/me')
      .set('Authorization', `Bearer ${sampleRider.token}`);
    expect(meRes.status).toBe(200);
    expect(meRes.body.user.id).toBe(sampleRider.id);
  });

  it('6. creates an order successfully and returns id, status, and total', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      rider_capacity: 2,
    });
    const customer = evalRes.body.customers[0];
    const restaurant = evalRes.body.restaurants[0];

    const orderRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'order-create-1')
      .send({
        restaurantId: restaurant.id,
        items: [
          { name: 'Paneer Tikka', quantity: 2, price: 150 },
          { name: 'Naan', quantity: 2, price: 40 },
        ],
      });

    expect(orderRes.status).toBe(201);
    expect(orderRes.body.id).toBeTruthy();
    expect(orderRes.body.status).toBe('PLACED');
    expect(orderRes.body.total).toBe(380);

    // Reject client-supplied inconsistent total
    const badTotalRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'order-bad-total-1')
      .send({
        restaurantId: restaurant.id,
        items: [{ name: 'Paneer Tikka', quantity: 2, price: 150 }],
        total: 1,
      });
    expect(badTotalRes.status).toBe(400);
    expect(badTotalRes.body.error.code).toBe('INVALID_ORDER_TOTAL');
  });

  it('7. handles duplicate Idempotency-Key without creating duplicate orders', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 0,
      restaurants: 1,
      customers: 1,
      rider_capacity: 2,
    });
    const customer = evalRes.body.customers[0];
    const restaurant = evalRes.body.restaurants[0];

    const payload = {
      restaurantId: restaurant.id,
      items: [{ name: 'Dosa', quantity: 1, price: 120 }],
    };

    const first = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'dup-key-1')
      .send(payload);
    expect(first.status).toBe(201);

    const second = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'dup-key-1')
      .send(payload);
    expect(second.status).toBe(201);
    expect(second.body.id).toBe(first.body.id);

    const count = await Order.countDocuments({});
    expect(count).toBe(1);

    // Reusing same key with different payload must be rejected
    const conflict = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'dup-key-1')
      .send({
        restaurantId: restaurant.id,
        items: [{ name: 'Idli', quantity: 2, price: 80 }],
      });
    expect(conflict.status).toBe(422);
  });

  it('8. handles concurrent identical order requests safely with Idempotency-Key', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 0,
      restaurants: 1,
      customers: 1,
      rider_capacity: 2,
    });
    const customer = evalRes.body.customers[0];
    const restaurant = evalRes.body.restaurants[0];

    const payload = {
      restaurantId: restaurant.id,
      items: [{ name: 'Thali', quantity: 1, price: 220 }],
    };

    const requests = Array.from({ length: 10 }, () =>
      request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${customer.token}`)
        .set('Idempotency-Key', 'concurrent-key-1')
        .send(payload)
    );

    const responses = await Promise.all(requests);
    const ids = new Set(responses.map((r) => r.body.id));

    responses.forEach((r) => {
      expect(r.status).toBe(201);
      expect(r.body.id).toBeTruthy();
    });
    expect(ids.size).toBe(1);

    const count = await Order.countDocuments({});
    expect(count).toBe(1);
  });

  it('9. rejects invalid state transitions and concurrent conflicting status updates', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      rider_capacity: 2,
    });
    const customer = evalRes.body.customers[0];
    const restaurant = evalRes.body.restaurants[0];

    const orderRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'state-test-1')
      .send({
        restaurantId: restaurant.id,
        items: [{ name: 'Pizza', quantity: 1, price: 300 }],
      });
    const orderId = orderRes.body.id;

    // Cannot jump from PLACED -> READY
    const jumpRes = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
    expect(jumpRes.status).toBe(409);
    expect(jumpRes.body.error.code).toBe('INVALID_STATE_TRANSITION');

    // Simulate payment succeeded, then test concurrent ACCEPTED transitions
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });

    const [accept1, accept2] = await Promise.all([
      request(app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${restaurant.token}`)
        .send({ status: 'ACCEPTED' }),
      request(app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${restaurant.token}`)
        .send({ status: 'ACCEPTED' }),
    ]);

    const statuses = [accept1.status, accept2.status].sort();
    expect(statuses).toEqual([200, 409]);
  });

  it('10. requires payment success before restaurant acceptance and writes outbox on READY', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      rider_capacity: 2,
    });
    const customer = evalRes.body.customers[0];
    const restaurant = evalRes.body.restaurants[0];

    const orderRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'payment-gate-1')
      .send({
        restaurantId: restaurant.id,
        items: [{ name: 'Burger', quantity: 1, price: 180 }],
      });
    const orderId = orderRes.body.id;

    // Attempt ACCEPTED while paymentStatus is PENDING
    const unPaidAccept = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(unPaidAccept.status).toBe(409);
    expect(unPaidAccept.body.error.code).toBe('PAYMENT_REQUIRED');

    // Mark payment succeeded
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });

    const paidAccept = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(paidAccept.status).toBe(200);
    expect(paidAccept.body.status).toBe('ACCEPTED');

    // Transition to READY and verify durable OutboxEvent
    const readyRes = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
    expect(readyRes.status).toBe(200);
    expect(readyRes.body.status).toBe('READY');

    const outbox = await OutboxEvent.findOne({
      eventType: 'ORDER_READY',
      aggregateId: orderId,
    });
    expect(outbox).toBeTruthy();
    expect(outbox.status).toBe('PENDING');
  });

  it('11. blocks unauthorized order access across customers and actors', async () => {
    const evalRes = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 2,
      customers: 2,
      rider_capacity: 2,
    });
    const customerA = evalRes.body.customers[0];
    const customerB = evalRes.body.customers[1];
    const restaurantA = evalRes.body.restaurants[0];
    const restaurantB = evalRes.body.restaurants[1];

    const orderRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerA.token}`)
      .set('Idempotency-Key', 'authz-order-1')
      .send({
        restaurantId: restaurantA.id,
        items: [{ name: 'Pasta', quantity: 1, price: 250 }],
      });
    const orderId = orderRes.body.id;

    // Customer A can read
    const ownerRead = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${customerA.token}`);
    expect(ownerRead.status).toBe(200);

    // Customer B cannot read
    const otherCustomerRead = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${customerB.token}`);
    expect(otherCustomerRead.status).toBe(403);

    // Restaurant B cannot read or mutate
    const otherRestRead = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${restaurantB.token}`);
    expect(otherRestRead.status).toBe(403);
  });
});
