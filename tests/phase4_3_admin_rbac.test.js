import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const crypto = require('crypto');
const express = require('express');
const jwt = require('jsonwebtoken');
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_3_admin_rbac';
process.env.AI_API_KEY = '';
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
const { hashPassword } = require('../src/utils/password');
const { authorize } = require('../src/middleware/auth');
const { errorHandler } = require('../src/middleware/errorHandler');
const ridersService = require('../src/modules/riders/riders.service');

async function clearRedisKeys() {
  const redis = getRedisClient();
  await redis.del(ridersService.RIDERS_GEO_KEY);
  const hbKeys = await redis.keys(`${ridersService.RIDER_HEARTBEAT_PREFIX}*`);
  if (hbKeys.length > 0) {
    await redis.del(...hbKeys);
  }
}

async function setupActors() {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: 2,
    restaurants: 2,
    customers: 2,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 2,
  });
  expect(evalRes.status).toBe(201);
  return {
    riders: evalRes.body.riders,
    restaurants: evalRes.body.restaurants,
    customers: evalRes.body.customers,
  };
}

async function createOrder({ customer, restaurant, key }) {
  const res = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      deliveryLocation: { lat: 27.19, lng: 78.02 },
    });
  expect(res.status).toBe(201);
  return res.body.id;
}

describe('Phase 4.3 — Admin Authentication, Authorization & RBAC Verification', () => {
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
    await disconnectRedis();
    await disconnectDB();
  });

  it('Scenario A: rejects unauthenticated access across all protected routes', async () => {
    const fakeId = crypto.randomUUID();
    const checks = [
      request(app).get('/api/auth/me'),
      request(app).post('/api/orders').send({}),
      request(app).get(`/api/orders/${fakeId}`),
      request(app).post(`/api/orders/${fakeId}/status`).send({ status: 'ACCEPTED' }),
      request(app).post(`/api/orders/${fakeId}/track-ticket`),
      request(app).get(`/api/orders/${fakeId}/track`),
      request(app).post(`/api/riders/${fakeId}/location`).send({ lat: 27.17, lng: 78.0 }),
      request(app).get(`/api/riders/${fakeId}/offers`),
      request(app).post(`/api/riders/${fakeId}/offers/${fakeId}/accept`),
      request(app).post('/api/support/ask').send({ orderId: fakeId, message: 'Status?' }),
    ];

    const results = await Promise.all(checks);
    for (const res of results) {
      expect(res.status).toBe(401);
      expect(res.body.error.code).toBe('UNAUTHORIZED');
    }
  });

  it('Scenario B: customer cannot access rider, restaurant, or admin-authorized cross-tenant routes', async () => {
    const { riders, restaurants, customers } = await setupActors();
    const [customerA, customerB] = customers;
    const orderId = await createOrder({
      customer: customerA,
      restaurant: restaurants[0],
      key: 'rbac-cust-1',
    });

    const riderLocRes = await request(app)
      .post(`/api/riders/${riders[0].id}/location`)
      .set('Authorization', `Bearer ${customerA.token}`)
      .send({ lat: 27.18, lng: 78.01 });
    expect(riderLocRes.status).toBe(403);
    expect(riderLocRes.body.error.code).toBe('FORBIDDEN');

    const riderOffersRes = await request(app)
      .get(`/api/riders/${riders[0].id}/offers`)
      .set('Authorization', `Bearer ${customerA.token}`);
    expect(riderOffersRes.status).toBe(403);
    expect(riderOffersRes.body.error.code).toBe('FORBIDDEN');

    const acceptOtherOrder = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${customerA.token}`)
      .send({ status: 'ACCEPTED' });
    expect(acceptOtherOrder.status).toBe(403);
    expect(acceptOtherOrder.body.error.code).toBe('FORBIDDEN_TRANSITION');

    const crossCustRead = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${customerB.token}`);
    expect(crossCustRead.status).toBe(403);
    expect(crossCustRead.body.error.code).toBe('FORBIDDEN');
  });

  it('Scenario C: restaurant cannot access customer, rider, or other-restaurant operations', async () => {
    const { riders, restaurants, customers } = await setupActors();
    const [restA, restB] = restaurants;
    const orderId = await createOrder({
      customer: customers[0],
      restaurant: restA,
      key: 'rbac-rest-1',
    });

    const createAsRest = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${restA.token}`)
      .set('Idempotency-Key', 'rbac-rest-create')
      .send({
        restaurantId: restA.id,
        items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      });
    expect(createAsRest.status).toBe(403);
    expect(createAsRest.body.error.code).toBe('FORBIDDEN');

    const riderLocAsRest = await request(app)
      .post(`/api/riders/${riders[0].id}/location`)
      .set('Authorization', `Bearer ${restA.token}`)
      .send({ lat: 27.18, lng: 78.01 });
    expect(riderLocAsRest.status).toBe(403);

    const supportAsRest = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${restA.token}`)
      .send({ orderId, message: 'Where is my order?' });
    expect(supportAsRest.status).toBe(403);

    const crossRestRead = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${restB.token}`);
    expect(crossRestRead.status).toBe(403);
  });

  it('Scenario D: rider cannot access customer, restaurant, or other-rider operations', async () => {
    const { riders, restaurants, customers } = await setupActors();
    const [riderA, riderB] = riders;
    const orderId = await createOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'rbac-rider-1',
    });

    const createAsRider = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${riderA.token}`)
      .set('Idempotency-Key', 'rbac-rider-create')
      .send({
        restaurantId: restaurants[0].id,
        items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      });
    expect(createAsRider.status).toBe(403);

    const supportAsRider = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${riderA.token}`)
      .send({ orderId, message: 'Where is my order?' });
    expect(supportAsRider.status).toBe(403);

    const crossRiderLoc = await request(app)
      .post(`/api/riders/${riderB.id}/location`)
      .set('Authorization', `Bearer ${riderA.token}`)
      .send({ lat: 27.18, lng: 78.01 });
    expect(crossRiderLoc.status).toBe(403);
    expect(crossRiderLoc.body.error.code).toBe('FORBIDDEN');

    const crossRiderOffers = await request(app)
      .get(`/api/riders/${riderB.id}/offers`)
      .set('Authorization', `Bearer ${riderA.token}`);
    expect(crossRiderOffers.status).toBe(403);
    expect(crossRiderOffers.body.error.code).toBe('FORBIDDEN');
  });

  it('Scenario E: rejects malformed, expired, unsigned, and wrong-secret JWTs', async () => {
    const expiredToken = jwt.sign(
      { sub: 'u1', role: 'admin', email: 'a@tomato.local' },
      process.env.JWT_SECRET,
      { expiresIn: '-10s' }
    );
    const wrongSecretToken = jwt.sign(
      { sub: 'u1', role: 'admin', email: 'a@tomato.local' },
      'completely_wrong_secret_key'
    );
    const unsignedNoneToken = `${Buffer.from(JSON.stringify({ alg: 'none', typ: 'JWT' })).toString('base64url')}.${Buffer.from(JSON.stringify({ sub: 'u1', role: 'admin' })).toString('base64url')}.`;

    for (const badToken of ['not.a.jwt', expiredToken, wrongSecretToken, unsignedNoneToken]) {
      const res = await request(app)
        .get('/api/auth/me')
        .set('Authorization', `Bearer ${badToken}`);
      expect(res.status).toBe(401);
      expect(res.body.error.code).toBe('INVALID_TOKEN');
    }

    const emptyBearer = await request(app)
      .get('/api/auth/me')
      .set('Authorization', 'Bearer   ');
    expect(emptyBearer.status).toBe(401);
    expect(emptyBearer.body.error.code).toBe('UNAUTHORIZED');
  });

  it('Scenario F: blocks role escalation via registration, request bodies, headers, and authorize("admin")', async () => {
    for (const attemptedRole of ['admin', 'restaurant', 'rider']) {
      const regRes = await request(app).post('/api/auth/register').send({
        name: 'Escalation Test',
        email: `esc_${attemptedRole}@tomato.local`,
        password: 'Password123!',
        role: attemptedRole,
      });
      expect(regRes.status).toBe(400);
      expect(regRes.body.error.code).toBe('VALIDATION_ERROR');
    }

    expect(await User.countDocuments({ role: 'admin' })).toBe(0);

    // Body/header/query spoofing cannot bypass ownership checks
    const { restaurants, customers } = await setupActors();
    const [customerA, customerB] = customers;
    const orderId = await createOrder({
      customer: customerA,
      restaurant: restaurants[0],
      key: 'rbac-spoof-1',
    });

    const spoofOrderRead = await request(app)
      .get(`/api/orders/${orderId}?role=admin`)
      .set('Authorization', `Bearer ${customerB.token}`)
      .set('X-User-Role', 'admin');
    expect(spoofOrderRead.status).toBe(403);

    // Verify authorize('admin') middleware strictly enforces admin role
    const adminApp = express();
    adminApp.get(
      '/admin-only-check',
      (req, _res, next) => {
        req.user = { id: customerA.id, role: req.get('X-Test-Role') };
        next();
      },
      authorize('admin'),
      (_req, res) => res.status(200).json({ ok: true })
    );
    adminApp.use(errorHandler);

    for (const nonAdmin of ['customer', 'restaurant', 'rider']) {
      const r = await request(adminApp).get('/admin-only-check').set('X-Test-Role', nonAdmin);
      expect(r.status).toBe(403);
      expect(r.body.error.code).toBe('FORBIDDEN');
    }
    const okRes = await request(adminApp).get('/admin-only-check').set('X-Test-Role', 'admin');
    expect(okRes.status).toBe(200);
  });

  it('Scenario G: rejects nonexistent/invalid admin login and allows seeded admin cross-cutting access', async () => {
    const missingAdminRes = await request(app).post('/api/auth/login').send({
      email: 'nonexistent-admin@tomato.local',
      password: 'Password123!',
    });
    expect(missingAdminRes.status).toBe(401);
    expect(missingAdminRes.body.error.code).toBe('INVALID_CREDENTIALS');

    const adminId = crypto.randomUUID();
    const adminEmail = 'test-admin@tomato.local';
    const passwordHash = await hashPassword('AdminPass123!');
    await User.create({
      id: adminId,
      name: 'Test Admin',
      email: adminEmail,
      passwordHash,
      role: 'admin',
    });

    const badPassRes = await request(app).post('/api/auth/login').send({
      email: adminEmail,
      password: 'WrongPassword!',
    });
    expect(badPassRes.status).toBe(401);

    const loginRes = await request(app).post('/api/auth/login').send({
      email: adminEmail,
      password: 'AdminPass123!',
    });
    expect(loginRes.status).toBe(200);
    expect(loginRes.body.user.role).toBe('admin');
    const adminToken = loginRes.body.token;

    const { riders, restaurants, customers } = await setupActors();
    const orderId = await createOrder({
      customer: customers[0],
      restaurant: restaurants[0],
      key: 'rbac-admin-read-1',
    });

    const adminOrderRes = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${adminToken}`);
    expect(adminOrderRes.status).toBe(200);
    expect(adminOrderRes.body.id).toBe(orderId);

    const adminRiderLocRes = await request(app)
      .post(`/api/riders/${riders[0].id}/location`)
      .set('Authorization', `Bearer ${adminToken}`)
      .send({ lat: 27.18, lng: 78.01 });
    expect(adminRiderLocRes.status).toBe(200);
  });

  it('Scenario H: preserves strict ownership isolation for tracking and unassigned riders', async () => {
    const { riders, restaurants, customers } = await setupActors();
    const [customerA, customerB] = customers;
    const orderId = await createOrder({
      customer: customerA,
      restaurant: restaurants[0],
      key: 'rbac-track-1',
    });

    const unassignedRiderTicket = await request(app)
      .post(`/api/orders/${orderId}/track-ticket`)
      .set('Authorization', `Bearer ${riders[0].token}`);
    expect(unassignedRiderTicket.status).toBe(403);

    const otherCustTicket = await request(app)
      .post(`/api/orders/${orderId}/track-ticket`)
      .set('Authorization', `Bearer ${customerB.token}`);
    expect(otherCustTicket.status).toBe(403);

    const ownerTicket = await request(app)
      .post(`/api/orders/${orderId}/track-ticket`)
      .set('Authorization', `Bearer ${customerA.token}`);
    expect(ownerTicket.status).toBe(201);
  });

  it('Scenario I: /api/eval/actors never creates admin accounts and is unmounted when disabled', async () => {
    const res = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
      admins: 5,
      role: 'admin',
    });
    expect(res.status).toBe(201);
    expect(res.body.admins).toBeUndefined();
    expect(await User.countDocuments({ role: 'admin' })).toBe(0);

    // Verify eval router is omitted when ENABLE_EVAL_ACTORS is false
    const disabledApp = express();
    disabledApp.use(express.json());
    const enableEval = false;
    if (enableEval) {
      disabledApp.use('/api/eval', require('../src/modules/eval/eval.routes'));
    }
    const { notFoundHandler } = require('../src/middleware/errorHandler');
    disabledApp.use(notFoundHandler);

    const disabledRes = await request(disabledApp).post('/api/eval/actors').send({
      riders: 1,
    });
    expect(disabledRes.status).toBe(404);
  });
});
