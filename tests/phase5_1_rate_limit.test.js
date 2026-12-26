import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const express = require('express');
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase5_1_rate_limit';
process.env.PAYMENT_WEBHOOK_SECRET = 'whsec_test_phase5_1_secret';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const env = require('../src/config/env');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis, getRedisClient } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { RATE_LIMIT_KEY_PREFIX, createRateLimiter } = require('../src/middleware/rateLimiter');
const { errorHandler } = require('../src/middleware/errorHandler');
const ridersService = require('../src/modules/riders/riders.service');

async function clearRateLimitKeys() {
  const redis = getRedisClient();
  const keys = await redis.keys(`${RATE_LIMIT_KEY_PREFIX}*`);
  if (keys.length > 0) {
    await redis.del(...keys);
  }
  await redis.del(ridersService.RIDERS_GEO_KEY);
  const hbKeys = await redis.keys(`${ridersService.RIDER_HEARTBEAT_PREFIX}*`);
  if (hbKeys.length > 0) {
    await redis.del(...hbKeys);
  }
}

async function setupActors(customerCount = 2, riderCount = 1) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: riderCount,
    restaurants: 1,
    customers: customerCount,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 2,
  });
  expect(evalRes.status).toBe(201);
  return {
    riders: evalRes.body.riders,
    restaurant: evalRes.body.restaurants[0],
    customers: evalRes.body.customers,
  };
}

describe('Phase 5.1 — Redis-Backed API Rate Limiting', () => {
  const savedEnv = {
    RATE_LIMIT_ENABLED: env.RATE_LIMIT_ENABLED,
    RATE_LIMIT_WINDOW_MS: env.RATE_LIMIT_WINDOW_MS,
    RATE_LIMIT_LOGIN_MAX: env.RATE_LIMIT_LOGIN_MAX,
    RATE_LIMIT_REGISTER_MAX: env.RATE_LIMIT_REGISTER_MAX,
    RATE_LIMIT_ORDERS_MAX: env.RATE_LIMIT_ORDERS_MAX,
    RATE_LIMIT_SUPPORT_MAX: env.RATE_LIMIT_SUPPORT_MAX,
    RATE_LIMIT_RIDER_LOCATION_MAX: env.RATE_LIMIT_RIDER_LOCATION_MAX,
  };

  beforeAll(async () => {
    await connectDB();
    await connectRedis();
    await Promise.all([User.syncIndexes(), Order.syncIndexes(), IdempotencyKey.syncIndexes()]);
  });

  beforeEach(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      IdempotencyKey.deleteMany({}),
    ]);
    await clearRateLimitKeys();
    Object.assign(env, savedEnv);
  });

  afterAll(async () => {
    Object.assign(env, savedEnv);
    await clearRateLimitKeys();
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      IdempotencyKey.deleteMany({}),
    ]);
    await disconnectRedis();
    await disconnectDB();
  });

  it('Scenario A, B & L: allows requests below limit with RateLimit headers and returns 429 when exceeded', async () => {
    env.RATE_LIMIT_LOGIN_MAX = 3;
    env.RATE_LIMIT_WINDOW_MS = 5000;

    for (let i = 1; i <= 3; i += 1) {
      const res = await request(app)
        .post('/api/auth/login')
        .send({ email: 'nobody@tomato.local', password: 'wrong' });
      expect(res.status).toBe(401);
      expect(res.headers['ratelimit-limit']).toBe('3');
      expect(res.headers['ratelimit-remaining']).toBe(String(3 - i));
      expect(Number(res.headers['ratelimit-reset'])).toBeGreaterThanOrEqual(1);
    }

    const blocked = await request(app)
      .post('/api/auth/login')
      .send({ email: 'nobody@tomato.local', password: 'wrong' });
    expect(blocked.status).toBe(429);
    expect(blocked.headers['ratelimit-remaining']).toBe('0');
    expect(Number(blocked.headers['retry-after'])).toBeGreaterThanOrEqual(1);
    expect(blocked.body.error.code).toBe('RATE_LIMIT_EXCEEDED');
  });

  it('Scenario C: resets rate-limit counter after short window expiry', async () => {
    env.RATE_LIMIT_REGISTER_MAX = 2;
    env.RATE_LIMIT_WINDOW_MS = 800;

    await request(app).post('/api/auth/register').send({
      name: 'U1',
      email: 'rl-c1@tomato.local',
      password: 'Password123!',
    });
    await request(app).post('/api/auth/register').send({
      name: 'U2',
      email: 'rl-c2@tomato.local',
      password: 'Password123!',
    });

    const over = await request(app).post('/api/auth/register').send({
      name: 'U3',
      email: 'rl-c3@tomato.local',
      password: 'Password123!',
    });
    expect(over.status).toBe(429);

    const redis = getRedisClient();
    const keyDeadline = Date.now() + 3000;
    while (
      Date.now() < keyDeadline &&
      (await redis.exists(`${RATE_LIMIT_KEY_PREFIX}auth:register:ip:127.0.0.1`)) === 1
    ) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }

    const afterReset = await request(app).post('/api/auth/register').send({
      name: 'U4',
      email: 'rl-c4@tomato.local',
      password: 'Password123!',
    });
    expect(afterReset.status).toBe(201);
    expect(afterReset.headers['ratelimit-remaining']).toBe('1');
  });

  it('Scenario D: enforces independent limits per authenticated user', async () => {
    env.RATE_LIMIT_ORDERS_MAX = 2;
    env.RATE_LIMIT_WINDOW_MS = 5000;
    const { restaurant, customers } = await setupActors(2, 0);
    const [custA, custB] = customers;

    for (let i = 0; i < 2; i += 1) {
      const r = await request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${custA.token}`)
        .set('Idempotency-Key', `rl-d-a-${i}`)
        .send({ restaurantId: restaurant.id, items: [{ name: 'Biryani', quantity: 1, price: 250 }] });
      expect(r.status).toBe(201);
    }

    const blockedA = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${custA.token}`)
      .set('Idempotency-Key', 'rl-d-a-over')
      .send({ restaurantId: restaurant.id, items: [{ name: 'Biryani', quantity: 1, price: 250 }] });
    expect(blockedA.status).toBe(429);

    // Customer B still has full quota
    const allowedB = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${custB.token}`)
      .set('Idempotency-Key', 'rl-d-b-1')
      .send({ restaurantId: restaurant.id, items: [{ name: 'Biryani', quantity: 1, price: 250 }] });
    expect(allowedB.status).toBe(201);
  });

  it('Scenario E: prevents X-Forwarded-For spoofing locally and isolates distinct proxy IPs', async () => {
    env.RATE_LIMIT_LOGIN_MAX = 2;
    env.RATE_LIMIT_WINDOW_MS = 5000;

    // Locally (trust proxy = false), spoofing X-Forwarded-For cannot bypass the IP limit
    await request(app)
      .post('/api/auth/login')
      .set('X-Forwarded-For', '10.0.0.1')
      .send({ email: 'nobody@tomato.local', password: 'wrong' });
    await request(app)
      .post('/api/auth/login')
      .set('X-Forwarded-For', '10.0.0.2')
      .send({ email: 'nobody@tomato.local', password: 'wrong' });

    const spoofBlocked = await request(app)
      .post('/api/auth/login')
      .set('X-Forwarded-For', '10.0.0.3')
      .send({ email: 'nobody@tomato.local', password: 'wrong' });
    expect(spoofBlocked.status).toBe(429);

    // With trust proxy = 1 (Render production model), distinct client IPs have independent quotas
    const proxyApp = express();
    proxyApp.set('trust proxy', 1);
    proxyApp.get(
      '/ip-test',
      createRateLimiter({ endpointKey: 'test:ip', keyType: 'ip', max: 1, windowMs: 5000 }),
      (_req, res) => res.status(200).json({ ok: true })
    );
    proxyApp.use(errorHandler);

    const ip1 = await request(proxyApp).get('/ip-test').set('X-Forwarded-For', '203.0.113.10');
    expect(ip1.status).toBe(200);
    const ip1Over = await request(proxyApp).get('/ip-test').set('X-Forwarded-For', '203.0.113.10');
    expect(ip1Over.status).toBe(429);
    const ip2 = await request(proxyApp).get('/ip-test').set('X-Forwarded-For', '203.0.113.11');
    expect(ip2.status).toBe(200);
  });

  it('Scenario F: atomic Lua counter prevents concurrent requests from bypassing limit', async () => {
    env.RATE_LIMIT_LOGIN_MAX = 3;
    env.RATE_LIMIT_WINDOW_MS = 5000;

    const responses = await Promise.all(
      Array.from({ length: 8 }, () =>
        request(app)
          .post('/api/auth/login')
          .send({ email: 'nobody@tomato.local', password: 'wrong' })
      )
    );

    const nonRateLimited = responses.filter((r) => r.status === 401);
    const rateLimited = responses.filter((r) => r.status === 429);
    expect(nonRateLimited).toHaveLength(3);
    expect(rateLimited).toHaveLength(5);
  });

  it('Scenario G: allows normal 5-second rider GPS reporting cadence (12+ updates/min)', async () => {
    const { riders } = await setupActors(0, 1);
    const rider = riders[0];

    for (let i = 0; i < 12; i += 1) {
      const res = await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ lat: 27.1767 + i * 0.0001, lng: 78.0081 + i * 0.0001 });
      expect(res.status).toBe(200);
      expect(Number(res.headers['ratelimit-limit'])).toBe(20);
    }
  });

  it('Scenario H & I: preserves order idempotency and rejects unauthenticated users with 401', async () => {
    const { restaurant, customers } = await setupActors(1, 0);
    const cust = customers[0];

    const first = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${cust.token}`)
      .set('Idempotency-Key', 'rl-idem-1')
      .send({ restaurantId: restaurant.id, items: [{ name: 'Biryani', quantity: 1, price: 250 }] });
    expect(first.status).toBe(201);

    const replay = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${cust.token}`)
      .set('Idempotency-Key', 'rl-idem-1')
      .send({ restaurantId: restaurant.id, items: [{ name: 'Biryani', quantity: 1, price: 250 }] });
    expect(replay.status).toBe(201);
    expect(replay.body.id).toBe(first.body.id);

    // Exhaust order limit, then confirm unauthenticated request still gets 401 (not 429)
    env.RATE_LIMIT_ORDERS_MAX = 1;
    const unauth = await request(app).post('/api/orders').send({});
    expect(unauth.status).toBe(401);
    expect(unauth.body.error.code).toBe('UNAUTHORIZED');
  });

  it('Scenario J: fails closed with 503 RATE_LIMIT_UNAVAILABLE when Redis fails', async () => {
    const redis = getRedisClient();
    const evalSpy = vi.spyOn(redis, 'eval').mockRejectedValueOnce(new Error('Redis down'));

    try {
      const res = await request(app)
        .post('/api/auth/login')
        .send({ email: 'nobody@tomato.local', password: 'wrong' });
      expect(res.status).toBe(503);
      expect(res.body.error.code).toBe('RATE_LIMIT_UNAVAILABLE');
    } finally {
      evalSpy.mockRestore();
    }
  });

  it('Scenario K: excluded endpoints (/health, /docs/openapi.json, /api/eval/actors) remain unthrottled', async () => {
    for (let i = 0; i < 6; i += 1) {
      const h = await request(app).get('/health');
      expect(h.status).toBe(200);
      expect(h.headers['ratelimit-limit']).toBeUndefined();

      const o = await request(app).get('/docs/openapi.json');
      expect(o.status).toBe(200);
      expect(o.headers['ratelimit-limit']).toBeUndefined();
    }

    const evalRes = await request(app).post('/api/eval/actors').send({ riders: 0, restaurants: 0, customers: 1 });
    expect(evalRes.status).toBe(201);
    expect(evalRes.headers['ratelimit-limit']).toBeUndefined();
  });
});
