import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_3_3';
process.env.AI_API_KEY = 'sk-test-phase3-3-3-key';
process.env.AI_MODEL = 'gpt-4o-mini';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const env = require('../src/config/env');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis, getRedisClient } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { Offer } = require('../src/models/Offer');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { OutboxEvent } = require('../src/models/OutboxEvent');
const ridersService = require('../src/modules/riders/riders.service');
const dispatchService = require('../src/modules/dispatch/dispatch.service');
const aiProvider = require('../src/modules/support/aiProvider.service');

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
    .send({ lat: restDoc.location.lat + 0.01, lng: restDoc.location.lng + 0.01 });

  return { rider, restaurant, customer };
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

describe('Phase 3.3.3 — Server-Controlled AI Factual Responses', () => {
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
    env.AI_API_KEY = 'sk-test-phase3-3-3-key';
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

  it('1. blocks LLM-invented payment status', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'srv-pay-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Your payment has SUCCEEDED and is confirmed.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'What is my payment status?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('payment: PENDING');
      expect(res.body.answer).not.toContain('SUCCEEDED');
    } finally {
      spy.mockRestore();
    }
  });

  it('2. blocks LLM-invented rider identity', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'srv-rider-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Rider Rahul (id: rider-fake-999) is assigned to your order.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Who is my rider?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('No delivery rider has been assigned yet');
      expect(res.body.answer).not.toContain('Rahul');
      expect(res.body.answer).not.toContain('rider-fake-999');
    } finally {
      spy.mockRestore();
    }
  });

  it('3. blocks LLM-invented traffic-related delay without evidence', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'srv-traffic-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Your order is delayed due to heavy traffic on MG Road.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Why is my order late?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).not.toContain('traffic');
      expect(res.body.answer).not.toContain('MG Road');
      expect(res.body.classification.reason).toBe('AWAITING_PAYMENT');
    } finally {
      spy.mockRestore();
    }
  });

  it('4, 5 & 6. blocks LLM-invented order status, coordinates, and ETA', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'srv-all-fake-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Order is DELIVERED! Rider is at 28.6139, 77.2090 and arriving in 42 minutes.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Where is my order and ETA?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('PLACED');
      expect(res.body.answer).not.toContain('DELIVERED');
      expect(res.body.answer).not.toContain('28.6139');
      expect(res.body.answer).not.toContain('77.2090');
      expect(res.body.answer).not.toContain('42 minutes');
    } finally {
      spy.mockRestore();
    }
  });

  it('7. blocks false claim or mismatched template claiming restaurant completed preparation', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'srv-prep-1' });

    // LLM attempts to select DISPATCH_IN_PROGRESS when order is still PLACED + PENDING
    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: JSON.stringify({ tone: 'reassuring', template: 'DISPATCH_IN_PROGRESS' }),
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Is my food ready?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('Please complete your payment');
      expect(res.body.answer).not.toContain('marked the order ready');
    } finally {
      spy.mockRestore();
    }
  });

  it('8. renders valid structured conversational template grounded in real pickup ETA', async () => {
    const { rider, restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'srv-valid-1' });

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
    await dispatchService.acceptOffer(rider.id, d.offer.offerId);

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: JSON.stringify({ tone: 'reassuring', template: 'PICKUP_EN_ROUTE' }),
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Where is my rider?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('Here is the latest update on your order.');
      expect(res.body.answer).toContain('heading to the restaurant for pickup');
      expect(res.body.answer).toContain('READY');
      expect(res.body.answer).toContain(rider.id);
      expect(res.body.answer).toContain('straight-line approximation');
    } finally {
      spy.mockRestore();
    }
  });

  it('9. provider failure still returns error without fabricating facts', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'srv-err-1' });

    const spy = vi
      .spyOn(aiProvider, 'chatCompletion')
      .mockRejectedValueOnce(new (require('../src/middleware/errorHandler').AppError)('AI timeout', 504, 'AI_TIMEOUT'));

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Where is my order?' });

      expect(res.status).toBe(504);
      expect(res.body.error.code).toBe('AI_TIMEOUT');
      expect(res.body.answer).toBeUndefined();
    } finally {
      spy.mockRestore();
    }
  });
});
