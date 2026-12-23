import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_3_4';
process.env.AI_API_KEY = 'sk-test-phase3-3-4-key';
process.env.AI_MODEL = 'gpt-4o-mini';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const env = require('../src/config/env');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { OutboxEvent } = require('../src/models/OutboxEvent');
const aiProvider = require('../src/modules/support/aiProvider.service');

async function setupActorsAndOrder() {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: 0,
    restaurants: 1,
    customers: 1,
  });
  const restaurant = evalRes.body.restaurants[0];
  const customer = evalRes.body.customers[0];

  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', `acc-tpl-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
    });
  expect(orderRes.status).toBe(201);
  return { orderId: orderRes.body.id, customer, restaurant };
}

describe('Phase 3.3.4 — Restaurant Acceptance Template Correction', () => {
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
    env.AI_API_KEY = 'sk-test-phase3-3-4-key';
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

  it('1 & 2. PLACED + SUCCEEDED uses AWAITING_RESTAURANT_ACCEPTANCE and does not claim preparation started', async () => {
    const { orderId, customer } = await setupActorsAndOrder();
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: JSON.stringify({ tone: 'reassuring', template: 'AWAITING_RESTAURANT_ACCEPTANCE' }),
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'What is happening with my order?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain(
        'Your payment has been received. Your order is waiting for the restaurant to accept it.'
      );
      expect(res.body.answer).toContain('PLACED (payment: SUCCEEDED)');
      expect(res.body.answer).not.toContain('being prepared');
    } finally {
      spy.mockRestore();
    }
  });

  it('3. ACCEPTED uses PREPARATION_UPDATE', async () => {
    const { orderId, customer, restaurant } = await setupActorsAndOrder();
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: JSON.stringify({ tone: 'informative', template: 'PREPARATION_UPDATE' }),
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Is my order being prepared?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('currently being prepared by the restaurant');
      expect(res.body.answer).toContain('ACCEPTED (payment: SUCCEEDED)');
    } finally {
      spy.mockRestore();
    }
  });

  it('4. PLACED + PENDING still uses AWAITING_PAYMENT_ACTION', async () => {
    const { orderId, customer } = await setupActorsAndOrder();

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: JSON.stringify({ tone: 'informative', template: 'AWAITING_PAYMENT_ACTION' }),
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Status?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('Please complete your payment');
      expect(res.body.answer).toContain('PLACED (payment: PENDING)');
    } finally {
      spy.mockRestore();
    }
  });

  it('5. LLM cannot select PREPARATION_UPDATE for a PLACED order (paid or unpaid)', async () => {
    const { orderId, customer } = await setupActorsAndOrder();
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: JSON.stringify({ tone: 'reassuring', template: 'PREPARATION_UPDATE' }),
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Is the restaurant cooking?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain(
        'Your payment has been received. Your order is waiting for the restaurant to accept it.'
      );
      expect(res.body.answer).not.toContain('being prepared');
    } finally {
      spy.mockRestore();
    }
  });
});
