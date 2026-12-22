import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_3_2';
process.env.AI_API_KEY = 'sk-test-phase3-3-2-key';
process.env.AI_MODEL = 'gpt-4o-mini';
process.env.SUPPORT_DISPATCH_DELAY_THRESHOLD_SECONDS = '120';
process.env.SUPPORT_PICKUP_DELAY_THRESHOLD_SECONDS = '600';
process.env.SUPPORT_DELIVERY_DELAY_BUFFER_SECONDS = '300';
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
const supportTools = require('../src/modules/support/supportTools.service');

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
    customers: 2,
    near: { lat: 27.1767, lng: 78.0081 },
    rider_capacity: 2,
  });
  const rider = evalRes.body.riders[0];
  const restaurant = evalRes.body.restaurants[0];
  const [customerA, customerB] = evalRes.body.customers;

  const restDoc = await User.findOne({ id: restaurant.id });
  await request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send({ lat: restDoc.location.lat, lng: restDoc.location.lng });

  return { rider, restaurant, customerA, customerB };
}

async function createOrder({ customer, restaurant, key, deliveryLocation = { lat: 27.19, lng: 78.02 } }) {
  const res = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: 250 }],
      deliveryLocation,
    });
  expect(res.status).toBe(201);
  return res.body.id;
}

describe('Phase 3.3.2 — Delay Thresholds & Factual AI Response Safety', () => {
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
    env.AI_API_KEY = 'sk-test-phase3-3-2-key';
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

  it('1. one expired offer within normal dispatch threshold is NOT classified as delayed', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'ts-disp-ok-1' });
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });

    // Create 1 expired offer (reassigned normally within 30s)
    await Offer.create({
      orderId,
      riderId: rider.id,
      status: 'EXPIRED',
      expiresAt: new Date(Date.now() - 1000),
      attemptNumber: 1,
    });

    const cls = await supportTools.classifyDelay(orderId, {
      dispatchDelayThresholdSeconds: 120,
      now: Date.now() + 30 * 1000,
    });

    expect(cls.reason).toBe('AWAITING_RIDER_ASSIGNMENT');
    expect(cls.isDelayed).toBe(false);
    expect(cls.sufficientData).toBe(true);
    expect(cls.evidence.some((e) => e.includes('expired: 1'))).toBe(true);
  });

  it('2. READY order exceeding configured dispatch threshold IS classified as delayed', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'ts-disp-late-1' });
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });

    const cls = await supportTools.classifyDelay(orderId, {
      dispatchDelayThresholdSeconds: 120,
      now: Date.now() + 200 * 1000,
    });

    expect(cls.reason).toBe('AWAITING_RIDER_ASSIGNMENT');
    expect(cls.isDelayed).toBe(true);
    expect(cls.sufficientData).toBe(true);
  });

  it('3. assigned rider exceeding pickup threshold is classified as delayed', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'ts-pick-late-1' });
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

    const clsOnTime = await supportTools.classifyDelay(orderId, {
      pickupDelayThresholdSeconds: 600,
      now: Date.now() + 60 * 1000,
    });
    expect(clsOnTime.reason).toBe('RIDER_ASSIGNED_AWAITING_PICKUP');
    expect(clsOnTime.isDelayed).toBe(false);

    const clsLate = await supportTools.classifyDelay(orderId, {
      pickupDelayThresholdSeconds: 600,
      now: Date.now() + 900 * 1000,
    });
    expect(clsLate.reason).toBe('RIDER_ASSIGNED_AWAITING_PICKUP');
    expect(clsLate.isDelayed).toBe(true);
  });

  it('4 & 5. PICKED_UP order within ETA buffer is not delayed; exceeding ETA buffer IS delayed', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'ts-deliv-buf-1' });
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

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });

    // Within ETA + 300s buffer
    const clsOk = await supportTools.classifyDelay(orderId, {
      deliveryDelayBufferSeconds: 300,
      now: Date.now() + 60 * 1000,
    });
    expect(clsOk.reason).toBe('RIDER_EN_ROUTE');
    expect(clsOk.isDelayed).toBe(false);

    // Exceeds ETA + 300s buffer (e.g. 2000s elapsed)
    const clsLate = await supportTools.classifyDelay(orderId, {
      deliveryDelayBufferSeconds: 300,
      now: Date.now() + 2000 * 1000,
    });
    expect(clsLate.reason).toBe('RIDER_EN_ROUTE');
    expect(clsLate.isDelayed).toBe(true);
  });

  it('6. missing transition timestamps produce UNKNOWN_OR_INSUFFICIENT_DATA', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'ts-missing-1' });

    // Set READY directly without ORDER_STATUS_UPDATED outbox event
    await Order.updateOne({ id: orderId }, { $set: { status: 'READY', paymentStatus: 'SUCCEEDED' } });

    const cls = await supportTools.classifyDelay(orderId);
    expect(cls.reason).toBe('UNKNOWN_OR_INSUFFICIENT_DATA');
    expect(cls.sufficientData).toBe(false);
    expect(cls.confidence).toBe('LOW');
  });

  it('7. suppresses LLM-invented order status and returns verified backend status', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'safe-status-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Great news! Your order is already DELIVERED to your doorstep!',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'What is the status?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('PLACED');
      expect(res.body.answer).not.toContain('DELIVERED');
    } finally {
      spy.mockRestore();
    }
  });

  it('8. suppresses LLM-invented rider coordinates when rider location is unavailable', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'safe-coords-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Your rider is currently at coordinates 28.6139, 77.2090.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'Where is my rider located?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('No delivery rider has been assigned yet');
      expect(res.body.answer).not.toContain('28.6139');
      expect(res.body.answer).not.toContain('77.2090');
    } finally {
      spy.mockRestore();
    }
  });

  it('9. suppresses LLM-invented ETA when ETA is unavailable or mismatched', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'safe-eta-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Your food will arrive in 12 minutes!',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'What is my ETA?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('No delivery rider has been assigned yet');
      expect(res.body.answer).not.toContain('12 minutes');
    } finally {
      spy.mockRestore();
    }
  });

  it('10. preserves tool calling and authorization checks alongside factual safety', async () => {
    const { restaurant, customerA, customerB } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'safe-auth-1' });

    const unauth = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${customerB.token}`)
      .send({ orderId, message: 'Where is my order?' });
    expect(unauth.status).toBe(403);

    const spy = vi
      .spyOn(aiProvider, 'chatCompletion')
      .mockResolvedValueOnce({
        role: 'assistant',
        content: null,
        tool_calls: [
          {
            id: 'tc_safe_1',
            type: 'function',
            function: { name: 'getOrderDetails', arguments: JSON.stringify({ orderId }) },
          },
        ],
      })
      .mockResolvedValueOnce({
        role: 'assistant',
        content: 'Please complete your payment so the restaurant can accept the order.',
      });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'Why is it waiting?' });

      expect(res.status).toBe(200);
      expect(res.body.answer).toContain('PLACED');
      expect(res.body.answer).toContain('Please complete your payment');
      expect(res.body.classification.reason).toBe('AWAITING_PAYMENT');
    } finally {
      spy.mockRestore();
    }
  });
});
