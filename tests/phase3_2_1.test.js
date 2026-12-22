import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const crypto = require('crypto');
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_2_1';
process.env.PAYMENT_WEBHOOK_SECRET = 'whsec_test_phase3_2_1_secret_key';
process.env.PAYMENT_WEBHOOK_TOLERANCE_SECONDS = '300';
process.env.MONGO_URI =
  process.env.TEST_MONGO_URI || 'mongodb://127.0.0.1:27018/tomato_live_test?replicaSet=rs0';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://127.0.0.1:6379';

const app = require('../src/app');
const { connectDB, disconnectDB } = require('../src/config/db');
const { connectRedis, disconnectRedis } = require('../src/config/redis');
const { User } = require('../src/models/User');
const { Order } = require('../src/models/Order');
const { WebhookEvent } = require('../src/models/WebhookEvent');
const { IdempotencyKey } = require('../src/models/IdempotencyKey');
const { OutboxEvent } = require('../src/models/OutboxEvent');
const paymentsService = require('../src/modules/payments/payments.service');

const TEST_SECRET = process.env.PAYMENT_WEBHOOK_SECRET;

function signRawBody(rawBody, timestamp = Math.floor(Date.now() / 1000)) {
  const sig = crypto
    .createHmac('sha256', TEST_SECRET)
    .update(`${timestamp}.${rawBody}`)
    .digest('hex');
  return `t=${timestamp},v1=${sig}`;
}

async function createPlacedOrder(total = 250) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: 0,
    restaurants: 1,
    customers: 1,
  });
  const customer = evalRes.body.customers[0];
  const restaurant = evalRes.body.restaurants[0];

  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', `prec-ord-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: total }],
    });
  expect(orderRes.status).toBe(201);
  return orderRes.body;
}

describe('Phase 3.2.1 — Exact Payment Amount Validation (Paise)', () => {
  beforeAll(async () => {
    await connectDB();
    await connectRedis();
    await Promise.all([
      User.syncIndexes(),
      Order.syncIndexes(),
      WebhookEvent.syncIndexes(),
      IdempotencyKey.syncIndexes(),
      OutboxEvent.syncIndexes(),
    ]);
  });

  beforeEach(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      WebhookEvent.deleteMany({}),
      IdempotencyKey.deleteMany({}),
      OutboxEvent.deleteMany({}),
    ]);
  });

  afterAll(async () => {
    await Promise.all([
      User.deleteMany({}),
      Order.deleteMany({}),
      WebhookEvent.deleteMany({}),
      IdempotencyKey.deleteMany({}),
      OutboxEvent.deleteMany({}),
    ]);
    await disconnectRedis();
    await disconnectDB();
  });

  it('1. accepts exact ₹250.00 payment and updates order to SUCCEEDED', async () => {
    const order = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-exact-250',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250.0 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);

    expect(res.status).toBe(200);
    expect(res.body.paymentStatus).toBe('SUCCEEDED');
    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('SUCCEEDED');
  });

  it('2. rejects ₹250.01 payment (1 paise over) without persisting webhook event', async () => {
    const order = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-over-250-01',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250.01 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);

    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('PAYMENT_AMOUNT_MISMATCH');
    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-over-250-01' })).toBe(0);
  });

  it('3. rejects ₹250.009 payment (sub-paise precision) without persisting webhook event', async () => {
    const order = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-prec-250-009',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250.009 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);

    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('PAYMENT_AMOUNT_MISMATCH');
    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-prec-250-009' })).toBe(0);
  });

  it('4. rejects negative amount via HTTP and service without persisting webhook event', async () => {
    const order = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-neg-250',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: -250 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);
    expect(res.status).toBe(400);

    await expect(
      paymentsService.processPaymentWebhook({
        id: 'evt-neg-svc',
        type: 'payment.succeeded',
        data: { order_id: order.id, amount: -250 },
      })
    ).rejects.toMatchObject({ statusCode: 400, code: 'PAYMENT_AMOUNT_MISMATCH' });

    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
  });

  it('5. rejects non-finite amounts (NaN, Infinity, -Infinity) without persisting webhook event', async () => {
    const order = await createPlacedOrder(250);

    for (const badAmount of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      await expect(
        paymentsService.processPaymentWebhook({
          id: `evt-nonfin-${String(badAmount)}`,
          type: 'payment.succeeded',
          data: { order_id: order.id, amount: badAmount },
        })
      ).rejects.toMatchObject({ statusCode: 400, code: 'PAYMENT_AMOUNT_MISMATCH' });
    }

    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
  });

  it('6. duplicate valid webhook remains idempotent', async () => {
    const order = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-dup-prec-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250.0 },
    });
    const sig = signRawBody(rawBody);

    const r1 = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sig)
      .send(rawBody);
    expect(r1.status).toBe(200);
    expect(r1.body.duplicate).toBe(false);

    const r2 = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sig)
      .send(rawBody);
    expect(r2.status).toBe(200);
    expect(r2.body.duplicate).toBe(true);
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-dup-prec-1' })).toBe(1);
  });
});
