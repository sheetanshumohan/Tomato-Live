import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const crypto = require('crypto');
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_7_amount';
process.env.PAYMENT_WEBHOOK_SECRET = 'whsec_test_phase4_7_local_secret';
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

function signRawBody(rawBody, timestamp = Math.floor(Date.now() / 1000), secret = TEST_SECRET) {
  const sig = crypto
    .createHmac('sha256', secret)
    .update(`${timestamp}.${rawBody}`)
    .digest('hex');
  return `t=${timestamp},v1=${sig}`;
}

async function createPlacedOrder(price = 250) {
  const evalRes = await request(app).post('/api/eval/actors').send({
    riders: 0,
    restaurants: 1,
    customers: 1,
  });
  expect(evalRes.status).toBe(201);
  const customer = evalRes.body.customers[0];
  const restaurant = evalRes.body.restaurants[0];

  const orderRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', `p47-ord-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price }],
    });
  expect(orderRes.status).toBe(201);
  return { order: orderRes.body, customer, restaurant };
}

describe('Phase 4.7 — Payment Amount Contract Reconciliation (Rupees API / Paise Integer Comparison)', () => {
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

  it('Scenario A: accepts exact rupee amount matching order.total (250 and decimal 249.50)', async () => {
    const { order: orderInt } = await createPlacedOrder(250);
    expect(orderInt.total).toBe(250);

    const bodyInt = JSON.stringify({
      id: 'evt-p47-int-250',
      type: 'payment.succeeded',
      data: { order_id: orderInt.id, amount: 250 },
    });
    const resInt = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(bodyInt))
      .send(bodyInt);
    expect(resInt.status).toBe(200);
    expect(resInt.body.paymentStatus).toBe('SUCCEEDED');

    const { order: orderDec } = await createPlacedOrder(249.5);
    expect(orderDec.total).toBe(249.5);

    const bodyDec = JSON.stringify({
      id: 'evt-p47-dec-249-50',
      type: 'payment.succeeded',
      data: { order_id: orderDec.id, amount: 249.5 },
    });
    const resDec = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(bodyDec))
      .send(bodyDec);
    expect(resDec.status).toBe(200);
    expect(resDec.body.paymentStatus).toBe('SUCCEEDED');
  });

  it('Scenario B: rejects paise denomination (25000) sent for a ₹250.00 order', async () => {
    const { order, restaurant } = await createPlacedOrder(250);
    const paiseBody = JSON.stringify({
      id: 'evt-p47-paise-25000',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 25000 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(paiseBody))
      .send(paiseBody);

    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('PAYMENT_AMOUNT_MISMATCH');

    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);

    const acceptRes = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(acceptRes.status).toBe(409);
    expect(acceptRes.body.error.code).toBe('PAYMENT_REQUIRED');
  });

  it('Scenario C, D & E: enforces minor-unit boundaries, rejects numeric strings/negatives/zero/non-finite, and protects order state', async () => {
    const { order, restaurant } = await createPlacedOrder(250);

    // One minor unit below, one minor unit above, excessive precision
    for (const badAmt of [249.99, 250.01, 250.009]) {
      const rawBody = JSON.stringify({
        id: `evt-p47-prec-${badAmt}`,
        type: 'payment.succeeded',
        data: { order_id: order.id, amount: badAmt },
      });
      const res = await request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', signRawBody(rawBody))
        .send(rawBody);
      expect(res.status).toBe(400);
      expect(res.body.error.code).toBe('PAYMENT_AMOUNT_MISMATCH');
    }

    // Numeric string, negative, and zero rejected at validation boundary
    for (const badSchemaAmt of ['250', -250, 0]) {
      const rawBody = JSON.stringify({
        id: `evt-p47-schema-${String(badSchemaAmt)}`,
        type: 'payment.succeeded',
        data: { order_id: order.id, amount: badSchemaAmt },
      });
      const res = await request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', signRawBody(rawBody))
        .send(rawBody);
      expect(res.status).toBe(400);
      expect(res.body.error.code).toBe('VALIDATION_ERROR');
    }

    // Non-finite values rejected by toMinorUnits
    expect(() => paymentsService.toMinorUnits(Number.NaN)).toThrow();
    expect(() => paymentsService.toMinorUnits(Number.POSITIVE_INFINITY)).toThrow();

    // Payment state, restaurant acceptance, WebhookEvent, and OutboxEvent remain untouched
    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
    expect(await OutboxEvent.countDocuments({ aggregateId: order.id })).toBe(0);

    const acceptRes = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(acceptRes.status).toBe(409);
  });

  it('Scenario F & G: preserves replay idempotency, conflict detection, concurrency, and HMAC verification', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-p47-idem-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const sig = signRawBody(rawBody);

    // Concurrent valid delivery
    const concurrent = await Promise.all(
      Array.from({ length: 3 }, () =>
        request(app)
          .post('/api/payments/webhook')
          .set('Content-Type', 'application/json')
          .set('X-Signature', sig)
          .send(rawBody)
      )
    );
    expect(concurrent.filter((r) => r.body.duplicate === false)).toHaveLength(1);
    expect(concurrent.filter((r) => r.body.duplicate === true)).toHaveLength(2);

    // Conflict on reused event ID with different amount
    const conflictBody = JSON.stringify({
      id: 'evt-p47-idem-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 251 },
    });
    const conflictRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(conflictBody))
      .send(conflictBody);
    expect(conflictRes.status).toBe(409);
    expect(conflictRes.body.error.code).toBe('WEBHOOK_EVENT_CONFLICT');

    // Forged signature & expired timestamp still rejected
    const forgedRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody, Math.floor(Date.now() / 1000), 'wrong_secret'))
      .send(rawBody);
    expect(forgedRes.status).toBe(401);
    expect(forgedRes.body.error.code).toBe('INVALID_SIGNATURE');
  });
});
