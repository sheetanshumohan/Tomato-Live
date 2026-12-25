import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const crypto = require('crypto');
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase4_2_webhook';
process.env.PAYMENT_WEBHOOK_SECRET = 'whsec_test_phase4_2_local_secret';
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

const TEST_SECRET = process.env.PAYMENT_WEBHOOK_SECRET;

function signRawBody(rawBody, timestamp = Math.floor(Date.now() / 1000), secret = TEST_SECRET) {
  const sig = crypto
    .createHmac('sha256', secret)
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
    .set('Idempotency-Key', `p42-ord-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: total }],
    });
  expect(orderRes.status).toBe(201);
  return { order: orderRes.body, customer, restaurant };
}

describe('Phase 4.2 — Payment Webhook Forgery, Replay & Idempotency Verification', () => {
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

  it('Scenario A: accepts valid signed webhook and enables restaurant acceptance once', async () => {
    const { order, restaurant } = await createPlacedOrder(250);

    // Unpaid order cannot be accepted by restaurant
    const unpaidAccept = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(unpaidAccept.status).toBeGreaterThanOrEqual(400);

    const rawBody = JSON.stringify({
      id: 'evt-p42-valid-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);

    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      status: 'ok',
      duplicate: false,
      eventId: 'evt-p42-valid-1',
      orderId: order.id,
      paymentStatus: 'SUCCEEDED',
    });

    const updated = await Order.findOne({ id: order.id }).lean();
    expect(updated.paymentStatus).toBe('SUCCEEDED');
    expect(updated.version).toBe(1);

    // Restaurant can now accept paid order
    const paidAccept = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(paidAccept.status).toBe(200);
    expect(paidAccept.body.status).toBe('ACCEPTED');
  });

  it('Scenario B: rejects forged HMAC signature without changing payment or order state', async () => {
    const { order, restaurant } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-p42-forged-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const forgedHeader = signRawBody(rawBody, Math.floor(Date.now() / 1000), 'whsec_wrong_secret');

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', forgedHeader)
      .send(rawBody);

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('INVALID_SIGNATURE');
    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);

    // Still cannot accept unpaid order
    const acceptRes = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(acceptRes.status).toBeGreaterThanOrEqual(400);
  });

  it('Scenario C: rejects missing and malformed X-Signature headers safely', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-p42-malformed-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const now = Math.floor(Date.now() / 1000);
    const validSig = crypto
      .createHmac('sha256', TEST_SECRET)
      .update(`${now}.${rawBody}`)
      .digest('hex');

    const missingRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .send(rawBody);
    expect(missingRes.status).toBe(401);
    expect(missingRes.body.error.code).toBe('MISSING_SIGNATURE');

    const badHeaders = [
      `v1=${validSig}`, // missing t
      `t=${now}`, // missing v1
      `t=${now},v1=not_hex_at_all`, // malformed hex
      `t=${now},v1=${validSig.slice(0, 32)}`, // truncated hex
      'invalid_format_without_equals', // incorrect format
    ];

    for (const header of badHeaders) {
      const res = await request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', header)
        .send(rawBody);
      expect(res.status).toBe(401);
      expect(res.body.error.code).toBe('MALFORMED_SIGNATURE');
    }

    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
  });

  it('Scenario D: rejects expired timestamp outside tolerance without side effects', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-p42-expired-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const expiredTs = Math.floor(Date.now() / 1000) - 305;

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody, expiredTs))
      .send(rawBody);

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('WEBHOOK_TIMESTAMP_EXPIRED');
    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
  });

  it('Scenario E: rejects future timestamp outside tolerance without side effects', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-p42-future-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const futureTs = Math.floor(Date.now() / 1000) + 305;

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody, futureTs))
      .send(rawBody);

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('WEBHOOK_TIMESTAMP_FUTURE');
    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
  });

  it('Scenario F: exact replay is idempotent and does not re-increment order version', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-p42-replay-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });

    const first = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);
    expect(first.status).toBe(200);
    expect(first.body.duplicate).toBe(false);

    const second = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);
    expect(second.status).toBe(200);
    expect(second.body.duplicate).toBe(true);

    const updated = await Order.findOne({ id: order.id }).lean();
    expect(updated.version).toBe(1);
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-p42-replay-1' })).toBe(1);
  });

  it('Scenario G: duplicate event ID with different payload returns 409 without overwriting original', async () => {
    const { order } = await createPlacedOrder(250);
    const body1 = JSON.stringify({
      id: 'evt-p42-conflict-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const body2 = JSON.stringify({
      id: 'evt-p42-conflict-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 300 },
    });

    const first = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(body1))
      .send(body1);
    expect(first.status).toBe(200);
    const storedBefore = await WebhookEvent.findOne({ eventId: 'evt-p42-conflict-1' }).lean();

    const conflict = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(body2))
      .send(body2);
    expect(conflict.status).toBe(409);
    expect(conflict.body.error.code).toBe('WEBHOOK_EVENT_CONFLICT');

    const storedAfter = await WebhookEvent.findOne({ eventId: 'evt-p42-conflict-1' }).lean();
    expect(storedAfter.payloadHash).toBe(storedBefore.payloadHash);
  });

  it('Scenario H: concurrent duplicate submissions execute only one logical payment transition', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-p42-concurrent-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const sig = signRawBody(rawBody);

    const results = await Promise.all(
      Array.from({ length: 5 }, () =>
        request(app)
          .post('/api/payments/webhook')
          .set('Content-Type', 'application/json')
          .set('X-Signature', sig)
          .send(rawBody)
      )
    );

    for (const r of results) {
      expect(r.status).toBe(200);
      expect(r.body.paymentStatus).toBe('SUCCEEDED');
    }

    const freshCount = results.filter((r) => r.body.duplicate === false).length;
    const dupCount = results.filter((r) => r.body.duplicate === true).length;
    expect(freshCount).toBe(1);
    expect(dupCount).toBe(4);

    const updated = await Order.findOne({ id: order.id }).lean();
    expect(updated.paymentStatus).toBe('SUCCEEDED');
    expect(updated.version).toBe(1);
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-p42-concurrent-1' })).toBe(1);
  });

  it('Scenario I: rejects amount mismatch and invalid sub-paise precision without persisting event', async () => {
    const { order } = await createPlacedOrder(250);

    for (const badAmount of [249.99, 250.01, 250.009]) {
      const rawBody = JSON.stringify({
        id: `evt-p42-amt-${badAmount}`,
        type: 'payment.succeeded',
        data: { order_id: order.id, amount: badAmount },
      });
      const res = await request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', signRawBody(rawBody))
        .send(rawBody);

      expect(res.status).toBe(400);
      expect(res.body.error.code).toBe('PAYMENT_AMOUNT_MISMATCH');
    }

    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
  });

  it('Scenario J: rejects nonexistent order, unsupported event type, and raw-body tampering', async () => {
    const { order } = await createPlacedOrder(250);

    // 1. Nonexistent order
    const missingOrderBody = JSON.stringify({
      id: 'evt-p42-no-order-1',
      type: 'payment.succeeded',
      data: { order_id: 'nonexistent-order-id', amount: 250 },
    });
    const missingOrderRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(missingOrderBody))
      .send(missingOrderBody);
    expect(missingOrderRes.status).toBe(404);
    expect(missingOrderRes.body.error.code).toBe('ORDER_NOT_FOUND');

    // 2. Unsupported event type
    const unsupportedBody = JSON.stringify({
      id: 'evt-p42-unsupported-1',
      type: 'payment.failed',
      data: { order_id: order.id, amount: 250 },
    });
    const unsupportedRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(unsupportedBody))
      .send(unsupportedBody);
    expect(unsupportedRes.status).toBe(400);
    expect(unsupportedRes.body.error.code).toBe('UNSUPPORTED_EVENT_TYPE');

    // 3. Raw body tampering (signed compact JSON, sent pretty-printed JSON)
    const compact = JSON.stringify({
      id: 'evt-p42-tamper-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const pretty = JSON.stringify(JSON.parse(compact), null, 2);
    const tamperRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(compact))
      .send(pretty);
    expect(tamperRes.status).toBe(401);
    expect(tamperRes.body.error.code).toBe('INVALID_SIGNATURE');

    expect((await Order.findOne({ id: order.id }).lean()).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({})).toBe(0);
  });
});
