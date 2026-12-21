import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const crypto = require('crypto');
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_2';
process.env.PAYMENT_WEBHOOK_SECRET = 'whsec_test_phase3_2_secret_key';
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
const { verifyWebhookSignature } = require('../src/modules/payments/webhookSignature.service');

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
    .set('Idempotency-Key', `pay-ord-${Date.now()}-${Math.random()}`)
    .send({
      restaurantId: restaurant.id,
      items: [{ name: 'Biryani', quantity: 1, price: total }],
    });
  expect(orderRes.status).toBe(201);
  return { order: orderRes.body, customer, restaurant };
}

describe('Phase 3.2 — Secure Payment Webhook & Replay Protection', () => {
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

  it('1. verifies valid HMAC signature including raw body with custom whitespace', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = `{\n  "id": "evt-ws-1",\n  "type": "payment.succeeded",\n  "data": {  "order_id": "${order.id}",  "amount": 250 }\n}`;
    const sigHeader = signRawBody(rawBody);

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sigHeader)
      .send(rawBody);

    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
    expect(res.body.paymentStatus).toBe('SUCCEEDED');
  });

  it('2. rejects missing X-Signature header', async () => {
    const { order } = await createPlacedOrder(250);
    const res = await request(app)
      .post('/api/payments/webhook')
      .send({
        id: 'evt-no-sig',
        type: 'payment.succeeded',
        data: { order_id: order.id, amount: 250 },
      });

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('MISSING_SIGNATURE');
  });

  it('3. rejects malformed X-Signature header', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-mal-sig',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });

    for (const badHeader of ['invalid', 't=abc,v1=1234', 't=1700000000,v1=nothex']) {
      const res = await request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', badHeader)
        .send(rawBody);
      expect(res.status).toBe(401);
      expect(res.body.error.code).toBe('MALFORMED_SIGNATURE');
    }
  });

  it('4. rejects invalid HMAC signature', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-bad-hmac',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const wrongSig = signRawBody(rawBody, Math.floor(Date.now() / 1000), 'wrong_secret_key_123');

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', wrongSig)
      .send(rawBody);

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('INVALID_SIGNATURE');
  });

  it('5. fails signature verification when raw body formatting/whitespace is modified', async () => {
    const { order } = await createPlacedOrder(250);
    const signedRaw = `{"id":"evt-mod-1","type":"payment.succeeded","data":{"order_id":"${order.id}","amount":250}}`;
    const modifiedRaw = `{ "id": "evt-mod-1", "type": "payment.succeeded", "data": { "order_id": "${order.id}", "amount": 250 } }`;
    const sigHeader = signRawBody(signedRaw);

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sigHeader)
      .send(modifiedRaw);

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('INVALID_SIGNATURE');
  });

  it('6. rejects outdated timestamp outside tolerance window', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-old-ts',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const oldTimestamp = Math.floor(Date.now() / 1000) - 600;
    const sigHeader = signRawBody(rawBody, oldTimestamp);

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sigHeader)
      .send(rawBody);

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('WEBHOOK_TIMESTAMP_EXPIRED');
  });

  it('7. rejects future timestamp outside tolerance window', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-fut-ts',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const futureTimestamp = Math.floor(Date.now() / 1000) + 600;
    const sigHeader = signRawBody(rawBody, futureTimestamp);

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sigHeader)
      .send(rawBody);

    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('WEBHOOK_TIMESTAMP_FUTURE');
  });

  it('8. valid payment webhook updates order paymentStatus to SUCCEEDED', async () => {
    const { order } = await createPlacedOrder(320);
    const rawBody = JSON.stringify({
      id: 'evt-pay-ok-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 320 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);

    expect(res.status).toBe(200);
    expect(res.body.duplicate).toBe(false);

    const dbOrder = await Order.findOne({ id: order.id });
    expect(dbOrder.paymentStatus).toBe('SUCCEEDED');

    const dbEvent = await WebhookEvent.findOne({ eventId: 'evt-pay-ok-1' });
    expect(dbEvent).toBeTruthy();
    expect(dbEvent.status).toBe('PROCESSED');
  });

  it('9. blocks restaurant acceptance before payment succeeds', async () => {
    const { order, restaurant } = await createPlacedOrder(250);

    const res = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });

    expect(res.status).toBe(409);
    expect(res.body.error.code).toBe('PAYMENT_REQUIRED');
  });

  it('10. allows restaurant acceptance after verified payment webhook', async () => {
    const { order, restaurant } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-acc-after-pay-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });

    const payRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);
    expect(payRes.status).toBe(200);

    const accRes = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });

    expect(accRes.status).toBe(200);
    expect(accRes.body.status).toBe('ACCEPTED');
  });

  it('11. processes duplicate webhook event idempotently without repeating side effects', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-dup-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const sig = signRawBody(rawBody);

    const r1 = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sig)
      .send(rawBody);
    expect(r1.status).toBe(200);
    expect(r1.body.duplicate).toBe(false);

    const vAfterFirst = (await Order.findOne({ id: order.id })).version;

    const r2 = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sig)
      .send(rawBody);
    expect(r2.status).toBe(200);
    expect(r2.body.duplicate).toBe(true);

    const vAfterSecond = (await Order.findOne({ id: order.id })).version;
    expect(vAfterSecond).toBe(vAfterFirst);
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-dup-1' })).toBe(1);
  });

  it('12. rejects reused event ID with a different payload as conflict', async () => {
    const { order } = await createPlacedOrder(250);
    const raw1 = JSON.stringify({
      id: 'evt-conflict-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });

    const r1 = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(raw1))
      .send(raw1);
    expect(r1.status).toBe(200);

    const raw2 = JSON.stringify({
      id: 'evt-conflict-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 999 },
    });

    const r2 = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(raw2))
      .send(raw2);
    expect(r2.status).toBe(409);
    expect(r2.body.error.code).toBe('WEBHOOK_EVENT_CONFLICT');
  });

  it('13. processes concurrent identical webhook requests safely only once', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-conc-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const sig = signRawBody(rawBody);

    const responses = await Promise.all(
      Array.from({ length: 10 }, () =>
        request(app)
          .post('/api/payments/webhook')
          .set('Content-Type', 'application/json')
          .set('X-Signature', sig)
          .send(rawBody)
      )
    );

    responses.forEach((r) => expect(r.status).toBe(200));
    const nonDupCount = responses.filter((r) => r.body.duplicate === false).length;
    expect(nonDupCount).toBe(1);
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-conc-1' })).toBe(1);

    const dbOrder = await Order.findOne({ id: order.id });
    expect(dbOrder.paymentStatus).toBe('SUCCEEDED');
    expect(dbOrder.version).toBe(1);
  });

  it('14. rejects incorrect payment amount without marking order paid or recording event', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-bad-amt-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 100 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);

    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('PAYMENT_AMOUNT_MISMATCH');

    const dbOrder = await Order.findOne({ id: order.id });
    expect(dbOrder.paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-bad-amt-1' })).toBe(0);
  });

  it('15. rejects webhook for unknown order without persisting webhook event', async () => {
    const rawBody = JSON.stringify({
      id: 'evt-unknown-ord-1',
      type: 'payment.succeeded',
      data: { order_id: 'non-existent-order-id', amount: 250 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signRawBody(rawBody))
      .send(rawBody);

    expect(res.status).toBe(404);
    expect(res.body.error.code).toBe('ORDER_NOT_FOUND');
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-unknown-ord-1' })).toBe(0);
  });

  it('16. rolls back WebhookEvent when MongoDB transaction fails mid-flight, allowing safe retry', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-tx-fail-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const sig = signRawBody(rawBody);

    const spy = vi.spyOn(Order, 'updateOne').mockRejectedValueOnce(new Error('simulated_tx_abort'));
    try {
      const failRes = await request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', sig)
        .send(rawBody);
      expect(failRes.status).toBe(500);
    } finally {
      spy.mockRestore();
    }

    // Both WebhookEvent and Order update must be rolled back
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-tx-fail-1' })).toBe(0);
    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('PENDING');

    // Retry with same event ID succeeds cleanly
    const retryRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', sig)
      .send(rawBody);
    expect(retryRes.status).toBe(200);
    expect(retryRes.body.duplicate).toBe(false);
    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('SUCCEEDED');
  });

  it('17. forged webhooks never modify order payment state', async () => {
    const { order } = await createPlacedOrder(250);
    const rawBody = JSON.stringify({
      id: 'evt-forged-1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: 250 },
    });
    const forgedSig = signRawBody(rawBody, Math.floor(Date.now() / 1000), 'forged_secret');

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', forgedSig)
      .send(rawBody);

    expect(res.status).toBe(401);
    expect((await Order.findOne({ id: order.id })).paymentStatus).toBe('PENDING');
    expect(await WebhookEvent.countDocuments({ eventId: 'evt-forged-1' })).toBe(0);

    // Also verify direct unit check of timing-safe verifier
    expect(() =>
      verifyWebhookSignature({
        signatureHeader: signRawBody(rawBody),
        rawBody: Buffer.from(rawBody, 'utf8'),
      })
    ).not.toThrow();
  });
});
