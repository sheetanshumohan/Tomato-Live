import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_3';
process.env.AI_API_KEY = 'sk-test-phase3-3-key';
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
const supportTools = require('../src/modules/support/supportTools.service');
const supportService = require('../src/modules/support/support.service');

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

  return { rider, restaurant, customerA, customerB, restDoc };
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

describe('Phase 3.3 — AI-Powered Customer Support', () => {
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
    env.AI_API_KEY = 'sk-test-phase3-3-key';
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

  it('1. rejects unauthenticated and unauthorized role support requests', async () => {
    const noAuth = await request(app)
      .post('/api/support/ask')
      .send({ orderId: 'ord-1', message: 'Where is my order?' });
    expect(noAuth.status).toBe(401);

    const { rider } = await setupActors();
    const riderRes = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ orderId: 'ord-1', message: 'Where is my order?' });
    expect(riderRes.status).toBe(403);
    expect(riderRes.body.error.code).toBe('FORBIDDEN');
  });

  it('2. prevents a customer from asking about another customer order', async () => {
    const { restaurant, customerA, customerB } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-iso-1' });

    const res = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${customerB.token}`)
      .send({ orderId, message: 'Where is my order?' });

    expect(res.status).toBe(403);
    expect(res.body.error.code).toBe('FORBIDDEN');
  });

  it('3. getOrderDetails tool retrieves actual order details from MongoDB', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-det-1' });

    const details = await supportTools.getOrderDetails(orderId);
    expect(details.found).toBe(true);
    expect(details.orderId).toBe(orderId);
    expect(details.status).toBe('PLACED');
    expect(details.paymentStatus).toBe('PENDING');
    expect(details.total).toBe(250);
    expect(details.hasDeliveryLocation).toBe(true);
  });

  it('4. getRiderLocation tool retrieves Redis GEO coordinates for assigned rider', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-loc-1' });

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
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 27.181, lng: 78.011 });

    const loc = await supportTools.getRiderLocation(orderId);
    expect(loc.assigned).toBe(true);
    expect(loc.available).toBe(true);
    expect(loc.riderId).toBe(rider.id);
    expect(loc.location.lat).toBeCloseTo(27.181, 3);
    expect(loc.location.lng).toBeCloseTo(78.011, 3);
    expect(loc.heartbeatTtlSeconds).toBeGreaterThan(0);
  });

  it('5. reports stale rider location as unavailable', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-stale-1' });

    await Order.updateOne(
      { id: orderId },
      { $set: { status: 'PICKED_UP', assignedRiderId: rider.id, paymentStatus: 'SUCCEEDED' } }
    );

    const redis = getRedisClient();
    await redis.del(`${ridersService.RIDER_HEARTBEAT_PREFIX}${rider.id}`);

    const loc = await supportTools.getRiderLocation(orderId);
    expect(loc.assigned).toBe(true);
    expect(loc.available).toBe(false);
    expect(loc.reason).toBe('RIDER_LOCATION_STALE');
    expect(loc.location).toBeNull();
  });

  it('6. getRiderLocation includes ETA computed by the existing ETA service', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-eta-1' });

    await Order.updateOne(
      { id: orderId },
      { $set: { status: 'PICKED_UP', assignedRiderId: rider.id, paymentStatus: 'SUCCEEDED' } }
    );

    const loc = await supportTools.getRiderLocation(orderId);
    expect(loc.eta.available).toBe(true);
    expect(loc.eta.estimateType).toBe('straight_line_haversine');
    expect(loc.eta.distanceKm).toBeGreaterThan(0);
    expect(loc.eta.etaMinutes).toBeGreaterThan(0);
  });

  it('7. getOrderTimeline returns chronological persisted events', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-tl-1' });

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

    const timeline = await supportTools.getOrderTimeline(orderId);
    expect(timeline.found).toBe(true);
    expect(timeline.events.map((e) => e.type)).toEqual([
      'ORDER_PLACED',
      'ORDER_STATUS_UPDATED',
      'ORDER_STATUS_UPDATED',
      'RIDER_ASSIGNED',
    ]);
    expect(timeline.events[1].status).toBe('ACCEPTED');
    expect(timeline.events[2].status).toBe('READY');
    expect(timeline.events[3].assignedRiderId).toBe(rider.id);
  });

  it('8. classifyDelay classifies real operational delay states from DB and Redis', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-cls-1' });

    // AWAITING_PAYMENT
    let cls = await supportTools.classifyDelay(orderId);
    expect(cls.reason).toBe('AWAITING_PAYMENT');
    expect(cls.sufficientData).toBe(true);

    // RESTAURANT_PREPARATION
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    cls = await supportTools.classifyDelay(orderId);
    expect(cls.reason).toBe('RESTAURANT_PREPARATION');

    // AWAITING_RIDER_ASSIGNMENT
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
    cls = await supportTools.classifyDelay(orderId);
    expect(cls.reason).toBe('AWAITING_RIDER_ASSIGNMENT');
    expect(cls.confidence).toBe('HIGH');
  });

  it('9. classifyDelay returns UNKNOWN_OR_INSUFFICIENT_DATA when insufficient evidence exists', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-unk-1' });
    await Order.updateOne({ id: orderId }, { $set: { status: 'DELIVERED' } });

    const cls = await supportTools.classifyDelay(orderId);
    expect(cls.reason).toBe('UNKNOWN_OR_INSUFFICIENT_DATA');
    expect(cls.sufficientData).toBe(false);
    expect(cls.confidence).toBe('LOW');
  });

  it('10. executes LLM tool calls against real backend tools and returns grounded response', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-llm-1' });
    await Order.updateOne({ id: orderId }, { $set: { paymentStatus: 'SUCCEEDED' } });
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });

    const spy = vi
      .spyOn(aiProvider, 'chatCompletion')
      .mockResolvedValueOnce({
        role: 'assistant',
        content: null,
        tool_calls: [
          {
            id: 'call_1',
            type: 'function',
            function: { name: 'getOrderDetails', arguments: JSON.stringify({ orderId }) },
          },
          {
            id: 'call_2',
            type: 'function',
            function: { name: 'classifyDelay', arguments: JSON.stringify({ orderId }) },
          },
        ],
      })
      .mockResolvedValueOnce({
        role: 'assistant',
        content:
          'Your restaurant has marked the order ready, but a delivery rider has not yet been assigned.',
      });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'Why is my order late?' });

      expect(res.status).toBe(200);
      expect(res.body.orderId).toBe(orderId);
      expect(res.body.answer).toContain('not yet been assigned');
      expect(res.body.classification.reason).toBe('AWAITING_RIDER_ASSIGNMENT');
      expect(res.body.dataSources).toEqual(
        expect.arrayContaining(['order_details', 'delay_classification'])
      );
    } finally {
      spy.mockRestore();
    }
  });

  it('11. prevents LLM tool arguments from accessing another order', async () => {
    const { restaurant, customerA, customerB } = await setupActors();
    const orderA = await createOrder({ customer: customerA, restaurant, key: 'sup-cross-a' });
    const orderB = await createOrder({ customer: customerB, restaurant, key: 'sup-cross-b' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: null,
      tool_calls: [
        {
          id: 'call_x',
          type: 'function',
          function: {
            name: 'getOrderDetails',
            arguments: JSON.stringify({ orderId: orderB }),
          },
        },
      ],
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId: orderA, message: 'Check order details' });

      expect(res.status).toBe(403);
      expect(res.body.error.code).toBe('FORBIDDEN_TOOL_ORDER');
    } finally {
      spy.mockRestore();
    }
  });

  it('12. enforces tool iteration limit to prevent infinite loops', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-loop-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValue({
      role: 'assistant',
      content: null,
      tool_calls: [
        {
          id: 'call_loop',
          type: 'function',
          function: { name: 'getOrderDetails', arguments: JSON.stringify({ orderId }) },
        },
      ],
    });

    try {
      await expect(
        supportService.askSupport(
          { orderId, message: 'Where is my order?', user: { id: customerA.id, role: 'customer' } },
          { maxIterations: 2 }
        )
      ).rejects.toMatchObject({ statusCode: 502, code: 'AI_TOOL_LIMIT_EXCEEDED' });

      expect(spy).toHaveBeenCalledTimes(2);
    } finally {
      spy.mockRestore();
    }
  });

  it('13. returns 503 AI_NOT_CONFIGURED when AI_API_KEY is missing', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-nokey-1' });

    env.AI_API_KEY = '';
    const res = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${customerA.token}`)
      .send({ orderId, message: 'Where is my order?' });

    expect(res.status).toBe(503);
    expect(res.body.error.code).toBe('AI_NOT_CONFIGURED');
  });

  it('14. handles LLM request timeout gracefully with 504 AI_TIMEOUT', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-timeout-1' });

    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementationOnce(async () => {
      const err = new Error('The operation was aborted due to timeout');
      err.name = 'TimeoutError';
      throw err;
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'Where is my order?' });

      expect(res.status).toBe(504);
      expect(res.body.error.code).toBe('AI_TIMEOUT');
    } finally {
      fetchSpy.mockRestore();
    }
  });

  it('15. LLM provider failures return error and never fabricate order information', async () => {
    const { restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-fail-1' });

    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValueOnce({
      ok: false,
      status: 500,
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'Where is my order?' });

      expect(res.status).toBe(502);
      expect(res.body.error.code).toBe('AI_PROVIDER_ERROR');
      expect(res.body.answer).toBeUndefined();
    } finally {
      fetchSpy.mockRestore();
    }
  });

  it('16. successful support response includes all invoked dataSources', async () => {
    const { rider, restaurant, customerA } = await setupActors();
    const orderId = await createOrder({ customer: customerA, restaurant, key: 'sup-srcs-1' });
    await Order.updateOne(
      { id: orderId },
      { $set: { status: 'PICKED_UP', assignedRiderId: rider.id, paymentStatus: 'SUCCEEDED' } }
    );

    const spy = vi
      .spyOn(aiProvider, 'chatCompletion')
      .mockResolvedValueOnce({
        role: 'assistant',
        content: null,
        tool_calls: [
          {
            id: 'c1',
            type: 'function',
            function: { name: 'getOrderDetails', arguments: JSON.stringify({ orderId }) },
          },
          {
            id: 'c2',
            type: 'function',
            function: { name: 'getRiderLocation', arguments: JSON.stringify({ orderId }) },
          },
          {
            id: 'c3',
            type: 'function',
            function: { name: 'getOrderTimeline', arguments: JSON.stringify({ orderId }) },
          },
        ],
      })
      .mockResolvedValueOnce({
        role: 'assistant',
        content: 'Your order is PICKED_UP and your rider is en route.',
      });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customerA.token}`)
        .send({ orderId, message: 'Where is my order?' });

      expect(res.status).toBe(200);
      expect(res.body.dataSources).toEqual(
        expect.arrayContaining(['order_details', 'rider_location', 'order_timeline'])
      );
      expect(res.body.classification).toBeNull();
    } finally {
      spy.mockRestore();
    }
  });
});
