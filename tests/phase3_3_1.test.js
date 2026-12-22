import { describe, it, expect, beforeAll, afterAll, beforeEach, vi } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_3_1';
process.env.AI_API_KEY = 'sk-test-phase3-3-1-key';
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
const etaService = require('../src/modules/tracking/eta.service');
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

  return { rider, restaurant, customer, restDoc };
}

async function createOrder({ customer, restaurant, key, deliveryLocation = { lat: 27.19, lng: 78.02 } }) {
  const payload = {
    restaurantId: restaurant.id,
    items: [{ name: 'Biryani', quantity: 1, price: 250 }],
  };
  if (deliveryLocation) {
    payload.deliveryLocation = deliveryLocation;
  }
  const res = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send(payload);
  expect(res.status).toBe(201);
  return res.body.id;
}

describe('Phase 3.3.1 — AI Grounding, Strict Tool Validation & Pickup vs Delivery ETA', () => {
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
    env.AI_API_KEY = 'sk-test-phase3-3-1-key';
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

  it('1 & 2. enforces mandatory server-side order retrieval even when LLM requests no tools', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'gnd-no-tool-1' });

    const detailsSpy = vi.spyOn(supportTools, 'getOrderDetails');
    const chatSpy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Your order is currently PLACED and awaiting payment.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'What is my order status?' });

      expect(res.status).toBe(200);
      expect(detailsSpy).toHaveBeenCalledWith(orderId);
      expect(res.body.dataSources).toEqual(['order_details']);

      // Verify verified backend facts were injected into system prompt
      const sentMessages = chatSpy.mock.calls[0][0].messages;
      expect(sentMessages[0].content).toContain('"status":"PLACED"');
    } finally {
      detailsSpy.mockRestore();
      chatSpy.mockRestore();
    }
  });

  it('3. location question enforces server-side rider location retrieval from Redis', async () => {
    const { rider, restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'gnd-loc-1' });
    await Order.updateOne(
      { id: orderId },
      { $set: { status: 'PICKED_UP', assignedRiderId: rider.id, paymentStatus: 'SUCCEEDED' } }
    );

    const locSpy = vi.spyOn(supportTools, 'getRiderLocation');
    const chatSpy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Your rider is on the way.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Where is my rider right now?' });

      expect(res.status).toBe(200);
      expect(locSpy).toHaveBeenCalledWith(orderId);
      expect(res.body.dataSources).toEqual(expect.arrayContaining(['order_details', 'rider_location']));
    } finally {
      locSpy.mockRestore();
      chatSpy.mockRestore();
    }
  });

  it('4. delay question enforces server-side delay classification and timeline retrieval', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'gnd-delay-1' });

    const clsSpy = vi.spyOn(supportTools, 'classifyDelay');
    const tlSpy = vi.spyOn(supportTools, 'getOrderTimeline');
    const chatSpy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValueOnce({
      role: 'assistant',
      content: 'Your order is awaiting payment.',
    });

    try {
      const res = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ orderId, message: 'Why is my order delayed?' });

      expect(res.status).toBe(200);
      expect(clsSpy).toHaveBeenCalledWith(orderId);
      expect(tlSpy).toHaveBeenCalledWith(orderId);
      expect(res.body.classification.reason).toBe('AWAITING_PAYMENT');
      expect(res.body.dataSources).toEqual(
        expect.arrayContaining(['order_details', 'delay_classification', 'order_timeline'])
      );
    } finally {
      clsSpy.mockRestore();
      tlSpy.mockRestore();
      chatSpy.mockRestore();
    }
  });

  it('5. READY + assigned rider calculates pickup ETA to restaurant and classifies RIDER_ASSIGNED_AWAITING_PICKUP', async () => {
    const { rider, restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'eta-pickup-1' });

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

    const loc = await supportTools.getRiderLocation(orderId);
    expect(loc.eta.available).toBe(true);
    expect(loc.eta.targetType).toBe('restaurant_pickup');
    expect(loc.eta.estimateType).toBe('straight_line_haversine');

    const cls = await supportTools.classifyDelay(orderId);
    expect(cls.reason).toBe('RIDER_ASSIGNED_AWAITING_PICKUP');
    expect(cls.stage).toBe('READY');
    expect(cls.isDelayed).toBe(false);
  });

  it('6. PICKED_UP + assigned rider calculates delivery ETA to customer destination', async () => {
    const { rider, restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'eta-deliv-1' });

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

    const loc = await supportTools.getRiderLocation(orderId);
    expect(loc.eta.available).toBe(true);
    expect(loc.eta.targetType).toBe('customer_delivery');
    expect(loc.eta.estimateType).toBe('straight_line_haversine');

    const cls = await supportTools.classifyDelay(orderId);
    expect(cls.reason).toBe('RIDER_EN_ROUTE');
  });

  it('7. missing restaurant coordinates result in unavailable pickup ETA for READY assigned order', async () => {
    const { rider, restaurant, customer } = await setupActors();
    await User.updateOne({ id: restaurant.id }, { $unset: { location: 1 } });

    const orderId = await createOrder({ customer, restaurant, key: 'eta-no-rest-1' });
    await Order.updateOne(
      { id: orderId },
      { $set: { status: 'READY', assignedRiderId: rider.id, paymentStatus: 'SUCCEEDED' } }
    );

    const order = await Order.findOne({ id: orderId }).lean();
    const eta = await etaService.calculateOrderEta(order);
    expect(eta.available).toBe(false);
    expect(eta.reason).toBe('RESTAURANT_LOCATION_MISSING');
    expect(eta.targetType).toBe('restaurant_pickup');
  });

  it('8. missing delivery coordinates result in unavailable delivery ETA for PICKED_UP order', async () => {
    const { rider, restaurant, customer } = await setupActors();
    const orderId = await createOrder({
      customer,
      restaurant,
      key: 'eta-no-deliv-1',
      deliveryLocation: null,
    });
    await Order.updateOne(
      { id: orderId },
      { $set: { status: 'PICKED_UP', assignedRiderId: rider.id, paymentStatus: 'SUCCEEDED' } }
    );

    const order = await Order.findOne({ id: orderId }).lean();
    const eta = await etaService.calculateOrderEta(order);
    expect(eta.available).toBe(false);
    expect(eta.reason).toBe('DELIVERY_LOCATION_MISSING');
    expect(eta.targetType).toBe('customer_delivery');
  });

  it('9, 10, 11, 12, 13 & 15. rejects null, array, missing orderId, extra properties, wrong orderId, unknown tools, and malformed call IDs', async () => {
    const authorizedId = 'order-auth-1';

    // 9. Null arguments
    await expect(
      supportService.executeAuthorizedTool(
        { id: 'c1', function: { name: 'getOrderDetails', arguments: 'null' } },
        authorizedId
      )
    ).rejects.toMatchObject({ statusCode: 400, code: 'INVALID_TOOL_ARGS' });

    // 10. Array arguments
    await expect(
      supportService.executeAuthorizedTool(
        { id: 'c2', function: { name: 'getOrderDetails', arguments: '["order-auth-1"]' } },
        authorizedId
      )
    ).rejects.toMatchObject({ statusCode: 400, code: 'INVALID_TOOL_ARGS' });

    // 11. Missing orderId
    await expect(
      supportService.executeAuthorizedTool(
        { id: 'c3', function: { name: 'getOrderDetails', arguments: '{}' } },
        authorizedId
      )
    ).rejects.toMatchObject({ statusCode: 400, code: 'INVALID_TOOL_ARGS' });

    // 12. Unexpected properties (.strict())
    await expect(
      supportService.executeAuthorizedTool(
        {
          id: 'c4',
          function: {
            name: 'getOrderDetails',
            arguments: JSON.stringify({ orderId: authorizedId, extra: 'hack' }),
          },
        },
        authorizedId
      )
    ).rejects.toMatchObject({ statusCode: 400, code: 'INVALID_TOOL_ARGS' });

    // 13. Incorrect orderId
    await expect(
      supportService.executeAuthorizedTool(
        {
          id: 'c5',
          function: {
            name: 'getOrderDetails',
            arguments: JSON.stringify({ orderId: 'other-order-999' }),
          },
        },
        authorizedId
      )
    ).rejects.toMatchObject({ statusCode: 403, code: 'FORBIDDEN_TOOL_ORDER' });

    // 15a. Unknown tool name
    await expect(
      supportService.executeAuthorizedTool(
        {
          id: 'c6',
          function: {
            name: 'dropDatabase',
            arguments: JSON.stringify({ orderId: authorizedId }),
          },
        },
        authorizedId
      )
    ).rejects.toMatchObject({ statusCode: 400, code: 'INVALID_TOOL_CALL' });

    // 15b. Malformed/missing tool call ID
    await expect(
      supportService.executeAuthorizedTool(
        {
          id: '',
          function: {
            name: 'getOrderDetails',
            arguments: JSON.stringify({ orderId: authorizedId }),
          },
        },
        authorizedId
      )
    ).rejects.toMatchObject({ statusCode: 400, code: 'INVALID_TOOL_CALL' });
  });

  it('14. enforces maximum total tool-call limit per request', async () => {
    const { restaurant, customer } = await setupActors();
    const orderId = await createOrder({ customer, restaurant, key: 'gnd-max-calls-1' });

    const spy = vi.spyOn(aiProvider, 'chatCompletion').mockResolvedValue({
      role: 'assistant',
      content: null,
      tool_calls: [
        {
          id: 'tc1',
          type: 'function',
          function: { name: 'getOrderDetails', arguments: JSON.stringify({ orderId }) },
        },
        {
          id: 'tc2',
          type: 'function',
          function: { name: 'getOrderTimeline', arguments: JSON.stringify({ orderId }) },
        },
        {
          id: 'tc3',
          type: 'function',
          function: { name: 'classifyDelay', arguments: JSON.stringify({ orderId }) },
        },
      ],
    });

    try {
      await expect(
        supportService.askSupport(
          { orderId, message: 'Status?', user: { id: customer.id, role: 'customer' } },
          { maxIterations: 5, maxToolCalls: 2 }
        )
      ).rejects.toMatchObject({ statusCode: 502, code: 'AI_TOOL_LIMIT_EXCEEDED' });
    } finally {
      spy.mockRestore();
    }
  });
});
