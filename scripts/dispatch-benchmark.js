/* eslint-disable no-console */
const crypto = require('crypto');
const { spawn } = require('child_process');
const mongoose = require('mongoose');
const Redis = require('ioredis');
const { Queue } = require('bullmq');

const { Order } = require('../src/models/Order');
const { Offer } = require('../src/models/Offer');
const { User } = require('../src/models/User');
const { OutboxEvent } = require('../src/models/OutboxEvent');

const BENCHMARK_PORT = Number(process.env.BENCHMARK_PORT || 3199);
const BENCHMARK_MONGO_URI =
  process.env.BENCHMARK_MONGO_URI ||
  'mongodb://127.0.0.1:27018/tomato_live_benchmark?replicaSet=rs0';
const BENCHMARK_REDIS_URL =
  process.env.BENCHMARK_REDIS_URL || 'redis://127.0.0.1:6379/1';
const WEBHOOK_SECRET =
  process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const JWT_SECRET =
  process.env.JWT_SECRET || 'benchmark_jwt_secret_minimum_32_characters_long';

const NUM_RIDERS = 100;
const NUM_RESTAURANTS = 10;
const NUM_CUSTOMERS = 50;
const NUM_ORDERS = 300;
const RIDER_CAPACITY = 2;
const BENCHMARK_WINDOW_MS = 120_000;
const BASE_URL = `http://127.0.0.1:${BENCHMARK_PORT}`;

const CITY_CENTER = { lat: 27.1767, lng: 78.0081 };

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function percentile(values, p) {
  if (!values.length) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(
    sorted.length - 1,
    Math.max(0, Math.ceil((p / 100) * sorted.length) - 1)
  );
  return Number(sorted[idx].toFixed(2));
}

function signWebhook(rawBody, timestampSeconds) {
  const payload = `${timestampSeconds}.${rawBody}`;
  const sig = crypto
    .createHmac('sha256', WEBHOOK_SECRET)
    .update(payload)
    .digest('hex');
  return `t=${timestampSeconds},v1=${sig}`;
}

async function apiRequest(path, { method = 'GET', token, headers = {}, body } = {}) {
  const startedAt = performance.now();
  const reqHeaders = { ...headers };
  if (token) {
    reqHeaders.Authorization = `Bearer ${token}`;
  }
  let rawBody;
  if (body !== undefined) {
    reqHeaders['Content-Type'] = 'application/json';
    rawBody = typeof body === 'string' ? body : JSON.stringify(body);
  }

  const res = await fetch(`${BASE_URL}${path}`, {
    method,
    headers: reqHeaders,
    body: rawBody,
  });

  const elapsedMs = performance.now() - startedAt;
  const text = await res.text();
  let json = null;
  try {
    json = text ? JSON.parse(text) : null;
  } catch {
    json = { raw: text };
  }

  return { status: res.status, ok: res.ok, json, elapsedMs };
}

async function waitForHealth(timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${BASE_URL}/health`);
      if (res.ok) {
        const data = await res.json();
        if (data.status === 'ok') return;
      }
    } catch {
      // retry
    }
    await sleep(250);
  }
  throw new Error(`API server failed health check within ${timeoutMs}ms`);
}

function spawnProcess(name, scriptPath, extraEnv) {
  const child = spawn(process.execPath, [scriptPath], {
    env: { ...process.env, ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const logs = [];
  child.stdout.on('data', (chunk) => {
    const line = chunk.toString().trim();
    if (line) logs.push(`[${name}] ${line}`);
  });
  child.stderr.on('data', (chunk) => {
    const line = chunk.toString().trim();
    if (line) logs.push(`[${name}:ERR] ${line}`);
  });
  return { child, logs };
}

async function stopProcess(proc) {
  if (!proc || !proc.child || proc.child.killed) return;
  proc.child.kill('SIGINT');
  const exited = await Promise.race([
    new Promise((resolve) => proc.child.once('exit', () => resolve(true))),
    sleep(5000).then(() => false),
  ]);
  if (!exited) {
    proc.child.kill('SIGKILL');
  }
}

async function runBenchmark() {
  if (process.env.NODE_ENV === 'production') {
    throw new Error('Refusing to run destructive benchmark setup in production');
  }

  const benchmarkStartMs = Date.now();
  const childEnv = {
    NODE_ENV: 'development',
    PORT: String(BENCHMARK_PORT),
    MONGO_URI: BENCHMARK_MONGO_URI,
    REDIS_URL: BENCHMARK_REDIS_URL,
    JWT_SECRET,
    PAYMENT_WEBHOOK_SECRET: WEBHOOK_SECRET,
    ENABLE_EVAL_ACTORS: 'true',
    OUTBOX_POLL_INTERVAL_MS: '200',
    DISPATCH_RETRY_DELAY_MS: '1000',
    DISPATCH_MAX_RETRY_DELAY_MS: '5000',
    OFFER_EXPIRY_MS: '30000',
    RIDER_HEARTBEAT_TTL_SECONDS: '60',
  };

  console.log('=== Tomato Live Dispatch Benchmark (100 Riders / 300 Orders / 120s) ===');
  console.log(`Isolated MongoDB: ${BENCHMARK_MONGO_URI}`);
  console.log(`Isolated Redis:   ${BENCHMARK_REDIS_URL}`);
  console.log(`API Port:         ${BENCHMARK_PORT}`);

  // Connect directly for isolated pre-cleanup & post-invariant verification
  await mongoose.connect(BENCHMARK_MONGO_URI, { serverSelectionTimeoutMS: 10_000 });
  const redis = new Redis(BENCHMARK_REDIS_URL, { maxRetriesPerRequest: null });
  const dispatchQueue = new Queue('order-dispatch', { connection: redis });

  // Clean isolated benchmark DB and Redis DB 1
  await mongoose.connection.db.dropDatabase();
  await redis.flushdb();
  // Ensure indexes exist cleanly before load
  await Promise.all([
    User.syncIndexes(),
    Order.syncIndexes(),
    Offer.syncIndexes(),
    OutboxEvent.syncIndexes(),
  ]);

  let apiProc = null;
  let workerProc = null;

  const apiLatencies = [];
  const dispatchLatencies = [];
  const metrics = {
    ordersSubmitted: 0,
    ordersReady: 0,
    ordersReadyFailed: 0,
    offersAcceptAttempted: 0,
    offersAcceptSucceeded: 0,
    offersAcceptConflictOrExpired: 0,
    deliveriesTriggered: 0,
    maxQueueDepth: 0,
    workerRestarts: 0,
  };

  const readyTimestampByOrderId = new Map();
  const orderActorsMap = new Map();
  const onlineRiderIds = new Set();

  let keepRunningHeartbeats = true;
  let keepPollingOffers = true;
  let keepMonitoringQueue = true;

  try {
    // Start independent API and Worker processes
    apiProc = spawnProcess('API', 'src/server.js', childEnv);
    workerProc = spawnProcess('Worker', 'src/worker.js', childEnv);

    await waitForHealth();
    console.log('[Benchmark] Independent API and Worker processes are healthy.');

    // Seed 100 riders, 10 restaurants, 50 customers via POST /api/eval/actors
    const seedRes = await apiRequest('/api/eval/actors', {
      method: 'POST',
      body: {
        riders: NUM_RIDERS,
        restaurants: NUM_RESTAURANTS,
        customers: NUM_CUSTOMERS,
        near: CITY_CENTER,
        rider_capacity: RIDER_CAPACITY,
      },
    });

    if (!seedRes.ok) {
      throw new Error(`Failed to seed actors: ${seedRes.status} ${JSON.stringify(seedRes.json)}`);
    }
    apiLatencies.push(seedRes.elapsedMs);

    const { riders, restaurants, customers } = seedRes.json;
    console.log(
      `[Benchmark] Seeded ${riders.length} riders (cap=${RIDER_CAPACITY}), ${restaurants.length} restaurants, ${customers.length} customers.`
    );

    // Assign deterministic city coordinates to riders
    const riderStates = riders.map((r, idx) => ({
      ...r,
      lat: CITY_CENTER.lat + ((idx % 10) - 5) * 0.003,
      lng: CITY_CENTER.lng + (Math.floor(idx / 10) - 5) * 0.003,
    }));

    // Initial location push for all 100 riders so all are online before dispatch
    await Promise.all(
      riderStates.map(async (r) => {
        const res = await apiRequest(`/api/riders/${r.id}/location`, {
          method: 'POST',
          token: r.token,
          body: { lat: r.lat, lng: r.lng },
        });
        apiLatencies.push(res.elapsedMs);
        if (res.ok) onlineRiderIds.add(r.id);
      })
    );
    console.log(`[Benchmark] Initialized ${onlineRiderIds.size} online riders in Redis GEO.`);

    // Background loop: send rider GPS updates every 5 seconds
    const heartbeatLoop = (async () => {
      while (keepRunningHeartbeats) {
        await sleep(5000);
        if (!keepRunningHeartbeats) break;
        await Promise.all(
          riderStates.map(async (r) => {
            r.lat += (Math.random() - 0.5) * 0.0004;
            r.lng += (Math.random() - 0.5) * 0.0004;
            try {
              const res = await apiRequest(`/api/riders/${r.id}/location`, {
                method: 'POST',
                token: r.token,
                body: { lat: r.lat, lng: r.lng },
              });
              apiLatencies.push(res.elapsedMs);
            } catch {
              // ignore transient shutdown errors
            }
          })
        );
      }
    })();

    // Background loop: monitor BullMQ queue depth
    const queueMonitorLoop = (async () => {
      while (keepMonitoringQueue) {
        try {
          const counts = await dispatchQueue.getJobCounts('waiting', 'active', 'delayed', 'failed');
          const depth = (counts.waiting || 0) + (counts.active || 0) + (counts.delayed || 0);
          if (depth > metrics.maxQueueDepth) {
            metrics.maxQueueDepth = depth;
          }
        } catch {
          // ignore
        }
        await sleep(300);
      }
    })();

    // Track orders already being fulfilled by rider simulation
    const handledOrders = new Set();

    // Background loop: riders poll GET /api/riders/:id/offers, accept, pick up, deliver
    const riderOfferLoop = (async () => {
      while (keepPollingOffers) {
        const batchSize = 25;
        for (let i = 0; i < riderStates.length && keepPollingOffers; i += batchSize) {
          const slice = riderStates.slice(i, i + batchSize);
          await Promise.all(
            slice.map(async (r) => {
              try {
                const offersRes = await apiRequest(`/api/riders/${r.id}/offers`, {
                  method: 'GET',
                  token: r.token,
                });
                apiLatencies.push(offersRes.elapsedMs);
                const offers = offersRes.json?.offers || [];
                for (const offer of offers) {
                  if (handledOrders.has(offer.order_id)) continue;
                  metrics.offersAcceptAttempted += 1;
                  const acceptRes = await apiRequest(
                    `/api/riders/${r.id}/offers/${offer.offer_id}/accept`,
                    {
                      method: 'POST',
                      token: r.token,
                    }
                  );
                  apiLatencies.push(acceptRes.elapsedMs);
                  if (acceptRes.ok) {
                    metrics.offersAcceptSucceeded += 1;
                    handledOrders.add(offer.order_id);
                    const readyAt = readyTimestampByOrderId.get(offer.order_id);
                    if (readyAt) {
                      dispatchLatencies.push(Date.now() - readyAt);
                    }

                    // Simulate pickup and delivery asynchronously to free rider capacity
                    const orderCtx = orderActorsMap.get(offer.order_id);
                    if (orderCtx) {
                      (async () => {
                        await sleep(600);
                        const pickRes = await apiRequest(`/api/orders/${offer.order_id}/status`, {
                          method: 'POST',
                          token: r.token,
                          body: { status: 'PICKED_UP' },
                        });
                        apiLatencies.push(pickRes.elapsedMs);
                        if (pickRes.ok) {
                          await sleep(800);
                          const delivRes = await apiRequest(
                            `/api/orders/${offer.order_id}/status`,
                            {
                              method: 'POST',
                              token: r.token,
                              body: { status: 'DELIVERED' },
                            }
                          );
                          apiLatencies.push(delivRes.elapsedMs);
                          if (delivRes.ok) {
                            metrics.deliveriesTriggered += 1;
                          }
                        }
                      })().catch(() => {});
                    }
                  } else {
                    metrics.offersAcceptConflictOrExpired += 1;
                  }
                }
              } catch {
                // ignore
              }
            })
          );
        }
        await sleep(250);
      }
    })();

    // Submit 300 orders over controlled waves so the workload completes well within 120s
    const WAVE_SIZE = 15;
    for (let i = 0; i < NUM_ORDERS; i += WAVE_SIZE) {
      const waveEnd = Math.min(NUM_ORDERS, i + WAVE_SIZE);
      const wavePromises = [];
      for (let idx = i; idx < waveEnd; idx += 1) {
        wavePromises.push(
          (async () => {
            const customer = customers[idx % customers.length];
            const restaurant = restaurants[idx % restaurants.length];
            const itemPrice = 150 + (idx % 5) * 25;
            const idempotencyKey = `bench-order-${idx}-${crypto.randomUUID()}`;

            const createRes = await apiRequest('/api/orders', {
              method: 'POST',
              token: customer.token,
              headers: { 'Idempotency-Key': idempotencyKey },
              body: {
                restaurantId: restaurant.id,
                items: [{ name: 'Benchmark Meal', quantity: 1, price: itemPrice }],
                deliveryLocation: {
                  lat: CITY_CENTER.lat + ((idx % 7) - 3) * 0.002,
                  lng: CITY_CENTER.lng + ((idx % 9) - 4) * 0.002,
                },
              },
            });
            apiLatencies.push(createRes.elapsedMs);
            if (!createRes.ok) {
              throw new Error(`Order create failed: ${createRes.status} ${JSON.stringify(createRes.json)}`);
            }

            metrics.ordersSubmitted += 1;
            const orderId = createRes.json.id;
            const total = createRes.json.total;
            orderActorsMap.set(orderId, { customer, restaurant });

            // Pay via webhook with valid HMAC-SHA256 signature
            const webhookPayload = JSON.stringify({
              id: `evt-bench-${idx}-${crypto.randomUUID()}`,
              type: 'payment.succeeded',
              data: { order_id: orderId, amount: total },
            });
            const ts = Math.floor(Date.now() / 1000);
            const sig = signWebhook(webhookPayload, ts);

            const payRes = await apiRequest('/api/payments/webhook', {
              method: 'POST',
              headers: { 'X-Signature': sig },
              body: webhookPayload,
            });
            apiLatencies.push(payRes.elapsedMs);
            if (!payRes.ok) {
              throw new Error(`Webhook failed: ${payRes.status} ${JSON.stringify(payRes.json)}`);
            }

            // Restaurant ACCEPTED
            const acceptRes = await apiRequest(`/api/orders/${orderId}/status`, {
              method: 'POST',
              token: restaurant.token,
              body: { status: 'ACCEPTED' },
            });
            apiLatencies.push(acceptRes.elapsedMs);
            if (!acceptRes.ok) {
              throw new Error(`Accept failed: ${acceptRes.status} ${JSON.stringify(acceptRes.json)}`);
            }

            // Restaurant READY -> triggers async outbox + BullMQ dispatch
            const readyRes = await apiRequest(`/api/orders/${orderId}/status`, {
              method: 'POST',
              token: restaurant.token,
              body: { status: 'READY' },
            });
            apiLatencies.push(readyRes.elapsedMs);
            if (readyRes.ok) {
              readyTimestampByOrderId.set(orderId, Date.now());
              metrics.ordersReady += 1;
            } else {
              metrics.ordersReadyFailed += 1;
            }
          })()
        );
      }
      await Promise.all(wavePromises);

      // Mid-run worker restart resilience test at order 150
      if (i === 150) {
        console.log('[Benchmark] Simulating worker restart mid-load to verify crash recovery...');
        await stopProcess(workerProc);
        workerProc = spawnProcess('Worker-2', 'src/worker.js', childEnv);
        metrics.workerRestarts += 1;
      }

      await sleep(300);
    }

    console.log('[Benchmark] All 300 orders submitted and marked READY. Waiting for dispatch & delivery drain...');

    // Wait up to remaining 120s window for orders to be dispatched and delivered
    const drainDeadline = benchmarkStartMs + BENCHMARK_WINDOW_MS - 3000;
    while (Date.now() < drainDeadline) {
      const remaining = await Order.countDocuments({
        status: { $in: ['READY', 'PICKED_UP'] },
      });
      if (remaining === 0) break;
      await sleep(1000);
    }

    // Stop simulation loops before running final persisted-state invariants
    keepRunningHeartbeats = false;
    keepPollingOffers = false;
    keepMonitoringQueue = false;
    await Promise.allSettled([heartbeatLoop, riderOfferLoop, queueMonitorLoop]);

    // Give any in-flight HTTP/worker transactions 1.5s to settle
    await sleep(1500);

    // Stop API and worker processes cleanly before inspecting final DB state
    await stopProcess(workerProc);
    await stopProcess(apiProc);

    const totalDurationSec = Number(((Date.now() - benchmarkStartMs) / 1000).toFixed(2));

    // === PERSISTED MONGODB & QUEUE METRICS ===
    const [
      totalOrdersDb,
      assignedOrdersDb,
      unassignedOrdersDb,
      deliveredOrdersDb,
      offersCreatedDb,
      offersAcceptedDb,
      offersExpiredDb,
      offersPendingDb,
      queueCounts,
    ] = await Promise.all([
      Order.countDocuments({}),
      Order.countDocuments({ assignedRiderId: { $ne: null } }),
      Order.countDocuments({ assignedRiderId: null }),
      Order.countDocuments({ status: 'DELIVERED' }),
      Offer.countDocuments({}),
      Offer.countDocuments({ status: 'ACCEPTED' }),
      Offer.countDocuments({ status: 'EXPIRED' }),
      Offer.countDocuments({ status: 'PENDING' }),
      dispatchQueue.getJobCounts('waiting', 'active', 'delayed', 'completed', 'failed'),
    ]);

    // === TASK 4: VERIFY DISPATCH INVARIANTS AGAINST PERSISTED MONGODB ===
    const multiAcceptedOffers = await Offer.aggregate([
      { $match: { status: 'ACCEPTED' } },
      { $group: { _id: '$orderId', count: { $sum: 1 } } },
      { $match: { count: { $gt: 1 } } },
    ]);

    const multiPendingOffers = await Offer.aggregate([
      { $match: { status: 'PENDING' } },
      { $group: { _id: '$orderId', count: { $sum: 1 } } },
      { $match: { count: { $gt: 1 } } },
    ]);

    const riderCapacityViolations = await User.countDocuments({
      role: 'rider',
      $or: [
        { activeOrderCount: { $lt: 0 } },
        { reservedOrderCount: { $lt: 0 } },
        { $expr: { $gt: ['$activeOrderCount', '$riderCapacity'] } },
        {
          $expr: {
            $gt: [{ $add: ['$activeOrderCount', '$reservedOrderCount'] }, '$riderCapacity'],
          },
        },
      ],
    });

    const deliveredUnarchivedCapacity = await Order.countDocuments({
      status: 'DELIVERED',
      assignedRiderId: { $ne: null },
      capacityReleased: false,
    });

    const cancelledWithOffers = await Order.aggregate([
      { $match: { status: 'CANCELLED' } },
      {
        $lookup: {
          from: 'offers',
          localField: 'id',
          foreignField: 'orderId',
          as: 'offers',
        },
      },
      { $match: { 'offers.status': 'PENDING' } },
    ]);

    const stalePendingExpiredOffers = await Offer.countDocuments({
      status: 'PENDING',
      expiresAt: { $lt: new Date(Date.now() - 5000) },
    });

    const assignedToOfflineRiders = await Order.countDocuments({
      assignedRiderId: { $nin: [null, ...Array.from(onlineRiderIds)] },
    });

    const readyUnassignedWithoutOutboxOrOffer = await Order.aggregate([
      { $match: { status: 'READY', assignedRiderId: null } },
      {
        $lookup: {
          from: 'offers',
          let: { oid: '$id' },
          pipeline: [
            { $match: { $expr: { $and: [{ $eq: ['$orderId', '$$oid'] }, { $eq: ['$status', 'PENDING'] }] } } },
          ],
          as: 'pendingOffers',
        },
      },
      { $match: { pendingOffers: { $size: 0 } } },
    ]);

    const invariants = {
      noOrderMultipleAcceptedOffers: multiAcceptedOffers.length === 0,
      noOrderMultiplePendingOffers: multiPendingOffers.length === 0,
      zeroDoubleAssignments: multiAcceptedOffers.length === 0,
      riderCapacityNeverExceeded: riderCapacityViolations === 0,
      noDeliveredOrderRetainsCapacity: deliveredUnarchivedCapacity === 0,
      noCancelledOrderHasPendingOffer: cancelledWithOffers.length === 0,
      noExpiredOfferStuckPending: stalePendingExpiredOffers === 0,
      noOfflineRiderAssigned: assignedToOfflineRiders === 0,
      noReadyOrderLostAfterWorkerRestart: readyUnassignedWithoutOutboxOrOffer.length === 0,
    };

    const report = {
      actors: {
        riders: NUM_RIDERS,
        restaurants: NUM_RESTAURANTS,
        customers: NUM_CUSTOMERS,
        riderCapacity: RIDER_CAPACITY,
      },
      durationSeconds: totalDurationSec,
      withinTwoMinuteWindow: totalDurationSec <= 120,
      orders: {
        submitted: metrics.ordersSubmitted,
        persisted: totalOrdersDb,
        ready: metrics.ordersReady,
        assigned: assignedOrdersDb,
        unassigned: unassignedOrdersDb,
        delivered: deliveredOrdersDb,
        throughputPerSecond: Number((totalOrdersDb / totalDurationSec).toFixed(2)),
      },
      offers: {
        created: offersCreatedDb,
        accepted: offersAcceptedDb,
        expired: offersExpiredDb,
        pending: offersPendingDb,
      },
      latencyMs: {
        dispatchP50: percentile(dispatchLatencies, 50),
        dispatchP95: percentile(dispatchLatencies, 95),
        dispatchP99: percentile(dispatchLatencies, 99),
        apiP50: percentile(apiLatencies, 50),
        apiP95: percentile(apiLatencies, 95),
        apiP99: percentile(apiLatencies, 99),
      },
      queue: {
        maxDepth: metrics.maxQueueDepth,
        finalCounts: queueCounts,
        workerRestarts: metrics.workerRestarts,
      },
      invariants: {
        doubleAssignmentCount: multiAcceptedOffers.length,
        riderCapacityViolations,
        ...invariants,
      },
    };

    console.log('\n=== BENCHMARK REPORT ===');
    console.log(JSON.stringify(report, null, 2));

    const allInvariantsPassed = Object.values(invariants).every(Boolean);
    if (!allInvariantsPassed || !report.withinTwoMinuteWindow) {
      throw new Error(`Benchmark invariant or window check failed: ${JSON.stringify(invariants)}`);
    }

    console.log('\n[PASS] All dispatch invariants verified with 0 double assignments and 0 capacity violations.');
  } finally {
    keepRunningHeartbeats = false;
    keepPollingOffers = false;
    keepMonitoringQueue = false;
    await stopProcess(workerProc).catch(() => {});
    await stopProcess(apiProc).catch(() => {});
    await dispatchQueue.close().catch(() => {});
    await redis.quit().catch(() => {});
    await mongoose.disconnect().catch(() => {});
  }
}

runBenchmark().catch((err) => {
  console.error('[Benchmark] FAILED:', err);
  process.exit(1);
});
