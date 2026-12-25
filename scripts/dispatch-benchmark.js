/* eslint-disable no-console */
const crypto = require('crypto');
const { spawn, execFileSync } = require('child_process');
const mongoose = require('mongoose');
const Redis = require('ioredis');
const { Queue } = require('bullmq');

const { Order } = require('../src/models/Order');
const { Offer } = require('../src/models/Offer');
const { User } = require('../src/models/User');
const { OutboxEvent } = require('../src/models/OutboxEvent');

const BENCHMARK_PORT = Number(process.env.BENCHMARK_PORT || 3199);
const DEFAULT_BENCHMARK_MONGO_URI =
  'mongodb://127.0.0.1:27018/tomato_live_benchmark?replicaSet=rs0';
const DEFAULT_BENCHMARK_REDIS_URL = 'redis://127.0.0.1:6379/1';
const REQUIRED_BENCHMARK_DB = 'tomato_live_benchmark';
const REQUIRED_REDIS_DB = '1';
const LOOPBACK_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]']);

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

const REDIS_BENCHMARK_PATTERNS = [
  'riders:geo',
  'rider:heartbeat:*',
  'rider:offers:*',
  'order:tracking:*',
  'sse:ticket:*',
  'bull:order-dispatch:*',
];

function sanitizeUri(rawUri) {
  try {
    const parsed = new URL(rawUri);
    if (parsed.username) parsed.username = '***';
    if (parsed.password) parsed.password = '***';
    return parsed.toString();
  } catch {
    return '[invalid-uri]';
  }
}

const DEFAULT_MONGO_PORT = 27017;

function parseMongoEndpoint(entry, fallbackPort = DEFAULT_MONGO_PORT) {
  if (!entry) return null;
  if (typeof entry === 'object' && entry.host) {
    const host = normalizeHostName(entry.host);
    const port = Number(entry.port || fallbackPort);
    if (!host || !Number.isInteger(port) || port <= 0 || port > 65535) return null;
    return { host, port, endpoint: `${host}:${port}` };
  }

  const trimmed = String(entry).trim().toLowerCase();
  if (!trimmed) return null;

  let host = '';
  let port = fallbackPort;

  if (trimmed.startsWith('[')) {
    const endBracket = trimmed.indexOf(']');
    if (endBracket === -1) return null;
    host = trimmed.slice(0, endBracket + 1);
    const rest = trimmed.slice(endBracket + 1);
    if (rest.startsWith(':')) {
      port = Number(rest.slice(1));
    }
  } else {
    const colonCount = (trimmed.match(/:/g) || []).length;
    if (colonCount > 1) {
      // Bare IPv6 address without brackets (e.g. ::1)
      host = `[${trimmed}]`;
    } else if (colonCount === 1) {
      const [h, p] = trimmed.split(':');
      host = h;
      port = p ? Number(p) : fallbackPort;
    } else {
      host = trimmed;
    }
  }

  if (!host || !Number.isInteger(port) || port <= 0 || port > 65535) return null;
  return { host, port, endpoint: `${host}:${port}` };
}

function extractEndpointsFromMongoUri(rawUri) {
  // Node's WHATWG URL rejects comma-separated replica-set hosts in the authority,
  // so parse the authority manually and use URL on a single-host form for protocol/pathname.
  const schemeMatch = rawUri.match(/^(mongodb(?:\+srv)?):\/\/([^/?#]+)(\/[^?#]*)?(\?[^#]*)?$/i);
  if (!schemeMatch) {
    throw new Error('Invalid MongoDB URI');
  }

  const [, scheme, authority, pathname = '', search = ''] = schemeMatch;
  const hostPortList = authority.includes('@')
    ? authority.split('@').slice(1).join('@')
    : authority;

  const endpoints = hostPortList
    .split(',')
    .map((entry) => parseMongoEndpoint(entry, DEFAULT_MONGO_PORT))
    .filter(Boolean);

  const parsed = new URL(`${scheme}://placeholder.local${pathname}${search}`);
  return { parsed, endpoints };
}

/**
 * Validates that benchmark MongoDB & Redis targets are isolated, non-production,
 * and explicitly authorized for destructive reset before any connection or cleanup runs.
 */
function validateBenchmarkTargets(env = process.env) {
  if (env.NODE_ENV === 'production') {
    throw new Error('SAFETY BLOCK: Refusing to run benchmark when NODE_ENV=production');
  }

  if (env.BENCHMARK_ALLOW_DESTRUCTIVE_RESET !== 'true') {
    throw new Error(
      'SAFETY BLOCK: BENCHMARK_ALLOW_DESTRUCTIVE_RESET=true is required before resetting benchmark data'
    );
  }

  const allowRemote = env.BENCHMARK_ALLOW_REMOTE === 'true';
  const mongoUri = env.BENCHMARK_MONGO_URI || DEFAULT_BENCHMARK_MONGO_URI;
  const redisUrl = env.BENCHMARK_REDIS_URL || DEFAULT_BENCHMARK_REDIS_URL;

  // 1. Validate MongoDB target
  let mongoParsed;
  let mongoEndpoints;
  try {
    ({ parsed: mongoParsed, endpoints: mongoEndpoints } = extractEndpointsFromMongoUri(mongoUri));
  } catch {
    throw new Error('SAFETY BLOCK: Invalid BENCHMARK_MONGO_URI');
  }

  if (mongoParsed.protocol === 'mongodb+srv:') {
    throw new Error(
      'SAFETY BLOCK: mongodb+srv:// targets are rejected for destructive benchmark cleanup because static topology endpoints cannot be verified'
    );
  }

  if (mongoParsed.protocol !== 'mongodb:') {
    throw new Error(`SAFETY BLOCK: Unsupported MongoDB protocol in ${sanitizeUri(mongoUri)}`);
  }

  const mongoDbName = mongoParsed.pathname.replace(/^\//, '');
  if (mongoDbName !== REQUIRED_BENCHMARK_DB) {
    throw new Error(
      `SAFETY BLOCK: BENCHMARK_MONGO_URI database must be "${REQUIRED_BENCHMARK_DB}", got "${mongoDbName || '(none)'}"`
    );
  }

  if (mongoEndpoints.length === 0) {
    throw new Error('SAFETY BLOCK: BENCHMARK_MONGO_URI must specify at least one valid host[:port]');
  }

  if (!allowRemote && mongoEndpoints.some((e) => !LOOPBACK_HOSTS.has(e.host))) {
    throw new Error(
      `SAFETY BLOCK: BENCHMARK_MONGO_URI must target loopback host (localhost, 127.0.0.1, ::1), got ${mongoEndpoints.map((e) => e.endpoint).join(',')}`
    );
  }

  // 2. Validate Redis target (dedicated benchmark DB 1; never DB 0 or production)
  let redisParsed;
  try {
    redisParsed = new URL(redisUrl);
  } catch {
    throw new Error('SAFETY BLOCK: Invalid BENCHMARK_REDIS_URL');
  }

  if (!['redis:', 'rediss:'].includes(redisParsed.protocol)) {
    throw new Error(`SAFETY BLOCK: Unsupported Redis protocol in ${sanitizeUri(redisUrl)}`);
  }

  const redisDb = redisParsed.pathname.replace(/^\//, '');
  if (redisDb !== REQUIRED_REDIS_DB) {
    throw new Error(
      `SAFETY BLOCK: BENCHMARK_REDIS_URL must select dedicated benchmark DB ${REQUIRED_REDIS_DB}, got "${redisDb || '0'}"`
    );
  }

  const redisHost = redisParsed.hostname.toLowerCase();
  if (!allowRemote && !LOOPBACK_HOSTS.has(redisHost)) {
    throw new Error(
      `SAFETY BLOCK: BENCHMARK_REDIS_URL must target loopback host (localhost, 127.0.0.1, ::1), got "${redisHost}"`
    );
  }

  return {
    mongoUri,
    redisUrl,
    mongoEndpoints,
    mongoHosts: mongoEndpoints.map((e) => e.host),
    redisHost,
    redisPort: Number(redisParsed.port || 6379),
    allowRemote,
    safeMongoUri: sanitizeUri(mongoUri),
    safeRedisUrl: sanitizeUri(redisUrl),
  };
}

function normalizeHostName(host) {
  if (!host || typeof host !== 'string') return '';
  const trimmed = host.trim().toLowerCase();
  if (trimmed.startsWith('[')) {
    const end = trimmed.indexOf(']');
    return end !== -1 ? trimmed.slice(0, end + 1) : trimmed;
  }
  const colonCount = (trimmed.match(/:/g) || []).length;
  if (colonCount > 1) return `[${trimmed}]`;
  return trimmed.split(':')[0];
}

function extractConnectedMongoEndpoints(db) {
  const endpointMap = new Map();
  const client = db?.client;

  const servers = client?.topology?.description?.servers;
  if (servers && typeof servers.keys === 'function') {
    for (const addr of servers.keys()) {
      const parsed = parseMongoEndpoint(addr, DEFAULT_MONGO_PORT);
      if (parsed) endpointMap.set(parsed.endpoint, parsed);
    }
  }

  const optionHosts = client?.options?.hosts || client?.s?.options?.hosts;
  if (Array.isArray(optionHosts)) {
    for (const entry of optionHosts) {
      const parsed = parseMongoEndpoint(entry, DEFAULT_MONGO_PORT);
      if (parsed) endpointMap.set(parsed.endpoint, parsed);
    }
  }

  if (endpointMap.size === 0 && typeof client?.s?.url === 'string') {
    try {
      const { endpoints } = extractEndpointsFromMongoUri(client.s.url);
      for (const parsed of endpoints) endpointMap.set(parsed.endpoint, parsed);
    } catch {
      // ignore unparseable url
    }
  }

  return Array.from(endpointMap.values());
}

/**
 * Independently verifies that the live MongoDB `db` handle and ioredis `redis` handle
 * actually point to the validated benchmark database, Redis DB 1, and expected exact host:port endpoints.
 */
function verifyConnectedBenchmarkHandles({ db, redis, expected }) {
  // 1. Verify actual MongoDB database name & exact connected host:port endpoints
  if (!db || db.databaseName !== REQUIRED_BENCHMARK_DB) {
    throw new Error(
      `SAFETY BLOCK: Connected MongoDB databaseName must be "${REQUIRED_BENCHMARK_DB}", got "${db?.databaseName || '(none)'}"`
    );
  }

  const connectedMongoEndpoints = extractConnectedMongoEndpoints(db);
  if (connectedMongoEndpoints.length === 0) {
    throw new Error('SAFETY BLOCK: Unable to verify connected MongoDB endpoint(s) from db.client');
  }

  const expectedEndpointSet = new Set(expected.mongoEndpoints.map((e) => e.endpoint));
  for (const ep of connectedMongoEndpoints) {
    if (!expected.allowRemote && !LOOPBACK_HOSTS.has(ep.host)) {
      throw new Error(`SAFETY BLOCK: Connected MongoDB host "${ep.host}" is not a loopback host`);
    }
    if (!expectedEndpointSet.has(ep.endpoint)) {
      throw new Error(
        `SAFETY BLOCK: Connected MongoDB endpoint "${ep.endpoint}" does not match validated BENCHMARK_MONGO_URI endpoint(s) (${Array.from(expectedEndpointSet).join(',')})`
      );
    }
  }

  // 2. Verify actual ioredis DB index, host, and port
  const actualRedisDb = Number(redis?.condition?.select ?? redis?.options?.db ?? 0);
  if (actualRedisDb !== Number(REQUIRED_REDIS_DB)) {
    throw new Error(
      `SAFETY BLOCK: Connected Redis DB index must be ${REQUIRED_REDIS_DB}, got ${actualRedisDb}`
    );
  }

  const actualRedisHost = normalizeHostName(redis?.options?.host);
  if (!actualRedisHost) {
    throw new Error('SAFETY BLOCK: Unable to verify connected Redis host from redis.options');
  }
  if (!expected.allowRemote && !LOOPBACK_HOSTS.has(actualRedisHost)) {
    throw new Error(`SAFETY BLOCK: Connected Redis host "${actualRedisHost}" is not a loopback host`);
  }
  if (actualRedisHost !== normalizeHostName(expected.redisHost)) {
    throw new Error(
      `SAFETY BLOCK: Connected Redis host "${actualRedisHost}" does not match validated BENCHMARK_REDIS_URL host "${expected.redisHost}"`
    );
  }

  const actualRedisPort = Number(redis?.options?.port ?? 6379);
  if (actualRedisPort !== expected.redisPort) {
    throw new Error(
      `SAFETY BLOCK: Connected Redis port ${actualRedisPort} does not match validated BENCHMARK_REDIS_URL port ${expected.redisPort}`
    );
  }
}

/**
 * Safely resets only validated benchmark MongoDB database and targeted Tomato Live Redis keys.
 */
async function cleanupBenchmarkData({ db, redis, env = process.env }) {
  const expected = validateBenchmarkTargets(env);
  verifyConnectedBenchmarkHandles({ db, redis, expected });

  await db.dropDatabase();

  let deletedKeys = 0;
  for (const pattern of REDIS_BENCHMARK_PATTERNS) {
    if (!pattern.includes('*')) {
      deletedKeys += await redis.del(pattern);
      continue;
    }

    let cursor = '0';
    do {
      const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 500);
      cursor = nextCursor;
      if (keys.length > 0) {
        deletedKeys += await redis.del(...keys);
      }
    } while (cursor !== '0');
  }

  return { deletedKeys };
}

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
  if (!proc || !proc.child || proc.child.killed || proc.child.exitCode !== null) return;
  proc.child.kill('SIGINT');
  const exited = await Promise.race([
    new Promise((resolve) => proc.child.once('exit', () => resolve(true))),
    sleep(5000).then(() => false),
  ]);
  if (!exited) {
    forceKillProcess(proc);
  }
}

function forceKillProcess(proc) {
  if (!proc || !proc.child || !proc.child.pid || proc.child.exitCode !== null) return;
  const pid = proc.child.pid;
  if (process.platform === 'win32') {
    try {
      execFileSync('taskkill', ['/PID', String(pid), '/T', '/F'], { stdio: 'ignore' });
    } catch {
      proc.child.kill('SIGKILL');
    }
  } else {
    process.kill(pid, 'SIGKILL');
  }
}

async function runForcedCrashRecoveryScenario({ childEnv, dispatchQueue, redis, env = process.env }) {
  console.log('\n=== True Forced Worker Crash Recovery Scenario ===');

  await cleanupBenchmarkData({ db: mongoose.connection.db, redis, env });
  await Promise.all([
    User.syncIndexes(),
    Order.syncIndexes(),
    Offer.syncIndexes(),
    OutboxEvent.syncIndexes(),
  ]);

  let apiProc = null;
  let worker1Proc = null;
  let worker2Proc = null;

  try {
    apiProc = spawnProcess('CrashAPI', 'src/server.js', childEnv);
    worker1Proc = spawnProcess('CrashWorker-1', 'src/worker.js', {
      ...childEnv,
      BENCHMARK_CRASH_DELAY_MS: '6000',
    });

    await waitForHealth();

    const seedRes = await apiRequest('/api/eval/actors', {
      method: 'POST',
      body: {
        riders: 1,
        restaurants: 1,
        customers: 1,
        near: CITY_CENTER,
        rider_capacity: RIDER_CAPACITY,
      },
    });
    if (!seedRes.ok) {
      throw new Error(`Crash scenario seed failed: ${seedRes.status}`);
    }

    const rider = seedRes.json.riders[0];
    const restaurant = seedRes.json.restaurants[0];
    const customer = seedRes.json.customers[0];

    const locRes = await apiRequest(`/api/riders/${rider.id}/location`, {
      method: 'POST',
      token: rider.token,
      body: { lat: CITY_CENTER.lat, lng: CITY_CENTER.lng },
    });
    if (!locRes.ok) {
      throw new Error(`Crash scenario rider location failed: ${locRes.status}`);
    }

    const orderRes = await apiRequest('/api/orders', {
      method: 'POST',
      token: customer.token,
      headers: { 'Idempotency-Key': `crash-test-${crypto.randomUUID()}` },
      body: {
        restaurantId: restaurant.id,
        items: [{ name: 'Crash Recovery Meal', quantity: 1, price: 250 }],
        deliveryLocation: { lat: CITY_CENTER.lat + 0.002, lng: CITY_CENTER.lng + 0.002 },
      },
    });
    if (!orderRes.ok) {
      throw new Error(`Crash scenario order creation failed: ${orderRes.status}`);
    }

    const orderId = orderRes.json.id;
    const total = orderRes.json.total;

    const webhookBody = JSON.stringify({
      id: `evt-crash-${crypto.randomUUID()}`,
      type: 'payment.succeeded',
      data: { order_id: orderId, amount: total },
    });
    const payRes = await apiRequest('/api/payments/webhook', {
      method: 'POST',
      headers: { 'X-Signature': signWebhook(webhookBody, Math.floor(Date.now() / 1000)) },
      body: webhookBody,
    });
    if (!payRes.ok) {
      throw new Error(`Crash scenario payment failed: ${payRes.status}`);
    }

    await apiRequest(`/api/orders/${orderId}/status`, {
      method: 'POST',
      token: restaurant.token,
      body: { status: 'ACCEPTED' },
    });
    const readyRes = await apiRequest(`/api/orders/${orderId}/status`, {
      method: 'POST',
      token: restaurant.token,
      body: { status: 'READY' },
    });
    if (!readyRes.ok) {
      throw new Error(`Crash scenario READY transition failed: ${readyRes.status}`);
    }

    let claimedJobId = null;
    const claimDeadline = Date.now() + 10_000;
    while (Date.now() < claimDeadline) {
      const activeJobs = await dispatchQueue.getJobs(['active']);
      const targetJob = activeJobs.find(
        (j) => j && j.name === 'dispatch-order' && j.data?.orderId === orderId
      );
      if (targetJob) {
        claimedJobId = targetJob.id;
        break;
      }
      await sleep(100);
    }

    if (!claimedJobId) {
      throw new Error('CrashWorker-1 never claimed dispatch-order job in ACTIVE state');
    }

    console.log(
      `[CrashTest] Confirmed job ${claimedJobId} is ACTIVE on Worker 1 (PID ${worker1Proc.child.pid}). Force-killing Worker 1...`
    );
    forceKillProcess(worker1Proc);
    await new Promise((resolve) => {
      if (worker1Proc.child.exitCode !== null) return resolve();
      worker1Proc.child.once('exit', resolve);
      setTimeout(resolve, 2000);
    });

    const offersBeforeRecovery = await Offer.countDocuments({ orderId });
    if (offersBeforeRecovery !== 0) {
      throw new Error(`Expected 0 offers before Worker 2 recovery, found ${offersBeforeRecovery}`);
    }

    const recoveryStartMs = Date.now();
    worker2Proc = spawnProcess('CrashWorker-2', 'src/worker.js', {
      ...childEnv,
      BENCHMARK_CRASH_DELAY_MS: '0',
    });

    let recoveredOffer = null;
    const recoveryDeadline = Date.now() + 35_000;
    while (Date.now() < recoveryDeadline) {
      recoveredOffer = await Offer.findOne({ orderId, status: { $in: ['PENDING', 'ACCEPTED'] } }).lean();
      if (recoveredOffer) break;
      await sleep(300);
    }

    if (!recoveredOffer) {
      throw new Error('Worker 2 failed to recover abandoned ACTIVE dispatch job within 35s');
    }

    const recoveryDurationMs = Date.now() - recoveryStartMs;
    const allOffers = await Offer.find({ orderId }).lean();
    const riderDoc = await User.findOne({ id: rider.id }).lean();

    const crashAssertions = {
      jobClaimedActiveBeforeKill: Boolean(claimedJobId),
      zeroOffersBeforeKill: offersBeforeRecovery === 0,
      exactlyOneValidOfferAfterRecovery:
        allOffers.length === 1 && ['PENDING', 'ACCEPTED'].includes(allOffers[0].status),
      riderReservedAndActiveConsistent:
        riderDoc.reservedOrderCount === 1 &&
        riderDoc.activeOrderCount === 0 &&
        riderDoc.reservedOrderCount + riderDoc.activeOrderCount <= riderDoc.riderCapacity,
      noDuplicateAssignment: allOffers.filter((o) => o.status === 'ACCEPTED').length <= 1,
    };

    const crashReport = {
      orderId,
      claimedJobId,
      recoveryDurationMs,
      recoveredOfferId: recoveredOffer.offerId,
      recoveredOfferStatus: recoveredOffer.status,
      riderReservedOrderCount: riderDoc.reservedOrderCount,
      riderActiveOrderCount: riderDoc.activeOrderCount,
      assertions: crashAssertions,
    };

    console.log('[CrashTest] Result:', JSON.stringify(crashReport, null, 2));
    if (!Object.values(crashAssertions).every(Boolean)) {
      throw new Error(`Forced crash recovery assertions failed: ${JSON.stringify(crashAssertions)}`);
    }

    return crashReport;
  } finally {
    await stopProcess(worker2Proc).catch(() => {});
    forceKillProcess(worker1Proc);
    await stopProcess(apiProc).catch(() => {});
  }
}

async function runBenchmark() {
  // Validate targets & explicit destructive permission BEFORE connecting or resetting anything
  const { mongoUri, redisUrl, safeMongoUri, safeRedisUrl } = validateBenchmarkTargets(process.env);

  const benchmarkStartMs = Date.now();
  const childEnv = {
    NODE_ENV: 'development',
    PORT: String(BENCHMARK_PORT),
    MONGO_URI: mongoUri,
    REDIS_URL: redisUrl,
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
  console.log(`Isolated MongoDB: ${safeMongoUri}`);
  console.log(`Isolated Redis:   ${safeRedisUrl} (dedicated benchmark DB 1)`);
  console.log(`API Port:         ${BENCHMARK_PORT}`);

  await mongoose.connect(mongoUri, { serverSelectionTimeoutMS: 10_000 });
  const redis = new Redis(redisUrl, { maxRetriesPerRequest: null });
  const dispatchQueue = new Queue('order-dispatch', { connection: redis });

  await cleanupBenchmarkData({ db: mongoose.connection.db, redis, env: process.env });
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
    peakRiderOccupancy: {
      maxActiveOrders: 0,
      maxReservedOrders: 0,
      maxTotalOccupied: 0,
    },
    peakPerRiderOccupancy: {
      maxActivePerRider: 0,
      maxReservedPerRider: 0,
      maxCombinedPerRider: 0,
      riderCapacityAtPeak: RIDER_CAPACITY,
      inExecutionCapacityViolationCount: 0,
    },
  };

  const readyTimestampByOrderId = new Map();
  const orderActorsMap = new Map();
  const heartbeatVerifiedRiderIds = new Set();

  let keepRunningHeartbeats = true;
  let keepPollingOffers = true;
  let keepMonitoringQueue = true;

  try {
    apiProc = spawnProcess('API', 'src/server.js', childEnv);
    workerProc = spawnProcess('Worker', 'src/worker.js', childEnv);

    await waitForHealth();
    console.log('[Benchmark] Independent API and Worker processes are healthy.');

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

    const riderStates = riders.map((r, idx) => ({
      ...r,
      lat: CITY_CENTER.lat + ((idx % 10) - 5) * 0.003,
      lng: CITY_CENTER.lng + (Math.floor(idx / 10) - 5) * 0.003,
    }));

    await Promise.all(
      riderStates.map(async (r) => {
        const res = await apiRequest(`/api/riders/${r.id}/location`, {
          method: 'POST',
          token: r.token,
          body: { lat: r.lat, lng: r.lng },
        });
        apiLatencies.push(res.elapsedMs);
        if (res.ok) {
          const hb = await redis.get(`rider:heartbeat:${r.id}`);
          if (hb) heartbeatVerifiedRiderIds.add(r.id);
        }
      })
    );
    console.log(
      `[Benchmark] Initialized ${heartbeatVerifiedRiderIds.size} online riders verified via Redis heartbeat.`
    );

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

    // Monitor BullMQ queue depth, fleet occupancy, and per-rider peak occupancy
    const queueMonitorLoop = (async () => {
      while (keepMonitoringQueue) {
        try {
          const [counts, occupancyAgg] = await Promise.all([
            dispatchQueue.getJobCounts('waiting', 'active', 'delayed', 'failed'),
            User.aggregate([
              { $match: { role: 'rider' } },
              {
                $group: {
                  _id: null,
                  totalActive: { $sum: '$activeOrderCount' },
                  totalReserved: { $sum: '$reservedOrderCount' },
                  maxActivePerRider: { $max: '$activeOrderCount' },
                  maxReservedPerRider: { $max: '$reservedOrderCount' },
                  maxCombinedPerRider: {
                    $max: { $add: ['$activeOrderCount', '$reservedOrderCount'] },
                  },
                  maxRiderCapacity: { $max: '$riderCapacity' },
                  violationCount: {
                    $sum: {
                      $cond: [
                        {
                          $gt: [
                            { $add: ['$activeOrderCount', '$reservedOrderCount'] },
                            '$riderCapacity',
                          ],
                        },
                        1,
                        0,
                      ],
                    },
                  },
                },
              },
            ]),
          ]);
          const depth = (counts.waiting || 0) + (counts.active || 0) + (counts.delayed || 0);
          if (depth > metrics.maxQueueDepth) {
            metrics.maxQueueDepth = depth;
          }
          if (occupancyAgg[0]) {
            const agg = occupancyAgg[0];
            const active = agg.totalActive || 0;
            const reserved = agg.totalReserved || 0;
            const total = active + reserved;
            if (active > metrics.peakRiderOccupancy.maxActiveOrders) {
              metrics.peakRiderOccupancy.maxActiveOrders = active;
            }
            if (reserved > metrics.peakRiderOccupancy.maxReservedOrders) {
              metrics.peakRiderOccupancy.maxReservedOrders = reserved;
            }
            if (total > metrics.peakRiderOccupancy.maxTotalOccupied) {
              metrics.peakRiderOccupancy.maxTotalOccupied = total;
            }

            if ((agg.maxActivePerRider || 0) > metrics.peakPerRiderOccupancy.maxActivePerRider) {
              metrics.peakPerRiderOccupancy.maxActivePerRider = agg.maxActivePerRider || 0;
            }
            if ((agg.maxReservedPerRider || 0) > metrics.peakPerRiderOccupancy.maxReservedPerRider) {
              metrics.peakPerRiderOccupancy.maxReservedPerRider = agg.maxReservedPerRider || 0;
            }
            if ((agg.maxCombinedPerRider || 0) > metrics.peakPerRiderOccupancy.maxCombinedPerRider) {
              metrics.peakPerRiderOccupancy.maxCombinedPerRider = agg.maxCombinedPerRider || 0;
              metrics.peakPerRiderOccupancy.riderCapacityAtPeak =
                agg.maxRiderCapacity || RIDER_CAPACITY;
            }
            metrics.peakPerRiderOccupancy.inExecutionCapacityViolationCount +=
              agg.violationCount || 0;
          }
        } catch {
          // ignore
        }
        await sleep(250);
      }
    })();

    const handledOrders = new Set();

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

            const acceptRes = await apiRequest(`/api/orders/${orderId}/status`, {
              method: 'POST',
              token: restaurant.token,
              body: { status: 'ACCEPTED' },
            });
            apiLatencies.push(acceptRes.elapsedMs);
            if (!acceptRes.ok) {
              throw new Error(`Accept failed: ${acceptRes.status} ${JSON.stringify(acceptRes.json)}`);
            }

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

      if (i === 150) {
        console.log('[Benchmark] Simulating graceful worker restart mid-load...');
        await stopProcess(workerProc);
        workerProc = spawnProcess('Worker-2', 'src/worker.js', childEnv);
        metrics.workerRestarts += 1;
      }

      await sleep(300);
    }

    console.log('[Benchmark] All 300 orders submitted and marked READY. Waiting for dispatch & delivery drain...');

    const drainDeadline = benchmarkStartMs + BENCHMARK_WINDOW_MS - 3000;
    while (Date.now() < drainDeadline) {
      const remaining = await Order.countDocuments({
        status: { $in: ['READY', 'PICKED_UP'] },
      });
      if (remaining === 0) break;
      await sleep(1000);
    }

    const heartbeatKeys = await redis.keys('rider:heartbeat:*');
    const activeHeartbeatRiderIds = new Set(
      heartbeatKeys.map((k) => k.replace('rider:heartbeat:', ''))
    );

    keepRunningHeartbeats = false;
    keepPollingOffers = false;
    keepMonitoringQueue = false;
    await Promise.allSettled([heartbeatLoop, riderOfferLoop, queueMonitorLoop]);

    await sleep(1500);

    await stopProcess(workerProc);
    await stopProcess(apiProc);

    const totalDurationSec = Number(((Date.now() - benchmarkStartMs) / 1000).toFixed(2));

    const [
      totalOrdersDb,
      assignedOrdersDocs,
      unassignedOrdersDb,
      deliveredOrdersDb,
      offersCreatedDb,
      acceptedOffersDocs,
      offersExpiredDb,
      offersPendingDb,
      queueCounts,
      activeQueueJobs,
    ] = await Promise.all([
      Order.countDocuments({}),
      Order.find({ assignedRiderId: { $ne: null } }).select('id assignedRiderId').lean(),
      Order.countDocuments({ assignedRiderId: null }),
      Order.countDocuments({ status: 'DELIVERED' }),
      Offer.countDocuments({}),
      Offer.find({ status: 'ACCEPTED' }).select('orderId riderId').lean(),
      Offer.countDocuments({ status: 'EXPIRED' }),
      Offer.countDocuments({ status: 'PENDING' }),
      dispatchQueue.getJobCounts('waiting', 'active', 'delayed', 'completed', 'failed'),
      dispatchQueue.getJobs(['waiting', 'active', 'delayed', 'prioritized']),
    ]);

    const assignedOrdersDb = assignedOrdersDocs.length;
    const offersAcceptedDb = acceptedOffersDocs.length;

    const acceptedOfferByOrderId = new Map();
    for (const off of acceptedOffersDocs) {
      acceptedOfferByOrderId.set(off.orderId, off.riderId);
    }
    let mismatchedAcceptedOfferCount = 0;
    for (const ord of assignedOrdersDocs) {
      const offerRiderId = acceptedOfferByOrderId.get(ord.id);
      if (!offerRiderId || offerRiderId !== ord.assignedRiderId) {
        mismatchedAcceptedOfferCount += 1;
      }
    }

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

    const assignedWithoutRedisHeartbeat = assignedOrdersDocs.filter(
      (ord) => !activeHeartbeatRiderIds.has(ord.assignedRiderId)
    ).length;

    const readyUnassignedOrders = await Order.find({
      status: 'READY',
      assignedRiderId: null,
    }).lean();

    const activeDispatchOrderIds = new Set(
      activeQueueJobs
        .filter((j) => j && j.name === 'dispatch-order' && j.data?.orderId)
        .map((j) => j.data.orderId)
    );

    let lostReadyOrders = 0;
    for (const ord of readyUnassignedOrders) {
      const hasPendingOffer = await Offer.exists({ orderId: ord.id, status: 'PENDING' });
      const hasPendingOutbox = await OutboxEvent.exists({
        eventType: 'ORDER_READY',
        aggregateId: ord.id,
        status: { $in: ['PENDING', 'PROCESSING'] },
      });
      const hasQueueJob = activeDispatchOrderIds.has(ord.id);
      if (!hasPendingOffer && !hasPendingOutbox && !hasQueueJob) {
        lostReadyOrders += 1;
      }
    }

    const perRiderCapacityNeverExceeded =
      metrics.peakPerRiderOccupancy.inExecutionCapacityViolationCount === 0 &&
      metrics.peakPerRiderOccupancy.maxCombinedPerRider <=
        metrics.peakPerRiderOccupancy.riderCapacityAtPeak;

    const invariants = {
      noOrderMultipleAcceptedOffers: multiAcceptedOffers.length === 0,
      noOrderMultiplePendingOffers: multiPendingOffers.length === 0,
      assignedRidersMatchAcceptedOffers: mismatchedAcceptedOfferCount === 0,
      assignedCountMatchesAcceptedOffers: assignedOrdersDb === offersAcceptedDb,
      zeroDoubleAssignments: multiAcceptedOffers.length === 0,
      riderCapacityNeverExceeded: riderCapacityViolations === 0,
      perRiderCapacityNeverExceededDuringExecution: perRiderCapacityNeverExceeded,
      noDeliveredOrderRetainsCapacity: deliveredUnarchivedCapacity === 0,
      noCancelledOrderHasPendingOffer: cancelledWithOffers.length === 0,
      noExpiredOfferStuckPending: stalePendingExpiredOffers === 0,
      allAssignedRidersHaveRedisHeartbeat: assignedWithoutRedisHeartbeat === 0,
      noReadyOrderLostAfterWorkerRestart: lostReadyOrders === 0,
    };

    const report = {
      actors: {
        riders: NUM_RIDERS,
        restaurants: NUM_RESTAURANTS,
        customers: NUM_CUSTOMERS,
        riderCapacity: RIDER_CAPACITY,
        totalFleetCapacity: NUM_RIDERS * RIDER_CAPACITY,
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
      peakFleetOccupancy: {
        ...metrics.peakRiderOccupancy,
        maxFleetCapacity: NUM_RIDERS * RIDER_CAPACITY,
      },
      peakPerRiderOccupancy: metrics.peakPerRiderOccupancy,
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
        mismatchedAcceptedOfferCount,
        riderCapacityViolations,
        inExecutionCapacityViolationCount:
          metrics.peakPerRiderOccupancy.inExecutionCapacityViolationCount,
        assignedWithoutRedisHeartbeat,
        lostReadyOrders,
        ...invariants,
      },
    };

    console.log('\n=== BENCHMARK REPORT ===');
    console.log(JSON.stringify(report, null, 2));

    const allInvariantsPassed = Object.values(invariants).every(Boolean);
    if (!allInvariantsPassed || !report.withinTwoMinuteWindow) {
      throw new Error(`Benchmark invariant or window check failed: ${JSON.stringify(invariants)}`);
    }

    await runForcedCrashRecoveryScenario({
      childEnv,
      dispatchQueue,
      redis,
      env: process.env,
    });

    console.log('\n[PASS] 300-order benchmark AND true forced worker crash recovery verified.');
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

if (require.main === module) {
  runBenchmark().catch((err) => {
    console.error('[Benchmark] FAILED:', err);
    process.exit(1);
  });
}

module.exports = {
  REQUIRED_BENCHMARK_DB,
  REQUIRED_REDIS_DB,
  REDIS_BENCHMARK_PATTERNS,
  sanitizeUri,
  validateBenchmarkTargets,
  cleanupBenchmarkData,
};
