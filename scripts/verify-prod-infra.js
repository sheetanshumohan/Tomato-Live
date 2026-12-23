/* eslint-disable no-console */
const crypto = require('crypto');
const mongoose = require('mongoose');
const Redis = require('ioredis');
const { Queue, Worker } = require('bullmq');
const env = require('../src/config/env');

async function verifyMongoTransactions() {
  await mongoose.connect(env.MONGO_URI, { serverSelectionTimeoutMS: 10_000 });
  const coll = mongoose.connection.db.collection('_infra_smoke_test');
  const docId = `smoke-${crypto.randomUUID()}`;

  // 1. Commit test
  const commitSession = await mongoose.startSession();
  try {
    await commitSession.withTransaction(async () => {
      await coll.insertOne({ _id: docId, state: 'committed' }, { session: commitSession });
    });
  } finally {
    await commitSession.endSession();
  }

  const committedDoc = await coll.findOne({ _id: docId });
  if (!committedDoc || committedDoc.state !== 'committed') {
    throw new Error('MongoDB transaction commit verification failed');
  }

  // 2. Rollback test
  const rollbackId = `smoke-rb-${crypto.randomUUID()}`;
  const rbSession = await mongoose.startSession();
  try {
    await rbSession.withTransaction(async () => {
      await coll.insertOne({ _id: rollbackId, state: 'should_rollback' }, { session: rbSession });
      throw new Error('INTENTIONAL_SMOKE_ROLLBACK');
    });
  } catch (err) {
    if (err.message !== 'INTENTIONAL_SMOKE_ROLLBACK') throw err;
  } finally {
    await rbSession.endSession();
  }

  const rolledBackDoc = await coll.findOne({ _id: rollbackId });
  if (rolledBackDoc) {
    throw new Error('MongoDB transaction rollback verification failed');
  }

  await coll.deleteMany({ _id: { $in: [docId, rollbackId] } });
  console.log('[SmokeTest] MongoDB replica-set transaction commit + rollback: PASS');
}

async function verifyRedisAndBullMQ() {
  const redis = new Redis(env.REDIS_URL, { maxRetriesPerRequest: null });
  const sub = new Redis(env.REDIS_URL, { maxRetriesPerRequest: null });
  const queueName = `smoke-queue-${crypto.randomBytes(4).toString('hex')}`;
  const queue = new Queue(queueName, { connection: redis });
  const workerConn = new Redis(env.REDIS_URL, { maxRetriesPerRequest: null });
  let worker = null;

  try {
    // 1. PING
    const pong = await redis.ping();
    if (pong !== 'PONG') throw new Error(`Unexpected PING response: ${pong}`);

    // 2. GEOADD + GEOSEARCH
    const geoKey = `smoke:geo:${crypto.randomUUID()}`;
    await redis.geoadd(geoKey, 78.0081, 27.1767, 'smoke-rider-1');
    const nearby = await redis.geosearch(geoKey, 'FROMLONLAT', 78.0081, 27.1767, 'BYRADIUS', 5, 'km');
    await redis.del(geoKey);
    if (!nearby.includes('smoke-rider-1')) {
      throw new Error('Redis GEOADD/GEOSEARCH verification failed');
    }

    // 3. Pub/Sub
    const channel = `smoke:pubsub:${crypto.randomUUID()}`;
    const received = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Redis Pub/Sub timeout')), 5000);
      sub.on('message', (ch, msg) => {
        if (ch === channel) {
          clearTimeout(timer);
          resolve(msg);
        }
      });
      sub.subscribe(channel).then(() => redis.publish(channel, 'ok')).catch(reject);
    });
    if (received !== 'ok') throw new Error('Redis Pub/Sub verification failed');

    // 4. BullMQ delayed job processing
    const processed = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('BullMQ delayed job timeout')), 10_000);
      worker = new Worker(
        queueName,
        async (job) => {
          clearTimeout(timer);
          resolve(job.data);
          return { ok: true };
        },
        { connection: workerConn }
      );
      queue.add('smoke-delayed', { hello: 'world' }, { delay: 250 }).catch(reject);
    });
    if (processed?.hello !== 'world') throw new Error('BullMQ delayed job verification failed');

    console.log('[SmokeTest] Redis PING, GEOADD/GEOSEARCH, Pub/Sub & BullMQ delayed job: PASS');
  } finally {
    if (worker) await worker.close().catch(() => {});
    await workerConn.quit().catch(() => {});
    await queue.obliterate({ force: true }).catch(() => {});
    await queue.close().catch(() => {});
    await sub.quit().catch(() => {});
    await redis.quit().catch(() => {});
  }
}

(async () => {
  try {
    await verifyMongoTransactions();
    await verifyRedisAndBullMQ();
    console.log('[SmokeTest] All production infrastructure checks passed.');
  } finally {
    await mongoose.disconnect().catch(() => {});
  }
})().catch((err) => {
  console.error('[SmokeTest] FAILED:', err);
  process.exit(1);
});
