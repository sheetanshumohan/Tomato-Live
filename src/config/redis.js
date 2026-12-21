const Redis = require('ioredis');
const env = require('./env');

let redisClient = null;

function createRedisClient(options = {}) {
  const client = new Redis(env.REDIS_URL, {
    maxRetriesPerRequest: null, // Required for BullMQ compatibility
    enableReadyCheck: true,
    retryStrategy(times) {
      return Math.min(times * 100, 3000);
    },
    ...options,
  });

  client.on('error', (err) => {
    if (env.NODE_ENV !== 'test') {
      console.error('[Redis] Error:', err.message);
    }
  });

  return client;
}

function getRedisClient() {
  if (!redisClient) {
    redisClient = createRedisClient();
  }
  return redisClient;
}

async function connectRedis() {
  const client = getRedisClient();
  if (client.status === 'ready') {
    return client;
  }
  if (client.status === 'wait') {
    await client.connect();
  }
  await client.ping();
  return client;
}

async function disconnectRedis() {
  if (redisClient) {
    await redisClient.quit();
    redisClient = null;
  }
}

async function getRedisStatus() {
  try {
    const client = getRedisClient();
    const pong = await client.ping();
    return pong === 'PONG' ? 'connected' : 'degraded';
  } catch {
    return 'disconnected';
  }
}

module.exports = {
  createRedisClient,
  getRedisClient,
  connectRedis,
  disconnectRedis,
  getRedisStatus,
};
