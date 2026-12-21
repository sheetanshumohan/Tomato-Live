const { Worker } = require('bullmq');
const { connectDB, disconnectDB } = require('./config/db');
const { connectRedis, disconnectRedis, createRedisClient } = require('./config/redis');

let workerConnection;
let dispatchWorker;

async function startWorker() {
  await connectDB();
  console.log('[Worker] MongoDB connected');

  await connectRedis();
  console.log('[Worker] Redis connected');

  workerConnection = createRedisClient();

  // BullMQ worker skeleton for Phase 1; dispatch logic will be added in Phase 2+
  dispatchWorker = new Worker(
    'order-dispatch',
    async (job) => {
      console.log(`[Worker] Received job ${job.id} (${job.name}) - dispatch not yet enabled`);
      return { acknowledged: true };
    },
    {
      connection: workerConnection,
      concurrency: 5,
    }
  );

  dispatchWorker.on('failed', (job, err) => {
    console.error(`[Worker] Job ${job?.id} failed:`, err.message);
  });

  console.log('[Worker] Tomato Live worker started and listening on queue: order-dispatch');
}

async function shutdown(signal) {
  console.log(`[Worker] Received ${signal}, shutting down gracefully...`);
  try {
    if (dispatchWorker) {
      await dispatchWorker.close();
      console.log('[Worker] BullMQ worker closed');
    }
    if (workerConnection) {
      await workerConnection.quit();
    }
    await disconnectDB();
    console.log('[Worker] MongoDB disconnected');
    await disconnectRedis();
    console.log('[Worker] Redis disconnected');
    process.exit(0);
  } catch (err) {
    console.error('[Worker] Error during shutdown:', err);
    process.exit(1);
  }
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

startWorker().catch((err) => {
  console.error('[Worker] Failed to start worker:', err);
  process.exit(1);
});
