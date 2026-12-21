const { connectDB, disconnectDB } = require('./config/db');
const { connectRedis, disconnectRedis } = require('./config/redis');
const { createDispatchWorker } = require('./modules/dispatch/dispatch.worker');
const { startOutboxPoller } = require('./modules/dispatch/outboxProcessor');
const { closeDispatchQueue } = require('./modules/dispatch/dispatch.queue');

let workerHandle;
let outboxPoller;

async function startWorker() {
  await connectDB();
  console.log('[Worker] MongoDB connected');

  await connectRedis();
  console.log('[Worker] Redis connected');

  workerHandle = createDispatchWorker({ concurrency: 5 });
  outboxPoller = startOutboxPoller();

  console.log('[Worker] Tomato Live worker started and listening on queue: order-dispatch');
}

async function shutdown(signal) {
  console.log(`[Worker] Received ${signal}, shutting down gracefully...`);
  try {
    if (outboxPoller) {
      outboxPoller.stop();
      console.log('[Worker] Outbox poller stopped');
    }
    if (workerHandle) {
      await workerHandle.close();
      console.log('[Worker] BullMQ worker closed');
    }
    await closeDispatchQueue();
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
