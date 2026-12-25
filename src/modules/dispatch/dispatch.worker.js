const { Worker } = require('bullmq');
const env = require('../../config/env');
const { createRedisClient } = require('../../config/redis');
const { DISPATCH_QUEUE_NAME } = require('./dispatch.queue');
const dispatchService = require('./dispatch.service');

function createDispatchWorker(options = {}) {
  const connection = options.connection || createRedisClient();
  const concurrency = options.concurrency ?? 5;

  const worker = new Worker(
    DISPATCH_QUEUE_NAME,
    async (job) => {
      if (job.name === 'dispatch-order') {
        const crashTestDelayMs =
          env.NODE_ENV !== 'production' ? Number(process.env.BENCHMARK_CRASH_DELAY_MS || 0) : 0;
        if (crashTestDelayMs > 0) {
          await new Promise((resolve) => setTimeout(resolve, crashTestDelayMs));
        }

        return dispatchService.dispatchOrder(job.data.orderId, {
          jobId: job.id,
          offerExpiryMs: job.data.offerExpiryMs,
          searchRadiusKm: job.data.searchRadiusKm,
          retryDelayMs: job.data.retryDelayMs,
          maxRetryDelayMs: job.data.maxRetryDelayMs,
          retryCount: job.data.retryCount,
          expectedDispatchRound: job.data.expectedDispatchRound,
          expectedDispatchGeneration: job.data.expectedDispatchGeneration,
          expectedRetryCount: job.data.expectedRetryCount,
        });
      }

      if (job.name === 'expire-offer') {
        return dispatchService.expireOffer(job.data.offerId, {
          offerExpiryMs: job.data.offerExpiryMs,
          searchRadiusKm: job.data.searchRadiusKm,
          retryDelayMs: job.data.retryDelayMs,
          maxRetryDelayMs: job.data.maxRetryDelayMs,
          expectedExpiryGeneration: job.data.expectedExpiryGeneration,
        });
      }

      return { ignored: true, name: job.name };
    },
    {
      connection,
      concurrency,
      lockDuration: options.lockDuration ?? 15000,
      stalledInterval: options.stalledInterval ?? 10000,
    }
  );

  worker.on('failed', (job, err) => {
    if (env.NODE_ENV !== 'test') {
      console.error(`[DispatchWorker] Job ${job?.id} (${job?.name}) failed:`, err.message);
    }
  });

  return {
    worker,
    async close() {
      await worker.close();
      if (!options.connection) {
        await connection.quit();
      }
    },
  };
}

module.exports = {
  createDispatchWorker,
};
