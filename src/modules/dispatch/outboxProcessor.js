const crypto = require('crypto');
const env = require('../../config/env');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { getDispatchQueue } = require('./dispatch.queue');

async function claimNextOutboxEvent({ workerId, leaseMs = env.OUTBOX_LEASE_MS } = {}) {
  const now = new Date();
  const leaseUntil = new Date(now.getTime() + leaseMs);

  return OutboxEvent.findOneAndUpdate(
    {
      eventType: 'ORDER_READY',
      $or: [
        { status: 'PENDING' },
        { status: 'PROCESSING', leaseExpiresAt: { $lte: now } },
      ],
    },
    {
      $set: {
        status: 'PROCESSING',
        leaseExpiresAt: leaseUntil,
        lockedBy: workerId || `worker-${process.pid}`,
      },
      $inc: { attempts: 1 },
    },
    {
      sort: { createdAt: 1 },
      new: true,
    }
  );
}

async function processOutboxOnce(options = {}) {
  const workerId = options.workerId || `worker-${process.pid}-${crypto.randomBytes(3).toString('hex')}`;
  const leaseMs = options.leaseMs ?? env.OUTBOX_LEASE_MS;
  const maxBatch = options.maxBatch ?? 20;
  const queue = options.queue || getDispatchQueue();

  let processedCount = 0;

  for (let i = 0; i < maxBatch; i += 1) {
    const event = await claimNextOutboxEvent({ workerId, leaseMs });
    if (!event) {
      break;
    }

    try {
      await queue.add(
        'dispatch-order',
        {
          orderId: event.aggregateId,
          outboxEventId: event.id,
          offerExpiryMs: options.offerExpiryMs,
          searchRadiusKm: options.searchRadiusKm,
          retryDelayMs: options.retryDelayMs,
        },
        {
          jobId: `dispatch-${event.aggregateId}`,
        }
      );

      await OutboxEvent.updateOne(
        { id: event.id, status: 'PROCESSING', lockedBy: workerId },
        {
          $set: {
            status: 'PROCESSED',
            processedAt: new Date(),
            leaseExpiresAt: null,
          },
        }
      );

      processedCount += 1;
    } catch (err) {
      // Release lease so event can be retried
      await OutboxEvent.updateOne(
        { id: event.id, status: 'PROCESSING', lockedBy: workerId },
        {
          $set: {
            status: 'PENDING',
            leaseExpiresAt: null,
          },
        }
      );
      if (env.NODE_ENV !== 'test') {
        console.error(`[Outbox] Failed to publish event ${event.id}:`, err.message);
      }
      break;
    }
  }

  return processedCount;
}

function startOutboxPoller(options = {}) {
  const intervalMs = options.intervalMs ?? env.OUTBOX_POLL_INTERVAL_MS;
  const workerId = options.workerId || `poller-${process.pid}-${crypto.randomBytes(3).toString('hex')}`;
  let stopped = false;
  let running = false;

  const timer = setInterval(async () => {
    if (stopped || running) return;
    running = true;
    try {
      await processOutboxOnce({ ...options, workerId });
    } catch (err) {
      if (env.NODE_ENV !== 'test') {
        console.error('[Outbox] Poller error:', err.message);
      }
    } finally {
      running = false;
    }
  }, intervalMs);

  return {
    stop() {
      stopped = true;
      clearInterval(timer);
    },
  };
}

module.exports = {
  claimNextOutboxEvent,
  processOutboxOnce,
  startOutboxPoller,
};
