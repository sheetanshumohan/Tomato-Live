const crypto = require('crypto');
const env = require('../../config/env');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { Offer } = require('../../models/Offer');
const { getDispatchQueue } = require('./dispatch.queue');
const dispatchService = require('./dispatch.service');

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
          maxRetryDelayMs: options.maxRetryDelayMs,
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

async function recoverDispatchState(options = {}) {
  const queue = options.queue || getDispatchQueue();
  const now = new Date();
  const summary = {
    recoveredExpiryJobs: 0,
    recoveredNotifications: 0,
    recoveredNextDispatches: 0,
  };

  // 1. Recover PENDING offers missing expiry job or overdue past expiresAt
  const unscheduledOrOverdue = await Offer.find({
    status: 'PENDING',
    $or: [{ expiryJobScheduledAt: null }, { expiresAt: { $lte: now } }],
  })
    .limit(50)
    .lean();

  for (const offer of unscheduledOrOverdue) {
    await dispatchService.scheduleOfferExpiryJob(offer, { ...options, queue });
    summary.recoveredExpiryJobs += 1;
  }

  // 2. Recover PENDING offers whose notification was not yet sent
  const unnotified = await Offer.find({
    status: 'PENDING',
    notificationSentAt: null,
    expiresAt: { $gt: now },
  })
    .limit(50)
    .lean();

  for (const offer of unnotified) {
    try {
      await dispatchService.publishOfferNotification(offer);
      summary.recoveredNotifications += 1;
    } catch {
      // Will retry on next recovery sweep
    }
  }

  // 3. Recover EXPIRED offers where next-rider dispatch was not scheduled
  const unscheduledNext = await Offer.find({
    status: 'EXPIRED',
    nextDispatchScheduledAt: null,
  })
    .limit(50)
    .lean();

  for (const offer of unscheduledNext) {
    await dispatchService.scheduleNextDispatchJob(offer, { ...options, queue });
    summary.recoveredNextDispatches += 1;
  }

  return summary;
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
      await recoverDispatchState(options);
    } catch (err) {
      if (env.NODE_ENV !== 'test') {
        console.error('[Outbox] Poller/recovery error:', err.message);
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
  recoverDispatchState,
  startOutboxPoller,
};
