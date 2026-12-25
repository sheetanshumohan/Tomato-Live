const crypto = require('crypto');
const env = require('../../config/env');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { Order } = require('../../models/Order');
const { Offer } = require('../../models/Offer');
const { getDispatchQueue } = require('./dispatch.queue');
const dispatchService = require('./dispatch.service');
const trackingService = require('../tracking/tracking.service');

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
      returnDocument: 'after',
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
      const orderSnapshot = await Order.findOne({ id: event.aggregateId })
        .select('dispatchRound dispatchGeneration dispatchRetryCount')
        .lean();
      const expectedDispatchRound = orderSnapshot ? (orderSnapshot.dispatchRound || 0) : 0;
      const expectedDispatchGeneration = orderSnapshot ? (orderSnapshot.dispatchGeneration || 0) : 0;
      const expectedRetryCount = orderSnapshot ? (orderSnapshot.dispatchRetryCount || 0) : 0;

      await queue.add(
        'dispatch-order',
        {
          orderId: event.aggregateId,
          outboxEventId: event.id,
          expectedDispatchRound,
          expectedDispatchGeneration,
          expectedRetryCount,
          retryCount: expectedRetryCount,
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
    const res = await dispatchService.scheduleOfferExpiryJob(offer, { ...options, queue });
    if (res.scheduled) {
      summary.recoveredExpiryJobs += 1;
    }
  }

  // 2. Recover PENDING offers whose notification was not yet delivered to a live subscriber
  const unnotified = await Offer.find({
    status: 'PENDING',
    notificationSentAt: null,
    expiresAt: { $gt: now },
  })
    .limit(50)
    .lean();

  for (const offer of unnotified) {
    try {
      const pub = await dispatchService.publishOfferNotification(offer);
      if (pub.subscriberCount > 0) {
        summary.recoveredNotifications += 1;
      }
    } catch {
      // Will retry on next sweep
    }
  }

  // 3. Recover EXPIRED offers where next-rider dispatch was not scheduled (or failed)
  const unscheduledNext = await Offer.find({
    status: 'EXPIRED',
    nextDispatchScheduledAt: null,
  })
    .limit(50)
    .lean();

  for (const offer of unscheduledNext) {
    const res = await dispatchService.scheduleNextDispatchJob(offer, { ...options, queue });
    if (res.scheduled) {
      summary.recoveredNextDispatches += 1;
    }
  }

  // Also check EXPIRED offers that WERE marked scheduled, in case their BullMQ job terminally failed or completed without dispatching.
  // Deduplicate to only the latest EXPIRED offer per orderId and skip orders with active jobs or active retry cooldowns.
  const maybeFailedOrIncompleteNext = await Offer.find({
    status: 'EXPIRED',
    nextDispatchScheduledAt: { $ne: null },
  })
    .sort({ attemptNumber: -1, updatedAt: -1 })
    .limit(50)
    .lean();

  const latestExpiredByOrder = new Map();
  for (const offer of maybeFailedOrIncompleteNext) {
    if (!latestExpiredByOrder.has(offer.orderId)) {
      latestExpiredByOrder.set(offer.orderId, offer);
    }
  }

  let activeDispatchOrderIds = options.activeDispatchOrderIds;
  if (!activeDispatchOrderIds && latestExpiredByOrder.size > 0) {
    const activeJobs = await queue.getJobs(['waiting', 'delayed', 'active', 'prioritized']);
    activeDispatchOrderIds = new Set();
    for (const job of activeJobs) {
      if (job && job.name === 'dispatch-order' && job.data && job.data.orderId) {
        activeDispatchOrderIds.add(job.data.orderId);
      }
    }
  }

  for (const offer of latestExpiredByOrder.values()) {
    if (activeDispatchOrderIds && activeDispatchOrderIds.has(offer.orderId)) {
      continue;
    }

    const order = await Order.findOne({ id: offer.orderId }).lean();
    if (!order || order.status !== 'READY' || order.assignedRiderId !== null) {
      continue;
    }
    if (order.nextDispatchRetryAt && new Date(order.nextDispatchRetryAt).getTime() > now.getTime()) {
      continue;
    }

    const baseJobId = `dispatch-${offer.orderId}-attempt-${offer.attemptNumber + 1}`;
    const gen = offer.nextDispatchGeneration || 0;
    const jobId = gen === 0 ? baseJobId : `${baseJobId}-gen-${gen}`;
    const existing = await queue.getJob(jobId);
    if (existing) {
      const state = await existing.getState();
      if (state === 'failed' || state === 'completed') {
        const res = await dispatchService.scheduleNextDispatchJob(offer, { ...options, queue });
        if (res.scheduled) {
          summary.recoveredNextDispatches += 1;
          if (activeDispatchOrderIds) activeDispatchOrderIds.add(offer.orderId);
        }
      }
    }
  }

  return summary;
}

/**
 * Reconciles orphan READY orders that have no assigned rider, no PENDING offer,
 * no active/pending outbox event, and no active/waiting/delayed dispatch job.
 */
async function reconcileOrphanReadyOrders(options = {}) {
  const queue = options.queue || getDispatchQueue();
  const now = new Date();
  let reconciled = 0;

  const readyOrders = await Order.find({
    status: 'READY',
    assignedRiderId: null,
  })
    .limit(50)
    .lean();

  if (readyOrders.length === 0) {
    return { reconciled: 0 };
  }

  let ordersWithActiveDispatchJob = options.activeDispatchOrderIds;
  if (!ordersWithActiveDispatchJob) {
    const activeJobs = await queue.getJobs(['waiting', 'delayed', 'active', 'prioritized']);
    ordersWithActiveDispatchJob = new Set();
    for (const job of activeJobs) {
      if (job && job.name === 'dispatch-order' && job.data && job.data.orderId) {
        ordersWithActiveDispatchJob.add(job.data.orderId);
      }
    }
  }

  for (const order of readyOrders) {
    if (ordersWithActiveDispatchJob.has(order.id)) {
      continue;
    }

    const readyAgeSeconds = Math.floor((now.getTime() - new Date(order.updatedAt || order.createdAt).getTime()) / 1000);
    if (readyAgeSeconds >= env.SUPPORT_DISPATCH_DELAY_THRESHOLD_SECONDS) {
      console.warn(
        '[DispatchAlert]',
        JSON.stringify({
          event: 'DISPATCH_UNASSIGNED_ALERT',
          orderId: order.id,
          dispatchRound: order.dispatchRound || 0,
          dispatchGeneration: order.dispatchGeneration || 0,
          retryCount: order.dispatchRetryCount || 0,
          readyAgeSeconds,
          nextDispatchRetryAt: order.nextDispatchRetryAt || null,
        })
      );
    }

    if (order.nextDispatchRetryAt && new Date(order.nextDispatchRetryAt).getTime() > now.getTime()) {
      continue;
    }

    const pendingOffer = await Offer.findOne({ orderId: order.id, status: 'PENDING' }).lean();
    if (pendingOffer) {
      continue;
    }

    const activeOutbox = await OutboxEvent.findOne({
      eventType: 'ORDER_READY',
      aggregateId: order.id,
      $or: [
        { status: 'PENDING' },
        { status: 'PROCESSING', leaseExpiresAt: { $gt: now } },
      ],
    }).lean();
    if (activeOutbox) {
      continue;
    }

    // Atomically increment dispatchGeneration so parallel reconcilers cannot duplicate work
    const expectedGen = order.dispatchGeneration || 0;
    const genFilter = {
      id: order.id,
      status: 'READY',
      assignedRiderId: null,
    };
    if (expectedGen === 0) {
      genFilter.$or = [{ dispatchGeneration: 0 }, { dispatchGeneration: { $exists: false } }];
    } else {
      genFilter.dispatchGeneration = expectedGen;
    }

    const claimed = await Order.findOneAndUpdate(
      genFilter,
      { $inc: { dispatchGeneration: 1 } },
      { returnDocument: 'after' }
    );

    if (!claimed) {
      continue;
    }

    const jobId = `dispatch-reconcile-${claimed.id}-gen-${claimed.dispatchGeneration}`;
    await queue.add(
      'dispatch-order',
      {
        orderId: claimed.id,
        expectedDispatchRound: claimed.dispatchRound || 0,
        expectedDispatchGeneration: claimed.dispatchGeneration,
        expectedRetryCount: claimed.dispatchRetryCount || 0,
        retryCount: claimed.dispatchRetryCount || 0,
        offerExpiryMs: options.offerExpiryMs,
        searchRadiusKm: options.searchRadiusKm,
        retryDelayMs: options.retryDelayMs,
        maxRetryDelayMs: options.maxRetryDelayMs,
      },
      { jobId }
    );
    ordersWithActiveDispatchJob.add(claimed.id);
    reconciled += 1;
  }

  return { reconciled };
}

async function processTrackingOutboxOnce(options = {}) {
  const workerId = options.workerId || `tracking-${process.pid}-${crypto.randomBytes(3).toString('hex')}`;
  const leaseMs = options.leaseMs ?? env.OUTBOX_LEASE_MS;
  const maxBatch = options.maxBatch ?? 50;
  let processedCount = 0;

  for (let i = 0; i < maxBatch; i += 1) {
    const now = new Date();
    const leaseUntil = new Date(now.getTime() + leaseMs);
    const event = await OutboxEvent.findOneAndUpdate(
      {
        eventType: { $in: ['ORDER_STATUS_UPDATED', 'RIDER_ASSIGNED'] },
        $or: [
          { status: 'PENDING' },
          { status: 'PROCESSING', leaseExpiresAt: { $lte: now } },
        ],
      },
      {
        $set: {
          status: 'PROCESSING',
          leaseExpiresAt: leaseUntil,
          lockedBy: workerId,
        },
        $inc: { attempts: 1 },
      },
      { sort: { createdAt: 1 }, returnDocument: 'after' }
    );

    if (!event) break;

    try {
      await trackingService.publishTrackingEvent(event.aggregateId, event.payload, {
        throwOnError: true,
      });
      await OutboxEvent.updateOne(
        { id: event.id, status: 'PROCESSING', lockedBy: workerId },
        { $set: { status: 'PROCESSED', processedAt: new Date(), leaseExpiresAt: null } }
      );
      processedCount += 1;
    } catch {
      await OutboxEvent.updateOne(
        { id: event.id, status: 'PROCESSING', lockedBy: workerId },
        { $set: { status: 'PENDING', leaseExpiresAt: null } }
      );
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
      await processTrackingOutboxOnce({ ...options, workerId });
      const queue = options.queue || getDispatchQueue();
      const activeJobs = await queue.getJobs(['waiting', 'delayed', 'active', 'prioritized']);
      const activeDispatchOrderIds = new Set();
      for (const job of activeJobs) {
        if (job && job.name === 'dispatch-order' && job.data && job.data.orderId) {
          activeDispatchOrderIds.add(job.data.orderId);
        }
      }
      await recoverDispatchState({ ...options, queue, activeDispatchOrderIds });
      await reconcileOrphanReadyOrders({ ...options, queue, activeDispatchOrderIds });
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
  processTrackingOutboxOnce,
  recoverDispatchState,
  reconcileOrphanReadyOrders,
  startOutboxPoller,
};
