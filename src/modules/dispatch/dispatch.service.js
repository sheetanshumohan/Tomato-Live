const mongoose = require('mongoose');
const env = require('../../config/env');
const { getRedisClient } = require('../../config/redis');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { Offer } = require('../../models/Offer');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { AppError } = require('../../middleware/errorHandler');
const { findNearbyOnlineRiders } = require('../riders/riders.service');
const { getDispatchQueue } = require('./dispatch.queue');
const trackingService = require('../tracking/tracking.service');
const etaService = require('../tracking/eta.service');

const ACTIVE_BULLMQ_STATES = new Set(['waiting', 'delayed', 'active', 'prioritized']);

function hasValidLocation(location) {
  return (
    location &&
    typeof location.lat === 'number' &&
    typeof location.lng === 'number' &&
    Number.isFinite(location.lat) &&
    Number.isFinite(location.lng) &&
    location.lat >= -90 &&
    location.lat <= 90 &&
    location.lng >= -180 &&
    location.lng <= 180
  );
}

async function publishOfferNotification(offer) {
  const redis = getRedisClient();
  const subscriberCount = await redis.publish(
    `rider:offers:${offer.riderId}`,
    JSON.stringify({
      type: 'OFFER_CREATED',
      offer_id: offer.offerId,
      order_id: offer.orderId,
      rider_id: offer.riderId,
      expires_at: offer.expiresAt,
    })
  );

  // Only mark delivered when at least one Redis subscriber actually received it;
  // otherwise PENDING Offer in MongoDB remains authoritative for reconnect sync.
  if (subscriberCount > 0) {
    await Offer.updateOne(
      { offerId: offer.offerId, notificationSentAt: null },
      { $set: { notificationSentAt: new Date() } }
    );
  }

  return { subscriberCount };
}

/**
 * Checks whether any active/waiting/delayed/prioritized dispatch-order job
 * currently exists in BullMQ for the given orderId.
 */
async function hasActiveDispatchJobForOrder(queue, orderId) {
  const activeJobs = await queue.getJobs(['waiting', 'delayed', 'active', 'prioritized']);
  return activeJobs.some(
    (j) => j && j.name === 'dispatch-order' && j.data && j.data.orderId === orderId
  );
}

/**
 * Ensures a BullMQ job is genuinely queued/active.
 * - Active/waiting/delayed/prioritized jobs are kept without duplication.
 * - Terminal 'failed' jobs are retired and replaced with a fresh generation.
 * - Terminal 'completed' jobs are ONLY accepted if `verifyCompleted()` returns true;
 *   otherwise the completed job is retired and a fresh generation is scheduled.
 */
async function ensureBullMQJobScheduled({
  queue,
  baseJobId,
  generation = 0,
  jobName,
  data,
  delay = 0,
  verifyCompleted = null,
  claimNextGeneration = null,
}) {
  const currentJobId = generation === 0 ? baseJobId : `${baseJobId}-gen-${generation}`;
  const existingJob = await queue.getJob(currentJobId);

  if (existingJob) {
    const existingState = await existingJob.getState();
    if (ACTIVE_BULLMQ_STATES.has(existingState)) {
      return { scheduled: true, jobId: currentJobId, generation, state: existingState };
    }
    if (existingState === 'completed') {
      if (!verifyCompleted || (await verifyCompleted())) {
        return { scheduled: true, jobId: currentJobId, generation, state: existingState };
      }
    }

    // Terminal 'failed' or stale 'completed': atomically claim next generation if provided
    let targetGen = generation + 1;
    if (claimNextGeneration) {
      const claimedGen = await claimNextGeneration(generation);
      if (claimedGen === null) {
        // Another recovery poller already claimed and scheduled the next generation
        return { scheduled: false, skipped: true, reason: 'ALREADY_RECOVERED_BY_PEER' };
      }
      targetGen = claimedGen;
    }

    await existingJob.remove().catch(() => {});

    const targetJobId = `${baseJobId}-gen-${targetGen}`;
    const addedJob = await queue.add(jobName, data, {
      delay,
      jobId: targetJobId,
    });
    const confirmedJob = await queue.getJob(addedJob.id);
    const confirmedState = confirmedJob ? await confirmedJob.getState() : null;

    if (!confirmedState || confirmedState === 'failed') {
      return { scheduled: false, jobId: targetJobId, generation: targetGen, state: confirmedState };
    }
    return { scheduled: true, jobId: targetJobId, generation: targetGen, state: confirmedState };
  }

  const targetJobId = generation === 0 ? baseJobId : `${baseJobId}-gen-${generation}`;
  const addedJob = await queue.add(jobName, data, {
    delay,
    jobId: targetJobId,
  });

  const confirmedJob = await queue.getJob(addedJob.id);
  const confirmedState = confirmedJob ? await confirmedJob.getState() : null;

  if (!confirmedState || confirmedState === 'failed') {
    return { scheduled: false, jobId: targetJobId, generation, state: confirmedState };
  }

  return { scheduled: true, jobId: targetJobId, generation, state: confirmedState };
}

async function scheduleOfferExpiryJob(offer, options = {}) {
  const queue = options.queue || getDispatchQueue();
  const freshOffer = await Offer.findOne({ offerId: offer.offerId }).lean();

  // Only PENDING offers need an expiration job
  if (!freshOffer || freshOffer.status !== 'PENDING') {
    return {
      scheduled: false,
      skipped: true,
      reason: freshOffer ? `OFFER_${freshOffer.status}` : 'OFFER_NOT_FOUND',
    };
  }

  const delay = Math.max(0, new Date(freshOffer.expiresAt).getTime() - Date.now());
  const generation = freshOffer.expiryJobGeneration || 0;

  const result = await ensureBullMQJobScheduled({
    queue,
    baseJobId: `expire-${freshOffer.offerId}`,
    generation,
    jobName: 'expire-offer',
    data: {
      offerId: freshOffer.offerId,
      orderId: freshOffer.orderId,
      riderId: freshOffer.riderId,
      offerExpiryMs: options.offerExpiryMs,
      searchRadiusKm: options.searchRadiusKm,
      retryDelayMs: options.retryDelayMs,
      maxRetryDelayMs: options.maxRetryDelayMs,
    },
    delay,
    verifyCompleted: async () => {
      const latest = await Offer.findOne({ offerId: freshOffer.offerId }).lean();
      // Completed expiry job is only valid if the offer is no longer PENDING
      return !latest || latest.status !== 'PENDING';
    },
    claimNextGeneration: async (expectedGen) => {
      const claimed = await Offer.findOneAndUpdate(
        {
          offerId: freshOffer.offerId,
          status: 'PENDING',
          expiryJobGeneration: expectedGen,
        },
        {
          $set: { expiryJobScheduledAt: null },
          $inc: { expiryJobGeneration: 1 },
        },
        { returnDocument: 'after' }
      );
      return claimed ? claimed.expiryJobGeneration : null;
    },
  });

  if (result.scheduled) {
    await Offer.updateOne(
      { offerId: freshOffer.offerId, status: 'PENDING' },
      {
        $set: {
          expiryJobScheduledAt: new Date(),
          expiryJobGeneration: result.generation,
        },
      }
    );
  }

  return result;
}

async function scheduleNextDispatchJob(expiredOffer, options = {}) {
  const queue = options.queue || getDispatchQueue();
  const freshOffer = await Offer.findOne({ offerId: expiredOffer.offerId }).lean();

  if (!freshOffer || freshOffer.status !== 'EXPIRED') {
    return {
      scheduled: false,
      skipped: true,
      reason: freshOffer ? `OFFER_${freshOffer.status}` : 'OFFER_NOT_FOUND',
    };
  }

  const order = await Order.findOne({ id: freshOffer.orderId }).lean();
  if (!order || order.status !== 'READY' || order.assignedRiderId !== null) {
    await Offer.updateOne(
      { offerId: freshOffer.offerId, nextDispatchScheduledAt: null },
      { $set: { nextDispatchScheduledAt: new Date() } }
    );
    return { scheduled: false, skipped: true, reason: 'ORDER_NOT_ELIGIBLE' };
  }

  const pendingOffer = await Offer.findOne({
    orderId: freshOffer.orderId,
    status: 'PENDING',
  }).lean();
  if (pendingOffer) {
    await Offer.updateOne(
      { offerId: freshOffer.offerId, nextDispatchScheduledAt: null },
      { $set: { nextDispatchScheduledAt: new Date() } }
    );
    return { scheduled: false, skipped: true, reason: 'PENDING_OFFER_EXISTS' };
  }

  const newerOffer = await Offer.findOne({
    orderId: freshOffer.orderId,
    attemptNumber: { $gt: freshOffer.attemptNumber },
  }).lean();
  if (newerOffer) {
    await Offer.updateOne(
      { offerId: freshOffer.offerId, nextDispatchScheduledAt: null },
      { $set: { nextDispatchScheduledAt: new Date() } }
    );
    return { scheduled: false, skipped: true, reason: 'SUPERSEDED_BY_NEWER_OFFER' };
  }

  if (order.nextDispatchRetryAt && new Date(order.nextDispatchRetryAt).getTime() > Date.now()) {
    await Offer.updateOne(
      { offerId: freshOffer.offerId, nextDispatchScheduledAt: null },
      { $set: { nextDispatchScheduledAt: new Date() } }
    );
    return { scheduled: false, skipped: true, reason: 'RETRY_COOLDOWN_ACTIVE' };
  }

  if (await hasActiveDispatchJobForOrder(queue, freshOffer.orderId)) {
    await Offer.updateOne(
      { offerId: freshOffer.offerId, nextDispatchScheduledAt: null },
      { $set: { nextDispatchScheduledAt: new Date() } }
    );
    return { scheduled: false, skipped: true, reason: 'ACTIVE_DISPATCH_EXISTS' };
  }

  const generation = freshOffer.nextDispatchGeneration || 0;
  const orderDispatchGeneration = order.dispatchGeneration || 0;
  const orderRetryCount = order.dispatchRetryCount || 0;

  const result = await ensureBullMQJobScheduled({
    queue,
    baseJobId: `dispatch-${freshOffer.orderId}-attempt-${freshOffer.attemptNumber + 1}`,
    generation,
    jobName: 'dispatch-order',
    data: {
      orderId: freshOffer.orderId,
      expectedDispatchGeneration: orderDispatchGeneration,
      expectedRetryCount: orderRetryCount,
      retryCount: orderRetryCount,
      offerExpiryMs: options.offerExpiryMs,
      searchRadiusKm: options.searchRadiusKm,
      retryDelayMs: options.retryDelayMs,
      maxRetryDelayMs: options.maxRetryDelayMs,
    },
    delay: 0,
    verifyCompleted: async () => {
      const latestOrder = await Order.findOne({ id: freshOffer.orderId }).lean();
      if (!latestOrder || latestOrder.status !== 'READY' || latestOrder.assignedRiderId !== null) {
        return true;
      }
      const latestPending = await Offer.findOne({
        orderId: freshOffer.orderId,
        status: 'PENDING',
      }).lean();
      if (latestPending) {
        return true;
      }
      const newer = await Offer.findOne({
        orderId: freshOffer.orderId,
        attemptNumber: { $gt: freshOffer.attemptNumber },
      }).lean();
      if (newer) {
        return true;
      }
      if (
        latestOrder.nextDispatchRetryAt &&
        new Date(latestOrder.nextDispatchRetryAt).getTime() > Date.now()
      ) {
        return true;
      }
      return hasActiveDispatchJobForOrder(queue, freshOffer.orderId);
    },
    claimNextGeneration: async (expectedGen) => {
      const claimed = await Offer.findOneAndUpdate(
        {
          offerId: freshOffer.offerId,
          status: 'EXPIRED',
          nextDispatchGeneration: expectedGen,
        },
        {
          $set: { nextDispatchScheduledAt: null },
          $inc: { nextDispatchGeneration: 1 },
        },
        { returnDocument: 'after' }
      );
      return claimed ? claimed.nextDispatchGeneration : null;
    },
  });

  if (result.scheduled) {
    await Offer.updateOne(
      { offerId: freshOffer.offerId },
      {
        $set: {
          nextDispatchScheduledAt: new Date(),
          nextDispatchGeneration: result.generation,
        },
      }
    );
  }

  return result;
}

async function dispatchOrder(orderId, options = {}) {
  const offerExpiryMs = options.offerExpiryMs ?? env.OFFER_EXPIRY_MS;
  const searchRadiusKm = options.searchRadiusKm ?? env.DISPATCH_SEARCH_RADIUS_KM;
  const retryDelayMs = options.retryDelayMs ?? env.DISPATCH_RETRY_DELAY_MS;
  const maxRetryDelayMs = options.maxRetryDelayMs ?? env.DISPATCH_MAX_RETRY_DELAY_MS;
  const scheduleQueueJobs = options.scheduleQueueJobs !== false;
  const retryCount = options.retryCount ?? 0;

  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    return { dispatched: false, reason: 'ORDER_NOT_FOUND' };
  }
  if (order.status !== 'READY' || order.assignedRiderId !== null) {
    return { dispatched: false, reason: 'ORDER_NOT_ELIGIBLE' };
  }

  if (
    options.expectedDispatchGeneration !== undefined &&
    options.expectedDispatchGeneration !== null &&
    (order.dispatchGeneration || 0) !== options.expectedDispatchGeneration
  ) {
    return { dispatched: false, reason: 'STALE_DISPATCH_GENERATION' };
  }

  if (
    options.expectedRetryCount !== undefined &&
    options.expectedRetryCount !== null &&
    (order.dispatchRetryCount || 0) !== options.expectedRetryCount
  ) {
    return { dispatched: false, reason: 'STALE_RETRY_GENERATION' };
  }

  if (order.nextDispatchRetryAt && new Date(order.nextDispatchRetryAt).getTime() > Date.now()) {
    return {
      dispatched: false,
      reason: 'RETRY_COOLDOWN_ACTIVE',
      nextDispatchRetryAt: new Date(order.nextDispatchRetryAt).toISOString(),
    };
  }

  const existingPending = await Offer.findOne({ orderId, status: 'PENDING' }).lean();
  if (existingPending) {
    return { dispatched: false, reason: 'PENDING_OFFER_EXISTS', offerId: existingPending.offerId };
  }

  const restaurant = await User.findOne({ id: order.restaurantId, role: 'restaurant' }).lean();
  if (!restaurant || !hasValidLocation(restaurant.location)) {
    return { dispatched: false, reason: 'INVALID_RESTAURANT_LOCATION' };
  }

  const { lat, lng } = restaurant.location;
  const nearbyOnline = await findNearbyOnlineRiders({ lng, lat, radiusKm: searchRadiusKm });
  const previouslyOfferedIds = new Set(await Offer.distinct('riderId', { orderId }));

  const candidateIds = nearbyOnline
    .map((r) => r.riderId)
    .filter((id) => !previouslyOfferedIds.has(id));

  let createdOffer = null;

  if (candidateIds.length > 0) {
    const eligibleUsers = await User.find({
      id: { $in: candidateIds },
      role: 'rider',
      isAvailable: true,
      $expr: {
        $lt: [{ $add: ['$activeOrderCount', '$reservedOrderCount'] }, '$riderCapacity'],
      },
    }).lean();

    const eligibleSet = new Set(eligibleUsers.map((u) => u.id));
    const orderedCandidates = candidateIds.filter((id) => eligibleSet.has(id));

    const orderLockFilter = {
      id: orderId,
      status: 'READY',
      assignedRiderId: null,
    };
    const andClauses = [];
    if (
      options.expectedDispatchGeneration !== undefined &&
      options.expectedDispatchGeneration !== null
    ) {
      if (options.expectedDispatchGeneration === 0) {
        andClauses.push({
          $or: [{ dispatchGeneration: 0 }, { dispatchGeneration: { $exists: false } }],
        });
      } else {
        andClauses.push({ dispatchGeneration: options.expectedDispatchGeneration });
      }
    }
    if (options.expectedRetryCount !== undefined && options.expectedRetryCount !== null) {
      if (options.expectedRetryCount === 0) {
        andClauses.push({
          $or: [{ dispatchRetryCount: 0 }, { dispatchRetryCount: { $exists: false } }],
        });
      } else {
        andClauses.push({ dispatchRetryCount: options.expectedRetryCount });
      }
    }
    if (andClauses.length > 0) {
      orderLockFilter.$and = andClauses;
    }

    for (const riderId of orderedCandidates) {
      const session = await mongoose.startSession();
      try {
        let attemptOutcome = null;

        await session.withTransaction(async () => {
          const lockedOrder = await Order.findOneAndUpdate(
            orderLockFilter,
            { $inc: { version: 1 } },
            { returnDocument: 'after', session }
          );

          if (!lockedOrder) {
            const current = await Order.findOne({ id: orderId }).session(session).lean();
            if (current && current.status === 'READY' && current.assignedRiderId === null) {
              if (
                options.expectedDispatchGeneration !== undefined &&
                options.expectedDispatchGeneration !== null &&
                (current.dispatchGeneration || 0) !== options.expectedDispatchGeneration
              ) {
                attemptOutcome = { dispatched: false, reason: 'STALE_DISPATCH_GENERATION' };
                return;
              }
              if (
                options.expectedRetryCount !== undefined &&
                options.expectedRetryCount !== null &&
                (current.dispatchRetryCount || 0) !== options.expectedRetryCount
              ) {
                attemptOutcome = { dispatched: false, reason: 'STALE_RETRY_GENERATION' };
                return;
              }
            }
            attemptOutcome = { dispatched: false, reason: 'ORDER_NOT_ELIGIBLE' };
            return;
          }

          const reservedRider = await User.findOneAndUpdate(
            {
              id: riderId,
              role: 'rider',
              isAvailable: true,
              $expr: {
                $lt: [{ $add: ['$activeOrderCount', '$reservedOrderCount'] }, '$riderCapacity'],
              },
            },
            { $inc: { reservedOrderCount: 1 } },
            { returnDocument: 'after', session }
          );

          if (!reservedRider) {
            const unavailableErr = new Error('Candidate rider no longer has available capacity');
            unavailableErr.code = 'CANDIDATE_RIDER_UNAVAILABLE';
            throw unavailableErr;
          }

          const priorCount = await Offer.countDocuments({ orderId }).session(session);
          const expiresAt = new Date(Date.now() + offerExpiryMs);

          const [offerDoc] = await Offer.create(
            [
              {
                orderId,
                riderId,
                status: 'PENDING',
                expiresAt,
                attemptNumber: priorCount + 1,
              },
            ],
            { session }
          );

          // Reset retry state only after rider capacity is reserved and offer is created
          await Order.updateOne(
            { id: orderId },
            {
              $set: {
                dispatchRetryCount: 0,
                nextDispatchRetryAt: null,
              },
            },
            { session }
          );

          createdOffer = offerDoc.toJSON();
          attemptOutcome = { dispatched: true, offer: createdOffer };
        });

        if (attemptOutcome) {
          if (!attemptOutcome.dispatched) {
            return attemptOutcome;
          }
          break;
        }
      } catch (err) {
        if (err && err.code === 'CANDIDATE_RIDER_UNAVAILABLE') {
          continue;
        }
        if (err && err.code === 11000) {
          return { dispatched: false, reason: 'CONCURRENT_PENDING_OFFER' };
        }
        throw err;
      } finally {
        await session.endSession();
      }
    }
  }

  if (createdOffer) {
    try {
      await publishOfferNotification(createdOffer);
    } catch (err) {
      if (env.NODE_ENV !== 'test') {
        console.error('[Dispatch] Notification failed (will be recovered):', err.message);
      }
    }

    if (scheduleQueueJobs) {
      await scheduleOfferExpiryJob(createdOffer, {
        offerExpiryMs,
        searchRadiusKm,
        retryDelayMs,
        maxRetryDelayMs,
      });
    }

    return { dispatched: true, offer: createdOffer };
  }

  const currentRetryCount = order.dispatchRetryCount ?? 0;
  const nextDelay = Math.min(
    retryDelayMs * Math.pow(2, Math.min(currentRetryCount, 6)),
    maxRetryDelayMs
  );
  const nextRetryAt = new Date(Date.now() + nextDelay);

  const retryFilter = {
    id: orderId,
    status: 'READY',
    assignedRiderId: null,
  };
  if (currentRetryCount === 0) {
    retryFilter.$or = [
      { dispatchRetryCount: 0 },
      { dispatchRetryCount: { $exists: false } },
    ];
  } else {
    retryFilter.dispatchRetryCount = currentRetryCount;
  }

  const claimedRetry = await Order.findOneAndUpdate(
    retryFilter,
    {
      $set: { nextDispatchRetryAt: nextRetryAt },
      $inc: { dispatchRetryCount: 1 },
    },
    { returnDocument: 'after' }
  );

  if (!claimedRetry) {
    return { dispatched: false, reason: 'RETRY_ALREADY_CLAIMED' };
  }

  if (scheduleQueueJobs) {
    const queue = options.queue || getDispatchQueue();
    const gen = claimedRetry.dispatchGeneration || 0;
    const retryStep = claimedRetry.dispatchRetryCount;
    await ensureBullMQJobScheduled({
      queue,
      baseJobId: `dispatch-retry-${orderId}-gen-${gen}-r-${retryStep}`,
      generation: 0,
      jobName: 'dispatch-order',
      data: {
        orderId,
        retryCount: retryStep,
        expectedDispatchGeneration: gen,
        expectedRetryCount: retryStep,
        offerExpiryMs,
        searchRadiusKm,
        retryDelayMs,
        maxRetryDelayMs,
      },
      delay: nextDelay,
    });
  }

  return {
    dispatched: false,
    reason: 'NO_ELIGIBLE_RIDERS',
    retryDelayMs: nextDelay,
    retryCount: claimedRetry.dispatchRetryCount,
    nextDispatchRetryAt: nextRetryAt.toISOString(),
  };
}

async function acceptOffer(riderId, offerId) {
  const session = await mongoose.startSession();
  try {
    let result = null;

    await session.withTransaction(async () => {
      const now = new Date();
      const existingOffer = await Offer.findOne({ offerId }).session(session);

      if (!existingOffer) {
        throw new AppError('Offer not found', 404, 'OFFER_NOT_FOUND');
      }
      if (existingOffer.riderId !== riderId) {
        throw new AppError('Offer does not belong to this rider', 403, 'FORBIDDEN');
      }

      const acceptedOffer = await Offer.findOneAndUpdate(
        {
          offerId,
          riderId,
          status: 'PENDING',
          expiresAt: { $gt: now },
        },
        { $set: { status: 'ACCEPTED' } },
        { returnDocument: 'after', session }
      );

      if (!acceptedOffer) {
        if (existingOffer.status === 'ACCEPTED') {
          throw new AppError('Offer has already been accepted', 409, 'OFFER_ALREADY_ACCEPTED');
        }
        if (existingOffer.status === 'CANCELLED') {
          throw new AppError('Offer has been cancelled', 409, 'OFFER_CANCELLED');
        }
        throw new AppError('Offer has expired', 409, 'OFFER_EXPIRED');
      }

      const assignedOrder = await Order.findOneAndUpdate(
        {
          id: acceptedOffer.orderId,
          status: 'READY',
          assignedRiderId: null,
        },
        {
          $set: { assignedRiderId: riderId },
          $inc: { version: 1 },
        },
        { returnDocument: 'after', session }
      );

      if (!assignedOrder) {
        throw new AppError('Order is no longer available for assignment', 409, 'ORDER_NOT_ASSIGNABLE');
      }

      const updatedRider = await User.findOneAndUpdate(
        {
          id: riderId,
          reservedOrderCount: { $gt: 0 },
        },
        {
          $inc: { reservedOrderCount: -1, activeOrderCount: 1 },
        },
        { returnDocument: 'after', session }
      );

      if (!updatedRider) {
        throw new AppError('Rider capacity reservation missing', 409, 'CAPACITY_RESERVATION_ERROR');
      }

      const [assignedOutbox] = await OutboxEvent.create(
        [
          {
            eventType: 'RIDER_ASSIGNED',
            aggregateType: 'Order',
            aggregateId: assignedOrder.id,
            dedupeKey: `v${assignedOrder.version}`,
            payload: {
              type: 'RIDER_ASSIGNED',
              order_id: assignedOrder.id,
              status: assignedOrder.status,
              assigned_rider_id: assignedOrder.assignedRiderId,
              version: assignedOrder.version,
              timestamp: new Date().toISOString(),
            },
            status: 'PENDING',
          },
        ],
        { session }
      );

      result = {
        offer: acceptedOffer.toJSON(),
        order: assignedOrder.toJSON(),
        outboxEvent: assignedOutbox.toObject(),
      };
    });

    if (result && result.order && result.outboxEvent) {
      const eta = await etaService.calculateOrderEta(result.order);
      const payload = { ...result.outboxEvent.payload, eta };
      try {
        await trackingService.publishTrackingEvent(result.order.id, payload, {
          throwOnError: true,
        });
        await OutboxEvent.updateOne(
          { id: result.outboxEvent.id, status: 'PENDING' },
          { $set: { status: 'PROCESSED', processedAt: new Date() } }
        );
      } catch {
        // Leave PENDING for outboxProcessor retry
      }
      delete result.outboxEvent;
    }

    return result;
  } finally {
    await session.endSession();
  }
}

async function expireOffer(offerId, options = {}) {
  const scheduleQueueJobs = options.scheduleQueueJobs !== false;
  const session = await mongoose.startSession();
  let expiredOffer = null;

  try {
    await session.withTransaction(async () => {
      const now = new Date();
      const expiryQuery = {
        offerId,
        status: 'PENDING',
        expiresAt: { $lte: now },
      };
      if (
        options.expectedExpiryGeneration !== undefined &&
        options.expectedExpiryGeneration !== null
      ) {
        expiryQuery.expiryJobGeneration = options.expectedExpiryGeneration;
      }

      expiredOffer = await Offer.findOneAndUpdate(
        expiryQuery,
        { $set: { status: 'EXPIRED' } },
        { returnDocument: 'after', session }
      );

      if (!expiredOffer) {
        return;
      }

      const riderRes = await User.updateOne(
        {
          id: expiredOffer.riderId,
          reservedOrderCount: { $gt: 0 },
        },
        { $inc: { reservedOrderCount: -1 } },
        { session }
      );

      if (riderRes.matchedCount !== 1 || riderRes.modifiedCount !== 1) {
        throw new AppError(
          `Capacity invariant violated: unable to release reservedOrderCount for rider ${expiredOffer.riderId}`,
          409,
          'CAPACITY_INVARIANT_VIOLATION'
        );
      }
    });
  } finally {
    await session.endSession();
  }

  if (!expiredOffer) {
    return { expired: false };
  }

  if (scheduleQueueJobs) {
    await scheduleNextDispatchJob(expiredOffer, options);
  }

  return { expired: true, offer: expiredOffer.toJSON() };
}

module.exports = {
  ACTIVE_BULLMQ_STATES,
  hasValidLocation,
  ensureBullMQJobScheduled,
  publishOfferNotification,
  scheduleOfferExpiryJob,
  scheduleNextDispatchJob,
  dispatchOrder,
  acceptOffer,
  expireOffer,
};
