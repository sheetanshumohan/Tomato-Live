const mongoose = require('mongoose');
const env = require('../../config/env');
const { getRedisClient } = require('../../config/redis');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { Offer } = require('../../models/Offer');
const { Batch } = require('../../models/Batch');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { AppError } = require('../../middleware/errorHandler');
const { findNearbyOnlineRiders } = require('../riders/riders.service');
const { getDispatchQueue } = require('./dispatch.queue');
const trackingService = require('../tracking/tracking.service');
const etaService = require('../tracking/eta.service');
const surgeService = require('./surge.service');
const batchService = require('./batch.service');

const ACTIVE_BULLMQ_STATES = new Set(['waiting', 'delayed', 'active', 'prioritized']);

function logDispatchOutcome(entry) {
  console.info('[Dispatch]', JSON.stringify(entry));
}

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
  const payload = {
    type: 'OFFER_CREATED',
    offer_id: offer.offerId,
    order_id: offer.orderId,
    rider_id: offer.riderId,
    expires_at: offer.expiresAt,
  };

  if (offer.batchId) {
    const batch = await Batch.findOne({ batchId: offer.batchId }).lean();
    if (batch) {
      payload.batch_id = batch.batchId;
      payload.order_ids = batch.orderIds;
      payload.stops = batch.stops;
      payload.total_route_distance_km = batch.totalRouteDistanceKm;
    }
  }

  const subscriberCount = await redis.publish(
    `rider:offers:${offer.riderId}`,
    JSON.stringify(payload)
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
  const orderDispatchRound = order.dispatchRound || 0;
  const orderDispatchGeneration = order.dispatchGeneration || 0;
  const orderRetryCount = order.dispatchRetryCount || 0;

  const result = await ensureBullMQJobScheduled({
    queue,
    baseJobId: `dispatch-${freshOffer.orderId}-attempt-${freshOffer.attemptNumber + 1}`,
    generation,
    jobName: 'dispatch-order',
    data: {
      orderId: freshOffer.orderId,
      expectedDispatchRound: orderDispatchRound,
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
  const baseLog = {
    orderId,
    jobId: options.jobId || null,
    dispatchRound: order ? (order.dispatchRound || 0) : null,
    dispatchGeneration: order ? (order.dispatchGeneration || 0) : null,
    retryCount: order ? (order.dispatchRetryCount || 0) : retryCount,
    nearbyRiderCount: 0,
    onlineRiderCount: 0,
    databaseEligibleRiderCount: 0,
    previouslyAttemptedInRoundCount: 0,
    excludedReason: null,
    selectedRiderId: null,
    nextDispatchRetryAt: order?.nextDispatchRetryAt ? new Date(order.nextDispatchRetryAt).toISOString() : null,
  };

  if (!order) {
    logDispatchOutcome({ ...baseLog, outcome: 'ORDER_NOT_FOUND' });
    return { dispatched: false, reason: 'ORDER_NOT_FOUND' };
  }
  if (order.status !== 'READY' || order.assignedRiderId !== null) {
    logDispatchOutcome({ ...baseLog, outcome: 'ORDER_NOT_ELIGIBLE' });
    return { dispatched: false, reason: 'ORDER_NOT_ELIGIBLE' };
  }

  const currentRound = order.dispatchRound || 0;

  if (
    options.expectedDispatchRound !== undefined &&
    options.expectedDispatchRound !== null &&
    currentRound !== options.expectedDispatchRound
  ) {
    logDispatchOutcome({ ...baseLog, outcome: 'STALE_DISPATCH_ROUND' });
    return { dispatched: false, reason: 'STALE_DISPATCH_ROUND' };
  }

  if (
    options.expectedDispatchGeneration !== undefined &&
    options.expectedDispatchGeneration !== null &&
    (order.dispatchGeneration || 0) !== options.expectedDispatchGeneration
  ) {
    logDispatchOutcome({ ...baseLog, outcome: 'STALE_DISPATCH_GENERATION' });
    return { dispatched: false, reason: 'STALE_DISPATCH_GENERATION' };
  }

  if (
    options.expectedRetryCount !== undefined &&
    options.expectedRetryCount !== null &&
    (order.dispatchRetryCount || 0) !== options.expectedRetryCount
  ) {
    logDispatchOutcome({ ...baseLog, outcome: 'STALE_RETRY_GENERATION' });
    return { dispatched: false, reason: 'STALE_RETRY_GENERATION' };
  }

  if (order.nextDispatchRetryAt && new Date(order.nextDispatchRetryAt).getTime() > Date.now()) {
    logDispatchOutcome({ ...baseLog, outcome: 'RETRY_COOLDOWN_ACTIVE' });
    return {
      dispatched: false,
      reason: 'RETRY_COOLDOWN_ACTIVE',
      nextDispatchRetryAt: new Date(order.nextDispatchRetryAt).toISOString(),
    };
  }

  const existingPending = await Offer.findOne({ orderId, status: 'PENDING' }).lean();
  if (existingPending) {
    logDispatchOutcome({ ...baseLog, outcome: 'PENDING_OFFER_EXISTS' });
    return { dispatched: false, reason: 'PENDING_OFFER_EXISTS', offerId: existingPending.offerId };
  }

  const restaurant = await User.findOne({ id: order.restaurantId, role: 'restaurant' }).lean();
  if (!restaurant || !hasValidLocation(restaurant.location)) {
    logDispatchOutcome({ ...baseLog, outcome: 'INVALID_RESTAURANT_LOCATION' });
    return { dispatched: false, reason: 'INVALID_RESTAURANT_LOCATION' };
  }

  const { lat, lng } = restaurant.location;
  const surgeEval = await surgeService.evaluateLocalSurge({
    restaurantId: restaurant.id,
    lat,
    lng,
    baseRadiusKm: searchRadiusKm,
    ...options,
  });
  const effectiveSearchRadiusKm = surgeEval.effectiveRadiusKm;

  const nearbyOnline = await findNearbyOnlineRiders({
    lng,
    lat,
    radiusKm: effectiveSearchRadiusKm,
  });
  const nearbyIds = nearbyOnline.map((r) => r.riderId);
  const distanceByRider = new Map(nearbyOnline.map((r) => [r.riderId, r.distanceKm ?? 0]));

  const eligibleUsers = nearbyIds.length > 0
    ? await User.find({
        id: { $in: nearbyIds },
        role: 'rider',
        isAvailable: true,
        $expr: {
          $lt: [{ $add: ['$activeOrderCount', '$reservedOrderCount'] }, '$riderCapacity'],
        },
      }).lean()
    : [];

  const eligibleSet = new Set(eligibleUsers.map((u) => u.id));
  const allOrderOffers = await Offer.find({ orderId })
    .select('riderId status dispatchRound createdAt')
    .lean();

  const attemptedInRoundIds = new Set();
  const lastOfferedAtByRider = new Map();
  for (const off of allOrderOffers) {
    if ((off.dispatchRound || 0) === currentRound && off.status !== 'CANCELLED') {
      attemptedInRoundIds.add(off.riderId);
    }
    const ts = off.createdAt ? new Date(off.createdAt).getTime() : 0;
    const prev = lastOfferedAtByRider.get(off.riderId) || 0;
    if (ts > prev) {
      lastOfferedAtByRider.set(off.riderId, ts);
    }
  }

  const candidateIds = nearbyIds
    .filter((id) => eligibleSet.has(id) && !attemptedInRoundIds.has(id))
    .sort((a, b) => {
      const distA = distanceByRider.get(a) || 0;
      const distB = distanceByRider.get(b) || 0;
      if (Math.abs(distA - distB) > 1e-6) return distA - distB;
      const lastA = lastOfferedAtByRider.get(a) || 0;
      const lastB = lastOfferedAtByRider.get(b) || 0;
      if (lastA !== lastB) return lastA - lastB;
      return a.localeCompare(b);
    });

  const diag = {
    ...baseLog,
    surgeLevel: surgeEval.surgeLevel,
    surgeRatio: surgeEval.surgeRatio,
    localDemandCount: surgeEval.localDemandCount,
    localSupplyCount: surgeEval.localSupplyCount,
    baseSearchRadiusKm: surgeEval.baseRadiusKm,
    effectiveSearchRadiusKm,
    nearbyRiderCount: nearbyOnline.length,
    onlineRiderCount: nearbyOnline.length,
    databaseEligibleRiderCount: eligibleUsers.length,
    previouslyAttemptedInRoundCount: attemptedInRoundIds.size,
  };

  let createdOffer = null;

  if (candidateIds.length > 0) {
    const orderedCandidates = candidateIds;

    const orderLockFilter = {
      id: orderId,
      status: 'READY',
      assignedRiderId: null,
    };
    const andClauses = [];
    if (currentRound === 0) {
      andClauses.push({
        $or: [{ dispatchRound: 0 }, { dispatchRound: { $exists: false } }],
      });
    } else {
      andClauses.push({ dispatchRound: currentRound });
    }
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

    const batchingAllowed =
      options.allowBatching !== false &&
      env.DISPATCH_BATCHING_ENABLED &&
      order.paymentStatus === 'SUCCEEDED' &&
      !order.batchId;

    if (batchingAllowed) {
      const batchMatch = await batchService.findBatchPartner({
        primaryOrder: order,
        restaurantLocation: restaurant.location,
        maxStopGapKm: options.maxStopGapKm,
        maxDetourKm: options.maxDetourKm,
      });

      if (batchMatch) {
        const eligibleById = new Map(eligibleUsers.map((u) => [u.id, u]));
        const twoSlotCandidates = orderedCandidates.filter((id) => {
          const u = eligibleById.get(id);
          return u && u.riderCapacity - u.activeOrderCount - u.reservedOrderCount >= 2;
        });

        for (const riderId of twoSlotCandidates) {
          try {
            const batchCreated = await batchService.createBatchOffer({
              orderA: order,
              orderB: batchMatch.partnerOrder,
              routePlan: batchMatch.routePlan,
              riderId,
              offerExpiryMs,
              primaryOrderLockFilter: orderLockFilter,
            });
            if (batchCreated) {
              createdOffer = batchCreated.primaryOffer;
              for (const off of batchCreated.offers) {
                try {
                  await publishOfferNotification(off);
                } catch {
                  // Outbox/sync recovery handles missed notifications
                }
                if (scheduleQueueJobs) {
                  await scheduleOfferExpiryJob(off, {
                    offerExpiryMs,
                    searchRadiusKm,
                    retryDelayMs,
                    maxRetryDelayMs,
                  });
                }
              }
              const selectedRiderDistanceKm = distanceByRider.get(createdOffer.riderId) ?? null;
              logDispatchOutcome({
                ...diag,
                batchId: batchCreated.batch.batchId,
                batchOrderIds: batchCreated.batch.orderIds,
                selectedRiderId: createdOffer.riderId,
                selectedRiderDistanceKm,
                outcome: 'BATCH_OFFER_CREATED',
                nextDispatchRetryAt: null,
              });
              return {
                dispatched: true,
                batched: true,
                batch: batchCreated.batch,
                offers: batchCreated.offers,
                offer: createdOffer,
                selectedRiderDistanceKm,
                surge: surgeEval,
              };
            }
          } catch (err) {
            if (err && err.code === 'CANDIDATE_RIDER_UNAVAILABLE') {
              continue;
            }
            if (
              err &&
              (err.code === 11000 ||
                err.code === 'BATCH_PARTNER_UNAVAILABLE' ||
                err.code === 'BATCH_ORDER_UNAVAILABLE')
            ) {
              break;
            }
            throw err;
          }
        }
      }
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
              if ((current.dispatchRound || 0) !== currentRound) {
                attemptOutcome = { dispatched: false, reason: 'STALE_DISPATCH_ROUND' };
                return;
              }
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
                dispatchRound: currentRound,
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
            logDispatchOutcome({ ...diag, outcome: attemptOutcome.reason });
            return attemptOutcome;
          }
          break;
        }
      } catch (err) {
        if (err && err.code === 'CANDIDATE_RIDER_UNAVAILABLE') {
          continue;
        }
        if (err && err.code === 11000) {
          logDispatchOutcome({ ...diag, outcome: 'CONCURRENT_PENDING_OFFER' });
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

    const selectedRiderDistanceKm = distanceByRider.get(createdOffer.riderId) ?? null;
    logDispatchOutcome({
      ...diag,
      selectedRiderId: createdOffer.riderId,
      selectedRiderDistanceKm,
      outcome: 'OFFER_CREATED',
      nextDispatchRetryAt: null,
    });
    return {
      dispatched: true,
      offer: createdOffer,
      selectedRiderDistanceKm,
      surge: surgeEval,
    };
  }

  let failureReason = 'NO_ELIGIBLE_RIDERS';
  let shouldAdvanceRound = false;

  if (nearbyOnline.length === 0) {
    failureReason = 'NO_ONLINE_RIDERS';
  } else if (eligibleUsers.length === 0) {
    failureReason = 'NO_CAPACITY';
  } else if (candidateIds.length === 0) {
    const pendingExists = await Offer.exists({ orderId, status: 'PENDING' });
    if (pendingExists) {
      logDispatchOutcome({ ...diag, outcome: 'PENDING_OFFER_EXISTS' });
      return { dispatched: false, reason: 'PENDING_OFFER_EXISTS' };
    }
    failureReason = 'ROUND_EXHAUSTED';
    shouldAdvanceRound = true;
  }

  const currentRetryCount = order.dispatchRetryCount ?? 0;
  const nextDelay = Math.min(
    retryDelayMs * Math.pow(2, Math.min(currentRetryCount, 6)),
    maxRetryDelayMs
  );
  const nextRetryAt = new Date(Date.now() + nextDelay);

  const retryAndClauses = [];
  if (currentRetryCount === 0) {
    retryAndClauses.push({
      $or: [{ dispatchRetryCount: 0 }, { dispatchRetryCount: { $exists: false } }],
    });
  } else {
    retryAndClauses.push({ dispatchRetryCount: currentRetryCount });
  }
  if (currentRound === 0) {
    retryAndClauses.push({
      $or: [{ dispatchRound: 0 }, { dispatchRound: { $exists: false } }],
    });
  } else {
    retryAndClauses.push({ dispatchRound: currentRound });
  }

  const retryUpdate = {
    $set: { nextDispatchRetryAt: nextRetryAt },
    $inc: shouldAdvanceRound
      ? { dispatchRetryCount: 1, dispatchRound: 1 }
      : { dispatchRetryCount: 1 },
  };

  const claimedRetry = await Order.findOneAndUpdate(
    {
      id: orderId,
      status: 'READY',
      assignedRiderId: null,
      $and: retryAndClauses,
    },
    retryUpdate,
    { returnDocument: 'after' }
  );

  if (!claimedRetry) {
    logDispatchOutcome({ ...diag, outcome: 'RETRY_ALREADY_CLAIMED' });
    return { dispatched: false, reason: 'RETRY_ALREADY_CLAIMED' };
  }

  if (scheduleQueueJobs) {
    const queue = options.queue || getDispatchQueue();
    const gen = claimedRetry.dispatchGeneration || 0;
    const targetRound = claimedRetry.dispatchRound || 0;
    const retryStep = claimedRetry.dispatchRetryCount;
    await ensureBullMQJobScheduled({
      queue,
      baseJobId: `dispatch-retry-${orderId}-round-${targetRound}-gen-${gen}-r-${retryStep}`,
      generation: 0,
      jobName: 'dispatch-order',
      data: {
        orderId,
        retryCount: retryStep,
        expectedDispatchRound: targetRound,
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

  logDispatchOutcome({
    ...diag,
    dispatchRound: claimedRetry.dispatchRound || 0,
    retryCount: claimedRetry.dispatchRetryCount,
    excludedReason: failureReason,
    outcome: failureReason,
    nextDispatchRetryAt: nextRetryAt.toISOString(),
  });

  return {
    dispatched: false,
    reason: failureReason,
    dispatchRound: claimedRetry.dispatchRound || 0,
    retryDelayMs: nextDelay,
    retryCount: claimedRetry.dispatchRetryCount,
    nextDispatchRetryAt: nextRetryAt.toISOString(),
    surge: surgeEval,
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

      if (existingOffer.batchId) {
        result = await batchService.acceptBatchOffer({
          riderId,
          offer: existingOffer,
          session,
        });
        return;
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

    if (result && Array.isArray(result.outboxEvents)) {
      for (let i = 0; i < result.outboxEvents.length; i += 1) {
        const ev = result.outboxEvents[i];
        const ord = result.orders[i];
        const eta = await etaService.calculateOrderEta(ord);
        const payload = { ...ev.payload, eta };
        try {
          await trackingService.publishTrackingEvent(ord.id, payload, {
            throwOnError: true,
          });
          await OutboxEvent.updateOne(
            { id: ev.id, status: 'PENDING' },
            { $set: { status: 'PROCESSED', processedAt: new Date() } }
          );
        } catch {
          // Leave PENDING for outboxProcessor retry
        }
      }
      delete result.outboxEvents;
    } else if (result && result.order && result.outboxEvent) {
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
  let expiredBatchOffers = null;

  try {
    await session.withTransaction(async () => {
      const existing = await Offer.findOne({ offerId }).session(session);
      if (!existing) {
        return;
      }

      if (existing.batchId) {
        const batchExpired = await batchService.expireBatchOffer({
          offer: existing,
          session,
          expectedExpiryGeneration: options.expectedExpiryGeneration,
        });
        if (batchExpired) {
          expiredBatchOffers = batchExpired.offers;
          expiredOffer = batchExpired.offers[0] || null;
        }
        return;
      }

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

  if (expiredBatchOffers) {
    if (scheduleQueueJobs) {
      for (const bo of expiredBatchOffers) {
        await scheduleNextDispatchJob(bo, options);
      }
    }
    return { expired: true, batched: true, offers: expiredBatchOffers };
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
