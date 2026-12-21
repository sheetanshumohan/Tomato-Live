const mongoose = require('mongoose');
const env = require('../../config/env');
const { getRedisClient } = require('../../config/redis');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { Offer } = require('../../models/Offer');
const { AppError } = require('../../middleware/errorHandler');
const { findNearbyOnlineRiders } = require('../riders/riders.service');
const { getDispatchQueue } = require('./dispatch.queue');

async function publishOfferNotification(offer) {
  try {
    const redis = getRedisClient();
    await redis.publish(
      `rider:offers:${offer.riderId}`,
      JSON.stringify({
        type: 'OFFER_CREATED',
        offer_id: offer.offerId,
        order_id: offer.orderId,
        rider_id: offer.riderId,
        expires_at: offer.expiresAt,
      })
    );
  } catch (err) {
    if (env.NODE_ENV !== 'test') {
      console.error('[Dispatch] Failed to publish offer notification:', err.message);
    }
  }
}

async function dispatchOrder(orderId, options = {}) {
  const offerExpiryMs = options.offerExpiryMs ?? env.OFFER_EXPIRY_MS;
  const searchRadiusKm = options.searchRadiusKm ?? env.DISPATCH_SEARCH_RADIUS_KM;
  const retryDelayMs = options.retryDelayMs ?? env.DISPATCH_RETRY_DELAY_MS;
  const scheduleQueueJobs = options.scheduleQueueJobs !== false;
  const retryCount = options.retryCount ?? 0;
  const maxRetries = options.maxRetries ?? 10;

  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    return { dispatched: false, reason: 'ORDER_NOT_FOUND' };
  }
  if (order.status !== 'READY' || order.assignedRiderId !== null) {
    return { dispatched: false, reason: 'ORDER_NOT_ELIGIBLE' };
  }

  // Fast-path check for existing active PENDING offer
  const existingPending = await Offer.findOne({ orderId, status: 'PENDING' }).lean();
  if (existingPending) {
    return { dispatched: false, reason: 'PENDING_OFFER_EXISTS', offerId: existingPending.offerId };
  }

  const restaurant = await User.findOne({ id: order.restaurantId }).lean();
  const lng = restaurant?.location?.lng ?? 0;
  const lat = restaurant?.location?.lat ?? 0;

  const nearbyOnline = await findNearbyOnlineRiders({ lng, lat, radiusKm: searchRadiusKm });
  const previouslyOfferedIds = new Set(await Offer.distinct('riderId', { orderId }));

  const candidateIds = nearbyOnline
    .map((r) => r.riderId)
    .filter((id) => !previouslyOfferedIds.has(id));

  let createdOffer = null;

  if (candidateIds.length > 0) {
    // Filter by availability and capacity in MongoDB, then preserve Redis distance ordering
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

    for (const riderId of orderedCandidates) {
      const session = await mongoose.startSession();
      try {
        let attemptOutcome = null;

        await session.withTransaction(async () => {
          const freshOrder = await Order.findOne({
            id: orderId,
            status: 'READY',
            assignedRiderId: null,
          }).session(session);

          if (!freshOrder) {
            attemptOutcome = { dispatched: false, reason: 'ORDER_NOT_ELIGIBLE' };
            return;
          }

          // Atomically reserve 1 capacity slot only if capacity remains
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
            { new: true, session }
          );

          if (!reservedRider) {
            // Rider became full concurrently; try next candidate
            return;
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
        // Partial unique index violation means another worker already created a PENDING offer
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
    await publishOfferNotification(createdOffer);

    if (scheduleQueueJobs) {
      const queue = getDispatchQueue();
      await queue.add(
        'expire-offer',
        {
          offerId: createdOffer.offerId,
          orderId: createdOffer.orderId,
          riderId: createdOffer.riderId,
          offerExpiryMs,
          searchRadiusKm,
          retryDelayMs,
        },
        {
          delay: offerExpiryMs,
          jobId: `expire-${createdOffer.offerId}`,
        }
      );
    }

    return { dispatched: true, offer: createdOffer };
  }

  // No eligible rider available right now: controlled delayed retry
  if (scheduleQueueJobs && retryCount < maxRetries) {
    const queue = getDispatchQueue();
    await queue.add(
      'dispatch-order',
      {
        orderId,
        retryCount: retryCount + 1,
        offerExpiryMs,
        searchRadiusKm,
        retryDelayMs,
      },
      {
        delay: retryDelayMs,
        jobId: `dispatch-retry-${orderId}-${retryCount + 1}`,
      }
    );
  }

  return { dispatched: false, reason: 'NO_ELIGIBLE_RIDERS' };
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

      // Conditional atomic acceptance: succeeds ONLY if PENDING and not expired
      const acceptedOffer = await Offer.findOneAndUpdate(
        {
          offerId,
          riderId,
          status: 'PENDING',
          expiresAt: { $gt: now },
        },
        { $set: { status: 'ACCEPTED' } },
        { new: true, session }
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

      // Atomically assign rider to order ONLY if READY and unassigned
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
        { new: true, session }
      );

      if (!assignedOrder) {
        throw new AppError('Order is no longer available for assignment', 409, 'ORDER_NOT_ASSIGNABLE');
      }

      // Convert reservedOrderCount -> activeOrderCount
      const updatedRider = await User.findOneAndUpdate(
        {
          id: riderId,
          reservedOrderCount: { $gt: 0 },
        },
        {
          $inc: { reservedOrderCount: -1, activeOrderCount: 1 },
        },
        { new: true, session }
      );

      if (!updatedRider) {
        throw new AppError('Rider capacity reservation missing', 409, 'CAPACITY_RESERVATION_ERROR');
      }

      result = {
        offer: acceptedOffer.toJSON(),
        order: assignedOrder.toJSON(),
      };
    });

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
      expiredOffer = await Offer.findOneAndUpdate(
        {
          offerId,
          status: 'PENDING',
          expiresAt: { $lte: now },
        },
        { $set: { status: 'EXPIRED' } },
        { new: true, session }
      );

      if (!expiredOffer) {
        return;
      }

      await User.updateOne(
        {
          id: expiredOffer.riderId,
          reservedOrderCount: { $gt: 0 },
        },
        { $inc: { reservedOrderCount: -1 } },
        { session }
      );
    });
  } finally {
    await session.endSession();
  }

  if (!expiredOffer) {
    return { expired: false };
  }

  if (scheduleQueueJobs) {
    const queue = getDispatchQueue();
    await queue.add(
      'dispatch-order',
      {
        orderId: expiredOffer.orderId,
        offerExpiryMs: options.offerExpiryMs,
        searchRadiusKm: options.searchRadiusKm,
        retryDelayMs: options.retryDelayMs,
      },
      {
        jobId: `dispatch-${expiredOffer.orderId}-attempt-${expiredOffer.attemptNumber + 1}`,
      }
    );
  }

  return { expired: true, offer: expiredOffer.toJSON() };
}

module.exports = {
  dispatchOrder,
  acceptOffer,
  expireOffer,
};
