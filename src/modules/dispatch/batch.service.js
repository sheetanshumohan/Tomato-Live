const crypto = require('crypto');
const mongoose = require('mongoose');
const env = require('../../config/env');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { Offer } = require('../../models/Offer');
const { Batch } = require('../../models/Batch');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { AppError } = require('../../middleware/errorHandler');
const { calculateHaversineDistanceKm, hasValidCoords } = require('../tracking/eta.service');

function evaluateRouteCompatibility({
  restaurantLocation,
  orderA,
  orderB,
  maxStopGapKm = env.DISPATCH_BATCH_MAX_STOP_GAP_KM,
  maxDetourKm = env.DISPATCH_BATCH_MAX_DETOUR_KM,
}) {
  if (
    !hasValidCoords(restaurantLocation) ||
    !hasValidCoords(orderA?.deliveryLocation) ||
    !hasValidCoords(orderB?.deliveryLocation)
  ) {
    return { compatible: false, reason: 'INVALID_COORDINATES' };
  }

  const dRA = calculateHaversineDistanceKm(
    restaurantLocation.lat,
    restaurantLocation.lng,
    orderA.deliveryLocation.lat,
    orderA.deliveryLocation.lng
  );
  const dRB = calculateHaversineDistanceKm(
    restaurantLocation.lat,
    restaurantLocation.lng,
    orderB.deliveryLocation.lat,
    orderB.deliveryLocation.lng
  );
  const dAB = calculateHaversineDistanceKm(
    orderA.deliveryLocation.lat,
    orderA.deliveryLocation.lng,
    orderB.deliveryLocation.lat,
    orderB.deliveryLocation.lng
  );

  const routeAB = dRA + dAB;
  const routeBA = dRB + dAB;
  const totalRouteDistanceKm = Number(Math.min(routeAB, routeBA).toFixed(3));
  const stopGapKm = Number(dAB.toFixed(3));
  const detourKm = Number(Math.max(0, totalRouteDistanceKm - Math.max(dRA, dRB)).toFixed(3));

  const compatible = stopGapKm <= maxStopGapKm && detourKm <= maxDetourKm;
  if (!compatible) {
    return {
      compatible: false,
      reason: 'ROUTE_INCOMPATIBLE',
      stopGapKm,
      detourKm,
      totalRouteDistanceKm,
    };
  }

  const aFirst =
    Math.abs(routeAB - routeBA) > 1e-6
      ? routeAB < routeBA
      : String(orderA.id).localeCompare(String(orderB.id)) <= 0;

  const first = aFirst ? { order: orderA, dFirst: dRA } : { order: orderB, dFirst: dRB };
  const second = aFirst ? { order: orderB } : { order: orderA };

  const stops = [
    {
      orderId: first.order.id,
      sequence: 1,
      location: {
        lat: first.order.deliveryLocation.lat,
        lng: first.order.deliveryLocation.lng,
      },
      distanceFromPrevKm: Number(first.dFirst.toFixed(3)),
      status: 'PENDING',
    },
    {
      orderId: second.order.id,
      sequence: 2,
      location: {
        lat: second.order.deliveryLocation.lat,
        lng: second.order.deliveryLocation.lng,
      },
      distanceFromPrevKm: stopGapKm,
      status: 'PENDING',
    },
  ];

  return {
    compatible: true,
    stops,
    totalRouteDistanceKm,
    detourKm,
    stopGapKm,
  };
}

async function findBatchPartner({
  primaryOrder,
  restaurantLocation,
  maxStopGapKm = env.DISPATCH_BATCH_MAX_STOP_GAP_KM,
  maxDetourKm = env.DISPATCH_BATCH_MAX_DETOUR_KM,
}) {
  if (
    !primaryOrder ||
    primaryOrder.status !== 'READY' ||
    primaryOrder.paymentStatus !== 'SUCCEEDED' ||
    primaryOrder.assignedRiderId !== null ||
    primaryOrder.batchId
  ) {
    return null;
  }

  const candidates = await Order.find({
    restaurantId: primaryOrder.restaurantId,
    id: { $ne: primaryOrder.id },
    status: 'READY',
    paymentStatus: 'SUCCEEDED',
    assignedRiderId: null,
    $or: [{ batchId: null }, { batchId: { $exists: false } }],
  })
    .sort({ createdAt: 1 })
    .limit(25)
    .lean();

  if (candidates.length === 0) return null;

  const candidateIds = candidates.map((c) => c.id);
  const [pendingOffers, activeBatches] = await Promise.all([
    Offer.find({ orderId: { $in: candidateIds }, status: 'PENDING' }).select('orderId').lean(),
    Batch.find({ orderIds: { $in: candidateIds }, status: { $in: ['PENDING', 'ACCEPTED'] } })
      .select('orderIds')
      .lean(),
  ]);

  const busyIds = new Set(pendingOffers.map((o) => o.orderId));
  for (const b of activeBatches) {
    for (const oid of b.orderIds || []) busyIds.add(oid);
  }

  let best = null;
  for (const partner of candidates) {
    if (busyIds.has(partner.id)) continue;
    const plan = evaluateRouteCompatibility({
      restaurantLocation,
      orderA: primaryOrder,
      orderB: partner,
      maxStopGapKm,
      maxDetourKm,
    });
    if (!plan.compatible) continue;

    if (
      !best ||
      plan.totalRouteDistanceKm < best.routePlan.totalRouteDistanceKm ||
      (Math.abs(plan.totalRouteDistanceKm - best.routePlan.totalRouteDistanceKm) <= 1e-6 &&
        String(partner.id).localeCompare(String(best.partnerOrder.id)) < 0)
    ) {
      best = { partnerOrder: partner, routePlan: plan };
    }
  }

  return best;
}

async function createBatchOffer({
  orderA,
  orderB,
  routePlan,
  riderId,
  offerExpiryMs = env.OFFER_EXPIRY_MS,
  primaryOrderLockFilter = null,
}) {
  const session = await mongoose.startSession();
  try {
    let created = null;

    await session.withTransaction(async () => {
      const baseFilterA = primaryOrderLockFilter || {
        id: orderA.id,
        status: 'READY',
        paymentStatus: 'SUCCEEDED',
        assignedRiderId: null,
      };
      const lockedA = await Order.findOneAndUpdate(
        {
          ...baseFilterA,
          paymentStatus: 'SUCCEEDED',
          $or: [{ batchId: null }, { batchId: { $exists: false } }],
        },
        {
          $set: { dispatchRetryCount: 0, nextDispatchRetryAt: null },
        },
        { returnDocument: 'after', session }
      );
      if (!lockedA) {
        const err = new Error('Primary order no longer eligible for batch');
        err.code = 'BATCH_ORDER_UNAVAILABLE';
        throw err;
      }

      const lockedB = await Order.findOneAndUpdate(
        {
          id: orderB.id,
          restaurantId: lockedA.restaurantId,
          status: 'READY',
          paymentStatus: 'SUCCEEDED',
          assignedRiderId: null,
          $or: [{ batchId: null }, { batchId: { $exists: false } }],
        },
        {
          $set: { dispatchRetryCount: 0, nextDispatchRetryAt: null },
        },
        { returnDocument: 'after', session }
      );
      if (!lockedB) {
        const err = new Error('Partner order no longer eligible for batch');
        err.code = 'BATCH_PARTNER_UNAVAILABLE';
        throw err;
      }

      const reservedRider = await User.findOneAndUpdate(
        {
          id: riderId,
          role: 'rider',
          isAvailable: true,
          $expr: {
            $lte: [{ $add: ['$activeOrderCount', '$reservedOrderCount', 2] }, '$riderCapacity'],
          },
        },
        { $inc: { reservedOrderCount: 2 } },
        { returnDocument: 'after', session }
      );

      if (!reservedRider) {
        const err = new Error('Rider lacks capacity for 2-order batch');
        err.code = 'CANDIDATE_RIDER_UNAVAILABLE';
        throw err;
      }

      const [lastOfferA, lastOfferB] = await Promise.all([
        Offer.findOne({ orderId: orderA.id }).sort({ attemptNumber: -1 }).session(session).lean(),
        Offer.findOne({ orderId: orderB.id }).sort({ attemptNumber: -1 }).session(session).lean(),
      ]);

      const batchId = crypto.randomUUID();
      const expiresAt = new Date(Date.now() + offerExpiryMs);
      const offerIdA = crypto.randomUUID();
      const offerIdB = crypto.randomUUID();

      const [offerA, offerB] = await Offer.create(
        [
          {
            offerId: offerIdA,
            orderId: orderA.id,
            riderId,
            batchId,
            status: 'PENDING',
            expiresAt,
            attemptNumber: lastOfferA ? lastOfferA.attemptNumber + 1 : 1,
            dispatchRound: lockedA.dispatchRound || 0,
          },
          {
            offerId: offerIdB,
            orderId: orderB.id,
            riderId,
            batchId,
            status: 'PENDING',
            expiresAt,
            attemptNumber: lastOfferB ? lastOfferB.attemptNumber + 1 : 1,
            dispatchRound: lockedB.dispatchRound || 0,
          },
        ],
        { session, ordered: true }
      );

      const [batch] = await Batch.create(
        [
          {
            batchId,
            restaurantId: lockedA.restaurantId,
            orderIds: [orderA.id, orderB.id],
            offerIds: [offerIdA, offerIdB],
            primaryOfferId: offerIdA,
            riderId,
            status: 'PENDING',
            expiresAt,
            stops: routePlan.stops,
            totalRouteDistanceKm: routePlan.totalRouteDistanceKm,
            detourKm: routePlan.detourKm,
          },
        ],
        { session }
      );

      created = {
        batch: batch.toJSON(),
        offers: [offerA.toJSON(), offerB.toJSON()],
        primaryOffer: offerA.toJSON(),
      };
    });

    return created;
  } finally {
    await session.endSession();
  }
}

async function acceptBatchOffer({ riderId, offer, session }) {
  const now = new Date();
  const batch = await Batch.findOne({ batchId: offer.batchId }).session(session);
  if (!batch) {
    throw new AppError('Batch not found for offer', 404, 'BATCH_NOT_FOUND');
  }
  if (batch.riderId !== riderId) {
    throw new AppError('Batch does not belong to this rider', 403, 'FORBIDDEN');
  }

  const acceptedBatch = await Batch.findOneAndUpdate(
    {
      batchId: batch.batchId,
      riderId,
      status: 'PENDING',
      expiresAt: { $gt: now },
    },
    {
      $set: { status: 'ACCEPTED', assignedRiderId: riderId },
    },
    { returnDocument: 'after', session }
  );

  if (!acceptedBatch) {
    if (batch.status === 'ACCEPTED') {
      throw new AppError('Offer has already been accepted', 409, 'OFFER_ALREADY_ACCEPTED');
    }
    if (batch.status === 'CANCELLED') {
      throw new AppError('Offer has been cancelled', 409, 'OFFER_CANCELLED');
    }
    throw new AppError('Offer has expired', 409, 'OFFER_EXPIRED');
  }

  const offerUpdateRes = await Offer.updateMany(
    {
      batchId: batch.batchId,
      riderId,
      status: 'PENDING',
      expiresAt: { $gt: now },
    },
    { $set: { status: 'ACCEPTED' } },
    { session }
  );
  if (offerUpdateRes.modifiedCount !== 2) {
    throw new AppError('Batch offers are no longer pending', 409, 'OFFER_EXPIRED');
  }

  const assignedOrders = [];
  const outboxEvents = [];

  for (const stop of batch.stops) {
    const assignedOrder = await Order.findOneAndUpdate(
      {
        id: stop.orderId,
        status: 'READY',
        paymentStatus: 'SUCCEEDED',
        assignedRiderId: null,
      },
      {
        $set: {
          assignedRiderId: riderId,
          batchId: batch.batchId,
          batchStopSequence: stop.sequence,
        },
        $inc: { version: 1 },
      },
      { returnDocument: 'after', session }
    );

    if (!assignedOrder) {
      throw new AppError('Order in batch is no longer available for assignment', 409, 'ORDER_NOT_ASSIGNABLE');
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
            batch_id: batch.batchId,
            batch_stop_sequence: stop.sequence,
            version: assignedOrder.version,
            timestamp: new Date().toISOString(),
          },
          status: 'PENDING',
        },
      ],
      { session }
    );

    assignedOrders.push(assignedOrder.toJSON());
    outboxEvents.push(assignedOutbox.toObject());
  }

  const updatedRider = await User.findOneAndUpdate(
    {
      id: riderId,
      reservedOrderCount: { $gte: 2 },
    },
    {
      $inc: { reservedOrderCount: -2, activeOrderCount: 2 },
    },
    { returnDocument: 'after', session }
  );

  if (!updatedRider) {
    throw new AppError('Rider capacity reservation missing for batch', 409, 'CAPACITY_RESERVATION_ERROR');
  }

  const acceptedOffer = await Offer.findOne({ offerId: offer.offerId }).session(session);
  return {
    offer: acceptedOffer.toJSON(),
    order: assignedOrders[0],
    orders: assignedOrders,
    batch: acceptedBatch.toJSON(),
    outboxEvents,
  };
}

async function expireBatchOffer({ offer, session, expectedExpiryGeneration }) {
  const now = new Date();
  const batchQuery = {
    batchId: offer.batchId,
    status: 'PENDING',
    expiresAt: { $lte: now },
  };
  if (expectedExpiryGeneration !== undefined && expectedExpiryGeneration !== null) {
    batchQuery.expiryJobGeneration = expectedExpiryGeneration;
  }

  const expiredBatch = await Batch.findOneAndUpdate(
    batchQuery,
    { $set: { status: 'EXPIRED' } },
    { returnDocument: 'after', session }
  );

  if (!expiredBatch) {
    return null;
  }

  const offerRes = await Offer.updateMany(
    { batchId: expiredBatch.batchId, status: 'PENDING' },
    { $set: { status: 'EXPIRED' } },
    { session }
  );

  const releaseCount = offerRes.modifiedCount;
  if (releaseCount > 0) {
    const riderRes = await User.updateOne(
      { id: expiredBatch.riderId, reservedOrderCount: { $gte: releaseCount } },
      { $inc: { reservedOrderCount: -releaseCount } },
      { session }
    );
    if (riderRes.matchedCount !== 1 || riderRes.modifiedCount !== 1) {
      throw new AppError(
        `Capacity invariant violated: unable to release batch reservedOrderCount for rider ${expiredBatch.riderId}`,
        409,
        'CAPACITY_INVARIANT_VIOLATION'
      );
    }
  }

  const expiredOffers = await Offer.find({ batchId: expiredBatch.batchId }).session(session).lean();
  return { batch: expiredBatch.toJSON(), offers: expiredOffers };
}

module.exports = {
  evaluateRouteCompatibility,
  findBatchPartner,
  createBatchOffer,
  acceptBatchOffer,
  expireBatchOffer,
};
