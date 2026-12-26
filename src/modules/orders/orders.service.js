const crypto = require('crypto');
const mongoose = require('mongoose');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { Offer } = require('../../models/Offer');
const { Batch } = require('../../models/Batch');
const { IdempotencyKey } = require('../../models/IdempotencyKey');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { AppError } = require('../../middleware/errorHandler');
const { validateTransition } = require('./orderStateMachine');
const trackingService = require('../tracking/tracking.service');

const DEFAULT_IDEMPOTENCY_PROCESSING_TTL_MS = 15000;

function hashPayload(payload) {
  return crypto.createHash('sha256').update(JSON.stringify(payload)).digest('hex');
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForInFlightIdempotency(filter, requestHash) {
  const maxAttempts = 30;
  for (let i = 0; i < maxAttempts; i += 1) {
    await sleep(50);
    const record = await IdempotencyKey.findOne(filter);
    if (!record) {
      return { action: 'RETRY_CLAIM' };
    }
    if (record.requestHash !== requestHash) {
      throw new AppError(
        'Idempotency-Key reused with a different request payload',
        422,
        'IDEMPOTENCY_CONFLICT'
      );
    }
    if (record.status === 'COMPLETED') {
      return {
        action: 'RETURN',
        statusCode: record.responseStatus,
        body: record.responseBody,
      };
    }
    if (
      record.status === 'FAILED' ||
      (record.status === 'PROCESSING' &&
        record.processingExpiresAt &&
        record.processingExpiresAt <= new Date())
    ) {
      return { action: 'RECLAIM' };
    }
  }
  throw new AppError(
    'Concurrent request with the same Idempotency-Key is still in progress',
    409,
    'REQUEST_IN_PROGRESS'
  );
}

async function claimIdempotencyKey(
  filter,
  requestHash,
  processingTtlMs = DEFAULT_IDEMPOTENCY_PROCESSING_TTL_MS
) {
  const now = new Date();
  const processingExpiresAt = new Date(now.getTime() + processingTtlMs);
  const initialToken = crypto.randomUUID();

  try {
    const record = await IdempotencyKey.create({
      ...filter,
      requestHash,
      status: 'PROCESSING',
      processingToken: initialToken,
      processingExpiresAt,
    });
    return { kind: 'CLAIMED', record, processingToken: initialToken };
  } catch (err) {
    if (!err || err.code !== 11000) {
      throw err;
    }

    const existing = await IdempotencyKey.findOne(filter);
    if (!existing) {
      throw new AppError('Idempotency conflict', 409, 'IDEMPOTENCY_CONFLICT');
    }
    if (existing.requestHash !== requestHash) {
      throw new AppError(
        'Idempotency-Key reused with a different request payload',
        422,
        'IDEMPOTENCY_CONFLICT'
      );
    }
    if (existing.status === 'COMPLETED') {
      return {
        kind: 'COMPLETED',
        statusCode: existing.responseStatus || 201,
        body: existing.responseBody,
      };
    }

    let shouldReclaim =
      existing.status === 'FAILED' ||
      (existing.status === 'PROCESSING' &&
        existing.processingExpiresAt &&
        existing.processingExpiresAt <= now);

    if (!shouldReclaim && existing.status === 'PROCESSING') {
      const waitResult = await waitForInFlightIdempotency(filter, requestHash);
      if (waitResult.action === 'RETURN') {
        return {
          kind: 'COMPLETED',
          statusCode: waitResult.statusCode || 201,
          body: waitResult.body,
        };
      }
      shouldReclaim = waitResult.action === 'RECLAIM' || waitResult.action === 'RETRY_CLAIM';
    }

    if (shouldReclaim) {
      const newToken = crypto.randomUUID();
      const reclaimed = await IdempotencyKey.findOneAndUpdate(
        {
          ...filter,
          requestHash,
          $or: [
            { status: 'FAILED' },
            { status: 'PROCESSING', processingExpiresAt: { $lte: new Date() } },
          ],
        },
        {
          $set: {
            status: 'PROCESSING',
            processingToken: newToken,
            processingExpiresAt: new Date(Date.now() + processingTtlMs),
          },
        },
        { returnDocument: 'after' }
      );

      if (reclaimed) {
        return { kind: 'CLAIMED', record: reclaimed, processingToken: newToken };
      }

      const after = await IdempotencyKey.findOne(filter);
      if (after && after.status === 'COMPLETED') {
        return {
          kind: 'COMPLETED',
          statusCode: after.responseStatus || 201,
          body: after.responseBody,
        };
      }
    }

    throw new AppError(
      'Concurrent request with the same Idempotency-Key is still in progress',
      409,
      'REQUEST_IN_PROGRESS'
    );
  }
}

async function createOrder(
  { customerId, restaurantId, items, total, deliveryLocation, idempotencyKey },
  options = {}
) {
  if (!idempotencyKey || !idempotencyKey.trim()) {
    throw new AppError('Idempotency-Key header is required', 400, 'MISSING_IDEMPOTENCY_KEY');
  }

  const computedTotal = Number(
    items.reduce((sum, item) => sum + item.price * item.quantity, 0).toFixed(2)
  );

  if (typeof total === 'number' && Math.abs(total - computedTotal) > 0.01) {
    throw new AppError(
      `Order total (${total}) does not match computed item total (${computedTotal})`,
      400,
      'INVALID_ORDER_TOTAL'
    );
  }

  const normalizedPayload = {
    restaurantId,
    items,
    total: computedTotal,
    ...(deliveryLocation ? { deliveryLocation } : {}),
  };
  const requestHash = hashPayload(normalizedPayload);
  const filter = {
    key: idempotencyKey.trim(),
    method: 'POST',
    path: '/api/orders',
    actorId: customerId,
  };

  const processingTtlMs = options.processingTtlMs ?? DEFAULT_IDEMPOTENCY_PROCESSING_TTL_MS;
  const claim = await claimIdempotencyKey(filter, requestHash, processingTtlMs);
  if (claim.kind === 'COMPLETED') {
    return {
      statusCode: claim.statusCode,
      body: claim.body,
    };
  }

  const idemRecord = claim.record;
  const processingToken = claim.processingToken;
  const session = await mongoose.startSession();
  try {
    let responseBody = null;

    if (typeof options.onBeforeTransaction === 'function') {
      await options.onBeforeTransaction({ idemRecord, processingToken });
    }

    await session.withTransaction(async () => {
      const restaurant = await User.findOne({ id: restaurantId, role: 'restaurant' }).session(session);
      if (!restaurant) {
        throw new AppError('Restaurant not found', 404, 'RESTAURANT_NOT_FOUND');
      }

      const [order] = await Order.create(
        [
          {
            customerId,
            restaurantId,
            items,
            total: computedTotal,
            ...(deliveryLocation ? { deliveryLocation } : {}),
            status: 'PLACED',
            paymentStatus: 'PENDING',
          },
        ],
        { session }
      );

      responseBody = order.toJSON();

      // Fencing check: complete ONLY if still PROCESSING with our exact processingToken
      const completed = await IdempotencyKey.findOneAndUpdate(
        {
          _id: idemRecord._id,
          status: 'PROCESSING',
          processingToken,
        },
        {
          $set: {
            status: 'COMPLETED',
            responseStatus: 201,
            responseBody,
          },
        },
        { returnDocument: 'after', session }
      );

      if (!completed) {
        throw new AppError(
          'Idempotency lease was reclaimed by another request',
          409,
          'IDEMPOTENCY_LEASE_LOST'
        );
      }
    });

    return {
      statusCode: 201,
      body: responseBody,
    };
  } catch (err) {
    // Conditional failure update: stale worker must never clobber a reclaimed key
    await IdempotencyKey.updateOne(
      { _id: idemRecord._id, status: 'PROCESSING', processingToken },
      { $set: { status: 'FAILED' } }
    );
    throw err;
  } finally {
    await session.endSession();
  }
}

function assertOrderReadAccess(order, user) {
  if (user.role === 'admin') return;
  if (user.role === 'customer' && order.customerId === user.id) return;
  if (user.role === 'restaurant' && order.restaurantId === user.id) return;
  if (user.role === 'rider' && order.assignedRiderId === user.id) return;
  throw new AppError('You do not have access to this order', 403, 'FORBIDDEN');
}

function assertOrderActorOwnership(order, user) {
  if (user.role === 'admin') return;
  if (user.role === 'customer' && order.customerId === user.id) return;
  if (user.role === 'restaurant' && order.restaurantId === user.id) return;
  if (user.role === 'rider' && order.assignedRiderId === user.id) return;
  throw new AppError('You are not authorized to modify this order', 403, 'FORBIDDEN');
}

async function getOrderById(orderId, user) {
  const order = await Order.findOne({ id: orderId });
  if (!order) {
    throw new AppError('Order not found', 404, 'ORDER_NOT_FOUND');
  }
  assertOrderReadAccess(order, user);
  return order.toJSON();
}

async function updateOrderStatus(orderId, nextStatus, reason, user) {
  const session = await mongoose.startSession();
  let updatedOrderJson = null;
  let statusOutboxEvent = null;

  try {
    await session.withTransaction(async () => {
      const order = await Order.findOne({ id: orderId }).session(session);
      if (!order) {
        throw new AppError('Order not found', 404, 'ORDER_NOT_FOUND');
      }

      assertOrderActorOwnership(order, user);
      validateTransition(order, nextStatus, user.role);

      const updateFields = {
        status: nextStatus,
      };
      if (nextStatus === 'CANCELLED') {
        updateFields.cancellationReason = reason || 'Cancelled by actor';
        updateFields.cancelledBy = user.id;
      }

      const shouldReleaseAssignedCapacity =
        (nextStatus === 'DELIVERED' || nextStatus === 'CANCELLED') &&
        order.assignedRiderId !== null &&
        order.capacityReleased === false;

      if (shouldReleaseAssignedCapacity) {
        updateFields.capacityReleased = true;
      }

      const updatedOrder = await Order.findOneAndUpdate(
        {
          id: orderId,
          status: order.status,
          version: order.version,
        },
        {
          $set: updateFields,
          $inc: { version: 1 },
        },
        { returnDocument: 'after', session }
      );

      if (!updatedOrder) {
        throw new AppError(
          'Order status changed concurrently; please retry',
          409,
          'CONCURRENT_STATE_MODIFICATION'
        );
      }

      if (nextStatus === 'READY') {
        await OutboxEvent.create(
          [
            {
              eventType: 'ORDER_READY',
              aggregateType: 'Order',
              aggregateId: updatedOrder.id,
              dedupeKey: 'ORDER_READY',
              payload: {
                orderId: updatedOrder.id,
                restaurantId: updatedOrder.restaurantId,
                customerId: updatedOrder.customerId,
                total: updatedOrder.total,
              },
              status: 'PENDING',
            },
          ],
          { session }
        );
      }

      const [statusEv] = await OutboxEvent.create(
        [
          {
            eventType: 'ORDER_STATUS_UPDATED',
            aggregateType: 'Order',
            aggregateId: updatedOrder.id,
            dedupeKey: `v${updatedOrder.version}`,
            payload: {
              type: 'ORDER_STATUS_UPDATED',
              order_id: updatedOrder.id,
              status: updatedOrder.status,
              assigned_rider_id: updatedOrder.assignedRiderId,
              version: updatedOrder.version,
              timestamp: new Date().toISOString(),
            },
            status: 'PENDING',
          },
        ],
        { session }
      );
      statusOutboxEvent = statusEv;

      if (nextStatus === 'CANCELLED') {
        const pendingOffer = await Offer.findOne({ orderId, status: 'PENDING' }).session(session);
        if (pendingOffer && pendingOffer.batchId) {
          const cancelledBatch = await Batch.findOneAndUpdate(
            { batchId: pendingOffer.batchId, status: 'PENDING' },
            { $set: { status: 'CANCELLED' } },
            { returnDocument: 'after', session }
          );
          if (cancelledBatch) {
            const offerRes = await Offer.updateMany(
              { batchId: cancelledBatch.batchId, status: 'PENDING' },
              { $set: { status: 'CANCELLED' } },
              { session }
            );
            const releaseCount = offerRes.modifiedCount;
            if (releaseCount > 0) {
              const decReserved = await User.updateOne(
                { id: cancelledBatch.riderId, reservedOrderCount: { $gte: releaseCount } },
                { $inc: { reservedOrderCount: -releaseCount } },
                { session }
              );
              if (decReserved.matchedCount !== 1 || decReserved.modifiedCount !== 1) {
                throw new AppError(
                  `Capacity invariant violated: unable to release batch reservedOrderCount for rider ${cancelledBatch.riderId}`,
                  409,
                  'CAPACITY_INVARIANT_VIOLATION'
                );
              }
            }
          }
        } else {
          const cancelledOffer = await Offer.findOneAndUpdate(
            { orderId, status: 'PENDING' },
            { $set: { status: 'CANCELLED' } },
            { returnDocument: 'after', session }
          );
          if (cancelledOffer) {
            const decReserved = await User.updateOne(
              { id: cancelledOffer.riderId, reservedOrderCount: { $gt: 0 } },
              { $inc: { reservedOrderCount: -1 } },
              { session }
            );
            if (decReserved.matchedCount !== 1 || decReserved.modifiedCount !== 1) {
              throw new AppError(
                `Capacity invariant violated: unable to release reservedOrderCount for rider ${cancelledOffer.riderId}`,
                409,
                'CAPACITY_INVARIANT_VIOLATION'
              );
            }
          }
        }
      }

      if (updatedOrder.batchId && ['PICKED_UP', 'DELIVERED', 'CANCELLED'].includes(nextStatus)) {
        const batch = await Batch.findOne({ batchId: updatedOrder.batchId }).session(session);
        if (batch && batch.status === 'ACCEPTED') {
          const updatedStops = batch.stops.map((s) =>
            s.orderId === updatedOrder.id ? { ...s.toObject(), status: nextStatus } : s.toObject()
          );
          const allTerminal = updatedStops.every(
            (s) => s.status === 'DELIVERED' || s.status === 'CANCELLED'
          );
          await Batch.updateOne(
            { batchId: batch.batchId },
            {
              $set: {
                stops: updatedStops,
                ...(allTerminal ? { status: 'COMPLETED' } : {}),
              },
            },
            { session }
          );
        }
      }

      if (shouldReleaseAssignedCapacity) {
        const decActive = await User.updateOne(
          { id: updatedOrder.assignedRiderId, activeOrderCount: { $gt: 0 } },
          { $inc: { activeOrderCount: -1 } },
          { session }
        );
        if (decActive.matchedCount !== 1 || decActive.modifiedCount !== 1) {
          throw new AppError(
            `Capacity invariant violated: unable to release activeOrderCount for rider ${updatedOrder.assignedRiderId}`,
            409,
            'CAPACITY_INVARIANT_VIOLATION'
          );
        }
      }

      updatedOrderJson = updatedOrder.toJSON();
    });

    // Publish durable status update after commit; if Redis fails, outbox remains PENDING for background retry
    if (statusOutboxEvent) {
      try {
        await trackingService.publishTrackingEvent(
          updatedOrderJson.id,
          statusOutboxEvent.payload,
          { throwOnError: true }
        );
        await OutboxEvent.updateOne(
          { id: statusOutboxEvent.id, status: 'PENDING' },
          { $set: { status: 'PROCESSED', processedAt: new Date() } }
        );
      } catch {
        // Leave PENDING for outboxProcessor retry
      }
    }

    return updatedOrderJson;
  } finally {
    await session.endSession();
  }
}

module.exports = {
  createOrder,
  getOrderById,
  updateOrderStatus,
};
