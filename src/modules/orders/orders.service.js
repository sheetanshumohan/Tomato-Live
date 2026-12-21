const crypto = require('crypto');
const mongoose = require('mongoose');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { Offer } = require('../../models/Offer');
const { IdempotencyKey } = require('../../models/IdempotencyKey');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { AppError } = require('../../middleware/errorHandler');
const { validateTransition } = require('./orderStateMachine');

const IDEMPOTENCY_PROCESSING_TTL_MS = 15000;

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

async function claimIdempotencyKey(filter, requestHash) {
  const now = new Date();
  const processingExpiresAt = new Date(now.getTime() + IDEMPOTENCY_PROCESSING_TTL_MS);

  try {
    const record = await IdempotencyKey.create({
      ...filter,
      requestHash,
      status: 'PROCESSING',
      processingExpiresAt,
    });
    return { kind: 'CLAIMED', record };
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
            processingExpiresAt: new Date(Date.now() + IDEMPOTENCY_PROCESSING_TTL_MS),
          },
        },
        { new: true }
      );

      if (reclaimed) {
        return { kind: 'CLAIMED', record: reclaimed };
      }

      // Another worker reclaimed it concurrently; check its outcome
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

async function createOrder({ customerId, restaurantId, items, total, idempotencyKey }) {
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

  const normalizedPayload = { restaurantId, items, total: computedTotal };
  const requestHash = hashPayload(normalizedPayload);
  const filter = {
    key: idempotencyKey.trim(),
    method: 'POST',
    path: '/api/orders',
    actorId: customerId,
  };

  const claim = await claimIdempotencyKey(filter, requestHash);
  if (claim.kind === 'COMPLETED') {
    return {
      statusCode: claim.statusCode,
      body: claim.body,
    };
  }

  const idemRecord = claim.record;
  const session = await mongoose.startSession();
  try {
    let responseBody = null;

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
            status: 'PLACED',
            paymentStatus: 'PENDING',
          },
        ],
        { session }
      );

      responseBody = order.toJSON();

      await IdempotencyKey.updateOne(
        { _id: idemRecord._id },
        {
          $set: {
            status: 'COMPLETED',
            responseStatus: 201,
            responseBody,
          },
        },
        { session }
      );
    });

    return {
      statusCode: 201,
      body: responseBody,
    };
  } catch (err) {
    await IdempotencyKey.updateOne(
      { _id: idemRecord._id, status: 'PROCESSING' },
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
        { new: true, session }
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

      if (nextStatus === 'CANCELLED') {
        const cancelledOffer = await Offer.findOneAndUpdate(
          { orderId, status: 'PENDING' },
          { $set: { status: 'CANCELLED' } },
          { new: true, session }
        );
        if (cancelledOffer) {
          await User.updateOne(
            { id: cancelledOffer.riderId, reservedOrderCount: { $gt: 0 } },
            { $inc: { reservedOrderCount: -1 } },
            { session }
          );
        }
      }

      if (shouldReleaseAssignedCapacity) {
        await User.updateOne(
          { id: updatedOrder.assignedRiderId, activeOrderCount: { $gt: 0 } },
          { $inc: { activeOrderCount: -1 } },
          { session }
        );
      }

      updatedOrderJson = updatedOrder.toJSON();
    });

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
