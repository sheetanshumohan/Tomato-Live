const crypto = require('crypto');
const { Order } = require('../../models/Order');
const { User } = require('../../models/User');
const { Offer } = require('../../models/Offer');
const { IdempotencyKey } = require('../../models/IdempotencyKey');
const { OutboxEvent } = require('../../models/OutboxEvent');
const { AppError } = require('../../middleware/errorHandler');
const { validateTransition } = require('./orderStateMachine');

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
      return null;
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
        statusCode: record.responseStatus,
        body: record.responseBody,
      };
    }
    if (record.status === 'FAILED') {
      throw new AppError(
        'Previous request with this Idempotency-Key failed; please use a new key',
        409,
        'IDEMPOTENCY_PREVIOUS_FAILURE'
      );
    }
  }
  throw new AppError(
    'Concurrent request with the same Idempotency-Key is still in progress',
    409,
    'REQUEST_IN_PROGRESS'
  );
}

async function createOrder({ customerId, restaurantId, items, total, idempotencyKey }) {
  if (!idempotencyKey || !idempotencyKey.trim()) {
    throw new AppError('Idempotency-Key header is required', 400, 'MISSING_IDEMPOTENCY_KEY');
  }

  const computedTotal =
    typeof total === 'number'
      ? total
      : items.reduce((sum, item) => sum + item.price * item.quantity, 0);

  const normalizedPayload = { restaurantId, items, total: computedTotal };
  const requestHash = hashPayload(normalizedPayload);
  const filter = {
    key: idempotencyKey.trim(),
    method: 'POST',
    path: '/api/orders',
    actorId: customerId,
  };

  let idemRecord;
  try {
    idemRecord = await IdempotencyKey.create({
      ...filter,
      requestHash,
      status: 'PROCESSING',
    });
  } catch (err) {
    if (err && err.code === 11000) {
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
          statusCode: existing.responseStatus || 201,
          body: existing.responseBody,
        };
      }
      if (existing.status === 'PROCESSING') {
        const result = await waitForInFlightIdempotency(filter, requestHash);
        if (result) return result;
      }
      throw new AppError(
        'Previous request with this Idempotency-Key failed; please use a new key',
        409,
        'IDEMPOTENCY_PREVIOUS_FAILURE'
      );
    }
    throw err;
  }

  try {
    const restaurant = await User.findOne({ id: restaurantId, role: 'restaurant' });
    if (!restaurant) {
      throw new AppError('Restaurant not found', 404, 'RESTAURANT_NOT_FOUND');
    }

    const order = await Order.create({
      customerId,
      restaurantId,
      items,
      total: computedTotal,
      status: 'PLACED',
      paymentStatus: 'PENDING',
    });

    const responseBody = order.toJSON();

    await IdempotencyKey.updateOne(
      { _id: idemRecord._id },
      {
        $set: {
          status: 'COMPLETED',
          responseStatus: 201,
          responseBody,
        },
      }
    );

    return {
      statusCode: 201,
      body: responseBody,
    };
  } catch (err) {
    await IdempotencyKey.updateOne(
      { _id: idemRecord._id },
      { $set: { status: 'FAILED' } }
    );
    throw err;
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
  const order = await Order.findOne({ id: orderId });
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
    { new: true }
  );

  if (!updatedOrder) {
    throw new AppError(
      'Order status changed concurrently; please retry',
      409,
      'CONCURRENT_STATE_MODIFICATION'
    );
  }

  if (nextStatus === 'READY') {
    try {
      await OutboxEvent.create({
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
      });
    } catch (err) {
      // Ignore duplicate outbox event if already created for this order
      if (!err || err.code !== 11000) {
        throw err;
      }
    }
  }

  if (nextStatus === 'CANCELLED') {
    // Release any PENDING offer's reserved capacity at most once
    const cancelledOffer = await Offer.findOneAndUpdate(
      { orderId, status: 'PENDING' },
      { $set: { status: 'CANCELLED' } },
      { new: true }
    );
    if (cancelledOffer) {
      await User.updateOne(
        { id: cancelledOffer.riderId, reservedOrderCount: { $gt: 0 } },
        { $inc: { reservedOrderCount: -1 } }
      );
    }
  }

  if (nextStatus === 'DELIVERED' || nextStatus === 'CANCELLED') {
    // Release assigned rider's active capacity at most once
    const releasedOrder = await Order.findOneAndUpdate(
      {
        id: orderId,
        assignedRiderId: { $ne: null },
        capacityReleased: false,
      },
      { $set: { capacityReleased: true } },
      { new: true }
    );
    if (releasedOrder && releasedOrder.assignedRiderId) {
      await User.updateOne(
        { id: releasedOrder.assignedRiderId, activeOrderCount: { $gt: 0 } },
        { $inc: { activeOrderCount: -1 } }
      );
    }
  }

  return updatedOrder.toJSON();
}

module.exports = {
  createOrder,
  getOrderById,
  updateOrderStatus,
};
