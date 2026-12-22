const crypto = require('crypto');
const mongoose = require('mongoose');
const { Order } = require('../../models/Order');
const { WebhookEvent } = require('../../models/WebhookEvent');
const { AppError } = require('../../middleware/errorHandler');

function toMinorUnits(amount) {
  if (typeof amount !== 'number' || !Number.isFinite(amount) || amount <= 0) {
    throw new AppError(
      'Payment amount must be a finite positive number',
      400,
      'PAYMENT_AMOUNT_MISMATCH'
    );
  }
  const scaled = amount * 100;
  const paise = Math.round(scaled);
  if (Math.abs(scaled - paise) > 1e-9) {
    throw new AppError(
      'Payment amount must have at most two decimal places',
      400,
      'PAYMENT_AMOUNT_MISMATCH'
    );
  }
  return paise;
}

function computePayloadHash(event) {
  const canonical = JSON.stringify({
    id: event.id,
    type: event.type,
    data: {
      order_id: event.data.order_id,
      amount: event.data.amount,
    },
  });
  return crypto.createHash('sha256').update(canonical).digest('hex');
}

async function processPaymentWebhook(event) {
  if (event.type !== 'payment.succeeded') {
    throw new AppError(
      `Unsupported payment webhook event type: ${event.type}`,
      400,
      'UNSUPPORTED_EVENT_TYPE'
    );
  }

  const incomingPaise = toMinorUnits(event.data.amount);
  const payloadHash = computePayloadHash(event);
  const session = await mongoose.startSession();

  try {
    let outcome = null;

    await session.withTransaction(async () => {
      const existing = await WebhookEvent.findOne({ eventId: event.id }).session(session);
      if (existing) {
        if (existing.payloadHash !== payloadHash) {
          throw new AppError(
            'Webhook event ID reused with a different payload',
            409,
            'WEBHOOK_EVENT_CONFLICT'
          );
        }
        outcome = {
          status: 'ok',
          duplicate: true,
          eventId: event.id,
          orderId: existing.orderId,
          paymentStatus: 'SUCCEEDED',
        };
        return;
      }

      await WebhookEvent.create(
        [
          {
            eventId: event.id,
            eventType: event.type,
            orderId: event.data.order_id,
            payloadHash,
            status: 'PROCESSED',
          },
        ],
        { session }
      );

      const order = await Order.findOne({ id: event.data.order_id }).session(session);
      if (!order) {
        throw new AppError('Order not found', 404, 'ORDER_NOT_FOUND');
      }

      const expectedPaise = Math.round(order.total * 100);
      if (incomingPaise !== expectedPaise) {
        throw new AppError(
          'Payment amount does not match order total',
          400,
          'PAYMENT_AMOUNT_MISMATCH'
        );
      }

      if (order.paymentStatus !== 'SUCCEEDED') {
        await Order.updateOne(
          { id: order.id, paymentStatus: { $ne: 'SUCCEEDED' } },
          {
            $set: { paymentStatus: 'SUCCEEDED' },
            $inc: { version: 1 },
          },
          { session }
        );
      }

      outcome = {
        status: 'ok',
        duplicate: false,
        eventId: event.id,
        orderId: order.id,
        paymentStatus: 'SUCCEEDED',
      };
    });

    return outcome;
  } catch (err) {
    // Handle concurrent duplicate WebhookEvent insert race (unique index 11000)
    if (err && err.code === 11000) {
      const existing = await WebhookEvent.findOne({ eventId: event.id }).lean();
      if (existing) {
        if (existing.payloadHash !== payloadHash) {
          throw new AppError(
            'Webhook event ID reused with a different payload',
            409,
            'WEBHOOK_EVENT_CONFLICT'
          );
        }
        return {
          status: 'ok',
          duplicate: true,
          eventId: event.id,
          orderId: existing.orderId,
          paymentStatus: 'SUCCEEDED',
        };
      }
    }
    throw err;
  } finally {
    await session.endSession();
  }
}

module.exports = {
  toMinorUnits,
  computePayloadHash,
  processPaymentWebhook,
};
