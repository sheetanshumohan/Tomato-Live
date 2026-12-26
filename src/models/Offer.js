const crypto = require('crypto');
const mongoose = require('mongoose');

const OFFER_STATUSES = ['PENDING', 'ACCEPTED', 'EXPIRED', 'CANCELLED'];

const offerSchema = new mongoose.Schema(
  {
    offerId: {
      type: String,
      required: true,
      unique: true,
      default: () => crypto.randomUUID(),
    },
    orderId: {
      type: String,
      required: true,
    },
    riderId: {
      type: String,
      required: true,
      index: true,
    },
    status: {
      type: String,
      enum: OFFER_STATUSES,
      default: 'PENDING',
      index: true,
    },
    expiresAt: {
      type: Date,
      required: true,
    },
    attemptNumber: {
      type: Number,
      required: true,
      min: 1,
    },
    batchId: {
      type: String,
      default: null,
      index: true,
    },
    dispatchRound: {
      type: Number,
      default: 0,
    },
    expiryJobScheduledAt: {
      type: Date,
      default: null,
    },
    expiryJobGeneration: {
      type: Number,
      default: 0,
    },
    notificationSentAt: {
      type: Date,
      default: null,
    },
    nextDispatchScheduledAt: {
      type: Date,
      default: null,
    },
    nextDispatchGeneration: {
      type: Number,
      default: 0,
    },
  },
  {
    timestamps: true,
    toJSON: {
      transform(_doc, ret) {
        delete ret._id;
        delete ret.__v;
        return ret;
      },
    },
  }
);

// Enforce at most one PENDING offer per order at any time
offerSchema.index(
  { orderId: 1 },
  {
    name: 'uniq_pending_offer_per_order',
    unique: true,
    partialFilterExpression: { status: 'PENDING' },
  }
);

offerSchema.index({ orderId: 1, riderId: 1 });
offerSchema.index({ riderId: 1, status: 1, expiresAt: 1 });

const Offer = mongoose.model('Offer', offerSchema);

module.exports = {
  Offer,
  OFFER_STATUSES,
};
