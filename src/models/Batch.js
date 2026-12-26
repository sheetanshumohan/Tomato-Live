const crypto = require('crypto');
const mongoose = require('mongoose');

const BATCH_STATUSES = ['PENDING', 'ACCEPTED', 'EXPIRED', 'CANCELLED', 'COMPLETED'];
const STOP_STATUSES = ['PENDING', 'PICKED_UP', 'DELIVERED', 'CANCELLED'];

const batchStopSchema = new mongoose.Schema(
  {
    orderId: { type: String, required: true },
    sequence: { type: Number, required: true, min: 1, max: 2 },
    location: {
      lat: { type: Number, required: true },
      lng: { type: Number, required: true },
    },
    distanceFromPrevKm: { type: Number, required: true, min: 0 },
    status: { type: String, enum: STOP_STATUSES, default: 'PENDING' },
  },
  { _id: false }
);

const batchSchema = new mongoose.Schema(
  {
    batchId: {
      type: String,
      required: true,
      unique: true,
      default: () => crypto.randomUUID(),
    },
    restaurantId: {
      type: String,
      required: true,
      index: true,
    },
    orderIds: {
      type: [String],
      required: true,
      validate: {
        validator: (v) => Array.isArray(v) && v.length === 2,
        message: 'Batch must contain exactly 2 orders',
      },
    },
    offerIds: {
      type: [String],
      required: true,
      validate: {
        validator: (v) => Array.isArray(v) && v.length === 2,
        message: 'Batch must contain exactly 2 offers',
      },
    },
    primaryOfferId: {
      type: String,
      required: true,
      index: true,
    },
    riderId: {
      type: String,
      required: true,
      index: true,
    },
    assignedRiderId: {
      type: String,
      default: null,
    },
    status: {
      type: String,
      enum: BATCH_STATUSES,
      default: 'PENDING',
      index: true,
    },
    expiresAt: {
      type: Date,
      required: true,
    },
    stops: {
      type: [batchStopSchema],
      required: true,
    },
    totalRouteDistanceKm: {
      type: Number,
      required: true,
      min: 0,
    },
    detourKm: {
      type: Number,
      required: true,
      min: 0,
    },
    expiryJobScheduledAt: {
      type: Date,
      default: null,
    },
    expiryJobGeneration: {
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

batchSchema.index(
  { orderIds: 1 },
  {
    name: 'uniq_active_batch_per_order',
    unique: true,
    partialFilterExpression: { status: { $in: ['PENDING', 'ACCEPTED'] } },
  }
);

batchSchema.index({ riderId: 1, status: 1, expiresAt: 1 });

const Batch = mongoose.model('Batch', batchSchema);

module.exports = {
  Batch,
  BATCH_STATUSES,
  STOP_STATUSES,
};
