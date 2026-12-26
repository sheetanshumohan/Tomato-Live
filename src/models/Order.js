const crypto = require('crypto');
const mongoose = require('mongoose');

const ORDER_STATUSES = ['PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED'];
const PAYMENT_STATUSES = ['PENDING', 'SUCCEEDED', 'FAILED', 'REFUNDED'];

const orderItemSchema = new mongoose.Schema(
  {
    name: { type: String, required: true, trim: true },
    quantity: { type: Number, required: true, min: 1 },
    price: { type: Number, required: true, min: 0 },
  },
  { _id: false }
);

const orderSchema = new mongoose.Schema(
  {
    id: {
      type: String,
      required: true,
      unique: true,
      default: () => crypto.randomUUID(),
    },
    customerId: {
      type: String,
      required: true,
      index: true,
    },
    restaurantId: {
      type: String,
      required: true,
      index: true,
    },
    assignedRiderId: {
      type: String,
      default: null,
      index: true,
    },
    batchId: {
      type: String,
      default: null,
      index: true,
    },
    batchStopSequence: {
      type: Number,
      default: null,
    },
    items: {
      type: [orderItemSchema],
      required: true,
      validate: {
        validator: (v) => Array.isArray(v) && v.length > 0,
        message: 'Order must contain at least one item',
      },
    },
    total: {
      type: Number,
      required: true,
      min: 0,
    },
    deliveryLocation: {
      lat: { type: Number },
      lng: { type: Number },
    },
    status: {
      type: String,
      enum: ORDER_STATUSES,
      default: 'PLACED',
      index: true,
    },
    paymentStatus: {
      type: String,
      enum: PAYMENT_STATUSES,
      default: 'PENDING',
    },
    cancellationReason: {
      type: String,
      default: null,
    },
    cancelledBy: {
      type: String,
      default: null,
    },
    capacityReleased: {
      type: Boolean,
      default: false,
    },
    dispatchGeneration: {
      type: Number,
      default: 0,
    },
    dispatchRound: {
      type: Number,
      default: 0,
    },
    dispatchRetryCount: {
      type: Number,
      default: 0,
    },
    nextDispatchRetryAt: {
      type: Date,
      default: null,
    },
    version: {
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

orderSchema.index({ customerId: 1, createdAt: -1 });
orderSchema.index({ restaurantId: 1, status: 1 });

const Order = mongoose.model('Order', orderSchema);

module.exports = {
  Order,
  ORDER_STATUSES,
  PAYMENT_STATUSES,
};
