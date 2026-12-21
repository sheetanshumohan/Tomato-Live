const crypto = require('crypto');
const mongoose = require('mongoose');

const outboxEventSchema = new mongoose.Schema(
  {
    id: {
      type: String,
      required: true,
      unique: true,
      default: () => crypto.randomUUID(),
    },
    eventType: {
      type: String,
      required: true,
    },
    aggregateType: {
      type: String,
      required: true,
    },
    aggregateId: {
      type: String,
      required: true,
    },
    dedupeKey: {
      type: String,
      default: 'default',
    },
    payload: {
      type: mongoose.Schema.Types.Mixed,
      required: true,
    },
    status: {
      type: String,
      enum: ['PENDING', 'PROCESSING', 'PROCESSED', 'FAILED'],
      default: 'PENDING',
      index: true,
    },
    attempts: {
      type: Number,
      default: 0,
    },
    leaseExpiresAt: {
      type: Date,
      default: null,
    },
    lockedBy: {
      type: String,
      default: null,
    },
    processedAt: {
      type: Date,
      default: null,
    },
  },
  {
    timestamps: true,
  }
);

outboxEventSchema.index({ eventType: 1, aggregateId: 1, dedupeKey: 1 }, { unique: true });
outboxEventSchema.index({ status: 1, leaseExpiresAt: 1, createdAt: 1 });

const OutboxEvent = mongoose.model('OutboxEvent', outboxEventSchema);

module.exports = { OutboxEvent };
