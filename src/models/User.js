const crypto = require('crypto');
const mongoose = require('mongoose');

const ROLES = ['customer', 'restaurant', 'rider', 'admin'];

const userSchema = new mongoose.Schema(
  {
    id: {
      type: String,
      required: true,
      unique: true,
      default: () => crypto.randomUUID(),
    },
    name: {
      type: String,
      required: true,
      trim: true,
    },
    email: {
      type: String,
      required: true,
      unique: true,
      lowercase: true,
      trim: true,
    },
    passwordHash: {
      type: String,
      required: true,
      select: false,
    },
    role: {
      type: String,
      enum: ROLES,
      required: true,
      index: true,
    },
    riderCapacity: {
      type: Number,
      default: 2,
      min: 1,
    },
    activeOrderCount: {
      type: Number,
      default: 0,
      min: 0,
    },
    reservedOrderCount: {
      type: Number,
      default: 0,
      min: 0,
    },
    isAvailable: {
      type: Boolean,
      default: true,
      index: true,
    },
    location: {
      lat: { type: Number },
      lng: { type: Number },
    },
    isEvalActor: {
      type: Boolean,
      default: false,
    },
  },
  {
    timestamps: true,
    toJSON: {
      transform(_doc, ret) {
        delete ret._id;
        delete ret.__v;
        delete ret.passwordHash;
        return ret;
      },
    },
  }
);

const User = mongoose.model('User', userSchema);

module.exports = {
  User,
  ROLES,
};
