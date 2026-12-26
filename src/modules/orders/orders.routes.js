const express = require('express');
const env = require('../../config/env');
const ordersController = require('./orders.controller');
const trackingController = require('../tracking/tracking.controller');
const { authenticate, authorize } = require('../../middleware/auth');
const { createRateLimiter } = require('../../middleware/rateLimiter');
const { validate } = require('../../middleware/validate');
const {
  createOrderSchema,
  getOrderSchema,
  updateOrderStatusSchema,
} = require('./orders.validation');

const router = express.Router();

const createOrderLimiter = createRateLimiter({
  endpointKey: 'orders:create',
  keyType: 'user',
  max: () => env.RATE_LIMIT_ORDERS_MAX,
});

router.post(
  '/',
  authenticate,
  authorize('customer', 'admin'),
  createOrderLimiter,
  validate(createOrderSchema),
  ordersController.createOrder
);

router.get(
  '/:id/track',
  validate(getOrderSchema),
  trackingController.streamOrderTracking
);

router.post(
  '/:id/track-ticket',
  authenticate,
  validate(getOrderSchema),
  trackingController.createTrackTicket
);

router.get(
  '/:id',
  authenticate,
  validate(getOrderSchema),
  ordersController.getOrder
);

router.post(
  '/:id/status',
  authenticate,
  validate(updateOrderStatusSchema),
  ordersController.updateOrderStatus
);

module.exports = router;
