const express = require('express');
const env = require('../../config/env');
const ridersController = require('./riders.controller');
const { authenticate, authorize } = require('../../middleware/auth');
const { createRateLimiter } = require('../../middleware/rateLimiter');
const { validate } = require('../../middleware/validate');
const {
  updateLocationSchema,
  getOffersSchema,
  acceptOfferSchema,
} = require('./riders.validation');

const router = express.Router();

const riderLocationLimiter = createRateLimiter({
  endpointKey: 'riders:location',
  keyType: 'user',
  max: () => env.RATE_LIMIT_RIDER_LOCATION_MAX,
});

router.post(
  '/:id/location',
  authenticate,
  authorize('rider', 'admin'),
  riderLocationLimiter,
  validate(updateLocationSchema),
  ridersController.updateLocation
);

router.get(
  '/:id/offers',
  authenticate,
  authorize('rider', 'admin'),
  validate(getOffersSchema),
  ridersController.getOffers
);

router.post(
  '/:id/offers/:offerId/accept',
  authenticate,
  authorize('rider', 'admin'),
  validate(acceptOfferSchema),
  ridersController.acceptOffer
);

module.exports = router;
