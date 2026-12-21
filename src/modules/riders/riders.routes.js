const express = require('express');
const ridersController = require('./riders.controller');
const { authenticate, authorize } = require('../../middleware/auth');
const { validate } = require('../../middleware/validate');
const {
  updateLocationSchema,
  getOffersSchema,
  acceptOfferSchema,
} = require('./riders.validation');

const router = express.Router();

router.post(
  '/:id/location',
  authenticate,
  authorize('rider', 'admin'),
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
