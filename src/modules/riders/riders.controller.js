const ridersService = require('./riders.service');
const dispatchService = require('../dispatch/dispatch.service');

async function updateLocation(req, res, next) {
  try {
    const result = await ridersService.updateRiderLocation(req.params.id, req.body, req.user);
    return res.status(200).json(result);
  } catch (err) {
    return next(err);
  }
}

async function getOffers(req, res, next) {
  try {
    const result = await ridersService.getRiderPendingOffers(req.params.id, req.user);
    return res.status(200).json(result);
  } catch (err) {
    return next(err);
  }
}

async function acceptOffer(req, res, next) {
  try {
    ridersService.assertRiderSelfOrAdmin(req.params.id, req.user);
    const result = await dispatchService.acceptOffer(req.params.id, req.params.offerId);
    return res.status(200).json(result);
  } catch (err) {
    return next(err);
  }
}

module.exports = {
  updateLocation,
  getOffers,
  acceptOffer,
};
