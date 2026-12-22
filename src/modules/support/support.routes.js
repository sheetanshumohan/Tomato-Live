const express = require('express');
const supportController = require('./support.controller');
const { authenticate, authorize } = require('../../middleware/auth');
const { validate } = require('../../middleware/validate');
const { askSupportSchema } = require('./support.validation');

const router = express.Router();

router.post(
  '/ask',
  authenticate,
  authorize('customer', 'admin'),
  validate(askSupportSchema),
  supportController.ask
);

module.exports = router;
