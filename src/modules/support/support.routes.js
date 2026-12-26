const express = require('express');
const env = require('../../config/env');
const supportController = require('./support.controller');
const { authenticate, authorize } = require('../../middleware/auth');
const { createRateLimiter } = require('../../middleware/rateLimiter');
const { validate } = require('../../middleware/validate');
const { askSupportSchema } = require('./support.validation');

const router = express.Router();

const supportAskLimiter = createRateLimiter({
  endpointKey: 'support:ask',
  keyType: 'user',
  max: () => env.RATE_LIMIT_SUPPORT_MAX,
});

router.post(
  '/ask',
  authenticate,
  authorize('customer', 'admin'),
  supportAskLimiter,
  validate(askSupportSchema),
  supportController.ask
);

module.exports = router;
