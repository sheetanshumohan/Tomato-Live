const express = require('express');
const paymentsController = require('./payments.controller');
const { validate } = require('../../middleware/validate');
const { paymentWebhookSchema } = require('./payments.validation');

const router = express.Router();

router.post(
  '/webhook',
  paymentsController.verifySignatureMiddleware,
  validate(paymentWebhookSchema),
  paymentsController.handleWebhook
);

module.exports = router;
