const { verifyWebhookSignature } = require('./webhookSignature.service');
const paymentsService = require('./payments.service');

function verifySignatureMiddleware(req, _res, next) {
  try {
    verifyWebhookSignature({
      signatureHeader: req.get('X-Signature'),
      rawBody: req.rawBody,
    });
    return next();
  } catch (err) {
    return next(err);
  }
}

async function handleWebhook(req, res, next) {
  try {
    const result = await paymentsService.processPaymentWebhook(req.body);
    return res.status(200).json(result);
  } catch (err) {
    return next(err);
  }
}

module.exports = {
  verifySignatureMiddleware,
  handleWebhook,
};
