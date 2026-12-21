const crypto = require('crypto');
const env = require('../../config/env');
const { AppError } = require('../../middleware/errorHandler');

function parseSignatureHeader(headerValue) {
  if (!headerValue || typeof headerValue !== 'string') {
    throw new AppError('Missing X-Signature header', 401, 'MISSING_SIGNATURE');
  }

  const parts = headerValue
    .split(',')
    .map((p) => p.trim())
    .filter(Boolean);

  let timestampStr = null;
  let signatureHex = null;

  for (const part of parts) {
    const eqIdx = part.indexOf('=');
    if (eqIdx === -1) {
      throw new AppError('Malformed X-Signature header', 401, 'MALFORMED_SIGNATURE');
    }
    const key = part.slice(0, eqIdx).trim();
    const val = part.slice(eqIdx + 1).trim();
    if (key === 't') {
      timestampStr = val;
    } else if (key === 'v1') {
      signatureHex = val;
    }
  }

  if (!timestampStr || !signatureHex) {
    throw new AppError('Malformed X-Signature header', 401, 'MALFORMED_SIGNATURE');
  }

  if (!/^\d+$/.test(timestampStr)) {
    throw new AppError('Invalid signature timestamp', 401, 'MALFORMED_SIGNATURE');
  }

  const timestamp = Number.parseInt(timestampStr, 10);
  if (!Number.isSafeInteger(timestamp) || timestamp <= 0) {
    throw new AppError('Invalid signature timestamp', 401, 'MALFORMED_SIGNATURE');
  }

  if (!/^[0-9a-fA-F]{64}$/.test(signatureHex)) {
    throw new AppError('Malformed signature digest', 401, 'MALFORMED_SIGNATURE');
  }

  return {
    timestamp,
    signatureHex: signatureHex.toLowerCase(),
  };
}

function verifyWebhookSignature({
  signatureHeader,
  rawBody,
  secret = env.PAYMENT_WEBHOOK_SECRET,
  toleranceSeconds = env.PAYMENT_WEBHOOK_TOLERANCE_SECONDS,
  nowSeconds = Math.floor(Date.now() / 1000),
}) {
  if (!secret) {
    throw new AppError('Webhook verification is not configured', 500, 'WEBHOOK_CONFIG_ERROR');
  }

  if (!Buffer.isBuffer(rawBody) && typeof rawBody !== 'string') {
    throw new AppError('Raw request body is required for signature verification', 400, 'MISSING_RAW_BODY');
  }

  const { timestamp, signatureHex } = parseSignatureHeader(signatureHeader);

  const ageSeconds = nowSeconds - timestamp;
  if (ageSeconds > toleranceSeconds) {
    throw new AppError('Webhook timestamp is outside allowed tolerance (expired)', 401, 'WEBHOOK_TIMESTAMP_EXPIRED');
  }
  if (ageSeconds < -toleranceSeconds) {
    throw new AppError('Webhook timestamp is too far in the future', 401, 'WEBHOOK_TIMESTAMP_FUTURE');
  }

  const rawBuffer = Buffer.isBuffer(rawBody) ? rawBody : Buffer.from(rawBody, 'utf8');
  const signedPayload = Buffer.concat([Buffer.from(`${timestamp}.`, 'utf8'), rawBuffer]);

  const expectedHex = crypto
    .createHmac('sha256', secret)
    .update(signedPayload)
    .digest('hex');

  const actualBuf = Buffer.from(signatureHex, 'hex');
  const expectedBuf = Buffer.from(expectedHex, 'hex');

  if (actualBuf.length !== expectedBuf.length || !crypto.timingSafeEqual(actualBuf, expectedBuf)) {
    throw new AppError('Invalid webhook signature', 401, 'INVALID_SIGNATURE');
  }

  return { verified: true, timestamp };
}

module.exports = {
  parseSignatureHeader,
  verifyWebhookSignature,
};
