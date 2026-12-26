const env = require('../config/env');
const { getRedisClient } = require('../config/redis');
const { AppError } = require('./errorHandler');

const RATE_LIMIT_KEY_PREFIX = 'ratelimit:';

// Atomic fixed-window counter with guaranteed TTL in a single Redis round-trip
const RATE_LIMIT_LUA = `
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
local pttl = redis.call('PTTL', KEYS[1])
if pttl < 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
  pttl = tonumber(ARGV[1])
end
return { current, pttl }
`;

function normalizeIp(rawIp) {
  if (!rawIp || typeof rawIp !== 'string') return 'unknown';
  const trimmed = rawIp.trim();
  if (trimmed.startsWith('::ffff:')) {
    return trimmed.slice(7);
  }
  if (trimmed === '::1') {
    return '127.0.0.1';
  }
  return trimmed;
}

function extractClientIp(req) {
  return normalizeIp(req.ip || req.socket?.remoteAddress || 'unknown');
}

function resolveOption(valueOrFn) {
  return typeof valueOrFn === 'function' ? valueOrFn() : valueOrFn;
}

function createRateLimiter({
  endpointKey,
  keyType = 'user',
  max,
  windowMs = () => env.RATE_LIMIT_WINDOW_MS,
  enabled = () => env.RATE_LIMIT_ENABLED,
}) {
  return async function rateLimitMiddleware(req, res, next) {
    const isEnabled = Boolean(resolveOption(enabled));
    if (!isEnabled) {
      return next();
    }

    const limit = Number(resolveOption(max));
    const windowDurationMs = Number(resolveOption(windowMs));

    const identity =
      keyType === 'user' && req.user?.id
        ? `user:${req.user.id}`
        : `ip:${extractClientIp(req)}`;

    const redisKey = `${RATE_LIMIT_KEY_PREFIX}${endpointKey}:${identity}`;

    let current;
    let pttl;
    try {
      const redis = getRedisClient();
      const result = await redis.eval(RATE_LIMIT_LUA, 1, redisKey, String(windowDurationMs));
      current = Number(result[0]);
      pttl = Math.max(0, Number(result[1]));
    } catch {
      return next(
        new AppError(
          'Rate limit verification service is temporarily unavailable',
          503,
          'RATE_LIMIT_UNAVAILABLE'
        )
      );
    }

    const remaining = Math.max(0, limit - current);
    const resetSeconds = Math.max(1, Math.ceil(pttl / 1000));

    res.setHeader('RateLimit-Limit', String(limit));
    res.setHeader('RateLimit-Remaining', String(remaining));
    res.setHeader('RateLimit-Reset', String(resetSeconds));

    if (current > limit) {
      res.setHeader('Retry-After', String(resetSeconds));
      return next(
        new AppError('Too many requests, please try again later', 429, 'RATE_LIMIT_EXCEEDED', {
          retryAfterSeconds: resetSeconds,
        })
      );
    }

    return next();
  };
}

module.exports = {
  RATE_LIMIT_KEY_PREFIX,
  normalizeIp,
  extractClientIp,
  createRateLimiter,
};
