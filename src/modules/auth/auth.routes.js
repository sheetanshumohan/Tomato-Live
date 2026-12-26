const express = require('express');
const env = require('../../config/env');
const authController = require('./auth.controller');
const { validate } = require('../../middleware/validate');
const { authenticate } = require('../../middleware/auth');
const { createRateLimiter } = require('../../middleware/rateLimiter');
const { registerSchema, loginSchema } = require('./auth.validation');

const router = express.Router();

const registerLimiter = createRateLimiter({
  endpointKey: 'auth:register',
  keyType: 'ip',
  max: () => env.RATE_LIMIT_REGISTER_MAX,
});

const loginLimiter = createRateLimiter({
  endpointKey: 'auth:login',
  keyType: 'ip',
  max: () => env.RATE_LIMIT_LOGIN_MAX,
});

router.post('/register', registerLimiter, validate(registerSchema), authController.register);
router.post('/login', loginLimiter, validate(loginSchema), authController.login);
router.get('/me', authenticate, authController.me);

module.exports = router;
