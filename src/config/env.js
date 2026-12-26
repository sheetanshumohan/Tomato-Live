const dotenv = require('dotenv');
const { z } = require('zod');

dotenv.config();

const DEV_FALLBACK_JWT_SECRET = 'dev_jwt_secret_change_in_production';

const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  PORT: z.coerce.number().int().positive().default(3000),
  MONGO_URI: z.string().min(1).default('mongodb://127.0.0.1:27018/tomato_live?replicaSet=rs0'),
  REDIS_URL: z.string().min(1).default('redis://127.0.0.1:6379'),
  JWT_SECRET: z.string().min(8).optional(),
  JWT_EXPIRES_IN: z.string().default('7d'),
  ENABLE_EVAL_ACTORS: z
    .string()
    .optional()
    .transform((val) => val === 'true' || val === '1'),
  PAYMENT_WEBHOOK_SECRET: z.string().min(8).optional(),
  PAYMENT_WEBHOOK_TOLERANCE_SECONDS: z.coerce.number().int().positive().default(300),

  // Phase 2: Location & Dispatch configuration
  DISPATCH_SEARCH_RADIUS_KM: z.coerce.number().positive().default(10),
  DISPATCH_MAX_SEARCH_RADIUS_KM: z.coerce.number().positive().default(15),
  DISPATCH_SURGE_ENABLED: z
    .string()
    .optional()
    .transform((val) => (val === undefined ? true : val !== 'false' && val !== '0')),
  DISPATCH_SURGE_ELEVATED_RATIO: z.coerce.number().positive().default(1.5),
  DISPATCH_SURGE_HIGH_RATIO: z.coerce.number().positive().default(2.5),
  DISPATCH_SURGE_ELEVATED_MULTIPLIER: z.coerce.number().min(1).default(1.25),
  DISPATCH_SURGE_HIGH_MULTIPLIER: z.coerce.number().min(1).default(1.5),

  // Phase 5.3: Two-Order Rider Batching
  DISPATCH_BATCHING_ENABLED: z
    .string()
    .optional()
    .transform((val) => (val === undefined ? true : val !== 'false' && val !== '0')),
  DISPATCH_BATCH_MAX_STOP_GAP_KM: z.coerce.number().positive().default(3),
  DISPATCH_BATCH_MAX_DETOUR_KM: z.coerce.number().positive().default(3),
  RIDER_HEARTBEAT_TTL_SECONDS: z.coerce.number().int().positive().default(60),
  OFFER_EXPIRY_MS: z.coerce.number().int().positive().default(30000),
  OUTBOX_POLL_INTERVAL_MS: z.coerce.number().int().positive().default(500),
  OUTBOX_LEASE_MS: z.coerce.number().int().positive().default(10000),
  DISPATCH_RETRY_DELAY_MS: z.coerce.number().int().positive().default(3000),
  DISPATCH_MAX_RETRY_DELAY_MS: z.coerce.number().int().positive().default(30000),

  // Phase 3.1: Real-time tracking & ETA
  AVERAGE_RIDER_SPEED_KMH: z.coerce.number().positive().default(25),
  SSE_HEARTBEAT_INTERVAL_MS: z.coerce.number().int().positive().default(15000),
  SSE_TICKET_TTL_SECONDS: z.coerce.number().int().positive().default(60),
  SOCKET_ALLOWED_ORIGINS: z.string().optional(),
  RIDER_SYNC_MAX_RETRIES: z.coerce.number().int().min(0).max(10).default(3),
  RIDER_SYNC_RETRY_DELAY_MS: z.coerce.number().int().positive().default(150),

  // Phase 3.3: AI Customer Support
  AI_API_KEY: z.string().optional(),
  AI_MODEL: z.string().default('gpt-4o-mini'),
  AI_BASE_URL: z.string().url().default('https://api.openai.com/v1'),
  AI_TIMEOUT_MS: z.coerce.number().int().positive().default(15000),
  AI_MAX_TOOL_ITERATIONS: z.coerce.number().int().min(1).max(10).default(4),
  AI_MAX_TOOL_CALLS: z.coerce.number().int().min(1).max(30).default(8),
  SUPPORT_PREP_DELAY_THRESHOLD_SECONDS: z.coerce.number().int().positive().default(900),
  SUPPORT_DISPATCH_DELAY_THRESHOLD_SECONDS: z.coerce.number().int().positive().default(120),
  SUPPORT_PICKUP_DELAY_THRESHOLD_SECONDS: z.coerce.number().int().positive().default(600),
  SUPPORT_DELIVERY_DELAY_BUFFER_SECONDS: z.coerce.number().int().positive().default(300),

  // Phase 5.1: Redis-backed API Rate Limiting
  TRUST_PROXY: z
    .string()
    .optional()
    .transform((val) => {
      if (val === undefined || val === '') return undefined;
      if (val === 'true') return true;
      if (val === 'false') return false;
      const num = Number(val);
      return Number.isNaN(num) ? val : num;
    }),
  RATE_LIMIT_ENABLED: z
    .string()
    .optional()
    .transform((val) => (val === undefined ? true : val !== 'false' && val !== '0')),
  RATE_LIMIT_WINDOW_MS: z.coerce.number().int().positive().default(60000),
  RATE_LIMIT_LOGIN_MAX: z.coerce.number().int().positive().default(20),
  RATE_LIMIT_REGISTER_MAX: z.coerce.number().int().positive().default(20),
  RATE_LIMIT_ORDERS_MAX: z.coerce.number().int().positive().default(20),
  RATE_LIMIT_SUPPORT_MAX: z.coerce.number().int().positive().default(10),
  RATE_LIMIT_RIDER_LOCATION_MAX: z.coerce.number().int().positive().default(20),
}).superRefine((data, ctx) => {
  if (data.DISPATCH_MAX_SEARCH_RADIUS_KM < data.DISPATCH_SEARCH_RADIUS_KM) {
    ctx.addIssue({
      code: 'custom',
      path: ['DISPATCH_MAX_SEARCH_RADIUS_KM'],
      message: 'DISPATCH_MAX_SEARCH_RADIUS_KM must be >= DISPATCH_SEARCH_RADIUS_KM',
    });
  }
  if (data.DISPATCH_SURGE_HIGH_RATIO < data.DISPATCH_SURGE_ELEVATED_RATIO) {
    ctx.addIssue({
      code: 'custom',
      path: ['DISPATCH_SURGE_HIGH_RATIO'],
      message: 'DISPATCH_SURGE_HIGH_RATIO must be >= DISPATCH_SURGE_ELEVATED_RATIO',
    });
  }
  if (data.DISPATCH_SURGE_HIGH_MULTIPLIER < data.DISPATCH_SURGE_ELEVATED_MULTIPLIER) {
    ctx.addIssue({
      code: 'custom',
      path: ['DISPATCH_SURGE_HIGH_MULTIPLIER'],
      message: 'DISPATCH_SURGE_HIGH_MULTIPLIER must be >= DISPATCH_SURGE_ELEVATED_MULTIPLIER',
    });
  }
});

function validateEnv(rawEnv = process.env) {
  return envSchema.safeParse(rawEnv);
}

const parsed = validateEnv(process.env);

if (!parsed.success) {
  console.error('Invalid environment configuration:', parsed.error.flatten().fieldErrors);
  process.exit(1);
}

const config = parsed.data;

if (config.NODE_ENV === 'production') {
  const isLocalUri = (uri) => /\b(localhost|127\.0\.0\.1|::1)\b/i.test(uri || '');
  if (!process.env.MONGO_URI || isLocalUri(config.MONGO_URI)) {
    console.error('FATAL: Production requires an explicit non-local MONGO_URI (MongoDB Atlas).');
    process.exit(1);
  }
  if (!process.env.REDIS_URL || isLocalUri(config.REDIS_URL)) {
    console.error('FATAL: Production requires an explicit non-local REDIS_URL (Render Key Value).');
    process.exit(1);
  }
  if (!config.JWT_SECRET || config.JWT_SECRET === DEV_FALLBACK_JWT_SECRET || config.JWT_SECRET.length < 32) {
    console.error('FATAL: Production requires a strong JWT_SECRET (>= 32 characters, not the development fallback).');
    process.exit(1);
  }
  if (!config.SOCKET_ALLOWED_ORIGINS || config.SOCKET_ALLOWED_ORIGINS.trim() === '' || config.SOCKET_ALLOWED_ORIGINS.includes('*')) {
    console.error('FATAL: Production requires explicit SOCKET_ALLOWED_ORIGINS (no wildcard *).');
    process.exit(1);
  }
  if (!config.PAYMENT_WEBHOOK_SECRET || config.PAYMENT_WEBHOOK_SECRET.length < 16) {
    console.error('FATAL: Production requires PAYMENT_WEBHOOK_SECRET.');
    process.exit(1);
  }
} else {
  if (!config.JWT_SECRET) {
    config.JWT_SECRET = DEV_FALLBACK_JWT_SECRET;
  }
  if (!config.SOCKET_ALLOWED_ORIGINS) {
    config.SOCKET_ALLOWED_ORIGINS = 'http://localhost:3000,http://127.0.0.1:3000,http://localhost:5173,http://127.0.0.1:5173';
  }
  if (!config.PAYMENT_WEBHOOK_SECRET) {
    config.PAYMENT_WEBHOOK_SECRET = 'dev_webhook_secret_for_local_testing';
  }
}

config.SOCKET_ALLOWED_ORIGINS_LIST = config.SOCKET_ALLOWED_ORIGINS
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

if (config.TRUST_PROXY === undefined) {
  config.TRUST_PROXY = config.NODE_ENV === 'production' ? 1 : false;
}

config.validateEnv = validateEnv;

module.exports = config;
