const dotenv = require('dotenv');
const { z } = require('zod');

dotenv.config();

const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  PORT: z.coerce.number().int().positive().default(3000),
  MONGO_URI: z.string().min(1).default('mongodb://127.0.0.1:27018/tomato_live?replicaSet=rs0'),
  REDIS_URL: z.string().min(1).default('redis://127.0.0.1:6379'),
  JWT_SECRET: z.string().min(8).default('dev_jwt_secret_change_in_production'),
  JWT_EXPIRES_IN: z.string().default('7d'),
  ENABLE_EVAL_ACTORS: z
    .string()
    .optional()
    .transform((val) => val === 'true' || val === '1'),
  WEBHOOK_SECRET: z.string().default('whsec_aiopen_r2_test'),

  // Phase 2: Location & Dispatch configuration
  DISPATCH_SEARCH_RADIUS_KM: z.coerce.number().positive().default(10),
  RIDER_HEARTBEAT_TTL_SECONDS: z.coerce.number().int().positive().default(60),
  OFFER_EXPIRY_MS: z.coerce.number().int().positive().default(30000),
  OUTBOX_POLL_INTERVAL_MS: z.coerce.number().int().positive().default(500),
  OUTBOX_LEASE_MS: z.coerce.number().int().positive().default(10000),
  DISPATCH_RETRY_DELAY_MS: z.coerce.number().int().positive().default(3000),
});

const parsed = envSchema.safeParse(process.env);

if (!parsed.success) {
  console.error('Invalid environment configuration:', parsed.error.flatten().fieldErrors);
  process.exit(1);
}

module.exports = parsed.data;
