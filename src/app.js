const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const swaggerUi = require('swagger-ui-express');
const env = require('./config/env');
const openApiSpec = require('./docs/openapi');
const { getDBStatus } = require('./config/db');
const { getRedisStatus } = require('./config/redis');
const { notFoundHandler, errorHandler } = require('./middleware/errorHandler');

const authRoutes = require('./modules/auth/auth.routes');
const ordersRoutes = require('./modules/orders/orders.routes');
const ridersRoutes = require('./modules/riders/riders.routes');
const paymentsRoutes = require('./modules/payments/payments.routes');
const supportRoutes = require('./modules/support/support.routes');
const evalRoutes = require('./modules/eval/eval.routes');

const app = express();
app.set('trust proxy', env.TRUST_PROXY);

const allowedOrigins = (env.SOCKET_ALLOWED_ORIGINS || '')
  .split(',')
  .map((o) => o.trim())
  .filter(Boolean);

app.use(helmet());
app.use(
  cors({
    origin(origin, callback) {
      if (!origin || env.NODE_ENV !== 'production' || allowedOrigins.includes(origin)) {
        return callback(null, true);
      }
      return callback(new Error('CORS origin not allowed'));
    },
    credentials: true,
  })
);
app.use(
  express.json({
    limit: '1mb',
    verify: (req, _res, buf) => {
      if (
        req.originalUrl === '/api/payments/webhook' ||
        req.originalUrl.startsWith('/api/payments/webhook?')
      ) {
        req.rawBody = buf;
      }
    },
  })
);

app.get('/health', async (_req, res) => {
  const mongodb = getDBStatus();
  const redis = await getRedisStatus();
  const healthy = mongodb === 'connected' && redis === 'connected';

  return res.status(healthy ? 200 : 503).json({
    status: healthy ? 'ok' : 'degraded',
    service: 'tomato-live-api',
    mongodb,
    redis,
    timestamp: new Date().toISOString(),
  });
});

app.get('/docs/openapi.json', (_req, res) => {
  return res.status(200).json(openApiSpec);
});
const swaggerHtmlHandler = swaggerUi.setup(openApiSpec);
app.get('/docs', (req, res, next) => {
  if (req.originalUrl === '/docs' || req.originalUrl.startsWith('/docs?')) {
    const html = swaggerUi
      .generateHTML(openApiSpec)
      .replace(/(href|src)="\.\/swagger-ui/g, '$1="/docs/swagger-ui');
    return res.status(200).type('html').send(html);
  }
  return next();
});
app.use('/docs', swaggerUi.serve, swaggerHtmlHandler);

app.use('/api/auth', authRoutes);
app.use('/api/orders', ordersRoutes);
app.use('/api/riders', ridersRoutes);
app.use('/api/payments', paymentsRoutes);
app.use('/api/support', supportRoutes);

if (env.ENABLE_EVAL_ACTORS) {
  app.use('/api/eval', evalRoutes);
}

app.use(notFoundHandler);
app.use(errorHandler);

module.exports = app;
