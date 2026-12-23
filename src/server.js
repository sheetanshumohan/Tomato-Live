const http = require('http');
const env = require('./config/env');
const { connectDB, disconnectDB } = require('./config/db');
const { connectRedis, disconnectRedis } = require('./config/redis');
const { initSocketIO, closeSocketIO } = require('./modules/tracking/socket');
const { closeTrackingSubscriber } = require('./modules/tracking/tracking.service');
const app = require('./app');

let server;

async function startServer() {
  await connectDB();
  console.log('[API] MongoDB connected');

  await connectRedis();
  console.log('[API] Redis connected');

  server = http.createServer(app);
  initSocketIO(server);

  server.listen(env.PORT, '0.0.0.0', () => {
    console.log(`[API] Tomato Live server listening on 0.0.0.0:${env.PORT} (${env.NODE_ENV})`);
  });
}

async function shutdown(signal) {
  console.log(`[API] Received ${signal}, shutting down gracefully...`);
  try {
    await closeSocketIO();
    await closeTrackingSubscriber();
    if (server) {
      await new Promise((resolve) => server.close(resolve));
      console.log('[API] HTTP server closed');
    }
    await disconnectDB();
    console.log('[API] MongoDB disconnected');
    await disconnectRedis();
    console.log('[API] Redis disconnected');
    process.exit(0);
  } catch (err) {
    console.error('[API] Error during shutdown:', err);
    process.exit(1);
  }
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

startServer().catch((err) => {
  console.error('[API] Failed to start server:', err);
  process.exit(1);
});
