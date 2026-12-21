const env = require('../../config/env');
const { verifyToken } = require('../../utils/jwt');
const { AppError } = require('../../middleware/errorHandler');
const trackingService = require('./tracking.service');

async function authenticateSseRequest(req) {
  const authHeader = req.headers.authorization;
  if (authHeader && authHeader.startsWith('Bearer ')) {
    const token = authHeader.slice(7).trim();
    if (!token) {
      throw new AppError('Authentication token missing', 401, 'UNAUTHORIZED');
    }
    try {
      const decoded = verifyToken(token);
      return {
        id: decoded.sub || decoded.id,
        role: decoded.role,
        email: decoded.email,
      };
    } catch {
      throw new AppError('Invalid or expired authentication token', 401, 'INVALID_TOKEN');
    }
  }

  const ticket = typeof req.query.ticket === 'string' ? req.query.ticket.trim() : '';
  if (ticket) {
    const user = await trackingService.consumeSseTicket(ticket);
    if (!user) {
      throw new AppError('Invalid or expired SSE ticket', 401, 'INVALID_TICKET');
    }
    return user;
  }

  throw new AppError('Authentication required', 401, 'UNAUTHORIZED');
}

async function createTrackTicket(req, res, next) {
  try {
    // Verify order access before issuing a single-use SSE ticket
    await trackingService.getInitialTrackingSnapshot(req.params.id, req.user);
    const ticket = await trackingService.createSseTicket(req.user);
    return res.status(201).json({
      ticket,
      expiresInSeconds: env.SSE_TICKET_TTL_SECONDS,
    });
  } catch (err) {
    return next(err);
  }
}

async function streamOrderTracking(req, res, next) {
  try {
    const user = await authenticateSseRequest(req);
    const orderId = req.params.id;
    const snapshot = await trackingService.getInitialTrackingSnapshot(orderId, user);

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no');
    if (typeof res.flushHeaders === 'function') {
      res.flushHeaders();
    }

    let closed = false;
    const writeEvent = (eventName, data) => {
      if (closed || res.writableEnded) return;
      res.write(`event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`);
    };

    // Send initial tracking snapshot immediately
    writeEvent(snapshot.type, snapshot);

    let unsubscribe = null;
    const heartbeatTimer = setInterval(() => {
      if (!closed && !res.writableEnded) {
        res.write(': heartbeat\n\n');
      }
    }, env.SSE_HEARTBEAT_INTERVAL_MS);

    const cleanup = async () => {
      if (closed) return;
      closed = true;
      clearInterval(heartbeatTimer);
      if (unsubscribe) {
        const fn = unsubscribe;
        unsubscribe = null;
        await fn();
      }
      if (!res.writableEnded) {
        res.end();
      }
    };

    req.on('aborted', cleanup);
    res.on('close', cleanup);
    if (req.socket) {
      req.socket.on('close', cleanup);
    }

    unsubscribe = await trackingService.subscribeToOrderTracking(orderId, (event) => {
      writeEvent(event.type || 'TRACKING_EVENT', event);
    });

    if (closed || res.destroyed || res.writableEnded) {
      if (unsubscribe) {
        const fn = unsubscribe;
        unsubscribe = null;
        await fn();
      }
      await cleanup();
    }
  } catch (err) {
    return next(err);
  }
}

module.exports = {
  createTrackTicket,
  streamOrderTracking,
};
