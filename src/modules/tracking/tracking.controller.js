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
    const user = await trackingService.consumeSseTicket(ticket, req.params.id);
    if (!user) {
      throw new AppError('Invalid or expired SSE ticket', 401, 'INVALID_TICKET');
    }
    return user;
  }

  throw new AppError('Authentication required', 401, 'UNAUTHORIZED');
}

async function createTrackTicket(req, res, next) {
  try {
    await trackingService.assertOrderTrackingAccess(req.params.id, req.user);
    const ticket = await trackingService.createSseTicket(req.user, req.params.id);
    return res.status(201).json({
      ticket,
      expiresInSeconds: env.SSE_TICKET_TTL_SECONDS,
    });
  } catch (err) {
    return next(err);
  }
}

async function streamOrderTracking(req, res, next) {
  let unsubscribe = null;
  let heartbeatTimer = null;
  let closed = false;

  const cleanup = async () => {
    if (closed) return;
    closed = true;
    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    if (unsubscribe) {
      const fn = unsubscribe;
      unsubscribe = null;
      await fn().catch(() => {});
    }
    if (!res.writableEnded) {
      res.end();
    }
  };

  try {
    const user = await authenticateSseRequest(req);
    const orderId = req.params.id;

    // 1. Verify order access before subscribing or opening stream
    await trackingService.assertOrderTrackingAccess(orderId, user);

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no');
    if (typeof res.flushHeaders === 'function') {
      res.flushHeaders();
    }

    req.on('aborted', cleanup);
    res.on('close', cleanup);
    if (req.socket) {
      req.socket.on('close', cleanup);
    }

    const writeEvent = (eventName, data) => {
      if (closed || res.writableEnded) return;
      res.write(`event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`);
    };

    // 2. Establish Redis subscription BEFORE retrieving snapshot, buffering incoming events
    let ready = false;
    const buffer = [];

    unsubscribe = await trackingService.subscribeToOrderTracking(orderId, (event) => {
      if (!ready) {
        buffer.push(event);
      } else {
        writeEvent(event.type || 'TRACKING_EVENT', event);
      }
    });

    if (closed || res.destroyed || res.writableEnded) {
      await cleanup();
      return;
    }

    // 3. Retrieve snapshot while incoming events are buffered
    const snapshot = await trackingService.getInitialTrackingSnapshot(orderId, user);

    if (closed || res.destroyed || res.writableEnded) {
      await cleanup();
      return;
    }

    // 4. Send snapshot first, then flush buffered events, then switch to live stream
    writeEvent(snapshot.type, snapshot);
    for (const bufferedEvent of buffer) {
      writeEvent(bufferedEvent.type || 'TRACKING_EVENT', bufferedEvent);
    }
    buffer.length = 0;
    ready = true;

    heartbeatTimer = setInterval(() => {
      if (!closed && !res.writableEnded) {
        res.write(': heartbeat\n\n');
      }
    }, env.SSE_HEARTBEAT_INTERVAL_MS);
  } catch (err) {
    if (unsubscribe) {
      const fn = unsubscribe;
      unsubscribe = null;
      await fn().catch(() => {});
    }
    if (!res.headersSent) {
      return next(err);
    }
    await cleanup();
    return undefined;
  }
}

module.exports = {
  createTrackTicket,
  streamOrderTracking,
};
