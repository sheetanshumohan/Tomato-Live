const { AppError } = require('../../middleware/errorHandler');

const TRANSITIONS = {
  PLACED: {
    ACCEPTED: { roles: ['restaurant', 'admin'], requiresPayment: true },
    CANCELLED: { roles: ['customer', 'restaurant', 'admin'], requiresPayment: false },
  },
  ACCEPTED: {
    READY: { roles: ['restaurant', 'admin'], requiresPayment: false },
    CANCELLED: { roles: ['customer', 'restaurant', 'admin'], requiresPayment: false },
  },
  READY: {
    PICKED_UP: { roles: ['rider', 'admin'], requiresPayment: false },
    CANCELLED: { roles: ['restaurant', 'admin'], requiresPayment: false },
  },
  PICKED_UP: {
    DELIVERED: { roles: ['rider', 'admin'], requiresPayment: false },
  },
  DELIVERED: {},
  CANCELLED: {},
};

function validateTransition(order, nextStatus, actorRole) {
  const currentStatus = order.status;
  const allowedFromCurrent = TRANSITIONS[currentStatus];

  if (!allowedFromCurrent || !allowedFromCurrent[nextStatus]) {
    throw new AppError(
      `Illegal status transition from ${currentStatus} to ${nextStatus}`,
      409,
      'INVALID_STATE_TRANSITION'
    );
  }

  const rule = allowedFromCurrent[nextStatus];

  if (!rule.roles.includes(actorRole)) {
    throw new AppError(
      `Role '${actorRole}' is not permitted to transition order from ${currentStatus} to ${nextStatus}`,
      403,
      'FORBIDDEN_TRANSITION'
    );
  }

  if (rule.requiresPayment && order.paymentStatus !== 'SUCCEEDED') {
    throw new AppError(
      'Payment must succeed before restaurant can accept the order',
      409,
      'PAYMENT_REQUIRED'
    );
  }
}

module.exports = {
  TRANSITIONS,
  validateTransition,
};
