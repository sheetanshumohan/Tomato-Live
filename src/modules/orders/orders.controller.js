const ordersService = require('./orders.service');

async function createOrder(req, res, next) {
  try {
    const idempotencyKey = req.get('Idempotency-Key');
    const result = await ordersService.createOrder({
      customerId: req.user.id,
      restaurantId: req.body.restaurantId,
      items: req.body.items,
      total: req.body.total,
      deliveryLocation: req.body.deliveryLocation,
      idempotencyKey,
    });
    return res.status(result.statusCode).json(result.body);
  } catch (err) {
    return next(err);
  }
}

async function getOrder(req, res, next) {
  try {
    const order = await ordersService.getOrderById(req.params.id, req.user);
    return res.status(200).json(order);
  } catch (err) {
    return next(err);
  }
}

async function updateOrderStatus(req, res, next) {
  try {
    const order = await ordersService.updateOrderStatus(
      req.params.id,
      req.body.status,
      req.body.reason,
      req.user
    );
    return res.status(200).json(order);
  } catch (err) {
    return next(err);
  }
}

module.exports = {
  createOrder,
  getOrder,
  updateOrderStatus,
};
