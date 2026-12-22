const supportService = require('./support.service');

async function ask(req, res, next) {
  try {
    const result = await supportService.askSupport({
      orderId: req.body.orderId,
      message: req.body.message,
      user: req.user,
    });
    return res.status(200).json(result);
  } catch (err) {
    return next(err);
  }
}

module.exports = {
  ask,
};
