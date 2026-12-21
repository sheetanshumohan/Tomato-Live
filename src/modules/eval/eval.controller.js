const evalService = require('./eval.service');

async function createActors(req, res, next) {
  try {
    const result = await evalService.createEvalActors(req.body);
    return res.status(201).json(result);
  } catch (err) {
    return next(err);
  }
}

module.exports = {
  createActors,
};
