const { AppError } = require('./errorHandler');

function validate(schemas) {
  return (req, res, next) => {
    try {
      if (schemas.params) {
        const result = schemas.params.safeParse(req.params);
        if (!result.success) {
          throw new AppError('Invalid route parameters', 400, 'VALIDATION_ERROR', result.error.flatten().fieldErrors);
        }
        req.params = result.data;
      }

      if (schemas.query) {
        const result = schemas.query.safeParse(req.query);
        if (!result.success) {
          throw new AppError('Invalid query parameters', 400, 'VALIDATION_ERROR', result.error.flatten().fieldErrors);
        }
        req.query = result.data;
      }

      if (schemas.body) {
        const result = schemas.body.safeParse(req.body);
        if (!result.success) {
          throw new AppError('Invalid request body', 400, 'VALIDATION_ERROR', result.error.flatten().fieldErrors);
        }
        req.body = result.data;
      }

      next();
    } catch (err) {
      next(err);
    }
  };
}

module.exports = { validate };
