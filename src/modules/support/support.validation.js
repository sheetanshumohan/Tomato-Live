const { z } = require('zod');

const askSupportSchema = {
  body: z.object({
    orderId: z.string().min(1).max(200),
    message: z.string().min(1).max(1000),
  }),
};

module.exports = {
  askSupportSchema,
};
