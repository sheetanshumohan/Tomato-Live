const { z } = require('zod');

const paymentWebhookSchema = {
  body: z.object({
    id: z.string().min(1).max(200),
    type: z.string().min(1).max(100),
    data: z.object({
      order_id: z.string().min(1).max(200),
      amount: z.number().finite().positive(),
    }),
  }),
};

module.exports = {
  paymentWebhookSchema,
};
