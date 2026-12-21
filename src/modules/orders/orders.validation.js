const { z } = require('zod');
const { ORDER_STATUSES } = require('../../models/Order');

const createOrderSchema = {
  body: z.object({
    restaurantId: z.string().min(1),
    items: z
      .array(
        z.object({
          name: z.string().min(1),
          quantity: z.number().int().min(1),
          price: z.number().min(0),
        })
      )
      .min(1),
    total: z.number().min(0).optional(),
    deliveryLocation: z
      .object({
        lat: z.number().min(-90).max(90),
        lng: z.number().min(-180).max(180),
      })
      .optional(),
  }),
};

const updateOrderStatusSchema = {
  params: z.object({
    id: z.string().min(1),
  }),
  body: z.object({
    status: z.enum(ORDER_STATUSES),
    reason: z.string().max(500).optional(),
  }),
};

const getOrderSchema = {
  params: z.object({
    id: z.string().min(1),
  }),
};

module.exports = {
  createOrderSchema,
  updateOrderStatusSchema,
  getOrderSchema,
};
