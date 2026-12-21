const { z } = require('zod');

const createActorsSchema = {
  body: z.object({
    riders: z.number().int().min(0).max(1000).default(10),
    restaurants: z.number().int().min(0).max(500).default(5),
    customers: z.number().int().min(0).max(1000).default(10),
    near: z
      .object({
        lat: z.number().min(-90).max(90),
        lng: z.number().min(-180).max(180),
      })
      .optional(),
    rider_capacity: z.number().int().min(1).max(20).default(2),
  }),
};

module.exports = {
  createActorsSchema,
};
