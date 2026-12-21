const { z } = require('zod');

const registerSchema = {
  body: z.object({
    name: z.string().min(1).max(100),
    email: z.string().email(),
    password: z.string().min(6).max(128),
    role: z.literal('customer').optional(),
  }),
};

const loginSchema = {
  body: z.object({
    email: z.string().email(),
    password: z.string().min(1),
  }),
};

module.exports = {
  registerSchema,
  loginSchema,
};
