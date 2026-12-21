const { z } = require('zod');
const { ROLES } = require('../../models/User');

const registerSchema = {
  body: z.object({
    name: z.string().min(1).max(100),
    email: z.string().email(),
    password: z.string().min(6).max(128),
    role: z.enum(ROLES).default('customer'),
    riderCapacity: z.number().int().min(1).max(10).optional(),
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
