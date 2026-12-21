const { User } = require('../../models/User');
const { hashPassword, comparePassword } = require('../../utils/password');
const { signToken } = require('../../utils/jwt');
const { AppError } = require('../../middleware/errorHandler');

async function registerUser({ name, email, password, role, riderCapacity }) {
  const existing = await User.findOne({ email: email.toLowerCase() });
  if (existing) {
    throw new AppError('Email is already registered', 409, 'EMAIL_EXISTS');
  }

  const passwordHash = await hashPassword(password);
  const user = await User.create({
    name,
    email: email.toLowerCase(),
    passwordHash,
    role,
    riderCapacity: role === 'rider' ? riderCapacity || 2 : 2,
  });

  const token = signToken({
    sub: user.id,
    role: user.role,
    email: user.email,
  });

  return { user: user.toJSON(), token };
}

async function loginUser({ email, password }) {
  const user = await User.findOne({ email: email.toLowerCase() }).select('+passwordHash');
  if (!user) {
    throw new AppError('Invalid email or password', 401, 'INVALID_CREDENTIALS');
  }

  const isMatch = await comparePassword(password, user.passwordHash);
  if (!isMatch) {
    throw new AppError('Invalid email or password', 401, 'INVALID_CREDENTIALS');
  }

  const token = signToken({
    sub: user.id,
    role: user.role,
    email: user.email,
  });

  return { user: user.toJSON(), token };
}

module.exports = {
  registerUser,
  loginUser,
};
