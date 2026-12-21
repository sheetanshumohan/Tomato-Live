const crypto = require('crypto');
const { User } = require('../../models/User');
const { hashPassword } = require('../../utils/password');
const { signToken } = require('../../utils/jwt');

function jitterCoord(base, maxOffsetDeg = 0.02) {
  return base + (Math.random() * 2 - 1) * maxOffsetDeg;
}

async function createEvalActors({ riders, restaurants, customers, near, rider_capacity }) {
  const passwordHash = await hashPassword('eval_actor_secret');
  const batchId = crypto.randomBytes(4).toString('hex');
  const docs = [];

  const buildActor = (role, index) => {
    const id = crypto.randomUUID();
    const email = `eval_${role}_${batchId}_${index}@tomato.local`;
    const location = near
      ? {
          lat: jitterCoord(near.lat),
          lng: jitterCoord(near.lng),
        }
      : undefined;

    return {
      id,
      name: `Eval ${role} ${index + 1}`,
      email,
      passwordHash,
      role,
      riderCapacity: role === 'rider' ? rider_capacity : 2,
      activeOrderCount: 0,
      location,
      isEvalActor: true,
    };
  };

  for (let i = 0; i < riders; i += 1) docs.push(buildActor('rider', i));
  for (let i = 0; i < restaurants; i += 1) docs.push(buildActor('restaurant', i));
  for (let i = 0; i < customers; i += 1) docs.push(buildActor('customer', i));

  if (docs.length > 0) {
    await User.insertMany(docs, { ordered: true });
  }

  const formatActors = (role) =>
    docs
      .filter((d) => d.role === role)
      .map((d) => {
        const base = {
          id: d.id,
          token: signToken({
            sub: d.id,
            role: d.role,
            email: d.email,
          }),
        };
        if (role === 'rider') {
          base.capacity = d.riderCapacity;
        }
        return base;
      });

  return {
    riders: formatActors('rider'),
    restaurants: formatActors('restaurant'),
    customers: formatActors('customer'),
    rider_capacity,
  };
}

module.exports = {
  createEvalActors,
};
