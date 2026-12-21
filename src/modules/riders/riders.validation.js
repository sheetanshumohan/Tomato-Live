const { z } = require('zod');

const updateLocationSchema = {
  params: z.object({
    id: z.string().min(1),
  }),
  body: z.object({
    lat: z.number().min(-90).max(90),
    lng: z.number().min(-180).max(180),
  }),
};

const getOffersSchema = {
  params: z.object({
    id: z.string().min(1),
  }),
};

const acceptOfferSchema = {
  params: z.object({
    id: z.string().min(1),
    offerId: z.string().min(1),
  }),
};

module.exports = {
  updateLocationSchema,
  getOffersSchema,
  acceptOfferSchema,
};
