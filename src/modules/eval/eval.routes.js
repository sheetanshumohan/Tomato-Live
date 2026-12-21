const express = require('express');
const evalController = require('./eval.controller');
const { validate } = require('../../middleware/validate');
const { createActorsSchema } = require('./eval.validation');

const router = express.Router();

router.post('/actors', validate(createActorsSchema), evalController.createActors);

module.exports = router;
