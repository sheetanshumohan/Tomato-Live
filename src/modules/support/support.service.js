const { z } = require('zod');
const env = require('../../config/env');
const { Order } = require('../../models/Order');
const { AppError } = require('../../middleware/errorHandler');
const aiProvider = require('./aiProvider.service');
const supportTools = require('./supportTools.service');

const TOOL_DEFINITIONS = [
  {
    type: 'function',
    function: {
      name: 'getOrderDetails',
      description:
        'Retrieve authoritative order details including status, paymentStatus, assignedRiderId, deliveryLocation availability, and timestamps.',
      parameters: {
        type: 'object',
        properties: {
          orderId: { type: 'string', description: 'The authorized order ID' },
        },
        required: ['orderId'],
        additionalProperties: false,
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'getRiderLocation',
      description:
        'Retrieve the assigned rider latest Redis GEO coordinates, heartbeat freshness, and Haversine ETA (pickup ETA when READY, delivery ETA when PICKED_UP).',
      parameters: {
        type: 'object',
        properties: {
          orderId: { type: 'string', description: 'The authorized order ID' },
        },
        required: ['orderId'],
        additionalProperties: false,
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'getOrderTimeline',
      description:
        'Retrieve chronological order status transitions and rider assignment events from durable records.',
      parameters: {
        type: 'object',
        properties: {
          orderId: { type: 'string', description: 'The authorized order ID' },
        },
        required: ['orderId'],
        additionalProperties: false,
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'classifyDelay',
      description:
        'Analyze order, offer, outbox, and rider location data to classify current stage and any verified delay.',
      parameters: {
        type: 'object',
        properties: {
          orderId: { type: 'string', description: 'The authorized order ID' },
        },
        required: ['orderId'],
        additionalProperties: false,
      },
    },
  },
];

const TOOL_DATA_SOURCE_MAP = {
  getOrderDetails: 'order_details',
  getRiderLocation: 'rider_location',
  getOrderTimeline: 'order_timeline',
  classifyDelay: 'delay_classification',
};

const ALLOWED_TONES = ['reassuring', 'informative', 'apologetic'];
const ALLOWED_TEMPLATES = [
  'STATUS_OVERVIEW',
  'AWAITING_PAYMENT_ACTION',
  'AWAITING_RESTAURANT_ACCEPTANCE',
  'PREPARATION_UPDATE',
  'DISPATCH_IN_PROGRESS',
  'PICKUP_EN_ROUTE',
  'DELIVERY_EN_ROUTE',
  'LOCATION_UNAVAILABLE',
  'INSUFFICIENT_DATA',
];

const llmStructuredResponseSchema = z
  .object({
    tone: z.enum(ALLOWED_TONES).default('informative'),
    template: z.enum(ALLOWED_TEMPLATES),
  })
  .strict();

const toolCallIdSchema = z.string().min(1).max(200);
const toolArgsSchema = z.object({ orderId: z.string().min(1) }).strict();

function isLocationQuestion(message) {
  return /\b(where|location|locat|rider|eta|far|distance|track|map|arrive|coming)\b/i.test(message);
}

function isDelayQuestion(message) {
  return /\b(late|delay|delayed|why|slow|long|wait|waiting|stuck|issue|problem|taking|overdue|behind|holdup|hold\s+up)\b|\b(hasn'?t|has\s+not|not)\s+arrived\b/i.test(
    message
  );
}

function buildSystemPrompt(orderId, verifiedContext) {
  return [
    'You are Tomato Live customer support assistant.',
    `You may ONLY inspect and answer about orderId "${orderId}".`,
    'Authoritative backend facts retrieved for this request:',
    JSON.stringify(verifiedContext),
    'You may call backend tools if additional details are needed.',
    'When ready to respond, reply ONLY with a valid JSON object matching:',
    '{"tone":"reassuring|informative|apologetic","template":"STATUS_OVERVIEW|AWAITING_PAYMENT_ACTION|AWAITING_RESTAURANT_ACCEPTANCE|PREPARATION_UPDATE|DISPATCH_IN_PROGRESS|PICKUP_EN_ROUTE|DELIVERY_EN_ROUTE|LOCATION_UNAVAILABLE|INSUFFICIENT_DATA"}',
    'Do not include any extra fields or free-text claims.',
  ].join('\n');
}

function assertSupportOrderAccess(order, user) {
  if (user.role === 'admin') return;
  if (user.role === 'customer' && order.customerId === user.id) return;
  throw new AppError('You do not have permission to access support for this order', 403, 'FORBIDDEN');
}

async function executeAuthorizedTool(toolCall, authorizedOrderId) {
  const idCheck = toolCallIdSchema.safeParse(toolCall?.id);
  if (!idCheck.success) {
    throw new AppError('Malformed or missing tool call ID', 400, 'INVALID_TOOL_CALL');
  }

  const toolName = toolCall?.function?.name;
  if (typeof toolName !== 'string' || !Object.prototype.hasOwnProperty.call(TOOL_DATA_SOURCE_MAP, toolName)) {
    throw new AppError(`Unknown support tool requested: ${String(toolName)}`, 400, 'INVALID_TOOL_CALL');
  }

  const rawArgs = toolCall?.function?.arguments;
  let parsedJson;

  if (typeof rawArgs === 'string') {
    if (!rawArgs.trim()) {
      throw new AppError('Tool arguments cannot be empty', 400, 'INVALID_TOOL_ARGS');
    }
    try {
      parsedJson = JSON.parse(rawArgs);
    } catch {
      throw new AppError('Invalid tool arguments JSON', 400, 'INVALID_TOOL_ARGS');
    }
  } else {
    parsedJson = rawArgs;
  }

  if (parsedJson === null || typeof parsedJson !== 'object' || Array.isArray(parsedJson)) {
    throw new AppError('Tool arguments must be a JSON object', 400, 'INVALID_TOOL_ARGS');
  }

  const validated = toolArgsSchema.safeParse(parsedJson);
  if (!validated.success) {
    throw new AppError(
      'Invalid tool arguments schema',
      400,
      'INVALID_TOOL_ARGS',
      validated.error.flatten().fieldErrors
    );
  }

  if (validated.data.orderId !== authorizedOrderId) {
    throw new AppError(
      'Tool execution denied: orderId does not match the authorized order',
      403,
      'FORBIDDEN_TOOL_ORDER'
    );
  }

  const fn = supportTools[toolName];
  const result = await fn(authorizedOrderId);
  return {
    dataSource: TOOL_DATA_SOURCE_MAP[toolName],
    result,
  };
}

async function gatherMandatoryContext(orderId, message) {
  const dataSources = new Set();
  const context = {};
  let classification = null;

  try {
    const orderDetails = await supportTools.getOrderDetails(orderId);
    if (!orderDetails || !orderDetails.found) {
      throw new AppError('Order details unavailable', 503, 'SUPPORT_DATA_UNAVAILABLE');
    }
    context.orderDetails = orderDetails;
    dataSources.add('order_details');

    if (isLocationQuestion(message)) {
      const riderLocation = await supportTools.getRiderLocation(orderId);
      context.riderLocation = riderLocation;
      dataSources.add('rider_location');
    }

    if (isDelayQuestion(message)) {
      const [delayInfo, timeline] = await Promise.all([
        supportTools.classifyDelay(orderId),
        supportTools.getOrderTimeline(orderId),
      ]);
      context.delayClassification = delayInfo;
      context.orderTimeline = timeline;
      dataSources.add('delay_classification');
      dataSources.add('order_timeline');
      classification = {
        reason: delayInfo.reason,
        stage: delayInfo.stage,
        isDelayed: delayInfo.isDelayed,
        evidence: delayInfo.evidence,
        confidence: delayInfo.confidence,
        sufficientData: delayInfo.sufficientData,
      };
    }
  } catch (err) {
    if (err instanceof AppError) throw err;
    throw new AppError('Required backend support data unavailable', 503, 'SUPPORT_DATA_UNAVAILABLE');
  }

  return { context, dataSources, classification };
}

function selectDefaultTemplate({ orderDetails, riderLocation, classification }) {
  if (classification && !classification.sufficientData) {
    return 'INSUFFICIENT_DATA';
  }
  if (orderDetails.status === 'PLACED' && orderDetails.paymentStatus !== 'SUCCEEDED') {
    return 'AWAITING_PAYMENT_ACTION';
  }
  if (orderDetails.status === 'PLACED' && orderDetails.paymentStatus === 'SUCCEEDED') {
    return 'AWAITING_RESTAURANT_ACCEPTANCE';
  }
  if (orderDetails.status === 'ACCEPTED') {
    return 'PREPARATION_UPDATE';
  }
  if (orderDetails.status === 'READY' && !orderDetails.assignedRiderId) {
    return 'DISPATCH_IN_PROGRESS';
  }
  if (orderDetails.assignedRiderId && riderLocation && !riderLocation.available) {
    return 'LOCATION_UNAVAILABLE';
  }
  if (orderDetails.status === 'READY' && orderDetails.assignedRiderId) {
    return 'PICKUP_EN_ROUTE';
  }
  if (orderDetails.status === 'PICKED_UP' && orderDetails.assignedRiderId) {
    return 'DELIVERY_EN_ROUTE';
  }
  return 'STATUS_OVERVIEW';
}

function isTemplateAllowedForFacts(template, { orderDetails, riderLocation, classification }) {
  switch (template) {
    case 'STATUS_OVERVIEW':
      return true;
    case 'AWAITING_PAYMENT_ACTION':
      return orderDetails.status === 'PLACED' && orderDetails.paymentStatus !== 'SUCCEEDED';
    case 'AWAITING_RESTAURANT_ACCEPTANCE':
      return orderDetails.status === 'PLACED' && orderDetails.paymentStatus === 'SUCCEEDED';
    case 'PREPARATION_UPDATE':
      return orderDetails.status === 'ACCEPTED';
    case 'DISPATCH_IN_PROGRESS':
      return orderDetails.status === 'READY' && !orderDetails.assignedRiderId;
    case 'PICKUP_EN_ROUTE':
      return orderDetails.status === 'READY' && Boolean(orderDetails.assignedRiderId);
    case 'DELIVERY_EN_ROUTE':
      return orderDetails.status === 'PICKED_UP' && Boolean(orderDetails.assignedRiderId);
    case 'LOCATION_UNAVAILABLE':
      return Boolean(orderDetails.assignedRiderId) && Boolean(riderLocation && !riderLocation.available);
    case 'INSUFFICIENT_DATA':
      return Boolean(classification && !classification.sufficientData);
    default:
      return false;
  }
}

function renderConversationalLead(tone, template) {
  const tonePrefix =
    tone === 'apologetic'
      ? 'Sorry for the wait.'
      : tone === 'reassuring'
        ? 'Here is the latest update on your order.'
        : 'Order update:';

  const templateGuidance = {
    STATUS_OVERVIEW: 'Here are the current details from our system.',
    AWAITING_PAYMENT_ACTION:
      'Please complete your payment so the restaurant can accept and prepare your order.',
    AWAITING_RESTAURANT_ACCEPTANCE:
      'Your payment has been received. Your order is waiting for the restaurant to accept it.',
    PREPARATION_UPDATE:
      'Your order has been accepted and is currently being prepared by the restaurant.',
    DISPATCH_IN_PROGRESS:
      'Your restaurant has marked the order ready, and a delivery rider has not yet been assigned while our system searches for an available rider.',
    PICKUP_EN_ROUTE: 'A rider has been assigned and is heading to the restaurant for pickup.',
    DELIVERY_EN_ROUTE: 'Your rider has picked up the order and is on the way to your delivery location.',
    LOCATION_UNAVAILABLE:
      'Your rider is assigned, though live location is currently unavailable so a reliable live distance cannot be provided.',
    INSUFFICIENT_DATA:
      'There is currently insufficient operational data to determine a specific delay reason.',
  };

  return `${tonePrefix} ${templateGuidance[template] || templateGuidance.STATUS_OVERVIEW}`;
}

function buildFactualSummary({ orderDetails, riderLocation, classification }) {
  const parts = [
    `Order ${orderDetails.orderId} is currently ${orderDetails.status} (payment: ${orderDetails.paymentStatus}).`,
  ];

  if (!orderDetails.assignedRiderId) {
    parts.push('No delivery rider has been assigned yet.');
  } else if (riderLocation) {
    if (!riderLocation.available) {
      parts.push(
        `Rider ${orderDetails.assignedRiderId} is assigned, but live rider location is currently unavailable (${riderLocation.reason}).`
      );
    } else {
      const { lat, lng } = riderLocation.location;
      parts.push(`Rider ${orderDetails.assignedRiderId} last reported location (${lat}, ${lng}).`);
      if (riderLocation.eta && riderLocation.eta.available) {
        const label =
          riderLocation.eta.targetType === 'restaurant_pickup'
            ? 'Estimated pickup arrival at restaurant (straight-line approximation)'
            : 'Estimated delivery arrival (straight-line approximation)';
        parts.push(
          `${label}: ~${riderLocation.eta.etaMinutes} min (${riderLocation.eta.distanceKm} km).`
        );
      } else if (riderLocation.eta) {
        parts.push(`ETA is currently unavailable (${riderLocation.eta.reason}).`);
      }
    }
  }

  if (classification) {
    parts.push(
      `Stage assessment: ${classification.reason} (delayed: ${classification.isDelayed ? 'yes' : 'no'}, confidence: ${classification.confidence}).`
    );
  }

  return parts.join(' ');
}

function parseLlmTemplateSelection(rawContent, authoritativeFacts) {
  const fallbackTemplate = selectDefaultTemplate(authoritativeFacts);
  if (typeof rawContent !== 'string' || !rawContent.trim()) {
    return { tone: 'informative', template: fallbackTemplate };
  }

  try {
    const parsed = JSON.parse(rawContent);
    const validated = llmStructuredResponseSchema.safeParse(parsed);
    if (!validated.success) {
      return { tone: 'informative', template: fallbackTemplate };
    }
    const { tone, template } = validated.data;
    if (!isTemplateAllowedForFacts(template, authoritativeFacts)) {
      return { tone, template: fallbackTemplate };
    }
    return { tone, template };
  } catch {
    // Non-JSON or free-text LLM output is never appended directly; fall back to deterministic template
    return { tone: 'informative', template: fallbackTemplate };
  }
}

async function askSupport({ orderId, message, user }, options = {}) {
  const order = await Order.findOne({ id: orderId }).lean();
  if (!order) {
    throw new AppError('Order not found', 404, 'ORDER_NOT_FOUND');
  }

  assertSupportOrderAccess(order, user);

  const apiKey = options.apiKey !== undefined ? options.apiKey : env.AI_API_KEY;
  if (!apiKey || !String(apiKey).trim()) {
    throw new AppError(
      'AI support is not configured on this server (missing AI_API_KEY)',
      503,
      'AI_NOT_CONFIGURED'
    );
  }

  // Server-enforced mandatory retrieval before LLM runs
  const { context, dataSources, classification: initialClassification } =
    await gatherMandatoryContext(orderId, message);

  const maxIterations = options.maxIterations ?? env.AI_MAX_TOOL_ITERATIONS;
  const maxToolCalls = options.maxToolCalls ?? env.AI_MAX_TOOL_CALLS;
  let totalToolCalls = 0;
  let classification = initialClassification;

  const messages = [
    { role: 'system', content: buildSystemPrompt(orderId, context) },
    { role: 'user', content: message },
  ];

  for (let iteration = 0; iteration < maxIterations; iteration += 1) {
    const assistantMsg = await aiProvider.chatCompletion({
      messages,
      tools: TOOL_DEFINITIONS,
      apiKey,
      model: options.model ?? env.AI_MODEL,
      baseUrl: options.baseUrl ?? env.AI_BASE_URL,
      timeoutMs: options.timeoutMs ?? env.AI_TIMEOUT_MS,
    });

    const toolCalls = Array.isArray(assistantMsg.tool_calls) ? assistantMsg.tool_calls : [];

    if (toolCalls.length === 0) {
      const rawLlmContent =
        typeof assistantMsg.content === 'string' ? assistantMsg.content.trim() : '';
      if (!rawLlmContent) {
        throw new AppError('AI provider returned an empty answer', 502, 'AI_PROVIDER_ERROR');
      }

      const authoritativeFacts = {
        orderDetails: context.orderDetails,
        riderLocation: context.riderLocation || null,
        classification,
      };

      const { tone, template } = parseLlmTemplateSelection(rawLlmContent, authoritativeFacts);
      const lead = renderConversationalLead(tone, template);
      const factualSummary = buildFactualSummary(authoritativeFacts);

      return {
        orderId,
        answer: `${lead} ${factualSummary}`,
        classification,
        dataSources: Array.from(dataSources),
      };
    }

    messages.push({
      role: 'assistant',
      content: assistantMsg.content || null,
      tool_calls: toolCalls,
    });

    for (const tc of toolCalls) {
      totalToolCalls += 1;
      if (totalToolCalls > maxToolCalls) {
        throw new AppError(
          'AI support exceeded maximum total tool calls',
          502,
          'AI_TOOL_LIMIT_EXCEEDED'
        );
      }

      const { dataSource, result } = await executeAuthorizedTool(tc, orderId);
      dataSources.add(dataSource);

      if (tc.function.name === 'getRiderLocation' && result) {
        context.riderLocation = result;
      }

      if (tc.function.name === 'classifyDelay' && result) {
        classification = {
          reason: result.reason,
          stage: result.stage,
          isDelayed: result.isDelayed,
          evidence: result.evidence,
          confidence: result.confidence,
          sufficientData: result.sufficientData,
        };
      }

      messages.push({
        role: 'tool',
        tool_call_id: tc.id,
        name: tc.function.name,
        content: JSON.stringify(result),
      });
    }
  }

  throw new AppError(
    'AI support exceeded maximum tool call iterations',
    502,
    'AI_TOOL_LIMIT_EXCEEDED'
  );
}

module.exports = {
  TOOL_DEFINITIONS,
  ALLOWED_TONES,
  ALLOWED_TEMPLATES,
  executeAuthorizedTool,
  askSupport,
};
