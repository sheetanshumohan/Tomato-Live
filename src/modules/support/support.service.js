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

const toolCallIdSchema = z.string().min(1).max(200);
const toolArgsSchema = z.object({ orderId: z.string().min(1) }).strict();

function isLocationQuestion(message) {
  return /\b(where|location|locat|rider|eta|far|distance|track|map|arrive|coming)\b/i.test(message);
}

function isDelayQuestion(message) {
  return /\b(late|delay|delayed|why|slow|long|wait|waiting|stuck|issue|problem|taking)\b/i.test(
    message
  );
}

function buildSystemPrompt(orderId, verifiedContext) {
  return [
    'You are Tomato Live customer support assistant.',
    `You may ONLY inspect and answer about orderId "${orderId}".`,
    'Authoritative backend facts retrieved for this request:',
    JSON.stringify(verifiedContext),
    'You may also call backend tools if additional details are needed.',
    'STRICT ANTI-HALLUCINATION RULES:',
    '- NEVER invent order status, rider identity, rider coordinates, delivery ETA, payment status, or delay reasons.',
    '- Only state facts present in the verified backend data above or returned by tools.',
    '- If READY with an assigned rider, clearly distinguish pickup ETA to the restaurant from customer delivery ETA.',
    '- If no rider is assigned, state clearly that a rider has not yet been assigned.',
    '- If rider location is stale or unavailable, state clearly that the rider location is unavailable and you cannot provide a reliable live distance/ETA.',
    '- If delay classification returns UNKNOWN_OR_INSUFFICIENT_DATA, state clearly that there is insufficient data to determine the delay reason.',
    '- Keep your answer concise, helpful, and strictly grounded in tool outputs.',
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
      const answer = typeof assistantMsg.content === 'string' ? assistantMsg.content.trim() : '';
      if (!answer) {
        throw new AppError('AI provider returned an empty answer', 502, 'AI_PROVIDER_ERROR');
      }
      return {
        orderId,
        answer,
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
  executeAuthorizedTool,
  askSupport,
};
