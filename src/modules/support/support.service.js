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
        'Retrieve the assigned rider latest Redis GEO coordinates, heartbeat freshness, and Haversine ETA.',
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
        'Analyze order, offer, outbox, and rider location data to classify why an order may be delayed.',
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

function buildSystemPrompt(orderId) {
  return [
    'You are Tomato Live customer support assistant.',
    `You may ONLY inspect and answer about orderId "${orderId}".`,
    'You MUST call backend tools to retrieve real facts before answering.',
    'STRICT ANTI-HALLUCINATION RULES:',
    '- NEVER invent order status, rider identity, rider coordinates, delivery ETA, payment status, or delay reasons.',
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

async function executeAuthorizedTool(toolName, rawArgs, authorizedOrderId) {
  if (!Object.prototype.hasOwnProperty.call(TOOL_DATA_SOURCE_MAP, toolName)) {
    throw new AppError(`Unknown support tool requested: ${toolName}`, 400, 'INVALID_TOOL_CALL');
  }

  let parsedArgs = {};
  if (typeof rawArgs === 'string' && rawArgs.trim()) {
    try {
      parsedArgs = JSON.parse(rawArgs);
    } catch {
      throw new AppError('Invalid tool arguments JSON', 400, 'INVALID_TOOL_ARGS');
    }
  } else if (rawArgs && typeof rawArgs === 'object') {
    parsedArgs = rawArgs;
  }

  // Enforce server-bound order isolation: never allow the model to query another order
  if (parsedArgs.orderId && parsedArgs.orderId !== authorizedOrderId) {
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

  const maxIterations = options.maxIterations ?? env.AI_MAX_TOOL_ITERATIONS;
  const messages = [
    { role: 'system', content: buildSystemPrompt(orderId) },
    { role: 'user', content: message },
  ];

  const dataSources = new Set();
  let classification = null;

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
      const toolName = tc?.function?.name;
      const toolArgs = tc?.function?.arguments;
      const { dataSource, result } = await executeAuthorizedTool(toolName, toolArgs, orderId);
      dataSources.add(dataSource);

      if (toolName === 'classifyDelay' && result) {
        classification = {
          reason: result.reason,
          evidence: result.evidence,
          confidence: result.confidence,
          sufficientData: result.sufficientData,
        };
      }

      messages.push({
        role: 'tool',
        tool_call_id: tc.id,
        name: toolName,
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
