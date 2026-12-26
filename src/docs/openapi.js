const openApiSpec = {
  openapi: '3.0.3',
  info: {
    title: 'Tomato Live — Order Dispatch & Live Tracking API',
    version: '1.0.0',
    description: [
      'Backend API for Tomato Live: asynchronous rider dispatch, real-time order tracking (SSE & Socket.IO), HMAC-verified payment webhooks, and grounded AI customer support.',
      '',
      '## Authorization & Ownership Rules',
      '- **Customer:** Public `/api/auth/register` creates `customer` accounts only. Customers may create orders, view/track/cancel (before READY) their own orders, and ask AI support about their own orders.',
      '- **Restaurant:** May view their own orders and transition `PLACED -> ACCEPTED` (only after `paymentStatus === SUCCEEDED`), `ACCEPTED -> READY`, or cancel before `PICKED_UP`.',
      '- **Rider:** May update only their own GPS location (`POST /api/riders/:id/location`), view/accept their own offers, and transition assigned orders `READY -> PICKED_UP -> DELIVERED`.',
      '- **Admin:** Authorized across platform orders, riders, and support queries.',
      '',
      '## Idempotency & Concurrency',
      '- `POST /api/orders` requires an `Idempotency-Key` header. Concurrent/replayed identical requests return the single created order; reusing a key with a different payload returns `422 IDEMPOTENCY_CONFLICT`.',
      '- Dispatch runs asynchronously via MongoDB Outbox + BullMQ workers with atomic capacity reservation and partial unique indexes preventing double assignment.',
      '',
      '## Payment Webhook Security',
      '- `POST /api/payments/webhook` is authenticated via `X-Signature: t=<unix_seconds>,v1=<hex_hmac_sha256>` computed as `HMAC_SHA256(PAYMENT_WEBHOOK_SECRET, "<timestamp>.<exact_raw_body>")`.',
      '- Timestamps outside `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` (default 300s) are rejected (`401`).',
      '- Amounts are accepted in INR rupees (max 2 decimal places) and converted internally to integer paise for exact comparison against `order.total`.',
      '',
      '## Evaluation Actors',
      '- `POST /api/eval/actors` is exposed only when `ENABLE_EVAL_ACTORS=true`.',
      '',
      '## Socket.IO Real-Time Protocol',
      '- **Connection:** Connect to the HTTP server with JWT in `auth: { token }` or `Authorization: Bearer <jwt>`. Cross-origin requests are restricted by `SOCKET_ALLOWED_ORIGINS`.',
      '- **Client -> Server Events:**',
      '  - `order:subscribe` `{ "orderId": "<uuid>" }` (ack `{ ok, snapshot }`): Verifies order ownership/access, buffers events during init, emits `order:snapshot` first, flushes buffered `order:tracking` events, then joins room `order:<orderId>`.',
      '  - `order:unsubscribe` `{ "orderId": "<uuid>" }`: Leaves room `order:<orderId>` and cleans up Redis subscription if empty.',
      '- **Server -> Client Events:**',
      '  - `order:snapshot`: Initial `TrackingSnapshot` payload.',
      '  - `order:tracking`: Live `RIDER_LOCATION_UPDATED`, `ORDER_STATUS_UPDATED`, or `RIDER_ASSIGNED` event.',
      '  - `offers:sync`: Sent to authenticated riders on connect with `{ offers: [{ offer_id, order_id, expires_at, attempt_number }] }`.',
      '  - `offer:created`: Live `OFFER_CREATED` notification forwarded to `rider:<riderId>`.',
      '  - `offers:sync:error`: `{ code: "RIDER_SYNC_FAILED", message: "..." }` emitted before disconnect if rider sync fails after retries.',
    ].join('\n'),
  },
  servers: [
    {
      url: '/',
      description: 'Current API Server',
    },
  ],
  tags: [
    { name: 'System', description: 'Health check and service status' },
    { name: 'Auth', description: 'JWT authentication and actor identity' },
    { name: 'Orders', description: 'Order lifecycle, idempotency, and live tracking' },
    { name: 'Riders', description: 'Rider GPS location ingestion and dispatch offers' },
    { name: 'Payments', description: 'HMAC-verified payment webhooks' },
    { name: 'Support', description: 'Grounded AI customer support' },
    { name: 'Evaluation', description: 'Flag-gated evaluation actor seeding' },
  ],
  'x-socketio': {
    handshakeAuth: {
      authToken: 'socket.handshake.auth.token (JWT)',
      headerFallback: 'Authorization: Bearer <jwt>',
      corsEnv: 'SOCKET_ALLOWED_ORIGINS',
    },
    events: {
      'order:subscribe': {
        direction: 'client_to_server',
        payload: { orderId: 'order-uuid' },
        ack: { ok: true, snapshot: { $ref: '#/components/schemas/TrackingSnapshot' } },
        authorization: 'Customer owner, Restaurant owner, Assigned Rider, or Admin',
      },
      'order:unsubscribe': {
        direction: 'client_to_server',
        payload: { orderId: 'order-uuid' },
      },
      'order:snapshot': {
        direction: 'server_to_client',
        payload: { $ref: '#/components/schemas/TrackingSnapshot' },
      },
      'order:tracking': {
        direction: 'server_to_client',
        payload: {
          type: 'RIDER_LOCATION_UPDATED | ORDER_STATUS_UPDATED | RIDER_ASSIGNED',
          order_id: 'order-uuid',
          timestamp: '2026-12-23T12:00:00.000Z',
        },
      },
      'offers:sync': {
        direction: 'server_to_client',
        role: 'rider',
        payload: {
          offers: [
            {
              offer_id: 'offer-uuid',
              order_id: 'order-uuid',
              expires_at: '2026-12-23T12:00:30.000Z',
              attempt_number: 1,
            },
          ],
        },
      },
      'offer:created': {
        direction: 'server_to_client',
        role: 'rider',
        payload: {
          type: 'OFFER_CREATED',
          offer_id: 'offer-uuid',
          order_id: 'order-uuid',
          rider_id: 'rider-uuid',
          expires_at: '2026-12-23T12:00:30.000Z',
        },
      },
      'offers:sync:error': {
        direction: 'server_to_client',
        role: 'rider',
        payload: {
          code: 'RIDER_SYNC_FAILED',
          message: 'Unable to synchronize outstanding offers; please reconnect',
        },
      },
    },
  },
  components: {
    securitySchemes: {
      BearerAuth: {
        type: 'http',
        scheme: 'bearer',
        bearerFormat: 'JWT',
      },
      WebhookSignature: {
        type: 'apiKey',
        in: 'header',
        name: 'X-Signature',
        description: 'Format: t=<unix_seconds>,v1=<hex_hmac_sha256>',
      },
    },
    schemas: {
      ErrorResponse: {
        type: 'object',
        required: ['error'],
        properties: {
          error: {
            type: 'object',
            required: ['code', 'message'],
            properties: {
              code: { type: 'string', example: 'VALIDATION_ERROR' },
              message: { type: 'string', example: 'Invalid request body' },
              details: { type: 'object', nullable: true },
            },
          },
        },
      },
      Coordinates: {
        type: 'object',
        required: ['lat', 'lng'],
        properties: {
          lat: { type: 'number', minimum: -90, maximum: 90, example: 27.1767 },
          lng: { type: 'number', minimum: -180, maximum: 180, example: 78.0081 },
        },
      },
      OrderItem: {
        type: 'object',
        required: ['name', 'quantity', 'price'],
        properties: {
          name: { type: 'string', example: 'Paneer Biryani' },
          quantity: { type: 'integer', minimum: 1, example: 1 },
          price: { type: 'number', minimum: 0, example: 250 },
        },
      },
      Order: {
        type: 'object',
        required: ['id', 'customerId', 'restaurantId', 'items', 'total', 'status', 'paymentStatus'],
        properties: {
          id: { type: 'string', format: 'uuid' },
          customerId: { type: 'string', format: 'uuid' },
          restaurantId: { type: 'string', format: 'uuid' },
          assignedRiderId: { type: 'string', format: 'uuid', nullable: true },
          items: { type: 'array', items: { $ref: '#/components/schemas/OrderItem' } },
          total: { type: 'number', example: 250 },
          deliveryLocation: { $ref: '#/components/schemas/Coordinates' },
          status: {
            type: 'string',
            enum: ['PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED'],
          },
          paymentStatus: {
            type: 'string',
            enum: ['PENDING', 'SUCCEEDED', 'FAILED', 'REFUNDED'],
          },
          version: { type: 'integer', example: 0 },
          createdAt: { type: 'string', format: 'date-time' },
          updatedAt: { type: 'string', format: 'date-time' },
        },
      },
      EtaEstimate: {
        type: 'object',
        required: ['available', 'estimateType', 'calculatedAt'],
        properties: {
          available: { type: 'boolean' },
          reason: { type: 'string', nullable: true },
          targetType: {
            type: 'string',
            enum: ['restaurant_pickup', 'customer_delivery'],
            nullable: true,
          },
          distanceKm: { type: 'number', example: 1.89 },
          etaMinutes: { type: 'integer', example: 5 },
          etaSeconds: { type: 'integer', example: 272 },
          averageSpeedKmh: { type: 'number', example: 25 },
          estimateType: { type: 'string', example: 'straight_line_haversine' },
          calculatedAt: { type: 'string', format: 'date-time' },
        },
      },
      TrackingSnapshot: {
        type: 'object',
        required: ['type', 'order_id', 'status', 'eta', 'timestamp'],
        properties: {
          type: { type: 'string', example: 'TRACKING_SNAPSHOT' },
          order_id: { type: 'string', format: 'uuid' },
          status: { type: 'string', example: 'PICKED_UP' },
          assigned_rider_id: { type: 'string', format: 'uuid', nullable: true },
          rider_location: { $ref: '#/components/schemas/Coordinates' },
          eta: { $ref: '#/components/schemas/EtaEstimate' },
          timestamp: { type: 'string', format: 'date-time' },
        },
      },
      RiderOffersResponse: {
        type: 'object',
        required: ['offers'],
        properties: {
          offers: {
            type: 'array',
            items: {
              type: 'object',
              required: ['offer_id', 'order_id'],
              properties: {
                offer_id: { type: 'string', format: 'uuid' },
                order_id: { type: 'string', format: 'uuid' },
              },
            },
          },
        },
      },
      EvalActorsRequest: {
        type: 'object',
        properties: {
          riders: { type: 'integer', minimum: 0, maximum: 1000, default: 10 },
          restaurants: { type: 'integer', minimum: 0, maximum: 500, default: 5 },
          customers: { type: 'integer', minimum: 0, maximum: 1000, default: 10 },
          near: { $ref: '#/components/schemas/Coordinates' },
          rider_capacity: { type: 'integer', minimum: 1, maximum: 20, default: 2 },
        },
      },
      EvalActorsResponse: {
        type: 'object',
        required: ['riders', 'restaurants', 'customers', 'rider_capacity'],
        properties: {
          riders: {
            type: 'array',
            items: {
              type: 'object',
              required: ['id', 'token', 'capacity'],
              properties: {
                id: { type: 'string' },
                token: { type: 'string' },
                capacity: { type: 'integer' },
              },
            },
          },
          restaurants: {
            type: 'array',
            items: {
              type: 'object',
              required: ['id', 'token'],
              properties: {
                id: { type: 'string' },
                token: { type: 'string' },
              },
            },
          },
          customers: {
            type: 'array',
            items: {
              type: 'object',
              required: ['id', 'token'],
              properties: {
                id: { type: 'string' },
                token: { type: 'string' },
              },
            },
          },
          rider_capacity: { type: 'integer', example: 2 },
        },
      },
      PaymentWebhookRequest: {
        type: 'object',
        required: ['id', 'type', 'data'],
        properties: {
          id: { type: 'string', example: 'evt-123' },
          type: { type: 'string', example: 'payment.succeeded' },
          data: {
            type: 'object',
            required: ['order_id', 'amount'],
            properties: {
              order_id: { type: 'string', example: 'order-uuid' },
              amount: {
                type: 'number',
                description:
                  'Payment amount in INR rupees (<= 2 decimal places). For example, 250 represents ₹250. The backend converts the amount to integer paise internally for exact comparison with order.total.',
                example: 250,
              },
            },
          },
        },
      },
      SupportAskRequest: {
        type: 'object',
        required: ['orderId', 'message'],
        properties: {
          orderId: { type: 'string', example: 'order-uuid' },
          message: { type: 'string', example: 'Where is my order?' },
        },
      },
      SupportAskResponse: {
        type: 'object',
        required: ['orderId', 'answer', 'dataSources'],
        properties: {
          orderId: { type: 'string' },
          answer: { type: 'string' },
          classification: {
            type: 'object',
            nullable: true,
            properties: {
              reason: { type: 'string', example: 'AWAITING_RIDER_ASSIGNMENT' },
              stage: { type: 'string', nullable: true },
              isDelayed: { type: 'boolean' },
              evidence: { type: 'array', items: { type: 'string' } },
              confidence: { type: 'string', enum: ['HIGH', 'MEDIUM', 'LOW'] },
              sufficientData: { type: 'boolean' },
            },
          },
          dataSources: {
            type: 'array',
            items: { type: 'string' },
            example: ['order_details', 'rider_location'],
          },
        },
      },
    },
  },
  paths: {
    '/health': {
      get: {
        tags: ['System'],
        summary: 'Health check',
        responses: {
          200: { description: 'MongoDB and Redis connected' },
          503: { description: 'Service degraded' },
        },
      },
    },
    '/api/auth/register': {
      post: {
        tags: ['Auth'],
        summary: 'Register a new customer account',
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: {
                type: 'object',
                required: ['name', 'email', 'password'],
                properties: {
                  name: { type: 'string', example: 'Alice' },
                  email: { type: 'string', format: 'email', example: 'alice@example.com' },
                  password: { type: 'string', minLength: 6, example: 'secret123' },
                  role: { type: 'string', enum: ['customer'], default: 'customer' },
                },
              },
            },
          },
        },
        responses: {
          201: { description: 'Customer registered and JWT returned' },
          400: { description: 'Validation error', content: { 'application/json': { schema: { $ref: '#/components/schemas/ErrorResponse' } } } },
          409: { description: 'Email already registered' },
        },
      },
    },
    '/api/auth/login': {
      post: {
        tags: ['Auth'],
        summary: 'Login with email and password',
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: {
                type: 'object',
                required: ['email', 'password'],
                properties: {
                  email: { type: 'string', format: 'email' },
                  password: { type: 'string' },
                },
              },
            },
          },
        },
        responses: {
          200: { description: 'Authenticated user and JWT' },
          401: { description: 'Invalid credentials' },
        },
      },
    },
    '/api/auth/me': {
      get: {
        tags: ['Auth'],
        summary: 'Get authenticated actor profile',
        security: [{ BearerAuth: [] }],
        responses: {
          200: { description: 'Authenticated actor identity' },
          401: { description: 'Unauthorized' },
        },
      },
    },
    '/api/eval/actors': {
      post: {
        tags: ['Evaluation'],
        summary: 'Seed evaluation actors (enabled only when ENABLE_EVAL_ACTORS=true)',
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: { $ref: '#/components/schemas/EvalActorsRequest' },
            },
          },
        },
        responses: {
          201: {
            description: 'Actors created with JWT tokens',
            content: {
              'application/json': {
                schema: { $ref: '#/components/schemas/EvalActorsResponse' },
              },
            },
          },
          404: { description: 'Disabled when ENABLE_EVAL_ACTORS is false' },
        },
      },
    },
    '/api/orders': {
      post: {
        tags: ['Orders'],
        summary: 'Create a new order (idempotent)',
        security: [{ BearerAuth: [] }],
        parameters: [
          {
            name: 'Idempotency-Key',
            in: 'header',
            required: true,
            schema: { type: 'string' },
            description: 'Unique client-generated idempotency key',
          },
        ],
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: {
                type: 'object',
                required: ['restaurantId', 'items'],
                properties: {
                  restaurantId: { type: 'string' },
                  items: { type: 'array', minItems: 1, items: { $ref: '#/components/schemas/OrderItem' } },
                  total: { type: 'number', description: 'Optional; if provided, must match item sum' },
                  deliveryLocation: { $ref: '#/components/schemas/Coordinates' },
                },
              },
            },
          },
        },
        responses: {
          201: {
            description: 'Order created (or idempotent replay returned)',
            content: { 'application/json': { schema: { $ref: '#/components/schemas/Order' } } },
          },
          400: { description: 'Missing Idempotency-Key, validation error, or total mismatch' },
          401: { description: 'Unauthorized' },
          403: { description: 'Forbidden role' },
          422: { description: 'Idempotency-Key reused with different payload' },
        },
      },
    },
    '/api/orders/{id}': {
      get: {
        tags: ['Orders'],
        summary: 'Get order details',
        security: [{ BearerAuth: [] }],
        parameters: [{ name: 'id', in: 'path', required: true, schema: { type: 'string' } }],
        responses: {
          200: {
            description: 'Order details',
            content: { 'application/json': { schema: { $ref: '#/components/schemas/Order' } } },
          },
          403: { description: 'Forbidden' },
          404: { description: 'Order not found' },
        },
      },
    },
    '/api/orders/{id}/status': {
      post: {
        tags: ['Orders'],
        summary: 'Transition order status',
        security: [{ BearerAuth: [] }],
        parameters: [{ name: 'id', in: 'path', required: true, schema: { type: 'string' } }],
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: {
                type: 'object',
                required: ['status'],
                properties: {
                  status: {
                    type: 'string',
                    enum: ['PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED'],
                  },
                  reason: { type: 'string' },
                },
              },
            },
          },
        },
        responses: {
          200: {
            description: 'Updated order',
            content: { 'application/json': { schema: { $ref: '#/components/schemas/Order' } } },
          },
          403: { description: 'Forbidden role or non-owner' },
          409: { description: 'Illegal transition, payment required, or concurrent modification' },
        },
      },
    },
    '/api/orders/{id}/track': {
      get: {
        tags: ['Orders'],
        summary: 'Stream real-time order tracking via Server-Sent Events (SSE)',
        description:
          'Supports Bearer JWT in Authorization header or a single-use 60s `?ticket=<uuid>` from `POST /api/orders/:id/track-ticket`. Emits `TRACKING_SNAPSHOT`, `RIDER_LOCATION_UPDATED`, `ORDER_STATUS_UPDATED`, `RIDER_ASSIGNED`, and periodic `: heartbeat` comments.',
        security: [{ BearerAuth: [] }],
        parameters: [
          { name: 'id', in: 'path', required: true, schema: { type: 'string' } },
          {
            name: 'ticket',
            in: 'query',
            required: false,
            schema: { type: 'string' },
            description: 'Optional single-use order-scoped SSE ticket',
          },
        ],
        responses: {
          200: {
            description: 'SSE event stream',
            content: {
              'text/event-stream': {
                schema: { type: 'string' },
                example:
                  'event: TRACKING_SNAPSHOT\ndata: {"type":"TRACKING_SNAPSHOT","order_id":"...","status":"PICKED_UP","eta":{"available":true,"etaMinutes":5}}\n\n: heartbeat\n\n',
              },
            },
          },
          401: { description: 'Unauthorized or invalid/expired ticket' },
          403: { description: 'Forbidden' },
        },
      },
    },
    '/api/orders/{id}/track-ticket': {
      post: {
        tags: ['Orders'],
        summary: 'Issue a short-lived single-use SSE ticket bound to user and orderId',
        security: [{ BearerAuth: [] }],
        parameters: [{ name: 'id', in: 'path', required: true, schema: { type: 'string' } }],
        responses: {
          201: {
            description: 'Single-use SSE ticket',
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  properties: {
                    ticket: { type: 'string', format: 'uuid' },
                    expiresInSeconds: { type: 'integer', example: 60 },
                  },
                },
              },
            },
          },
          403: { description: 'Forbidden' },
        },
      },
    },
    '/api/riders/{id}/location': {
      post: {
        tags: ['Riders'],
        summary: 'Update rider GPS coordinates in Redis GEO + 60s heartbeat',
        description:
          'Rider clients must send GPS updates approximately every 5 seconds. Each update refreshes the 60-second Redis heartbeat TTL; riders silent for 60 seconds are excluded from dispatch until a fresh location update arrives.',
        security: [{ BearerAuth: [] }],
        parameters: [{ name: 'id', in: 'path', required: true, schema: { type: 'string' } }],
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: { $ref: '#/components/schemas/Coordinates' },
            },
          },
        },
        responses: {
          200: { description: 'Location stored and broadcast for active assigned orders' },
          400: { description: 'Invalid coordinates' },
          403: { description: 'Rider cannot update another rider location' },
        },
      },
    },
    '/api/riders/{id}/offers': {
      get: {
        tags: ['Riders'],
        summary: 'List active pending offers for rider',
        security: [{ BearerAuth: [] }],
        parameters: [{ name: 'id', in: 'path', required: true, schema: { type: 'string' } }],
        responses: {
          200: {
            description: 'Pending offers',
            content: {
              'application/json': {
                schema: { $ref: '#/components/schemas/RiderOffersResponse' },
              },
            },
          },
          403: { description: 'Forbidden' },
        },
      },
    },
    '/api/riders/{id}/offers/{offerId}/accept': {
      post: {
        tags: ['Riders'],
        summary: 'Accept a pending dispatch offer atomically',
        security: [{ BearerAuth: [] }],
        parameters: [
          { name: 'id', in: 'path', required: true, schema: { type: 'string' } },
          { name: 'offerId', in: 'path', required: true, schema: { type: 'string' } },
        ],
        responses: {
          200: { description: 'Offer accepted and order assigned atomically' },
          403: { description: 'Offer does not belong to rider' },
          404: { description: 'Offer not found' },
          409: { description: 'Offer expired, already accepted, or cancelled' },
        },
      },
    },
    '/api/payments/webhook': {
      post: {
        tags: ['Payments'],
        summary: 'Process HMAC-signed payment webhook idempotently',
        security: [{ WebhookSignature: [] }],
        parameters: [
          {
            name: 'X-Signature',
            in: 'header',
            required: true,
            schema: { type: 'string' },
            description: 't=<unix_seconds>,v1=<hex_hmac_sha256>',
          },
        ],
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: { $ref: '#/components/schemas/PaymentWebhookRequest' },
            },
          },
        },
        responses: {
          200: { description: 'Payment processed (or duplicate event acknowledged idempotently)' },
          400: { description: 'Malformed JSON, unsupported event, invalid rupee precision, or amount mismatch' },
          401: { description: 'Missing, malformed, invalid, or expired X-Signature' },
          404: { description: 'Order not found' },
          409: { description: 'Event ID reused with conflicting payload' },
        },
      },
    },
    '/api/support/ask': {
      post: {
        tags: ['Support'],
        summary: 'Ask AI customer support about an order using server-grounded facts',
        security: [{ BearerAuth: [] }],
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: { $ref: '#/components/schemas/SupportAskRequest' },
            },
          },
        },
        responses: {
          200: {
            description: 'Grounded support answer, delay classification, and data sources',
            content: {
              'application/json': {
                schema: { $ref: '#/components/schemas/SupportAskResponse' },
              },
            },
          },
          403: { description: 'Forbidden' },
          404: { description: 'Order not found' },
          503: { description: 'AI_NOT_CONFIGURED or SUPPORT_DATA_UNAVAILABLE' },
          504: { description: 'AI_TIMEOUT' },
        },
      },
    },
  },
};

module.exports = openApiSpec;
