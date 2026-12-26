# Tomato Live — System Architecture

> Comprehensive technical architecture for **Tomato Live: Order Dispatch & Real-Time Tracking Backend** (`https://github.com/sheetanshumohan/Tomato-Live`).  
> Every module path, schema field, index, Redis key, BullMQ job ID, event name, and concurrency invariant in this document is verified directly against the current repository source code.

---

## Table of Contents

- [A. System Overview](#a-system-overview)
- [B. High-Level Architecture Diagram](#b-high-level-architecture-diagram)
- [C. Component Responsibilities](#c-component-responsibilities)
- [D. Data Model](#d-data-model)
- [E. Order State Machine](#e-order-state-machine)
- [F. End-to-End Order Creation & Payment Flow](#f-end-to-end-order-creation--payment-flow)
- [G. Rider Location Architecture](#g-rider-location-architecture)
- [H. Dispatch Algorithm](#h-dispatch-algorithm)
- [I. Concurrency & Double-Assignment Prevention](#i-concurrency--double-assignment-prevention)
- [J. Offer Expiry & Retry Behavior](#j-offer-expiry--retry-behavior)
- [K. Transactional Outbox & Worker Recovery](#k-transactional-outbox--worker-recovery)
- [L. Payment Architecture](#l-payment-architecture)
- [M. Real-Time Tracking Architecture](#m-real-time-tracking-architecture)
- [N. ETA Calculation](#n-eta-calculation)
- [O. AI Customer Support Architecture](#o-ai-customer-support-architecture)
- [P. Redis Key Design](#p-redis-key-design)
- [Q. API Contract Reference](#q-api-contract-reference)
- [R. Deployment Architecture](#r-deployment-architecture)
- [S. Performance & Benchmark Evidence](#s-performance--benchmark-evidence)
- [T. Engineering Trade-offs](#t-engineering-trade-offs)
- [U. Security, Failure Modes & Limitations](#u-security-failure-modes--limitations)
- [V. Future Improvements](#v-future-improvements)

---

## A. System Overview

**Tomato Live** is a backend-first food-delivery order dispatch, live tracking, payment webhook, and grounded AI customer support system built as a two-process modular monolith (API server + asynchronous BullMQ worker) in Node.js and Express.js.

- **Problem & Target Operating Scale:** Designed for the challenge scenario of ~50,000 orders/day in a single city, where restaurants mark orders `READY` and the platform must discover nearby online riders with available capacity within seconds, issue 30-second assignment offers, prevent double assignments or capacity overflows under concurrency, stream live rider GPS and ETAs to customers, verify payment webhooks, and answer customer support questions from live backend state.
- **Design Target vs. Measured Throughput:** The ~50,000 orders/day figure is the problem statement's target operating scale — it has **not** been load-tested at 50,000 sustained orders/day. What *has* been measured is an isolated local benchmark of **100 riders and 300 orders completed in 26.57s (11.29 orders/sec)** with zero double assignments and zero capacity violations (see [Section S](#s-performance--benchmark-evidence)).

---

## B. High-Level Architecture Diagram

The API (`src/server.js`) and Background Worker (`src/worker.js`) run as independently deployed Node.js services sharing MongoDB (replica set) and Redis. *(Note: Queue and worker definitions live in `src/modules/dispatch/`; there are no separate `src/jobs/` or `src/queues/` directories.)*

```mermaid
flowchart TB
  subgraph Clients
    C[Customer]
    R[Restaurant]
    D[Rider]
    P[Mock Payment Provider]
  end

  subgraph Render_Private_Network["API & Worker Processes"]
    API["Express REST API + Socket.IO + SSE\n(src/server.js + src/app.js)"]
    W["Background Worker + Outbox Poller\n(src/worker.js)"]
  end

  subgraph Data_Stores["Persistent & In-Memory Stores"]
    MDB[("MongoDB Replica Set\nOrders, Offers, Batches, Users,\nOutboxEvent, IdempotencyKey, WebhookEvent")]
    RDS[("Redis / Key Value\nriders:geo, rider:heartbeat:*,\nratelimit:*, sse:ticket:*, Pub/Sub, BullMQ")]
  end

  LLM["OpenAI-Compatible LLM API\n(AI_BASE_URL)"]

  C -->|"REST / SSE / Socket.IO"| API
  R -->|"REST / Socket.IO"| API
  D -->|"GPS every 5s / Offer Accept / Socket.IO"| API
  P -->|"POST /api/payments/webhook\n(HMAC X-Signature)"| API

  API -->|"ACID Transactions + Reads"| MDB
  API -->|"GEOADD, Heartbeat TTL, Tickets, Pub/Sub"| RDS
  API -->|"Tool Calling + Server Facts"| LLM

  MDB -->|"Transactional Outbox (ORDER_READY)"| W
  W <-->|"BullMQ queue: order-dispatch"| RDS
  W -->|"Dispatch, Offer Creation/Expiry,\nCapacity Reservation, Reconciler"| MDB
  W -->|"Publish OFFER_CREATED & Tracking Events"| RDS
  RDS -->|"Pub/Sub Fan-out"| API
```

---

## C. Component Responsibilities

| # | Component | Source Path | Responsibilities |
|---:|---|---|---|
| 1 | **REST API Server** | [src/server.js](src/server.js), [src/app.js](src/app.js) | Binds `0.0.0.0:PORT`, configures Helmet, CORS (`SOCKET_ALLOWED_ORIGINS` in prod), raw-body capture for `/api/payments/webhook`, `/health`, Swagger `/docs`, and graceful `SIGINT`/`SIGTERM` shutdown. |
| 2 | **Auth & RBAC** | [src/modules/auth/](src/modules/auth/), [src/middleware/auth.js](src/middleware/auth.js), [src/utils/](src/utils/) | `bcrypt` password hashing, JWT signing/verification, `authenticate` & `authorize(...roles)` middleware; public `/api/auth/register` restricted to `customer`. |
| 3 | **Order Service** | [src/modules/orders/](src/modules/orders/) | Transactional `Idempotency-Key` fencing with lease tokens, item-total validation, RBAC order reads, legal state transitions (`orderStateMachine.js`), transactional `ORDER_READY` & `ORDER_STATUS_UPDATED` outbox writes, capacity release on `DELIVERED`/`CANCELLED`. |
| 4 | **Rider Location Service** | [src/modules/riders/riders.service.js](src/modules/riders/riders.service.js) | Validates GPS updates, executes atomic Redis pipeline (`GEOADD` + `SET EX 60`), filters nearby riders by live heartbeat keys, lists `PENDING` offers, delegates offer acceptance. |
| 5 | **Dispatch Service** | [src/modules/dispatch/dispatch.service.js](src/modules/dispatch/dispatch.service.js) | Round-based rider rotation, nearest-rider-first sorting (with `lastOfferedAt` and `riderId` tie-breakers), surge-aware radius & batching integration, atomic capacity reservation, 30s `Offer` creation, expiry-vs-accept atomic resolution, bounded exponential backoff, generation/round/retry fencing, structured JSON logging. |
| 6 | **Surge Dispatch Service** | [src/modules/dispatch/surge.service.js](src/modules/dispatch/surge.service.js) | Estimates local `READY` unassigned demand vs. online eligible rider supply, classifies `NORMAL` / `ELEVATED` / `HIGH` surge, expands search radius up to `DISPATCH_MAX_SEARCH_RADIUS_KM` (`15 km`), and falls back safely to `NORMAL` base radius on estimation failure. |
| 7 | **Batch Dispatch Service & Model** | [src/modules/dispatch/batch.service.js](src/modules/dispatch/batch.service.js), [src/models/Batch.js](src/models/Batch.js) | Pairs up to 2 paid `READY` unassigned same-restaurant orders within `DISPATCH_BATCH_MAX_STOP_GAP_KM` (`3 km`) and `DISPATCH_BATCH_MAX_DETOUR_KM` (`3 km`) via Haversine compatibility, reserves 2 rider slots atomically, handles atomic batch accept/expire, and supports independent delivery/cancellation lifecycles and multi-stop ETA. |
| 8 | **Rate Limiter** | [src/middleware/rateLimiter.js](src/middleware/rateLimiter.js) | Uses shared `ioredis` client with atomic Lua `INCR` + `PEXPIRE` fixed-window counters (`RATE_LIMIT_WINDOW_MS=60000ms`): IP-based quotas for `auth:login` (`20`) and `auth:register` (`20`); authenticated `user:<id>` quotas for `orders:create` (`20`), `support:ask` (`10`), and `riders:location` (`20`). Returns `429 RATE_LIMIT_EXCEEDED` and fails closed (`503 RATE_LIMIT_UNAVAILABLE`) on Redis failure; excludes SSE, track-ticket, Socket.IO, payment webhook, `/health`, `/docs`, and `/api/eval/actors`. |
| 9 | **BullMQ Workers & Queue** | [src/modules/dispatch/dispatch.queue.js](src/modules/dispatch/dispatch.queue.js), [dispatch.worker.js](src/modules/dispatch/dispatch.worker.js), [src/worker.js](src/worker.js) | Queue `order-dispatch` (`attempts: 5`, exponential backoff `500ms`, `removeOnComplete: 500`, `removeOnFail: 500`); Worker (`concurrency: 5`, `lockDuration: 15000ms`, `stalledInterval: 10000ms`) processes `dispatch-order` and `expire-offer`. |
| 10 | **MongoDB Connection** | [src/config/db.js](src/config/db.js) | Mongoose connection pool (`maxPoolSize: 20`, `serverSelectionTimeoutMS: 5000`) supporting multi-document replica-set transactions. |
| 11 | **Redis Connection** | [src/config/redis.js](src/config/redis.js) | `ioredis` client factory (`maxRetriesPerRequest: null` for BullMQ, `enableReadyCheck: true`, reconnect backoff). |
| 12 | **Payment Webhook** | [src/modules/payments/](src/modules/payments/) | `webhookSignature.service.js` (`timingSafeEqual` HMAC-SHA256 + timestamp skew check), INR rupee input converted to integer paise for exact comparison, transactional `WebhookEvent` + `Order.paymentStatus = 'SUCCEEDED'`. |
| 13 | **Tracking Service** | [src/modules/tracking/tracking.service.js](src/modules/tracking/tracking.service.js) | Redis Pub/Sub fan-out (`tracking:order:<orderId>`), initial snapshot builder, single-use `GETDEL` SSE tickets (`sse:ticket:<ticket>`). |
| 14 | **SSE Endpoint** | [src/modules/tracking/tracking.controller.js](src/modules/tracking/tracking.controller.js) | `GET /api/orders/:id/track` (`text/event-stream`), subscribes before snapshot, buffers mid-init events, flushes in order, sends 15s heartbeat comments, cleans up on close. |
| 15 | **Socket.IO Gateway** | [src/modules/tracking/socket.js](src/modules/tracking/socket.js) | JWT handshake auth, `order:<orderId>` room snapshot + buffered handoff, `rider:<riderId>` `offers:sync` with bounded retries (`offers:sync:error` on failure) and live `offer:created` forwarding. |
| 16 | **ETA Service** | [src/modules/tracking/eta.service.js](src/modules/tracking/eta.service.js) | Haversine straight-line distance + `AVERAGE_RIDER_SPEED_KMH` (`25 km/h`), targets restaurant pickup when `READY`, customer `deliveryLocation` when `PICKED_UP`, and includes Stop 1 detour for batched Stop 2 orders until Stop 1 completes. |
| 17 | **AI Support** | [src/modules/support/](src/modules/support/) | OpenAI-compatible adapter (`aiProvider.service.js`), Zod-validated tools (`supportTools.service.js`), mandatory server-side fact retrieval & allowlisted factual templates (`support.service.js`). |
| 18 | **Outbox & Reconciler** | [src/modules/dispatch/outboxProcessor.js](src/modules/dispatch/outboxProcessor.js) | 500ms poller: `processOutboxOnce()`, `processTrackingOutboxOnce()`, `recoverDispatchState()`, `reconcileOrphanReadyOrders()`, plus `DISPATCH_UNASSIGNED_ALERT` warnings. |
| 19 | **Eval Seeding** | [src/modules/eval/](src/modules/eval/) | Flag-gated (`ENABLE_EVAL_ACTORS=true`) `POST /api/eval/actors` creating temporary customers, restaurants, and riders with JWTs. |

---

## D. Data Model

All collections live in MongoDB via Mongoose (`src/models/`).

```mermaid
erDiagram
  USER ||--o{ ORDER : "places (customerId)"
  USER ||--o{ ORDER : "fulfills (restaurantId)"
  USER ||--o{ ORDER : "delivers (assignedRiderId)"
  USER ||--o{ OFFER : "receives (riderId)"
  USER ||--o{ BATCH : "receives (riderId)"
  ORDER ||--o{ OFFER : "dispatches (orderId)"
  BATCH ||--|{ ORDER : "groups_2 (batchId / orderIds)"
  BATCH ||--|{ OFFER : "tracks_2 (batchId / offerIds)"
  ORDER ||--o{ WEBHOOK_EVENT : "paid_by (orderId)"
  ORDER ||--o{ OUTBOX_EVENT : "emits (aggregateId)"
  USER ||--o{ IDEMPOTENCY_KEY : "scopes (actorId)"

  USER {
    string id PK "UUID, unique"
    string email UK "unique, lowercase"
    string role "customer|restaurant|rider|admin"
    number riderCapacity "default 2, min 1"
    number activeOrderCount "default 0, min 0"
    number reservedOrderCount "default 0, min 0"
    boolean isAvailable "default true"
    object location "lat, lng"
  }

  ORDER {
    string id PK "UUID, unique"
    string customerId FK
    string restaurantId FK
    string assignedRiderId FK "nullable"
    string batchId FK "nullable"
    number batchStopSequence "1|2|null"
    number total "min 0"
    string status "PLACED..DELIVERED|CANCELLED"
    string paymentStatus "PENDING|SUCCEEDED|FAILED|REFUNDED"
    boolean capacityReleased "default false"
    number dispatchGeneration "default 0"
    number dispatchRound "default 0"
    number dispatchRetryCount "default 0"
    date nextDispatchRetryAt "nullable"
    number version "default 0"
  }

  OFFER {
    string offerId PK "UUID, unique"
    string orderId FK
    string riderId FK
    string batchId FK "nullable"
    string status "PENDING|ACCEPTED|EXPIRED|CANCELLED"
    number attemptNumber "min 1"
    number dispatchRound "default 0"
    date expiresAt
    number expiryJobGeneration "default 0"
    date notificationSentAt "nullable"
    number nextDispatchGeneration "default 0"
  }

  BATCH {
    string batchId PK "UUID, unique"
    string restaurantId FK
    array orderIds "exactly 2 order IDs"
    array offerIds "exactly 2 offer IDs"
    string primaryOfferId FK
    string riderId FK
    string assignedRiderId FK "nullable"
    string status "PENDING|ACCEPTED|EXPIRED|CANCELLED|COMPLETED"
    date expiresAt
    array stops "orderId, sequence 1|2, location, distanceFromPrevKm, status"
    number totalRouteDistanceKm "min 0"
    number detourKm "min 0"
    date expiryJobScheduledAt "nullable"
    number expiryJobGeneration "default 0"
  }
```

### Verified Schemas & Indexes

1. **`User` ([User.js](src/models/User.js)):**
   - Fields: `id` (UUID, unique), `name`, `email` (unique, lowercase), `passwordHash` (`select: false`), `role` (`customer|restaurant|rider|admin`, indexed), `riderCapacity` (default `2`), `activeOrderCount` (default `0`), `reservedOrderCount` (default `0`), `isAvailable` (default `true`, indexed), `location` (`{ lat, lng }`), `isEvalActor` (default `false`), `createdAt`, `updatedAt`.
2. **`Order` ([Order.js](src/models/Order.js)):**
   - Fields: `id` (UUID, unique), `customerId` (indexed), `restaurantId` (indexed), `assignedRiderId` (default `null`, indexed), `batchId` (default `null`, indexed), `batchStopSequence` (default `null`), `items` (`[{ name, quantity, price }]`), `total`, `deliveryLocation` (`{ lat, lng }`), `status` (indexed), `paymentStatus` (default `'PENDING'`), `cancellationReason`, `cancelledBy`, `capacityReleased` (default `false`), `dispatchGeneration` (`0`), `dispatchRound` (`0`), `dispatchRetryCount` (`0`), `nextDispatchRetryAt` (`null`), `version` (`0`), `createdAt`, `updatedAt`.
   - Compound indexes: `{ customerId: 1, createdAt: -1 }`, `{ restaurantId: 1, status: 1 }`.
3. **`Offer` ([Offer.js](src/models/Offer.js)):**
   - Fields: `offerId` (UUID, unique), `orderId`, `riderId` (indexed), `batchId` (default `null`, indexed), `status` (`PENDING|ACCEPTED|EXPIRED|CANCELLED`, indexed), `expiresAt`, `attemptNumber`, `dispatchRound` (`0`), `expiryJobScheduledAt`, `expiryJobGeneration` (`0`), `notificationSentAt`, `nextDispatchScheduledAt`, `nextDispatchGeneration` (`0`), `createdAt`, `updatedAt`.
   - Indexes:
     - `uniq_pending_offer_per_order`: `{ orderId: 1 }` with `unique: true, partialFilterExpression: { status: 'PENDING' }`
     - `{ orderId: 1, riderId: 1 }`
     - `{ riderId: 1, status: 1, expiresAt: 1 }`
4. **`Batch` ([Batch.js](src/models/Batch.js)):**
   - Fields: `batchId` (UUID, unique), `restaurantId` (indexed), `orderIds` (length-2 array), `offerIds` (length-2 array), `primaryOfferId` (indexed), `riderId` (indexed), `assignedRiderId` (default `null`), `status` (`PENDING|ACCEPTED|EXPIRED|CANCELLED|COMPLETED`, indexed), `expiresAt`, `stops` (`[{ orderId, sequence: 1|2, location: { lat, lng }, distanceFromPrevKm, status: PENDING|PICKED_UP|DELIVERED|CANCELLED }]`), `totalRouteDistanceKm`, `detourKm`, `expiryJobScheduledAt` (default `null`), `expiryJobGeneration` (`0`), `createdAt`, `updatedAt`.
   - Indexes:
     - `uniq_active_batch_per_order`: `{ orderIds: 1 }` with `unique: true, partialFilterExpression: { status: { $in: ['PENDING', 'ACCEPTED'] } }`
     - `{ riderId: 1, status: 1, expiresAt: 1 }`
5. **`IdempotencyKey` ([IdempotencyKey.js](src/models/IdempotencyKey.js)):**
   - Fields: `key`, `method`, `path`, `actorId`, `requestHash`, `status` (`PROCESSING|COMPLETED|FAILED`), `processingToken`, `responseStatus`, `responseBody`, `processingExpiresAt` (default +15s lease), `expiresAt` (default +24h TTL).
   - Indexes: `{ key: 1, method: 1, path: 1, actorId: 1 }` (unique), `{ expiresAt: 1 }` (`expireAfterSeconds: 0` TTL).
6. **`WebhookEvent` ([WebhookEvent.js](src/models/WebhookEvent.js)):**
   - Fields: `eventId` (unique), `eventType`, `orderId` (indexed), `payloadHash`, `status` (`PROCESSED`), `processedAt`, `createdAt`, `updatedAt`.
7. **`OutboxEvent` ([OutboxEvent.js](src/models/OutboxEvent.js)):**
   - Fields: `id` (UUID, unique), `eventType`, `aggregateType`, `aggregateId`, `dedupeKey` (default `'default'`), `payload`, `status` (`PENDING|PROCESSING|PROCESSED|FAILED`, indexed), `attempts`, `leaseExpiresAt`, `lockedBy`, `processedAt`, `createdAt`, `updatedAt`.
   - Indexes: `{ eventType: 1, aggregateId: 1, dedupeKey: 1 }` (unique), `{ status: 1, leaseExpiresAt: 1, createdAt: 1 }`.

**Why separate collections?** `Offer` history is persisted separately from `Order` to enforce the partial unique `PENDING` constraint per order, track per-round attempts (`dispatchRound`), and serve reconnect `offers:sync` without scanning embedded arrays. `OutboxEvent`, `IdempotencyKey`, and `WebhookEvent` have independent lifecycles (leases, TTLs, replay hashes) decoupled from `Order` mutations.

---

## E. Order State Machine

Implemented in [orderStateMachine.js](src/modules/orders/orderStateMachine.js) and [orders.service.js](src/modules/orders/orders.service.js):

```mermaid
stateDiagram-v2
  [*] --> PLACED: POST /api/orders
  PLACED --> ACCEPTED: restaurant or admin\n(requires paymentStatus = SUCCEEDED)
  PLACED --> CANCELLED: customer, restaurant, or admin
  ACCEPTED --> READY: restaurant or admin\n(writes ORDER_READY outbox)
  ACCEPTED --> CANCELLED: customer, restaurant, or admin
  READY --> PICKED_UP: assigned rider or admin
  READY --> CANCELLED: restaurant or admin\n(cancels PENDING offer + releases capacity)
  PICKED_UP --> DELIVERED: assigned rider or admin\n(releases activeOrderCount)
  DELIVERED --> [*]
  CANCELLED --> [*]
```

- **Payment Gate:** `PLACED → ACCEPTED` checks `order.paymentStatus === 'SUCCEEDED'` (returns `409 PAYMENT_REQUIRED` otherwise).
- **Illegal Transitions:** Any transition not in `TRANSITIONS[currentStatus]` throws `409 INVALID_STATE_TRANSITION`; unauthorized role throws `403 FORBIDDEN_TRANSITION`.
- **Concurrency Protection (`updateOrderStatus`):** Executes inside a MongoDB transaction using `Order.findOneAndUpdate({ id: orderId, status: currentStatus }, { $set: { status: nextStatus, ... }, $inc: { version: 1 } })`. Concurrent conflicting status updates fail cleanly with `409 INVALID_STATE_TRANSITION`.
- **Order Creation Idempotency (`Idempotency-Key`):** Uses `IdempotencyKey` with a 15-second `processingExpiresAt` lease and unique `processingToken`. A stale worker cannot commit an order after its lease is reclaimed because the order-creation transaction checks `status: 'PROCESSING'` and `processingToken`.
- **Refund Disclosure:** Paid cancellations do **not** trigger refunds; no refund endpoint or gateway reversal workflow is implemented.

---

## F. End-to-End Order Creation & Payment Flow

```mermaid
sequenceDiagram
  autonumber
  participant C as Customer
  participant API as Express API
  participant DB as MongoDB (rs0)
  participant Pay as Payment Webhook Caller
  participant R as Restaurant
  participant Poller as Outbox Poller (Worker)
  participant Q as BullMQ (Redis)

  C->>API: POST /api/orders (Bearer JWT + Idempotency-Key)
  API->>DB: Claim IdempotencyKey (processingToken, 15s lease)
  API->>DB: Tx: verify token, compute total from items, insert Order (PLACED, PENDING), mark key COMPLETED
  API-->>C: 201 { id, status: "PLACED", total }

  Pay->>API: POST /api/payments/webhook (X-Signature: t=...,v1=..., amount in INR rupees)
  API->>API: Verify HMAC-SHA256 on rawBody + timestamp tolerance + convert rupees to exact integer paise
  API->>DB: Tx: insert WebhookEvent (eventId, payloadHash) + set Order.paymentStatus = SUCCEEDED
  API-->>Pay: 200 { received: true }

  R->>API: POST /api/orders/:id/status { status: "ACCEPTED" }
  API->>DB: Tx: conditional status PLACED->ACCEPTED (paymentStatus=SUCCEEDED) + ORDER_STATUS_UPDATED outbox
  API-->>R: 200 ACCEPTED

  R->>API: POST /api/orders/:id/status { status: "READY" }
  API->>DB: Tx: conditional status ACCEPTED->READY + ORDER_READY & ORDER_STATUS_UPDATED outbox events
  API-->>R: 200 READY

  Poller->>DB: Claim ORDER_READY outbox (lease 10s)
  Poller->>Q: Enqueue dispatch-order (jobId: dispatch-<orderId>)
  Poller->>DB: Mark outbox PROCESSED
```

---

## G. Rider Location Architecture

Implemented in [riders.service.js](src/modules/riders/riders.service.js):

- **Update Cadence:** Rider clients are expected to send `POST /api/riders/:id/location` approximately every **5 seconds** with `{ lat, lng }`.
- **Pipeline Ingestion:** `updateRiderLocation()` validates authorization (`rider` self or `admin`) and Zod coordinates, then runs a 2-command Redis pipeline (`GEOADD riders:geo <lng> <lat> <riderId>` and `SET rider:heartbeat:<riderId> <timestamp> EX 60`). Both pipeline replies are verified; on any error, `503 REDIS_LOCATION_ERROR` is returned and no tracking broadcast is sent.
- **No MongoDB Write Per Ping:** High-frequency GPS coordinates are stored only in Redis so 5-second updates from hundreds of riders do not thrash MongoDB disks or replica-set oplogs.
- **Offline Filtering:** `findNearbyOnlineRiders()` runs `GEOSEARCH riders:geo FROMLONLAT <lng> <lat> BYRADIUS <radiusKm> km ASC WITHDIST`, then pipelines `EXISTS rider:heartbeat:<id>` for all returned members. Riders whose 60s heartbeat expired are excluded even though their member remains in `riders:geo`.

```mermaid
sequenceDiagram
  participant Rider
  participant API as Express API
  participant Redis
  participant Mongo as MongoDB

  Rider->>API: POST /api/riders/:id/location { lat, lng }
  API->>Redis: PIPELINE: GEOADD riders:geo lng lat id + SET rider:heartbeat:id ts EX 60
  Redis-->>API: [OK, OK]
  API->>Mongo: Order.find({ assignedRiderId: id, status: IN [ACCEPTED, READY, PICKED_UP] })
  loop For each active assigned order
    API->>API: calculateOrderEta(order, { lat, lng })
    API->>Redis: PUBLISH tracking:order:<orderId> RIDER_LOCATION_UPDATED
  end
  API-->>Rider: 200 { status: "ok", riderId, lat, lng, heartbeatTtlSeconds: 60 }
```

---

## H. Dispatch Algorithm

Implemented in [dispatch.service.js](src/modules/dispatch/dispatch.service.js), [surge.service.js](src/modules/dispatch/surge.service.js), [batch.service.js](src/modules/dispatch/batch.service.js), and [outboxProcessor.js](src/modules/dispatch/outboxProcessor.js):

1. **Trigger & Outbox:** `ORDER_READY` outbox event is claimed by `processOutboxOnce()` and enqueued as `dispatch-order` (`jobId: dispatch-${orderId}`) with `expectedDispatchRound`, `expectedDispatchGeneration`, and `expectedRetryCount`.
2. **Pre-Checks & Fencing:** `dispatchOrder()` loads `Order`, checks `status === 'READY' && assignedRiderId === null`, validates `expectedDispatchRound`, `expectedDispatchGeneration`, `expectedRetryCount`, and rejects if `nextDispatchRetryAt > now` (`RETRY_COOLDOWN_ACTIVE`) or if a `PENDING` `Offer` already exists.
3. **Surge-Aware Radius Estimation (`surge.service.js`):**
   - Evaluates local `READY` unassigned order demand across restaurants within `DISPATCH_SEARCH_RADIUS_KM` (`10 km` base radius) and eligible online rider supply (fresh 60s heartbeat + `isAvailable: true` + `activeOrderCount + reservedOrderCount < riderCapacity`).
   - Computes `surgeRatio = localDemandCount / max(localSupplyCount, 1)`: `NORMAL` (`< 1.5`), `ELEVATED` (`>= 1.5`, `1.25x` → `12.5 km`), and `HIGH` (`>= 2.5`, `1.5x` → `15 km`).
   - Zero base-radius riders with positive demand (`localDemandCount > 0 && localSupplyCount === 0`) triggers `HIGH` surge; zero demand with zero supply remains `NORMAL`.
   - Enforces `effectiveRadiusKm = min(DISPATCH_MAX_SEARCH_RADIUS_KM, baseRadiusKm * multiplier)` (`15 km` max). If estimation fails, safely falls back to `NORMAL` / base radius (`fallbackUsed: true`).
   - **Dispatch-Only Policy:** Surge affects dispatch search radius only, never customer pricing or order totals.
4. **Discovery, Round Filtering & Nearest-Rider-First Ranking:** Calls `findNearbyOnlineRiders()` (Redis GEO + 60s heartbeat within `effectiveRadiusKm`), queries MongoDB `User` for available capacity, excludes riders already attempted in `currentRound` (`dispatchRound === currentRound`), and sorts candidates by:
   1. **Nearest eligible rider by distance** (`distanceKm` ascending, `1e-6` epsilon).
   2. **Least recently offered** (`lastOfferedAt` ascending) as a secondary fairness tie-breaker.
   3. **Rider ID lexicographically** (`a.localeCompare(b)`) as a deterministic tie-breaker.
5. **Two-Order Batching or Single-Order Transactional Reservation:**
   - If `DISPATCH_BATCHING_ENABLED=true`, `findBatchPartner()` checks for a second paid, `READY`, unassigned order from the **same restaurant** with `stopGapKm <= DISPATCH_BATCH_MAX_STOP_GAP_KM` (`3 km`) and `detourKm <= DISPATCH_BATCH_MAX_DETOUR_KM` (`3 km`) and no active `PENDING` offer. If a candidate rider has `riderCapacity - activeOrderCount - reservedOrderCount >= 2`, `createBatchOffer()` atomically reserves `2` slots and creates a `Batch` + two `PENDING` `Offer`s in one MongoDB transaction.
   - Otherwise, single-order dispatch loops over sorted candidates; inside `session.withTransaction`:
     - Locks `Order` with `orderLockFilter` (`status: 'READY'`, `assignedRiderId: null`, `dispatchRound`, `expectedDispatchGeneration`, `expectedRetryCount` — with `$or` legacy `$exists: false` support when `0`).
     - Atomically reserves rider slot (`activeOrderCount + reservedOrderCount < riderCapacity` → `$inc: { reservedOrderCount: 1 }`).
     - Creates `PENDING` `Offer` (`expiresAt = now + 30s`, `attemptNumber = priorCount + 1`, `dispatchRound = currentRound`).
     - Resets `dispatchRetryCount = 0` and `nextDispatchRetryAt = null` **only after** reservation and offer creation succeed.
6. **Notification & Expiry Scheduling:** Calls `publishOfferNotification()` (best-effort Redis Pub/Sub including additive batch fields; `PENDING` Offer remains authoritative) and `scheduleOfferExpiryJob()` (`expire-${offerId}` delayed 30s via `ensureBullMQJobScheduled()`).
7. **Exhaustion, Round Advancement & Bounded Retry:** If no riders exist within `DISPATCH_MAX_SEARCH_RADIUS_KM` or no offer is created:
   - Distinguishes `NO_ONLINE_RIDERS`, `NO_CAPACITY`, `ROUND_EXHAUSTED` (when `eligibleUsers > 0` and all were attempted in `currentRound` and no `PENDING` offer exists), or `NO_ELIGIBLE_RIDERS`.
   - Atomically claims `dispatchRetryCount + 1` and `nextDispatchRetryAt = now + min(3s * 2^retryCount, 30s)` (and increments `dispatchRound` **only** on `ROUND_EXHAUSTED`).
   - Schedules `dispatch-retry-${orderId}-round-${targetRound}-gen-${gen}-r-${retryStep}` via `ensureBullMQJobScheduled()` so READY orders are recovered and retried without dropping.

```text
function dispatchOrder(orderId, opts):
  order = loadOrder(orderId)
  assert READY & unassigned & fences(round, gen, retryCount) & cooldown(nextDispatchRetryAt <= now)
  assert no PENDING offer & valid restaurant.location

  surge = evaluateLocalSurge(restaurant, baseRadiusKm=10, maxRadiusKm=15) // NORMAL|ELEVATED|HIGH, fallback NORMAL on error
  nearbyOnline = findNearbyOnlineRiders(restaurant.location, surge.effectiveRadiusKm) // GEO + 60s heartbeat
  eligible = queryMongoRiders(nearbyOnline, isAvailable=true, active+reserved < capacity)
  candidates = eligible
    .exclude(attemptedInRound(orderId, order.dispatchRound))
    .sortBy(distanceKm ASC, lastOfferedAt ASC, riderId ASC)

  if DISPATCH_BATCHING_ENABLED and candidates has rider with availableCapacity >= 2:
    partner = findBatchPartner(order, sameRestaurant=true, stopGap<=3km, detour<=3km)
    if partner: try createBatchOffer(order, partner, rider) -> commit 2-slot tx & return

  for riderId in candidates:
    tx:
      lockOrder(orderId, READY, unassigned, fences) -> abort/return if stale
      reserveRider(riderId, active+reserved < capacity, +1 reservedOrderCount) -> rollback & continue if full
      createOffer(PENDING, attemptNumber+1, dispatchRound, expiresAt=now+30s)
      resetOrderRetryState(dispatchRetryCount=0, nextDispatchRetryAt=null)
    if committed:
      publishOfferNotification(offer)
      scheduleOfferExpiryJob(offer, delay=30s)
      logStructured("OFFER_CREATED"); return

  reason = classifyFailure(nearbyOnline, eligible, candidates)
  shouldAdvanceRound = (reason == "ROUND_EXHAUSTED" and !existsPendingOffer)
  delay = min(3000 * 2^min(retryCount, 6), 30000)
  claimed = atomicClaimRetry(orderId, expectedRound, expectedRetryCount, +1 retry, shouldAdvanceRound ? +1 round : +0, nextRetryAt=now+delay)
  if claimed:
    ensureBullMQJobScheduled("dispatch-retry-...", delay, fences)
```

---

## I. Concurrency & Double-Assignment Prevention

All correctness invariants live in **MongoDB** (transactions, conditional atomic updates, and unique indexes); Redis is never the sole source of truth for assignments or capacity. There are **no** custom Redis Lua scripts for locking/assignment in application code (BullMQ internally uses its own standard Lua scripts for queue state).

| Invariant | Mechanism (MongoDB) |
|---|---|
| **At most 1 `PENDING` offer per order** | Partial unique index `uniq_pending_offer_per_order` on `Offer` (`{ orderId: 1 }` where `status: 'PENDING'`). |
| **At most 1 assigned rider per order** | `acceptOffer()` atomically updates `Order` only if `{ id, status: 'READY', assignedRiderId: null }`. |
| **Rider capacity never exceeded** | `User.findOneAndUpdate` checks `$expr: { $lt: [{ $add: ['$activeOrderCount', '$reservedOrderCount'] }, '$riderCapacity'] }`. |
| **Accept vs. Expiry race** | `acceptOffer()` requires `{ status: 'PENDING', expiresAt: { $gt: now } }`; `expireOffer()` requires `{ status: 'PENDING', expiresAt: { $lte: now } }`. Exactly one wins. |
| **Stale worker generation/round fencing** | `dispatchOrder()` checks `dispatchRound`, `dispatchGeneration`, and `dispatchRetryCount` inside the transaction (`$and` + legacy `$exists: false` for `0`). |
| **Double capacity release impossible** | `Order.findOneAndUpdate(..., { capacityReleased: false })` sets `capacityReleased: true` in the same tx as `$inc: { activeOrderCount: -1 }`, verifying `matchedCount === 1 && modifiedCount === 1`. |
| **Order in at most 1 active batch** | `Batch` partial unique index `uniq_active_batch_per_order` on `{ orderIds: 1 }` (`status: { $in: ['PENDING', 'ACCEPTED'] }`). |
| **Batch eligibility & 2-slot reservation** | `createBatchOffer()` verifies both orders are paid `READY`, unassigned, and from the same restaurant inside the transaction, and atomically reserves `2` slots (`activeOrderCount + reservedOrderCount <= riderCapacity - 2`). |
| **All-or-nothing batch acceptance** | `acceptBatchOffer()` atomically transitions `Batch` (`PENDING -> ACCEPTED`), both `Offer`s (`PENDING -> ACCEPTED`), both `Order`s (`assignedRiderId`, `batchId`, `batchStopSequence`), and rider `reservedOrderCount -2` / `activeOrderCount +2` in one MongoDB transaction. |
| **Atomic batch expiry & stale job safety** | `expireBatchOffer()` requires `{ status: 'PENDING', expiresAt: { $lte: now }, expiryJobGeneration }`, transitions `Batch` and pending `Offer`s to `EXPIRED`, and releases both reservations (`-releaseCount`) exactly once; accepted batches cannot be expired by stale delayed jobs. |
| **Independent delivery & cancellation lifecycle** | Each order in a batch transitions `PICKED_UP -> DELIVERED` or `CANCELLED` independently (`orders.service.js`); delivering one order never completes the partner order (`Batch.status` becomes `COMPLETED` only when all stops are `DELIVERED` or `CANCELLED`). Cancelling a `PENDING` batch cancels both offers and releases `reservedOrderCount`; cancelling an `ACCEPTED` order marks only its stop `CANCELLED` while preserving the partner order's valid lifecycle. |

```mermaid
sequenceDiagram
  participant W1 as Dispatch/Expiry Worker (Expiry)
  participant R1 as Rider 1 (Accept)
  participant DB as MongoDB Transaction

  par Simultaneous Accept and Expire
    R1->>DB: acceptOffer: findOneAndUpdate Offer { status: PENDING, expiresAt > now } -> ACCEPTED
    W1->>DB: expireOffer: findOneAndUpdate Offer { status: PENDING, expiresAt <= now } -> EXPIRED
  end
  Note over DB: Document write lock serializes both updates, only one matches PENDING and time predicate
  alt Accept wins (expiresAt > now)
    DB-->>R1: Offer=ACCEPTED, Order.assignedRiderId=R1, R1 reservedOrderCount -1 & activeOrderCount +1
    DB-->>W1: matched=null -> expireOffer returns { expired: false }
  else Expire wins (expiresAt <= now)
    DB-->>W1: Offer=EXPIRED, R1 reservedOrderCount -1, scheduleNextDispatchJob()
    DB-->>R1: matched=null -> 409 OFFER_EXPIRED
  end
```

---

## J. Offer Expiry & Retry Behavior

- **30-Second Offer Window:** `OFFER_EXPIRY_MS` defaults to `30000ms`. `scheduleOfferExpiryJob()` schedules BullMQ job `expire-${offerId}` (`expire-offer`) via `ensureBullMQJobScheduled()`.
- **Early Expiry / Stale Completed Jobs:** If `expire-offer` runs slightly before `expiresAt`, `expireOffer()` returns `{ expired: false }` and BullMQ marks the job `completed`. `recoverDispatchState()` uses `verifyCompleted()` to confirm whether `Offer.status !== 'PENDING'`; if still `PENDING`, it retires the completed job and increments `Offer.expiryJobGeneration` to schedule a replacement expiry job.
- **Late Rider Acceptance:** After `expiresAt`, `acceptOffer()` fails `{ status: 'PENDING', expiresAt: { $gt: now } }` and returns `409 OFFER_EXPIRED` (or `409 OFFER_ALREADY_ACCEPTED` / `409 OFFER_CANCELLED`), never reviving an expired offer.
- **Batch Expiration Workflow:** When `offer.batchId` is set, `expireOffer()` delegates to `expireBatchOffer()` inside the MongoDB transaction, matching `{ batchId, status: 'PENDING', expiresAt: { $lte: now } }` (and `expiryJobGeneration` when present), expiring both `Offer`s, releasing both reserved rider capacity slots (`-releaseCount`), and triggering next-dispatch recovery for the affected orders.
- **Exponential Backoff:** `nextDelay = min(DISPATCH_RETRY_DELAY_MS * 2^min(retryCount, 6), DISPATCH_MAX_RETRY_DELAY_MS)` (`3s → 6s → 12s → 24s → 30s` cap), persisted via `Order.dispatchRetryCount` and `Order.nextDispatchRetryAt`.

---

## K. Transactional Outbox & Worker Recovery

Implemented in [outboxProcessor.js](src/modules/dispatch/outboxProcessor.js) (`startOutboxPoller()` every `500ms`):

1. **Outbox Publishing:** `processOutboxOnce()` claims `ORDER_READY` events (`status: 'PENDING'` or expired `PROCESSING` lease > 10s), enqueues `dispatch-${orderId}` in BullMQ, then marks `PROCESSED`. `processTrackingOutboxOnce()` does the same for durable `ORDER_STATUS_UPDATED` and `RIDER_ASSIGNED` tracking events.
2. **State Recovery (`recoverDispatchState`):**
   - Re-schedules `PENDING` offers missing `expiryJobScheduledAt` or overdue past `expiresAt`.
   - Re-publishes unnotified `PENDING` offers (`notificationSentAt: null`).
   - Recovers latest `EXPIRED` offer per order if its next-dispatch job failed or completed without creating a new offer/active job/future cooldown.
3. **Orphan Reconciler (`reconcileOrphanReadyOrders`):** Shares a single `queue.getJobs(['waiting', 'delayed', 'active', 'prioritized'])` scan per tick with `recoverDispatchState()`. Skips orders with active jobs, `PENDING` offers, active outbox events, or active `nextDispatchRetryAt > now` cooldowns; otherwise atomically increments `Order.dispatchGeneration` and enqueues `dispatch-reconcile-${id}-gen-${gen}`.
4. **Forced Crash Recovery:** BullMQ worker (`lockDuration: 15000ms`, `stalledInterval: 10000ms`) automatically detects stalled `ACTIVE` locks from an uncleanly killed worker and re-queues the job for another worker.

```mermaid
sequenceDiagram
  participant W1 as Worker 1 (Crashes mid-job)
  participant Q as BullMQ / Redis
  participant W2 as Worker 2 and Outbox Poller
  participant DB as MongoDB

  W1->>Q: Claim dispatch-order (state=ACTIVE, lockDuration=15s)
  W1--xW1: Unclean process kill (SIGKILL / taskkill) before Offer created
  Note over Q: Lock expires after 15s, stalledInterval 10s detects abandoned ACTIVE job
  Q->>W2: Re-queue stalled dispatch-order job
  W2->>DB: Transaction: reserve rider + create PENDING Offer
  W2->>Q: Schedule 30s expire-offer job
```

---

## L. Payment Architecture

Implemented in [payments.controller.js](src/modules/payments/payments.controller.js), [payments.service.js](src/modules/payments/payments.service.js), and [webhookSignature.service.js](src/modules/payments/webhookSignature.service.js):

- **Mock Provider Integration:** Designed for evaluator/test webhook delivery (`payment.succeeded`), **not** a full commercial gateway or refund system.
- **Raw Body Capture:** `app.js` captures `req.rawBody = buf` in `express.json({ verify })` specifically for `/api/payments/webhook`.
- **Signature Verification:** Validates `X-Signature: t=<unix_seconds>,v1=<hex>` using `crypto.createHmac('sha256', PAYMENT_WEBHOOK_SECRET).update("${t}.${rawBody}")` and `crypto.timingSafeEqual()`, rejecting skewed timestamps beyond `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` (`300s`).
- **INR Rupee Input & Integer Paise Comparison:** The webhook API accepts `data.amount` in **INR rupees** as a JSON number with at most two decimal places (e.g., for ₹250, the JSON payload sends `250`, not `25000`). Internally, both the incoming `data.amount` and `order.total` are converted to integer **paise** (`Math.round(val * 100)`) for exact integer comparison *before* persisting `WebhookEvent` (rejecting non-finite values, negative amounts, `> 2` decimal places, or mismatched totals with `400 PAYMENT_AMOUNT_MISMATCH`). Inside one MongoDB transaction, `WebhookEvent` (`eventId` unique index + `payloadHash`) is inserted and `Order.paymentStatus` is set to `SUCCEEDED`. Reused `eventId` with a different payload returns conflict; identical duplicates return idempotently.

---

## M. Real-Time Tracking Architecture

Implemented in [tracking.controller.js](src/modules/tracking/tracking.controller.js), [tracking.service.js](src/modules/tracking/tracking.service.js), and [socket.js](src/modules/tracking/socket.js):

- **SSE (`GET /api/orders/:id/track`):** Authenticates via `Bearer` token or 60s single-use `POST /api/orders/:id/track-ticket` (`GETDEL` on `sse:ticket:<ticket>`, bound to `userId`, `role`, `orderId`). Subscribes to Redis `tracking:order:<orderId>` *before* fetching the snapshot, buffers incoming events during snapshot build, writes `event: snapshot`, flushes buffered events, and emits `: heartbeat` comments every `15s`. Each order in a two-order batch enforces separate customer/participant authorization and streams on its own `tracking:order:<orderId>` channel.
- **Socket.IO:** JWT handshake auth; `order:subscribe` / `order:unsubscribe` emit `order:snapshot` first, flush buffered events, join `order:<orderId>`, and synchronously detach temporary listeners before `order:tracking` room delivery.
- **Rider Offer Reconnect:** `initializeRiderSocket()` joins `rider:<riderId>`, subscribes to `rider:offers:<riderId>`, buffers live events, fetches `getOutstandingOffersForSync()` from MongoDB, emits `offers:sync`, deduplicates buffered events by `offer_id`, and emits `offer:created`. On MongoDB/Redis failure, retries up to `RIDER_SYNC_MAX_RETRIES` (`3`), emits `offers:sync:error`, and disconnects without ever emitting an empty `offers:sync`.

```mermaid
sequenceDiagram
  participant C as Customer (SSE / Socket.IO)
  participant API as API Server
  participant Redis as Redis Pub/Sub
  participant DB as MongoDB

  C->>API: Connect / Subscribe to orderId (JWT or single-use GETDEL ticket)
  API->>DB: Verify order ownership / role authorization
  API->>Redis: SUBSCRIBE tracking:order:<orderId> (buffer incoming events)
  API->>DB: Read Order + calculateOrderEta()
  API-->>C: Emit initial snapshot (order:snapshot / SSE event: snapshot)
  API-->>C: Flush buffered events in order, then stream live order:tracking
```

---

## N. ETA Calculation

Implemented in [eta.service.js](src/modules/tracking/eta.service.js):

- **Formula:** Great-circle Haversine distance (`EARTH_RADIUS_KM = 6371`) divided by `AVERAGE_RIDER_SPEED_KMH` (`25 km/h` default), returning `distanceKm`, `etaMinutes`, `etaSeconds`, `method: 'haversine_straight_line'`, and `calculatedAt`.
- **Target Selection & Batch Multi-Stop ETA:**
  - `READY` + assigned rider → distance to restaurant pickup `location`.
  - `PICKED_UP` + assigned rider → distance to customer `deliveryLocation` (`routeMode: 'direct'`).
  - **Batched Stop 1 & Stop 2 Sequence (`eta.service.js`):** Batched orders are ordered into Stop 1 and Stop 2 (`batchStopSequence: 1 | 2`). While Stop 1 is active (not `DELIVERED` and not `CANCELLED`), Stop 2's `PICKED_UP` ETA sums `rider -> Stop 1` plus `Stop 1 -> Stop 2` (`routeMode: 'batched_multi_stop'`). Once Stop 1 is `DELIVERED` or `CANCELLED`, Stop 2's ETA recalculates directly from the rider's current location to Stop 2 (`routeMode: 'direct'`).
- **Unavailability & Limitations:** Requires a fresh rider heartbeat (`rider:heartbeat:<riderId>`, 60s TTL); missing target coordinates, stale rider heartbeat (`RIDER_LOCATION_STALE`), or `DELIVERED`/`CANCELLED` orders return `{ available: false, reason }` rather than fabricating an ETA. Straight-line Haversine distance does **not** account for road networks, turns, or live traffic (no road-network routing).

---

## O. AI Customer Support Architecture

Implemented in [support.service.js](src/modules/support/support.service.js), [supportTools.service.js](src/modules/support/supportTools.service.js), and [aiProvider.service.js](src/modules/support/aiProvider.service.js):

- **Endpoint:** `POST /api/support/ask` (`customer` owner or `admin`). Returns `503 AI_NOT_CONFIGURED` if `AI_API_KEY` is missing.
- **Registered Tools (Zod-validated, server-bound `orderId`):**
  1. `getOrderDetails(orderId)`
  2. `getRiderLocation(orderId)`
  3. `getOrderTimeline(orderId)`
  4. `classifyDelay(orderId)` (uses persisted `ORDER_STATUS_UPDATED` / `RIDER_ASSIGNED` timestamps against `SUPPORT_DISPATCH_DELAY_THRESHOLD_SECONDS=120`, `SUPPORT_PICKUP_DELAY_THRESHOLD_SECONDS=600`, `SUPPORT_DELIVERY_DELAY_BUFFER_SECONDS=300`)
- **Anti-Hallucination Design:** Regardless of whether the LLM invokes tools, the server always retrieves authoritative facts (`order_details`, `rider_location`, `delay_classification`, `order_timeline`), constrains tool calls (`AI_MAX_TOOL_ITERATIONS=4`, `AI_MAX_TOOL_CALLS=8`), and renders the final `answer` using an allowlisted server-side template (`AWAITING_PAYMENT_ACTION`, `AWAITING_RESTAURANT_ACCEPTANCE`, `PREPARATION_UPDATE`, `DISPATCH_IN_PROGRESS`, `PICKUP_EN_ROUTE`, `DELIVERY_EN_ROUTE`, `COMPLETED_OR_CANCELLED`) validated against the current order/payment state.
- **Verification Note:** Live OpenAI-compatible provider execution (`gpt-4o-mini`) was verified once against `READY` order delay classification; full multi-scenario live LLM delay-classification testing in production remains unverified.

---

## P. Redis Key Design

| Exact Key / Pattern | Type | Purpose | TTL / Eviction | Writer | Reader |
|---|---|---|---|---|---|
| `riders:geo` | Sorted Set (GEO) | Latest rider coordinates (`lng`, `lat`) | Persistent (filtered by heartbeat) | `riders.service.js` | `riders.service.js`, `eta.service.js` |
| `rider:heartbeat:<riderId>` | String | Timestamp indicating online rider | `RIDER_HEARTBEAT_TTL_SECONDS` (`60s`) | `riders.service.js` | `riders.service.js`, `eta.service.js` |
| `ratelimit:<endpointKey>:ip:<ip>` | String (Counter) | Fixed-window IP quota (`auth:login`, `auth:register`) | `RATE_LIMIT_WINDOW_MS` (`60000ms` via `PEXPIRE`) | `rateLimiter.js` (Lua) | `rateLimiter.js` |
| `ratelimit:<endpointKey>:user:<userId>` | String (Counter) | Fixed-window user quota (`orders:create`, `support:ask`, `riders:location`) | `RATE_LIMIT_WINDOW_MS` (`60000ms` via `PEXPIRE`) | `rateLimiter.js` (Lua) | `rateLimiter.js` |
| `sse:ticket:<ticket>` | String (JSON) | Single-use SSE auth `{ userId, role, orderId }` | `SSE_TICKET_TTL_SECONDS` (`60s`) | `tracking.service.js` | `tracking.service.js` (`GETDEL`) |
| `tracking:order:<orderId>` | Pub/Sub Channel | Live order status, assignment, & GPS events | Ephemeral Pub/Sub | `tracking.service.js` | `tracking.controller.js`, `socket.js` |
| `rider:offers:<riderId>` | Pub/Sub Channel | Live `OFFER_CREATED` notifications | Ephemeral Pub/Sub | `dispatch.service.js` | `socket.js` |
| `bull:order-dispatch:*` | BullMQ Keys | Queue `order-dispatch` jobs, locks, delays | `removeOnComplete: 500`, `removeOnFail: 500` | `outboxProcessor.js`, `dispatch.service.js` | `dispatch.worker.js`, `outboxProcessor.js` |

*(Production Render Key Value sets `maxmemoryPolicy: noeviction` and `persistenceMode: journal-snapshot` so BullMQ queue keys are never evicted. Fixed-window `ratelimit:*` counters use `INCR` + `PEXPIRE`, so boundary bursts up to 2x limit across consecutive window edges are a known limitation.)*

---

## Q. API Contract Reference

| Method | Path | Auth & Headers | Purpose |
|---|---|---|---|
| `POST` | `/api/orders` | `Bearer` (`customer`, `admin`), `Idempotency-Key` | Create order (`id`, `status`, `total`) |
| `POST` | `/api/orders/:id/status` | `Bearer` (role per transition) | Transition order status |
| `GET` | `/api/orders/:id` | `Bearer` (owner/participant/`admin`) | Fetch order details |
| `GET` | `/api/orders/:id/track` | `Bearer` or `?ticket=` (participant/`admin`) | SSE live tracking stream |
| `POST` | `/api/riders/:id/location` | `Bearer` (`rider` self or `admin`) | Update GPS + 60s heartbeat |
| `GET` | `/api/riders/:id/offers` | `Bearer` (`rider` self or `admin`) | List `{ offers: [{ offer_id, order_id, batch_id?, order_ids?, stops?, total_route_distance_km? }] }` |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | `Bearer` (`rider` self or `admin`) | Accept unexpired `PENDING` offer |
| `POST` | `/api/eval/actors` | Flag `ENABLE_EVAL_ACTORS=true` | Seed temporary actors & JWTs |
| `POST` | `/api/payments/webhook` | `X-Signature: t=<sec>,v1=<hex>` | Verified `payment.succeeded` webhook |
| `POST` | `/api/support/ask` | `Bearer` (`customer` owner or `admin`) | Grounded AI customer support |
| `POST` | `/api/orders/:id/track-ticket` | `Bearer` (participant/`admin`) | Issue 60s single-use SSE ticket |
| `POST` | `/api/auth/register` | Public (`customer` role only) | Register customer account |
| `POST` | `/api/auth/login` | Public | Login and receive JWT |
| `GET` | `/api/auth/me` | `Bearer` (any role) | Current actor profile |
| `GET` | `/health` | Public | MongoDB + Redis health check |
| `GET` | `/docs` / `/docs/openapi.json` | Public | Swagger UI & OpenAPI `3.0.3` spec |

---

## R. Deployment Architecture

Defined in [render.yaml](render.yaml) and [DEPLOYMENT_GUIDE.md](DEPLOYMENT_GUIDE.md) (Node.js pinned to `24.21.0` via [.node-version](.node-version)):

- **`tomato-live-api` (`type: web`, `region: singapore`, `plan: starter`):** Public Express + Socket.IO + SSE service (`npm ci` → `npm start`), health check `/health`, auto-generates `JWT_SECRET`.
- **`tomato-live-worker` (`type: worker`, `region: singapore`, `plan: starter`):** Private background worker (`npm ci` → `npm run worker`), automatically shares `JWT_SECRET` from `tomato-live-api` and `REDIS_URL` from `tomato-live-redis` via `fromService`.
- **`tomato-live-redis` (`type: keyvalue`, `region: singapore`, `plan: starter`):** Internal-only (`ipAllowList: []`), `maxmemoryPolicy: noeviction`, `persistenceMode: journal-snapshot`.
- **MongoDB Atlas (`ap-southeast-1`):** Managed replica set supporting ACID transactions, restricted to Render outbound IPs.

---

## S. Performance & Benchmark Evidence

Measured via `scripts/dispatch-benchmark.js` against **dedicated local Docker MongoDB (`tomato_live_benchmark`) and local Redis DB `1`** (*this is an isolated local benchmark, not a production Render load test*):

- **Workload:** `100` riders (`rider_capacity: 2`), `10` restaurants, `50` customers, `300` orders.
- **Completion & Throughput:** `300` assigned, `300` delivered, `0` unassigned in **`26.57s`** (**`11.29` orders/sec**).
- **Invariants Verified on Persisted MongoDB:** `0` double assignments, `0` capacity violations, `0` lost `READY` orders, `0` mismatched assignments.
- **Latency (from latest `FINAL_TEST_REPORT.md` / Phase 4.3.4 benchmark runs):**
  - Phase 4.3.4 run (`24.14s`): Dispatch P50 `1301 ms` / P95 `2786 ms` / P99 `3205 ms`; API P50 `55.16 ms` / P95 `201.12 ms` / P99 `265.06 ms`.
- **Forced Worker Crash Recovery:** Worker 1 was force-killed after claiming an active `dispatch-order` job; Worker 2 recovered it via BullMQ stalled-job recovery in **`~20.856s`**, creating `1` valid offer with consistent capacity.
- **Queue Observation (Known Follow-Up):** Delayed 30s `expire-offer` jobs for offers accepted early remain in BullMQ `delayed` state until their timer expires (where `expireOffer()` safely no-ops) rather than being removed upon acceptance.

---

## T. Engineering Trade-offs

- **Modular Monolith (API + Worker) vs. Microservices:** Avoids network hops and distributed-tracing overhead across 6 closely coupled domain modules while isolating CPU/queue work (`src/worker.js`) from HTTP/SSE (`src/server.js`).
- **MongoDB Replica Set vs. Relational DB:** Provides multi-document ACID transactions, partial unique indexes (`uniq_pending_offer_per_order`), and TTL indexes (`IdempotencyKey`) with flexible `payload`/`items` documents. (Alternative relational stores were not benchmarked.)
- **Redis GEO vs. MongoDB `$nearSphere`:** Keeps 5-second GPS ingestion (`GEOADD` + `SET EX 60`) in memory without write amplification on MongoDB.
- **BullMQ + Outbox vs. Synchronous HTTP Dispatch:** Decouples HTTP `READY` latency from rider search/retries and guarantees zero lost `READY` orders across process crashes.
- **SSE + Socket.IO Dual Support:** SSE (`GET /api/orders/:id/track`) satisfies simple HTTP streaming contracts with single-use tickets; Socket.IO supports bidirectional room subscriptions and rider `offers:sync`.
- **Persisted Offers vs. Pub/Sub-Only Notifications:** MongoDB `PENDING` `Offer` is authoritative so offline/reconnecting riders never lose offers if Redis Pub/Sub has 0 subscribers.
- **Haversine ETA vs. Road-Routing APIs:** Zero external API latency/cost, deterministic offline calculation, at the cost of straight-line approximation rather than road-network travel times.
- **Fixed-Window Rate Limiting vs. Sliding-Log / Token-Bucket:** Single-round-trip Lua `INCR` + `PEXPIRE` keeps per-request Redis overhead minimal and atomic across API instances, with the known trade-off that requests straddling a fixed-window boundary can permit up to 2x the nominal limit.
- **Surge Radius Expansion vs. Customer Surge Pricing:** Expanding the dispatch search radius (`10 km` → `12.5 km` / `15 km`) improves rider discovery during demand spikes without altering customer order totals or introducing dynamic fee complexity.
- **Same-Restaurant Max-2-Order Batching vs. Multi-Restaurant / Unbounded Batching:** Capping batches at 2 paid `READY` orders from the same restaurant keeps pickup synchronization, detour bounds (`3 km`), and capacity invariants (`>= 2` slots) simple and reliable, while leaving >2-order or cross-restaurant batching out of scope.

---

## U. Security, Failure Modes & Limitations

- **Implemented Safeguards:**
  - `NODE_ENV=production` refuses startup without strong `JWT_SECRET` (`>= 32` chars), explicit non-wildcard `SOCKET_ALLOWED_ORIGINS`, `PAYMENT_WEBHOOK_SECRET`, and non-local `MONGO_URI`/`REDIS_URL`.
  - Zod schema validation on all route params/queries/bodies and AI tool inputs.
  - Raw-body HMAC-SHA256 `timingSafeEqual` + timestamp skew + paise precision + `WebhookEvent` replay index.
  - Transactional idempotency fencing (`processingToken`), atomic assignment/capacity invariants, and `benchmark:dispatch` destructive-target guards.
- **Failure Modes & Operational Limits:**
  - *Redis unavailable:* `/health` returns `503 degraded`; `updateRiderLocation` fails fast (`503`); tracking events stored in `OutboxEvent` retry via worker.
  - *MongoDB unavailable:* `/health` returns `503 degraded`; transactions abort cleanly with no partial state.
  - *AI provider timeout/missing key:* Returns `503` without fabricating order facts.
  - *Current Gaps:* No refund endpoint/workflow; delayed `expire-offer` jobs remain in Redis until TTL; batching is capped at 2 orders from the same restaurant.

---

## V. Phase 5 Additions & Future Improvements

Implemented in Phase 5 (`5.1`–`5.3`):
- **Redis-Backed API Rate Limiting (`src/middleware/rateLimiter.js`):** Atomic Lua `INCR` + `PEXPIRE` fixed-window limiter keyed by IP (`login`/`register`) or authenticated `userId` (`orders`, `support`, `riders/location`), failing closed (`503`) on Redis unavailability.
- **Surge-Aware Dispatch (`src/modules/dispatch/surge.service.js`):** Computes local `READY` unassigned demand vs. eligible base-radius supply (`surgeRatio = demand / max(supply, 1)`, with zero-supply positive-demand escalating to `HIGH`), expanding search radius (`10 km` → `12.5 km` → `15 km` cap) while sorting candidates strictly by nearest distance first.
- **Two-Order Rider Batching (`src/models/Batch.js`, `src/modules/dispatch/batch.service.js`):** Pairs up to **2** paid `READY` unassigned orders from the same restaurant when `stopGapKm <= 3` and `detourKm <= 3` (Haversine), atomically reserves `2` rider capacity slots, orders stops by shortest route, accepts/expires both offers in one MongoDB transaction, supports independent pickup/delivery/cancellation, and computes multi-stop ETA for Stop 2 until Stop 1 completes.

Remaining features **not implemented**:
1. **Refund Workflow:** Payment reversal API and gateway integration for paid order cancellations.
2. **Batches > 2 Orders / Cross-Restaurant Batching:** Batching is capped at 2 orders from the same restaurant.
3. **Delayed Expiry Job Cleanup:** Actively removing scheduled `expire-offer` jobs from BullMQ upon `acceptOffer()` or `CANCELLED`.
4. **Road-Network ETA:** Integrating a routing engine instead of straight-line Haversine distance.
