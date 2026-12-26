# Tomato Live — Order Dispatch & Real-Time Tracking Backend

A backend-first, concurrency-safe food delivery dispatch, live tracking, payment webhook, and grounded AI support platform built with Node.js, Express, MongoDB (replica set), Redis, BullMQ, and Socket.IO/SSE.

- **Live API Base URL:** https://tomato-live-api-lviy.onrender.com
- **Live Swagger UI:** https://tomato-live-api-lviy.onrender.com/docs/
- **Live Health Check:** https://tomato-live-api-lviy.onrender.com/health
- **OpenAPI 3.0.3 Spec:** https://tomato-live-api-lviy.onrender.com/docs/openapi.json
- **GitHub Repository:** https://github.com/sheetanshumohan/Tomato-Live

---

## Table of Contents

- [A. Project Introduction](#a-project-introduction)
- [B. Architecture Overview](#b-architecture-overview)
- [C. Technology Stack](#c-technology-stack)
- [D. Core Features](#d-core-features)
- [E. Architecture & Important Design Decisions](#e-architecture--important-design-decisions)
- [F. Repository Structure](#f-repository-structure)
- [G. Prerequisites](#g-prerequisites)
- [H. Local Setup Instructions](#h-local-setup-instructions)
- [I. Environment Variables](#i-environment-variables)
- [J. API Documentation & Required Contracts](#j-api-documentation--required-contracts)
- [K. Order Lifecycle](#k-order-lifecycle)
- [L. Rider Dispatch Algorithm](#l-rider-dispatch-algorithm)
- [M. Real-Time Tracking & ETA](#m-real-time-tracking--eta)
- [N. Payment Webhook](#n-payment-webhook)
- [O. AI Customer Support](#o-ai-customer-support)
- [P. Test Accounts & Evaluator Instructions](#p-test-accounts--evaluator-instructions)
- [Q. Testing & Benchmark Results](#q-testing--benchmark-results)
- [R. Deployment Guide](#r-deployment-guide)
- [S. AI Usage Log](#s-ai-usage-log)
- [T. Known Limitations & Future Improvements](#t-known-limitations--future-improvements)
- [U. Submission Information](#u-submission-information)

---

## A. Project Introduction

**Tomato Live** is a backend-first food-delivery order dispatch and real-time tracking engine designed for high-concurrency city-scale operations (~50,000 orders/day).

When a restaurant marks an order `READY`, the system asynchronously discovers the nearest online riders with available carrying capacity, issues a 30-second assignment offer, and guarantees:

- **Zero double assignments:** One order can never be assigned to two riders.
- **Strict rider capacity invariants:** `activeOrderCount + reservedOrderCount <= riderCapacity` at all times.
- **Real-time tracking & ETA:** Customers receive live rider GPS updates, order status transitions, and Haversine-based straight-line ETAs over SSE and Socket.IO.
- **Crash-resilient asynchronous dispatch:** Dispatch never runs inside HTTP request handlers; a MongoDB transactional outbox and BullMQ worker processes handle dispatch, retries, and stalled-job recovery.

---

## B. Architecture Overview

Tomato Live runs as a modular monolith split into two independent runtime processes backed by MongoDB and Redis:

1. **API Server (`src/server.js`):** Express REST API, Swagger UI (`/docs`), JWT & HMAC authentication, SSE streaming (`GET /api/orders/:id/track`), and Socket.IO real-time gateway.
2. **Background Worker (`src/worker.js`):** Outbox poller, orphan `READY` order reconciler, and BullMQ `order-dispatch` worker (`concurrency: 5`, `lockDuration: 15000ms`, `stalledInterval: 10000ms`).
3. **MongoDB (Replica Set):** Authoritative persistence for users/riders, orders, offers, idempotency keys, webhook events, and transactional outbox events using multi-document ACID transactions.
4. **Redis:** High-frequency rider GPS geospatial index (`GEOADD` / `GEOSEARCH`), 60-second rider heartbeat TTL keys, BullMQ job queues, single-use SSE tracking tickets, and cross-process Pub/Sub for tracking and rider offer notifications.
5. **AI Support Adapter (`src/modules/support/`):** OpenAI-compatible tool-calling integration grounded in server-retrieved MongoDB and Redis facts.

*(See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed architecture diagrams, concurrency flows, and engineering trade-off analysis.)*

---

## C. Technology Stack

Verified against [package.json](package.json) and [.node-version](.node-version):

| Layer | Technology | Version |
|---|---|---|
| Runtime | Node.js | `24.21.0` (`>=24.21.0 <25.0.0`) |
| Web Framework | Express.js | `^4.21.2` |
| Database / ODM | MongoDB + Mongoose | `^9.13.6` |
| Cache / GEO / PubSub | Redis + ioredis | `^5.4.2` |
| Job Queue | BullMQ | `^6.9.1` |
| Real-Time | Socket.IO + SSE | `^4.8.4` |
| Auth & Security | `jsonwebtoken`, `bcrypt`, `helmet`, `cors` | `^9.0.2`, `^6.0.0`, `^8.0.0`, `^2.8.5` |
| Validation | Zod | `^4.6.7` |
| API Docs | `swagger-ui-express` (OpenAPI `3.0.3`) | `^5.0.1` |
| Testing | Vitest + Supertest + `socket.io-client` | `^2.1.8`, `^7.0.0`, `^4.8.4` |

---

## D. Core Features

| # | Feature | Status | Notes |
|---:|---|---|---|
| 1 | JWT authentication & RBAC (`customer`, `restaurant`, `rider`, `admin`) | Implemented & tested | Public `/api/auth/register` restricted to `customer` |
| 2 | Order creation & `Idempotency-Key` fencing | Implemented & tested | Transactional MongoDB idempotency with lease tokens |
| 3 | Order lifecycle & legal state machine | Implemented & tested | Payment gate before `ACCEPTED`; cancellation supported; refunds not implemented |
| 4 | High-frequency rider GPS ingestion | Implemented & tested | `POST /api/riders/:id/location` (Redis pipeline) |
| 5 | Redis GEO nearest-rider discovery | Implemented & tested | `GEOSEARCH` within `DISPATCH_SEARCH_RADIUS_KM` |
| 6 | Rider heartbeat & 60s offline exclusion | Implemented & tested | `rider:heartbeat:<id>` with 60s TTL |
| 7 | Asynchronous BullMQ rider dispatch | Implemented & tested | Outbox + BullMQ worker, nearest-rider-first selection with fairness tie-breaking & round rotation |
| 8 | 30-second offer expiration & reassignment | Implemented & tested | Delayed BullMQ `expire-offer` + atomic expiry-vs-accept race |
| 9 | Atomic rider-capacity reservation | Implemented & tested | Conditional MongoDB update inside ACID transaction |
| 10 | Duplicate-assignment prevention | Implemented & tested | Partial unique index on `Offer` (`PENDING` per order) + `Order` atomic CAS |
| 11 | Transactional outbox & worker crash recovery | Implemented & tested | Recoverable leases, orphan `READY` reconciler, stalled-job recovery |
| 12 | Payment HMAC-SHA256 webhook & replay protection | Implemented & tested | Raw-body `timingSafeEqual`, tolerance window, INR rupee input (<= 2 decimals) compared in exact integer paise; rejects non-finite/negative/mismatched totals (`400 PAYMENT_AMOUNT_MISMATCH`) |
| 13 | SSE live tracking (`text/event-stream`) | Implemented & tested | Snapshot + buffered handoff, single-use `GETDEL` tickets, heartbeats |
| 14 | Socket.IO tracking & rider offer sync | Implemented & tested | Room auth, `offers:sync` on reconnect, live `offer:created` |
| 15 | Haversine-based ETA calculation | Implemented & tested | Pickup ETA (`READY`) and delivery ETA (`PICKED_UP`), straight-line estimate |
| 16 | Grounded AI customer support | Implemented; live LLM verified once | Tool-calling + server-controlled factual templates (`AI_API_KEY` required) |

### Optional Bonus Features

1. **Redis-Backed API Rate Limiting (`src/middleware/rateLimiter.js`):** Atomic Redis sliding-window counters with independent per-user and per-IP quotas, `TRUST_PROXY` support, `429 RATE_LIMIT_EXCEEDED` with `Retry-After` and `X-RateLimit-*` headers, and fail-closed `503 RATE_LIMIT_UNAVAILABLE` on Redis errors. Excludes `/health`, `/docs`, `/api/eval/actors`, `/api/payments/webhook`, `/api/orders/:id/track`, and `/api/orders/:id/track-ticket`.
2. **Surge-Aware Rider Assignment (`src/modules/dispatch/surge.service.js`):** Evaluates local demand-to-supply ratios (`NORMAL`, `ELEVATED`, `HIGH`) plus zero-supply positive-demand expansion up to `DISPATCH_MAX_SEARCH_RADIUS_KM` (`15 km`) using bounded multipliers (`1.25x` / `1.5x`). Affects dispatch search radius only (no surge customer pricing).
3. **Two-Order Rider Batching (`src/modules/dispatch/batch.service.js`):** Matches two compatible same-restaurant `READY` orders within `DISPATCH_BATCH_MAX_STOP_GAP_KM` and `DISPATCH_BATCH_MAX_DETOUR_KM`, reserves 2 capacity slots atomically in one MongoDB transaction, generates a shared delivery route (`PICKUP` → `DELIVER` → `DELIVER`), and surfaces additive `batch_id`, `order_ids`, `stops`, and `total_route_distance_km` fields on `GET /api/riders/:id/offers` while preserving `offer_id` and `order_id`.

---

## E. Architecture & Important Design Decisions

- **Asynchronous Dispatch:** HTTP `POST /api/orders/:id/status` (`READY`) writes an `ORDER_READY` `OutboxEvent` in the same MongoDB transaction as the status update. Dispatch never blocks HTTP requests; the outbox poller enqueues deterministic BullMQ jobs for `src/worker.js`.
- **MongoDB Transactions:** Redis locks alone are not trusted for assignment or capacity. Creating an `Offer` and incrementing `User.reservedOrderCount`, accepting an `Offer` (`reservedOrderCount -> activeOrderCount`, setting `Order.assignedRiderId`), and releasing capacity on `DELIVERED`/`CANCELLED` all execute inside MongoDB replica-set transactions with conditional filters.
- **Redis GEO + Heartbeat Separation:** High-frequency GPS writes (every 5s per rider) go to Redis (`GEOADD` + `SET EX 60`) via a validated Redis pipeline rather than writing MongoDB on every ping. GEO results are filtered against live heartbeat keys so stale riders are excluded even if their coordinates remain in `riders:geo`.
- **Rider Capacity Protection:** `Offer` enforces at most one `PENDING` offer per order via a MongoDB partial unique index (`uniq_pending_offer_per_order`), and rider reservation checks `activeOrderCount + reservedOrderCount < riderCapacity` atomically.
- **Expired Offer & Round Rotation Handling:** Acceptance (`status: 'PENDING', expiresAt: { $gt: now }`) and expiration (`status: 'PENDING', expiresAt: { $lte: now }`) compete atomically. Round-based `dispatchRound` + `dispatchRetryCount` + `nextDispatchRetryAt` prevent permanent rider exclusion while avoiding 500ms polling hot loops.

---

## F. Repository Structure

```text
Tomato-Live/
├── .node-version                  # Pinned Node.js runtime (24.21.0)
├── .env.example                   # Environment variable template (no secrets)
├── .gitignore
├── ARCHITECTURE.md                # Detailed architecture, data model & concurrency analysis
├── DEPLOYMENT_GUIDE.md            # Render + MongoDB Atlas deployment steps
├── FINAL_TEST_REPORT.md           # Phase 4.1 regression & benchmark report
├── SECURITY_AUDIT_REPORT.md       # Dependency security audit report
├── docker-compose.yml             # Local MongoDB (rs0 on 27018) & Redis (6379)
├── package.json
├── render.yaml                    # Render Blueprint (API, Worker, Key Value Redis)
├── vitest.config.js
├── scripts/
│   ├── dispatch-benchmark.js      # Isolated 100-rider / 300-order benchmark & crash test
│   └── verify-prod-infra.js       # MongoDB transaction + Redis/BullMQ smoke test
├── src/
│   ├── app.js                     # Express app, Helmet, CORS, rawBody webhook capture, Swagger
│   ├── server.js                  # HTTP + Socket.IO entrypoint
│   ├── worker.js                  # BullMQ worker + outbox poller entrypoint
│   ├── config/                    # db.js, env.js, redis.js
│   ├── docs/                      # openapi.js (OpenAPI 3.0.3 spec)
│   ├── middleware/                # auth.js, errorHandler.js, rateLimiter.js, validate.js
│   ├── models/                    # Batch, IdempotencyKey, Offer, Order, OutboxEvent, User, WebhookEvent
│   ├── modules/
│   │   ├── auth/                  # Register, login, /me
│   │   ├── dispatch/              # batch.service.js, dispatch.queue.js, dispatch.service.js, dispatch.worker.js, outboxProcessor.js, surge.service.js
│   │   ├── eval/                  # POST /api/eval/actors (flag-gated)
│   │   ├── orders/                # Order CRUD, idempotency, state machine
│   │   ├── payments/              # HMAC webhook verification & idempotent processing
│   │   ├── riders/                # GPS location, GEO search, offer listing & acceptance
│   │   ├── support/               # AI provider adapter, grounded backend tools, templates
│   │   └── tracking/              # SSE, Socket.IO, tracking pub/sub, Haversine ETA
│   └── utils/                     # jwt.js, password.js
└── tests/                         # 32 Vitest integration & unit test suites (288 tests)
```

---

## G. Prerequisites

- **Node.js:** `24.21.0` (`package.json` `engines.node`: `>=24.21.0 <25.0.0`)
- **npm:** Compatible with Node 24 (`npm ci` supported)
- **MongoDB:** Replica set required for multi-document transactions (Docker `mongo:7` configured as `rs0` on port `27018` in `docker-compose.yml`)
- **Redis:** `redis:7-alpine` on port `6379` (or Render Key Value in production)
- **Docker & Docker Compose:** Recommended for local MongoDB replica set and Redis

---

## H. Local Setup Instructions

1. **Clone the repository:**
   ```bash
   git clone https://github.com/sheetanshumohan/Tomato-Live.git
   cd Tomato-Live
   ```

2. **Install dependencies:**
   ```bash
   npm ci
   ```

3. **Create `.env` from `.env.example`:**
   ```bash
   cp .env.example .env
   ```
   *(On Windows PowerShell: `Copy-Item .env.example .env`)*

4. **Start MongoDB (`rs0`) and Redis via Docker Compose:**
   ```bash
   docker compose up -d
   ```
   Verify replica set status if needed:
   ```bash
   docker exec tomato-mongo mongosh --port 27018 --quiet --eval "rs.status().ok"
   ```

5. **Start the API server (Terminal 1):**
   ```bash
   npm start
   ```

6. **Start the Dispatch Worker (Terminal 2):**
   ```bash
   npm run worker
   ```

7. **Open Swagger Documentation:**
   Navigate to `http://localhost:3000/docs/` (raw spec at `http://localhost:3000/docs/openapi.json`, health at `http://localhost:3000/health`).

8. **Run the automated test suite:**
   ```bash
   npm test
   ```

---

## I. Environment Variables

See [.env.example](.env.example) for the complete template. Never commit `.env` or real credentials.

| Variable | Purpose | Required | Safe Example / Default |
|---|---|---|---|
| `PORT` | HTTP server port | Optional | `3000` |
| `NODE_ENV` | Runtime mode (`development`, `test`, `production`) | Optional | `development` |
| `MONGO_URI` | MongoDB replica-set URI | Required in prod | `mongodb://127.0.0.1:27018/tomato_live?replicaSet=rs0` |
| `REDIS_URL` | Redis / Render Key Value URI | Required in prod | `redis://127.0.0.1:6379` |
| `JWT_SECRET` | JWT signing secret (`>= 32` chars in prod) | Required in prod | `change_me_to_a_long_random_secret` |
| `JWT_EXPIRES_IN` | JWT expiration duration | Optional | `7d` |
| `ENABLE_EVAL_ACTORS` | Enables `POST /api/eval/actors` when `true` | Optional | `true` |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 webhook secret | Required in prod | `your_payment_webhook_secret_here` |
| `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` | Max webhook timestamp skew (seconds) | Optional | `300` |
| `DISPATCH_SEARCH_RADIUS_KM` | Base rider GEO search radius in km | Optional | `10` |
| `DISPATCH_MAX_SEARCH_RADIUS_KM` | Maximum surge-expanded search radius in km | Optional | `15` |
| `DISPATCH_SURGE_ENABLED` | Enables surge-aware search radius expansion | Optional | `true` |
| `DISPATCH_SURGE_ELEVATED_RATIO` | Demand/supply ratio threshold for `ELEVATED` surge | Optional | `1.5` |
| `DISPATCH_SURGE_HIGH_RATIO` | Demand/supply ratio threshold for `HIGH` surge | Optional | `2.5` |
| `DISPATCH_SURGE_ELEVATED_MULTIPLIER` | Radius multiplier for `ELEVATED` surge | Optional | `1.25` |
| `DISPATCH_SURGE_HIGH_MULTIPLIER` | Radius multiplier for `HIGH` surge | Optional | `1.5` |
| `DISPATCH_BATCHING_ENABLED` | Enables two-order same-restaurant rider batching | Optional | `true` |
| `DISPATCH_BATCH_MAX_STOP_GAP_KM` | Max distance between two batched delivery stops (km) | Optional | `3` |
| `DISPATCH_BATCH_MAX_DETOUR_KM` | Max route detour allowed for batching (km) | Optional | `3` |
| `RIDER_HEARTBEAT_TTL_SECONDS` | Rider online heartbeat TTL in seconds | Optional | `60` |
| `OFFER_EXPIRY_MS` | Rider offer acceptance window (ms) | Optional | `30000` |
| `OUTBOX_POLL_INTERVAL_MS` | Outbox & reconciler poll interval (ms) | Optional | `500` |
| `OUTBOX_LEASE_MS` | Outbox processing lease duration (ms) | Optional | `10000` |
| `DISPATCH_RETRY_DELAY_MS` | Base exponential retry delay (ms) | Optional | `3000` |
| `DISPATCH_MAX_RETRY_DELAY_MS` | Max exponential retry cap (ms) | Optional | `30000` |
| `AVERAGE_RIDER_SPEED_KMH` | Haversine ETA speed assumption | Optional | `25` |
| `SSE_HEARTBEAT_INTERVAL_MS` | SSE keep-alive comment interval (ms) | Optional | `15000` |
| `SSE_TICKET_TTL_SECONDS` | Single-use SSE ticket TTL (seconds) | Optional | `60` |
| `SOCKET_ALLOWED_ORIGINS` | Comma-separated CORS allowlist (no `*` in prod) | Required in prod | `http://localhost:3000` |
| `RIDER_SYNC_MAX_RETRIES` | Socket.IO rider sync retry count | Optional | `3` |
| `RIDER_SYNC_RETRY_DELAY_MS` | Delay between rider sync retries (ms) | Optional | `150` |
| `AI_API_KEY` | OpenAI-compatible API key (`503` if unset) | Optional | `your_openai_compatible_api_key` |
| `AI_MODEL` | LLM model name | Optional | `gpt-4o-mini` |
| `AI_BASE_URL` | OpenAI-compatible base URL | Optional | `https://api.openai.com/v1` |
| `AI_TIMEOUT_MS` | LLM request timeout (ms) | Optional | `15000` |
| `AI_MAX_TOOL_ITERATIONS` | Max LLM tool-calling loops | Optional | `4` |
| `AI_MAX_TOOL_CALLS` | Max total tool executions per `/ask` | Optional | `8` |
| `SUPPORT_PREP_DELAY_THRESHOLD_SECONDS` | `ACCEPTED` preparation delay threshold (s) | Optional | `900` |
| `SUPPORT_DISPATCH_DELAY_THRESHOLD_SECONDS` | `READY` dispatch delay threshold (s) | Optional | `120` |
| `SUPPORT_PICKUP_DELAY_THRESHOLD_SECONDS` | Rider pickup delay threshold (s) | Optional | `600` |
| `SUPPORT_DELIVERY_DELAY_BUFFER_SECONDS` | `PICKED_UP` ETA buffer (s) | Optional | `300` |
| `TRUST_PROXY` | Express `trust proxy` setting (`1` in `production`, `false` locally) | Optional | `1` (prod) / `false` |
| `RATE_LIMIT_ENABLED` | Enables Redis-backed API rate limiting | Optional | `true` |
| `RATE_LIMIT_WINDOW_MS` | Rate-limit sliding window duration (ms) | Optional | `60000` |
| `RATE_LIMIT_LOGIN_MAX` | Max `POST /api/auth/login` requests per window | Optional | `20` |
| `RATE_LIMIT_REGISTER_MAX` | Max `POST /api/auth/register` requests per window | Optional | `20` |
| `RATE_LIMIT_ORDERS_MAX` | Max order requests per window | Optional | `20` |
| `RATE_LIMIT_SUPPORT_MAX` | Max `POST /api/support/ask` requests per window | Optional | `10` |
| `RATE_LIMIT_RIDER_LOCATION_MAX` | Max `POST /api/riders/:id/location` requests per window | Optional | `20` |

---

## J. API Documentation & Required Contracts

- **Swagger UI:** https://tomato-live-api-lviy.onrender.com/docs/
- **Health Check:** https://tomato-live-api-lviy.onrender.com/health
- **OpenAPI Spec:** `/docs/openapi.json`

| Method | Endpoint | Auth / Header | Purpose & Authorization Rules |
|---|---|---|---|
| `POST` | `/api/orders` | `Bearer` (`customer`, `admin`) + `Idempotency-Key` | Creates order (`id`, `status`, `total`); server validates item totals & prevents concurrent duplicate creation |
| `GET` | `/api/orders/:id` | `Bearer` (owner `customer`, `restaurant`, assigned `rider`, `admin`) | Returns order details; blocks cross-customer access |
| `POST` | `/api/orders/:id/status` | `Bearer` (role-gated per transition) | Transitions order status and writes durable outbox events |
| `GET` | `/api/orders/:id/track` | `Bearer` or `?ticket=` (order participants / `admin`) | Streams `text/event-stream` initial snapshot, live GPS, status, ETA, and heartbeats |
| `POST` | `/api/orders/:id/track-ticket` | `Bearer` (order participants / `admin`) | Issues 60s single-use (`GETDEL`) SSE ticket scoped to user and order |
| `POST` | `/api/riders/:id/location` | `Bearer` (matching `rider` or `admin`) | Updates Redis GEO + 60s heartbeat; broadcasts location & ETA to active assigned orders |
| `GET` | `/api/riders/:id/offers` | `Bearer` (matching `rider` or `admin`) | Returns `{ "offers": [{ "offer_id", "order_id" }] }` for active `PENDING` offers, with additive `batch_id`, `order_ids`, `stops`, and `total_route_distance_km` fields on two-order batch offers |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | `Bearer` (matching `rider` or `admin`) | Atomically accepts `PENDING` unexpired offer (single or two-order batch), reserves capacity, and assigns order(s) |
| `POST` | `/api/eval/actors` | Flag `ENABLE_EVAL_ACTORS=true` | Seeds temporary `riders`, `restaurants`, `customers` with JWTs and `rider_capacity` (excluded from rate limiting) |
| `POST` | `/api/payments/webhook` | `X-Signature: t=<sec>,v1=<hex>` | Verifies raw-body HMAC-SHA256 signature & INR rupee amount (compared in exact integer paise); marks `paymentStatus: SUCCEEDED` idempotently (excluded from rate limiting) |
| `POST` | `/api/support/ask` | `Bearer` (owner `customer`, `admin`) | Grounded AI support using backend tools & server-controlled factual templates |
| `GET` | `/api/auth/me` | `Bearer` (any authenticated role) | Returns authenticated actor profile |

*(Additional auth routes: `POST /api/auth/register` for customer signup and `POST /api/auth/login`. Redis-backed rate limiting protects auth, orders, support, and rider location routes, while excluding `/health`, `/docs`, `/api/eval/actors`, `/api/payments/webhook`, `/api/orders/:id/track`, and `/api/orders/:id/track-ticket`.)*

---

## K. Order Lifecycle

Legal transitions enforced by [orderStateMachine.js](src/modules/orders/orderStateMachine.js):

```text
PLACED ──(restaurant/admin, requires paymentStatus=SUCCEEDED)──▶ ACCEPTED
ACCEPTED ──(restaurant/admin)──────────────────────────────────▶ READY
READY ──(assigned rider/admin)─────────────────────────────────▶ PICKED_UP
PICKED_UP ──(assigned rider/admin)─────────────────────────────▶ DELIVERED
```

**Cancellation Rules:**
- `PLACED → CANCELLED` and `ACCEPTED → CANCELLED`: allowed for `customer`, `restaurant`, or `admin`.
- `READY → CANCELLED`: allowed for `restaurant` or `admin` (cancels any `PENDING` offer and releases reserved/active rider capacity transactionally).
- `PICKED_UP` and `DELIVERED` cannot be cancelled.
- **Refund Limitation:** Automated payment refunds are **not** implemented (`REFUNDED` exists in the `Order` enum only; no refund endpoint or gateway refund flow exists).

---

## L. Rider Dispatch Algorithm

When an order transitions to `READY`:

1. **Outbox → BullMQ:** `ORDER_READY` is persisted in the same MongoDB transaction as `status: READY`. `outboxProcessor.js` claims pending events with a recoverable lease and enqueues `dispatch-order`.
2. **Online & Surge-Aware Radius Discovery:** Evaluates local demand-to-supply ratio (`surge.service.js`: `NORMAL`, `ELEVATED`, `HIGH`) and expands search radius from `DISPATCH_SEARCH_RADIUS_KM` (`10 km`) up to `DISPATCH_MAX_SEARCH_RADIUS_KM` (`15 km`) under elevated/high demand or when positive local demand sees zero available base-radius supply. Queries Redis `GEOSEARCH`, then filters against `rider:heartbeat:<id>` keys (60s TTL). Rider clients are expected to send `POST /api/riders/:id/location` approximately every **5 seconds**.
3. **Nearest-Rider Selection & Round-Based Fairness:** Filters MongoDB riders with `isAvailable: true` and `activeOrderCount + reservedOrderCount < riderCapacity`. Excludes only riders already attempted in the current `dispatchRound`, sorting remaining candidates **nearest eligible rider first** (distance primary), with fairness (`lastOfferedAt`, `riderId`) as tie-breaker.
4. **Atomic Reservation & 30s Offer:** Inside a MongoDB transaction, `dispatchOrder()` enforces `dispatchRound`, `dispatchGeneration`, and `dispatchRetryCount` fencing, reserves slot(s) (`$inc: { reservedOrderCount: 1 }` or `2` for a batch), creates a `PENDING` `Offer` (`expiresAt = now + 30s`), resets retry state only after reservation succeeds, and schedules a delayed BullMQ `expire-offer` job.
5. **Expiry, Reassignment & Bounded Backoff:** On expiry, `expireOffer()` atomically transitions `PENDING → EXPIRED`, releases `reservedOrderCount`, and triggers the next dispatch. When all eligible riders in a round are exhausted (`ROUND_EXHAUSTED`), `dispatchRound` advances atomically and retries with bounded exponential backoff (`3s` → `30s`) using durable `dispatchRetryCount` and `nextDispatchRetryAt` fencing to prevent hot loops.

### Two-Order Rider Batching

When `DISPATCH_BATCHING_ENABLED=true`, `batch.service.js` looks for a second compatible `READY`, unassigned, paid order from the **same restaurant** before falling back to single-order dispatch:

- **Compatibility Guards:** Stop separation must be within `DISPATCH_BATCH_MAX_STOP_GAP_KM` (`3 km`) and total route detour within `DISPATCH_BATCH_MAX_DETOUR_KM` (`3 km`), with no active `PENDING` offer on the partner order.
- **Capacity & Atomic Claim:** Only riders with `riderCapacity - activeOrderCount - reservedOrderCount >= 2` are eligible. A single MongoDB transaction atomically reserves 2 slots, creates the `Batch` record with a shared route (`PICKUP` → `DELIVER` → `DELIVER`), and creates the `PENDING` `Offer` referencing both `orderIds`.
- **Atomic Acceptance & Fallback:** Accepting or expiring a batch offer transitions both orders together (never partial acceptance). If no compatible partner order or `capacity >= 2` rider exists, the order dispatches normally as a single-order offer.

---

## M. Real-Time Tracking & ETA

- **SSE (`GET /api/orders/:id/track`):** Supports `Authorization: Bearer <jwt>` or a 60-second single-use `?ticket=` from `POST /api/orders/:id/track-ticket`. Subscribes to Redis Pub/Sub *before* reading the initial snapshot, buffers in-flight events during initialization, emits the snapshot first, flushes buffered events, and sends periodic heartbeat comments.
- **Socket.IO:** Enforces JWT handshake authentication and `SOCKET_ALLOWED_ORIGINS` in production.
  - Order rooms (`order:<orderId>`): `order:subscribe`, `order:unsubscribe`, `order:snapshot`, `order:tracking` (`RIDER_LOCATION_UPDATED`, `ORDER_STATUS_UPDATED`, `RIDER_ASSIGNED`).
  - Rider rooms (`rider:<riderId>`): Synchronizes outstanding `PENDING` offers on connect via `offers:sync` (or emits `offers:sync:error` and disconnects after bounded retries if infra fails) and delivers live `offer:created` events.
- **ETA Calculation (`src/modules/tracking/eta.service.js`):** Uses the Haversine formula with configurable `AVERAGE_RIDER_SPEED_KMH` (`25 km/h` default) as a straight-line approximation:
  - `READY` + assigned rider → ETA to restaurant pickup coordinates.
  - `PICKED_UP` + assigned rider → ETA to customer `deliveryLocation`.
  - Missing coordinates or stale rider heartbeat → returns ETA as unavailable.

---

## N. Payment Webhook

`POST /api/payments/webhook` implements a **mock payment-provider webhook** (not a commercial payment gateway or refund system):

1. **Raw Body Signing:** Express captures exact raw request bytes (`req.rawBody`) before JSON parsing.
2. **HMAC-SHA256 Verification:** Verifies `X-Signature: t=<unix_seconds>,v1=<hex_hmac_sha256>` against `HMAC_SHA256(PAYMENT_WEBHOOK_SECRET, "<timestamp>.<raw_body>")` using `crypto.timingSafeEqual()` and rejects timestamps outside `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` (`300s`).
3. **Exact Paise Precision & Replay Protection:** Accepts `data.amount` in **INR rupees** (a finite JSON number with at most two decimal places), converts both `data.amount` and `order.total` into integer **paise** for exact comparison (rejecting non-finite values, negative amounts, `> 2` decimal places, or mismatched totals with `400 PAYMENT_AMOUNT_MISMATCH`), and records `WebhookEvent` with a unique `eventId` index and payload SHA-256 hash inside the same MongoDB transaction that sets `Order.paymentStatus = 'SUCCEEDED'`. Duplicate identical events return idempotently; reused event IDs with modified payloads are rejected.

---

## O. AI Customer Support

`POST /api/support/ask` authenticates the customer (or `admin`), verifies order ownership, and executes an OpenAI-compatible tool-calling loop (`AI_API_KEY` required; returns `503 AI_NOT_CONFIGURED` if missing) bounded by `AI_MAX_TOOL_ITERATIONS` and `AI_MAX_TOOL_CALLS`.

**Registered Backend Tools (verified in `src/modules/support/support.service.js`):**
- `getOrderDetails` — Authoritative order status, payment status, assigned rider, timestamps.
- `getRiderLocation` — Latest Redis GEO coordinates, heartbeat freshness, and Haversine ETA.
- `getOrderTimeline` — Chronological persisted status/assignment events from `OutboxEvent`.
- `classifyDelay` — Timestamp- and threshold-based delay classification (`AWAITING_PAYMENT`, `RESTAURANT_PREPARATION`, `AWAITING_RIDER_ASSIGNMENT`, `RIDER_ASSIGNED_AWAITING_PICKUP`, `RIDER_EN_ROUTE`, `RIDER_LOCATION_STALE`, `UNKNOWN_OR_INSUFFICIENT_DATA`).

**Anti-Hallucination Guard:** The server always retrieves authoritative facts directly from MongoDB/Redis and renders customer-facing answers using an allowlisted set of server-controlled factual templates (`AWAITING_PAYMENT_ACTION`, `AWAITING_RESTAURANT_ACCEPTANCE`, `PREPARATION_UPDATE`, `DISPATCH_IN_PROGRESS`, `PICKUP_EN_ROUTE`, `DELIVERY_EN_ROUTE`), preventing the LLM from inventing statuses, coordinates, ETAs, or unverified delay reasons.

---

## P. Test Accounts & Evaluator Instructions

When `ENABLE_EVAL_ACTORS=true`, evaluators can seed temporary actors and JWTs via `POST /api/eval/actors`:

```json
{
  "riders": 2,
  "restaurants": 1,
  "customers": 1,
  "near": {
    "lat": 27.1767,
    "lng": 78.0081
  },
  "rider_capacity": 2
}
```

The endpoint returns `riders` (`id`, `token`, `capacity`), `restaurants` (`id`, `token`), `customers` (`id`, `token`), and `rider_capacity`. Use each returned `token` as `Authorization: Bearer <token>` on customer, restaurant, and rider endpoints. `POST /api/eval/actors` is excluded from API rate limiting; protected endpoints (such as `POST /api/riders/:id/location` at `20` req/min per rider by default) enforce Redis-backed rate limits.

---

## Q. Testing & Benchmark Results

### Automated Regression Suite (`npm test`)
- **Test Count:** `32` test files (`288` tests) covering Phases 1–5.3 (Redis rate limiting, surge-aware dispatch, and two-order rider batching).
- Runs against real MongoDB replica set (`rs0`) and Redis (mocking only external LLM HTTP calls in AI tests).

### Isolated Local Dispatch Benchmark (`npm run benchmark:dispatch`)
> **WARNING — DESTRUCTIVE LOCAL BENCHMARK:** `scripts/dispatch-benchmark.js` drops the target MongoDB database and deletes Tomato Live Redis keys. It enforces strict safety guards (`NODE_ENV !== 'production'`, `BENCHMARK_ALLOW_DESTRUCTIVE_RESET=true`, database name must be `tomato_live_benchmark`, Redis DB must be `1`, loopback hosts only). **Never** run it against production databases.

**Isolated Local Run Results** (dedicated local Docker MongoDB + Redis DB `1` — *not* a production Render load test):
- **Scale:** `100` riders (`capacity: 2`), `10` restaurants, `50` customers, `300` orders
- **Throughput & Completion:** `300` assigned, `300` delivered, `0` unassigned in **`26.57s`** (`11.29 orders/sec`)
- **Invariants:** `0` duplicate assignments, `0` rider capacity violations
- **Forced Worker Crash Recovery:** Worker 1 was force-killed after claiming an active `dispatch-order` job; Worker 2 recovered the stalled job in **`~20.856s`**, creating exactly `1` valid offer with consistent rider capacity and passing all recovery assertions.

### Isolated Two-Order Batching Verification
- **Scale & Outcome (isolated `tomato_live_test`):** `6` orders submitted → `2` batches created (`4` orders batched), `1` single-order fallback, `1` order remained `READY` and unassigned (`NO_CAPACITY`), `0` capacity violations, `0` double assignments.

---

## R. Deployment Guide

See [DEPLOYMENT_GUIDE.md](DEPLOYMENT_GUIDE.md) and [render.yaml](render.yaml) for the complete Render + MongoDB Atlas setup:

- **API Service (`tomato-live-api`):** Render Web Service (Singapore, `npm ci`, `npm start`, `/health`) — live at https://tomato-live-api-lviy.onrender.com
- **Worker Service (`tomato-live-worker`):** Render Background Worker (Singapore, `npm ci`, `npm run worker`)
- **Redis (`tomato-live-redis`):** Render Key Value (Singapore, paid `starter` plan, `noeviction`, `journal-snapshot`, `ipAllowList: []`, wired internally via `fromService`)
- **MongoDB Atlas:** Replica-set cluster in Singapore (`ap-southeast-1`) with Render outbound IPs allowlisted
- **Post-Deploy Verification:** `GET /health`, `GET /docs/`, and `npm run verify:infra` (from Render Shell)

---

## S. AI Usage Log

AI coding assistants were used during development for:
- Architecture and implementation planning across phases
- Debugging concurrency, socket initialization, and BullMQ recovery edge cases
- Code review, security audit checks, and regression test scaffolding
- Documentation drafting and OpenAPI alignment

All application code, automated tests, security audits, and deployments were executed and verified directly against the repository and target infrastructure.

---

## T. Known Limitations & Future Improvements

- **Refund Endpoint Not Implemented:** `REFUNDED` status exists in the `Order` model, but no refund API or payment-gateway reversal workflow is implemented.
- **Delayed Expiry Job Cleanup:** BullMQ delayed `expire-offer` jobs for offers that are accepted early remain in Redis `delayed` state until their 30s timer fires (where `expireOffer()` safely treats them as no-ops), rather than being cancelled on acceptance.
- **AI Delay Classification Edge Cases:** External live LLM provider behavior depends on the configured `AI_API_KEY` / model and should be re-verified whenever changing providers or prompts.
- **Future Enhancements (Not Implemented):** Surge customer pricing, multi-order batching larger than two orders, and road-network routing ETA.

---

## U. Submission Information

- **GitHub Repository:** https://github.com/sheetanshumohan/Tomato-Live
- **Live Swagger Documentation:** https://tomato-live-api-lviy.onrender.com/docs/
- **Live Health Endpoint:** https://tomato-live-api-lviy.onrender.com/health
- **Test Command:** `npm test`
- **Deployment Documentation:** [DEPLOYMENT_GUIDE.md](DEPLOYMENT_GUIDE.md)
