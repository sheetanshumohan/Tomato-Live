# Tomato Live — Final Regression & Dispatch Benchmark Report (Phase 4.1)

**Date:** 2026-12-23  
**Stack:** Node.js + Express.js (JavaScript), MongoDB 8 (Replica Set `rs0`), Redis, BullMQ, Socket.IO, SSE, OpenAPI 3.0.3 (`swagger-ui-express`)

---

## 1. Environment Configuration

| Component | Configuration |
|---|---|
| MongoDB | Docker replica set `rs0` (`127.0.0.1:27018`) |
| Redis | Docker Redis (`127.0.0.1:6379`, DB `0` for tests, DB `1` for isolated benchmark) |
| API Process | `src/server.js` (HTTP + Socket.IO + SSE) |
| Worker Process | `src/worker.js` (Outbox Poller + BullMQ `order-dispatch` Worker, `concurrency: 5`, `lockDuration: 15000ms`, `stalledInterval: 10000ms`) |
| Benchmark DB | Isolated `tomato_live_benchmark` + Redis DB `1` (never touches production or dev DB `0`) |

---

## 2. Test Execution Commands

- Full regression suite:
  ```bash
  npm test
  ```
- Dispatch performance benchmark (100 riders, 10 restaurants, 50 customers, 300 orders):
  ```bash
  npm run benchmark:dispatch
  ```
- Production dependency audit:
  ```bash
  npm audit --omit=dev --json
  ```

---

## 3. Full Regression Test Results

All integration tests run against real MongoDB replica-set transactions and live Redis. Only external OpenAI-compatible HTTP calls in Phase 3.3–3.3.4 are mocked.

| Execution | Scope | Test Files | Tests Passed | Tests Failed | Duration |
|---|---|---:|---:|---:|---:|
| Run 1 | Phases 1 – 3.4 | 17 / 17 | 170 | 0 | 69.35s |
| Run 2 | Phases 1 – 3.4 | 17 / 17 | 170 | 0 | 117.25s |
| Post-fix Run | Phases 1 – 3.4 (after Phase 4.1 CORS & BullMQ lock fixes) | 17 / 17 | 170 | 0 | 76.56s |

---

## 4. Benchmark Architecture

- **Script:** `scripts/dispatch-benchmark.js` (`npm run benchmark:dispatch`)
- **Process isolation:** Spawns an independent API server (`node src/server.js` on port `3199`) and independent BullMQ worker (`node src/worker.js`).
- **Actor seeding:** Uses `POST /api/eval/actors` to create 100 riders (`rider_capacity: 2`), 10 restaurants, and 50 customers around `(27.1767, 78.0081)`.
- **Online heartbeats:** Sends `POST /api/riders/:id/location` for all 100 riders every 5 seconds to maintain Redis GEO + 60s heartbeat TTL.
- **Order lifecycle:** Submits 300 orders via `POST /api/orders` (with `Idempotency-Key`), pays each via `POST /api/payments/webhook` with valid HMAC-SHA256 `X-Signature`, transitions `ACCEPTED` → `READY` via `POST /api/orders/:id/status`, polls `GET /api/riders/:id/offers` and accepts via `POST /api/riders/:id/offers/:offerId/accept`, then transitions to `PICKED_UP` and `DELIVERED`.
- **Crash recovery test:** Stops and restarts the worker process mid-load at order 150 to verify outbox + BullMQ stalled-job recovery under load.

---

## 5. Benchmark Metrics (100 Riders / 300 Orders / 120s Window)

| Metric | Value |
|---|---:|
| Actors | 100 riders (capacity 2), 10 restaurants, 50 customers |
| Total Benchmark Duration | **37.21 s** (within 120s window) |
| Orders Submitted | 300 |
| Orders Persisted | 300 |
| Orders Marked READY | 300 |
| Orders Assigned | **300** |
| Orders Unassigned | **0** |
| Orders Delivered | **300** |
| Throughput | **8.06 orders/sec** |
| Offers Created / Accepted | 300 / 300 (0 expired, 0 pending) |
| Dispatch Latency P50 / P95 / P99 | 1917 ms / 3544 ms / 3720 ms |
| API Latency P50 / P95 / P99 | 149.79 ms / 443.90 ms / 620.26 ms |
| Max BullMQ Queue Depth | 300 |
| Worker Restarts (mid-load) | 1 |
| Queue Final Counts | `waiting: 0`, `active: 0`, `failed: 0`, `completed: 315`, `delayed: 285` |

*(Note: `delayed: 285` reflects scheduled 30s offer-expiration delayed jobs for offers already accepted before expiration; they are safely no-ops when processed.)*

---

## 6. Zero-Double-Assignment & Capacity Invariant Results

Verified directly against persisted MongoDB collections (`Order`, `Offer`, `User`):

| Invariant | Result | Violations |
|---|---|---:|
| Zero double assignments (no order with >1 `ACCEPTED` offer or >1 rider) | **PASS** | 0 |
| No order with >1 `PENDING` offer | **PASS** | 0 |
| Rider `activeOrderCount` never exceeds `riderCapacity` | **PASS** | 0 |
| Rider `activeOrderCount + reservedOrderCount <= riderCapacity` | **PASS** | 0 |
| No delivered order retains active rider capacity (`capacityReleased: true`) | **PASS** | 0 |
| No cancelled order has a `PENDING` offer | **PASS** | 0 |
| No expired offer stuck `PENDING` | **PASS** | 0 |
| No order assigned to an offline rider | **PASS** | 0 |
| No `READY` order lost after mid-run worker restart | **PASS** | 0 |

---

## 7. Production Readiness & Known Limitations

- **Fixes applied in Phase 4.1:**
  1. Hardened Express `cors()` in `src/app.js` to enforce `SOCKET_ALLOWED_ORIGINS` in `NODE_ENV=production` (matching Socket.IO).
  2. Configured BullMQ worker `lockDuration: 15000` and `stalledInterval: 10000` in `src/modules/dispatch/dispatch.worker.js` so stalled jobs from an unclean worker crash recover within ~15s instead of ~60s.
- **Live AI Provider Verification:** `AI_API_KEY` is not configured in `.env`; live OpenAI-compatible API calls remain unverified until a key is supplied in deployment. All backend AI tools, grounding, structured templates, and `503 AI_NOT_CONFIGURED` / timeout handling are verified against real MongoDB and Redis with mocked LLM HTTP responses.
- **Production Dependency Audit (`npm audit --omit=dev`):** Reports 8 vulnerabilities (3 critical in `mongodb`/`mongoose`, 2 high in `zod` and `tar`, 3 moderate in `bullmq`/`cron-parser`/`semver`). Major upgrades (`mongoose` 9.x, `zod` 4.x) were intentionally deferred to avoid breaking schema/validation behavior before deployment.
- **Deployment Prerequisites:** Set `NODE_ENV=production`, strong `JWT_SECRET` (>= 32 chars), `PAYMENT_WEBHOOK_SECRET`, explicit `SOCKET_ALLOWED_ORIGINS`, `ENABLE_EVAL_ACTORS=false` (unless evaluator requires it), and `AI_API_KEY` (if AI support is enabled).
