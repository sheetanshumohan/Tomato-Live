# Tomato Live — Production Deployment Guide (Render + MongoDB Atlas)

## 1. Architecture Overview

| Service | Type | Region | Plan | Command |
|---|---|---|---|---|
| `tomato-live-api` | Render Web Service | Singapore | Paid (`starter`+) | Build: `npm ci` / Start: `npm start` (`node src/server.js`) |
| `tomato-live-worker` | Render Background Worker | Singapore | Paid (`starter`+) | Build: `npm ci` / Start: `npm run worker` (`node src/worker.js`) |
| `tomato-live-redis` | Render Key Value | Singapore | Paid (`starter`+) | `maxmemoryPolicy: noeviction`, `persistenceMode: journal-snapshot`, `ipAllowList: []` |
| MongoDB Atlas | Managed Replica Set | Singapore (`ap-southeast-1`) | Free / Flex / Dedicated M10+ (Replica Set) | Multi-document ACID transactions required |

- **Cost-bearing resources:** Paid always-on tiers (`starter` or higher) are required for Web, Worker, and Key Value so BullMQ jobs are not evicted (`noeviction` + `journal-snapshot`), background workers stay online 24/7, and the API does not cold-sleep during evaluation.
- **Node.js Runtime:** Pinned to `24.21.0` via `.node-version` and `package.json` `engines.node` (`>=24.21.0 <25.0.0`).

---

## 2. Automated vs. Manual Setup

- **Automated via `render.yaml` Blueprint:**
  - Provisions `tomato-live-api`, `tomato-live-worker`, and `tomato-live-redis` in `singapore`.
  - Wires `REDIS_URL` automatically using `fromService` (`property: connectionString`, private internal Render network).
  - Auto-generates `JWT_SECRET` on `tomato-live-api` (`generateValue: true`) and automatically shares the identical `JWT_SECRET` with `tomato-live-worker` via `fromService` (`envVarKey: JWT_SECRET`).
  - Sets non-secret defaults (`NODE_ENV=production`, `PAYMENT_WEBHOOK_TOLERANCE_SECONDS=300`, `ENABLE_EVAL_ACTORS=true`, AI model/limits).
- **Manual Account & Secret Setup Required:**
  1. MongoDB Atlas cluster, database user, network allowlist, and `MONGO_URI`.
  2. Render Dashboard secret values (`MONGO_URI`, `PAYMENT_WEBHOOK_SECRET`, `SOCKET_ALLOWED_ORIGINS`, `AI_API_KEY`).

---

## 3. MongoDB Atlas Setup (Mandatory Replica Set)

1. **Create Cluster:** Log in to MongoDB Atlas and create a cluster in **AWS Singapore (`ap-southeast-1`)** when available (all Atlas clusters run as replica sets supporting multi-document ACID transactions). Choose the tier matching your stage (tiers do not have equivalent capacity or performance):
   - **Atlas Free** (formerly M0): small-scale development and testing.
   - **Atlas Flex**: low-cost, smaller proof-of-concept workloads.
   - **Atlas Dedicated (M10 or higher)**: dedicated production capacity.
2. **Create Database User:** Under *Database Access*, create a dedicated user (e.g., `tomato_live_app`) with `readWrite` permission on the `tomato_live` database.
3. **Database Name:** Ensure your connection string specifies `/tomato_live` before query parameters (e.g., `.../tomato_live?retryWrites=true&w=majority`).
4. **Configure Network Access (Do NOT open permanently to `0.0.0.0/0`):**
   - In Render Dashboard, open `tomato-live-api` and `tomato-live-worker` → **Outbound IP Addresses**.
   - Add each Render outbound IP (or CIDR) to MongoDB Atlas *Network Access*.
5. **Retrieve Connection String:** Click *Connect → Drivers (Node.js)*, copy the `mongodb+srv://...` URI, substitute your database password and `/tomato_live`, and set it as `MONGO_URI` in both `tomato-live-api` and `tomato-live-worker`.

---

## 4. Render Key Value Setup

- Configured in `render.yaml`:
  - `maxmemoryPolicy: noeviction` (prevents BullMQ queue/lock keys from being evicted under memory pressure).
  - `persistenceMode: journal-snapshot` (persists queue state across restarts).
  - `ipAllowList: []` (blocks external public traffic; accessible only over Render's private network).
- Both `tomato-live-api` and `tomato-live-worker` must remain in the same Render workspace and `singapore` region to use the private `connectionString`.

---

## 5. Required Environment Variables

Set on **both** `tomato-live-api` and `tomato-live-worker`:

| Variable | Source | Notes |
|---|---|---|
| `NODE_ENV` | Blueprint (`production`) | Enforces strong secrets, explicit CORS, non-local DB/Redis URIs |
| `MONGO_URI` | Manual (`sync: false`) | MongoDB Atlas `mongodb+srv://` URI for `tomato_live` |
| `REDIS_URL` | `fromService` (`tomato-live-redis`) | Internal private Render Key Value connection string |
| `JWT_SECRET` | `generateValue: true` on API; `fromService` (`envVarKey: JWT_SECRET`) on Worker | Automatically shared identically across API & Worker (`>= 32` chars) |
| `PAYMENT_WEBHOOK_SECRET` | Manual (`sync: false`) | Set to competition secret `whsec_aiopen_r2_test` |
| `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` | Blueprint (`300`) | Timestamp replay window |
| `SOCKET_ALLOWED_ORIGINS` | Manual (`sync: false`) | Exact deployed API origin (e.g., `https://tomato-live-api.onrender.com`), no `*` |
| `ENABLE_EVAL_ACTORS` | Blueprint (`true`) | Required for evaluator `POST /api/eval/actors` |
| `AI_API_KEY` | Manual (`sync: false`) | OpenAI-compatible API key |
| `AI_MODEL` | Blueprint (`gpt-4o-mini`) | Model name |
| `AI_BASE_URL` | Blueprint (`https://api.openai.com/v1`) | Provider base URL |
| `AI_TIMEOUT_MS` | Blueprint (`15000`) | Request timeout |
| `AI_MAX_TOOL_ITERATIONS` | Blueprint (`4`) | Max tool-calling rounds |
| `AI_MAX_TOOL_CALLS` | Blueprint (`8`) | Max tool calls per request |

---

## 6. Blueprint Validation & Deployment Sequence

### Blueprint Validation (Pre-Deployment)
- **Official Render CLI validation** (requires Render CLI `>= 2.7.1`, interactive `render login`, and an active workspace via `render workspace set`):
  ```bash
  render blueprints validate render.yaml
  ```
  - **Expected successful result:** Exits with status `0` confirming `render.yaml` passes Render's server-side Blueprint schema, plan, region, and `fromService` reference validation.
- **Local test validation vs. Official validation:** Running `npm test` (`tests/phase4_2_2.test.js`) performs local structural/regex checks on `render.yaml`, `.node-version`, and `package.json` without calling the Render API; it does **not** replace `render blueprints validate render.yaml`.

### Deployment Steps
1. Create MongoDB Atlas cluster, DB user, and note the connection string.
2. In Render Dashboard, select **New → Blueprint**, connect the GitHub repository (`main` branch), and apply `render.yaml`.
3. Add the Render Web & Worker **Outbound IPs** to MongoDB Atlas *Network Access*.
4. Populate all `sync: false` environment variables on `tomato-live-api` and `tomato-live-worker` (`JWT_SECRET` and `REDIS_URL` are wired automatically by `render.yaml`).
5. Trigger a manual deploy if needed and confirm both services show **Live**.

---

## 7. Post-Deployment Verification

1. **Health Check:** `GET https://<your-api-domain>/health` → expects HTTP `200` with `"mongodb": "connected"` and `"redis": "connected"`.
2. **Swagger UI & Spec:** `GET https://<your-api-domain>/docs` and `GET https://<your-api-domain>/docs/openapi.json` → expects HTTP `200`.
3. **Infrastructure Smoke Test (from Render Shell on `tomato-live-api`, required before accepting deployment):**
   ```bash
   npm run verify:infra
   ```
   Verifies live MongoDB Atlas replica-set transaction commit/rollback, Redis `PING`, `GEOADD`/`GEOSEARCH`, Pub/Sub, and BullMQ delayed job execution against the actual deployed connections. (This functional smoke test confirms connectivity and transaction support; it does not benchmark production-scale database performance.)
4. **Never run `npm run benchmark:dispatch` against production** (`NODE_ENV=production` and non-loopback/non-`tomato_live_benchmark` targets are blocked by safety guards).
5. **Legacy `READY` Order Reconciliation:** Pre-existing `READY` orders missing `dispatchRound`, `dispatchRetryCount`, or `nextDispatchRetryAt` are handled automatically on the next outbox/reconciler cycle (missing fields default to `0`/`null`, and atomic CAS updates initialize them without manual database edits).
