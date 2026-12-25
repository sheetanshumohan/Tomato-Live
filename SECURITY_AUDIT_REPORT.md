# Tomato Live — Complete Security Audit Report

**Audit Date:** 2026-12-25  
**Repository:** `https://github.com/sheetanshumohan/Tomato-Live` (`main` @ `22ac36fd115e552eec0f94087d99840356ce6ef0`)  
**Node.js Runtime:** `v24.21.0` (`package.json` `engines.node`: `>=24.21.0 <25.0.0`)

---

## 1. Executive Summary

- **Git History & Current Repository Secrets:** Full-history scan of all **32 reachable commits** (`865.10 KB`) and tracked `HEAD` files (`673.31 KB`) using **Gitleaks `v8.30.1`** (`--redact`) found **0 real leaked credentials** (2 synthetic test-fixture false positives; `.env` is untracked and gitignored).
- **Production Dependencies (`npm audit --omit=dev`):** **0 vulnerabilities** (`0` critical, `0` high, `0` moderate, `0` low) following Phase 4.1.1 upgrades (`mongoose@9.13.6`, `zod@4.6.7`, `bcrypt@6.0.0`, `bullmq@6.9.1`). **8 dev-only vulnerabilities** exist in test/dev tooling (`vitest`/`vite`/`tinypool`/`esbuild`/`nodemon`/`minimatch`).
- **Automated Security & Regression Suite (`npm test`):** **21/21 test files, 201/201 tests passed** (`77.88s`).
- **Submission Readiness:** Ready for hackathon evaluation, with 3 Medium items (`no HTTP rate limiting`, `ENABLE_EVAL_ACTORS=true` enabled for evaluator convenience, and `refund workflow not implemented`) plus manual GitHub Settings checks documented below.

---

## 2. Audit Scope

- Baseline repository & `.gitignore` verification (`main`, 32 commits, 0 unreachable objects).
- Full Git history & tracked-file secret scanning via `gitleaks v8.30.1`.
- Static source-code security audit across `src/` (auth, RBAC, input validation, HTTP/CORS/Helmet, payments, dispatch/concurrency, Redis, logging, env config).
- Production & full `npm audit` dependency checks.
- Isolated local automated security/regression suite (`npm test`).
- Deployment & credential hygiene review (`render.yaml`, `DEPLOYMENT_GUIDE.md`).

---

## 3. Git History Secret Scan

- **Scanner:** Gitleaks `v8.30.1` (`gitleaks git . --log-opts="--all" --redact`)
- **Refs Scanned:** `refs/heads/main`, `refs/remotes/origin/main` (`32` commits, `865.10 KB`, `0` unreachable objects via `git fsck --unreachable`)
- **Results:** **2 findings (both verified false positives; 0 real credentials)**

| Severity | Rule / Type | File Path | Commit Hash | Line | Classification |
|---|---|---|---|---:|---|
| Informational | `generic-api-key` | `tests/phase3_2_1.test.js` | `3141ae55d6158a0e457fbdfdb99ff8c6570ad712` | 11 | **False Positive** (synthetic test fixture `PAYMENT_WEBHOOK_SECRET`) |
| Informational | `generic-api-key` | `tests/phase2.test.js` | `4546c6cd43f2795968249f9242b9c68d4595042f` | 571 | **False Positive** (synthetic `Idempotency-Key` string `double-assign-1`) |

- *Note on Challenge Fixture:* The public competition webhook test secret `whsec_aiopen_r2_test` appears in documentation/tests as an explicitly shared hackathon fixture, not a privately owned production credential.

---

## 4. Current Repository Secret Scan

- **Scanner:** Gitleaks `v8.30.1` (`gitleaks dir` on clean `git archive HEAD` export, `673.31 KB`)
- **Tracked Files Check:** `git ls-files` confirmed `.env` is **not** tracked (`git check-ignore -v .env` → `.gitignore:2:.env`). Only `.env.example` (placeholders only) is tracked.
- **Results:** Same 2 synthetic test-fixture false positives (`tests/phase3_2_1.test.js:11`, `tests/phase2.test.js:571`); **0 real credentials** in current tracked files.

---

## 5. Authentication and Authorization

- **JWT & Passwords (`src/utils/jwt.js`, `src/utils/password.js`, `src/middleware/auth.js`):**
  - Passwords hashed with `bcrypt` (`6.0.0`, `passwordHash` has `select: false` in `User` schema).
  - JWT verified via `jsonwebtoken`; production enforces `JWT_SECRET.length >= 32` and rejects the dev fallback (`src/config/env.js`).
  - Public `POST /api/auth/register` hardcodes `customer` role (privilege escalation blocked).
- **RBAC & Ownership:**
  - `authorize(...roles)` enforces role boundaries (`customer`, `restaurant`, `rider`, `admin`).
  - Order reads (`GET /api/orders/:id`), SSE tracking/tickets, and Socket.IO `order:subscribe` verify participant ownership.
  - `POST /api/riders/:id/location`, `GET /api/riders/:id/offers`, and `POST /api/riders/:id/offers/:offerId/accept` verify matching `riderId` (or `admin`).
  - `POST /api/support/ask` verifies customer order ownership (or `admin`).

---

## 6. Input Validation

- All routes use `validate(schema)` (`src/middleware/validate.js`) with Zod `4.6.7` schemas validating `params`, `query`, and `body`.
- Coordinates enforce `lat ∈ [-90, 90]`, `lng ∈ [-180, 180]` and finite numbers.
- Order items require `quantity >= 1` (int), `price >= 0`; server computes/verifies order totals.
- `orderStateMachine.js` rejects illegal transitions (`409 INVALID_STATE_TRANSITION`), unauthorized actor roles (`403 FORBIDDEN_TRANSITION`), and un-paid restaurant acceptance (`409 PAYMENT_REQUIRED`).

---

## 7. API Security

- `helmet()` security headers enabled (`src/app.js`).
- `cors()` enforces `SOCKET_ALLOWED_ORIGINS` allowlist in `NODE_ENV=production` (wildcards `*` rejected at startup by `env.js`).
- `express.json({ limit: '1mb' })` bounds payload sizes.
- `errorHandler.js` suppresses stack traces in HTTP responses and hides internal error messages in `NODE_ENV=production` (`'Internal server error'`).
- **Gaps:** No HTTP rate limiting middleware; Swagger `/docs` and `/docs/openapi.json` are public (by design for evaluator access); `POST /api/eval/actors` is unauthenticated when `ENABLE_EVAL_ACTORS=true`.

---

## 8. Payment Webhook Security

- `src/app.js` captures exact `req.rawBody` bytes for `/api/payments/webhook` before JSON parsing.
- `webhookSignature.service.js` verifies `X-Signature: t=<sec>,v1=<hex>` using `crypto.createHmac('sha256', secret)` + `crypto.timingSafeEqual()` and enforces `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` (`300s`).
- `payments.service.js` converts amounts to integer paise (`<= 2` decimal places, finite, non-negative, exact match against `order.total`), rejecting mismatches (`400 PAYMENT_AMOUNT_MISMATCH`) before persisting `WebhookEvent`.
- Replay protection uses `WebhookEvent` (`eventId` unique index + `payloadHash`) inside the same MongoDB transaction that sets `Order.paymentStatus = 'SUCCEEDED'`.
- **Limitation:** Mock payment webhook only; no refund endpoint or gateway reversal workflow exists.

---

## 9. Dispatch and Concurrency Security

- MongoDB partial unique index `uniq_pending_offer_per_order` prevents multiple `PENDING` offers per order.
- `dispatchOrder()` uses MongoDB transactions with atomic `Order` fencing (`dispatchRound`, `dispatchGeneration`, `dispatchRetryCount`) and conditional rider reservation (`activeOrderCount + reservedOrderCount < riderCapacity`).
- `acceptOffer()` and `expireOffer()` compete atomically on `{ status: 'PENDING', expiresAt }` inside MongoDB transactions.
- Capacity release on `DELIVERED`/`CANCELLED` uses `capacityReleased: false -> true` conditional updates with `matchedCount === 1 && modifiedCount === 1` checks.

---

## 10. Redis Security

- Production `render.yaml` provisions `tomato-live-redis` (`ipAllowList: []`, internal-only Render private network, `maxmemoryPolicy: noeviction`, `persistenceMode: journal-snapshot`).
- `env.js` rejects `localhost`/`127.0.0.1`/`::1` `REDIS_URL` in `NODE_ENV=production`.
- Heartbeat keys (`rider:heartbeat:<id>`, 60s TTL) and single-use `GETDEL` SSE tickets (`sse:ticket:<ticket>`, 60s TTL) expire automatically; no passwords or JWTs are stored in Redis.

---

## 11. Logging and Information Leakage

- Verified `dispatch.service.js` structured `[Dispatch]` logs, `outboxProcessor.js` `[DispatchAlert]` logs, and `errorHandler.js`: no JWTs, passwords, `X-Signature` headers, `MONGO_URI`/`REDIS_URL`, or `AI_API_KEY` values are logged.

---

## 12. Dependency Audit

### Historical Phase 4.1.1 Remediation Summary
- Before Phase 4.1.1 upgrades (`mongoose@8.24.15`, `mongodb@6.20.0`, `zod@3.25.76`, `tar@6.2.1` via `bcrypt@5.1.1`, `bullmq@5.81.6`), `npm audit --omit=dev --json` reported **8 production vulnerabilities** (**3 critical**, **2 high**, **3 moderate**).
- Upgraded to `mongoose@9.13.6`, `zod@4.6.7`, `bcrypt@6.0.0`, and `bullmq@6.9.1`.

### Current Audit Results (2026-12-25)
- **Production (`npm audit --omit=dev --json`):** `{"info":0,"low":0,"moderate":0,"high":0,"critical":0,"total":0}` (**0 vulnerabilities**).
- **Full / Dev-Only (`npm audit --json`):** `{"info":0,"low":0,"moderate":5,"high":0,"critical":3,"total":8}` (all in dev-only dependencies: `vitest`, `vite`, `tinypool`, `esbuild`, `vite-node`, `@vitest/mocker`, `nodemon`, `minimatch` — not shipped in production).

---

## 13. Automated Security Tests

- **Suite Run (`npm test`):** **21/21 test files passed, 201/201 tests passed, 0 failed** (`77.88s`).
- Covers: invalid JWTs & Socket.IO JWT rejection, unauthorized role & cross-customer access, invalid coordinates, illegal state transitions, `Idempotency-Key` races/fencing, forged/replayed/precision-mismatched webhooks, expired & concurrent offer acceptance, rider capacity invariants, unauthorized SSE tickets, and AI tool/prompt-injection grounding.

---

## 14. Production Configuration Review

- `env.js` fails fast (`process.exit(1)`) in `NODE_ENV=production` if `MONGO_URI`/`REDIS_URL` are missing or local, `JWT_SECRET < 32` chars, `PAYMENT_WEBHOOK_SECRET` missing, or `SOCKET_ALLOWED_ORIGINS` empty/`*`.
- `render.yaml` generates `JWT_SECRET` on `tomato-live-api` and shares it with `tomato-live-worker` via `fromService`.
- **Actionable Note:** `ENABLE_EVAL_ACTORS` is `true` in `render.yaml` for hackathon evaluation; set to `false` for non-evaluation production use. Replace `whsec_aiopen_r2_test` if moving beyond the challenge test harness. Rotate `JWT_SECRET` in Render if any JWTs were ever shared in screenshots or logs.

---

## 15. GitHub Security Settings

`gh` CLI is not installed locally; verify the following manually in **GitHub → Settings → Security & Analysis / Branches**:
1. Confirm repository visibility (`Public` as required by hackathon).
2. Enable **Secret scanning** and **Push protection**; verify **0** open alerts.
3. Enable **Dependabot alerts** and **Dependabot security updates**.
4. Configure **Branch protection rules** on `main` (require status checks / prevent force-push).
5. Optionally add a `SECURITY.md` vulnerability disclosure policy.

---

## 16. Findings Grouped by Severity

| ID | Severity | Component | Finding & Risk | Recommended Remediation | Status |
|---|---|---|---|---|---|
| **F-01** | **Medium** | `src/app.js` | No HTTP rate limiting on `/api/auth/*`, `/api/orders`, `/api/support/ask`; risk of brute force or AI cost abuse. | Add `express-rate-limit` (backed by Redis) in Phase 4. | Open |
| **F-02** | **Medium** | `render.yaml` | `ENABLE_EVAL_ACTORS=true` allows unauthenticated actor + JWT minting on `/api/eval/actors`. | Required for hackathon evaluation; set `ENABLE_EVAL_ACTORS=false` post-evaluation. | Intentional / Eval-only |
| **F-03** | **Medium** | `src/modules/orders/`, `payments/` | Paid cancellations do not issue payment refunds. | Implement refund endpoint/gateway workflow if commercialized. | Known Limitation |
| **F-04** | **Low** | `src/middleware/errorHandler.js` | Mongoose `11000` returns `details: err.keyValue` on duplicate keys. | Omit `keyValue` in `NODE_ENV=production`. | Open |
| **F-05** | **Low** | `package.json` (devDeps) | 8 dev-only vulnerabilities (`vitest` 2.x / `nodemon`). | Upgrade `vitest` / `nodemon` in a separate maintenance phase. | Open (dev-only) |
| **F-06** | **Informational** | GitHub Repo | Secret scanning, Dependabot, and `main` branch protection unverified locally. | Verify manually in GitHub repository Settings. | Manual Check |

---

## 17. Required Remediation

- **Pre-Submission (Mandatory):** None for secrets/production dependencies (0 leaked secrets in Git history; 0 production dependency vulnerabilities; all 201 tests passing).
- **Recommended Hardening (Phase 4+):** Add Redis-backed rate limiting, hide `err.keyValue` in production `11000` responses, upgrade devDependencies (`vitest`), and disable `ENABLE_EVAL_ACTORS` after evaluation.

---

## 18. Security Limitations

- Local `.env` had `RIDER_HEARTBEAT_TTL_SECONDS=60s` (non-numeric suffix); tests were executed with `RIDER_HEARTBEAT_TTL_SECONDS=60`.
- GitHub-hosted security settings (Secret Scanning, Dependabot, branch protection) could not be queried via CLI and require manual UI confirmation.
- Mock payment webhook only; no commercial PCI/refund flow.

---

## 19. Final Submission Readiness Assessment

**PASS (Audit Clean for Public Hackathon Submission):** Full Git history (32 commits) and tracked files contain **0 leaked credentials**, production dependencies have **0 vulnerabilities**, and all **21 test suites (201 tests)** pass.
