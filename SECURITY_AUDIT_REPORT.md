# Tomato Live — Production Dependency Security Audit Report (Phase 4.1.1)

**Date:** 2026-12-23  
**Node.js Runtime:** `v24.21.0` (`package.json` `engines.node`: `>=20.19.0`)  
**Audit Command:** `npm audit --omit=dev --json`

---

## 1. Before-Upgrade Audit Summary

Initial `npm audit --omit=dev --json` reported **8 production vulnerabilities** (**3 critical**, **2 high**, **3 moderate**, **0 low**):

| Package | Installed | Severity | Advisory IDs | Dependency Path |
|---|---|---|---|---|
| `mongodb` | `6.20.0` | **Critical** | `1252398` (`GHSA-qmhq-mh7j-xr7c`), `1252400` (`GHSA-77w5-j825-v4qm`), `1252655` (`GHSA-c5cf-gf4q-92vj`) | `mongoose@8.24.15 -> mongodb@6.20.0` |
| `mongoose` | `8.24.15` | **Critical** | Inherits `mongodb` advisories above | Direct dependency (`mongoose`) |
| `tar` | `6.2.1` | **Critical** | `1112659`, `1113300`, `1113375`, `1114200`, `1114302`, `1114680`, `1120782`, `1123939`, `1123940`, `1123941`, `1123942`, `1145647`, `1251100`, `1251102`, `1251103`, `1251110`, `1251112`, `1251114`, `1251115`, `1251116`, `1251319`, `1251320`, `1251785`, `1251786`, `1253684` | `bcrypt@5.1.1 -> @mapbox/node-pre-gyp@1.0.11 -> tar@6.2.1` |
| `@mapbox/node-pre-gyp` | `1.0.11` | **High** | Inherits `tar@6.2.1` advisories | `bcrypt@5.1.1 -> @mapbox/node-pre-gyp@1.0.11` |
| `zod` | `3.25.76` | **High** | `1243066` (`GHSA-mrhx-c7xc-m3w5`) | Direct dependency (`zod`) |
| `cron-parser` | `4.9.0` | **Moderate** | `1253801` (`GHSA-r9w7-75q6-r884`) | `bullmq@5.81.6 -> cron-parser@4.9.0` |
| `semver` | `7.8.5` | **Moderate** | `1253088` (`GHSA-rfgr-cjwv-66j6`) | `bullmq@5.81.6 -> semver@7.8.5` |
| `bullmq` | `5.81.6` | **Moderate** | Inherits `cron-parser` and `semver` advisories | Direct dependency (`bullmq`) |

---

## 2. Remediations & Compatibility Migrations

| Dependency | Before | After | Migration Notes |
|---|---|---|---|
| `mongoose` | `^8.9.5` (`8.24.15`) | `^9.13.6` (`9.13.6`) | Upgraded to Mongoose 9 with patched `mongodb` driver; replaced deprecated `findOneAndUpdate(..., { new: true })` with `{ returnDocument: 'after' }` in `dispatch.service.js`, `outboxProcessor.js`, and `orders.service.js`. Requires Node.js `>=20.19.0`. |
| `zod` | `^3.24.1` (`3.25.76`) | `^4.6.7` (`4.6.7`) | Upgraded to Zod 4; all existing request/env validation schemas and error responses preserved and verified by integration tests. |
| `bcrypt` | `^5.1.1` (`5.1.1`) | `^6.0.0` (`6.0.0`) | Upgraded to `bcrypt@6.0.0`, which uses `node-gyp-build` and eliminates `@mapbox/node-pre-gyp` and `tar@6.2.1`. Compatible with existing `$2b$` password hashes. |
| `bullmq` | `^5.34.0` (`5.81.6`) | `^6.9.1` (`6.9.1`) | Upgraded to BullMQ 6 with patched `cron-parser` and `semver` dependencies; delayed job scheduling, retries, and stalled-job recovery verified. |

---

## 3. After-Upgrade Audit Summary

```json
{
  "info": 0,
  "low": 0,
  "moderate": 0,
  "high": 0,
  "critical": 0,
  "total": 0
}
```

- **Critical production vulnerabilities:** `0`
- **High production vulnerabilities:** `0`
- **Moderate production vulnerabilities:** `0`
- **Low production vulnerabilities:** `0`
- **Remaining advisories:** None.
