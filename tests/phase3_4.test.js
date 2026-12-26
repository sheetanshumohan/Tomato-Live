import { describe, it, expect } from 'vitest';
import { createRequire } from 'module';

const require = createRequire(import.meta.url);
const request = require('supertest');

process.env.NODE_ENV = 'test';
process.env.ENABLE_EVAL_ACTORS = 'true';
process.env.JWT_SECRET = 'test_jwt_secret_phase3_4_do_not_leak';
process.env.PAYMENT_WEBHOOK_SECRET = 'whsec_test_phase3_4_do_not_leak';
process.env.AI_API_KEY = 'sk-test-phase3-4-do-not-leak';

const app = require('../src/app');

describe('Phase 3.4 — OpenAPI & Swagger Documentation', () => {
  it('1. GET /docs returns Swagger UI HTML successfully', async () => {
    const res = await request(app).get('/docs');
    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toContain('text/html');
    expect(res.text.toLowerCase()).toContain('swagger');
  });

  it('2 & 3. GET /docs/openapi.json returns valid OpenAPI 3.0+ JSON', async () => {
    const res = await request(app).get('/docs/openapi.json');
    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toContain('application/json');
    expect(res.body.openapi).toMatch(/^3\.\d+\.\d+$/);
    expect(res.body.info.title).toContain('Tomato Live');
  });

  it('4 & 5. documents every required and supporting endpoint with correct HTTP methods', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const paths = res.body.paths;

    const expected = [
      ['/health', 'get'],
      ['/api/auth/register', 'post'],
      ['/api/auth/login', 'post'],
      ['/api/auth/me', 'get'],
      ['/api/eval/actors', 'post'],
      ['/api/orders', 'post'],
      ['/api/orders/{id}', 'get'],
      ['/api/orders/{id}/status', 'post'],
      ['/api/orders/{id}/track', 'get'],
      ['/api/orders/{id}/track-ticket', 'post'],
      ['/api/riders/{id}/location', 'post'],
      ['/api/riders/{id}/offers', 'get'],
      ['/api/riders/{id}/offers/{offerId}/accept', 'post'],
      ['/api/payments/webhook', 'post'],
      ['/api/support/ask', 'post'],
    ];

    for (const [pathKey, method] of expected) {
      expect(paths[pathKey]).toBeTruthy();
      expect(paths[pathKey][method]).toBeTruthy();
    }
  });

  it('6. describes Bearer JWT authentication scheme', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const bearer = res.body.components.securitySchemes.BearerAuth;
    expect(bearer).toEqual({
      type: 'http',
      scheme: 'bearer',
      bearerFormat: 'JWT',
    });
  });

  it('7. documents Idempotency-Key header on POST /api/orders', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const params = res.body.paths['/api/orders'].post.parameters;
    const idem = params.find((p) => p.name === 'Idempotency-Key' && p.in === 'header');
    expect(idem).toBeTruthy();
    expect(idem.required).toBe(true);
  });

  it('8. documents X-Signature header on POST /api/payments/webhook', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const params = res.body.paths['/api/payments/webhook'].post.parameters;
    const sig = params.find((p) => p.name === 'X-Signature' && p.in === 'header');
    expect(sig).toBeTruthy();
    expect(sig.required).toBe(true);
    expect(res.body.components.securitySchemes.WebhookSignature.name).toBe('X-Signature');
  });

  it('9. documents SSE events and text/event-stream on GET /api/orders/{id}/track', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const trackOp = res.body.paths['/api/orders/{id}/track'].get;
    expect(trackOp.responses['200'].content['text/event-stream']).toBeTruthy();
    expect(trackOp.description).toContain('TRACKING_SNAPSHOT');
    expect(trackOp.description).toContain('RIDER_LOCATION_UPDATED');
    expect(trackOp.description).toContain('ORDER_STATUS_UPDATED');
    expect(trackOp.description).toContain('RIDER_ASSIGNED');
    expect(trackOp.description).toContain('heartbeat');
  });

  it('10. documents all Socket.IO events and handshake auth', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const sio = res.body['x-socketio'];
    expect(sio).toBeTruthy();
    for (const ev of [
      'order:subscribe',
      'order:unsubscribe',
      'order:snapshot',
      'order:tracking',
      'offers:sync',
      'offer:created',
      'offers:sync:error',
    ]) {
      expect(sio.events[ev]).toBeTruthy();
    }
  });

  it('11 & 12. documents EvalActorsResponse and Order schema with id, status, and total', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const schemas = res.body.components.schemas;

    expect(schemas.EvalActorsResponse.required).toEqual([
      'riders',
      'restaurants',
      'customers',
      'rider_capacity',
    ]);
    expect(schemas.Order.required).toEqual(
      expect.arrayContaining(['id', 'status', 'total'])
    );
    expect(schemas.RiderOffersResponse.properties.offers.items.required).toEqual([
      'offer_id',
      'order_id',
    ]);
  });

  it('13. ensures no actual secrets appear in OpenAPI documentation', async () => {
    const res = await request(app).get('/docs/openapi.json');
    const raw = JSON.stringify(res.body);
    expect(raw).not.toContain('whsec_aiopen_r2_test');
    expect(raw).not.toContain('do_not_leak');
    expect(raw).not.toContain('do-not-leak');
  });

  it('14. GET /docs and GET /docs/ serve HTML with /docs-prefixed Swagger asset references', async () => {
    const docsRes = await request(app).get('/docs');
    expect(docsRes.status).toBe(200);
    expect(docsRes.headers['content-type']).toContain('text/html');
    expect(docsRes.text).toContain('href="/docs/swagger-ui.css"');
    expect(docsRes.text).toContain('src="/docs/swagger-ui-bundle.js"');
    expect(docsRes.text).toContain('src="/docs/swagger-ui-standalone-preset.js"');
    expect(docsRes.text).toContain('src="/docs/swagger-ui-init.js"');
    expect(docsRes.text).not.toContain('./swagger-ui');

    const docsSlashRes = await request(app).get('/docs/');
    expect(docsSlashRes.status).toBe(200);
    expect(docsSlashRes.headers['content-type']).toContain('text/html');
  });

  it('15. serves Swagger UI CSS and JS assets under /docs with proper content types', async () => {
    const cssRes = await request(app).get('/docs/swagger-ui.css');
    expect(cssRes.status).toBe(200);
    expect(cssRes.headers['content-type']).toContain('text/css');

    for (const jsAsset of [
      '/docs/swagger-ui-bundle.js',
      '/docs/swagger-ui-standalone-preset.js',
      '/docs/swagger-ui-init.js',
    ]) {
      const jsRes = await request(app).get(jsAsset);
      expect(jsRes.status).toBe(200);
      expect(jsRes.headers['content-type']).toMatch(/javascript/);
    }

    const rootAsset = await request(app).get('/swagger-ui-bundle.js');
    expect(rootAsset.status).toBe(404);
  });
});
