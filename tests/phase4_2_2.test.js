import { describe, it, expect } from 'vitest';
import fs from 'fs';
import path from 'path';

const ROOT = path.resolve(__dirname, '..');

describe('Phase 4.2.2 — Render Blueprint & Deployment Configuration', () => {
  const renderYaml = fs.readFileSync(path.join(ROOT, 'render.yaml'), 'utf8');
  const nodeVersion = fs.readFileSync(path.join(ROOT, '.node-version'), 'utf8').trim();
  const pkg = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'));
  const guide = fs.readFileSync(path.join(ROOT, 'DEPLOYMENT_GUIDE.md'), 'utf8');

  it('1. pins Node.js 24.21.0 in .node-version and bounded engines in package.json', () => {
    expect(nodeVersion).toBe('24.21.0');
    expect(pkg.engines?.node).toBe('>=24.21.0 <25.0.0');
  });

  it('2. configures Key Value Redis with paid plan, noeviction, journal-snapshot, and internal-only ipAllowList', () => {
    expect(renderYaml).toContain('type: keyvalue');
    expect(renderYaml).toContain('name: tomato-live-redis');
    expect(renderYaml).toContain('region: singapore');
    expect(renderYaml).toContain('plan: starter');
    expect(renderYaml).toContain('maxmemoryPolicy: noeviction');
    expect(renderYaml).toContain('persistenceMode: journal-snapshot');
    expect(renderYaml).toContain('ipAllowList: []');
  });

  it('3. configures API and Worker services with matching start commands and REDIS_URL fromService', () => {
    expect(renderYaml).toContain('type: web');
    expect(renderYaml).toContain('name: tomato-live-api');
    expect(renderYaml).toContain('startCommand: npm start');
    expect(renderYaml).toContain('healthCheckPath: /health');

    expect(renderYaml).toContain('type: worker');
    expect(renderYaml).toContain('name: tomato-live-worker');
    expect(renderYaml).toContain('startCommand: npm run worker');

    const redisRefMatches = renderYaml.match(/name:\s*tomato-live-redis/g) || [];
    expect(redisRefMatches.length).toBeGreaterThanOrEqual(3);
    expect(renderYaml).toContain('property: connectionString');
  });

  it('4. shares API-generated JWT_SECRET with Worker via fromService envVarKey', () => {
    expect(renderYaml).toContain('generateValue: true');
    expect(renderYaml).toMatch(
      /-\s*key:\s*JWT_SECRET\s*\r?\n\s*fromService:\s*\r?\n\s*name:\s*tomato-live-api\s*\r?\n\s*type:\s*web\s*\r?\n\s*envVarKey:\s*JWT_SECRET/
    );
  });

  it('5. ensures render.yaml contains no secrets or localhost URLs and DEPLOYMENT_GUIDE.md reflects current Atlas tiers', () => {
    expect(renderYaml).not.toMatch(/whsec_/);
    expect(renderYaml).not.toMatch(/sk-[A-Za-z0-9]{10,}/);
    expect(renderYaml).not.toMatch(/127\.0\.0\.1|localhost|mongodb\+srv:\/\/[^ ]+@/);

    expect(guide).not.toMatch(/M2|M5/);
    expect(guide).toContain('Atlas Free');
    expect(guide).toContain('Atlas Flex');
    expect(guide).toContain('Atlas Dedicated (M10 or higher)');
    expect(guide).toContain('npm run verify:infra');
    expect(guide).toContain('render blueprints validate render.yaml');
    expect(guide).toContain('2.7.1');
  });
});
