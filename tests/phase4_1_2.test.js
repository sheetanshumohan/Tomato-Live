import { describe, it, expect, vi } from 'vitest';

const {
  REQUIRED_BENCHMARK_DB,
  REQUIRED_REDIS_DB,
  sanitizeUri,
  validateBenchmarkTargets,
  cleanupBenchmarkData,
} = require('../scripts/dispatch-benchmark');

describe('Phase 4.1.2 — Destructive Benchmark Safety Guard', () => {
  const validEnv = {
    NODE_ENV: 'development',
    BENCHMARK_ALLOW_DESTRUCTIVE_RESET: 'true',
    BENCHMARK_MONGO_URI: 'mongodb://127.0.0.1:27018/tomato_live_benchmark?replicaSet=rs0',
    BENCHMARK_REDIS_URL: 'redis://127.0.0.1:6379/1',
  };

  it('1. rejects NODE_ENV=production even with valid local URIs and reset flag', () => {
    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        NODE_ENV: 'production',
      })
    ).toThrow(/NODE_ENV=production/);
  });

  it('2. rejects MongoDB database names other than tomato_live_benchmark', () => {
    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_MONGO_URI: 'mongodb://127.0.0.1:27018/tomato_live?replicaSet=rs0',
      })
    ).toThrow(new RegExp(REQUIRED_BENCHMARK_DB));

    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_MONGO_URI: 'mongodb://127.0.0.1:27018/',
      })
    ).toThrow(new RegExp(REQUIRED_BENCHMARK_DB));
  });

  it('3. rejects Redis DBs other than DB 1 (including DB 0 and DB 2)', () => {
    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_REDIS_URL: 'redis://127.0.0.1:6379/0',
      })
    ).toThrow(new RegExp(`DB ${REQUIRED_REDIS_DB}`));

    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_REDIS_URL: 'redis://127.0.0.1:6379',
      })
    ).toThrow(new RegExp(`DB ${REQUIRED_REDIS_DB}`));

    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_REDIS_URL: 'redis://127.0.0.1:6379/2',
      })
    ).toThrow(new RegExp(`DB ${REQUIRED_REDIS_DB}`));
  });

  it('4. rejects non-loopback hosts by default for both MongoDB and Redis', () => {
    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_MONGO_URI: 'mongodb://10.0.1.5:27017/tomato_live_benchmark',
      })
    ).toThrow(/loopback host/);

    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_MONGO_URI: 'mongodb+srv://cluster.example.com/tomato_live_benchmark',
      })
    ).toThrow(/mongodb\+srv/);

    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_REDIS_URL: 'redis://redis.internal:6379/1',
      })
    ).toThrow(/loopback host/);
  });

  it('5. rejects missing or false BENCHMARK_ALLOW_DESTRUCTIVE_RESET', () => {
    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_ALLOW_DESTRUCTIVE_RESET: undefined,
      })
    ).toThrow(/BENCHMARK_ALLOW_DESTRUCTIVE_RESET=true/);

    expect(() =>
      validateBenchmarkTargets({
        ...validEnv,
        BENCHMARK_ALLOW_DESTRUCTIVE_RESET: 'false',
      })
    ).toThrow(/BENCHMARK_ALLOW_DESTRUCTIVE_RESET=true/);
  });

  it('6. accepts valid dedicated local benchmark configuration and masks credentials in sanitized URIs', () => {
    const result = validateBenchmarkTargets({
      ...validEnv,
      BENCHMARK_MONGO_URI: 'mongodb://benchuser:supersecret@localhost:27018/tomato_live_benchmark?replicaSet=rs0',
      BENCHMARK_REDIS_URL: 'redis://:redissecret@127.0.0.1:6379/1',
    });

    expect(result.safeMongoUri).not.toContain('supersecret');
    expect(result.safeMongoUri).not.toContain('benchuser');
    expect(result.safeRedisUrl).not.toContain('redissecret');
    expect(sanitizeUri('mongodb://user:pass@localhost:27018/tomato_live_benchmark')).toContain('***');
  });

  it('7 & 8. cleanupBenchmarkData validates target before any destructive command and executes targeted cleanup only when valid', async () => {
    const dropDatabase = vi.fn().mockResolvedValue(true);
    const del = vi.fn().mockResolvedValue(1);
    const scan = vi.fn().mockResolvedValue(['0', ['rider:heartbeat:r1']]);
    const flushdb = vi.fn();

    // Failed validation must prevent ALL destructive calls
    await expect(
      cleanupBenchmarkData({
        db: { dropDatabase },
        redis: { del, scan, flushdb },
        env: { ...validEnv, BENCHMARK_ALLOW_DESTRUCTIVE_RESET: 'false' },
      })
    ).rejects.toThrow(/BENCHMARK_ALLOW_DESTRUCTIVE_RESET=true/);

    expect(dropDatabase).not.toHaveBeenCalled();
    expect(del).not.toHaveBeenCalled();
    expect(scan).not.toHaveBeenCalled();
    expect(flushdb).not.toHaveBeenCalled();

    // Valid configuration executes dropDatabase and targeted key cleanup without flushdb
    const res = await cleanupBenchmarkData({
      db: { dropDatabase },
      redis: { del, scan, flushdb },
      env: validEnv,
    });

    expect(dropDatabase).toHaveBeenCalledTimes(1);
    expect(scan).toHaveBeenCalled();
    expect(del).toHaveBeenCalled();
    expect(flushdb).not.toHaveBeenCalled();
    expect(res.deletedKeys).toBeGreaterThan(0);
  });
});
