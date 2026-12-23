import { describe, it, expect, vi } from 'vitest';

const {
  REQUIRED_BENCHMARK_DB,
  REQUIRED_REDIS_DB,
  sanitizeUri,
  validateBenchmarkTargets,
  cleanupBenchmarkData,
} = require('../scripts/dispatch-benchmark');

function createMockDb({ databaseName = 'tomato_live_benchmark', hosts = ['127.0.0.1:27018'] } = {}) {
  const dropDatabase = vi.fn().mockResolvedValue(true);
  const servers = new Map(hosts.map((h) => [h, {}]));
  return {
    databaseName,
    client: {
      topology: { description: { servers } },
    },
    dropDatabase,
  };
}

function createMockRedis({ host = '127.0.0.1', port = 6379, db = 1 } = {}) {
  const del = vi.fn().mockResolvedValue(1);
  const scan = vi.fn().mockResolvedValue(['0', ['rider:heartbeat:r1']]);
  const flushdb = vi.fn();
  return {
    options: { host, port, db },
    del,
    scan,
    flushdb,
  };
}

describe('Phase 4.1.2 & 4.1.3 — Destructive Benchmark Safety Guard', () => {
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
        BENCHMARK_ALLOW_REMOTE: 'true',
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

  it('7. rejects mismatched MongoDB/Redis connection handles even when env URLs are valid, with zero destructive calls', async () => {
    // 7a. Wrong MongoDB database handle
    const wrongDb = createMockDb({ databaseName: 'tomato_live' });
    const goodRedis = createMockRedis();
    await expect(
      cleanupBenchmarkData({ db: wrongDb, redis: goodRedis, env: validEnv })
    ).rejects.toThrow(/Connected MongoDB databaseName/);
    expect(wrongDb.dropDatabase).not.toHaveBeenCalled();
    expect(goodRedis.scan).not.toHaveBeenCalled();
    expect(goodRedis.del).not.toHaveBeenCalled();

    // 7b. Wrong MongoDB connection host
    const wrongHostDb = createMockDb({ hosts: ['10.0.0.99:27017'] });
    await expect(
      cleanupBenchmarkData({ db: wrongHostDb, redis: goodRedis, env: validEnv })
    ).rejects.toThrow(/not a loopback host/);
    expect(wrongHostDb.dropDatabase).not.toHaveBeenCalled();

    // 7c. Mismatched loopback MongoDB host (localhost vs 127.0.0.1)
    const mismatchedHostDb = createMockDb({ hosts: ['localhost:27018'] });
    await expect(
      cleanupBenchmarkData({ db: mismatchedHostDb, redis: goodRedis, env: validEnv })
    ).rejects.toThrow(/does not match validated BENCHMARK_MONGO_URI/);
    expect(mismatchedHostDb.dropDatabase).not.toHaveBeenCalled();

    // 7d. Redis connection using DB 0
    const goodDb = createMockDb();
    const db0Redis = createMockRedis({ db: 0 });
    await expect(
      cleanupBenchmarkData({ db: goodDb, redis: db0Redis, env: validEnv })
    ).rejects.toThrow(/Connected Redis DB index must be 1/);
    expect(goodDb.dropDatabase).not.toHaveBeenCalled();
    expect(db0Redis.scan).not.toHaveBeenCalled();
    expect(db0Redis.del).not.toHaveBeenCalled();

    // 7e. Wrong Redis connection host
    const wrongHostRedis = createMockRedis({ host: 'redis.prod.internal' });
    await expect(
      cleanupBenchmarkData({ db: goodDb, redis: wrongHostRedis, env: validEnv })
    ).rejects.toThrow(/Connected Redis host/);
    expect(goodDb.dropDatabase).not.toHaveBeenCalled();
    expect(wrongHostRedis.del).not.toHaveBeenCalled();
    // 7f. Correct MongoDB hostname but incorrect port (127.0.0.1:27017 vs 127.0.0.1:27018)
    const wrongPortDb = createMockDb({ hosts: ['127.0.0.1:27017'] });
    await expect(
      cleanupBenchmarkData({ db: wrongPortDb, redis: goodRedis, env: validEnv })
    ).rejects.toThrow(/does not match validated BENCHMARK_MONGO_URI endpoint/);
    expect(wrongPortDb.dropDatabase).not.toHaveBeenCalled();
    expect(goodRedis.scan).not.toHaveBeenCalled();
    expect(goodRedis.del).not.toHaveBeenCalled();

    // 7g. Unexpected additional topology member is rejected
    const extraMemberDb = createMockDb({ hosts: ['127.0.0.1:27018', '127.0.0.1:27020'] });
    await expect(
      cleanupBenchmarkData({ db: extraMemberDb, redis: goodRedis, env: validEnv })
    ).rejects.toThrow(/127\.0\.0\.1:27020/);
    expect(extraMemberDb.dropDatabase).not.toHaveBeenCalled();
  });

  it('8. permits targeted cleanup when both env URLs and connected handles match valid benchmark targets', async () => {
    const db = createMockDb();
    const redis = createMockRedis();

    const res = await cleanupBenchmarkData({ db, redis, env: validEnv });

    expect(db.dropDatabase).toHaveBeenCalledTimes(1);
    expect(redis.scan).toHaveBeenCalled();
    expect(redis.del).toHaveBeenCalled();
    expect(redis.flushdb).not.toHaveBeenCalled();
    expect(res.deletedKeys).toBeGreaterThan(0);
  });

  it('9. handles MongoDB default port (27017), IPv6 loopback, and multi-host replica sets accurately', async () => {
    // Default port 27017 when omitted from URI
    const defaultPortEnv = {
      ...validEnv,
      BENCHMARK_MONGO_URI: 'mongodb://127.0.0.1/tomato_live_benchmark',
    };
    const db27017 = createMockDb({ hosts: ['127.0.0.1:27017'] });
    const db27018 = createMockDb({ hosts: ['127.0.0.1:27018'] });
    const redis = createMockRedis();

    await expect(
      cleanupBenchmarkData({ db: db27018, redis, env: defaultPortEnv })
    ).rejects.toThrow(/does not match validated BENCHMARK_MONGO_URI endpoint/);
    expect(db27018.dropDatabase).not.toHaveBeenCalled();

    await cleanupBenchmarkData({ db: db27017, redis, env: defaultPortEnv });
    expect(db27017.dropDatabase).toHaveBeenCalledTimes(1);

    // Multi-host replica set
    const rsEnv = {
      ...validEnv,
      BENCHMARK_MONGO_URI: 'mongodb://127.0.0.1:27018,127.0.0.1:27019/tomato_live_benchmark?replicaSet=rs0',
    };
    const rsDb = createMockDb({ hosts: ['127.0.0.1:27018', '127.0.0.1:27019'] });
    await cleanupBenchmarkData({ db: rsDb, redis, env: rsEnv });
    expect(rsDb.dropDatabase).toHaveBeenCalledTimes(1);

    // IPv6 loopback with explicit port
    const ipv6Env = {
      ...validEnv,
      BENCHMARK_MONGO_URI: 'mongodb://[::1]:27018/tomato_live_benchmark',
    };
    const ipv6Db = createMockDb({ hosts: ['[::1]:27018'] });
    await cleanupBenchmarkData({ db: ipv6Db, redis, env: ipv6Env });
    expect(ipv6Db.dropDatabase).toHaveBeenCalledTimes(1);
  });
});
