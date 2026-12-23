import fs from 'node:fs';
import path from 'node:path';

const projectRoot = process.cwd();

function parseIntEnv(name, fallback, { min = 0, max = Number.MAX_SAFE_INTEGER } = {}) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed < min || parsed > max) {
    throw new Error(`Invalid integer for ${name}: "${raw}" (expected ${min}..${max})`);
  }
  return parsed;
}

export function loadConfig(overrides = {}) {
  const driver = (overrides.storeDriver ?? process.env.STORE_DRIVER ?? 'sqlite').toLowerCase();
  if (driver !== 'sqlite' && driver !== 'postgres') {
    throw new Error(`Unsupported STORE_DRIVER "${driver}". Use "sqlite" or "postgres".`);
  }

  const sqlitePathRaw = overrides.sqlitePath ?? process.env.SQLITE_PATH ?? path.join(projectRoot, 'data', 'queue.sqlite');
  const sqlitePath = sqlitePathRaw === ':memory:' ? ':memory:' : path.resolve(sqlitePathRaw);

  const leaseDurationMs = overrides.leaseDurationMs ?? parseIntEnv('LEASE_DURATION_MS', 5000, { min: 200, max: 600_000 });
  const defaultHeartbeat = Math.max(100, Math.floor(leaseDurationMs / 3));

  const rawPort = overrides.apiPort ?? (process.env.PORT ? Number.parseInt(process.env.PORT, 10) : parseIntEnv('API_PORT', 3000, { min: 0, max: 65535 }));
  if (!Number.isInteger(rawPort) || rawPort < 0 || rawPort > 65535) {
    throw new Error(`Invalid API port: "${rawPort}" (expected 0..65535)`);
  }

  const defaultHost = process.env.PORT || process.env.RENDER ? '0.0.0.0' : '127.0.0.1';
  const databaseSsl = overrides.databaseSsl ?? (
    process.env.DATABASE_SSL === 'true' ||
    process.env.PGSSLMODE === 'require'
  );
  const runEmbeddedWorkers = overrides.runEmbeddedWorkers ?? process.env.RUN_EMBEDDED_WORKERS === 'true';
  const embeddedWorkerCount = overrides.embeddedWorkerCount ?? parseIntEnv('EMBEDDED_WORKER_COUNT', 2, { min: 1, max: 8 });

  return {
    storeDriver: driver,
    sqlitePath,
    databaseUrl: overrides.databaseUrl ?? process.env.DATABASE_URL ?? 'postgres://queue:queue@localhost:5432/jobqueue',
    databaseSsl,
    apiHost: overrides.apiHost ?? process.env.API_HOST ?? defaultHost,
    apiPort: rawPort,
    runEmbeddedWorkers,
    embeddedWorkerCount,
    workerConcurrency: overrides.workerConcurrency ?? parseIntEnv('WORKER_CONCURRENCY', 2, { min: 1, max: 64 }),
    workerPollIntervalMs: overrides.workerPollIntervalMs ?? parseIntEnv('WORKER_POLL_INTERVAL_MS', 150, { min: 20, max: 60_000 }),
    workerHeartbeatIntervalMs: overrides.workerHeartbeatIntervalMs ?? parseIntEnv('WORKER_HEARTBEAT_INTERVAL_MS', defaultHeartbeat, { min: 50, max: 300_000 }),
    workerStaleAfterMs: overrides.workerStaleAfterMs ?? parseIntEnv('WORKER_STALE_AFTER_MS', Math.max(3000, defaultHeartbeat * 4), { min: 500, max: 600_000 }),
    workerShutdownTimeoutMs: overrides.workerShutdownTimeoutMs ?? parseIntEnv('WORKER_SHUTDOWN_TIMEOUT_MS', 5000, { min: 100, max: 120_000 }),
    leaseDurationMs,
    defaultMaxAttempts: overrides.defaultMaxAttempts ?? parseIntEnv('DEFAULT_MAX_ATTEMPTS', 3, { min: 1, max: 50 }),
    defaultBackoffBaseMs: overrides.defaultBackoffBaseMs ?? parseIntEnv('DEFAULT_BACKOFF_BASE_MS', 300, { min: 20, max: 60_000 }),
    defaultBackoffMaxMs: overrides.defaultBackoffMaxMs ?? parseIntEnv('DEFAULT_BACKOFF_MAX_MS', 15_000, { min: 50, max: 300_000 }),
    metricsWindowSec: overrides.metricsWindowSec ?? parseIntEnv('METRICS_WINDOW_SEC', 60, { min: 5, max: 86_400 }),
    logLevel: (overrides.logLevel ?? process.env.LOG_LEVEL ?? 'info').toLowerCase(),
  };
}

export function ensureParentDir(filePath) {
  if (!filePath || filePath === ':memory:') return;
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
}
