import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';

const runId = Date.now();
const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), `djq-load-${runId}-`));
const dbPath = path.join(tempDir, 'queue.sqlite');
const apiPort = Number.parseInt(process.env.DEMO_API_PORT ?? '0', 10) || (3400 + Math.floor(Math.random() * 400));
const apiUrl = `http://127.0.0.1:${apiPort}`;

const totalJobs = Number.parseInt(process.env.LOAD_TOTAL_JOBS ?? '40', 10);
const flakyCount = Number.parseInt(process.env.LOAD_FLAKY_COUNT ?? '6', 10);
const permanentFailCount = Number.parseInt(process.env.LOAD_FAIL_COUNT ?? '2', 10);
const workerCount = Number.parseInt(process.env.LOAD_WORKERS ?? '3', 10);

const baseEnv = {
  ...process.env,
  STORE_DRIVER: 'sqlite',
  SQLITE_PATH: dbPath,
  API_HOST: '127.0.0.1',
  API_PORT: String(apiPort),
  WORKER_CONCURRENCY: '2',
  WORKER_POLL_INTERVAL_MS: '50',
  LEASE_DURATION_MS: '3000',
  DEFAULT_BACKOFF_BASE_MS: '100',
  DEFAULT_BACKOFF_MAX_MS: '800',
  DEFAULT_MAX_ATTEMPTS: '3',
  LOG_LEVEL: 'error',
};

const children = [];

function startProcess(scriptRel, extraEnv = {}) {
  const child = spawn(process.execPath, ['--disable-warning=ExperimentalWarning', path.resolve(scriptRel)], {
    env: { ...baseEnv, ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  children.push(child);
  return child;
}

async function waitForHealth() {
  for (let i = 0; i < 60; i += 1) {
    try {
      const res = await fetch(`${apiUrl}/health`);
      if (res.ok) return;
    } catch {
      // retry
    }
    await delay(100);
  }
  throw new Error(`API server at ${apiUrl} did not become healthy in time.`);
}

async function submitJob(body, idempotencyKey) {
  const res = await fetch(`${apiUrl}/jobs`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      ...(idempotencyKey ? { 'idempotency-key': idempotencyKey } : {}),
    },
    body: JSON.stringify(body),
  });
  const json = await res.json();
  if (!res.ok) throw new Error(`Submit failed (${res.status}): ${JSON.stringify(json)}`);
  return json.data;
}

async function cleanup() {
  for (const c of children) {
    if (c.exitCode === null && c.signalCode === null) c.kill('SIGTERM');
  }
  await Promise.race([
    Promise.all(
      children.map((c) => new Promise((r) => (c.exitCode !== null || c.signalCode !== null ? r() : c.once('exit', r))))
    ),
    delay(2500),
  ]);
  for (const c of children) {
    if (c.exitCode === null && c.signalCode === null) c.kill('SIGKILL');
  }
  try {
    fs.rmSync(tempDir, { recursive: true, force: true });
  } catch {
    // ignore Windows file release lag
  }
}

try {
  startProcess('src/cli/api.js');
  await waitForHealth();
  for (let i = 1; i <= workerCount; i += 1) {
    startProcess('src/cli/worker.js', { WORKER_ID: `load-worker-${i}` });
  }

  const startedAt = Date.now();
  const submitted = [];
  const normalCount = Math.max(0, totalJobs - flakyCount - permanentFailCount);

  for (let i = 0; i < normalCount; i += 1) {
    const job = await submitJob(
      {
        type: i % 2 === 0 ? 'text.transform' : 'math.compute',
        payload:
          i % 2 === 0
            ? { text: `distributed job queue item ${i}`, operation: i % 4 === 0 ? 'slugify' : 'uppercase', delayMs: 25 }
            : { task: 'prime_count', limit: 2000, delayMs: 20 },
      },
      `load-normal-${runId}-${i}`
    );
    submitted.push(job.jobId);
  }

  for (let i = 0; i < flakyCount; i += 1) {
    const job = await submitJob(
      {
        type: 'flaky.simulated',
        payload: { label: `flaky-${i}`, failTimes: 1, delayMs: 20 },
        maxAttempts: 3,
        backoffBaseMs: 100,
      },
      `load-flaky-${runId}-${i}`
    );
    submitted.push(job.jobId);
  }

  for (let i = 0; i < permanentFailCount; i += 1) {
    const job = await submitJob(
      {
        type: 'always.fail',
        payload: { errorMessage: `Permanent error sample ${i}`, delayMs: 15 },
        maxAttempts: 2,
        backoffBaseMs: 80,
      },
      `load-fail-${runId}-${i}`
    );
    submitted.push(job.jobId);
  }

  // Wait until queue drains
  let metrics;
  while (true) {
    const res = await fetch(`${apiUrl}/metrics?windowSec=60`);
    metrics = (await res.json()).data;
    if (metrics.queue.depth === 0 && metrics.queue.total === submitted.length) {
      break;
    }
    if (Date.now() - startedAt > 30_000) {
      throw new Error(`Load demo timed out with queue depth=${metrics.queue.depth}`);
    }
    await delay(100);
  }

  const elapsedSec = Number(((Date.now() - startedAt) / 1000).toFixed(3));
  const observedThroughputPerMin = Number(((metrics.queue.completed / elapsedSec) * 60).toFixed(2));
  const dlqRes = await fetch(`${apiUrl}/dlq`);
  const dlqList = (await dlqRes.json()).data;

  const report = {
    experiment: 'load_and_metrics',
    storeDriver: 'sqlite',
    workerProcesses: workerCount,
    workerConcurrencyEach: 2,
    totalSubmitted: submitted.length,
    workloadBreakdown: { normalCount, flakyCount, permanentFailCount },
    elapsedSec,
    observedCompletedPerMinOverElapsed: observedThroughputPerMin,
    apiMetrics: {
      throughput: metrics.throughput,
      rates: metrics.rates,
      queue: metrics.queue,
      attempts: metrics.attempts,
      recovery: metrics.recovery,
      workers: {
        total: metrics.workers.total,
        active: metrics.workers.active,
        stale: metrics.workers.stale,
        stopped: metrics.workers.stopped,
        perWorker: metrics.workers.list.map((w) => ({
          workerId: w.workerId,
          status: w.status,
          healthy: w.healthy,
          jobsCompleted: w.jobsCompleted,
          jobsFailed: w.jobsFailed,
        })),
      },
    },
    dlqCount: dlqList.pagination.total,
  };

  console.log(JSON.stringify(report, null, 2));
} finally {
  await cleanup();
}
