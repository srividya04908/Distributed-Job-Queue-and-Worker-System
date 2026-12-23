import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';

const runId = Date.now();
const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), `djq-kill-${runId}-`));
const dbPath = path.join(tempDir, 'queue.sqlite');
const apiPort = 3900 + Math.floor(Math.random() * 400);
const apiUrl = `http://127.0.0.1:${apiPort}`;

const leaseDurationMs = 1200;
const baseEnv = {
  ...process.env,
  STORE_DRIVER: 'sqlite',
  SQLITE_PATH: dbPath,
  API_HOST: '127.0.0.1',
  API_PORT: String(apiPort),
  WORKER_CONCURRENCY: '2',
  WORKER_POLL_INTERVAL_MS: '50',
  WORKER_HEARTBEAT_INTERVAL_MS: '250',
  WORKER_STALE_AFTER_MS: '1000',
  LEASE_DURATION_MS: String(leaseDurationMs),
  DEFAULT_MAX_ATTEMPTS: '4',
  DEFAULT_BACKOFF_BASE_MS: '100',
  LOG_LEVEL: process.env.DEMO_LOG_LEVEL ?? 'error',
};

const children = new Map();
const childLogs = new Map();

function startProcess(name, scriptRel, extraEnv = {}) {
  const child = spawn(process.execPath, ['--disable-warning=ExperimentalWarning', path.resolve(scriptRel)], {
    env: { ...baseEnv, ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let logs = '';
  child.stdout?.on('data', (d) => { logs += d.toString(); });
  child.stderr?.on('data', (d) => { logs += d.toString(); });
  childLogs.set(name, () => logs.slice(-800));
  children.set(name, child);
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
  throw new Error('API server failed to start');
}

async function submitJob(type, payload, idempotencyKey) {
  const res = await fetch(`${apiUrl}/jobs`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': idempotencyKey },
    body: JSON.stringify({ type, payload, maxAttempts: 4 }),
  });
  const json = await res.json();
  if (!res.ok) throw new Error(`Submit failed: ${JSON.stringify(json)}`);
  return json.data.jobId;
}

async function fetchJson(endpoint) {
  const res = await fetch(`${apiUrl}${endpoint}`);
  return (await res.json()).data;
}

async function cleanup() {
  for (const c of children.values()) {
    if (c.exitCode === null && c.signalCode === null) c.kill('SIGTERM');
  }
  await Promise.race([
    Promise.all(
      [...children.values()].map(
        (c) => new Promise((r) => (c.exitCode !== null || c.signalCode !== null ? r() : c.once('exit', r)))
      )
    ),
    delay(2500),
  ]);
  for (const c of children.values()) {
    if (c.exitCode === null && c.signalCode === null) c.kill('SIGKILL');
  }
  try {
    fs.rmSync(tempDir, { recursive: true, force: true });
  } catch {
    // ignore Windows file lock lag
  }
}

try {
  startProcess('api', 'src/cli/api.js');
  await waitForHealth();

  // Start ONLY worker-victim first (with lease renewal disabled to reliably simulate a hard stall/crash mid-job)
  const victim = startProcess('worker-victim', 'src/cli/worker.js', {
    WORKER_ID: 'worker-victim',
    WORKER_CONCURRENCY: '2',
    DISABLE_LEASE_RENEWAL: 'true',
  });

  // Phase 1: Submit 4 fast jobs and wait for worker-victim to complete them
  const fastJobIds = [];
  for (let i = 0; i < 4; i += 1) {
    fastJobIds.push(
      await submitJob(
        'text.transform',
        { text: `pre-crash job ${i}`, operation: 'uppercase' },
        `kill-fast-${runId}-${i}`
      )
    );
  }

  for (let i = 0; i < 100; i += 1) {
    const m = await fetchJson('/metrics');
    if (m.queue.completed === 4) break;
    await delay(50);
  }

  // Phase 2: Submit 2 slow idempotent jobs (recordBeforeSleep: true so we prove safe duplicate-effect handling)
  const slowJobIds = [];
  for (let i = 0; i < 2; i += 1) {
    slowJobIds.push(
      await submitJob(
        'slow.idempotent',
        {
          label: `victim-inflight-${i}`,
          effectKey: `kill_effect_${i}`,
          durationMs: 2500,
          recordBeforeSleep: true,
          ignoreAbort: true,
        },
        `kill-slow-${runId}-${i}`
      )
    );
  }

  // Wait until worker-victim has claimed BOTH slow jobs and is actively running them
  let preStopSnapshot = null;
  let lastMetrics = null;
  for (let i = 0; i < 120; i += 1) {
    lastMetrics = await fetchJson('/metrics');
    if (lastMetrics.queue.running === 2) {
      preStopSnapshot = lastMetrics;
      break;
    }
    await delay(40);
  }
  if (!preStopSnapshot) {
    throw new Error(
      `worker-victim did not claim both slow jobs in time. lastQueue=${JSON.stringify(lastMetrics?.queue)} victimLogs=${childLogs.get('worker-victim')?.()} apiLogs=${childLogs.get('api')?.()}`
    );
  }

  // Give the victim 150ms to execute recordBeforeSleep before crashing it
  await delay(150);
  const killTimestamp = new Date().toISOString();
  victim.kill('SIGKILL');
  await new Promise((resolve) => (victim.exitCode !== null ? resolve() : victim.once('exit', resolve)));

  // Record exact state immediately after SIGKILL
  const afterKillMetrics = await fetchJson('/metrics');

  // Phase 3: Start surviving worker-survivor to recover expired leases after leaseDurationMs
  startProcess('worker-survivor', 'src/cli/worker.js', {
    WORKER_ID: 'worker-survivor',
    WORKER_CONCURRENCY: '2',
  });

  // Wait for all 6 jobs to reach terminal state
  const waitStart = Date.now();
  let finalMetrics = null;
  while (Date.now() - waitStart < 15_000) {
    const m = await fetchJson('/metrics');
    if (m.queue.depth === 0 && m.queue.total === 6) {
      finalMetrics = m;
      break;
    }
    await delay(100);
  }
  if (!finalMetrics) {
    throw new Error('Jobs did not finish after worker recovery.');
  }

  const recoveryWaitMs = Date.now() - waitStart;

  // Inspect detailed attempt history & idempotent effects for the recovered jobs
  const recoveredJobDetails = [];
  for (const id of slowJobIds) {
    const { job } = await fetchJson(`/jobs/${id}?includeAttempts=true&includeEffects=true`);
    recoveredJobDetails.push({
      id: job.id,
      status: job.status,
      attempts: job.attempts,
      result: job.result,
      attemptHistory: job.attemptHistory.map((a) => ({
        attemptNumber: a.attemptNumber,
        workerId: a.workerId,
        status: a.status,
        isDuplicateDelivery: a.isDuplicateDelivery,
        error: a.error,
      })),
      effects: job.effects,
    });
  }

  const report = {
    experiment: 'deliberate_worker_stop_sigkill',
    leaseDurationMs,
    killSignal: 'SIGKILL',
    killedWorkerId: 'worker-victim',
    killTimestamp,
    completedBeforeStop: afterKillMetrics.queue.completed,
    inFlightWhenKilled: afterKillMetrics.queue.running,
    recoveryWaitMs,
    finalQueueCounts: finalMetrics.queue.byStatus,
    recoveryCounters: finalMetrics.recovery,
    attemptStatusCounts: finalMetrics.attempts,
    workers: finalMetrics.workers.list.map((w) => ({
      workerId: w.workerId,
      status: w.status,
      healthy: w.healthy,
      jobsCompleted: w.jobsCompleted,
      jobsFailed: w.jobsFailed,
    })),
    recoveredJobs: recoveredJobDetails,
  };

  console.log(JSON.stringify(report, null, 2));
} finally {
  await cleanup();
}
