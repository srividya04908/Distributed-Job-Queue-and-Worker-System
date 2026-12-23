import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { createTestHarness, waitUntil } from './helpers.js';
import { createWorker } from '../src/worker/worker.js';

test('concurrent claimNextJob calls never grant simultaneous duplicate claims', async () => {
  const h = await createTestHarness();
  try {
    const total = 18;
    const createdIds = new Set();
    for (let i = 0; i < total; i += 1) {
      const r = await h.request('POST', '/jobs', {
        body: { type: 'text.transform', payload: { text: `item-${i}`, operation: 'slugify' } },
      });
      createdIds.add(r.body.data.jobId);
    }

    // Fire 30 concurrent claim attempts from distinct workers
    const claims = await Promise.all(
      Array.from({ length: 30 }, (_, idx) => h.store.claimNextJob(`racer-${idx}`, 5000))
    );
    const claimedJobs = claims.filter((c) => c.claimed !== null).map((c) => c.claimed.job.id);

    assert.equal(claimedJobs.length, total);
    assert.equal(new Set(claimedJobs).size, total, 'Every job must be claimed at most once concurrently');
    for (const id of claimedJobs) {
      assert.ok(createdIds.has(id));
    }
  } finally {
    await h.teardown();
  }
});

test('multiple OS worker processes process jobs concurrently without duplicate active claims and return results', async () => {
  const h = await createTestHarness({ workerPollIntervalMs: 30, leaseDurationMs: 4000 });
  const workers = [];
  try {
    const jobIds = [];
    for (let i = 0; i < 16; i += 1) {
      const r = await h.request('POST', '/jobs', {
        body: {
          type: 'text.transform',
          payload: { text: `Hello World ${i}`, operation: 'slugify', delayMs: 40 },
        },
      });
      jobIds.push(r.body.data.jobId);
    }

    // Spawn 3 real separate OS worker processes sharing the SQLite WAL file
    for (let i = 1; i <= 3; i += 1) {
      const proc = spawn(
        process.execPath,
        ['--disable-warning=ExperimentalWarning', path.resolve('src/cli/worker.js')],
        {
          env: {
            ...process.env,
            STORE_DRIVER: 'sqlite',
            SQLITE_PATH: h.temp.dbPath,
            WORKER_ID: `mp-worker-${i}`,
            WORKER_CONCURRENCY: '2',
            WORKER_POLL_INTERVAL_MS: '30',
            LEASE_DURATION_MS: '4000',
            LOG_LEVEL: 'error',
          },
          stdio: 'pipe',
        }
      );
      workers.push(proc);
    }

    await waitUntil(async () => {
      const m = await h.request('GET', '/metrics');
      return m.body.data.queue.completed === jobIds.length;
    }, { timeoutMs: 12_000, label: 'all 16 jobs completed by 3 worker processes' });

    const seenWorkers = new Set();
    for (let i = 0; i < jobIds.length; i += 1) {
      const detail = await h.request('GET', `/jobs/${jobIds[i]}`);
      const job = detail.body.data.job;
      assert.equal(job.status, 'completed');
      assert.equal(job.attempts, 1, `Expected 1 attempt for job ${job.id}`);
      assert.equal(job.result.output, `hello-world-${i}`);
      assert.equal(job.attemptHistory.length, 1);
      seenWorkers.add(job.attemptHistory[0].workerId);
    }

    // Confirm multiple workers genuinely participated
    assert.ok(seenWorkers.size >= 2, `Expected >=2 distinct workers, got ${[...seenWorkers].join(', ')}`);
  } finally {
    for (const p of workers) {
      if (p.exitCode === null) p.kill('SIGTERM');
    }
    await Promise.all(workers.map((p) => new Promise((r) => (p.exitCode !== null ? r() : p.once('exit', r)))));
    await h.teardown();
  }
});

test('in-process worker completes jobs and exposes accurate throughput and rate metrics', async () => {
  const h = await createTestHarness();
  const worker = createWorker({
    store: h.store,
    handlers: h.handlers,
    config: h.config,
    logger: h.logger,
    workerId: 'metrics-worker-1',
  });

  try {
    await worker.start();
    for (let i = 0; i < 4; i += 1) {
      await h.request('POST', '/jobs', {
        body: { type: 'math.compute', payload: { task: 'sum_squares', n: 10 } },
      });
    }
    await waitUntil(async () => {
      const m = await h.request('GET', '/metrics?windowSec=60');
      return m.body.data.queue.completed === 4;
    }, { label: '4 math jobs completed' });

    const metricsRes = await h.request('GET', '/metrics?windowSec=60');
    assert.equal(metricsRes.status, 200);
    const m = metricsRes.body.data;
    assert.equal(m.throughput.windowSec, 60);
    assert.equal(m.throughput.jobsCompletedInWindow, 4);
    assert.equal(m.throughput.jobsCompletedPerMinute, 4);
    assert.equal(m.rates.failureRate, 0);
    assert.equal(m.rates.retryRate, 0);
    assert.ok(m.rates.formulas.failureRate);
    assert.ok(m.rates.formulas.retryRate);
    assert.equal(m.workers.active, 1);
  } finally {
    await worker.stop();
    await h.teardown();
  }
});
