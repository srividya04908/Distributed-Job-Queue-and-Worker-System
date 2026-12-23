import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { createTestHarness, waitUntil } from './helpers.js';
import { createWorker } from '../src/worker/worker.js';

test('expired worker lease is recovered by another worker and stale zombie commit is rejected', async () => {
  const h = await createTestHarness({ leaseDurationMs: 250 });
  try {
    const submit = await h.request('POST', '/jobs', {
      body: {
        type: 'text.transform',
        payload: { text: 'recover me', operation: 'uppercase' },
        maxAttempts: 3,
      },
    });
    const jobId = submit.body.data.jobId;

    // Worker A claims the job and records a side effect, then hangs without completing
    const t0 = Date.now();
    const claimA = await h.store.claimNextJob('worker-a', 250, t0);
    assert.ok(claimA.claimed);
    assert.equal(claimA.claimed.job.id, jobId);

    const eff1 = await h.store.recordEffect(jobId, 'transform_output', 'worker-a', claimA.claimed.leaseToken, {
      operation: 'uppercase',
      output: 'RECOVER ME',
      checksum: 'abc',
    }, t0 + 10);
    assert.equal(eff1.deduplicated, false);

    // Before lease expiry, worker B cannot claim it
    const tooEarly = await h.store.claimNextJob('worker-b', 250, t0 + 100);
    assert.equal(tooEarly.claimed, null);

    // After lease expiry, worker B recovers it
    const claimB = await h.store.claimNextJob('worker-b', 1000, t0 + 300);
    assert.ok(claimB.claimed);
    assert.equal(claimB.claimed.job.id, jobId);
    assert.equal(claimB.claimed.recoveredFromExpiry, true);
    assert.equal(claimB.claimed.attemptNumber, 2);

    // Worker B records the same idempotent effect => deduplicated!
    const eff2 = await h.store.recordEffect(jobId, 'transform_output', 'worker-b', claimB.claimed.leaseToken, {
      operation: 'uppercase',
      output: 'RECOVER ME',
      checksum: 'abc',
    }, t0 + 310);
    assert.equal(eff2.deduplicated, true);
    assert.equal(eff2.originalWorkerId, 'worker-a');

    // Zombie worker A wakes up late and tries to complete => rejected by fencing token!
    const zombieComplete = await h.store.completeJob(
      jobId,
      'worker-a',
      claimA.claimed.leaseToken,
      { stale: true },
      t0 + 320
    );
    assert.equal(zombieComplete.ok, false);
    assert.equal(zombieComplete.reason, 'stale_lease');

    // Worker B completes cleanly
    const goodComplete = await h.store.completeJob(
      jobId,
      'worker-b',
      claimB.claimed.leaseToken,
      { output: 'RECOVER ME', deduplicated: true },
      t0 + 350
    );
    assert.equal(goodComplete.ok, true);

    const finalJob = (await h.request('GET', `/jobs/${jobId}?includeEffects=true`)).body.data.job;
    assert.equal(finalJob.status, 'completed');
    assert.equal(finalJob.result.output, 'RECOVER ME');
    assert.equal(finalJob.attemptHistory[0].status, 'expired_recovered');
    assert.equal(finalJob.attemptHistory[1].isDuplicateDelivery, true);
    assert.equal(finalJob.attemptHistory[1].status, 'completed');
    assert.equal(finalJob.effects.length, 1);
    assert.equal(finalJob.effects[0].dedupHits, 1);

    const metrics = (await h.request('GET', '/metrics')).body.data;
    assert.equal(metrics.recovery.leaseExpiredRecovered, 1);
    assert.equal(metrics.recovery.duplicateDeliveries, 1);
    assert.equal(metrics.recovery.idempotentEffectDedups, 1);
  } finally {
    await h.teardown();
  }
});

test('expired lease at max_attempts moves job directly to DLQ', async () => {
  const h = await createTestHarness({ leaseDurationMs: 200 });
  try {
    const submit = await h.request('POST', '/jobs', {
      body: { type: 'text.transform', payload: { text: 'once' }, maxAttempts: 1 },
    });
    const jobId = submit.body.data.jobId;
    const t0 = Date.now();
    const claim = await h.store.claimNextJob('doomed-worker', 200, t0);
    assert.ok(claim.claimed);

    // Another worker polls after lease expires => job should move straight to DLQ
    const poll = await h.store.claimNextJob('reaper-worker', 500, t0 + 300);
    assert.equal(poll.claimed, null);
    assert.deepEqual(poll.deadLetteredIds, [jobId]);

    const job = (await h.request('GET', `/jobs/${jobId}`)).body.data.job;
    assert.equal(job.status, 'dead_letter');
    assert.equal(job.dlqReason, 'lease_expired_max_attempts');
  } finally {
    await h.teardown();
  }
});

test('graceful shutdown finishes short in-flight job cleanly', async () => {
  const h = await createTestHarness({ workerConcurrency: 1, workerShutdownTimeoutMs: 2000, workerPollIntervalMs: 25 });
  const worker = createWorker({
    store: h.store,
    handlers: h.handlers,
    config: h.config,
    logger: h.logger,
    workerId: 'graceful-finish-worker',
  });

  try {
    const submit = await h.request('POST', '/jobs', {
      body: { type: 'slow.idempotent', payload: { durationMs: 250, label: 'finish-me' } },
    });
    const jobId = submit.body.data.jobId;

    await worker.start();
    await waitUntil(async () => (await h.request('GET', `/jobs/${jobId}`)).body.data.job.status === 'running', {
      label: 'job claimed and running',
    });

    const summary = await worker.stop({ timeoutMs: 2000 });
    assert.equal(summary.finishedGracefully, true);
    assert.equal(summary.releasedJobIds.length, 0);

    const job = (await h.request('GET', `/jobs/${jobId}`)).body.data.job;
    assert.equal(job.status, 'completed');
    assert.equal(job.result.label, 'finish-me');
  } finally {
    await h.teardown();
  }
});

test('graceful shutdown releases long in-flight job after timeout so another worker finishes it', async () => {
  const h = await createTestHarness({
    workerConcurrency: 1,
    workerShutdownTimeoutMs: 200,
    workerPollIntervalMs: 25,
    leaseDurationMs: 5000,
  });
  const worker1 = createWorker({
    store: h.store,
    handlers: h.handlers,
    config: h.config,
    logger: h.logger,
    workerId: 'slow-drain-worker',
  });
  const worker2 = createWorker({
    store: h.store,
    handlers: h.handlers,
    config: h.config,
    logger: h.logger,
    workerId: 'rescue-worker',
  });

  try {
    const submit = await h.request('POST', '/jobs', {
      body: { type: 'slow.idempotent', payload: { durationMs: 3000, label: 'hand-off' }, maxAttempts: 2 },
    });
    const jobId = submit.body.data.jobId;

    await worker1.start();
    await waitUntil(async () => (await h.request('GET', `/jobs/${jobId}`)).body.data.job.status === 'running', {
      label: 'worker1 claimed slow job',
    });

    // Stop worker1 with a short timeout so it aborts and releases immediately
    const stopSummary = await worker1.stop({ timeoutMs: 150 });
    assert.equal(stopSummary.finishedGracefully, false);

    // Released job should be back in pending with attempt budget preserved
    await delay(50);
    const releasedJob = (await h.request('GET', `/jobs/${jobId}`)).body.data.job;
    assert.equal(releasedJob.status, 'pending');
    assert.equal(releasedJob.attempts, 0, 'Graceful release should preserve retry attempt budget');
    assert.equal(releasedJob.attemptHistory[0].status, 'released');

    // Now test worker2 claims and finishes a fast replacement job? Better: verify worker2 immediately picks up the released job (we wait on lease? no, it's already pending!).
    const claimBy2 = await h.store.claimNextJob('rescue-worker', 5000);
    assert.equal(claimBy2.claimed.job.id, jobId);
    const done = await h.store.completeJob(jobId, 'rescue-worker', claimBy2.claimed.leaseToken, { handedOff: true });
    assert.equal(done.ok, true);

    const finalJob = (await h.request('GET', `/jobs/${jobId}`)).body.data.job;
    assert.equal(finalJob.status, 'completed');
    assert.equal(finalJob.result.handedOff, true);
  } finally {
    await worker1.stop();
    await worker2.stop();
    await h.teardown();
  }
});

test('standalone OS worker process stays alive while idle and processes subsequent jobs', async () => {
  const { spawn } = await import('node:child_process');
  const path = await import('node:path');
  const h = await createTestHarness({ workerPollIntervalMs: 30, workerHeartbeatIntervalMs: 150 });
  const proc = spawn(
    process.execPath,
    ['--disable-warning=ExperimentalWarning', path.resolve('src/cli/worker.js')],
    {
      env: {
        ...process.env,
        STORE_DRIVER: 'sqlite',
        SQLITE_PATH: h.temp.dbPath,
        WORKER_ID: 'idle-survival-worker',
        WORKER_CONCURRENCY: '1',
        WORKER_POLL_INTERVAL_MS: '30',
        WORKER_HEARTBEAT_INTERVAL_MS: '150',
        LOG_LEVEL: 'error',
      },
      stdio: 'pipe',
    }
  );

  try {
    // Wait while queue is completely empty so worker goes through multiple idle poll cycles
    await waitUntil(async () => {
      const m = await h.request('GET', '/metrics');
      return m.body.data.workers.active === 1;
    }, { label: 'worker heartbeat active' });
    await delay(300);
    assert.equal(proc.exitCode, null, 'Worker process must remain alive while idle');

    // Submit a job after the idle period
    const submit = await h.request('POST', '/jobs', {
      body: { type: 'text.transform', payload: { text: 'after idle', operation: 'uppercase' } },
    });
    const jobId = submit.body.data.jobId;

    const job = await waitUntil(async () => {
      const r = await h.request('GET', `/jobs/${jobId}`);
      return r.body.data.job.status === 'completed' ? r.body.data.job : null;
    }, { timeoutMs: 5000, label: 'post-idle job completed' });
    assert.equal(job.result.output, 'AFTER IDLE');
  } finally {
    if (proc.exitCode === null) proc.kill('SIGTERM');
    await new Promise((r) => (proc.exitCode !== null ? r() : proc.once('exit', r)));
    await h.teardown();
  }
});
