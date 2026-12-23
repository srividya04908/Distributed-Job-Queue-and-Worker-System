import test from 'node:test';
import assert from 'node:assert/strict';
import { createTestHarness, waitUntil } from './helpers.js';
import { createWorker } from '../src/worker/worker.js';
import { computeBackoffMs } from '../src/utils/validation.js';

test('exponential backoff calculation respects base, attempt number, and cap', () => {
  assert.equal(computeBackoffMs(1, 100, 1000), 100);
  assert.equal(computeBackoffMs(2, 100, 1000), 200);
  assert.equal(computeBackoffMs(3, 100, 1000), 400);
  assert.equal(computeBackoffMs(4, 100, 1000), 800);
  assert.equal(computeBackoffMs(5, 100, 1000), 1000);
});

test('retry timing follows exponential backoff and succeeds once transient failures stop', async () => {
  const h = await createTestHarness({ workerPollIntervalMs: 25 });
  const worker = createWorker({
    store: h.store,
    handlers: h.handlers,
    config: h.config,
    logger: h.logger,
    workerId: 'retry-worker',
  });

  try {
    const submit = await h.request('POST', '/jobs', {
      body: {
        type: 'flaky.simulated',
        payload: { label: 'eventual-ok', failTimes: 2 },
        maxAttempts: 4,
        backoffBaseMs: 120,
        backoffMaxMs: 1000,
      },
    });
    const jobId = submit.body.data.jobId;

    await worker.start();
    const job = await waitUntil(async () => {
      const r = await h.request('GET', `/jobs/${jobId}`);
      return r.body.data.job.status === 'completed' ? r.body.data.job : null;
    }, { timeoutMs: 6000, label: 'flaky job completed after retries' });

    assert.equal(job.attempts, 3);
    assert.equal(job.result.status, 'succeeded');
    assert.equal(job.attemptHistory.length, 3);
    assert.equal(job.attemptHistory[0].status, 'failed');
    assert.equal(job.attemptHistory[1].status, 'failed');
    assert.equal(job.attemptHistory[2].status, 'completed');

    // Verify backoff spacing: gap between attempt 1 end and attempt 2 start >= ~100ms,
    // and gap between attempt 2 end and attempt 3 start >= ~200ms (2x base=240ms)
    const gap1 = new Date(job.attemptHistory[1].startedAt).getTime() - new Date(job.attemptHistory[0].endedAt).getTime();
    const gap2 = new Date(job.attemptHistory[2].startedAt).getTime() - new Date(job.attemptHistory[1].endedAt).getTime();
    assert.ok(gap1 >= 90, `Expected first retry backoff >= 90ms, got ${gap1}ms`);
    assert.ok(gap2 >= 180, `Expected second retry backoff >= 180ms, got ${gap2}ms`);
    assert.ok(gap2 > gap1, `Expected exponential backoff gap2 (${gap2}ms) > gap1 (${gap1}ms)`);

    const metrics = (await h.request('GET', '/metrics')).body.data;
    assert.equal(metrics.rates.denominators.failedAttempts, 2);
    assert.equal(metrics.rates.denominators.completedAttempts, 1);
    assert.equal(metrics.rates.failureRate, Number((2 / 3).toFixed(4)));
    assert.equal(metrics.rates.retryRate, Number((2 / 3).toFixed(4)));
  } finally {
    await worker.stop();
    await h.teardown();
  }
});

test('exhausted jobs move to DLQ, can be inspected, and can be retried back into the queue', async () => {
  const h = await createTestHarness({ workerPollIntervalMs: 25 });
  const worker = createWorker({
    store: h.store,
    handlers: h.handlers,
    config: h.config,
    logger: h.logger,
    workerId: 'dlq-worker',
  });

  try {
    const submit = await h.request('POST', '/jobs', {
      body: {
        type: 'always.fail',
        payload: { errorMessage: 'downstream 503' },
        maxAttempts: 2,
        backoffBaseMs: 60,
        backoffMaxMs: 500,
      },
    });
    const jobId = submit.body.data.jobId;

    await worker.start();
    await waitUntil(async () => {
      const r = await h.request('GET', `/jobs/${jobId}`);
      return r.body.data.job.status === 'dead_letter';
    }, { timeoutMs: 6000, label: 'job moved to DLQ' });

    // Inspect via /dlq and /dlq/:id
    const dlqList = await h.request('GET', '/dlq');
    assert.equal(dlqList.status, 200);
    assert.equal(dlqList.body.data.pagination.total, 1);
    assert.equal(dlqList.body.data.items[0].id, jobId);

    const dlqDetail = await h.request('GET', `/dlq/${jobId}`);
    assert.equal(dlqDetail.status, 200);
    assert.equal(dlqDetail.body.data.job.dlqReason, 'max_attempts_exceeded');
    assert.equal(dlqDetail.body.data.job.attempts, 2);

    // Retry from DLQ
    const retryRes = await h.request('POST', `/dlq/${jobId}/retry`, {
      body: { resetAttempts: true, maxAttempts: 1 },
    });
    assert.equal(retryRes.status, 200);
    assert.equal(retryRes.body.data.job.status, 'pending');
    assert.equal(retryRes.body.data.job.dlqRetryCount, 1);

    // Cannot retry a job that is not in dead_letter (deterministic check on a fresh pending job)
    const pendingSubmit = await h.request('POST', '/jobs', {
      body: { type: 'text.transform', payload: { text: 'delayed' }, delayMs: 60_000 },
    });
    const badRetry = await h.request('POST', `/dlq/${pendingSubmit.body.data.jobId}/retry`);
    assert.equal(badRetry.status, 409);
    assert.equal(badRetry.body.error.code, 'INVALID_JOB_STATE');

    // Wait for it to fail again and re-enter DLQ
    await waitUntil(async () => {
      const r = await h.request('GET', `/jobs/${jobId}`);
      return r.body.data.job.status === 'dead_letter';
    }, { timeoutMs: 6000, label: 're-tried DLQ job returned to DLQ' });

    const finalJob = (await h.request('GET', `/jobs/${jobId}`)).body.data.job;
    assert.equal(finalJob.dlqRetryCount, 1);
    assert.equal(finalJob.attempts, 1);
    assert.equal(finalJob.attemptHistory.length, 3);
  } finally {
    await worker.stop();
    await h.teardown();
  }
});
