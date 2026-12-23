import test from 'node:test';
import assert from 'node:assert/strict';
import { createTestHarness } from './helpers.js';
import { createStore } from '../src/storage/index.js';
import { createWorker } from '../src/worker/worker.js';
import { loadConfig } from '../src/config.js';
import { createApiServer } from '../src/api/server.js';

test('health endpoint reports durable store connectivity', async () => {
  const h = await createTestHarness();
  try {
    const res = await h.request('GET', '/health');
    assert.equal(res.status, 200);
    assert.equal(res.body.ok, true);
    assert.equal(res.body.data.status, 'ok');
    assert.equal(res.body.data.store.driver, 'sqlite');
    assert.equal(res.body.data.store.reachable, true);
  } finally {
    await h.teardown();
  }
});

test('ops dashboard static assets are served cleanly from API server', async () => {
  const h = await createTestHarness();
  try {
    const html = await fetch(`${h.url}/`);
    assert.equal(html.status, 200);
    assert.match(html.headers.get('content-type') ?? '', /text\/html/);
    assert.match(await html.text(), /QueueOps/);

    const css = await fetch(`${h.url}/styles.css`);
    assert.equal(css.status, 200);
    assert.match(css.headers.get('content-type') ?? '', /text\/css/);

    const js = await fetch(`${h.url}/app.js`);
    assert.equal(js.status, 200);
    assert.match(js.headers.get('content-type') ?? '', /javascript/);
  } finally {
    await h.teardown();
  }
});

test('job submission returns jobId and supports idempotency key via header and body', async () => {
  const h = await createTestHarness();
  try {
    const first = await h.request('POST', '/jobs', {
      headers: { 'Idempotency-Key': 'order-123' },
      body: { type: 'text.transform', payload: { text: 'hello', operation: 'uppercase' } },
    });
    assert.equal(first.status, 201);
    assert.equal(first.body.data.idempotentReplay, false);
    const jobId = first.body.data.jobId;
    assert.ok(jobId);

    // Repeat with same key in body and identical payload (different key ordering should still match canonical hash)
    const replay = await h.request('POST', '/jobs', {
      body: {
        idempotencyKey: 'order-123',
        type: 'text.transform',
        payload: { operation: 'uppercase', text: 'hello' },
      },
    });
    assert.equal(replay.status, 200);
    assert.equal(replay.body.data.idempotentReplay, true);
    assert.equal(replay.body.data.jobId, jobId);

    // Repeat with same key and different payload => 409 Conflict
    const conflict = await h.request('POST', '/jobs', {
      headers: { 'Idempotency-Key': 'order-123' },
      body: { type: 'text.transform', payload: { text: 'DIFFERENT', operation: 'uppercase' } },
    });
    assert.equal(conflict.status, 409);
    assert.equal(conflict.body.ok, false);
    assert.equal(conflict.body.error.code, 'IDEMPOTENCY_CONFLICT');
    assert.equal(conflict.body.error.details.existingJobId, jobId);

    // Verify only 1 job exists
    const list = await h.request('GET', '/jobs');
    assert.equal(list.body.data.pagination.total, 1);
  } finally {
    await h.teardown();
  }
});

test('invalid requests and unknown job IDs return structured 400/404 errors', async () => {
  const h = await createTestHarness();
  try {
    const unknownType = await h.request('POST', '/jobs', {
      body: { type: 'does.not.exist', payload: {} },
    });
    assert.equal(unknownType.status, 400);
    assert.equal(unknownType.body.error.code, 'VALIDATION_ERROR');

    const badPayload = await h.request('POST', '/jobs', {
      body: { type: 'text.transform', payload: 'not-an-object' },
    });
    assert.equal(badPayload.status, 400);
    assert.equal(badPayload.body.error.code, 'VALIDATION_ERROR');

    const badLimit = await h.request('GET', '/jobs?limit=999');
    assert.equal(badLimit.status, 400);
    assert.equal(badLimit.body.error.code, 'VALIDATION_ERROR');

    const badStatus = await h.request('GET', '/jobs?status=exploded');
    assert.equal(badStatus.status, 400);

    const missingJob = await h.request('GET', '/jobs/non-existent-id');
    assert.equal(missingJob.status, 404);
    assert.equal(missingJob.body.error.code, 'JOB_NOT_FOUND');

    const missingDlq = await h.request('POST', '/dlq/non-existent-id/retry');
    assert.equal(missingDlq.status, 404);
    assert.equal(missingDlq.body.error.code, 'JOB_NOT_FOUND');

    const conflictingKeys = await h.request('POST', '/jobs', {
      headers: { 'Idempotency-Key': 'key-a' },
      body: { idempotencyKey: 'key-b', type: 'text.transform', payload: { text: 'x' } },
    });
    assert.equal(conflictingKeys.status, 400);
  } finally {
    await h.teardown();
  }
});

test('listing jobs supports status filtering and pagination', async () => {
  const h = await createTestHarness();
  try {
    for (let i = 0; i < 5; i += 1) {
      const r = await h.request('POST', '/jobs', {
        body: { type: 'text.transform', payload: { text: `msg-${i}`, operation: 'uppercase' } },
      });
      assert.equal(r.status, 201);
    }

    const page1 = await h.request('GET', '/jobs?status=pending&limit=2&offset=0');
    assert.equal(page1.status, 200);
    assert.equal(page1.body.data.items.length, 2);
    assert.equal(page1.body.data.pagination.total, 5);
    assert.equal(page1.body.data.pagination.hasMore, true);

    const page3 = await h.request('GET', '/jobs?status=pending&limit=2&offset=4');
    assert.equal(page3.status, 200);
    assert.equal(page3.body.data.items.length, 1);
    assert.equal(page3.body.data.pagination.hasMore, false);

    const completed = await h.request('GET', '/jobs?status=completed');
    assert.equal(completed.body.data.items.length, 0);
  } finally {
    await h.teardown();
  }
});

test('jobs persist durably across API server and store restarts', async () => {
  const h = await createTestHarness();
  const dbPath = h.temp.dbPath;
  let jobId;
  try {
    const submitted = await h.request('POST', '/jobs', {
      headers: { 'Idempotency-Key': 'persist-key-1' },
      body: { type: 'math.compute', payload: { task: 'fibonacci', n: 10 } },
    });
    assert.equal(submitted.status, 201);
    jobId = submitted.body.data.jobId;
  } finally {
    await h.api.close();
    await h.store.close();
  }

  // Re-open brand new store & API server on the same SQLite file
  const config2 = loadConfig({ storeDriver: 'sqlite', sqlitePath: dbPath, logLevel: 'silent' });
  const store2 = await createStore(config2);
  const api2 = createApiServer({ store: store2, handlers: h.handlers, config: config2, logger: h.logger });
  const info = await api2.listen(0, '127.0.0.1');
  const worker = createWorker({ store: store2, handlers: h.handlers, config: config2, logger: h.logger, workerId: 'restart-worker' });

  try {
    const beforeRun = await (await fetch(`${info.url}/jobs/${jobId}`)).json();
    assert.equal(beforeRun.data.job.status, 'pending');

    await worker.start();
    let job;
    for (let i = 0; i < 60; i += 1) {
      job = (await (await fetch(`${info.url}/jobs/${jobId}`)).json()).data.job;
      if (job.status === 'completed') break;
      await new Promise((r) => setTimeout(r, 40));
    }
    assert.equal(job.status, 'completed');
    assert.equal(job.result.value, 55);
  } finally {
    await worker.stop();
    await api2.close();
    await store2.close();
    h.temp.cleanup();
  }
});
