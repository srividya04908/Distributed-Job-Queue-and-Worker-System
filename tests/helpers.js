import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { loadConfig } from '../src/config.js';
import { createLogger } from '../src/logger.js';
import { createStore } from '../src/storage/index.js';
import { createHandlerRegistry } from '../src/handlers/index.js';
import { createApiServer } from '../src/api/server.js';

export function createTempDbPath(prefix = 'djq-test-') {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  return {
    dir,
    dbPath: path.join(dir, 'queue.sqlite'),
    cleanup() {
      try {
        fs.rmSync(dir, { recursive: true, force: true });
      } catch {
        // ignore transient Windows lock release
      }
    },
  };
}

export async function createTestHarness(configOverrides = {}) {
  const temp = createTempDbPath();
  const config = loadConfig({
    storeDriver: 'sqlite',
    sqlitePath: temp.dbPath,
    apiHost: '127.0.0.1',
    apiPort: 0,
    workerConcurrency: 2,
    workerPollIntervalMs: 30,
    workerHeartbeatIntervalMs: 150,
    workerStaleAfterMs: 1000,
    workerShutdownTimeoutMs: 1500,
    leaseDurationMs: 1000,
    defaultMaxAttempts: 3,
    defaultBackoffBaseMs: 80,
    defaultBackoffMaxMs: 2000,
    logLevel: 'silent',
    ...configOverrides,
  });

  const logger = createLogger({ component: 'test', level: config.logLevel });
  const store = await createStore(config);
  const handlers = createHandlerRegistry();
  const api = createApiServer({ store, handlers, config, logger });
  const serverInfo = await api.listen(0, '127.0.0.1');

  async function request(method, pathname, { body = undefined, headers = {} } = {}) {
    const res = await fetch(`${serverInfo.url}${pathname}`, {
      method,
      headers: {
        ...(body !== undefined ? { 'content-type': 'application/json' } : {}),
        ...headers,
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const json = await res.json();
    return { status: res.status, body: json };
  }

  async function teardown() {
    await api.close();
    await store.close();
    temp.cleanup();
  }

  return { temp, config, logger, store, handlers, api, url: serverInfo.url, request, teardown };
}

export async function waitUntil(predicate, { timeoutMs = 8000, intervalMs = 30, label = 'condition' } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await predicate();
    if (result) return result;
    await delay(intervalMs);
  }
  throw new Error(`Timed out waiting for ${label} after ${timeoutMs}ms`);
}
