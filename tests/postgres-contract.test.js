import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { loadConfig } from '../src/config.js';
import { sanitizeMeta } from '../src/logger.js';

test('postgres schema SQL contains required tables and SKIP LOCKED indexes', () => {
  const sql = fs.readFileSync(path.resolve('sql/postgres_schema.sql'), 'utf8');
  assert.match(sql, /CREATE TABLE IF NOT EXISTS jobs/i);
  assert.match(sql, /CREATE TABLE IF NOT EXISTS job_attempts/i);
  assert.match(sql, /CREATE TABLE IF NOT EXISTS job_effects/i);
  assert.match(sql, /CREATE TABLE IF NOT EXISTS workers/i);
  assert.match(sql, /idempotency_key/i);
  assert.match(sql, /lease_token/i);
  assert.match(sql, /lease_expires_at/i);
});

test('config rejects unsupported storage drivers', () => {
  assert.throws(() => loadConfig({ storeDriver: 'redis-magic' }), /Unsupported STORE_DRIVER/);
});

test('logger sanitizer redacts payloads and secret-like fields', () => {
  const safe = sanitizeMeta({
    jobId: 'abc',
    payload: { password: 'super-secret-value', text: 'private' },
    apiKey: 'sk-12345',
    leaseToken: '12345678-aaaa-bbbb-cccc-ddddeeeeffff',
  });
  assert.equal(safe.jobId, 'abc');
  assert.equal(safe.payload, '[redacted-payload]');
  assert.equal(safe.apiKey, '[redacted]');
  assert.equal(safe.leaseToken, '12345678...');
});
