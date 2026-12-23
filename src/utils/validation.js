import crypto from 'node:crypto';
import { ValidationError } from '../errors.js';

export function canonicalizeJson(value) {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalizeJson(item)).join(',')}]`;
  }
  const keys = Object.keys(value).sort();
  const pairs = keys.map((k) => `${JSON.stringify(k)}:${canonicalizeJson(value[k])}`);
  return `{${pairs.join(',')}}`;
}

export function hashJobRequest(type, payload) {
  const canonical = canonicalizeJson({ type, payload });
  return crypto.createHash('sha256').update(canonical).digest('hex');
}

export function computeBackoffMs(attemptNumber, baseMs, maxMs, jitter = false) {
  // attemptNumber is 1-based (after first failure, attemptNumber === 1 => baseMs * 2^0)
  const exp = Math.max(0, attemptNumber - 1);
  const raw = Math.min(maxMs, baseMs * Math.pow(2, exp));
  if (!jitter) return Math.round(raw);
  const jitterFactor = 0.8 + Math.random() * 0.4;
  return Math.min(maxMs, Math.round(raw * jitterFactor));
}

export function parseJobSubmission(body, { headerIdempotencyKey, config, hasHandler }) {
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    throw new ValidationError('Request body must be a JSON object.');
  }

  const type = typeof body.type === 'string' ? body.type.trim() : '';
  if (!type) {
    throw new ValidationError('Field "type" is required and must be a non-empty string.');
  }
  if (!hasHandler(type)) {
    throw new ValidationError(`Unknown job type "${type}".`, { field: 'type' });
  }

  const payload = body.payload === undefined ? {} : body.payload;
  if (payload === null || typeof payload !== 'object' || Array.isArray(payload)) {
    throw new ValidationError('Field "payload" must be a JSON object.', { field: 'payload' });
  }

  const headerKey = typeof headerIdempotencyKey === 'string' ? headerIdempotencyKey.trim() : '';
  const bodyKey = typeof body.idempotencyKey === 'string' ? body.idempotencyKey.trim() : '';
  if (headerKey && bodyKey && headerKey !== bodyKey) {
    throw new ValidationError('Conflicting Idempotency-Key header and body.idempotencyKey values.');
  }
  const idempotencyKey = headerKey || bodyKey || null;
  if (idempotencyKey !== null && (idempotencyKey.length < 1 || idempotencyKey.length > 256)) {
    throw new ValidationError('Idempotency key must be between 1 and 256 characters.');
  }

  const maxAttempts = body.maxAttempts === undefined ? config.defaultMaxAttempts : body.maxAttempts;
  if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 50) {
    throw new ValidationError('Field "maxAttempts" must be an integer between 1 and 50.');
  }

  const backoffBaseMs = body.backoffBaseMs === undefined ? config.defaultBackoffBaseMs : body.backoffBaseMs;
  if (!Number.isInteger(backoffBaseMs) || backoffBaseMs < 20 || backoffBaseMs > 60_000) {
    throw new ValidationError('Field "backoffBaseMs" must be an integer between 20 and 60000.');
  }

  const backoffMaxMs = body.backoffMaxMs === undefined ? config.defaultBackoffMaxMs : body.backoffMaxMs;
  if (!Number.isInteger(backoffMaxMs) || backoffMaxMs < backoffBaseMs || backoffMaxMs > 300_000) {
    throw new ValidationError('Field "backoffMaxMs" must be an integer between backoffBaseMs and 300000.');
  }

  const priority = body.priority === undefined ? 0 : body.priority;
  if (!Number.isInteger(priority) || priority < -100 || priority > 100) {
    throw new ValidationError('Field "priority" must be an integer between -100 and 100.');
  }

  const delayMs = body.delayMs === undefined ? 0 : body.delayMs;
  if (!Number.isInteger(delayMs) || delayMs < 0 || delayMs > 86_400_000) {
    throw new ValidationError('Field "delayMs" must be an integer between 0 and 86400000.');
  }

  return {
    type,
    payload,
    idempotencyKey,
    maxAttempts,
    backoffBaseMs,
    backoffMaxMs,
    priority,
    delayMs,
    requestHash: hashJobRequest(type, payload),
  };
}

export function parsePositiveIntQuery(value, fallback, { min = 0, max = 1000, name = 'parameter' } = {}) {
  if (value === null || value === undefined || value === '') return fallback;
  if (!/^\d+$/.test(String(value))) {
    throw new ValidationError(`Query parameter "${name}" must be a non-negative integer.`);
  }
  const num = Number.parseInt(String(value), 10);
  if (num < min || num > max) {
    throw new ValidationError(`Query parameter "${name}" must be between ${min} and ${max}.`);
  }
  return num;
}

export const VALID_JOB_STATUSES = new Set(['pending', 'running', 'completed', 'dead_letter']);
