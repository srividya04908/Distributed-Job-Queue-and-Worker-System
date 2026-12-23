import crypto from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';
import { ensureParentDir } from '../config.js';
import { ConflictError, NotFoundError } from '../errors.js';
import { computeBackoffMs } from '../utils/validation.js';

const sleepBuf = new Int32Array(new SharedArrayBuffer(4));

function syncSleep(ms) {
  Atomics.wait(sleepBuf, 0, 0, ms);
}

function isBusyError(err) {
  const msg = String(err?.message ?? '');
  return (
    err?.code === 'ERR_SQLITE_ERROR' &&
    (msg.includes('database is locked') || msg.includes('SQLITE_BUSY') || msg.includes('database schema is locked'))
  ) || msg.includes('database is locked') || msg.includes('SQLITE_BUSY');
}

function withBusyRetry(fn, { maxRetries = 40, baseDelayMs = 15 } = {}) {
  let attempt = 0;
  while (true) {
    try {
      return fn();
    } catch (err) {
      if (!isBusyError(err) || attempt >= maxRetries) {
        throw err;
      }
      attempt += 1;
      const delay = Math.min(200, baseDelayMs + Math.floor(Math.random() * 25));
      syncSleep(delay);
    }
  }
}

function safeParseJson(str) {
  if (str === null || str === undefined) return null;
  return JSON.parse(str);
}

function toIso(ms) {
  return ms === null || ms === undefined ? null : new Date(ms).toISOString();
}

export function mapJobRow(row) {
  if (!row) return null;
  return {
    id: row.id,
    type: row.type,
    payload: safeParseJson(row.payload_json),
    idempotencyKey: row.idempotency_key ?? null,
    status: row.status,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    backoffBaseMs: row.backoff_base_ms,
    backoffMaxMs: row.backoff_max_ms,
    priority: row.priority,
    result: safeParseJson(row.result_json),
    lastError: row.last_error ?? null,
    nextRunAt: toIso(row.next_run_at),
    nextRunAtMs: row.next_run_at,
    workerId: row.worker_id ?? null,
    leaseExpiresAt: toIso(row.lease_expires_at),
    leaseExpiresAtMs: row.lease_expires_at ?? null,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
    startedAt: toIso(row.started_at),
    completedAt: toIso(row.completed_at),
    deadLetteredAt: toIso(row.dead_lettered_at),
    dlqReason: row.dlq_reason ?? null,
    dlqRetryCount: row.dlq_retry_count ?? 0,
  };
}

function mapAttemptRow(row) {
  return {
    id: row.id,
    jobId: row.job_id,
    attemptNumber: row.attempt_number,
    workerId: row.worker_id,
    leaseTokenPrefix: typeof row.lease_token === 'string' ? row.lease_token.slice(0, 8) : null,
    status: row.status,
    error: row.error ?? null,
    isDuplicateDelivery: Boolean(row.is_duplicate_delivery),
    startedAt: toIso(row.started_at),
    endedAt: toIso(row.ended_at),
    durationMs: row.duration_ms ?? null,
  };
}

function mapWorkerRow(row, now, staleAfterMs) {
  const ageMs = Math.max(0, now - row.last_heartbeat_at);
  let effectiveStatus = row.status;
  let healthy = false;
  if (row.status === 'active') {
    if (ageMs <= staleAfterMs) {
      healthy = true;
    } else {
      effectiveStatus = 'stale';
    }
  } else if (row.status === 'draining') {
    healthy = ageMs <= staleAfterMs;
  }

  return {
    workerId: row.worker_id,
    pid: row.pid ?? null,
    host: row.host,
    status: effectiveStatus,
    reportedStatus: row.status,
    healthy,
    concurrency: row.concurrency,
    activeJobs: row.active_jobs,
    jobsCompleted: row.jobs_completed,
    jobsFailed: row.jobs_failed,
    startedAt: toIso(row.started_at),
    lastHeartbeatAt: toIso(row.last_heartbeat_at),
    heartbeatAgeMs: ageMs,
    stoppedAt: toIso(row.stopped_at),
  };
}

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS jobs (
  id                TEXT PRIMARY KEY,
  type              TEXT NOT NULL,
  payload_json      TEXT NOT NULL,
  idempotency_key   TEXT UNIQUE,
  request_hash      TEXT,
  status            TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'dead_letter')),
  attempts          INTEGER NOT NULL DEFAULT 0,
  max_attempts      INTEGER NOT NULL DEFAULT 3,
  backoff_base_ms   INTEGER NOT NULL DEFAULT 300,
  backoff_max_ms    INTEGER NOT NULL DEFAULT 15000,
  priority          INTEGER NOT NULL DEFAULT 0,
  result_json       TEXT,
  last_error        TEXT,
  next_run_at       INTEGER NOT NULL,
  worker_id         TEXT,
  lease_token       TEXT,
  lease_expires_at  INTEGER,
  created_at        INTEGER NOT NULL,
  updated_at        INTEGER NOT NULL,
  started_at        INTEGER,
  completed_at      INTEGER,
  dead_lettered_at  INTEGER,
  dlq_reason        TEXT,
  dlq_retry_count   INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_jobs_claim_pending
  ON jobs (status, priority DESC, next_run_at ASC, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_jobs_claim_expired
  ON jobs (status, lease_expires_at ASC);

CREATE INDEX IF NOT EXISTS idx_jobs_status_created
  ON jobs (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_completed_at
  ON jobs (completed_at DESC);

CREATE TABLE IF NOT EXISTS job_attempts (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id                TEXT NOT NULL,
  attempt_number        INTEGER NOT NULL,
  worker_id             TEXT NOT NULL,
  lease_token           TEXT NOT NULL UNIQUE,
  status                TEXT NOT NULL CHECK (status IN ('claimed', 'completed', 'failed', 'released', 'expired_recovered', 'stale_rejected')),
  error                 TEXT,
  is_duplicate_delivery INTEGER NOT NULL DEFAULT 0,
  started_at            INTEGER NOT NULL,
  ended_at              INTEGER,
  duration_ms           INTEGER,
  FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_job_attempts_job_id ON job_attempts (job_id, id ASC);
CREATE INDEX IF NOT EXISTS idx_job_attempts_status ON job_attempts (status, started_at DESC);

CREATE TABLE IF NOT EXISTS job_effects (
  job_id       TEXT NOT NULL,
  effect_key   TEXT NOT NULL,
  worker_id    TEXT NOT NULL,
  lease_token  TEXT NOT NULL,
  output_json  TEXT NOT NULL,
  dedup_hits   INTEGER NOT NULL DEFAULT 0,
  recorded_at  INTEGER NOT NULL,
  PRIMARY KEY (job_id, effect_key),
  FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS workers (
  worker_id          TEXT PRIMARY KEY,
  pid                INTEGER,
  host               TEXT NOT NULL,
  status             TEXT NOT NULL CHECK (status IN ('active', 'draining', 'stopped', 'stale')),
  concurrency        INTEGER NOT NULL DEFAULT 1,
  active_jobs        INTEGER NOT NULL DEFAULT 0,
  jobs_completed     INTEGER NOT NULL DEFAULT 0,
  jobs_failed        INTEGER NOT NULL DEFAULT 0,
  started_at         INTEGER NOT NULL,
  last_heartbeat_at  INTEGER NOT NULL,
  stopped_at         INTEGER
);
`;

export function createSqliteStore({ filePath }) {
  ensureParentDir(filePath);
  const db = new DatabaseSync(filePath);
  let closed = false;

  withBusyRetry(() => {
    db.exec('PRAGMA busy_timeout = 10000;');
    db.exec('PRAGMA foreign_keys = ON;');
    if (filePath !== ':memory:') {
      db.exec('PRAGMA journal_mode = WAL;');
      db.exec('PRAGMA synchronous = FULL;');
    }
    db.exec(SCHEMA_SQL);
  });

  function withWriteTx(fn) {
    return withBusyRetry(() => {
      db.exec('BEGIN IMMEDIATE');
      try {
        const result = fn();
        db.exec('COMMIT');
        return result;
      } catch (err) {
        try {
          db.exec('ROLLBACK');
        } catch {
          // ignore rollback error if transaction was already closed
        }
        throw err;
      }
    });
  }

  function withRead(fn) {
    return withBusyRetry(() => fn());
  }

  const stmts = {
    ping: db.prepare('SELECT 1 AS ok'),
    getJobById: db.prepare('SELECT * FROM jobs WHERE id = ?'),
    getJobByIdempotencyKey: db.prepare('SELECT * FROM jobs WHERE idempotency_key = ?'),
    insertJob: db.prepare(`
      INSERT INTO jobs (
        id, type, payload_json, idempotency_key, request_hash, status,
        attempts, max_attempts, backoff_base_ms, backoff_max_ms, priority,
        next_run_at, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?, ?, ?, ?)
    `),
    getAttemptsForJob: db.prepare('SELECT * FROM job_attempts WHERE job_id = ? ORDER BY id ASC'),
    getEffectsForJob: db.prepare('SELECT * FROM job_effects WHERE job_id = ? ORDER BY recorded_at ASC'),
    insertAttempt: db.prepare(`
      INSERT INTO job_attempts (
        job_id, attempt_number, worker_id, lease_token, status, is_duplicate_delivery, started_at
      ) VALUES (?, ?, ?, ?, 'claimed', ?, ?)
    `),
    markAttemptStatusByToken: db.prepare(`
      UPDATE job_attempts
      SET status = ?, error = ?, ended_at = ?, duration_ms = (? - started_at)
      WHERE lease_token = ? AND status = 'claimed'
    `),
    findExpiredMaxAttemptJobs: db.prepare(`
      SELECT * FROM jobs
      WHERE status = 'running' AND lease_expires_at <= ? AND attempts >= max_attempts
      ORDER BY lease_expires_at ASC
      LIMIT 25
    `),
    moveExpiredToDlq: db.prepare(`
      UPDATE jobs
      SET status = 'dead_letter',
          last_error = ?,
          dlq_reason = 'lease_expired_max_attempts',
          dead_lettered_at = ?,
          worker_id = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          updated_at = ?
      WHERE id = ? AND status = 'running' AND lease_token = ?
    `),
    findNextClaimable: db.prepare(`
      SELECT * FROM jobs
      WHERE (status = 'pending' AND next_run_at <= ?)
         OR (status = 'running' AND lease_expires_at <= ?)
      ORDER BY priority DESC, next_run_at ASC, created_at ASC
      LIMIT 1
    `),
    claimJobRow: db.prepare(`
      UPDATE jobs
      SET status = 'running',
          attempts = attempts + 1,
          worker_id = ?,
          lease_token = ?,
          lease_expires_at = ?,
          started_at = COALESCE(started_at, ?),
          updated_at = ?
      WHERE id = ?
        AND (
          (status = 'pending' AND next_run_at <= ?)
          OR (status = 'running' AND lease_expires_at <= ?)
        )
      RETURNING *
    `),
    renewLease: db.prepare(`
      UPDATE jobs
      SET lease_expires_at = ?, updated_at = ?
      WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
    `),
    completeJob: db.prepare(`
      UPDATE jobs
      SET status = 'completed',
          result_json = ?,
          last_error = NULL,
          worker_id = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          completed_at = ?,
          updated_at = ?
      WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
      RETURNING *
    `),
    scheduleRetry: db.prepare(`
      UPDATE jobs
      SET status = 'pending',
          last_error = ?,
          next_run_at = ?,
          worker_id = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          updated_at = ?
      WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
      RETURNING *
    `),
    moveToDlq: db.prepare(`
      UPDATE jobs
      SET status = 'dead_letter',
          last_error = ?,
          dlq_reason = ?,
          dead_lettered_at = ?,
          worker_id = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          updated_at = ?
      WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
      RETURNING *
    `),
    releaseJobPreserve: db.prepare(`
      UPDATE jobs
      SET status = 'pending',
          attempts = MAX(0, attempts - 1),
          next_run_at = ?,
          worker_id = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          updated_at = ?
      WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
      RETURNING *
    `),
    releaseJobKeepAttempt: db.prepare(`
      UPDATE jobs
      SET status = 'pending',
          next_run_at = ?,
          worker_id = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          updated_at = ?
      WHERE id = ? AND status = 'running' AND worker_id = ? AND lease_token = ?
      RETURNING *
    `),
    retryDlqJob: db.prepare(`
      UPDATE jobs
      SET status = 'pending',
          attempts = ?,
          max_attempts = ?,
          next_run_at = ?,
          last_error = NULL,
          dlq_reason = NULL,
          dead_lettered_at = NULL,
          dlq_retry_count = dlq_retry_count + 1,
          worker_id = NULL,
          lease_token = NULL,
          lease_expires_at = NULL,
          updated_at = ?
      WHERE id = ? AND status = 'dead_letter'
      RETURNING *
    `),
    insertEffect: db.prepare(`
      INSERT INTO job_effects (job_id, effect_key, worker_id, lease_token, output_json, dedup_hits, recorded_at)
      VALUES (?, ?, ?, ?, ?, 0, ?)
      ON CONFLICT(job_id, effect_key) DO NOTHING
    `),
    getEffect: db.prepare('SELECT * FROM job_effects WHERE job_id = ? AND effect_key = ?'),
    incrementEffectDedup: db.prepare(`
      UPDATE job_effects SET dedup_hits = dedup_hits + 1 WHERE job_id = ? AND effect_key = ?
    `),
    upsertWorker: db.prepare(`
      INSERT INTO workers (
        worker_id, pid, host, status, concurrency, active_jobs,
        jobs_completed, jobs_failed, started_at, last_heartbeat_at, stopped_at
      ) VALUES (?, ?, ?, ?, ?, ?, 0, 0, ?, ?, NULL)
      ON CONFLICT(worker_id) DO UPDATE SET
        pid = excluded.pid,
        host = excluded.host,
        status = excluded.status,
        concurrency = excluded.concurrency,
        active_jobs = excluded.active_jobs,
        last_heartbeat_at = excluded.last_heartbeat_at,
        stopped_at = CASE WHEN excluded.status = 'stopped' THEN excluded.last_heartbeat_at ELSE NULL END
    `),
    incWorkerCompleted: db.prepare('UPDATE workers SET jobs_completed = jobs_completed + 1 WHERE worker_id = ?'),
    incWorkerFailed: db.prepare('UPDATE workers SET jobs_failed = jobs_failed + 1 WHERE worker_id = ?'),
    listWorkers: db.prepare('SELECT * FROM workers ORDER BY started_at ASC'),
  };

  return {
    driver: 'sqlite',
    location: filePath,

    async ping() {
      const start = performance.now();
      const row = withRead(() => stmts.ping.get());
      const latencyMs = Number((performance.now() - start).toFixed(2));
      return { reachable: row?.ok === 1, latencyMs, driver: 'sqlite' };
    },

    async close() {
      if (!closed) {
        closed = true;
        db.close();
      }
    },

    async enqueueJob(input, now = Date.now()) {
      return withWriteTx(() => {
        if (input.idempotencyKey) {
          const existing = stmts.getJobByIdempotencyKey.get(input.idempotencyKey);
          if (existing) {
            if (existing.request_hash !== input.requestHash) {
              throw new ConflictError(
                'IDEMPOTENCY_CONFLICT',
                `Idempotency key "${input.idempotencyKey}" was already used with a different request payload.`,
                { existingJobId: existing.id }
              );
            }
            return { job: mapJobRow(existing), idempotentReplay: true };
          }
        }

        const id = crypto.randomUUID();
        const nextRunAt = now + (input.delayMs ?? 0);
        try {
          stmts.insertJob.run(
            id,
            input.type,
            JSON.stringify(input.payload ?? {}),
            input.idempotencyKey ?? null,
            input.requestHash ?? null,
            input.maxAttempts,
            input.backoffBaseMs,
            input.backoffMaxMs,
            input.priority ?? 0,
            nextRunAt,
            now,
            now
          );
        } catch (err) {
          if (input.idempotencyKey && String(err?.message).includes('UNIQUE constraint failed')) {
            const existing = stmts.getJobByIdempotencyKey.get(input.idempotencyKey);
            if (existing) {
              if (existing.request_hash !== input.requestHash) {
                throw new ConflictError(
                  'IDEMPOTENCY_CONFLICT',
                  `Idempotency key "${input.idempotencyKey}" was already used with a different request payload.`,
                  { existingJobId: existing.id }
                );
              }
              return { job: mapJobRow(existing), idempotentReplay: true };
            }
          }
          throw err;
        }

        const created = stmts.getJobById.get(id);
        return { job: mapJobRow(created), idempotentReplay: false };
      });
    },

    async getJob(id, { includeAttempts = true, includeEffects = false } = {}) {
      return withRead(() => {
        const row = stmts.getJobById.get(id);
        if (!row) return null;
        const job = mapJobRow(row);
        if (includeAttempts) {
          job.attemptHistory = stmts.getAttemptsForJob.all(id).map(mapAttemptRow);
        }
        if (includeEffects) {
          job.effects = stmts.getEffectsForJob.all(id).map((e) => ({
            effectKey: e.effect_key,
            workerId: e.worker_id,
            output: safeParseJson(e.output_json),
            dedupHits: e.dedup_hits,
            recordedAt: toIso(e.recorded_at),
          }));
        }
        return job;
      });
    },

    async listJobs({ status = null, type = null, workerId = null, limit = 20, offset = 0 } = {}) {
      return withRead(() => {
        const clauses = [];
        const params = [];
        if (status) {
          clauses.push('status = ?');
          params.push(status);
        }
        if (type) {
          clauses.push('type = ?');
          params.push(type);
        }
        if (workerId) {
          clauses.push('worker_id = ?');
          params.push(workerId);
        }
        const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : '';
        const countRow = db.prepare(`SELECT COUNT(*) AS total FROM jobs ${whereSql}`).get(...params);
        const rows = db
          .prepare(`SELECT * FROM jobs ${whereSql} ORDER BY created_at DESC, rowid DESC LIMIT ? OFFSET ?`)
          .all(...params, limit, offset);
        const total = countRow?.total ?? 0;
        return {
          items: rows.map(mapJobRow),
          pagination: {
            total,
            limit,
            offset,
            hasMore: offset + rows.length < total,
          },
        };
      });
    },

    async retryDlqJob(id, { resetAttempts = true, maxAttempts = null, now = Date.now() } = {}) {
      return withWriteTx(() => {
        const existing = stmts.getJobById.get(id);
        if (!existing) {
          throw new NotFoundError('JOB_NOT_FOUND', `Job "${id}" was not found.`);
        }
        if (existing.status !== 'dead_letter') {
          throw new ConflictError(
            'INVALID_JOB_STATE',
            `Job "${id}" is in status "${existing.status}" and cannot be retried from the DLQ.`,
            { status: existing.status }
          );
        }

        const nextAttempts = resetAttempts ? 0 : existing.attempts;
        const nextMaxAttempts = maxAttempts !== null
          ? maxAttempts
          : resetAttempts
            ? existing.max_attempts
            : existing.attempts + existing.max_attempts;

        const updated = stmts.retryDlqJob.get(nextAttempts, nextMaxAttempts, now, now, id);
        return mapJobRow(updated);
      });
    },

    async reapExpiredMaxAttemptJobs(now = Date.now()) {
      return withWriteTx(() => {
        const expired = stmts.findExpiredMaxAttemptJobs.all(now);
        const moved = [];
        for (const row of expired) {
          stmts.markAttemptStatusByToken.run(
            'expired_recovered',
            'Lease expired at max_attempts; moved to DLQ',
            now,
            now,
            row.lease_token
          );
          const changes = stmts.moveExpiredToDlq.run(
            row.last_error ?? 'Lease expired after reaching max attempts',
            now,
            now,
            row.id,
            row.lease_token
          ).changes;
          if (changes > 0) moved.push(row.id);
        }
        return moved;
      });
    },

    async claimNextJob(workerId, leaseDurationMs, now = Date.now()) {
      return withWriteTx(() => {
        // First, dead-letter any expired running job that has already exhausted max_attempts
        const expiredExhausted = stmts.findExpiredMaxAttemptJobs.all(now);
        const deadLetteredIds = [];
        for (const exp of expiredExhausted) {
          stmts.markAttemptStatusByToken.run(
            'expired_recovered',
            'Lease expired at max_attempts; moved to DLQ',
            now,
            now,
            exp.lease_token
          );
          const res = stmts.moveExpiredToDlq.run(
            exp.last_error ?? 'Worker lease expired after reaching max attempts',
            now,
            now,
            exp.id,
            exp.lease_token
          );
          if (res.changes > 0) deadLetteredIds.push(exp.id);
        }

        const candidate = stmts.findNextClaimable.get(now, now);
        if (!candidate) {
          return { claimed: null, deadLetteredIds };
        }

        const wasExpiredRecovery = candidate.status === 'running';
        const previousWorkerId = candidate.worker_id;
        const previousLeaseToken = candidate.lease_token;

        if (wasExpiredRecovery && previousLeaseToken) {
          stmts.markAttemptStatusByToken.run(
            'expired_recovered',
            `Lease expired (held by ${previousWorkerId ?? 'unknown'}); recovered by ${workerId}`,
            now,
            now,
            previousLeaseToken
          );
        }

        const leaseToken = crypto.randomUUID();
        const leaseExpiresAt = now + leaseDurationMs;
        const updated = stmts.claimJobRow.get(
          workerId,
          leaseToken,
          leaseExpiresAt,
          now,
          now,
          candidate.id,
          now,
          now
        );

        if (!updated) {
          return { claimed: null, deadLetteredIds };
        }

        const isDuplicateDelivery = wasExpiredRecovery ? 1 : 0;
        stmts.insertAttempt.run(
          updated.id,
          updated.attempts,
          workerId,
          leaseToken,
          isDuplicateDelivery,
          now
        );

        return {
          claimed: {
            job: mapJobRow(updated),
            leaseToken,
            attemptNumber: updated.attempts,
            recoveredFromExpiry: wasExpiredRecovery,
            previousWorkerId: wasExpiredRecovery ? previousWorkerId : null,
          },
          deadLetteredIds,
        };
      });
    },

    async renewLease(jobId, workerId, leaseToken, leaseDurationMs, now = Date.now()) {
      return withWriteTx(() => {
        const res = stmts.renewLease.run(now + leaseDurationMs, now, jobId, workerId, leaseToken);
        return res.changes > 0;
      });
    },

    async completeJob(jobId, workerId, leaseToken, result, now = Date.now()) {
      return withWriteTx(() => {
        const updated = stmts.completeJob.get(
          JSON.stringify(result ?? null),
          now,
          now,
          jobId,
          workerId,
          leaseToken
        );
        if (!updated) {
          stmts.markAttemptStatusByToken.run(
            'stale_rejected',
            'Lease was no longer active when worker attempted to complete job',
            now,
            now,
            leaseToken
          );
          return { ok: false, reason: 'stale_lease' };
        }

        stmts.markAttemptStatusByToken.run('completed', null, now, now, leaseToken);
        stmts.incWorkerCompleted.run(workerId);
        return { ok: true, job: mapJobRow(updated) };
      });
    },

    async failJob(jobId, workerId, leaseToken, errorMessage, now = Date.now()) {
      return withWriteTx(() => {
        const current = stmts.getJobById.get(jobId);
        if (!current || current.status !== 'running' || current.worker_id !== workerId || current.lease_token !== leaseToken) {
          stmts.markAttemptStatusByToken.run(
            'stale_rejected',
            `Lease was no longer active when worker attempted to record failure: ${errorMessage}`,
            now,
            now,
            leaseToken
          );
          return { ok: false, reason: 'stale_lease' };
        }

        stmts.markAttemptStatusByToken.run('failed', errorMessage, now, now, leaseToken);
        stmts.incWorkerFailed.run(workerId);

        if (current.attempts >= current.max_attempts) {
          const updated = stmts.moveToDlq.get(
            errorMessage,
            'max_attempts_exceeded',
            now,
            now,
            jobId,
            workerId,
            leaseToken
          );
          return { ok: true, outcome: 'dead_letter', job: mapJobRow(updated) };
        }

        const retryDelayMs = computeBackoffMs(current.attempts, current.backoff_base_ms, current.backoff_max_ms);
        const nextRunAt = now + retryDelayMs;
        const updated = stmts.scheduleRetry.get(
          errorMessage,
          nextRunAt,
          now,
          jobId,
          workerId,
          leaseToken
        );
        return {
          ok: true,
          outcome: 'retry_scheduled',
          retryDelayMs,
          nextRunAt: toIso(nextRunAt),
          job: mapJobRow(updated),
        };
      });
    },

    async releaseJob(jobId, workerId, leaseToken, reason = 'worker_shutdown', { preserveAttempt = true, now = Date.now() } = {}) {
      return withWriteTx(() => {
        const stmt = preserveAttempt ? stmts.releaseJobPreserve : stmts.releaseJobKeepAttempt;
        const updated = stmt.get(now, now, jobId, workerId, leaseToken);
        if (!updated) {
          stmts.markAttemptStatusByToken.run(
            'stale_rejected',
            `Release rejected because lease was no longer active (${reason})`,
            now,
            now,
            leaseToken
          );
          return { ok: false, reason: 'stale_lease' };
        }
        stmts.markAttemptStatusByToken.run('released', reason, now, now, leaseToken);
        return { ok: true, job: mapJobRow(updated) };
      });
    },

    async recordEffect(jobId, effectKey, workerId, leaseToken, output, now = Date.now()) {
      return withWriteTx(() => {
        const res = stmts.insertEffect.run(
          jobId,
          effectKey,
          workerId,
          leaseToken,
          JSON.stringify(output ?? null),
          now
        );
        if (res.changes > 0) {
          return { deduplicated: false, output, originalWorkerId: workerId };
        }
        stmts.incrementEffectDedup.run(jobId, effectKey);
        const existing = stmts.getEffect.get(jobId, effectKey);
        return {
          deduplicated: true,
          output: safeParseJson(existing?.output_json),
          originalWorkerId: existing?.worker_id ?? null,
          dedupHits: existing?.dedup_hits ?? 1,
        };
      });
    },

    async heartbeatWorker({ workerId, pid, host, status, concurrency, activeJobs }, now = Date.now()) {
      return withWriteTx(() => {
        stmts.upsertWorker.run(workerId, pid ?? null, host, status, concurrency, activeJobs, now, now);
      });
    },

    async getMetrics({ windowSec = 60, staleAfterMs = 6000, now = Date.now() } = {}) {
      return withRead(() => {
        const windowStartMs = now - windowSec * 1000;

        const statusRows = db.prepare('SELECT status, COUNT(*) AS count FROM jobs GROUP BY status').all();
        const counts = { pending: 0, running: 0, completed: 0, dead_letter: 0 };
        for (const r of statusRows) counts[r.status] = r.count;

        const readyPending = db
          .prepare("SELECT COUNT(*) AS count FROM jobs WHERE status = 'pending' AND next_run_at <= ?")
          .get(now)?.count ?? 0;
        const scheduledBackoff = Math.max(0, counts.pending - readyPending);
        const totalJobs = counts.pending + counts.running + counts.completed + counts.dead_letter;

        const completedInWindow = db
          .prepare("SELECT COUNT(*) AS count FROM jobs WHERE status = 'completed' AND completed_at >= ? AND completed_at <= ?")
          .get(windowStartMs, now)?.count ?? 0;
        const jobsCompletedPerMinute = Number(((completedInWindow / windowSec) * 60).toFixed(2));

        const attemptStatusRows = db.prepare('SELECT status, COUNT(*) AS count FROM job_attempts GROUP BY status').all();
        const attemptCounts = {
          claimed: 0,
          completed: 0,
          failed: 0,
          released: 0,
          expired_recovered: 0,
          stale_rejected: 0,
        };
        for (const r of attemptStatusRows) attemptCounts[r.status] = r.count;

        const totalAttempts = Object.values(attemptCounts).reduce((a, b) => a + b, 0);
        const retryAttempts = db
          .prepare('SELECT COUNT(*) AS count FROM job_attempts WHERE attempt_number > 1')
          .get()?.count ?? 0;
        const duplicateDeliveries = db
          .prepare('SELECT COUNT(*) AS count FROM job_attempts WHERE is_duplicate_delivery = 1')
          .get()?.count ?? 0;
        const jobsWithRetries = db
          .prepare('SELECT COUNT(*) AS count FROM jobs WHERE attempts > 1')
          .get()?.count ?? 0;

        const finishedAttempts = attemptCounts.completed + attemptCounts.failed;
        const terminalJobs = counts.completed + counts.dead_letter;

        const effectsRow = db
          .prepare('SELECT COUNT(*) AS recorded, COALESCE(SUM(dedup_hits), 0) AS dedupHits FROM job_effects')
          .get();

        const workerRows = stmts.listWorkers.all();
        const workers = workerRows.map((w) => mapWorkerRow(w, now, staleAfterMs));
        const workerSummary = {
          total: workers.length,
          active: workers.filter((w) => w.status === 'active').length,
          draining: workers.filter((w) => w.status === 'draining').length,
          stale: workers.filter((w) => w.status === 'stale').length,
          stopped: workers.filter((w) => w.status === 'stopped').length,
          list: workers,
        };

        const failureRate = finishedAttempts > 0 ? Number((attemptCounts.failed / finishedAttempts).toFixed(4)) : 0;
        const retryRate = totalAttempts > 0 ? Number((retryAttempts / totalAttempts).toFixed(4)) : 0;
        const jobRetryRate = totalJobs > 0 ? Number((jobsWithRetries / totalJobs).toFixed(4)) : 0;
        const dlqRate = terminalJobs > 0 ? Number((counts.dead_letter / terminalJobs).toFixed(4)) : 0;

        return {
          driver: 'sqlite',
          generatedAt: toIso(now),
          throughput: {
            windowSec,
            windowStartIso: toIso(windowStartMs),
            windowEndIso: toIso(now),
            jobsCompletedInWindow: completedInWindow,
            jobsCompletedPerMinute,
          },
          rates: {
            failureRate,
            retryRate,
            jobRetryRate,
            dlqRate,
            formulas: {
              failureRate: 'failed_attempts / (completed_attempts + failed_attempts)',
              retryRate: 'attempts_with_attempt_number_gt_1 / total_attempts',
              jobRetryRate: 'jobs_with_attempts_gt_1 / total_jobs',
              dlqRate: 'dead_letter_jobs / (completed_jobs + dead_letter_jobs)',
            },
            denominators: {
              failedAttempts: attemptCounts.failed,
              completedAttempts: attemptCounts.completed,
              finishedAttempts,
              retryAttempts,
              totalAttempts,
              jobsWithRetries,
              totalJobs,
              deadLetterJobs: counts.dead_letter,
              terminalJobs,
            },
          },
          queue: {
            depth: counts.pending + counts.running,
            readyPending,
            scheduledBackoff,
            running: counts.running,
            completed: counts.completed,
            deadLetter: counts.dead_letter,
            total: totalJobs,
            byStatus: counts,
          },
          attempts: attemptCounts,
          recovery: {
            leaseExpiredRecovered: attemptCounts.expired_recovered,
            duplicateDeliveries,
            staleCommitRejections: attemptCounts.stale_rejected,
            gracefulReleases: attemptCounts.released,
            idempotentEffectsRecorded: effectsRow?.recorded ?? 0,
            idempotentEffectDedups: effectsRow?.dedupHits ?? 0,
          },
          workers: workerSummary,
        };
      });
    },
  };
}
