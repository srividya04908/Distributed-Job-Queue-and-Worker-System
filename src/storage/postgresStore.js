import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { ConflictError, NotFoundError } from '../errors.js';
import { computeBackoffMs } from '../utils/validation.js';
import { mapJobRow } from './sqliteStore.js';

/**
 * PostgreSQL storage adapter using FOR UPDATE SKIP LOCKED for safe concurrent
 * claiming across horizontally scaled worker processes and hosts.
 *
 * Requires the optional "pg" dependency (`npm install pg`) and a running
 * PostgreSQL 14+ instance (see docker-compose.yml).
 */
export async function createPostgresStore({ databaseUrl, ssl = false }) {
  let pgModule;
  try {
    pgModule = await import('pg');
  } catch {
    throw new Error(
      'STORE_DRIVER=postgres requires the optional "pg" package. Run "npm install pg" or use STORE_DRIVER=sqlite.'
    );
  }

  const Pool = pgModule.Pool ?? pgModule.default?.Pool;
  const pool = new Pool({
    connectionString: databaseUrl,
    ...(ssl ? { ssl: { rejectUnauthorized: false } } : {}),
  });

  const schemaPath = path.resolve(process.cwd(), 'sql', 'postgres_schema.sql');
  const schemaSql = fs.readFileSync(schemaPath, 'utf8');
  // Serialize concurrent DDL initialization across simultaneously starting containers
  const initClient = await pool.connect();
  try {
    await initClient.query('SELECT pg_advisory_lock(84729103)');
    await initClient.query(schemaSql);
  } finally {
    await initClient.query('SELECT pg_advisory_unlock(84729103)').catch(() => {});
    initClient.release();
  }

  async function withTx(fn) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  const normalizeRow = (row) => {
    if (!row) return null;
    return mapJobRow({
      ...row,
      payload_json: typeof row.payload_json === 'string' ? row.payload_json : JSON.stringify(row.payload_json),
      result_json:
        row.result_json === null || row.result_json === undefined
          ? null
          : typeof row.result_json === 'string'
            ? row.result_json
            : JSON.stringify(row.result_json),
      next_run_at: Number(row.next_run_at),
      lease_expires_at: row.lease_expires_at === null ? null : Number(row.lease_expires_at),
      created_at: Number(row.created_at),
      updated_at: Number(row.updated_at),
      started_at: row.started_at === null ? null : Number(row.started_at),
      completed_at: row.completed_at === null ? null : Number(row.completed_at),
      dead_lettered_at: row.dead_lettered_at === null ? null : Number(row.dead_lettered_at),
    });
  };

  return {
    driver: 'postgres',
    location: databaseUrl.replace(/:[^:@/]+@/, ':***@'),

    async ping() {
      const start = performance.now();
      const res = await pool.query('SELECT 1 AS ok');
      const latencyMs = Number((performance.now() - start).toFixed(2));
      return { reachable: res.rows[0]?.ok === 1, latencyMs, driver: 'postgres' };
    },

    async close() {
      await pool.end();
    },

    async enqueueJob(input, now = Date.now()) {
      return withTx(async (client) => {
        if (input.idempotencyKey) {
          const existing = await client.query('SELECT * FROM jobs WHERE idempotency_key = $1', [input.idempotencyKey]);
          if (existing.rows[0]) {
            const row = existing.rows[0];
            if (row.request_hash !== input.requestHash) {
              throw new ConflictError(
                'IDEMPOTENCY_CONFLICT',
                `Idempotency key "${input.idempotencyKey}" was already used with a different request payload.`,
                { existingJobId: row.id }
              );
            }
            return { job: normalizeRow(row), idempotentReplay: true };
          }
        }

        const id = crypto.randomUUID();
        const nextRunAt = now + (input.delayMs ?? 0);
        const inserted = await client.query(
          `INSERT INTO jobs (
             id, type, payload_json, idempotency_key, request_hash, status,
             attempts, max_attempts, backoff_base_ms, backoff_max_ms, priority,
             next_run_at, created_at, updated_at
           ) VALUES ($1,$2,$3::jsonb,$4,$5,'pending',0,$6,$7,$8,$9,$10,$11,$12)
           ON CONFLICT (idempotency_key) DO NOTHING
           RETURNING *`,
          [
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
            now,
          ]
        );

        if (!inserted.rows[0] && input.idempotencyKey) {
          const existing = await client.query('SELECT * FROM jobs WHERE idempotency_key = $1', [input.idempotencyKey]);
          const row = existing.rows[0];
          if (row.request_hash !== input.requestHash) {
            throw new ConflictError(
              'IDEMPOTENCY_CONFLICT',
              `Idempotency key "${input.idempotencyKey}" was already used with a different request payload.`,
              { existingJobId: row.id }
            );
          }
          return { job: normalizeRow(row), idempotentReplay: true };
        }

        return { job: normalizeRow(inserted.rows[0]), idempotentReplay: false };
      });
    },

    async getJob(id, { includeAttempts = true, includeEffects = false } = {}) {
      const res = await pool.query('SELECT * FROM jobs WHERE id = $1', [id]);
      if (!res.rows[0]) return null;
      const job = normalizeRow(res.rows[0]);
      if (includeAttempts) {
        const attempts = await pool.query('SELECT * FROM job_attempts WHERE job_id = $1 ORDER BY id ASC', [id]);
        job.attemptHistory = attempts.rows.map((r) => ({
          id: Number(r.id),
          jobId: r.job_id,
          attemptNumber: r.attempt_number,
          workerId: r.worker_id,
          leaseTokenPrefix: r.lease_token?.slice(0, 8) ?? null,
          status: r.status,
          error: r.error ?? null,
          isDuplicateDelivery: Boolean(r.is_duplicate_delivery),
          startedAt: new Date(Number(r.started_at)).toISOString(),
          endedAt: r.ended_at ? new Date(Number(r.ended_at)).toISOString() : null,
          durationMs: r.duration_ms === null ? null : Number(r.duration_ms),
        }));
      }
      if (includeEffects) {
        const effects = await pool.query('SELECT * FROM job_effects WHERE job_id = $1 ORDER BY recorded_at ASC', [id]);
        job.effects = effects.rows.map((e) => ({
          effectKey: e.effect_key,
          workerId: e.worker_id,
          output: e.output_json,
          dedupHits: e.dedup_hits,
          recordedAt: new Date(Number(e.recorded_at)).toISOString(),
        }));
      }
      return job;
    },

    async listJobs({ status = null, type = null, workerId = null, limit = 20, offset = 0 } = {}) {
      const clauses = [];
      const params = [];
      if (status) {
        params.push(status);
        clauses.push(`status = $${params.length}`);
      }
      if (type) {
        params.push(type);
        clauses.push(`type = $${params.length}`);
      }
      if (workerId) {
        params.push(workerId);
        clauses.push(`worker_id = $${params.length}`);
      }
      const whereSql = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
      const countRes = await pool.query(`SELECT COUNT(*)::int AS total FROM jobs ${whereSql}`, params);
      params.push(limit, offset);
      const rowsRes = await pool.query(
        `SELECT * FROM jobs ${whereSql} ORDER BY created_at DESC LIMIT $${params.length - 1} OFFSET $${params.length}`,
        params
      );
      const total = countRes.rows[0]?.total ?? 0;
      return {
        items: rowsRes.rows.map(normalizeRow),
        pagination: { total, limit, offset, hasMore: offset + rowsRes.rows.length < total },
      };
    },

    async retryDlqJob(id, { resetAttempts = true, maxAttempts = null, now = Date.now() } = {}) {
      return withTx(async (client) => {
        const existingRes = await client.query('SELECT * FROM jobs WHERE id = $1 FOR UPDATE', [id]);
        const existing = existingRes.rows[0];
        if (!existing) throw new NotFoundError('JOB_NOT_FOUND', `Job "${id}" was not found.`);
        if (existing.status !== 'dead_letter') {
          throw new ConflictError(
            'INVALID_JOB_STATE',
            `Job "${id}" is in status "${existing.status}" and cannot be retried from the DLQ.`,
            { status: existing.status }
          );
        }
        const nextAttempts = resetAttempts ? 0 : existing.attempts;
        const nextMax = maxAttempts !== null ? maxAttempts : resetAttempts ? existing.max_attempts : existing.attempts + existing.max_attempts;
        const updated = await client.query(
          `UPDATE jobs
           SET status = 'pending', attempts = $1, max_attempts = $2, next_run_at = $3,
               last_error = NULL, dlq_reason = NULL, dead_lettered_at = NULL,
               dlq_retry_count = dlq_retry_count + 1,
               worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $4
           WHERE id = $5 RETURNING *`,
          [nextAttempts, nextMax, now, now, id]
        );
        return normalizeRow(updated.rows[0]);
      });
    },

    async reapExpiredMaxAttemptJobs(now = Date.now()) {
      return withTx(async (client) => {
        const res = await client.query(
          `SELECT * FROM jobs
           WHERE status = 'running' AND lease_expires_at <= $1 AND attempts >= max_attempts
           ORDER BY lease_expires_at ASC LIMIT 25
           FOR UPDATE SKIP LOCKED`,
          [now]
        );
        const moved = [];
        for (const row of res.rows) {
          await client.query(
            `UPDATE job_attempts
             SET status = 'expired_recovered', error = 'Lease expired at max_attempts; moved to DLQ',
                 ended_at = $1, duration_ms = ($1 - started_at)
             WHERE lease_token = $2 AND status = 'claimed'`,
            [now, row.lease_token]
          );
          await client.query(
            `UPDATE jobs
             SET status = 'dead_letter', last_error = COALESCE(last_error, 'Worker lease expired after max attempts'),
                 dlq_reason = 'lease_expired_max_attempts', dead_lettered_at = $1,
                 worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $1
             WHERE id = $2`,
            [now, row.id]
          );
          moved.push(row.id);
        }
        return moved;
      });
    },

    async claimNextJob(workerId, leaseDurationMs, now = Date.now()) {
      return withTx(async (client) => {
        const exhausted = await client.query(
          `SELECT * FROM jobs
           WHERE status = 'running' AND lease_expires_at <= $1 AND attempts >= max_attempts
           ORDER BY lease_expires_at ASC LIMIT 25
           FOR UPDATE SKIP LOCKED`,
          [now]
        );
        const deadLetteredIds = [];
        for (const row of exhausted.rows) {
          await client.query(
            `UPDATE job_attempts
             SET status = 'expired_recovered', error = 'Lease expired at max_attempts; moved to DLQ',
                 ended_at = $1, duration_ms = ($1 - started_at)
             WHERE lease_token = $2 AND status = 'claimed'`,
            [now, row.lease_token]
          );
          await client.query(
            `UPDATE jobs
             SET status = 'dead_letter', last_error = COALESCE(last_error, 'Worker lease expired after max attempts'),
                 dlq_reason = 'lease_expired_max_attempts', dead_lettered_at = $1,
                 worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $1
             WHERE id = $2`,
            [now, row.id]
          );
          deadLetteredIds.push(row.id);
        }

        const candidateRes = await client.query(
          `SELECT * FROM jobs
           WHERE (status = 'pending' AND next_run_at <= $1)
              OR (status = 'running' AND lease_expires_at <= $1 AND attempts < max_attempts)
           ORDER BY priority DESC, next_run_at ASC, created_at ASC
           LIMIT 1
           FOR UPDATE SKIP LOCKED`,
          [now]
        );
        const candidate = candidateRes.rows[0];
        if (!candidate) return { claimed: null, deadLetteredIds };

        const wasExpiredRecovery = candidate.status === 'running';
        const previousWorkerId = candidate.worker_id;
        if (wasExpiredRecovery && candidate.lease_token) {
          await client.query(
            `UPDATE job_attempts
             SET status = 'expired_recovered',
                 error = $1,
                 ended_at = $2,
                 duration_ms = ($2 - started_at)
             WHERE lease_token = $3 AND status = 'claimed'`,
            [`Lease expired (held by ${previousWorkerId ?? 'unknown'}); recovered by ${workerId}`, now, candidate.lease_token]
          );
        }

        const leaseToken = crypto.randomUUID();
        const updatedRes = await client.query(
          `UPDATE jobs
           SET status = 'running', attempts = attempts + 1, worker_id = $1, lease_token = $2,
               lease_expires_at = $3, started_at = COALESCE(started_at, $4), updated_at = $4
           WHERE id = $5 RETURNING *`,
          [workerId, leaseToken, now + leaseDurationMs, now, candidate.id]
        );
        const updated = updatedRes.rows[0];
        await client.query(
          `INSERT INTO job_attempts (job_id, attempt_number, worker_id, lease_token, status, is_duplicate_delivery, started_at)
           VALUES ($1,$2,$3,$4,'claimed',$5,$6)`,
          [updated.id, updated.attempts, workerId, leaseToken, wasExpiredRecovery ? 1 : 0, now]
        );

        return {
          claimed: {
            job: normalizeRow(updated),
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
      const res = await pool.query(
        `UPDATE jobs SET lease_expires_at = $1, updated_at = $2
         WHERE id = $3 AND status = 'running' AND worker_id = $4 AND lease_token = $5`,
        [now + leaseDurationMs, now, jobId, workerId, leaseToken]
      );
      return res.rowCount > 0;
    },

    async completeJob(jobId, workerId, leaseToken, result, now = Date.now()) {
      return withTx(async (client) => {
        const res = await client.query(
          `UPDATE jobs
           SET status = 'completed', result_json = $1::jsonb, last_error = NULL,
               worker_id = NULL, lease_token = NULL, lease_expires_at = NULL,
               completed_at = $2, updated_at = $2
           WHERE id = $3 AND status = 'running' AND worker_id = $4 AND lease_token = $5
           RETURNING *`,
          [JSON.stringify(result ?? null), now, jobId, workerId, leaseToken]
        );
        if (!res.rows[0]) {
          await client.query(
            `UPDATE job_attempts
             SET status = 'stale_rejected', error = 'Lease no longer active at completion',
                 ended_at = $1, duration_ms = ($1 - started_at)
             WHERE lease_token = $2 AND status = 'claimed'`,
            [now, leaseToken]
          );
          return { ok: false, reason: 'stale_lease' };
        }
        await client.query(
          `UPDATE job_attempts SET status = 'completed', ended_at = $1, duration_ms = ($1 - started_at)
           WHERE lease_token = $2 AND status = 'claimed'`,
          [now, leaseToken]
        );
        await client.query('UPDATE workers SET jobs_completed = jobs_completed + 1 WHERE worker_id = $1', [workerId]);
        return { ok: true, job: normalizeRow(res.rows[0]) };
      });
    },

    async failJob(jobId, workerId, leaseToken, errorMessage, now = Date.now()) {
      return withTx(async (client) => {
        const curRes = await client.query('SELECT * FROM jobs WHERE id = $1 FOR UPDATE', [jobId]);
        const current = curRes.rows[0];
        if (!current || current.status !== 'running' || current.worker_id !== workerId || current.lease_token !== leaseToken) {
          await client.query(
            `UPDATE job_attempts
             SET status = 'stale_rejected', error = $1, ended_at = $2, duration_ms = ($2 - started_at)
             WHERE lease_token = $3 AND status = 'claimed'`,
            [`Stale lease at fail: ${errorMessage}`, now, leaseToken]
          );
          return { ok: false, reason: 'stale_lease' };
        }
        await client.query(
          `UPDATE job_attempts SET status = 'failed', error = $1, ended_at = $2, duration_ms = ($2 - started_at)
           WHERE lease_token = $3 AND status = 'claimed'`,
          [errorMessage, now, leaseToken]
        );
        await client.query('UPDATE workers SET jobs_failed = jobs_failed + 1 WHERE worker_id = $1', [workerId]);

        if (current.attempts >= current.max_attempts) {
          const updated = await client.query(
            `UPDATE jobs SET status = 'dead_letter', last_error = $1, dlq_reason = 'max_attempts_exceeded',
                 dead_lettered_at = $2, worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $2
             WHERE id = $3 RETURNING *`,
            [errorMessage, now, jobId]
          );
          return { ok: true, outcome: 'dead_letter', job: normalizeRow(updated.rows[0]) };
        }

        const retryDelayMs = computeBackoffMs(current.attempts, current.backoff_base_ms, current.backoff_max_ms);
        const nextRunAt = now + retryDelayMs;
        const updated = await client.query(
          `UPDATE jobs SET status = 'pending', last_error = $1, next_run_at = $2,
               worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $3
           WHERE id = $4 RETURNING *`,
          [errorMessage, nextRunAt, now, jobId]
        );
        return {
          ok: true,
          outcome: 'retry_scheduled',
          retryDelayMs,
          nextRunAt: new Date(nextRunAt).toISOString(),
          job: normalizeRow(updated.rows[0]),
        };
      });
    },

    async releaseJob(jobId, workerId, leaseToken, reason = 'worker_shutdown', { preserveAttempt = true, now = Date.now() } = {}) {
      return withTx(async (client) => {
        const res = await client.query(
          preserveAttempt
            ? `UPDATE jobs SET status = 'pending', attempts = GREATEST(0, attempts - 1), next_run_at = $1,
                   worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $1
               WHERE id = $2 AND status = 'running' AND worker_id = $3 AND lease_token = $4 RETURNING *`
            : `UPDATE jobs SET status = 'pending', next_run_at = $1,
                   worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = $1
               WHERE id = $2 AND status = 'running' AND worker_id = $3 AND lease_token = $4 RETURNING *`,
          [now, jobId, workerId, leaseToken]
        );
        if (!res.rows[0]) {
          await client.query(
            `UPDATE job_attempts SET status = 'stale_rejected', error = $1, ended_at = $2, duration_ms = ($2 - started_at)
             WHERE lease_token = $3 AND status = 'claimed'`,
            [`Stale lease at release: ${reason}`, now, leaseToken]
          );
          return { ok: false, reason: 'stale_lease' };
        }
        await client.query(
          `UPDATE job_attempts SET status = 'released', error = $1, ended_at = $2, duration_ms = ($2 - started_at)
           WHERE lease_token = $3 AND status = 'claimed'`,
          [reason, now, leaseToken]
        );
        return { ok: true, job: normalizeRow(res.rows[0]) };
      });
    },

    async recordEffect(jobId, effectKey, workerId, leaseToken, output, now = Date.now()) {
      return withTx(async (client) => {
        const res = await client.query(
          `INSERT INTO job_effects (job_id, effect_key, worker_id, lease_token, output_json, dedup_hits, recorded_at)
           VALUES ($1,$2,$3,$4,$5::jsonb,0,$6)
           ON CONFLICT (job_id, effect_key) DO NOTHING`,
          [jobId, effectKey, workerId, leaseToken, JSON.stringify(output ?? null), now]
        );
        if (res.rowCount > 0) return { deduplicated: false, output, originalWorkerId: workerId };
        await client.query(
          'UPDATE job_effects SET dedup_hits = dedup_hits + 1 WHERE job_id = $1 AND effect_key = $2',
          [jobId, effectKey]
        );
        const existing = await client.query('SELECT * FROM job_effects WHERE job_id = $1 AND effect_key = $2', [jobId, effectKey]);
        return {
          deduplicated: true,
          output: existing.rows[0]?.output_json ?? output,
          originalWorkerId: existing.rows[0]?.worker_id ?? null,
          dedupHits: existing.rows[0]?.dedup_hits ?? 1,
        };
      });
    },

    async heartbeatWorker({ workerId, pid, host, status, concurrency, activeJobs }, now = Date.now()) {
      await pool.query(
        `INSERT INTO workers (worker_id, pid, host, status, concurrency, active_jobs, jobs_completed, jobs_failed, started_at, last_heartbeat_at, stopped_at)
         VALUES ($1,$2,$3,$4,$5,$6,0,0,$7,$7,NULL)
         ON CONFLICT (worker_id) DO UPDATE SET
           pid = EXCLUDED.pid, host = EXCLUDED.host, status = EXCLUDED.status,
           concurrency = EXCLUDED.concurrency, active_jobs = EXCLUDED.active_jobs,
           last_heartbeat_at = EXCLUDED.last_heartbeat_at,
           stopped_at = CASE WHEN EXCLUDED.status = 'stopped' THEN EXCLUDED.last_heartbeat_at ELSE NULL END`,
        [workerId, pid ?? null, host, status, concurrency, activeJobs, now]
      );
    },

    async getMetrics({ windowSec = 60, staleAfterMs = 6000, now = Date.now() } = {}) {
      const windowStartMs = now - windowSec * 1000;
      const statusRows = (await pool.query('SELECT status, COUNT(*)::int AS count FROM jobs GROUP BY status')).rows;
      const counts = { pending: 0, running: 0, completed: 0, dead_letter: 0 };
      for (const r of statusRows) counts[r.status] = r.count;

      const readyPending = (await pool.query("SELECT COUNT(*)::int AS count FROM jobs WHERE status = 'pending' AND next_run_at <= $1", [now])).rows[0]?.count ?? 0;
      const scheduledBackoff = Math.max(0, counts.pending - readyPending);
      const totalJobs = counts.pending + counts.running + counts.completed + counts.dead_letter;

      const completedInWindow = (
        await pool.query(
          "SELECT COUNT(*)::int AS count FROM jobs WHERE status = 'completed' AND completed_at >= $1 AND completed_at <= $2",
          [windowStartMs, now]
        )
      ).rows[0]?.count ?? 0;

      const attemptRows = (await pool.query('SELECT status, COUNT(*)::int AS count FROM job_attempts GROUP BY status')).rows;
      const attemptCounts = { claimed: 0, completed: 0, failed: 0, released: 0, expired_recovered: 0, stale_rejected: 0 };
      for (const r of attemptRows) attemptCounts[r.status] = r.count;

      const totalAttempts = Object.values(attemptCounts).reduce((a, b) => a + b, 0);
      const retryAttempts = (await pool.query('SELECT COUNT(*)::int AS count FROM job_attempts WHERE attempt_number > 1')).rows[0]?.count ?? 0;
      const duplicateDeliveries = (await pool.query('SELECT COUNT(*)::int AS count FROM job_attempts WHERE is_duplicate_delivery = 1')).rows[0]?.count ?? 0;
      const jobsWithRetries = (await pool.query('SELECT COUNT(*)::int AS count FROM jobs WHERE attempts > 1')).rows[0]?.count ?? 0;
      const effectsRow = (await pool.query('SELECT COUNT(*)::int AS recorded, COALESCE(SUM(dedup_hits), 0)::int AS dedup_hits FROM job_effects')).rows[0];

      const finishedAttempts = attemptCounts.completed + attemptCounts.failed;
      const terminalJobs = counts.completed + counts.dead_letter;

      const workerRows = (await pool.query('SELECT * FROM workers ORDER BY started_at ASC')).rows;
      const workers = workerRows.map((w) => {
        const ageMs = Math.max(0, now - Number(w.last_heartbeat_at));
        const effectiveStatus = w.status === 'active' && ageMs > staleAfterMs ? 'stale' : w.status;
        return {
          workerId: w.worker_id,
          pid: w.pid,
          host: w.host,
          status: effectiveStatus,
          reportedStatus: w.status,
          healthy: (w.status === 'active' || w.status === 'draining') && ageMs <= staleAfterMs,
          concurrency: w.concurrency,
          activeJobs: w.active_jobs,
          jobsCompleted: w.jobs_completed,
          jobsFailed: w.jobs_failed,
          startedAt: new Date(Number(w.started_at)).toISOString(),
          lastHeartbeatAt: new Date(Number(w.last_heartbeat_at)).toISOString(),
          heartbeatAgeMs: ageMs,
          stoppedAt: w.stopped_at ? new Date(Number(w.stopped_at)).toISOString() : null,
        };
      });

      return {
        driver: 'postgres',
        generatedAt: new Date(now).toISOString(),
        throughput: {
          windowSec,
          windowStartIso: new Date(windowStartMs).toISOString(),
          windowEndIso: new Date(now).toISOString(),
          jobsCompletedInWindow: completedInWindow,
          jobsCompletedPerMinute: Number(((completedInWindow / windowSec) * 60).toFixed(2)),
        },
        rates: {
          failureRate: finishedAttempts > 0 ? Number((attemptCounts.failed / finishedAttempts).toFixed(4)) : 0,
          retryRate: totalAttempts > 0 ? Number((retryAttempts / totalAttempts).toFixed(4)) : 0,
          jobRetryRate: totalJobs > 0 ? Number((jobsWithRetries / totalJobs).toFixed(4)) : 0,
          dlqRate: terminalJobs > 0 ? Number((counts.dead_letter / terminalJobs).toFixed(4)) : 0,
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
          idempotentEffectDedups: effectsRow?.dedup_hits ?? 0,
        },
        workers: {
          total: workers.length,
          active: workers.filter((w) => w.status === 'active').length,
          draining: workers.filter((w) => w.status === 'draining').length,
          stale: workers.filter((w) => w.status === 'stale').length,
          stopped: workers.filter((w) => w.status === 'stopped').length,
          list: workers,
        },
      };
    },
  };
}
