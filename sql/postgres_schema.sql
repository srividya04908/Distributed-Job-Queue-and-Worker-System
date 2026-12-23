-- PostgreSQL schema for Distributed Job Queue and Worker System
-- Uses row-level locking with FOR UPDATE SKIP LOCKED for safe concurrent claiming.

CREATE TABLE IF NOT EXISTS jobs (
  id                TEXT PRIMARY KEY,
  type              TEXT NOT NULL,
  payload_json      JSONB NOT NULL DEFAULT '{}'::jsonb,
  idempotency_key   TEXT UNIQUE,
  request_hash      TEXT,
  status            TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'dead_letter')),
  attempts          INTEGER NOT NULL DEFAULT 0,
  max_attempts      INTEGER NOT NULL DEFAULT 3,
  backoff_base_ms   INTEGER NOT NULL DEFAULT 300,
  backoff_max_ms    INTEGER NOT NULL DEFAULT 15000,
  priority          INTEGER NOT NULL DEFAULT 0,
  result_json       JSONB,
  last_error        TEXT,
  next_run_at       BIGINT NOT NULL,
  worker_id         TEXT,
  lease_token       TEXT,
  lease_expires_at  BIGINT,
  created_at        BIGINT NOT NULL,
  updated_at        BIGINT NOT NULL,
  started_at        BIGINT,
  completed_at      BIGINT,
  dead_lettered_at  BIGINT,
  dlq_reason        TEXT,
  dlq_retry_count   INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_jobs_claim_pending
  ON jobs (status, priority DESC, next_run_at ASC, created_at ASC)
  WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_jobs_claim_expired
  ON jobs (status, lease_expires_at ASC)
  WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_jobs_status_created
  ON jobs (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_completed_at
  ON jobs (completed_at DESC)
  WHERE status = 'completed';

CREATE TABLE IF NOT EXISTS job_attempts (
  id                    BIGSERIAL PRIMARY KEY,
  job_id                TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  attempt_number        INTEGER NOT NULL,
  worker_id             TEXT NOT NULL,
  lease_token           TEXT NOT NULL UNIQUE,
  status                TEXT NOT NULL CHECK (status IN ('claimed', 'completed', 'failed', 'released', 'expired_recovered', 'stale_rejected')),
  error                 TEXT,
  is_duplicate_delivery SMALLINT NOT NULL DEFAULT 0,
  started_at            BIGINT NOT NULL,
  ended_at              BIGINT,
  duration_ms           BIGINT
);

CREATE INDEX IF NOT EXISTS idx_job_attempts_job_id ON job_attempts (job_id, id ASC);
CREATE INDEX IF NOT EXISTS idx_job_attempts_status ON job_attempts (status, started_at DESC);

CREATE TABLE IF NOT EXISTS job_effects (
  job_id       TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  effect_key   TEXT NOT NULL,
  worker_id    TEXT NOT NULL,
  lease_token  TEXT NOT NULL,
  output_json  JSONB NOT NULL,
  dedup_hits   INTEGER NOT NULL DEFAULT 0,
  recorded_at  BIGINT NOT NULL,
  PRIMARY KEY (job_id, effect_key)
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
  started_at         BIGINT NOT NULL,
  last_heartbeat_at  BIGINT NOT NULL,
  stopped_at         BIGINT
);
