# Distributed Job Queue and Worker System

**Live Demo (Render):** [https://queueops-api.onrender.com](https://queueops-api.onrender.com)

> **Note:** Hosted on Render's free tier — the first request after inactivity may take ~30–50 seconds while the service wakes up.

A runnable, durable REST job queue API, multi-process worker pool, and built-in **QueueOps** observability dashboard implemented in Node.js 22+. Ready for one-click cloud deployment on **Render** (`render.yaml`), **Docker Compose** (PostgreSQL 16), or zero-dependency local **SQLite WAL**.

## Screenshots

### Overview Dashboard (Live PostgreSQL 16 + Worker Pool)
![QueueOps Overview Dashboard](docs/screenshots/overview.png)

### Lease-Expiry Recovery & Idempotent Effect Deduplication
![Job Detail Drawer showing expired lease recovery and duplicate delivery deduplication](docs/screenshots/job-recovery-drawer.png)

### Dead-Letter Queue (DLQ) with One-Click Retry
![Dead-Letter Queue Table](docs/screenshots/dlq.png)

## Features

- **Built-in Ops Dashboard** served directly from the API server at `http://127.0.0.1:3000/` (`public/index.html`, `styles.css`, `app.js` — zero frontend build step or extra container): live KPI metrics, queue status breakdown, worker pool health, filterable jobs table, job detail drawer with attempt/effect audit trails, one-click DLQ retry, and an interactive job submission form with presets and idempotency testing.
- **REST API** to submit jobs, inspect status/results, list with filters and pagination, manage the dead-letter queue (DLQ), check store health, and read live metrics.
- **Idempotent submission** via `Idempotency-Key` header or `idempotencyKey` body field with canonical SHA-256 request hashing (`200 OK` on identical replay, `409 Conflict` on mismatched payload reuse).
- **Durable backing store** with pluggable drivers:
  - **SQLite WAL (default, verified locally)** via Node.js 22's built-in `node:sqlite` (`PRAGMA journal_mode = WAL`, `PRAGMA synchronous = FULL`, `PRAGMA busy_timeout = 10000`, `BEGIN IMMEDIATE` write-lock transactions with busy retry).
  - **PostgreSQL adapter** (`STORE_DRIVER=postgres`) using `FOR UPDATE SKIP LOCKED` and ready-to-run `docker-compose.yml`.
- **Atomic concurrent claiming** across multiple OS worker processes and concurrency slots so two workers never hold the same active claim simultaneously.
- **Lease/visibility timeouts & fencing tokens**: every claim mints a unique `lease_token`. Active workers renew leases periodically. After expiry, another worker recovers the job; stale/zombie commits are rejected with `stale_lease`.
- **Exponential backoff & DLQ**: failed jobs retry with deterministic exponential backoff (`min(backoffMaxMs, backoffBaseMs * 2^(attempt - 1))`). Exhausted jobs (and expired leases at `max_attempts`) transition to `dead_letter` with inspect and retry endpoints.
- **Graceful shutdown** (`SIGINT`/`SIGTERM`): stops claiming new jobs, drains in-flight work up to `WORKER_SHUTDOWN_TIMEOUT_MS`, and safely releases unfinished jobs back to `pending` while preserving retry attempt budgets.
- **Structured JSON logging** with `jobId`/`workerId` correlation and automatic payload/secret redaction.

## Architecture

```text
Client / Producer
       |
       v
REST API Server (src/api/server.js)
       |
       v
Durable Store (src/storage/)
  - sqliteStore.js   (default: node:sqlite WAL + BEGIN IMMEDIATE)
  - postgresStore.js (optional: pg + FOR UPDATE SKIP LOCKED)
  Tables: jobs, job_attempts, job_effects, workers
       ^
       |  atomic claim / renew lease / complete / fail / release / heartbeat
Worker Pool (src/worker/worker.js, multiple OS processes)
       |
       v
Job Handlers (src/handlers/builtinHandlers.js)
  - text.transform, math.compute, flaky.simulated, slow.idempotent, always.fail
```

### Directory Layout

```text
distributed-job-queue/
  package.json
  .env.example
  Dockerfile
  docker-compose.yml
  sql/postgres_schema.sql
  scripts/check-syntax.js
  src/
    config.js
    errors.js
    logger.js
    utils/validation.js
    storage/
      index.js
      sqliteStore.js
      postgresStore.js
    handlers/
      index.js
      builtinHandlers.js
    api/server.js
    worker/worker.js
    cli/
      api.js
      worker.js
      cluster.js
      loadDemo.js
      workerKillDemo.js
  tests/
    helpers.js
    api-and-idempotency.test.js
    concurrency-and-claims.test.js
    retries-and-dlq.test.js
    recovery-and-shutdown.test.js
    postgres-contract.test.js
```

## Backing Store Choice & Tradeoffs

**PostgreSQL** is ideal for multi-host production deployments because `SELECT ... FOR UPDATE SKIP LOCKED` allows horizontal worker scaling with minimal lock contention across machines. A PostgreSQL adapter (`src/storage/postgresStore.js`), SQL schema (`sql/postgres_schema.sql`), and `docker-compose.yml` are included.

**SQLite (WAL mode)** is the default zero-dependency local driver using Node.js 22's built-in `node:sqlite`. Both **SQLite WAL** (local Node.js processes) and **PostgreSQL 16** (Docker Compose with 3 worker replicas) have been verified live end-to-end.

## Delivery Guarantee

This system provides **at-least-once delivery** — it intentionally does **not** claim exactly-once execution.

- **Submission deduplication**: `idempotency_key` prevents duplicate job records on API retries.
- **No simultaneous duplicate active claims**: atomic claiming plus `lease_token` fencing ensures only one worker owns the active lease at any moment.
- **Why duplicate execution can still happen**: if a worker executes a handler side effect and crashes *before* committing `status = 'completed'`, the lease expires and another worker re-claims and re-runs the job.
- **Safe duplicate handling**: handlers receive `ctx.recordEffect(effectKey, output)`, which persists outputs in `job_effects` keyed by `(job_id, effect_key)` (`ON CONFLICT DO NOTHING`). On duplicate delivery, `recordEffect` returns `{ deduplicated: true, output, originalWorkerId }` and increments `dedup_hits` for observability.

## Recovery & Graceful Shutdown

- **Lease renewal**: while executing a job, a worker renews its lease every `max(100ms, floor(leaseDurationMs / 3))`. If renewal fails (lease lost), the worker aborts its local `AbortController`.
- **Crash recovery**: when a worker crashes (`SIGKILL`) or stalls without renewing, its lease expires at `lease_expires_at`. Another worker atomically re-claims the job, marks the old `job_attempts` row `expired_recovered`, increments `attempts`, issues a new `lease_token`, and sets `is_duplicate_delivery = 1`.
- **Expired max-attempt reaping**: if an expired running job already reached `attempts >= max_attempts`, claiming workers move it straight to `dead_letter` (`dlq_reason = 'lease_expired_max_attempts'`).
- **Stale/zombie fencing**: `completeJob`, `failJob`, and `releaseJob` check `status = 'running' AND worker_id = ? AND lease_token = ?`. Late commits from a previously stalled worker are rejected and audited as `stale_rejected`.
- **Graceful shutdown**: on `SIGINT`/`SIGTERM`, workers stop polling, update status to `draining`, wait up to `WORKER_SHUTDOWN_TIMEOUT_MS` for active jobs to finish, abort remaining jobs, and release them back to `pending` (`next_run_at = now`) with `attempts` decremented so graceful deploys do not burn retry budgets.

## Built-in Job Handlers

| Type | Purpose | Key Payload Fields |
|---|---|---|
| `text.transform` | Deterministic string transforms (records idempotent effect) | `text`, `operation` (`uppercase`, `lowercase`, `reverse`, `slugify`, `titlecase`, `word_count`), optional `delayMs` |
| `math.compute` | Deterministic computation | `task` (`fibonacci`, `prime_count`, `sum_squares`, `stats`), task args, optional `delayMs` |
| `flaky.simulated` | Fails deterministically or probabilistically to exercise backoff/retries | `failTimes`, `failRate`, `label`, `errorMessage`, optional `delayMs` |
| `slow.idempotent` | Long-running job for shutdown & crash-recovery experiments | `durationMs`, `effectKey`, `label`, `recordBeforeSleep`, `ignoreAbort` |
| `always.fail` | Always throws to exercise DLQ transitions | `errorMessage`, optional `delayMs` |

## REST API Reference

All responses follow a consistent JSON envelope:
- Success: `{ "ok": true, "data": ... }`
- Error: `{ "ok": false, "error": { "code": "...", "message": "...", "details": ... } }`

| Method & Path | Description | Status Codes |
|---|---|---|
| `GET /health` | Checks durable backing store connectivity and latency | `200`, `503` |
| `GET /handlers` | Lists registered job handlers | `200` |
| `POST /jobs` | Submit a job (supports `Idempotency-Key` header or `idempotencyKey` body field) | `201`, `200` (replay), `400`, `409` (conflict) |
| `GET /jobs/:id` | Get job status, attempts, result/error, next retry time (`?includeAttempts=true&includeEffects=true`) | `200`, `404` |
| `GET /jobs` | List jobs with filters (`status`, `type`, `workerId`) and pagination (`limit=1..100`, `offset>=0`) | `200`, `400` |
| `GET /dlq` | List dead-lettered jobs (`type`, `limit`, `offset`) | `200`, `400` |
| `GET /dlq/:id` | Inspect one dead-lettered job with attempt history and recorded effects | `200`, `404` |
| `POST /dlq/:id/retry` | Re-queue a dead-lettered job (`{ "resetAttempts": true, "maxAttempts": 3 }`) | `200`, `404`, `409` |
| `GET /metrics` | Service, queue, recovery, and worker metrics (`?windowSec=60`) | `200`, `400` |

### Quick API Examples

```powershell
# Health check
curl http://127.0.0.1:3000/health

# Submit an idempotent job
curl -X POST http://127.0.0.1:3000/jobs `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: demo-job-1" `
  -d '{"type":"text.transform","payload":{"text":"Hello Distributed Queue","operation":"slugify"}}'

# Get status and result
curl http://127.0.0.1:3000/jobs/<JOB_ID>

# List pending jobs
curl "http://127.0.0.1:3000/jobs?status=pending&limit=20&offset=0"

# Inspect DLQ and retry a job
curl http://127.0.0.1:3000/dlq
curl -X POST http://127.0.0.1:3000/dlq/<JOB_ID>/retry -H "Content-Type: application/json" -d '{"resetAttempts":true}'

# Metrics over a 60-second window
curl "http://127.0.0.1:3000/metrics?windowSec=60"
```

## Configuration

Copy `.env.example` or export environment variables directly:

| Variable | Default | Description |
|---|---|---|
| `STORE_DRIVER` | `sqlite` | `sqlite` or `postgres` |
| `SQLITE_PATH` | `./data/queue.sqlite` | Disk path for SQLite WAL database |
| `DATABASE_URL` | `postgres://queue:queue@localhost:5432/jobqueue` | PostgreSQL connection string when `STORE_DRIVER=postgres` |
| `DATABASE_SSL` | `false` (`true` if `PGSSLMODE=require`) | Enable SSL for managed PostgreSQL (e.g. Render) |
| `PORT` / `API_PORT` | `3000` | Server bind port (`PORT` takes precedence on PaaS hosts like Render) |
| `API_HOST` | `127.0.0.1` (`0.0.0.0` when `PORT`/`RENDER` is set) | API bind address |
| `RUN_EMBEDDED_WORKERS` | `false` | When `true`, starts worker instances inside the API process (used for Render free tier) |
| `EMBEDDED_WORKER_COUNT` | `2` | Number of embedded workers when `RUN_EMBEDDED_WORKERS=true` |
| `WORKER_ID` | auto-generated | Explicit worker identifier |
| `WORKER_CONCURRENCY` | `2` | Concurrent job slots per worker process |
| `WORKER_POLL_INTERVAL_MS` | `150` | Idle poll interval (with small jitter) |
| `WORKER_HEARTBEAT_INTERVAL_MS` | `floor(lease / 3)` | Worker heartbeat cadence |
| `WORKER_STALE_AFTER_MS` | `max(3000, hb * 4)` | Heartbeat age before worker is marked `stale` |
| `WORKER_SHUTDOWN_TIMEOUT_MS` | `5000` | Graceful drain timeout before aborting/releasing in-flight jobs |
| `LEASE_DURATION_MS` | `5000` | Visibility/lease timeout for claimed jobs |
| `DEFAULT_MAX_ATTEMPTS` | `3` | Default attempt limit before DLQ transition |
| `DEFAULT_BACKOFF_BASE_MS` | `300` | Exponential backoff base delay |
| `DEFAULT_BACKOFF_MAX_MS` | `15000` | Exponential backoff maximum cap |
| `METRICS_WINDOW_SEC` | `60` | Default throughput measurement window |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`, or `silent` |

## Deploy on Render (Blueprint — Free Tier Ready)

**Deployed instance:** [https://queueops-api.onrender.com](https://queueops-api.onrender.com) (Health: [`/health`](https://queueops-api.onrender.com/health) · Metrics: [`/metrics?windowSec=60`](https://queueops-api.onrender.com/metrics?windowSec=60))

This repository includes [render.yaml](render.yaml) for one-click cloud deployment:

1. Push this repo to GitHub.
2. In the **Render Dashboard**, click **New → Blueprint** and select `Distributed-Job-Queue-and-Worker-System`.
3. Render automatically provisions:
   - **`queueops-db`**: Managed PostgreSQL 16 database (`plan: free`).
   - **`queueops-api`**: Node 22 Web Service (`plan: free`) serving the REST API + **QueueOps Ops Dashboard** at `https://<your-service>.onrender.com/`, with `DATABASE_SSL=true`, `healthCheckPath: /health`, and `RUN_EMBEDDED_WORKERS=true` (2 embedded workers so everything runs on the free tier).
4. **Optional horizontal worker scaling (paid plan)**: To run dedicated Background Worker instances instead of embedded workers, set `RUN_EMBEDDED_WORKERS=false` on `queueops-api` and uncomment the `queueops-worker` block in `render.yaml`.

> **Note:** On Render's free tier, web services spin down after inactivity (waking up on the next HTTP request) and free PostgreSQL databases expire after 30 days unless upgraded.

## Setup & Running Locally

### Prerequisites
- **Default SQLite mode**: Node.js `>=22.5.0` (verified on `v22.16.0`). No external installs required.
- **PostgreSQL mode**: `npm install pg` and PostgreSQL 14+ (or Docker Compose).

### Run API + 3 Worker Processes (Default SQLite WAL)

```powershell
cd "C:\Users\Gunji Srividhya\.gemini\antigravity\scratch\distributed-job-queue"
npm run build
npm run start:cluster
```

Or start processes individually in separate terminals:

```powershell
npm run start:api
$env:WORKER_ID="worker-1"; npm run start:worker
$env:WORKER_ID="worker-2"; npm run start:worker
```

### Run with Docker Compose (PostgreSQL 16 + API + 3 Worker Replicas)

```powershell
docker compose up --build
```

## Automated Tests

```powershell
npm run build
npm test
```

Tests cover:
1. Health endpoint and store reachability.
2. Job submission, header/body idempotency-key replay, and `409` conflicting reuse.
3. Invalid requests (`400`), missing jobs (`404`), status filtering, and pagination.
4. Durability across API server and store restarts.
5. Atomic concurrent claiming (30 simultaneous claims against 18 jobs) without duplicate active claims.
6. Multiple real OS worker processes sharing SQLite WAL concurrently.
7. Exponential backoff retry timing and attempt limits.
8. DLQ transition, inspection, retry, and invalid state (`409`) handling.
9. Lease-expiry recovery, duplicate-delivery detection, `job_effects` deduplication, and stale/zombie commit fencing rejection.
10. Expired lease at `max_attempts` transitioning directly to DLQ.
11. Graceful shutdown completing short jobs and releasing long jobs on timeout with attempt budgets preserved.
12. Standalone idle worker survival across empty poll cycles.
13. PostgreSQL schema contract, config validation, and log secret redaction.

## Metrics Definitions

`GET /metrics?windowSec=60` exposes:

- **Throughput**: `jobsCompletedPerMinute = (jobsCompletedInWindow / windowSec) * 60`
- **Attempt failure rate**: `failed_attempts / (completed_attempts + failed_attempts)`
- **Attempt retry rate**: `attempts_with_attempt_number_gt_1 / total_attempts`
- **Job retry rate**: `jobs_with_attempts_gt_1 / total_jobs`
- **DLQ rate**: `dead_letter_jobs / (completed_jobs + dead_letter_jobs)`
- **Queue depth & counts**: `depth = pending + running`, `readyPending`, `scheduledBackoff`, `byStatus`
- **Recovery counters**: `leaseExpiredRecovered`, `duplicateDeliveries`, `staleCommitRejections`, `gracefulReleases`, `idempotentEffectsRecorded`, `idempotentEffectDedups`
- **Workers**: counts by effective status (`active`, `draining`, `stale`, `stopped`) and per-worker heartbeat health/counters

## Observed Measurements

The numbers below were recorded directly by running `npm run demo:load` and `npm run demo:kill` on this machine (Node.js v22.16.0, Windows, SQLite WAL store).

### Load & Metrics Experiment (`npm run demo:load`)

Workload: 40 total jobs (32 normal `text.transform`/`math.compute`, 6 `flaky.simulated` failing once, 2 `always.fail` with `maxAttempts: 2`) across 3 worker processes (`WORKER_CONCURRENCY=2` each):

- Elapsed drain time: **`2.212s`**
- Effective throughput over elapsed run: **`1030.74 jobs/min`** (`38 completed / 2.212s * 60`)
- API 60s window throughput (`windowSec=60`): **`38 jobs/min`** (38 completed within the trailing 60-second window)
- Final queue counts: `pending: 0`, `running: 0`, `completed: 38`, `dead_letter: 2` (`total: 40`)
- Attempt counts: `completed: 38`, `failed: 10`, `total: 48` (`8` retry attempts across `8` jobs)
- Observed rates:
  - `failureRate`: **`0.2083`** (`10 / 48`)
  - `retryRate`: **`0.1667`** (`8 / 48`)
  - `jobRetryRate`: **`0.2`** (`8 / 40`)
  - `dlqRate`: **`0.05`** (`2 / 40`)
- Per-worker distribution: `load-worker-1` completed 6 / failed 3, `load-worker-2` completed 22 / failed 2, `load-worker-3` completed 10 / failed 5 (all `active` and `healthy: true`).
- Duplicates / recoveries during normal load: `0` lease recoveries, `0` duplicate deliveries, `0` stale rejections.

### Deliberate Worker-Stop (`SIGKILL`) Experiment (`npm run demo:kill`)

Procedure:
1. Start API and `worker-victim` (with `LEASE_DURATION_MS=1200`, `DISABLE_LEASE_RENEWAL=true` to simulate a hard crash mid-job).
2. Submit 4 fast `text.transform` jobs and wait for completion.
3. Submit 2 slow `slow.idempotent` jobs (`durationMs: 2500`, `recordBeforeSleep: true`, `ignoreAbort: true`).
4. Wait until `worker-victim` holds both in-flight jobs and records their effects, then terminate it immediately with `SIGKILL`.
5. Start `worker-survivor` and wait for lease expiry recovery and completion.

Observed results:
- Completed before stop: **`4`**
- In-flight when killed: **`2`**
- Killed worker status after heartbeat expiry: `worker-victim` (`status: "stale"`, `healthy: false`, `jobsCompleted: 4`)
- Recovery + completion wait time: **`3617ms`** (`~1200ms` lease expiry + `2500ms` execution)
- Final queue counts: `pending: 0`, `running: 0`, `completed: 6`, `dead_letter: 0`
- Attempt status counts: `completed: 6`, `expired_recovered: 2`, `failed: 0`, `stale_rejected: 0`
- Recovery & duplicate counters:
  - `leaseExpiredRecovered`: **`2`**
  - `duplicateDeliveries`: **`2`** (expected at-least-once behavior!)
  - `idempotentEffectsRecorded`: **`6`**
  - `idempotentEffectDedups`: **`2`** (both recovered jobs saw `deduplicated: true` on `worker-survivor`, returning the original effect recorded once by `worker-victim`, with `dedupHits: 1` per job)
- Surviving worker: `worker-survivor` (`status: "active"`, `healthy: true`, `jobsCompleted: 2`).

### PostgreSQL 16 + Docker Compose Live Verification (`docker compose up --build -d`)

Stack: `postgres:16-alpine` (healthy), `api` (healthy on `http://127.0.0.1:3000`, `driver: "postgres"`), and 3 `worker` container replicas (`WORKER_CONCURRENCY=2`, `LEASE_DURATION_MS=5000`).

- **Idempotency**: `POST /jobs` returned `201` (new), `200` (`idempotentReplay: true`, same `jobId`), and `409` (`IDEMPOTENCY_CONFLICT` on mismatched payload).
- **Mixed workload (26 jobs: 20 normal, 4 `flaky.simulated`, 2 `always.fail`)**:
  - Elapsed drain time: **`2.551s`** (`564.48 jobs/min` effective over elapsed run; **`24 jobs/min`** in trailing 60s window)
  - Final queue counts: `completed: 24`, `dead_letter: 2`, `pending: 0`, `running: 0`
  - Rates: `failureRate: 0.25` (`8 / 32`), `retryRate: 0.1875` (`6 / 32`), `jobRetryRate: 0.2308` (`6 / 26`), `dlqRate: 0.0769` (`2 / 26`)
  - Per-worker completed/failed across 3 container replicas: `6 / 0`, `9 / 5`, `9 / 3` (all active & healthy)
  - Duplicates during normal load: `0`
- **DLQ retry**: `POST /dlq/:id/retry` returned `200`; job re-ran and returned to `dead_letter` with `dlqRetryCount: 1`.
- **Live `docker kill` recovery experiment**:
  - Killed `distributed-job-queue-worker-3` (`worker-a90cb46a65d2-1-6b0bf5`) mid-flight on a `slow.idempotent` job (`durationMs: 3500`, `recordBeforeSleep: true`, `ignoreAbort: true`).
  - Surviving container `distributed-job-queue-worker-2` (`worker-ed32cdda1251-1-ff8dc7`) recovered the expired lease and completed the job in **`10142ms`** after kill.
  - Result: `attempts: 2` (attempt 1 `expired_recovered`, attempt 2 `completed` with `isDuplicateDelivery: true`), `deduplicated: true`, `originalEffectWorker: worker-a90cb46a65d2-1-6b0bf5`, `effectDedupHits: 1`.
  - Restarted `distributed-job-queue-worker-3` to return all 5 containers to healthy running state.
