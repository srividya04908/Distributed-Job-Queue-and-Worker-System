import crypto from 'node:crypto';
import os from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';

export function createWorker({
  store,
  handlers,
  config,
  logger,
  workerId = process.env.WORKER_ID || `worker-${os.hostname()}-${process.pid}-${crypto.randomUUID().slice(0, 6)}`,
  autoRenewLease = true,
  disableLeaseRenewal = false,
}) {
  const activeJobs = new Map(); // leaseToken -> { jobId, abortController, donePromise, released }
  let stopping = false;
  let started = false;
  let heartbeatTimer = null;
  let slotPromises = [];
  let stopPromise = null;
  let wakeResolvers = [];

  const stats = {
    workerId,
    claimed: 0,
    completed: 0,
    failed: 0,
    deadLettered: 0,
    recoveredFromExpiry: 0,
    staleRejections: 0,
    released: 0,
  };

  function wakeAll() {
    const list = wakeResolvers;
    wakeResolvers = [];
    for (const resolve of list) resolve();
  }

  function interruptibleSleep(ms) {
    if (stopping || ms <= 0) return Promise.resolve();
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        wakeResolvers = wakeResolvers.filter((r) => r !== onWake);
        resolve();
      }, ms);
      function onWake() {
        clearTimeout(timer);
        resolve();
      }
      wakeResolvers.push(onWake);
    });
  }

  async function sendHeartbeat(status) {
    try {
      await store.heartbeatWorker({
        workerId,
        pid: process.pid,
        host: os.hostname(),
        status,
        concurrency: config.workerConcurrency,
        activeJobs: activeJobs.size,
      });
    } catch (err) {
      logger.warn('Failed to send worker heartbeat', { workerId, error: err });
    }
  }

  async function executeClaimed(claimed) {
    const { job, leaseToken, attemptNumber, recoveredFromExpiry, previousWorkerId } = claimed;
    const jobLog = logger.child({ workerId, jobId: job.id, type: job.type, attempt: attemptNumber });
    const abortController = new AbortController();

    stats.claimed += 1;
    if (recoveredFromExpiry) {
      stats.recoveredFromExpiry += 1;
      jobLog.warn('Recovered job from expired lease (potential duplicate delivery)', {
        previousWorkerId,
        leaseToken,
      });
    } else {
      jobLog.info('Claimed job', { leaseToken });
    }

    const entry = {
      jobId: job.id,
      leaseToken,
      abortController,
      released: false,
      finalized: false,
    };
    activeJobs.set(leaseToken, entry);

    let renewTimer = null;
    if (autoRenewLease && !disableLeaseRenewal) {
      const renewInterval = Math.max(100, Math.floor(config.leaseDurationMs / 3));
      renewTimer = setInterval(async () => {
        if (entry.finalized) return;
        try {
          const ok = await store.renewLease(job.id, workerId, leaseToken, config.leaseDurationMs);
          if (!ok && !entry.finalized) {
            jobLog.warn('Lease renewal rejected; aborting local execution', { leaseToken });
            abortController.abort(new Error('lease_lost'));
          }
        } catch (err) {
          jobLog.warn('Lease renewal error', { error: err });
        }
      }, renewInterval);
      renewTimer.unref?.();
    }

    try {
      const handler = handlers.get(job.type);
      if (!handler) {
        throw new Error(`No handler registered for job type "${job.type}".`);
      }

      const ctx = {
        jobId: job.id,
        type: job.type,
        attempt: attemptNumber,
        maxAttempts: job.maxAttempts,
        workerId,
        leaseToken,
        recoveredFromExpiry,
        signal: abortController.signal,
        logger: jobLog,
        recordEffect: (effectKey, output) =>
          store.recordEffect(job.id, effectKey, workerId, leaseToken, output),
      };

      const result = await handler.run(job.payload ?? {}, ctx);
      if (entry.released) {
        return;
      }

      entry.finalized = true;
      const done = await store.completeJob(job.id, workerId, leaseToken, result);
      if (!done.ok) {
        stats.staleRejections += 1;
        jobLog.warn('Job completion rejected due to stale lease', { reason: done.reason, leaseToken });
      } else {
        stats.completed += 1;
        jobLog.info('Job completed', { leaseToken });
      }
    } catch (err) {
      if (entry.released) {
        return;
      }

      const errorMessage = err instanceof Error ? err.message : String(err);
      if (stopping && abortController.signal.aborted) {
        entry.released = true;
        entry.finalized = true;
        const rel = await store.releaseJob(job.id, workerId, leaseToken, 'worker_shutdown_timeout', {
          preserveAttempt: true,
        });
        if (rel.ok) {
          stats.released += 1;
          jobLog.info('Released in-flight job on graceful shutdown timeout', { leaseToken });
        } else {
          stats.staleRejections += 1;
        }
        return;
      }

      entry.finalized = true;
      const failed = await store.failJob(job.id, workerId, leaseToken, errorMessage);
      if (!failed.ok) {
        stats.staleRejections += 1;
        jobLog.warn('Job failure update rejected due to stale lease', { reason: failed.reason, leaseToken });
      } else if (failed.outcome === 'dead_letter') {
        stats.failed += 1;
        stats.deadLettered += 1;
        jobLog.error('Job exhausted retries and moved to DLQ', { errorMessage, leaseToken });
      } else {
        stats.failed += 1;
        jobLog.warn('Job attempt failed; retry scheduled', {
          errorMessage,
          retryDelayMs: failed.retryDelayMs,
          nextRunAt: failed.nextRunAt,
          leaseToken,
        });
      }
    } finally {
      if (renewTimer) clearInterval(renewTimer);
      activeJobs.delete(leaseToken);
    }
  }

  async function runSlot(slotIndex) {
    while (!stopping) {
      let result;
      try {
        result = await store.claimNextJob(workerId, config.leaseDurationMs);
      } catch (err) {
        logger.error('Error claiming job', { workerId, slotIndex, error: err });
        await interruptibleSleep(Math.max(100, config.workerPollIntervalMs));
        continue;
      }

      if (result.deadLetteredIds && result.deadLetteredIds.length > 0) {
        for (const id of result.deadLetteredIds) {
          logger.warn('Moved expired max-attempt job to DLQ', { workerId, jobId: id });
        }
      }

      if (!result.claimed) {
        const jitter = Math.floor(Math.random() * Math.max(10, Math.floor(config.workerPollIntervalMs * 0.25)));
        await interruptibleSleep(config.workerPollIntervalMs + jitter);
        continue;
      }

      await executeClaimed(result.claimed);
    }
  }

  return {
    workerId,
    stats,

    async start() {
      if (started) return;
      started = true;
      stopping = false;
      await sendHeartbeat('active');

      heartbeatTimer = setInterval(() => {
        sendHeartbeat(stopping ? 'draining' : 'active');
      }, config.workerHeartbeatIntervalMs);

      logger.info('Worker started', {
        workerId,
        pid: process.pid,
        concurrency: config.workerConcurrency,
        leaseDurationMs: config.leaseDurationMs,
        pollIntervalMs: config.workerPollIntervalMs,
      });

      slotPromises = [];
      for (let i = 0; i < config.workerConcurrency; i += 1) {
        slotPromises.push(runSlot(i));
      }
    },

    async stop({ timeoutMs = config.workerShutdownTimeoutMs } = {}) {
      if (stopPromise) return stopPromise;
      stopPromise = (async () => {
        stopping = true;
        const activeAtShutdown = activeJobs.size;
        wakeAll();
        await sendHeartbeat('draining');
        logger.info('Worker draining', { workerId, activeJobs: activeAtShutdown, timeoutMs });

        const allSlots = Promise.allSettled(slotPromises);
        let timedOut = false;

        if (activeJobs.size > 0 || slotPromises.length > 0) {
          const outcome = await Promise.race([
            allSlots.then(() => 'finished'),
            delay(timeoutMs).then(() => 'timeout'),
          ]);
          timedOut = outcome === 'timeout';
        }

        const releasedJobIds = [];
        if (timedOut && activeJobs.size > 0) {
          logger.warn('Shutdown timeout reached; aborting and releasing remaining in-flight jobs', {
            workerId,
            remainingJobs: activeJobs.size,
          });
          for (const entry of activeJobs.values()) {
            entry.abortController.abort(new Error('worker_shutdown_timeout'));
          }
          // Give cooperative handlers a short window to release cleanly themselves
          await Promise.race([allSlots, delay(200)]);

          for (const entry of [...activeJobs.values()]) {
            if (!entry.released && !entry.finalized) {
              entry.released = true;
              entry.finalized = true;
              const rel = await store.releaseJob(
                entry.jobId,
                workerId,
                entry.leaseToken,
                'worker_shutdown_timeout_forced',
                { preserveAttempt: true }
              );
              if (rel.ok) {
                stats.released += 1;
                releasedJobIds.push(entry.jobId);
                logger.info('Force-released in-flight job on shutdown timeout', {
                  workerId,
                  jobId: entry.jobId,
                });
              }
            }
          }
        }

        if (heartbeatTimer) {
          clearInterval(heartbeatTimer);
          heartbeatTimer = null;
        }
        await sendHeartbeat('stopped');
        logger.info('Worker stopped', {
          workerId,
          activeAtShutdown,
          timedOut,
          releasedJobCount: releasedJobIds.length,
          completed: stats.completed,
          failed: stats.failed,
        });

        return {
          workerId,
          activeAtShutdown,
          finishedGracefully: !timedOut,
          releasedJobIds,
          stats: { ...stats },
        };
      })();
      return stopPromise;
    },
  };
}
