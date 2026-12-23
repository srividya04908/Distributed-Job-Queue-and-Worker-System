import crypto from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';

async function sleepWithAbort(ms, signal, ignoreAbort = false) {
  if (!ms || ms <= 0) return;
  if (ignoreAbort || !signal) {
    await delay(ms);
    return;
  }
  await delay(ms, undefined, { signal });
}

function toSlug(text) {
  return text
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9\s-]/g, '')
    .replace(/\s+/g, '-')
    .replace(/-+/g, '-');
}

function toTitleCase(text) {
  return text.replace(/\w\S*/g, (w) => w.charAt(0).toUpperCase() + w.slice(1).toLowerCase());
}

function computeFibonacci(n) {
  const clamped = Math.max(0, Math.min(70, Math.trunc(n)));
  let a = 0;
  let b = 1;
  for (let i = 0; i < clamped; i += 1) {
    [a, b] = [b, a + b];
  }
  return a;
}

function countPrimesUpTo(limit) {
  const n = Math.max(0, Math.min(500_000, Math.trunc(limit)));
  if (n < 2) return 0;
  const sieve = new Uint8Array(n + 1);
  let count = 0;
  for (let i = 2; i <= n; i += 1) {
    if (sieve[i] === 0) {
      count += 1;
      for (let j = i * i; j <= n; j += i) sieve[j] = 1;
    }
  }
  return count;
}

export const builtinHandlers = {
  'text.transform': {
    description: 'Deterministic text transform (uppercase, lowercase, reverse, slugify, titlecase, word_count). Records an idempotent effect.',
    async run(payload, ctx) {
      const text = typeof payload.text === 'string' ? payload.text : '';
      const operation = typeof payload.operation === 'string' ? payload.operation.toLowerCase() : 'uppercase';
      const delayMs = Number.isInteger(payload.delayMs) && payload.delayMs > 0 ? Math.min(payload.delayMs, 30_000) : 0;

      if (delayMs > 0) {
        await sleepWithAbort(delayMs, ctx.signal);
      }

      let output;
      switch (operation) {
        case 'uppercase':
          output = text.toUpperCase();
          break;
        case 'lowercase':
          output = text.toLowerCase();
          break;
        case 'reverse':
          output = [...text].reverse().join('');
          break;
        case 'slugify':
          output = toSlug(text);
          break;
        case 'titlecase':
          output = toTitleCase(text);
          break;
        case 'word_count':
          output = text.trim() === '' ? 0 : text.trim().split(/\s+/).length;
          break;
        default:
          throw new Error(`Unsupported text.transform operation "${operation}".`);
      }

      const checksum = crypto.createHash('sha256').update(String(output)).digest('hex').slice(0, 16);
      const effect = await ctx.recordEffect('transform_output', { operation, output, checksum });

      return {
        operation,
        output: effect.output.output,
        checksum: effect.output.checksum,
        deduplicated: effect.deduplicated,
        handledByWorker: ctx.workerId,
        attempt: ctx.attempt,
      };
    },
  },

  'math.compute': {
    description: 'Deterministic math computation (fibonacci, prime_count, sum_squares, stats).',
    async run(payload, ctx) {
      const task = typeof payload.task === 'string' ? payload.task.toLowerCase() : 'sum_squares';
      const delayMs = Number.isInteger(payload.delayMs) && payload.delayMs > 0 ? Math.min(payload.delayMs, 30_000) : 0;
      if (delayMs > 0) {
        await sleepWithAbort(delayMs, ctx.signal);
      }

      let value;
      switch (task) {
        case 'fibonacci':
          value = computeFibonacci(Number(payload.n ?? 10));
          break;
        case 'prime_count':
          value = countPrimesUpTo(Number(payload.limit ?? 1000));
          break;
        case 'sum_squares': {
          const n = Math.max(0, Math.min(100_000, Math.trunc(Number(payload.n ?? 100))));
          value = (n * (n + 1) * (2 * n + 1)) / 6;
          break;
        }
        case 'stats': {
          const nums = Array.isArray(payload.values) ? payload.values.filter((x) => typeof x === 'number' && Number.isFinite(x)) : [];
          if (nums.length === 0) {
            value = { count: 0, sum: 0, min: null, max: null, mean: null };
          } else {
            const sum = nums.reduce((a, b) => a + b, 0);
            value = {
              count: nums.length,
              sum,
              min: Math.min(...nums),
              max: Math.max(...nums),
              mean: Number((sum / nums.length).toFixed(4)),
            };
          }
          break;
        }
        default:
          throw new Error(`Unsupported math.compute task "${task}".`);
      }

      return { task, value, handledByWorker: ctx.workerId, attempt: ctx.attempt };
    },
  },

  'flaky.simulated': {
    description: 'Simulated flaky handler: fails for the first failTimes attempts or probabilistically via failRate.',
    async run(payload, ctx) {
      const delayMs = Number.isInteger(payload.delayMs) && payload.delayMs > 0 ? Math.min(payload.delayMs, 30_000) : 0;
      const failTimes = Number.isInteger(payload.failTimes) ? Math.max(0, payload.failTimes) : 0;
      const failRate = typeof payload.failRate === 'number' ? Math.max(0, Math.min(1, payload.failRate)) : 0;
      const errorMessage = typeof payload.errorMessage === 'string' && payload.errorMessage.trim()
        ? payload.errorMessage.trim()
        : 'Simulated transient handler failure';

      if (delayMs > 0) {
        await sleepWithAbort(delayMs, ctx.signal);
      }

      if (ctx.attempt <= failTimes) {
        throw new Error(`${errorMessage} (attempt ${ctx.attempt}/${failTimes})`);
      }
      if (failRate > 0 && Math.random() < failRate) {
        throw new Error(`${errorMessage} (probabilistic failRate=${failRate})`);
      }

      const effect = await ctx.recordEffect('flaky_success', {
        label: payload.label ?? 'ok',
        succeededOnAttempt: ctx.attempt,
        succeededByWorker: ctx.workerId,
      });

      return {
        status: 'succeeded',
        label: effect.output.label,
        succeededOnAttempt: effect.output.succeededOnAttempt,
        deduplicated: effect.deduplicated,
        handledByWorker: ctx.workerId,
      };
    },
  },

  'slow.idempotent': {
    description: 'Slow handler for graceful shutdown, lease-expiry recovery, and duplicate-delivery demonstrations.',
    async run(payload, ctx) {
      const durationMs = Number.isInteger(payload.durationMs) ? Math.max(0, Math.min(payload.durationMs, 120_000)) : 1000;
      const effectKey = typeof payload.effectKey === 'string' && payload.effectKey.trim()
        ? payload.effectKey.trim()
        : 'slow_effect';
      const recordBeforeSleep = Boolean(payload.recordBeforeSleep);
      const ignoreAbort = Boolean(payload.ignoreAbort);
      const label = payload.label ?? null;

      let effect = null;
      if (recordBeforeSleep) {
        effect = await ctx.recordEffect(effectKey, {
          label,
          firstRecordedByWorker: ctx.workerId,
          firstRecordedAtAttempt: ctx.attempt,
          firstRecordedAt: new Date().toISOString(),
        });
      }

      await sleepWithAbort(durationMs, ctx.signal, ignoreAbort);

      if (!effect) {
        effect = await ctx.recordEffect(effectKey, {
          label,
          firstRecordedByWorker: ctx.workerId,
          firstRecordedAtAttempt: ctx.attempt,
          firstRecordedAt: new Date().toISOString(),
        });
      }

      return {
        label,
        durationMs,
        effectKey,
        deduplicated: effect.deduplicated,
        originalEffectWorker: effect.originalWorkerId,
        completedByWorker: ctx.workerId,
        attempt: ctx.attempt,
      };
    },
  },

  'always.fail': {
    description: 'Always fails deterministically; useful for verifying retry backoff and DLQ transitions.',
    async run(payload, ctx) {
      const delayMs = Number.isInteger(payload.delayMs) && payload.delayMs > 0 ? Math.min(payload.delayMs, 30_000) : 0;
      if (delayMs > 0) {
        await sleepWithAbort(delayMs, ctx.signal);
      }
      const message = typeof payload.errorMessage === 'string' && payload.errorMessage.trim()
        ? payload.errorMessage.trim()
        : 'Permanent handler failure';
      throw new Error(`${message} (attempt ${ctx.attempt})`);
    },
  },
};
