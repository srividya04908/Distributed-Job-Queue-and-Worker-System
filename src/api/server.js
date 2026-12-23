import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { AppError, NotFoundError, ValidationError } from '../errors.js';
import {
  VALID_JOB_STATUSES,
  parseJobSubmission,
  parsePositiveIntQuery,
} from '../utils/validation.js';

const MAX_BODY_BYTES = 1_048_576; // 1 MiB
const PUBLIC_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..', 'public');
const STATIC_ASSETS = new Map([
  ['/', { file: 'index.html', contentType: 'text/html; charset=utf-8' }],
  ['/index.html', { file: 'index.html', contentType: 'text/html; charset=utf-8' }],
  ['/styles.css', { file: 'styles.css', contentType: 'text/css; charset=utf-8' }],
  ['/app.js', { file: 'app.js', contentType: 'application/javascript; charset=utf-8' }],
]);

function sendJson(res, statusCode, body) {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(payload),
    'x-content-type-options': 'nosniff',
  });
  res.end(payload);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let bytes = 0;

    req.on('data', (chunk) => {
      bytes += chunk.length;
      if (bytes > MAX_BODY_BYTES) {
        req.destroy();
        reject(new AppError('PAYLOAD_TOO_LARGE', `Request body exceeds ${MAX_BODY_BYTES} bytes.`, 413));
        return;
      }
      chunks.push(chunk);
    });

    req.on('end', () => {
      if (chunks.length === 0) {
        resolve(null);
        return;
      }
      const text = Buffer.concat(chunks).toString('utf8').trim();
      if (!text) {
        resolve(null);
        return;
      }
      try {
        resolve(JSON.parse(text));
      } catch {
        reject(new ValidationError('Request body is not valid JSON.'));
      }
    });

    req.on('error', (err) => reject(err));
  });
}

export function createApiServer({ store, handlers, config, logger }) {
  const server = http.createServer(async (req, res) => {
    const requestId = req.headers['x-request-id'] ?? crypto.randomUUID();
    const start = performance.now();
    const method = (req.method ?? 'GET').toUpperCase();
    const url = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`);
    const pathname = url.pathname.replace(/\/+$/, '') || '/';

    res.setHeader('x-request-id', String(requestId));

    try {
      // Static Ops Dashboard assets (allowlisted paths only)
      if (method === 'GET' && STATIC_ASSETS.has(pathname)) {
        const asset = STATIC_ASSETS.get(pathname);
        const content = fs.readFileSync(path.join(PUBLIC_DIR, asset.file));
        res.writeHead(200, {
          'content-type': asset.contentType,
          'content-length': content.byteLength,
          'x-content-type-options': 'nosniff',
          'cache-control': 'no-cache',
        });
        res.end(content);
        return;
      }

      // GET /health
      if (method === 'GET' && pathname === '/health') {
        try {
          const ping = await store.ping();
          const healthy = ping.reachable;
          sendJson(res, healthy ? 200 : 503, {
            ok: healthy,
            data: {
              status: healthy ? 'ok' : 'degraded',
              store: ping,
              uptimeSec: Number(process.uptime().toFixed(2)),
            },
          });
        } catch (err) {
          logger.error('Health check failed', { requestId, error: err });
          sendJson(res, 503, {
            ok: false,
            error: {
              code: 'STORE_UNREACHABLE',
              message: 'Durable backing store is unreachable.',
            },
          });
        }
        return;
      }

      // GET /handlers
      if (method === 'GET' && pathname === '/handlers') {
        sendJson(res, 200, { ok: true, data: { handlers: handlers.list() } });
        return;
      }

      // POST /jobs
      if (method === 'POST' && pathname === '/jobs') {
        const body = await readJsonBody(req);
        const parsed = parseJobSubmission(body, {
          headerIdempotencyKey: req.headers['idempotency-key'],
          config,
          hasHandler: (type) => handlers.has(type),
        });
        const { job, idempotentReplay } = await store.enqueueJob(parsed);
        logger.info(idempotentReplay ? 'Job submission idempotent replay' : 'Job accepted', {
          requestId,
          jobId: job.id,
          type: job.type,
          idempotencyKey: parsed.idempotencyKey,
          idempotentReplay,
        });
        sendJson(res, idempotentReplay ? 200 : 201, {
          ok: true,
          data: {
            jobId: job.id,
            status: job.status,
            idempotentReplay,
            job,
          },
        });
        return;
      }

      // GET /jobs
      if (method === 'GET' && pathname === '/jobs') {
        const statusParam = url.searchParams.get('status');
        if (statusParam && !VALID_JOB_STATUSES.has(statusParam)) {
          throw new ValidationError(
            `Invalid status filter "${statusParam}". Expected one of: ${[...VALID_JOB_STATUSES].join(', ')}.`
          );
        }
        const typeParam = url.searchParams.get('type') || null;
        const workerIdParam = url.searchParams.get('workerId') || null;
        const limit = parsePositiveIntQuery(url.searchParams.get('limit'), 20, { min: 1, max: 100, name: 'limit' });
        const offset = parsePositiveIntQuery(url.searchParams.get('offset'), 0, { min: 0, max: 1_000_000, name: 'offset' });

        const list = await store.listJobs({
          status: statusParam || null,
          type: typeParam,
          workerId: workerIdParam,
          limit,
          offset,
        });
        sendJson(res, 200, { ok: true, data: list });
        return;
      }

      // GET /jobs/:id
      const jobMatch = pathname.match(/^\/jobs\/([^/]+)$/);
      if (method === 'GET' && jobMatch) {
        const jobId = decodeURIComponent(jobMatch[1]);
        const includeAttempts = url.searchParams.get('includeAttempts') !== 'false';
        const includeEffects = url.searchParams.get('includeEffects') === 'true';
        const job = await store.getJob(jobId, { includeAttempts, includeEffects });
        if (!job) {
          throw new NotFoundError('JOB_NOT_FOUND', `Job "${jobId}" was not found.`);
        }
        sendJson(res, 200, { ok: true, data: { job } });
        return;
      }

      // GET /dlq
      if (method === 'GET' && pathname === '/dlq') {
        const typeParam = url.searchParams.get('type') || null;
        const limit = parsePositiveIntQuery(url.searchParams.get('limit'), 20, { min: 1, max: 100, name: 'limit' });
        const offset = parsePositiveIntQuery(url.searchParams.get('offset'), 0, { min: 0, max: 1_000_000, name: 'offset' });

        const list = await store.listJobs({
          status: 'dead_letter',
          type: typeParam,
          limit,
          offset,
        });
        sendJson(res, 200, { ok: true, data: list });
        return;
      }

      // GET /dlq/:id
      const dlqDetailMatch = pathname.match(/^\/dlq\/([^/]+)$/);
      if (method === 'GET' && dlqDetailMatch) {
        const jobId = decodeURIComponent(dlqDetailMatch[1]);
        const job = await store.getJob(jobId, { includeAttempts: true, includeEffects: true });
        if (!job) {
          throw new NotFoundError('JOB_NOT_FOUND', `Dead-letter job "${jobId}" was not found.`);
        }
        if (job.status !== 'dead_letter') {
          throw new NotFoundError('DLQ_JOB_NOT_FOUND', `Job "${jobId}" is not in the dead-letter queue (status: ${job.status}).`);
        }
        sendJson(res, 200, { ok: true, data: { job } });
        return;
      }

      // POST /dlq/:id/retry
      const dlqRetryMatch = pathname.match(/^\/dlq\/([^/]+)\/retry$/);
      if (method === 'POST' && dlqRetryMatch) {
        const jobId = decodeURIComponent(dlqRetryMatch[1]);
        const body = (await readJsonBody(req)) ?? {};
        if (typeof body !== 'object' || Array.isArray(body)) {
          throw new ValidationError('Request body must be a JSON object.');
        }
        const resetAttempts = body.resetAttempts === undefined ? true : Boolean(body.resetAttempts);
        let maxAttempts = null;
        if (body.maxAttempts !== undefined) {
          if (!Number.isInteger(body.maxAttempts) || body.maxAttempts < 1 || body.maxAttempts > 50) {
            throw new ValidationError('Field "maxAttempts" must be an integer between 1 and 50.');
          }
          maxAttempts = body.maxAttempts;
        }
        const job = await store.retryDlqJob(jobId, { resetAttempts, maxAttempts });
        logger.info('DLQ job re-queued for retry', { requestId, jobId, dlqRetryCount: job.dlqRetryCount });
        sendJson(res, 200, { ok: true, data: { job } });
        return;
      }

      // GET /metrics
      if (method === 'GET' && pathname === '/metrics') {
        const windowSec = parsePositiveIntQuery(url.searchParams.get('windowSec'), config.metricsWindowSec, {
          min: 5,
          max: 86_400,
          name: 'windowSec',
        });
        const metrics = await store.getMetrics({
          windowSec,
          staleAfterMs: config.workerStaleAfterMs,
        });
        sendJson(res, 200, { ok: true, data: metrics });
        return;
      }

      sendJson(res, 404, {
        ok: false,
        error: {
          code: 'NOT_FOUND',
          message: `Route ${method} ${pathname} not found.`,
        },
      });
    } catch (err) {
      if (err instanceof AppError) {
        sendJson(res, err.statusCode, {
          ok: false,
          error: {
            code: err.code,
            message: err.message,
            ...(err.details !== undefined ? { details: err.details } : {}),
          },
        });
      } else {
        logger.error('Unhandled API error', { requestId, method, pathname, error: err });
        sendJson(res, 500, {
          ok: false,
          error: {
            code: 'INTERNAL_ERROR',
            message: 'An unexpected internal error occurred.',
          },
        });
      }
    } finally {
      const durationMs = Number((performance.now() - start).toFixed(2));
      logger.debug('HTTP request completed', {
        requestId,
        method,
        pathname,
        statusCode: res.statusCode,
        durationMs,
      });
    }
  });

  return {
    server,
    async listen(port = config.apiPort, host = config.apiHost) {
      await new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, host, () => {
          server.off('error', reject);
          resolve();
        });
      });
      const address = server.address();
      return {
        host: address.address,
        port: address.port,
        url: `http://${address.address === '0.0.0.0' ? '127.0.0.1' : address.address}:${address.port}`,
      };
    },
    async close() {
      await new Promise((resolve) => {
        server.close(() => resolve());
      });
    },
  };
}
