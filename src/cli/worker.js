import { loadConfig } from '../config.js';
import { createLogger } from '../logger.js';
import { createStore } from '../storage/index.js';
import { createHandlerRegistry } from '../handlers/index.js';
import { createWorker } from '../worker/worker.js';

const config = loadConfig();
const logger = createLogger({ component: 'worker', level: config.logLevel });
const store = await createStore(config);
const handlers = createHandlerRegistry();

const worker = createWorker({
  store,
  handlers,
  config,
  logger,
  workerId: process.env.WORKER_ID || undefined,
  disableLeaseRenewal: process.env.DISABLE_LEASE_RENEWAL === 'true',
});

await worker.start();

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('Received shutdown signal', { signal, workerId: worker.workerId });
  await worker.stop({ timeoutMs: config.workerShutdownTimeoutMs });
  await store.close();
  process.exit(0);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
