import { loadConfig } from '../config.js';
import { createLogger } from '../logger.js';
import { createStore } from '../storage/index.js';
import { createHandlerRegistry } from '../handlers/index.js';
import { createApiServer } from '../api/server.js';
import { createWorker } from '../worker/worker.js';

const config = loadConfig();
const logger = createLogger({ component: 'api', level: config.logLevel });
const store = await createStore(config);
const handlers = createHandlerRegistry();
const api = createApiServer({ store, handlers, config, logger });

const embeddedWorkers = [];
if (config.runEmbeddedWorkers) {
  for (let i = 1; i <= config.embeddedWorkerCount; i += 1) {
    const worker = createWorker({
      store,
      handlers,
      config,
      logger: createLogger({ component: 'worker', level: config.logLevel }),
      workerId: `embedded-worker-${i}`,
    });
    await worker.start();
    embeddedWorkers.push(worker);
  }
  logger.info('Embedded worker pool started inside API process', {
    count: embeddedWorkers.length,
    concurrencyEach: config.workerConcurrency,
  });
}

const info = await api.listen(config.apiPort, config.apiHost);
logger.info('API server listening', {
  url: info.url,
  storeDriver: store.driver,
  storeLocation: store.location,
  embeddedWorkers: embeddedWorkers.length,
});

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('Shutting down API server', { signal });
  await Promise.all(embeddedWorkers.map((w) => w.stop({ timeoutMs: config.workerShutdownTimeoutMs })));
  await api.close();
  await store.close();
  process.exit(0);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
