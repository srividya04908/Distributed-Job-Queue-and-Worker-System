import { spawn } from 'node:child_process';
import path from 'node:path';
import { loadConfig } from '../config.js';

const config = loadConfig();
const workerCount = Number.parseInt(process.env.WORKER_COUNT ?? '3', 10);
if (!Number.isInteger(workerCount) || workerCount < 1 || workerCount > 16) {
  throw new Error(`Invalid WORKER_COUNT "${process.env.WORKER_COUNT}". Expected 1..16.`);
}

const nodeArgs = ['--disable-warning=ExperimentalWarning'];
const children = [];

function spawnChild(name, scriptRelPath, extraEnv = {}) {
  const scriptPath = path.resolve(scriptRelPath);
  const child = spawn(process.execPath, [...nodeArgs, scriptPath], {
    env: {
      ...process.env,
      STORE_DRIVER: config.storeDriver,
      SQLITE_PATH: config.sqlitePath,
      DATABASE_URL: config.databaseUrl,
      API_HOST: config.apiHost,
      API_PORT: String(config.apiPort),
      ...extraEnv,
    },
    stdio: 'inherit',
  });
  child.on('exit', (code, signal) => {
    console.log(JSON.stringify({
      ts: new Date().toISOString(),
      level: 'info',
      component: 'cluster',
      msg: 'Child process exited',
      name,
      pid: child.pid,
      code,
      signal,
    }));
  });
  children.push(child);
  return child;
}

console.log(JSON.stringify({
  ts: new Date().toISOString(),
  level: 'info',
  component: 'cluster',
  msg: 'Starting local cluster',
  workerCount,
  apiUrl: `http://${config.apiHost}:${config.apiPort}`,
  storeDriver: config.storeDriver,
  storeLocation: config.sqlitePath,
}));

spawnChild('api', 'src/cli/api.js');
for (let i = 1; i <= workerCount; i += 1) {
  spawnChild(`worker-${i}`, 'src/cli/worker.js', { WORKER_ID: `worker-${i}` });
}

let stopping = false;
function shutdown(signal) {
  if (stopping) return;
  stopping = true;
  console.log(JSON.stringify({
    ts: new Date().toISOString(),
    level: 'info',
    component: 'cluster',
    msg: 'Stopping cluster children',
    signal,
  }));
  for (const child of children) {
    if (!child.killed) {
      child.kill('SIGTERM');
    }
  }
  const forceTimer = setTimeout(() => {
    for (const child of children) {
      if (child.exitCode === null) child.kill('SIGKILL');
    }
    process.exit(0);
  }, config.workerShutdownTimeoutMs + 2000);
  forceTimer.unref?.();

  Promise.all(
    children.map((c) => new Promise((r) => (c.exitCode !== null || c.signalCode !== null ? r() : c.once('exit', r))))
  ).then(() => {
    process.exit(0);
  });
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
