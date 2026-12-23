const LEVELS = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
  silent: 99,
};

const SENSITIVE_KEY_PATTERN = /(password|passwd|secret|token|api[-_]?key|authorization|cookie|credential|ssn|card)/i;

/**
 * Recursively redact sensitive keys and truncate large strings so logs stay
 * structured, safe, and free of job payload secrets.
 */
export function sanitizeMeta(value, depth = 0) {
  if (depth > 4) return '[max-depth]';
  if (value === null || value === undefined) return value;
  if (typeof value === 'string') {
    return value.length > 300 ? `${value.slice(0, 300)}...[truncated]` : value;
  }
  if (typeof value === 'number' || typeof value === 'boolean') return value;
  if (value instanceof Error) {
    return {
      name: value.name,
      message: value.message.slice(0, 300),
    };
  }
  if (Array.isArray(value)) {
    return value.slice(0, 20).map((item) => sanitizeMeta(item, depth + 1));
  }
  if (typeof value === 'object') {
    const out = {};
    for (const [k, v] of Object.entries(value)) {
      if (k === 'payload' || k === 'payloadJson' || k === 'payload_json') {
        out[k] = '[redacted-payload]';
      } else if (SENSITIVE_KEY_PATTERN.test(k) && k !== 'leaseToken' && k !== 'lease_token') {
        out[k] = '[redacted]';
      } else if (k === 'leaseToken' || k === 'lease_token') {
        out[k] = typeof v === 'string' && v.length > 8 ? `${v.slice(0, 8)}...` : v;
      } else {
        out[k] = sanitizeMeta(v, depth + 1);
      }
    }
    return out;
  }
  return String(value);
}

export function createLogger({ component, level = 'info', baseFields = {} } = {}) {
  const threshold = LEVELS[level] ?? LEVELS.info;

  function emit(lvl, message, meta = {}) {
    if ((LEVELS[lvl] ?? LEVELS.info) < threshold) return;
    const entry = {
      ts: new Date().toISOString(),
      level: lvl,
      component: component ?? 'app',
      ...sanitizeMeta(baseFields),
      msg: message,
      ...sanitizeMeta(meta),
    };
    const line = JSON.stringify(entry);
    if (lvl === 'error') {
      process.stderr.write(`${line}\n`);
    } else {
      process.stdout.write(`${line}\n`);
    }
  }

  return {
    debug: (msg, meta) => emit('debug', msg, meta),
    info: (msg, meta) => emit('info', msg, meta),
    warn: (msg, meta) => emit('warn', msg, meta),
    error: (msg, meta) => emit('error', msg, meta),
    child: (extraFields) =>
      createLogger({
        component,
        level,
        baseFields: { ...baseFields, ...extraFields },
      }),
  };
}
