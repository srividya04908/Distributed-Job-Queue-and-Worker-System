const state = {
  activeTab: 'overview',
  windowSec: 60,
  autoPoll: true,
  pollTimer: null,
  handlers: [],
  jobsPage: { limit: 15, offset: 0, status: '', type: '' },
  openJobId: null,
};

const PRESETS = {
  transform: {
    type: 'text.transform',
    payload: { text: 'Hello Distributed Queue', operation: 'slugify', delayMs: 250 },
    maxAttempts: 3,
    backoffBaseMs: 300,
    backoffMaxMs: 15000,
    priority: 0,
  },
  math: {
    type: 'math.compute',
    payload: { task: 'prime_count', limit: 25000, delayMs: 200 },
    maxAttempts: 3,
    backoffBaseMs: 300,
    backoffMaxMs: 15000,
    priority: 5,
  },
  flaky: {
    type: 'flaky.simulated',
    payload: { label: 'dashboard-flaky-demo', failTimes: 1, delayMs: 150 },
    maxAttempts: 3,
    backoffBaseMs: 400,
    backoffMaxMs: 5000,
    priority: 0,
  },
  slow: {
    type: 'slow.idempotent',
    payload: { label: 'dashboard-slow-demo', effectKey: `ui-slow-${Date.now()}`, durationMs: 4000, recordBeforeSleep: true },
    maxAttempts: 3,
    backoffBaseMs: 500,
    backoffMaxMs: 5000,
    priority: 0,
  },
  fail: {
    type: 'always.fail',
    payload: { errorMessage: 'Simulated downstream 503 outage', delayMs: 100 },
    maxAttempts: 2,
    backoffBaseMs: 250,
    backoffMaxMs: 2000,
    priority: 0,
  },
};

const $ = (id) => document.getElementById(id);

function escapeHtml(value) {
  return String(value ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}

function shortId(id) {
  if (!id) return '—';
  return id.length > 13 ? `${id.slice(0, 8)}…${id.slice(-4)}` : id;
}

function fmtPct(rate) {
  return `${(Number(rate ?? 0) * 100).toFixed(1)}%`;
}

function fmtTime(iso) {
  if (!iso) return '—';
  return new Date(iso).toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

function fmtAge(ms) {
  if (ms === null || ms === undefined) return '—';
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function toast(message, kind = 'ok') {
  const el = document.createElement('div');
  el.className = `toast toast-${kind}`;
  el.textContent = message;
  $('toast-container').appendChild(el);
  setTimeout(() => el.remove(), 3500);
}

async function fetchJson(url, opts = {}) {
  const res = await fetch(url, opts);
  const json = await res.json();
  return { status: res.status, ok: res.ok, json };
}

function badge(status) {
  return `<span class="badge badge-${escapeHtml(status)}">${escapeHtml(status)}</span>`;
}

/* ----- Rendering ----- */

function renderHealth(healthRes) {
  const pill = $('store-pill');
  if (!healthRes.ok || !healthRes.json?.ok) {
    pill.className = 'pill pill-err';
    pill.innerHTML = '<span class="dot"></span><span>Store Unreachable</span>';
    return;
  }
  const store = healthRes.json.data.store;
  pill.className = 'pill pill-ok';
  pill.innerHTML = `<span class="dot"></span><span>${escapeHtml(store.driver)} &middot; ${store.latencyMs}ms</span>`;
}

function renderMetrics(metrics) {
  const q = metrics.queue;
  const r = metrics.rates;
  const rec = metrics.recovery;
  const d = r.denominators;

  $('kpi-depth').textContent = String(q.depth);
  $('kpi-depth-meta').textContent = `${q.readyPending} ready · ${q.scheduledBackoff} backoff · ${q.running} running`;

  $('kpi-throughput').textContent = String(metrics.throughput.jobsCompletedPerMinute);
  $('kpi-throughput-meta').textContent = `${metrics.throughput.jobsCompletedInWindow} completed / ${metrics.throughput.windowSec}s`;

  $('kpi-failure-rate').textContent = fmtPct(r.failureRate);
  $('kpi-failure-meta').textContent = `${d.failedAttempts} / ${d.finishedAttempts} finished attempts`;

  $('kpi-retry-rate').textContent = fmtPct(r.retryRate);
  $('kpi-retry-meta').textContent = `${d.retryAttempts} / ${d.totalAttempts} total attempts`;

  $('kpi-dlq').textContent = String(q.deadLetter);
  $('kpi-dlq-meta').textContent = `DLQ rate: ${fmtPct(r.dlqRate)} (${d.deadLetterJobs}/${d.terminalJobs})`;
  $('dlq-tab-badge').textContent = String(q.deadLetter);

  $('kpi-recovery').textContent = String(rec.leaseExpiredRecovered);
  $('kpi-recovery-meta').textContent = `dups: ${rec.duplicateDeliveries} · effect dedups: ${rec.idempotentEffectDedups}`;

  $('last-updated').textContent = `updated ${fmtTime(metrics.generatedAt)}`;

  // Stacked bar
  const total = Math.max(1, q.total);
  const segs = [
    ['completed', q.completed, 'var(--emerald)'],
    ['running', q.running, 'var(--amber)'],
    ['pending', q.byStatus.pending, 'var(--sky)'],
    ['dead_letter', q.deadLetter, 'var(--rose)'],
  ];
  $('status-bar').innerHTML = segs
    .map(([key, count]) => `<div class="bar-seg bar-${key}" style="width:${(count / total) * 100}%" title="${key}: ${count}"></div>`)
    .join('');
  $('status-legend').innerHTML = segs
    .map(([key, count, color]) => `<span class="legend-item"><span class="legend-swatch" style="background:${color}"></span>${key}: <strong>${count}</strong></span>`)
    .join('') + `<span class="legend-item">total: <strong>${q.total}</strong></span>`;

  // Attempt counts grid
  $('attempt-counts-grid').innerHTML = Object.entries(metrics.attempts)
    .map(([k, v]) => `<div class="mini-stat"><div class="k">${escapeHtml(k)}</div><div class="v">${v}</div></div>`)
    .join('');

  // Formula documentation
  $('formula-list').innerHTML = Object.entries(r.formulas)
    .map(([name, expr]) => `<div class="formula-row"><strong>${escapeHtml(name)}</strong><code>${escapeHtml(expr)}</code></div>`)
    .join('');

  // Workers
  const ws = metrics.workers;
  $('worker-summary-pills').innerHTML = `
    <span class="pill pill-ok"><span class="dot"></span>${ws.active} active</span>
    ${ws.draining > 0 ? `<span class="pill pill-warn"><span class="dot"></span>${ws.draining} draining</span>` : ''}
    ${ws.stale > 0 ? `<span class="pill pill-err"><span class="dot"></span>${ws.stale} stale</span>` : ''}
    ${ws.stopped > 0 ? `<span class="pill"><span class="dot"></span>${ws.stopped} stopped</span>` : ''}
  `;

  if (ws.list.length === 0) {
    $('workers-list').innerHTML = '<div class="empty-state">No workers have registered heartbeats yet.</div>';
  } else {
    $('workers-list').innerHTML = ws.list
      .map((w) => `
        <div class="worker-card">
          <div class="worker-top">
            <span class="worker-id" title="${escapeHtml(w.workerId)}">${escapeHtml(w.workerId)}</span>
            ${badge(w.status)}
          </div>
          <div class="worker-stats">
            <span>active: <strong>${w.activeJobs}/${w.concurrency}</strong></span>
            <span>completed: <strong class="text-emerald">${w.jobsCompleted}</strong></span>
            <span>failed: <strong class="${w.jobsFailed > 0 ? 'text-rose' : ''}">${w.jobsFailed}</strong></span>
            <span>heartbeat: <strong>${fmtAge(w.heartbeatAgeMs)}</strong></span>
          </div>
        </div>
      `)
      .join('');
  }
}

function renderRecentJobs(jobs) {
  const tbody = $('recent-jobs-tbody');
  if (jobs.length === 0) {
    tbody.innerHTML = '<tr><td colspan="7"><div class="empty-state">No jobs submitted yet. Use the Submit Job tab to enqueue one.</div></td></tr>';
    return;
  }
  tbody.innerHTML = jobs
    .map((j) => `
      <tr class="clickable" data-job-id="${escapeHtml(j.id)}">
        <td class="mono" title="${escapeHtml(j.id)}">${escapeHtml(shortId(j.id))}</td>
        <td class="mono">${escapeHtml(j.type)}</td>
        <td>${badge(j.status)}</td>
        <td class="mono">${j.attempts}/${j.maxAttempts}</td>
        <td class="mono muted">${escapeHtml(j.workerId ? shortId(j.workerId) : '—')}</td>
        <td class="muted">${fmtTime(j.updatedAt)}</td>
        <td><button class="btn btn-ghost btn-sm" type="button">Inspect</button></td>
      </tr>
    `)
    .join('');
}

function renderJobsTable(data) {
  const { items, pagination } = data;
  const tbody = $('jobs-tbody');
  if (items.length === 0) {
    tbody.innerHTML = '<tr><td colspan="8"><div class="empty-state">No jobs match the selected filters.</div></td></tr>';
  } else {
    tbody.innerHTML = items
      .map((j) => `
        <tr class="clickable" data-job-id="${escapeHtml(j.id)}">
          <td class="mono" title="${escapeHtml(j.id)}">${escapeHtml(shortId(j.id))}</td>
          <td class="mono">${escapeHtml(j.type)}</td>
          <td>${badge(j.status)}</td>
          <td class="mono">${j.attempts}/${j.maxAttempts}</td>
          <td class="mono muted truncate-cell" title="${escapeHtml(j.idempotencyKey ?? '')}">${escapeHtml(j.idempotencyKey ?? '—')}</td>
          <td class="mono muted">${escapeHtml(j.workerId ? shortId(j.workerId) : '—')}</td>
          <td class="muted">${j.status === 'pending' && j.nextRunAtMs > Date.now() ? `retry ${fmtTime(j.nextRunAt)}` : fmtTime(j.updatedAt)}</td>
          <td><button class="btn btn-ghost btn-sm" type="button">Inspect</button></td>
        </tr>
      `)
      .join('');
  }

  const start = pagination.total === 0 ? 0 : pagination.offset + 1;
  const end = Math.min(pagination.total, pagination.offset + items.length);
  $('jobs-page-info').textContent = `Showing ${start}–${end} of ${pagination.total} jobs`;
  $('jobs-prev-btn').disabled = pagination.offset === 0;
  $('jobs-next-btn').disabled = !pagination.hasMore;
}

function renderDlqTable(data) {
  const { items, pagination } = data;
  $('dlq-total-badge').textContent = `${pagination.total} dead-lettered`;
  const tbody = $('dlq-tbody');
  if (items.length === 0) {
    tbody.innerHTML = '<tr><td colspan="7"><div class="empty-state">Dead-letter queue is empty.</div></td></tr>';
    return;
  }
  tbody.innerHTML = items
    .map((j) => `
      <tr class="clickable" data-job-id="${escapeHtml(j.id)}">
        <td class="mono" title="${escapeHtml(j.id)}">${escapeHtml(shortId(j.id))}</td>
        <td class="mono">${escapeHtml(j.type)}</td>
        <td><span class="badge badge-rose">${escapeHtml(j.dlqReason ?? 'max_attempts_exceeded')}</span></td>
        <td class="truncate-cell muted" title="${escapeHtml(j.lastError ?? '')}">${escapeHtml(j.lastError ?? '—')}</td>
        <td class="mono">${j.attempts}/${j.maxAttempts}</td>
        <td class="mono">${j.dlqRetryCount}</td>
        <td>
          <div class="btn-group">
            <button class="btn btn-danger btn-sm" type="button" data-retry-id="${escapeHtml(j.id)}">Retry</button>
            <button class="btn btn-ghost btn-sm" type="button">Inspect</button>
          </div>
        </td>
      </tr>
    `)
    .join('');
}

async function openJobDrawer(jobId) {
  state.openJobId = jobId;
  $('drawer-backdrop').classList.remove('hidden');
  $('job-drawer').classList.remove('hidden');
  $('drawer-title').textContent = jobId;
  $('drawer-body').innerHTML = '<div class="empty-state">Loading job details…</div>';

  const res = await fetchJson(`/jobs/${encodeURIComponent(jobId)}?includeAttempts=true&includeEffects=true`);
  if (!res.ok || !res.json?.ok) {
    $('drawer-body').innerHTML = `<div class="empty-state">${escapeHtml(res.json?.error?.message ?? 'Failed to load job.')}</div>`;
    return;
  }
  const job = res.json.data.job;
  const retryBtn = $('drawer-retry-btn');
  if (job.status === 'dead_letter') {
    retryBtn.classList.remove('hidden');
    retryBtn.dataset.jobId = job.id;
  } else {
    retryBtn.classList.add('hidden');
  }

  const attemptsHtml = (job.attemptHistory ?? []).length === 0
    ? '<div class="empty-state">No execution attempts yet.</div>'
    : `<div class="timeline">${job.attemptHistory.map((a) => `
        <div class="timeline-item">
          <div class="timeline-top">
            <div>
              <strong>Attempt #${a.attemptNumber}</strong>
              <span class="mono muted"> · ${escapeHtml(a.workerId)}</span>
            </div>
            <div class="btn-group">
              ${a.isDuplicateDelivery ? '<span class="badge badge-dup">DUPLICATE DELIVERY</span>' : ''}
              ${badge(a.status)}
            </div>
          </div>
          <div class="muted small" style="margin-top:4px;">
            started ${fmtTime(a.startedAt)} ${a.endedAt ? `→ ended ${fmtTime(a.endedAt)} (${a.durationMs}ms)` : '(active)'}
            ${a.leaseTokenPrefix ? ` · fence ${escapeHtml(a.leaseTokenPrefix)}…` : ''}
          </div>
          ${a.error ? `<div class="text-rose small" style="margin-top:5px;">${escapeHtml(a.error)}</div>` : ''}
        </div>
      `).join('')}</div>`;

  const effectsHtml = (job.effects ?? []).length === 0
    ? '<div class="muted small">No idempotent effects recorded for this job.</div>'
    : `<div class="timeline">${job.effects.map((e) => `
        <div class="timeline-item">
          <div class="timeline-top">
            <span class="mono"><strong>${escapeHtml(e.effectKey)}</strong></span>
            <span class="badge ${e.dedupHits > 0 ? 'badge-dup' : 'badge-completed'}">
              ${e.dedupHits > 0 ? `dedup hits: ${e.dedupHits}` : 'recorded once'}
            </span>
          </div>
          <div class="muted small" style="margin:4px 0 6px;">original worker: ${escapeHtml(e.workerId)} · ${fmtTime(e.recordedAt)}</div>
          <pre class="code-box">${escapeHtml(JSON.stringify(e.output, null, 2))}</pre>
        </div>
      `).join('')}</div>`;

  $('drawer-body').innerHTML = `
    <div class="meta-grid">
      <div class="meta-box"><div class="k">Status</div><div class="v">${badge(job.status)}</div></div>
      <div class="meta-box"><div class="k">Handler</div><div class="v mono">${escapeHtml(job.type)}</div></div>
      <div class="meta-box"><div class="k">Attempts</div><div class="v mono">${job.attempts} / ${job.maxAttempts}</div></div>
      <div class="meta-box"><div class="k">Current Worker</div><div class="v mono">${escapeHtml(job.workerId ?? '—')}</div></div>
      <div class="meta-box"><div class="k">Idempotency Key</div><div class="v mono">${escapeHtml(job.idempotencyKey ?? '—')}</div></div>
      <div class="meta-box"><div class="k">Priority / DLQ Retries</div><div class="v mono">${job.priority} / ${job.dlqRetryCount}</div></div>
      <div class="meta-box"><div class="k">Created / Completed</div><div class="v mono">${fmtTime(job.createdAt)} / ${fmtTime(job.completedAt)}</div></div>
      <div class="meta-box"><div class="k">Next Eligible Run</div><div class="v mono">${fmtTime(job.nextRunAt)}</div></div>
    </div>

    ${job.lastError ? `<div><h3 class="subhead">Last Error ${job.dlqReason ? `(${escapeHtml(job.dlqReason)})` : ''}</h3><pre class="code-box text-rose">${escapeHtml(job.lastError)}</pre></div>` : ''}
    <div><h3 class="subhead">Payload</h3><pre class="code-box">${escapeHtml(JSON.stringify(job.payload, null, 2))}</pre></div>
    <div><h3 class="subhead">Result</h3><pre class="code-box">${escapeHtml(JSON.stringify(job.result, null, 2))}</pre></div>
    <div><h3 class="subhead">Attempt History</h3>${attemptsHtml}</div>
    <div><h3 class="subhead">Idempotent Effects Ledger</h3>${effectsHtml}</div>
  `;
}

function closeDrawer() {
  state.openJobId = null;
  $('drawer-backdrop').classList.add('hidden');
  $('job-drawer').classList.add('hidden');
}

async function retryDlqJob(jobId) {
  const res = await fetchJson(`/dlq/${encodeURIComponent(jobId)}/retry`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ resetAttempts: true }),
  });
  if (!res.ok || !res.json?.ok) {
    toast(res.json?.error?.message ?? 'Retry failed', 'err');
    return;
  }
  toast(`Re-queued job ${shortId(jobId)} for retry`, 'ok');
  await refreshAll();
  if (state.openJobId === jobId) await openJobDrawer(jobId);
}

/* ----- Data Loading ----- */

async function loadHandlers() {
  const res = await fetchJson('/handlers');
  if (!res.ok || !res.json?.ok) return;
  state.handlers = res.json.data.handlers;

  $('job-type').innerHTML = state.handlers
    .map((h) => `<option value="${escapeHtml(h.type)}">${escapeHtml(h.type)}</option>`)
    .join('');

  $('filter-type').innerHTML = '<option value="">All handlers</option>' + state.handlers
    .map((h) => `<option value="${escapeHtml(h.type)}">${escapeHtml(h.type)}</option>`)
    .join('');

  updateHandlerDesc();
}

function updateHandlerDesc() {
  const selected = $('job-type').value;
  const def = state.handlers.find((h) => h.type === selected);
  $('job-type-desc').textContent = def?.description ?? '';
}

function applyPreset(name) {
  const preset = PRESETS[name];
  if (!preset) return;
  $('job-type').value = preset.type;
  updateHandlerDesc();
  const payload = { ...preset.payload };
  if (name === 'slow') payload.effectKey = `ui-slow-${Date.now()}`;
  $('job-payload').value = JSON.stringify(payload, null, 2);
  $('job-max-attempts').value = preset.maxAttempts;
  $('job-backoff-base').value = preset.backoffBaseMs;
  $('job-backoff-max').value = preset.backoffMaxMs;
  $('job-priority').value = preset.priority;
}

async function refreshAll() {
  try {
    const reqs = [
      fetchJson('/health'),
      fetchJson(`/metrics?windowSec=${state.windowSec}`),
      fetchJson('/jobs?limit=8&offset=0'),
      fetchJson('/dlq?limit=50&offset=0'),
    ];
    if (state.activeTab === 'jobs') {
      const p = new URLSearchParams({
        limit: String(state.jobsPage.limit),
        offset: String(state.jobsPage.offset),
      });
      if (state.jobsPage.status) p.set('status', state.jobsPage.status);
      if (state.jobsPage.type) p.set('type', state.jobsPage.type);
      reqs.push(fetchJson(`/jobs?${p.toString()}`));
    }

    const [healthRes, metricsRes, recentRes, dlqRes, jobsRes] = await Promise.all(reqs);
    renderHealth(healthRes);
    if (metricsRes.ok && metricsRes.json?.ok) renderMetrics(metricsRes.json.data);
    if (recentRes.ok && recentRes.json?.ok) renderRecentJobs(recentRes.json.data.items);
    if (dlqRes.ok && dlqRes.json?.ok) renderDlqTable(dlqRes.json.data);
    if (jobsRes && jobsRes.ok && jobsRes.json?.ok) renderJobsTable(jobsRes.json.data);
  } catch (err) {
    renderHealth({ ok: false });
    console.error('Refresh error:', err);
  }
}

function setTab(name) {
  state.activeTab = name;
  document.querySelectorAll('.tab').forEach((btn) => {
    const active = btn.dataset.tab === name;
    btn.classList.toggle('active', active);
    btn.setAttribute('aria-selected', String(active));
  });
  document.querySelectorAll('.tab-panel').forEach((panel) => {
    panel.classList.toggle('active', panel.id === `tab-${name}`);
  });
  refreshAll();
}

function startPolling() {
  stopPolling();
  if (!state.autoPoll) return;
  state.pollTimer = setInterval(refreshAll, 2000);
}

function stopPolling() {
  if (state.pollTimer) {
    clearInterval(state.pollTimer);
    state.pollTimer = null;
  }
}

/* ----- Events ----- */

document.querySelectorAll('.tab').forEach((btn) => {
  btn.addEventListener('click', () => setTab(btn.dataset.tab));
});
document.querySelectorAll('[data-goto-tab]').forEach((btn) => {
  btn.addEventListener('click', () => setTab(btn.dataset.gotoTab));
});
document.querySelectorAll('[data-preset]').forEach((btn) => {
  btn.addEventListener('click', () => applyPreset(btn.dataset.preset));
});

$('window-select').addEventListener('change', (e) => {
  state.windowSec = Number.parseInt(e.target.value, 10) || 60;
  refreshAll();
});

$('toggle-poll-btn').addEventListener('click', () => {
  state.autoPoll = !state.autoPoll;
  $('poll-indicator').classList.toggle('paused', !state.autoPoll);
  $('poll-label').textContent = state.autoPoll ? 'Live 2s' : 'Paused';
  if (state.autoPoll) startPolling();
  else stopPolling();
});

$('refresh-btn').addEventListener('click', refreshAll);

$('apply-filters-btn').addEventListener('click', () => {
  state.jobsPage.status = $('filter-status').value;
  state.jobsPage.type = $('filter-type').value;
  state.jobsPage.offset = 0;
  refreshAll();
});

$('jobs-prev-btn').addEventListener('click', () => {
  state.jobsPage.offset = Math.max(0, state.jobsPage.offset - state.jobsPage.limit);
  refreshAll();
});

$('jobs-next-btn').addEventListener('click', () => {
  state.jobsPage.offset += state.jobsPage.limit;
  refreshAll();
});

$('job-type').addEventListener('change', updateHandlerDesc);
$('gen-idem-btn').addEventListener('click', () => {
  $('job-idem-key').value = `ui-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
});

$('submit-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  let payload;
  try {
    payload = JSON.parse($('job-payload').value || '{}');
  } catch (err) {
    toast(`Invalid JSON payload: ${err.message}`, 'err');
    return;
  }

  const idemKey = $('job-idem-key').value.trim();
  const body = {
    type: $('job-type').value,
    payload,
    maxAttempts: Number.parseInt($('job-max-attempts').value, 10),
    backoffBaseMs: Number.parseInt($('job-backoff-base').value, 10),
    backoffMaxMs: Number.parseInt($('job-backoff-max').value, 10),
    priority: Number.parseInt($('job-priority').value, 10),
  };

  const res = await fetchJson('/jobs', {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      ...(idemKey ? { 'Idempotency-Key': idemKey } : {}),
    },
    body: JSON.stringify(body),
  });

  const target = $('submit-result');
  const statusClass = res.status === 201 ? 'badge-completed' : res.status === 200 ? 'badge-dup' : 'badge-rose';
  const label = res.status === 201
    ? '201 Created'
    : res.status === 200
      ? '200 Idempotent Replay'
      : `${res.status} ${res.json?.error?.code ?? 'Error'}`;

  const jobId = res.json?.data?.jobId ?? res.json?.error?.details?.existingJobId;
  target.className = '';
  target.innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;gap:8px;flex-wrap:wrap;">
      <span class="badge ${statusClass}">${escapeHtml(label)}</span>
      ${jobId ? `<button class="btn btn-secondary btn-sm" type="button" id="inspect-submitted-btn">Inspect ${escapeHtml(shortId(jobId))}</button>` : ''}
    </div>
    <pre class="code-box">${escapeHtml(JSON.stringify(res.json, null, 2))}</pre>
  `;
  if (jobId) {
    $('inspect-submitted-btn').addEventListener('click', () => openJobDrawer(jobId));
  }

  if (res.status === 201) toast(`Enqueued job ${shortId(jobId)}`, 'ok');
  else if (res.status === 200) toast('Idempotent replay returned existing job', 'warn');
  else toast(res.json?.error?.message ?? 'Submission rejected', 'err');

  await refreshAll();
});

// Delegated table row & retry clicks
document.body.addEventListener('click', (e) => {
  const retryBtn = e.target.closest('[data-retry-id]');
  if (retryBtn) {
    e.stopPropagation();
    retryDlqJob(retryBtn.dataset.retryId);
    return;
  }
  const row = e.target.closest('tr[data-job-id]');
  if (row) {
    openJobDrawer(row.dataset.jobId);
  }
});

$('drawer-retry-btn').addEventListener('click', (e) => {
  if (e.currentTarget.dataset.jobId) retryDlqJob(e.currentTarget.dataset.jobId);
});
$('drawer-close-btn').addEventListener('click', closeDrawer);
$('drawer-backdrop').addEventListener('click', closeDrawer);
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && state.openJobId) closeDrawer();
});

// Boot
await loadHandlers();
applyPreset('transform');
await refreshAll();
startPolling();
