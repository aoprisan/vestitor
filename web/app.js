// UI for the live alert console: renders persisted events, the SSE stream,
// service health and per-event score breakdown.

import { LiveService } from './live-service.js';
import {
  notificationsSupported,
  requestAlertPermission,
  showAlertNotification,
} from './notifications.js';

const $ = (sel) => document.querySelector(sel);

const el = {
  feed: $('#feed'),
  empty: $('#empty'),
  chips: $('#chips'),
  q: $('#q'),
  alertsOnly: $('#alerts-only'),
  pause: $('#pause'),
  conn: $('#conn'),
  connLabel: $('#conn-label'),
  status: $('#status'),
  notifications: $('#notifications'),
  install: $('#install'),
  statAlerts: $('#stat-alerts'),
  statEvents: $('#stat-events'),
  statP95: $('#stat-p95'),
  statSources: $('#stat-sources'),
  healthOverall: $('#health-overall'),
  healthRows: $('#health-table tbody'),
  latencyNote: $('#latency-note'),
  detail: $('#detail'),
  detailBody: $('#detail-body'),
  toast: $('#toast'),
  swState: $('#sw-state'),
};

const state = {
  service: null,
  cards: new Map(), // event id -> <li>
  tickers: new Set(),
  activeTickers: new Set(),
  query: '',
  alertsOnly: false,
  notified: new Set(),
  view: 'stream',
};

// --- formatting ----------------------------------------------------------

function ago(iso) {
  if (!iso) return '—';
  const secs = Math.max(0, (Date.now() - Date.parse(iso)) / 1000);
  if (secs < 60) return `${Math.round(secs)}s ago`;
  if (secs < 3600) return `${Math.round(secs / 60)}m ago`;
  if (secs < 86400) return `${Math.round(secs / 3600)}h ago`;
  return `${Math.round(secs / 86400)}d ago`;
}

const secs = (v) => (v === null || v === undefined ? '—' : `${v.toFixed(1)}s`);

function latencyOf(event) {
  if (!event.ts_published) return null;
  const d = (Date.parse(event.ts_ingested) - Date.parse(event.ts_published)) / 1000;
  return d < 0 ? null : d;
}

/** Human label for a market session; only non-regular sessions are shown. */
function sessionLabel(session) {
  return { pre_market: 'pre-mkt', after_hours: 'after-hrs', closed: 'mkt closed' }[session] || session;
}

function tag(text, cls = '') {
  const s = document.createElement('span');
  s.className = `tag ${cls}`.trim();
  s.textContent = text;
  return s;
}

function readThroughs(event) {
  return event.read_through || [];
}

function allTickers(event) {
  return [...event.tickers, ...readThroughs(event).map((impact) => impact.ticker)];
}

function impactPath(impact) {
  return impact.path
    .map((ticker, index) =>
      index === 0 ? ticker : `—${impact.relationships[index - 1]}→ ${ticker}`,
    )
    .join(' ');
}

function impactTag(impact) {
  const chip = tag(`↳ ${impact.ticker} ${Math.round(impact.confidence * 100)}%`, 'tag-impact');
  chip.title = `${impact.catalyst}: ${impactPath(impact)}`;
  return chip;
}

// --- feed ---------------------------------------------------------------

function matches(event) {
  if (state.alertsOnly && !event.alerted) return false;
  if (state.activeTickers.size && !allTickers(event).some((t) => state.activeTickers.has(t))) {
    return false;
  }
  const q = state.query.trim().toLowerCase();
  if (!q) return true;
  return (
    event.title.toLowerCase().includes(q) ||
    event.source.toLowerCase().includes(q) ||
    event.raw_text.toLowerCase().includes(q) ||
    allTickers(event).some((t) => t.toLowerCase().includes(q)) ||
    event.topics.some((t) => t.toLowerCase().includes(q))
  );
}

function card(event, { isNew = false } = {}) {
  const li = document.createElement('li');
  li.className = `card${event.alerted ? ' is-alert' : ''}${isNew ? ' is-new' : ''}`;
  li.dataset.id = event.id;
  li.tabIndex = 0;
  li.setAttribute('role', 'button');

  const tier = state.service.sources.find((s) => s.id === event.source)?.tier ?? 3;

  const top = document.createElement('div');
  top.className = 'card-top';
  const time = document.createElement('span');
  time.dataset.time = event.ts_ingested;
  time.textContent = ago(event.ts_ingested);
  top.append(time, Object.assign(document.createElement('span'), {
    className: 'card-source',
    textContent: event.source,
  }));
  top.append(Object.assign(document.createElement('span'), {
    className: `tier tier-${tier}`,
    textContent: `t${tier}`,
  }));
  if (event.sources.length > 1) {
    top.append(Object.assign(document.createElement('span'), {
      className: 'corroborated',
      textContent: `+${event.sources.length - 1} corroborating`,
    }));
  }
  if (event.market_session && event.market_session !== 'regular') {
    top.append(Object.assign(document.createElement('span'), {
      className: 'session',
      textContent: sessionLabel(event.market_session),
    }));
  }
  if (event.alerted) {
    top.append(Object.assign(document.createElement('span'), {
      className: 'flag',
      textContent: 'ALERT',
    }));
  }

  const title = document.createElement('h3');
  title.className = 'card-title';
  title.textContent = event.title;

  const bottom = document.createElement('div');
  bottom.className = 'card-bottom';
  (event.catalysts || []).forEach((c) => bottom.append(tag(c, 'tag-catalyst')));
  event.tickers.forEach((t) => bottom.append(tag(t, 'tag-ticker')));
  readThroughs(event).forEach((impact) => bottom.append(impactTag(impact)));
  event.topics.forEach((t) => bottom.append(tag(t)));

  const score = document.createElement('div');
  score.className = 'score';
  const meter = document.createElement('span');
  meter.className = `meter${event.alerted ? ' is-alert' : ''}`;
  meter.style.setProperty('--threshold', `${state.service.config.threshold * 100}%`);
  const fill = document.createElement('i');
  fill.style.width = `${Math.round(event.score * 100)}%`;
  meter.append(fill);
  score.append(meter, Object.assign(document.createElement('span'), {
    textContent: event.score.toFixed(2),
  }));
  bottom.append(score);

  li.append(top, title, bottom);
  return li;
}

function renderFeed() {
  el.feed.replaceChildren();
  state.cards.clear();
  const visible = state.service.events.filter(matches);
  for (const event of visible) {
    const li = card(event);
    state.cards.set(event.id, li);
    el.feed.append(li);
  }
  el.empty.hidden = visible.length > 0;
  if (!visible.length) {
    el.empty.textContent = state.service.events.length
      ? 'Nothing matches that filter.'
      : 'Waiting for the first real event from the configured sources.';
  }
}

function onEvent(kind, event) {
  noteTickers(event);
  if (event.alerted) notifyAlert(event);

  if (kind === 'update') {
    const existing = state.cards.get(event.id);
    if (existing) {
      const replacement = card(event);
      replacement.classList.add('is-updated');
      existing.replaceWith(replacement);
      state.cards.set(event.id, replacement);
    } else if (matches(event)) {
      renderFeed();
    }
  } else if (matches(event)) {
    const li = card(event, { isNew: true });
    state.cards.set(event.id, li);
    el.feed.prepend(li);
    el.empty.hidden = true;
    // The ring is capped; the DOM should not outgrow it either.
    while (el.feed.children.length > 200) {
      const last = el.feed.lastElementChild;
      state.cards.delete(last.dataset.id);
      last.remove();
    }
  }

  if (kind === 'event' && event.alerted && !document.hidden && state.view === 'stream') {
    // Nothing noisy: alerts are already visually distinct, this is just a nudge.
    el.statAlerts.animate?.([{ opacity: 0.3 }, { opacity: 1 }], { duration: 400 });
  }

  renderStats();
  if (state.view === 'health') renderHealth();
}

// --- native alerts -------------------------------------------------------

function syncNotificationButton() {
  if (!notificationsSupported()) {
    el.notifications.hidden = true;
    return;
  }
  const permission = Notification.permission;
  el.notifications.hidden = false;
  el.notifications.disabled = permission === 'denied';
  el.notifications.textContent =
    permission === 'granted'
      ? 'Alerts on'
      : permission === 'denied'
        ? 'Alerts blocked'
        : 'Enable alerts';
  el.notifications.setAttribute('aria-pressed', String(permission === 'granted'));
  el.notifications.title =
    permission === 'denied'
      ? 'Notifications are blocked in browser settings'
      : 'Show a native notification for every live Vestitor alert';
}

async function notifyAlert(event) {
  const notificationKey = `${event.id}\n${event.title}\n${event.raw_text}`;
  if (
    !notificationsSupported()
    || Notification.permission !== 'granted'
    || state.notified.has(notificationKey)
  ) {
    return;
  }
  state.notified.add(notificationKey);
  try {
    await showAlertNotification(event);
  } catch (error) {
    state.notified.delete(notificationKey);
    toast(`Could not show alert: ${error.message}`);
  }
}

function wireNotifications() {
  syncNotificationButton();
  el.notifications.addEventListener('click', async () => {
    const permission = await requestAlertPermission();
    syncNotificationButton();
    if (permission === 'granted') {
      toast('Native alerts enabled. New live alerts will notify you.');
    }
  });
}

/** Add any tickers this event introduced, redrawing the chip row if it grew. */
function noteTickers(event) {
  const before = state.tickers.size;
  allTickers(event).forEach((t) => state.tickers.add(t));
  if (state.tickers.size !== before) renderChips();
}

function renderChips() {
  el.chips.replaceChildren();
  for (const ticker of [...state.tickers].sort()) {
    const b = document.createElement('button');
    b.className = `chip${state.activeTickers.has(ticker) ? ' is-on' : ''}`;
    b.textContent = ticker;
    b.setAttribute('aria-pressed', String(state.activeTickers.has(ticker)));
    b.addEventListener('click', () => {
      if (state.activeTickers.has(ticker)) state.activeTickers.delete(ticker);
      else state.activeTickers.add(ticker);
      renderChips();
      renderFeed();
    });
    el.chips.append(b);
  }
}

// --- stats and health ---------------------------------------------------

function renderStats() {
  const health = state.service.snapshot();
  const hourAgo = Date.now() - 3600_000;
  const alerts = state.service.events.filter(
    (e) => e.alerted && Date.parse(e.ts_ingested) >= hourAgo,
  ).length;

  el.statAlerts.textContent = alerts;
  el.statEvents.textContent = state.service.events.length;
  el.statP95.textContent = secs(health.latency.p95_secs);
  el.statP95.style.color =
    health.latency.within_target === false ? 'var(--alert)' : 'var(--fg)';
  el.statSources.textContent = `${health.adapters_configured - health.adapters_unhealthy.length}/${health.adapters_configured}`;

  el.status.textContent = health.status;
  el.status.className = `pill pill-${health.status}`;
  el.status.title =
    health.adapters_unhealthy.length > 0
      ? `unhealthy: ${health.adapters_unhealthy.join(', ')}`
      : 'all configured sources healthy';
}

function renderHealth() {
  const h = state.service.snapshot();
  const rows = [
    ['status', h.status],
    ['uptime', `${Math.floor(h.uptime_secs / 60)}m`],
    ['sources', `${h.adapters_configured - h.adapters_unhealthy.length}/${h.adapters_configured} ok`],
    ['p50 latency', secs(h.latency.p50_secs)],
    ['p95 latency', secs(h.latency.p95_secs)],
    ['samples', h.latency.samples],
    ['target', `${h.latency.target_secs}s ${h.latency.within_target ? 'met' : 'missed'}`],
    ['recent buffered', h.events.recent_buffered],
    ['dedup index', h.events.dedup_index],
    ['subscribers', h.stream_subscribers],
  ];
  el.healthOverall.replaceChildren(
    ...rows.map(([k, v]) => {
      const wrap = document.createElement('div');
      wrap.append(
        Object.assign(document.createElement('dt'), { textContent: k }),
        Object.assign(document.createElement('dd'), { textContent: String(v) }),
      );
      return wrap;
    }),
  );
  el.latencyNote.textContent = h.latency.note;

  el.healthRows.replaceChildren(
    ...h.adapters.map((a) => {
      const tr = document.createElement('tr');
      if (a.consecutive_failures > 0 || !a.last_success) tr.className = 'row-bad';
      const cells = [
        [a.id, ''],
        [a.kind, ''],
        [a.tier, 'num'],
        [`${a.poll_interval_secs}s`, 'num'],
        [ago(a.last_success), ''],
        [a.items_seen, 'num'],
        [a.events_new, 'num'],
        [a.events_merged, 'num'],
        [a.events_suppressed, 'num'],
        [secs(a.latency_p50_secs), 'num'],
        [secs(a.latency_p95_secs), 'num'],
        [a.consecutive_failures, 'num'],
        [a.last_error ?? '', a.last_error ? 'err' : ''],
      ];
      for (const [value, cls] of cells) {
        const td = document.createElement('td');
        td.className = cls;
        td.textContent = String(value);
        tr.append(td);
      }
      return tr;
    }),
  );
}

// --- detail -------------------------------------------------------------

function openDetail(id) {
  const event = state.service.events.find((e) => e.id === id);
  if (!event) return;

  const body = el.detailBody;
  body.replaceChildren();

  const h = document.createElement('h3');
  h.textContent = event.title;
  const raw = document.createElement('p');
  raw.className = 'raw';
  raw.textContent = event.raw_text;

  const flags = document.createElement('div');
  flags.className = 'card-bottom';
  flags.style.marginBottom = '14px';
  (event.catalysts || []).forEach((c) => flags.append(tag(c, 'tag-catalyst')));
  event.tickers.forEach((t) => flags.append(tag(t, 'tag-ticker')));
  readThroughs(event).forEach((impact) => flags.append(impactTag(impact)));
  event.topics.forEach((t) => flags.append(tag(t)));
  if (event.market_session) {
    flags.append(tag(sessionLabel(event.market_session), 'tag-session'));
  }
  if (event.alerted) {
    flags.append(Object.assign(document.createElement('span'), {
      className: 'flag',
      textContent:
        event.score < state.service.config.threshold ? 'PRIORITY ALERT' : 'ALERT',
    }));
  }

  const parts = document.createElement('div');
  parts.className = 'parts';
  const order = [
    'source_tier', 'topic_match', 'ticker_match', 'hard_numbers',
    'recency', 'catalyst', 'corroboration', 'total',
  ];
  const weights = state.service.config.weights;
  for (const key of order) {
    const value = event.score_parts[key] ?? 0;
    const row = document.createElement('div');
    row.className = `part${key === 'total' ? ' is-total' : ''}`;
    const label = key === 'total' ? 'total' : `${key} ×${weights[key]}`;
    const bar = document.createElement('span');
    bar.className = 'bar';
    const fill = document.createElement('i');
    fill.style.width = `${Math.round(value * 100)}%`;
    if (key === 'total') fill.style.background = event.alerted ? 'var(--alert)' : 'var(--fg-faint)';
    bar.append(fill);
    row.append(
      Object.assign(document.createElement('span'), { textContent: label }),
      bar,
      Object.assign(document.createElement('span'), {
        className: 'val',
        textContent: value.toFixed(2),
      }),
    );
    parts.append(row);
  }

  const srcTable = document.createElement('table');
  srcTable.className = 'table';
  srcTable.innerHTML =
    '<thead><tr><th>source</th><th>published</th><th>ingested</th><th class="num">latency</th></tr></thead>';
  const tbody = document.createElement('tbody');
  for (const s of event.sources) {
    const tr = document.createElement('tr');
    const lat =
      s.ts_published === null
        ? '—'
        : secs((Date.parse(s.ts_ingested) - Date.parse(s.ts_published)) / 1000);
    for (const [v, cls] of [
      [s.source, ''],
      [s.ts_published ? new Date(s.ts_published).toLocaleTimeString() : 'none', ''],
      [new Date(s.ts_ingested).toLocaleTimeString(), ''],
      [lat, 'num'],
    ]) {
      const td = document.createElement('td');
      td.className = cls;
      td.textContent = v;
      tr.append(td);
    }
    tbody.append(tr);
  }
  srcTable.append(tbody);
  const wrap = document.createElement('div');
  wrap.className = 'table-wrap';
  wrap.append(srcTable);

  const impactWrap = document.createElement('div');
  impactWrap.className = 'table-wrap impact-table';
  const impactTable = document.createElement('table');
  impactTable.className = 'table';
  impactTable.innerHTML =
    '<thead><tr><th>ticker</th><th>catalyst</th><th>economic path</th><th class="num">confidence</th></tr></thead>';
  const impactBody = document.createElement('tbody');
  for (const impact of readThroughs(event)) {
    const tr = document.createElement('tr');
    for (const [value, cls] of [
      [impact.ticker, 'impact-ticker'],
      [impact.catalyst, ''],
      [impactPath(impact), 'impact-path'],
      [`${Math.round(impact.confidence * 100)}%`, 'num'],
    ]) {
      const td = document.createElement('td');
      td.className = cls;
      td.textContent = value;
      tr.append(td);
    }
    impactBody.append(tr);
  }
  impactTable.append(impactBody);
  impactWrap.append(impactTable);

  const meta = document.createElement('p');
  meta.className = 'meta';
  meta.textContent = `id ${event.id}\n${event.canonical_url}\nlatency ${secs(latencyOf(event))} · threshold ${state.service.config.threshold}`;
  meta.style.whiteSpace = 'pre-wrap';

  const label = (text) => {
    const p = document.createElement('h2');
    p.style.cssText =
      'font-size:11px;text-transform:uppercase;letter-spacing:.13em;color:var(--fg-faint);margin:0 0 8px';
    p.textContent = text;
    return p;
  };

  body.append(h, raw, flags);
  if (readThroughs(event).length) {
    body.append(label('economic read-throughs'), impactWrap);
  }
  body.append(label('score breakdown'), parts, label('sources'), wrap, meta);
  el.detail.showModal();
}

// --- shell --------------------------------------------------------------

function setView(view) {
  state.view = view;
  for (const tab of document.querySelectorAll('.tab')) {
    const on = tab.dataset.view === view;
    tab.classList.toggle('is-active', on);
    tab.setAttribute('aria-selected', String(on));
  }
  for (const section of document.querySelectorAll('.view')) {
    section.hidden = section.id !== `view-${view}`;
  }
  if (view === 'health') renderHealth();
}

function setConn() {
  const offline = !navigator.onLine;
  const connection = state.service?.connection ?? 'connecting';
  const paused = connection === 'paused';
  const live = connection === 'live';
  const cls = offline
    ? 'pill-offline'
    : paused
      ? 'pill-paused'
      : live
        ? 'pill-live'
        : 'pill-offline';
  el.conn.className = `pill ${cls}`;
  el.connLabel.textContent = offline ? 'offline' : connection;
  el.conn.title = offline
    ? 'The browser is offline.'
    : paused
      ? 'Live stream paused'
      : live
        ? 'Connected to the live Vestitor stream'
        : 'Waiting for the live Vestitor stream';
}

function toast(message, actionLabel, action) {
  el.toast.replaceChildren(document.createTextNode(message));
  if (actionLabel) {
    const b = document.createElement('button');
    b.className = 'btn';
    b.textContent = actionLabel;
    b.addEventListener('click', action);
    el.toast.append(b);
  }
  el.toast.hidden = false;
  if (!actionLabel) setTimeout(() => (el.toast.hidden = true), 4000);
}

function wireControls() {
  document.querySelectorAll('.tab').forEach((tab) => {
    tab.addEventListener('click', () => setView(tab.dataset.view));
  });

  el.q.addEventListener('input', () => {
    state.query = el.q.value;
    renderFeed();
  });

  el.alertsOnly.addEventListener('change', () => {
    state.alertsOnly = el.alertsOnly.checked;
    renderFeed();
  });

  el.pause.addEventListener('click', () => {
    const paused = !state.service.paused;
    if (paused) state.service.pause();
    else state.service.start();
    el.pause.textContent = paused ? 'Resume' : 'Pause';
    el.pause.setAttribute('aria-pressed', String(paused));
    setConn();
  });

  el.feed.addEventListener('click', (e) => {
    const li = e.target.closest('.card');
    if (li) openDetail(li.dataset.id);
  });
  el.feed.addEventListener('keydown', (e) => {
    if (e.key !== 'Enter' && e.key !== ' ') return;
    const li = e.target.closest('.card');
    if (!li) return;
    e.preventDefault();
    openDetail(li.dataset.id);
  });

  el.detail.addEventListener('click', (e) => {
    if (e.target.dataset.close !== undefined) el.detail.close();
  });

  document.addEventListener('keydown', (e) => {
    const typing = /^(INPUT|TEXTAREA|SELECT)$/.test(e.target.tagName);
    if (e.key === '/' && !typing) {
      e.preventDefault();
      setView('stream');
      el.q.focus();
    } else if (e.key === 'a' && !typing) {
      el.alertsOnly.checked = !el.alertsOnly.checked;
      el.alertsOnly.dispatchEvent(new Event('change'));
    } else if (e.key === 'p' && !typing) {
      el.pause.click();
    }
  });

  addEventListener('online', setConn);
  addEventListener('offline', setConn);
}

function registerServiceWorker() {
  if (!('serviceWorker' in navigator)) {
    el.swState.textContent = 'This browser has no service worker support, so offline is unavailable.';
    return;
  }
  navigator.serviceWorker
    .register('./sw.js')
    .then((reg) => {
      el.swState.textContent = 'Service worker registered.';
      reg.addEventListener('updatefound', () => {
        const worker = reg.installing;
        worker?.addEventListener('statechange', () => {
          if (worker.state === 'installed' && navigator.serviceWorker.controller) {
            toast('A new version is available.', 'Reload', () => location.reload());
          }
        });
      });
    })
    .catch((err) => {
      el.swState.textContent = `Service worker registration failed: ${err.message}`;
    });
}

function wireInstallPrompt() {
  let deferred = null;
  addEventListener('beforeinstallprompt', (e) => {
    e.preventDefault();
    deferred = e;
    el.install.hidden = false;
  });
  el.install.addEventListener('click', async () => {
    if (!deferred) return;
    el.install.hidden = true;
    deferred.prompt();
    deferred = null;
  });
  addEventListener('appinstalled', () => {
    el.install.hidden = true;
  });
}

async function boot() {
  wireControls();
  wireNotifications();
  wireInstallPrompt();
  registerServiceWorker();

  try {
    state.service = await LiveService.load();
  } catch (err) {
    el.empty.hidden = false;
    el.empty.textContent = `Could not connect to the Vestitor service: ${err.message}`;
    el.conn.className = 'pill pill-offline';
    el.connLabel.textContent = 'disconnected';
    return;
  }

  state.service.subscribe(onEvent);
  state.service.subscribeConnection(setConn);
  state.service.subscribeHealth(() => {
    renderStats();
    if (state.view === 'health') renderHealth();
  });
  state.service.events.forEach((event) =>
    allTickers(event).forEach((ticker) => state.tickers.add(ticker)),
  );
  renderChips();
  renderFeed();
  renderStats();
  state.service.start();
  setConn();

  // Relative timestamps age in place rather than on the next event.
  setInterval(() => {
    for (const node of el.feed.querySelectorAll('[data-time]')) {
      node.textContent = ago(node.dataset.time);
    }
    renderStats();
    if (state.view === 'health') renderHealth();
  }, 10_000);

  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) renderStats();
  });
}

boot();
