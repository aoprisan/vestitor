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
  statIgnitions: $('#stat-ignitions'),
  statCollisions: $('#stat-collisions'),
  statThreshold: $('#stat-threshold'),
  statActiveTicker: $('#stat-active-ticker'),
  statP95: $('#stat-p95'),
  statSources: $('#stat-sources'),
  signalSummary: $('#signal-summary'),
  modeActionableCount: $('#mode-actionable-count'),
  modeWatchCount: $('#mode-watch-count'),
  modeAllCount: $('#mode-all-count'),
  watchSession: $('#watch-session'),
  watchTicker: $('#watch-ticker'),
  watchThreshold: $('#watch-threshold'),
  watchSources: $('#watch-sources'),
  watchP95: $('#watch-p95'),
  ignitionWatch: $('#ignition-watch'),
  collisionWatch: $('#collision-watch'),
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
  mode: 'watch',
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

function ignitionSignals(event) {
  return event.ignition || [];
}

function surgingSignals(event) {
  return ignitionSignals(event).filter((signal) => signal.state === 'surging');
}

function claimCollisions(event) {
  return event.claim_collisions || [];
}

function queueClass(event) {
  if (event.alerted) return 'actionable';
  const threshold = state.service?.config.threshold ?? 1;
  return event.score >= Math.max(0, threshold - 0.3) ? 'watch' : 'context';
}

function scoreDrivers(event) {
  const labels = {
    source_tier: 'source tier',
    topic_match: 'topic match',
    ticker_match: 'ticker match',
    hard_numbers: 'hard numbers',
    recency: 'recency',
    catalyst: 'catalyst',
    corroboration: 'corroboration',
  };
  return Object.entries(event.score_parts || {})
    .filter(([key, value]) => key !== 'total' && value > 0)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 3)
    .map(([key]) => labels[key] || key.replaceAll('_', ' '));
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
  const classification = queueClass(event);
  if (state.mode === 'actionable' && classification !== 'actionable') return false;
  if (state.mode === 'watch' && classification !== 'watch') return false;
  if (state.activeTickers.size && !allTickers(event).some((t) => state.activeTickers.has(t))) {
    return false;
  }
  const q = state.query.trim().toLowerCase();
  if (!q) return true;
  return (
    event.title.toLowerCase().includes(q) ||
    event.source.toLowerCase().includes(q) ||
    event.raw_text.toLowerCase().includes(q) ||
    ignitionSignals(event).some((signal) => signal.ticker.toLowerCase().includes(q)) ||
    claimCollisions(event).some((collision) =>
      [collision.ticker, collision.axis, collision.prior.matched_phrase, collision.current.matched_phrase]
        .some((value) => value.toLowerCase().includes(q))) ||
    allTickers(event).some((t) => t.toLowerCase().includes(q)) ||
    event.topics.some((t) => t.toLowerCase().includes(q))
  );
}

function card(event, { rank = 1, isNew = false } = {}) {
  const li = document.createElement('li');
  const surges = surgingSignals(event);
  const collisions = claimCollisions(event);
  const classification = queueClass(event);
  li.className = `card is-${classification}${event.alerted ? ' is-alert' : ''}${surges.length ? ' has-ignition' : ''}${collisions.length ? ' has-collision' : ''}${isNew ? ' is-new' : ''}`;
  li.dataset.id = event.id;
  li.tabIndex = 0;
  li.setAttribute('role', 'button');

  const tier = state.service.sources.find((s) => s.id === event.source)?.tier ?? 3;

  const rankBlock = document.createElement('div');
  rankBlock.className = 'card-rank';
  rankBlock.append(
    Object.assign(document.createElement('strong'), { textContent: String(rank) }),
    Object.assign(document.createElement('span'), {
      textContent: collisions.length
        ? 'collision'
        : surges.length
          ? 'ignition'
          : classification === 'actionable'
            ? 'alert'
            : classification,
    }),
  );

  const content = document.createElement('div');
  content.className = 'card-content';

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
      textContent: collisions.length ? 'COLLISION' : surges.length ? 'IGNITION' : 'ALERT',
    }));
  }

  const title = document.createElement('h3');
  title.className = 'card-title';
  title.textContent = event.title;

  const bottom = document.createElement('div');
  bottom.className = 'card-bottom';
  (event.catalysts || []).forEach((c) => bottom.append(tag(c, 'tag-catalyst')));
  claimCollisions(event).forEach((collision) => {
    const kind = collision.kind === 'cross_source' ? 'conflict' : 'reversal';
    const chip = tag(
      `⇄ ${collision.ticker} ${collision.axis} ${kind} ${Math.round(collision.confidence * 100)}%`,
      'tag-collision',
    );
    chip.title = `${collision.prior.matched_phrase} ⇄ ${collision.current.matched_phrase}`;
    bottom.append(chip);
  });
  ignitionSignals(event).forEach((signal) => {
    const ignition = tag(
      `↯ ${signal.ticker} ${signal.state} ${Math.round(signal.intensity * 100)}%`,
      `tag-ignition is-${signal.state}`,
    );
    ignition.title = `${signal.distinct_events} distinct stories · ${signal.distinct_sources} sources · ${signal.window_mins}m window`;
    bottom.append(ignition);
  });
  event.tickers.forEach((t) => bottom.append(tag(t, 'tag-ticker')));
  readThroughs(event).forEach((impact) => bottom.append(impactTag(impact)));
  event.topics.forEach((t) => bottom.append(tag(t)));

  const drivers = document.createElement('p');
  drivers.className = 'card-drivers';
  const driverLabels = scoreDrivers(event);
  drivers.textContent = driverLabels.length ? `Drivers: ${driverLabels.join(' · ')}` : 'No positive score drivers';

  content.append(top, title, bottom, drivers);

  const score = document.createElement('div');
  score.className = 'score';
  const scoreValue = document.createElement('strong');
  scoreValue.textContent = event.score.toFixed(2);
  const proximity = document.createElement('span');
  proximity.className = 'proximity';
  if (event.alerted) {
    proximity.textContent = collisions.length ? 'claim check' : surges.length ? 'surging' : 'actionable';
  } else {
    const points = Math.max(0, Math.round((state.service.config.threshold - event.score) * 100));
    proximity.textContent = `${points} pts to alert`;
  }
  const meter = document.createElement('span');
  meter.className = `meter${event.alerted ? ' is-alert' : ''}`;
  meter.style.setProperty('--threshold', `${state.service.config.threshold * 100}%`);
  const fill = document.createElement('i');
  fill.style.width = `${Math.round(event.score * 100)}%`;
  meter.append(fill);
  const openLabel = document.createElement('span');
  openLabel.className = 'open-label';
  openLabel.textContent = 'View evidence →';
  score.append(scoreValue, proximity, meter, openLabel);

  li.append(rankBlock, content, score);
  return li;
}

function renderFeed() {
  el.feed.replaceChildren();
  state.cards.clear();
  const visible = state.service.events.filter(matches);
  visible.sort((a, b) => {
    if (state.mode === 'all' && a.alerted !== b.alerted) return Number(b.alerted) - Number(a.alerted);
    return b.score - a.score || Date.parse(b.ts_ingested) - Date.parse(a.ts_ingested);
  });
  for (const [index, event] of visible.entries()) {
    const li = card(event, { rank: index + 1 });
    state.cards.set(event.id, li);
    el.feed.append(li);
  }
  el.empty.hidden = visible.length > 0;
  if (!visible.length) {
    const filtered = state.query || state.activeTickers.size;
    el.empty.textContent = filtered
      ? 'Nothing matches the current filters.'
      : state.mode === 'actionable'
        ? 'No actionable alerts. The desk is quiet; switch to Watch to review the closest developing signals.'
        : state.mode === 'watch'
          ? 'No developing signals are close enough to the alert threshold.'
          : 'Waiting for the first real event from the configured sources.';
  }
}

function onEvent(kind, event) {
  noteTickers(event);
  if (event.alerted) notifyAlert(event);
  renderFeed();

  if (kind === 'event' && event.alerted && !document.hidden && state.view === 'stream') {
    // Nothing noisy: alerts are already visually distinct, this is just a nudge.
    el.signalSummary.animate?.([{ opacity: 0.3 }, { opacity: 1 }], { duration: 400 });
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

function syncModeControls() {
  document.querySelectorAll('.queue-mode').forEach((button) => {
    const active = button.dataset.mode === state.mode;
    button.classList.toggle('is-active', active);
    button.setAttribute('aria-pressed', String(active));
  });
  el.alertsOnly.checked = state.mode === 'actionable';
}

function activeTicker() {
  const first = state.service.events.find((event) => allTickers(event).length);
  return first ? allTickers(first)[0] : '—';
}

function renderSignalRail(container, entries, emptyTitle, emptyBody, type) {
  container.replaceChildren();
  if (!entries.length) {
    const empty = document.createElement('div');
    empty.className = 'rail-empty';
    empty.append(
      Object.assign(document.createElement('strong'), { textContent: emptyTitle }),
      Object.assign(document.createElement('p'), { textContent: emptyBody }),
    );
    container.append(empty);
    return;
  }

  for (const { event, signal } of entries.slice(0, 3)) {
    const button = document.createElement('button');
    button.className = 'rail-signal';
    button.dataset.id = event.id;
    const title = document.createElement('strong');
    const meta = document.createElement('span');
    if (type === 'ignition') {
      title.textContent = `${signal.ticker} · ${signal.state}`;
      meta.textContent = `${Math.round(signal.intensity * 100)}% · ${signal.distinct_events} stories · ${signal.distinct_sources} sources`;
    } else {
      title.textContent = `${signal.ticker} · ${signal.axis}`;
      meta.textContent = `${Math.round(signal.confidence * 100)}% · ${signal.kind.replace('_', ' ')}`;
    }
    const headline = document.createElement('span');
    headline.className = 'rail-signal-title';
    headline.textContent = event.title;
    button.append(title, headline, meta);
    button.addEventListener('click', () => openDetail(event.id));
    container.append(button);
  }
}

function renderStats() {
  const health = state.service.snapshot();
  const hourAgo = Date.now() - 3600_000;
  const recentEvents = state.service.events.filter(
    (event) => Date.parse(event.ts_ingested) >= hourAgo,
  );
  const alerts = recentEvents.filter(
    (e) => e.alerted && Date.parse(e.ts_ingested) >= hourAgo,
  ).length;
  const watch = state.service.events.filter((event) => queueClass(event) === 'watch').length;
  const ignitionEntries = state.service.events.flatMap((event) =>
    surgingSignals(event).map((signal) => ({ event, signal })),
  );
  const collisionEntries = state.service.events.flatMap((event) =>
    claimCollisions(event).map((signal) => ({ event, signal })),
  );
  const ticker = activeTicker();
  const latestSession = state.service.events[0]?.market_session;
  const sourcesOk = health.adapters_configured - health.adapters_unhealthy.length;
  const sourceSummary = `${sourcesOk}/${health.adapters_configured}`;
  const p95 = secs(health.latency.p95_secs);

  el.signalSummary.textContent = alerts
    ? `${alerts} actionable ${alerts === 1 ? 'alert' : 'alerts'} · ${watch} developing ${watch === 1 ? 'signal' : 'signals'} under watch`
    : `No actionable alerts · monitoring ${watch} developing ${watch === 1 ? 'signal' : 'signals'}`;
  el.statThreshold.textContent = state.service.config.threshold.toFixed(2);
  el.statActiveTicker.textContent = ticker;
  el.modeActionableCount.textContent = String(state.service.events.filter((event) => event.alerted).length);
  el.modeWatchCount.textContent = String(watch);
  el.modeAllCount.textContent = String(state.service.events.length);

  el.statIgnitions.textContent = String(ignitionEntries.length);
  el.statCollisions.textContent = String(collisionEntries.length);
  el.statP95.textContent = p95;
  el.statP95.style.color =
    health.latency.within_target === false ? 'var(--alert)' : 'var(--fg)';
  el.statSources.textContent = sourceSummary;

  el.watchSession.textContent = latestSession ? sessionLabel(latestSession) : 'awaiting event';
  el.watchTicker.textContent = ticker;
  el.watchThreshold.textContent = state.service.config.threshold.toFixed(2);
  el.watchSources.textContent = sourceSummary;
  el.watchP95.textContent = p95;
  el.watchSources.className = health.adapters_unhealthy.length ? 'is-bad' : 'is-good';

  renderSignalRail(
    el.ignitionWatch,
    ignitionEntries,
    'No narrative ignition yet',
    'Independent-source acceleration around a ticker will appear here with exact evidence.',
    'ignition',
  );
  renderSignalRail(
    el.collisionWatch,
    collisionEntries,
    'No claim collisions yet',
    'Opposing reports or same-source reversals will appear here for review.',
    'collision',
  );
  syncModeControls();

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
  claimCollisions(event).forEach((collision) =>
    flags.append(tag(
      `⇄ ${collision.ticker} ${collision.axis} ${collision.kind.replace('_', ' ')} ${Math.round(collision.confidence * 100)}%`,
      'tag-collision',
    )),
  );
  ignitionSignals(event).forEach((signal) =>
    flags.append(tag(
      `↯ ${signal.ticker} ${signal.state} ${Math.round(signal.intensity * 100)}%`,
      `tag-ignition is-${signal.state}`,
    )),
  );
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
        claimCollisions(event).length
          ? 'CLAIM COLLISION'
          : surgingSignals(event).length
            ? 'IGNITION ALERT'
          : event.score < state.service.config.threshold
            ? 'PRIORITY ALERT'
            : 'ALERT',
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

  const ignitionWrap = document.createElement('div');
  ignitionWrap.className = 'ignition-detail';
  for (const signal of ignitionSignals(event)) {
    const section = document.createElement('section');
    section.className = `ignition-signal is-${signal.state}`;
    const heading = document.createElement('div');
    heading.className = 'ignition-heading';
    heading.append(
      Object.assign(document.createElement('strong'), {
        textContent: `↯ ${signal.ticker} · ${signal.state}`,
      }),
      Object.assign(document.createElement('span'), {
        textContent: `${Math.round(signal.intensity * 100)}% intensity`,
      }),
    );
    const summary = document.createElement('p');
    summary.textContent = `${signal.distinct_events} distinct stories from ${signal.distinct_sources} sources inside ${signal.window_mins} minutes`;
    const list = document.createElement('ol');
    list.className = 'ignition-evidence';
    for (const evidence of signal.evidence) {
      const item = document.createElement('li');
      const link = document.createElement('a');
      link.href = evidence.canonical_url;
      link.target = '_blank';
      link.rel = 'noopener noreferrer';
      link.textContent = evidence.title;
      const meta = document.createElement('span');
      meta.textContent = `${evidence.source} · ${ago(evidence.ts_ingested)} · ${evidence.exposure.replace('_', ' ')} ${Math.round(evidence.exposure_confidence * 100)}% · weight ${evidence.weight.toFixed(2)}`;
      item.append(link, meta);
      list.append(item);
    }
    section.append(heading, summary, list);
    ignitionWrap.append(section);
  }

  const collisionWrap = document.createElement('div');
  collisionWrap.className = 'collision-detail';
  for (const collision of claimCollisions(event)) {
    const section = document.createElement('section');
    section.className = 'collision-signal';
    const heading = document.createElement('div');
    heading.className = 'collision-heading';
    heading.append(
      Object.assign(document.createElement('strong'), {
        textContent: `⇄ ${collision.ticker} · ${collision.axis}`,
      }),
      Object.assign(document.createElement('span'), {
        textContent: `${collision.kind.replace('_', ' ')} · ${Math.round(collision.confidence * 100)}%`,
      }),
    );
    const comparison = document.createElement('div');
    comparison.className = 'collision-comparison';
    for (const [side, evidence] of [['prior', collision.prior], ['current', collision.current]]) {
      const claim = document.createElement('div');
      claim.className = `collision-claim is-${evidence.direction}`;
      const label = document.createElement('span');
      label.textContent = `${side} · ${evidence.direction} · “${evidence.matched_phrase}”`;
      const link = document.createElement('a');
      link.href = evidence.canonical_url;
      link.target = '_blank';
      link.rel = 'noopener noreferrer';
      link.textContent = evidence.title;
      const meta = document.createElement('small');
      meta.textContent = `${evidence.source} · ${ago(evidence.ts_ingested)} · phrase confidence ${Math.round(evidence.confidence * 100)}%`;
      claim.append(label, link, meta);
      comparison.append(claim);
    }
    const timing = document.createElement('p');
    timing.textContent = `${collision.minutes_apart} minutes apart. “Cross source” means independent source sets; “reversal” means the source changed its own directional claim.`;
    section.append(heading, comparison, timing);
    collisionWrap.append(section);
  }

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
  if (claimCollisions(event).length) {
    body.append(label('claim collision'), collisionWrap);
  }
  if (ignitionSignals(event).length) {
    body.append(label('narrative ignition'), ignitionWrap);
  }
  if (readThroughs(event).length) {
    body.append(label('economic read-throughs'), impactWrap);
  }
  body.append(label('score breakdown'), parts, label('sources'), wrap, meta);
  el.detail.showModal();
  // A reused dialog retains its scroll offset after close. Always reveal the
  // title and close control when a different event is opened, especially on
  // short mobile viewports.
  el.detail.scrollTop = 0;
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
    state.mode = el.alertsOnly.checked ? 'actionable' : 'all';
    syncModeControls();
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
  state.mode = state.service.events.some((event) => event.alerted)
    ? 'actionable'
    : state.service.events.some((event) => queueClass(event) === 'watch')
      ? 'watch'
      : 'all';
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
  document.querySelectorAll('.queue-mode').forEach((button) => {
    button.addEventListener('click', () => {
      state.mode = button.dataset.mode;
      syncModeControls();
      renderFeed();
    });
  });
