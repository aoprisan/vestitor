/**
 * Vestitor — Phase 2 alert surface. Entry point and wiring.
 *
 * Scope of this build: the streaming list, the reconnect logic, the liveness
 * signalling around both, and the health strip. Filters and push notifications
 * are deliberately absent — see web/README.md.
 *
 * No framework, no build step. The justification is in web/README.md under
 * "Stack"; the short version is that this screen has one list, one strip and
 * one status bar, and hand-written DOM for that is smaller than the runtime of
 * anything that would manage it for us.
 */

import { apiUrl, endpointLabel, getConfig, setConfig } from './lib/config.js';
import { EventStream, State, supportsStreaming } from './lib/sse.js';
import { EventStore } from './lib/store.js';
import { ListView } from './lib/view.js';
import { HealthStrip } from './lib/health.js';
import {
  countdown, dur, etTime, etZone, getSkewMs, localTime, serverNow, session,
} from './lib/clock.js';

const $ = (id) => document.getElementById(id);

const els = {
  body: document.body,
  conn: $('conn'),
  connText: $('conn-text'),
  connSub: $('conn-sub'),
  downBand: $('down-band'),
  clockLocal: $('clock-local'),
  clockEt: $('clock-et'),
  clockEtZ: $('clock-et-z'),
  session: $('session'),
  list: $('list'),
  empty: $('empty'),
  count: $('count'),
  skew: $('skew'),
  endpointLabel: $('endpoint-label'),
  cfg: $('cfg'),
  cfgToggle: $('cfg-toggle'),
  cfgEndpoint: $('cfg-endpoint'),
  cfgBackfill: $('cfg-backfill'),
};

const store = new EventStore();
const view = new ListView(els.list, els.empty);

const health = new HealthStrip({
  statusEl: $('health-status'),
  latEl: $('health-lat'),
  listEl: $('adapters'),
  onReachable: () => {
    const { state } = stream.status;
    if (state === State.DOWN || state === State.CONNECTING) {
      stream.reconnectNow({ resetBackoff: true, reason: 'service answered /health' });
    }
  },
});

/** Client clock at the last event that actually arrived over the wire. */
let lastLiveEventAt = null;

/**
 * What the last reconnect's backfill turned up. Sticky for a minute: a note
 * that the next incoming event immediately overwrites is one you will never
 * see, and "you missed 14 events" is precisely the thing worth reading.
 */
let gapNote = { text: '', until: 0 };

/* ── stream ─────────────────────────────────────────────────────────────── */

const stream = new EventStream({
  url: () => apiUrl('/stream'),
  onFrame: handleFrame,
  onState: renderConnection,
  onOpen: () => {
    // The service assigns an SSE id per event but does not replay from
    // Last-Event-ID, so a dropped connection is a real hole in the list. Close
    // it from /recent on every connect and mark what came back, so a gap is
    // something you can see rather than something you have to trust didn't
    // happen.
    backfill();
    health.refresh();
  },
});

function handleFrame(frame) {
  // Named frames only: the service emits `event` and `update`. A default
  // `message` frame would be something else entirely and is not ours to guess at.
  if (frame.type !== 'event' && frame.type !== 'update') return;

  let ev;
  try {
    ev = JSON.parse(frame.data);
  } catch {
    return; // a malformed frame is the server's bug, not a reason to stop
  }
  if (!ev || typeof ev.id !== 'string') return;

  lastLiveEventAt = performance.now();
  apply(store.upsert(ev, { origin: 'live', nowMs: serverNow() }), { flashIt: true });
  syncCount();
}

/** Push one upsert result into the DOM, honouring the store's tail cap. */
function apply({ row, isNew, changed, evicted }, { flashIt }) {
  if (isNew) view.insert(row);
  else if (changed) view.update(row, { flashIt });
  for (const id of evicted || []) view.remove(id);
  return isNew;
}

/** Merge /recent after a connect. First load fills the screen; later ones close gaps. */
async function backfill() {
  const { backfill: n } = getConfig();
  if (n <= 0) return;
  const firstLoad = store.size === 0;

  try {
    const res = await fetch(apiUrl(`/recent?n=${n}`), { cache: 'no-store', credentials: 'omit' });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const body = await res.json();
    const events = Array.isArray(body.events) ? body.events : [];

    // Oldest first, so insertion walks the list in the direction it is sorted.
    let recovered = 0;
    for (const ev of events.slice().reverse()) {
      const inserted = apply(
        store.upsert(ev, { origin: firstLoad ? 'backfill' : 'gap', nowMs: serverNow() }),
        { flashIt: false },
      );
      if (inserted && !firstLoad) recovered += 1;
    }
    if (recovered) note(`${recovered} recovered after reconnect`, 60_000);
    syncCount();
  } catch (err) {
    // Backfill failing is worth saying out loud: it means the list has a hole
    // in it that nothing else is going to fill.
    note(`backfill failed: ${err?.message || err}`, 120_000);
    syncCount();
  }
}

function note(text, ttlMs) {
  gapNote = { text, until: Date.now() + ttlMs };
}

/* ── connection rendering ───────────────────────────────────────────────── */

/**
 * The loudest thing on the page. A feed that has stopped delivering while still
 * looking live is the failure this whole surface is built to make impossible,
 * so it gets the bar colour, a banner, the tab title and the favicon.
 */
function renderConnection(status) {
  const s = status.state;
  els.body.dataset.conn = s;
  els.conn.dataset.state = s;

  const label = {
    [State.INIT]: 'INIT',
    [State.CONNECTING]: 'CONNECTING',
    [State.OPENING]: 'NO DATA YET',
    [State.LIVE]: 'LIVE',
    [State.STALE]: 'NO HEARTBEAT',
    [State.DOWN]: 'DISCONNECTED',
  }[s] || s.toUpperCase();
  els.connText.textContent = label;

  if (s === State.LIVE) {
    els.connSub.textContent = status.idleMs != null ? `hb ${dur(status.idleMs)}` : '';
    els.downBand.hidden = true;
  } else if (s === State.OPENING) {
    els.connSub.textContent = `open ${dur(status.idleMs)}`;
    // Repeatedly accepting and then saying nothing is a distinct diagnosis from
    // a first connection that has simply not spoken yet, and it is much worse.
    band(status.silentConnections > 0
      ? `SERVER ACCEPTING BUT SILENT — ${status.silentConnections} connection(s) opened and sent nothing, not even a keep-alive. The service is up but /stream is not delivering.`
      : `CONNECTED, NO DATA YET — waiting for the first event or keep-alive. Last event ${lastEventAgo()}.`);
  } else if (s === State.STALE) {
    els.connSub.textContent = `silent ${dur(status.idleMs)}`;
    band(`NO HEARTBEAT FOR ${dur(status.idleMs)} — the connection is open but the server has stopped talking. Forcing a reconnect.`);
  } else if (s === State.DOWN) {
    const retry = status.retryInMs == null ? '' : ` · retry in ${dur(status.retryInMs)}`;
    els.connSub.textContent = `attempt ${status.attempt}${retry}`;
    band(`DISCONNECTED — ${status.lastError || 'connection lost'}${retry}. Last event ${lastEventAgo()}.`);
  } else if (s === State.CONNECTING) {
    els.connSub.textContent = status.attempt ? `attempt ${status.attempt + 1}` : '';
    band(`CONNECTING — ${status.lastError || 'opening stream'}. Last event ${lastEventAgo()}.`);
  } else {
    els.connSub.textContent = '';
    els.downBand.hidden = true;
  }

  paintTab(s);
}

function band(text) {
  els.downBand.hidden = false;
  els.downBand.textContent = text;
}

function lastEventAgo() {
  if (lastLiveEventAt == null) return 'never (this session)';
  return `${dur(performance.now() - lastLiveEventAt)} ago`;
}

/**
 * Tab title and favicon follow the connection state, because on a second
 * monitor this thing spends most of its life in an unfocused window and
 * sometimes a background tab.
 */
const TAB = {
  [State.LIVE]: { mark: '', color: '#35d07f' },
  [State.INIT]: { mark: '· ', color: '#5c6874' },
  [State.CONNECTING]: { mark: '~ ', color: '#ffb020' },
  [State.OPENING]: { mark: '~ ', color: '#ffb020' },
  [State.STALE]: { mark: '! ', color: '#ffb020' },
  [State.DOWN]: { mark: '!! ', color: '#ff3b30' },
};

let favicon = null;
function paintTab(state) {
  const t = TAB[state] || TAB[State.INIT];
  document.title = `${t.mark}vestitor`;
  if (!favicon) {
    favicon = document.createElement('link');
    favicon.rel = 'icon';
    document.head.append(favicon);
  }
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16">`
    + `<rect width="16" height="16" rx="3" fill="#06080a"/>`
    + `<circle cx="8" cy="8" r="4" fill="${t.color}"/></svg>`;
  favicon.href = `data:image/svg+xml,${encodeURIComponent(svg)}`;
}

/* ── header clocks and session ──────────────────────────────────────────── */

function renderClocks() {
  const d = new Date(serverNow());
  els.clockLocal.textContent = localTime(d);
  els.clockEt.textContent = etTime(d);
  els.clockEtZ.textContent = etZone(d);

  const s = session(d);
  els.session.dataset.phase = s.phase;
  const cd = s.secsToNext != null ? countdown(s.secsToNext) : '';
  els.session.textContent = cd ? `${s.label} · ${s.nextLabel} ${cd}` : s.label;
  els.session.title = s.phase === 'unknown'
    ? 'The NYSE holiday table in lib/clock.js does not cover this year. Extend it.'
    : `US cash session, America/New_York. ${s.nextLabel} ${cd}`.trim();
}

function syncCount() {
  const active = Date.now() < gapNote.until ? gapNote.text : '';
  els.count.textContent = `${view.count} events${active ? ` · ${active}` : ''}`;
  els.count.dataset.note = active ? '1' : '0';
  const skew = getSkewMs();
  if (Math.abs(skew) > 2000) {
    els.skew.hidden = false;
    els.skew.textContent = `clock skew ${dur(skew)} (corrected)`;
    els.skew.title = 'This browser\'s clock disagrees with the service. Latency figures are corrected for it.';
  } else {
    els.skew.hidden = true;
  }
}

/* ── settings ───────────────────────────────────────────────────────────── */

function openSettings() {
  const cfg = getConfig();
  els.cfgEndpoint.value = cfg.endpoint;
  els.cfgBackfill.value = String(cfg.backfill);
  els.cfg.showModal();
}

els.cfgToggle.addEventListener('click', openSettings);

// Clicking the connection indicator retries immediately. Watching a countdown
// you are not allowed to skip is a bad place to leave someone.
els.conn.addEventListener('click', () => {
  stream.reconnectNow({ resetBackoff: true, reason: 'manual retry' });
  health.refresh();
});
els.cfg.addEventListener('close', () => {
  if (els.cfg.returnValue !== 'save') return;
  setConfig({ endpoint: els.cfgEndpoint.value, backfill: els.cfgBackfill.value });
  els.endpointLabel.textContent = endpointLabel();
  stream.reconnectNow({ resetBackoff: true, reason: 'endpoint changed' });
  health.refresh();
});

/* ── lifecycle ──────────────────────────────────────────────────────────── */

// A laptop lid closing suspends the fetch without necessarily erroring, and the
// heartbeat watchdog's timers are throttled while hidden. Coming back to the
// tab is the moment to stop trusting whatever is on screen and re-establish.
document.addEventListener('visibilitychange', () => {
  if (document.visibilityState !== 'visible') return;
  const { state, idleMs } = stream.status;
  if (state === State.DOWN || state === State.STALE) {
    stream.reconnectNow({ resetBackoff: true, reason: 'tab refocused' });
  } else if (state === State.LIVE && idleMs != null && idleMs > 20_000) {
    stream.reconnectNow({ resetBackoff: true, reason: 'resumed from background' });
  }
  health.refresh();
});

addEventListener('online', () => {
  stream.reconnectNow({ resetBackoff: true, reason: 'network back' });
  health.refresh();
});

addEventListener('offline', () => {
  stream.reconnectNow({ reason: 'network offline' });
});

function boot() {
  els.endpointLabel.textContent = endpointLabel();
  renderClocks();
  paintTab(State.INIT);
  syncCount();

  if (!supportsStreaming()) {
    band('This browser cannot stream fetch responses, so the heartbeat watchdog '
      + 'is unavailable. Use a current Chrome, Firefox or Safari.');
    return;
  }

  health.start();
  stream.start();

  setInterval(() => {
    renderClocks();
    view.tick();
    renderConnection(stream.status);
    syncCount();
  }, 1000);
}

boot();
