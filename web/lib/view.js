/**
 * Row rendering and DOM list maintenance.
 *
 * Direct DOM, keyed by event id. No virtual list and no diffing: the list is
 * append-at-top with occasional in-place updates, which is the one shape where
 * hand-written DOM is both smaller and faster than a reactive layer.
 */

import { dur, etTime, localTime, serverNow } from './clock.js';

/** Rows past this depth stop getting a per-second age tick. */
const TICKING_ROWS = 100;

const AGE_DECAY_MS = 30 * 60 * 1000;

export class ListView {
  #list;
  #empty;
  /** @type {Map<string, HTMLElement>} */
  #els = new Map();

  constructor(listEl, emptyEl) {
    this.#list = listEl;
    this.#empty = emptyEl;
  }

  get count() {
    return this.#els.size;
  }

  /** @param {import('./store.js').Row} row */
  insert(row) {
    const el = buildRow(row);
    this.#els.set(row.ev.id, el);

    // Arrivals are near-sorted, so scanning from the top settles in a step or
    // two. An out-of-order arrival — two adapters finishing a poll at once —
    // still lands in the right place instead of jumping the queue.
    let before = null;
    for (const child of this.#list.children) {
      if (Number(child.dataset.ing) < row.ingested) { before = child; break; }
    }
    this.#list.insertBefore(el, before);

    this.#empty.hidden = true;
    flash(el, row.origin === 'gap' ? 'gap' : 'new');
    return el;
  }

  /** @param {import('./store.js').Row} row */
  update(row, { flashIt = true } = {}) {
    const el = this.#els.get(row.ev.id);
    if (!el) return;
    fillRow(el, row);
    if (flashIt) flash(el, 'upd');
  }

  remove(id) {
    const el = this.#els.get(id);
    if (!el) return;
    el.remove();
    this.#els.delete(id);
    if (this.#els.size === 0) this.#empty.hidden = false;
  }

  /** Per-second pass: age column and the recency fade. */
  tick() {
    const now = serverNow();
    let i = 0;
    for (const el of this.#list.children) {
      if (i++ >= TICKING_ROWS) break;
      const ing = Number(el.dataset.ing);
      const age = now - ing;
      el.querySelector('.ev-age').textContent = dur(age);
      // Peripheral recency: full brightness on arrival, easing to a floor over
      // half an hour, so "recent" is legible without reading a timestamp.
      const k = Math.min(1, Math.max(0, age / AGE_DECAY_MS));
      el.style.setProperty('--fade', String(1 - k));
    }
  }
}

function buildRow(row) {
  const el = document.createElement('article');
  el.className = 'ev';
  el.dataset.ing = String(row.ingested);
  el.innerHTML = `<i class="ev-gutter"></i>`
    + `<span class="ev-score"></span>`
    + `<time class="ev-clock"></time>`
    + `<span class="ev-tick"></span>`
    + `<span class="ev-title"></span>`
    + `<span class="ev-src"></span>`
    + `<span class="ev-lat ev-lat-p num"></span>`
    + `<span class="ev-lat ev-lat-u num"></span>`
    + `<span class="ev-age num"></span>`;
  fillRow(el, row);
  return el;
}

function fillRow(el, row) {
  const ev = row.ev;
  const d = new Date(row.ingested);
  const score = Number(ev.score) || 0;

  el.dataset.alert = ev.alerted ? '1' : '0';
  el.style.setProperty('--score', score.toFixed(3));
  el.dataset.heat = heat(score);

  el.querySelector('.ev-score').textContent = score.toFixed(2);

  const clock = el.querySelector('.ev-clock');
  clock.textContent = etTime(d);
  clock.dateTime = new Date(row.ingested).toISOString();
  // Both clocks on demand; ET is the one on the row because that is the one the
  // session badge is measured in.
  clock.title = [
    `ingested  ${localTime(d)} local · ${etTime(d)} ET`,
    row.published != null
      ? `published ${localTime(new Date(row.published))} local · ${etTime(new Date(row.published))} ET`
      : 'published — source supplied no timestamp',
  ].join('\n');

  const tickers = Array.isArray(ev.tickers) ? ev.tickers : [];
  const tick = el.querySelector('.ev-tick');
  tick.textContent = tickers.length ? tickers.join(' ') : '—';
  tick.title = tickers.length ? tickers.join(', ') : 'no ticker matched';

  const title = el.querySelector('.ev-title');
  title.textContent = '';
  const href = safeHref(ev.canonical_url);
  const label = String(ev.title || '(untitled)');
  if (href) {
    const a = document.createElement('a');
    a.href = href;
    a.target = '_blank';
    a.rel = 'noopener noreferrer';
    a.textContent = label;
    title.append(a);
  } else {
    title.textContent = label;
  }
  const topics = Array.isArray(ev.topics) ? ev.topics : [];
  title.title = [label, topics.length ? `topics: ${topics.join(', ')}` : 'topics: —'].join('\n\n');

  // "Three wires carried this" is corroboration, and it belongs next to the
  // source rather than buried in a tooltip.
  const nSources = Array.isArray(ev.sources) ? ev.sources.length : 0;
  const src = el.querySelector('.ev-src');
  src.textContent = nSources > 1 ? `${ev.source}·${nSources}` : String(ev.source ?? '');
  src.title = nSources > 1
    ? `reported by ${nSources} sources:\n${ev.sources.map((s) => `${s.source}  ${s.url}`).join('\n')}`
    : String(ev.source ?? '');

  const p = el.querySelector('.ev-lat-p');
  p.textContent = row.sourceLatencyMs == null ? '—' : dur(row.sourceLatencyMs);
  p.title = row.sourceLatencyMs == null
    ? 'no publication timestamp from the source, so no latency to report'
    : 'publication → ingestion, from the source-supplied timestamp';
  p.dataset.grade = grade(row.sourceLatencyMs, 30_000, 120_000);

  const u = el.querySelector('.ev-lat-u');
  u.textContent = row.renderLagMs == null ? '·' : dur(row.renderLagMs);
  u.title = row.renderLagMs == null
    ? 'arrived via /recent backfill, not live — no meaningful render delta'
    : 'ingestion → this screen: transport plus render';
  u.dataset.grade = grade(row.renderLagMs, 2_000, 10_000);

  el.querySelector('.ev-age').textContent = dur(serverNow() - row.ingested);
}

/** Coarse buckets so the score reads as a colour, not a number. */
function heat(score) {
  if (score >= 0.85) return '4';
  if (score >= 0.62) return '3';
  if (score >= 0.45) return '2';
  return '1';
}

function grade(ms, ok, bad) {
  if (ms == null) return 'na';
  if (ms <= ok) return 'ok';
  if (ms <= bad) return 'warn';
  return 'bad';
}

function flash(el, kind) {
  el.dataset.flash = kind;
  // Let the class ride one frame so a row inserted and updated in the same tick
  // still restarts the animation.
  requestAnimationFrame(() => {
    setTimeout(() => { if (el.dataset.flash === kind) delete el.dataset.flash; }, 1400);
  });
}

/**
 * Only http(s) becomes a link. The URL is server-supplied but ultimately
 * originates from a third-party feed, and `javascript:` in an href is a
 * one-line hole.
 */
function safeHref(url) {
  try {
    const u = new URL(String(url), location.href);
    return (u.protocol === 'http:' || u.protocol === 'https:') ? u.href : null;
  } catch {
    return null;
  }
}
