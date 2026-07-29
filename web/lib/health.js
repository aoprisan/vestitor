/**
 * The health strip: per-adapter status from GET /health.
 *
 * This is the second half of the "is what I'm looking at real" question. The
 * connection indicator says the pipe is open; this says whether anything is
 * still coming down it. An adapter that 403s every poll produces no events and
 * no error on the client — it just goes quiet, and a quiet adapter is
 * indistinguishable from a quiet market unless something says otherwise.
 */

import { apiUrl } from './config.js';
import { dur, observeServerTime } from './clock.js';

const POLL_MS = 15_000;

/**
 * An adapter that has not had a successful poll in this long is suspect. The
 * slowest configured cadence is the 300s Federal Register feed, so this is
 * comfortably above the legitimate quiet period for every source.
 */
const SILENT_MS = 10 * 60 * 1000;

export class HealthStrip {
  #statusEl;
  #latEl;
  #listEl;
  #onReachable;
  #timer = null;
  #inflight = null;
  #reachable = null;

  constructor({ statusEl, latEl, listEl, onReachable }) {
    this.#statusEl = statusEl;
    this.#latEl = latEl;
    this.#listEl = listEl;
    this.#onReachable = onReachable;
  }

  start() {
    this.refresh();
    this.#timer = setInterval(() => this.refresh(), POLL_MS);
  }

  stop() {
    clearInterval(this.#timer);
    this.#timer = null;
  }

  async refresh() {
    if (this.#inflight) return;
    const t0 = performance.now();
    this.#inflight = (async () => {
      try {
        const res = await fetch(apiUrl('/health'), { cache: 'no-store', credentials: 'omit' });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const body = await res.json();
        const rtt = performance.now() - t0;
        // The service reports its own clock. Use it: every latency on this
        // screen is a server-stamp minus a client-stamp, so an uncorrected
        // client clock biases all of them the same way.
        if (body.now) observeServerTime(Date.parse(body.now), rtt);
        this.#render(body);
        // A /health that answers while the stream is down is proof the service
        // is back, and it is a stronger signal than a backoff timer: without
        // this the screen can sit on "HEALTH OK" and "DISCONNECTED" at the same
        // time, which is a contradiction the reader has to resolve manually.
        const was = this.#reachable;
        this.#reachable = true;
        if (was === false) this.#onReachable?.();
      } catch (err) {
        this.#reachable = false;
        this.#renderError(err);
      } finally {
        this.#inflight = null;
      }
    })();
  }

  #render(body) {
    const adapters = Array.isArray(body.adapters) ? body.adapters : [];
    const now = Date.now();
    let worst = 'ok';
    const tally = { warn: 0, dead: 0 };

    this.#listEl.textContent = '';
    for (const a of adapters) {
      const lastSuccess = a.last_success ? Date.parse(a.last_success) : null;
      const silentMs = lastSuccess == null ? null : now - lastSuccess;

      let state = 'ok';
      let why;
      if (lastSuccess == null) {
        state = 'dead';
        why = 'never completed a poll';
      } else if (a.consecutive_failures > 0) {
        state = a.consecutive_failures >= 3 ? 'dead' : 'warn';
        why = `${a.consecutive_failures} consecutive failures`;
      } else if (silentMs > SILENT_MS) {
        state = 'warn';
        why = `no successful poll in ${dur(silentMs)}`;
      } else {
        why = `last poll ${dur(silentMs)} ago`;
      }
      if (rank(state) > rank(worst)) worst = state;
      if (state !== 'ok') tally[state] += 1;

      const chip = document.createElement('span');
      chip.className = 'chip';
      chip.dataset.state = state;
      chip.append(Object.assign(document.createElement('i'), { className: 'dot' }));
      chip.append(document.createTextNode(a.id));
      chip.title = [
        a.id,
        why,
        `items ${a.items_seen ?? 0} · new ${a.events_new ?? 0} · merged ${a.events_merged ?? 0} · suppressed ${a.events_suppressed ?? 0}`,
        a.latency_p95_secs != null ? `p50 ${a.latency_p50_secs}s · p95 ${a.latency_p95_secs}s (n=${a.latency_samples})` : 'no latency samples',
        a.last_error ? `\nlast error: ${a.last_error}` : '',
      ].filter(Boolean).join('\n');
      this.#listEl.append(chip);
    }

    if (adapters.length === 0) {
      const chip = document.createElement('span');
      chip.className = 'chip';
      chip.dataset.state = 'dead';
      chip.textContent = 'no adapters registered';
      this.#listEl.append(chip);
      worst = 'dead';
    }

    // The service's own verdict is authoritative when it is unhappy; the
    // per-adapter roll-up above only ever escalates.
    const declared = body.status === 'ok' ? 'ok' : 'warn';
    if (rank(declared) > rank(worst)) worst = declared;

    // Say how many and how bad, not just that something is wrong: "1 DEAD" out
    // of twenty-two is a different morning from "9 DEAD".
    const parts = [];
    if (tally.dead) parts.push(`${tally.dead} DEAD`);
    if (tally.warn) parts.push(`${tally.warn} SLOW`);
    this.#statusEl.dataset.state = worst;
    this.#statusEl.textContent = parts.length
      ? `HEALTH ${parts.join(' ')} / ${adapters.length}`
      : `HEALTH OK ${adapters.length}/${adapters.length}`;

    const lat = body.latency || {};
    const within = lat.within_target;
    this.#latEl.textContent = lat.p95_secs == null
      ? 'no latency samples yet'
      : `p50 ${fmtSecs(lat.p50_secs)} · p95 ${fmtSecs(lat.p95_secs)} · target ${fmtSecs(lat.target_secs)}`;
    this.#latEl.dataset.state = within === false ? 'warn' : 'ok';
    this.#latEl.title = lat.note || '';
  }

  #renderError(err) {
    this.#statusEl.dataset.state = 'dead';
    this.#statusEl.textContent = 'HEALTH UNREACHABLE';
    this.#statusEl.title = String(err?.message || err);
    this.#latEl.textContent = '';
    this.#listEl.textContent = '';
  }
}

const RANKS = { ok: 0, warn: 1, dead: 2 };
const rank = (s) => RANKS[s] ?? 0;
const fmtSecs = (s) => (s == null ? '—' : `${s}s`);
