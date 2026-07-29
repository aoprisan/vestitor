/**
 * SSE client over fetch + ReadableStream, with a heartbeat watchdog and
 * exponential backoff.
 *
 * Why not EventSource
 * -------------------
 * The service keeps connections warm with axum's `KeepAlive`, which emits a
 * `:keep-alive` *comment* every 15 seconds. EventSource never surfaces comments
 * to JavaScript, so under EventSource a silently dead TCP connection and a quiet
 * market look identical — the exact failure this surface exists to prevent.
 * Reading the byte stream directly gives three things EventSource cannot:
 *
 *   1. the heartbeat, so "no bytes for 50s" is provably a dead connection;
 *   2. HTTP status, so a 502 from the reverse proxy reads differently from a
 *      dropped socket;
 *   3. control of the reconnect schedule, instead of a fixed browser retry.
 *
 * The cost is ~100 lines of frame parsing, and no automatic fallback on engines
 * without streaming response bodies. `supportsStreaming()` reports that up front
 * rather than failing mysteriously.
 *
 * Durations here use performance.now(), not Date.now(): backoff and heartbeat
 * must not be perturbed by an NTP step or a laptop waking from sleep.
 */

export const State = Object.freeze({
  INIT: 'init',
  CONNECTING: 'connecting',
  /** Socket open, response headers in, but nothing has come down it yet. */
  OPENING: 'opening',
  LIVE: 'live',
  STALE: 'stale',
  DOWN: 'down',
});

/**
 * Backoff schedule: ~0.35s, 0.7s, 1.5s, 3s, 6s, then 5-10s forever.
 *
 * The cap is deliberately low. Conventional advice says 30s or a minute, but
 * that advice is about protecting a shared service from a stampede of clients.
 * Here there is one client and one self-hosted process, and the thing the cap
 * actually buys is up to that many seconds of blindness after a routine restart
 * or deploy. Ten seconds of worst-case blindness is the right side of that
 * trade for an alert surface; thirty is not.
 */
const BACKOFF_BASE_MS = 500;
const BACKOFF_FACTOR = 2;
const BACKOFF_CAP_MS = 10_000;

/** Server keep-alive is 15s. Two missed = suspicious, three = gone. */
const STALE_AFTER_MS = 35_000;
const DEAD_AFTER_MS = 50_000;

/**
 * How long a freshly opened connection may produce nothing before we stop
 * believing in it. The server guarantees a keep-alive every 15s, so a healthy
 * connection always beats this.
 *
 * LIVE is entered on the first byte, never on the response headers. Without
 * that distinction a permanently silent server produces an oscillation —
 * accept, sit LIVE for 35s, notice, reconnect, sit LIVE again — and shows a
 * green LIVE for most of the time it is broken, which is the precise failure
 * this client exists to rule out.
 */
const OPEN_GRACE_MS = 20_000;

/** A connection has to survive this long before it counts as healthy. */
const STABLE_AFTER_MS = 5_000;

export function supportsStreaming() {
  return typeof ReadableStream === 'function'
    && typeof TextDecoderStream === 'function'
    && typeof AbortController === 'function';
}

export class EventStream {
  #url;
  #onFrame;
  #onState;
  #onOpen;

  #running = false;
  #state = State.INIT;
  #attempt = 0;
  #abort = null;
  #forced = false;
  #wake = null;

  #connectedAt = 0;
  #lastByteAt = 0;
  #lastFrameAt = 0;
  #silentConnections = 0;
  #retryAtMs = 0;
  #lastError = '';
  #lastEventId = '';
  #watchdog = null;

  /**
   * @param {object} o
   * @param {() => string} o.url        resolved per attempt, so an endpoint edit takes effect
   * @param {(f:{type:string,data:string,id:string}) => void} o.onFrame
   * @param {(s:object) => void} o.onState   called on transitions only
   * @param {() => void} o.onOpen            fired once per successful connect
   */
  constructor({ url, onFrame, onState, onOpen }) {
    this.#url = url;
    this.#onFrame = onFrame;
    this.#onState = onState;
    this.#onOpen = onOpen;
  }

  get status() {
    return {
      state: this.#state,
      attempt: this.#attempt,
      lastError: this.#lastError,
      // Time since the last byte of *anything*, keep-alives included. This is
      // the liveness number; time since the last event is a market fact.
      idleMs: this.#lastByteAt
        ? performance.now() - this.#lastByteAt
        : (this.#connectedAt ? performance.now() - this.#connectedAt : null),
      sinceFrameMs: this.#lastFrameAt ? performance.now() - this.#lastFrameAt : null,
      /** Consecutive connections that opened and then produced nothing. */
      silentConnections: this.#silentConnections,
      retryInMs: this.#state === State.DOWN
        ? Math.max(0, this.#retryAtMs - performance.now())
        : null,
    };
  }

  start() {
    if (this.#running) return;
    this.#running = true;
    this.#attempt = 0;
    this.#watchdog = setInterval(() => this.#tick(), 1000);
    this.#loop();
  }

  stop() {
    this.#running = false;
    clearInterval(this.#watchdog);
    this.#watchdog = null;
    this.#forced = true;
    this.#abort?.abort();
    this.#wakeSleeper();
  }

  /** Drop the current attempt and reconnect now. */
  reconnectNow({ resetBackoff = false, reason = '' } = {}) {
    if (!this.#running) return;
    if (resetBackoff) this.#attempt = 0;
    if (reason) this.#lastError = reason;
    this.#forced = true;
    this.#abort?.abort();
    this.#wakeSleeper();
  }

  /* ── internals ────────────────────────────────────────────────────────── */

  #setState(next) {
    if (this.#state === next) return;
    this.#state = next;
    this.#onState?.(this.status);
  }

  #tick() {
    if (this.#state === State.OPENING) {
      const waiting = performance.now() - this.#connectedAt;
      if (waiting > OPEN_GRACE_MS) {
        this.#silentConnections += 1;
        this.reconnectNow({ reason: `accepted the connection, then sent nothing for ${Math.round(waiting / 1000)}s` });
      } else {
        this.#onState?.(this.status);
      }
      return;
    }
    if (this.#state !== State.LIVE && this.#state !== State.STALE) {
      // Nothing to watch, but a DOWN countdown is ticking down for the UI.
      if (this.#state === State.DOWN) this.#onState?.(this.status);
      return;
    }
    const idle = performance.now() - this.#lastByteAt;
    if (idle > DEAD_AFTER_MS) {
      this.reconnectNow({ reason: `no heartbeat for ${Math.round(idle / 1000)}s` });
    } else if (idle > STALE_AFTER_MS) {
      this.#setState(State.STALE);
    } else if (this.#state === State.STALE) {
      this.#setState(State.LIVE);
    }
  }

  async #loop() {
    while (this.#running) {
      const ac = new AbortController();
      this.#abort = ac;
      this.#forced = false;
      let connectedAt = 0;

      this.#setState(State.CONNECTING);

      try {
        const headers = { Accept: 'text/event-stream' };
        // The service does not replay from Last-Event-ID today, but sending it
        // costs nothing and means the gap closes for free if it ever does.
        if (this.#lastEventId) headers['Last-Event-ID'] = this.#lastEventId;

        const res = await fetch(this.#url(), {
          headers, signal: ac.signal, cache: 'no-store', credentials: 'omit',
        });
        if (!res.ok) throw new Error(`HTTP ${res.status}${res.statusText ? ' ' + res.statusText : ''}`);
        if (!res.body) throw new Error('no response body — streaming unsupported here');

        connectedAt = performance.now();
        this.#connectedAt = connectedAt;
        // Not LIVE yet — see OPEN_GRACE_MS. The first byte promotes it.
        this.#lastByteAt = 0;
        this.#setState(State.OPENING);
        // Backfill runs on the open, not on the promotion: /recent is a
        // separate request and works even if this stream never says a word.
        this.#onOpen?.();

        await this.#read(res.body);
        throw new Error('stream closed by server');
      } catch (err) {
        if (!this.#running) break;
        if (!this.#forced) {
          this.#lastError = describe(err);
        }
      } finally {
        this.#abort = null;
      }

      if (!this.#running) break;

      // Only a connection that actually held up *and delivered something* earns
      // a reset. Resetting on a successful handshake alone turns both a
      // crash-looping server and a silently accepting one into a hot loop.
      const proved = this.#lastByteAt !== 0;
      if (proved && connectedAt && performance.now() - connectedAt > STABLE_AFTER_MS) {
        this.#attempt = 0;
      }
      this.#connectedAt = 0;

      const delay = this.#forced ? 0 : this.#backoffMs();
      this.#attempt += 1;
      this.#retryAtMs = performance.now() + delay;
      this.#setState(State.DOWN);
      this.#onState?.(this.status);
      if (delay > 0) await this.#sleep(delay);
    }
    this.#setState(State.INIT);
  }

  #backoffMs() {
    const ceiling = Math.min(BACKOFF_CAP_MS, BACKOFF_BASE_MS * BACKOFF_FACTOR ** this.#attempt);
    // Half jitter rather than full: still de-synchronises two tabs coming back
    // against a restarting service, but keeps the countdown on screen roughly
    // predictable instead of drawing anywhere in [0, ceiling].
    return Math.max(250, ceiling / 2 + Math.random() * (ceiling / 2));
  }

  #sleep(ms) {
    return new Promise((resolve) => {
      const t = setTimeout(() => { this.#wake = null; resolve(); }, ms);
      this.#wake = () => { clearTimeout(t); this.#wake = null; resolve(); };
    });
  }

  #wakeSleeper() {
    this.#wake?.();
  }

  /** Parse the SSE byte stream frame by frame. */
  async #read(body) {
    const reader = body.pipeThrough(new TextDecoderStream()).getReader();
    let buf = '';
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) return;
        // Any byte proves the connection is alive, including a keep-alive
        // comment. This is the whole reason for hand-rolling the parser.
        this.#lastByteAt = performance.now();
        if (this.#state === State.OPENING) {
          this.#silentConnections = 0;
          this.#lastError = '';
          this.#setState(State.LIVE);
        }
        // Normalise line endings so one split covers all three SSE terminators.
        // JSON escapes literal CR/LF, so this cannot corrupt a payload.
        buf += value.replace(/\r\n|\r/g, '\n');

        let cut;
        while ((cut = buf.indexOf('\n\n')) !== -1) {
          const raw = buf.slice(0, cut);
          buf = buf.slice(cut + 2);
          const frame = parseFrame(raw);
          if (frame) {
            if (frame.id) this.#lastEventId = frame.id;
            this.#lastFrameAt = performance.now();
            this.#onFrame?.(frame);
          }
        }
        // A single frame should never be this large; if it is, something is
        // feeding us a non-SSE body and we would otherwise buffer forever.
        if (buf.length > 4 * 1024 * 1024) throw new Error('oversized SSE frame, giving up');
      }
    } finally {
      try { await reader.cancel(); } catch { /* already torn down */ }
    }
  }
}

/** One `field: value` block. Returns null for comment-only frames. */
function parseFrame(raw) {
  let type = 'message';
  let id = '';
  const data = [];
  let sawField = false;

  for (const line of raw.split('\n')) {
    if (line === '' || line.startsWith(':')) continue; // keep-alive comment
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? '' : line.slice(colon + 1);
    if (value.startsWith(' ')) value = value.slice(1);

    switch (field) {
      case 'event': type = value; sawField = true; break;
      case 'data': data.push(value); sawField = true; break;
      case 'id': if (!value.includes('\0')) { id = value; sawField = true; } break;
      case 'retry': break; // we schedule our own retries
      default: break;
    }
  }

  if (!sawField) return null;
  return { type, id, data: data.join('\n') };
}

function describe(err) {
  if (err?.name === 'AbortError') return 'aborted';
  const msg = err?.message || String(err);
  // "Failed to fetch" is what every browser says for DNS failure, refused
  // connection, TLS failure and CORS rejection alike. Say so, rather than
  // echoing a message that sends you looking in the wrong place.
  if (/failed to fetch|networkerror|load failed/i.test(msg)) {
    return 'unreachable (network, TLS or CORS)';
  }
  return msg;
}
