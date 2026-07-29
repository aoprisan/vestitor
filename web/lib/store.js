/**
 * The in-memory event tail.
 *
 * Ordering is by `ts_ingested`, not `ts_published`, and that is a deliberate
 * choice. A press release published forty minutes ago that we only just picked
 * up is *new information to the reader*, and burying it mid-list because of its
 * publication stamp is how you miss it. Arrival order is the honest order for
 * an alert surface; the P→I column makes the underlying staleness explicit
 * rather than hiding it in the sort.
 *
 * The tail is bounded. This is not a scrollback and not an archive — /recent
 * and the JSONL on the VPS are both of those.
 */

export const MAX_ROWS = 500;

/**
 * @typedef {object} Row
 * @property {object} ev        the raw event from the service
 * @property {number} ingested  ts_ingested as ms
 * @property {number|null} published
 * @property {number|null} sourceLatencyMs  ts_ingested − ts_published
 * @property {number} firstSeenMs           client clock when we first rendered it
 * @property {number|null} renderLagMs      firstSeen − ts_ingested, frozen
 * @property {'live'|'backfill'|'gap'} origin
 */

export class EventStore {
  /** @type {Map<string, Row>} */
  #byId = new Map();
  #max;

  constructor(max = MAX_ROWS) {
    this.#max = max;
  }

  get size() {
    return this.#byId.size;
  }

  has(id) {
    return this.#byId.has(id);
  }

  get(id) {
    return this.#byId.get(id);
  }

  /**
   * Insert or merge one event.
   *
   * @param {object} ev
   * @param {object} o
   * @param {'live'|'backfill'|'gap'} o.origin
   * @param {number} o.nowMs   skew-corrected client estimate of server time
   * @returns {{row:Row, isNew:boolean, changed:boolean, evicted:string[]}}
   */
  upsert(ev, { origin, nowMs }) {
    const id = String(ev.id ?? '');
    const existing = this.#byId.get(id);

    if (existing) {
      // An `update` frame means the story gained a source or a higher score.
      // Keep the original first-seen stamps: the render lag we care about is
      // when this story first hit the screen, not when it was last touched.
      const changed = existing.ev.score !== ev.score
        || existing.ev.alerted !== ev.alerted
        || (existing.ev.sources?.length ?? 0) !== (ev.sources?.length ?? 0)
        || existing.ev.title !== ev.title;
      existing.ev = ev;
      existing.published = parseTs(ev.ts_published);
      existing.sourceLatencyMs = sourceLatency(ev);
      return { row: existing, isNew: false, changed, evicted: [] };
    }

    const ingested = parseTs(ev.ts_ingested) ?? nowMs;
    /** @type {Row} */
    const row = {
      ev,
      ingested,
      published: parseTs(ev.ts_published),
      sourceLatencyMs: sourceLatency(ev),
      firstSeenMs: nowMs,
      // Only meaningful for events that reached us live. For backfill the delta
      // is just "how long ago the service saw it", which the AGE column already
      // says, so claiming it as render lag would be a lie.
      renderLagMs: origin === 'live' ? Math.max(0, nowMs - ingested) : null,
      origin,
    };
    this.#byId.set(id, row);

    return { row, isNew: true, changed: true, evicted: this.#evict() };
  }

  /** Oldest-by-arrival ids past the cap. */
  #evict() {
    if (this.#byId.size <= this.#max) return [];
    const sorted = [...this.#byId.entries()].sort((a, b) => a[1].ingested - b[1].ingested);
    const drop = sorted.slice(0, this.#byId.size - this.#max);
    for (const [id] of drop) this.#byId.delete(id);
    return drop.map(([id]) => id);
  }

  /** Newest arrival first. */
  list() {
    return [...this.#byId.values()].sort((a, b) => b.ingested - a.ingested);
  }
}

function parseTs(v) {
  if (!v) return null;
  const ms = Date.parse(v);
  return Number.isFinite(ms) ? ms : null;
}

/**
 * ts_ingested − ts_published. Null when the source gave no publication time,
 * matching the service's own refusal to guess one, and null rather than a
 * negative number when the source's clock runs fast.
 */
function sourceLatency(ev) {
  const pub = parseTs(ev.ts_published);
  const ing = parseTs(ev.ts_ingested);
  if (pub == null || ing == null) return null;
  const d = ing - pub;
  return d < 0 ? null : d;
}
