// Mock backend for the PWA. GitHub Pages is static, so there is no vestitor
// process to poll: this module stands in for the /stream, /recent and /health
// routes and produces synthetic events from web/mock/corpus.json.
//
// The parts that decide what an event looks like — word-boundary ticker and
// topic matching (src/enrich.rs), weighted-mean scoring (src/score.rs),
// nearest-rank percentiles (src/health.rs) — are reimplemented here to match the
// Rust, so a score shown in the UI breaks down the same way the real one would.
// Everything else (fetching, canonicalization, the three-tier dedup index) is
// not simulated; corroboration is scripted in the corpus instead of derived.

const LATENCY_WINDOW = 512;

/** Deterministic PRNG (mulberry32), so a reload tells the same story. */
function rng(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Lowercase, strip punctuation to spaces, pad both ends — see enrich.rs. */
function haystack(...parts) {
  let out = ' ';
  for (const part of parts) {
    for (const ch of String(part ?? '')) {
      if (/[\p{L}\p{N}]/u.test(ch)) out += ch.toLowerCase();
      else if (!out.endsWith(' ')) out += ' ';
    }
    if (!out.endsWith(' ')) out += ' ';
  }
  return out;
}

const alias = (s) => haystack(s);

function matchKeys(hay, map) {
  const hits = [];
  for (const [key, aliases] of Object.entries(map)) {
    if (hay.includes(alias(key)) || aliases.some((a) => a.trim() && hay.includes(alias(a)))) {
      hits.push(key);
    }
  }
  return hits.sort();
}

const mergeTopics = (matched, declared) => [...new Set([...matched, ...declared])].sort();

const NUMBER_WORDS = [
  'billion', 'million', 'trillion', 'percent', 'basis points', 'eps', 'guidance', 'revenue',
  'profit', 'loss', 'margin', 'dividend', 'buyback', 'forecast', 'outlook', 'quarter',
];

const round4 = (v) => Math.round(v * 1e4) / 1e4;

/** Mirrors src/score.rs. Keep the two in step if the weights or rules change. */
function scoreEvent({ tier, topics, tickers, title, rawText, tsPublished, now }, cfg) {
  const sourceTier = tier === 1 ? 1.0 : tier === 2 ? 0.65 : tier === 3 ? 0.35 : 0.2;
  const topicMatch = topics.length === 0 ? 0.0 : topics.length === 1 ? 0.7 : 1.0;
  const tickerMatch = tickers.length === 0 ? 0.0 : tickers.length === 1 ? 0.8 : 1.0;

  const lower = `${title} ${rawText}`.toLowerCase();
  let hard = 0;
  if (/[%$€£]/.test(lower)) hard += 0.35;
  if (NUMBER_WORDS.some((w) => lower.includes(w))) hard += 0.25;
  if (lower.split(/\s+/).some((t) => /\d/.test(t))) hard += 0.15;
  if (/\d/.test(title)) hard += 0.25;
  hard = Math.min(hard, 1.0);

  let recency;
  if (!tsPublished) {
    recency = 0.5; // no timestamp is neutral, not fresh
  } else {
    const ageMins = (now - tsPublished) / 60000;
    recency = ageMins <= 0 ? 1.0 : Math.pow(0.5, ageMins / cfg.recency_halflife_mins);
  }

  const w = cfg.weights;
  const total = w.source_tier + w.topic_match + w.ticker_match + w.hard_numbers + w.recency;
  const weighted =
    sourceTier * w.source_tier +
    topicMatch * w.topic_match +
    tickerMatch * w.ticker_match +
    hard * w.hard_numbers +
    recency * w.recency;
  const score = total > 0 ? Math.min(Math.max(weighted / total, 0), 1) : 0;

  return {
    score: round4(score),
    parts: {
      hard_numbers: round4(hard),
      recency: round4(recency),
      source_tier: round4(sourceTier),
      ticker_match: round4(tickerMatch),
      topic_match: round4(topicMatch),
      total: round4(score),
    },
  };
}

const hex = (bytes) => [...bytes].map((b) => b.toString(16).padStart(2, '0')).join('');

/** sha256(canonical_url + "\n" + normalized_title)[..16], as in event.rs. */
async function eventId(url, title) {
  const data = new TextEncoder().encode(`${url}\n${normalizeTitle(title)}`);
  if (globalThis.crypto?.subtle) {
    const digest = await crypto.subtle.digest('SHA-256', data);
    return hex(new Uint8Array(digest).slice(0, 16));
  }
  // file:// has no SubtleCrypto. Ids stay stable and unique, just not sha256.
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (const b of data) {
    h1 = Math.imul(h1 ^ b, 16777619) >>> 0;
    h2 = Math.imul(h2 + b + 1, 2246822519) >>> 0;
  }
  return (h1.toString(16).padStart(8, '0') + h2.toString(16).padStart(8, '0')).repeat(2);
}

function normalizeTitle(title) {
  let out = '';
  let space = true;
  for (const ch of title.trim()) {
    if (/[\p{L}\p{N}]/u.test(ch)) {
      out += ch.toLowerCase();
      space = false;
    } else if (!space) {
      out += ' ';
      space = true;
    }
  }
  return out.trimEnd();
}

/** Nearest-rank percentile, `null` on no samples — see health.rs. */
function percentile(samples, q) {
  if (!samples.length) return null;
  const sorted = [...samples].sort((a, b) => a - b);
  const rank = Math.max(Math.ceil(q * sorted.length), 1);
  return Math.round(sorted[Math.min(rank, sorted.length) - 1] * 1000) / 1000;
}

export class MockService {
  #corpus;
  #sources = new Map();
  #health = new Map();
  #events = [];
  #byId = new Map();
  #queue = [];
  #cycle = 0;
  #rand = rng(0x5645_5354);
  #timer = null;
  #listeners = new Set();
  #startedAt = null;
  #paused = false;

  static async load(url = './mock/corpus.json') {
    const res = await fetch(url, { cache: 'no-cache' });
    if (!res.ok) throw new Error(`corpus fetch failed: HTTP ${res.status}`);
    return new MockService(await res.json());
  }

  constructor(corpus) {
    this.#corpus = corpus;
    for (const s of corpus.sources) {
      this.#sources.set(s.id, s);
      this.#health.set(s.id, {
        id: s.id,
        last_success: null,
        last_error: null,
        last_error_at: null,
        success_count: 0,
        error_count: 0,
        consecutive_failures: 0,
        items_seen: 0,
        events_new: 0,
        events_merged: 0,
        events_suppressed: 0,
        samples: [],
      });
    }
  }

  get config() {
    return this.#corpus.config;
  }

  get sources() {
    return this.#corpus.sources;
  }

  get events() {
    return this.#events;
  }

  /** Subscribe to the mock stream. Returns an unsubscribe function. */
  subscribe(fn) {
    this.#listeners.add(fn);
    return () => this.#listeners.delete(fn);
  }

  #emit(kind, event) {
    for (const fn of this.#listeners) fn(kind, event);
  }

  /**
   * Stand in for the JSONL backfill that seeds /recent at startup: fills the
   * ring with events spread over the last `minutes`, without broadcasting.
   */
  async seed(count = 14, minutes = 150) {
    const now = Date.now();
    for (let i = count - 1; i >= 0; i -= 1) {
      const at = now - Math.round((minutes * 60000 * (i + this.#rand() * 0.6)) / count);
      const story = this.#nextStory();
      const event = await this.#ingest(story, at, { quiet: true });
      // Most of the backfilled stories have already picked up their corroborating
      // wires, so the ring is not uniformly single-source at first paint.
      if (event) {
        for (const sourceId of story.corroborated_by ?? []) {
          if (this.#rand() < 0.75) this.#corroborate(event.id, sourceId, at + 20000, true);
        }
      }
    }
    this.#events.sort((a, b) => Date.parse(b.ts_ingested) - Date.parse(a.ts_ingested));

    // Every enabled source has been polling for the whole window: a healthy one
    // re-reads the same feed entries every poll and the pipeline suppresses them,
    // which is why items_seen dwarfs events_new. Failing sources have been
    // failing throughout — a permanent failure (403) drops straight to the
    // maximum backoff, so it has far fewer attempts than a retrying 404.
    for (const source of this.#corpus.sources) {
      const h = this.#health.get(source.id);
      const polls = Math.max(1, Math.round((minutes * 60) / this.#interval(source)));
      if (source.fault) {
        h.error_count = source.fault.permanent ? Math.max(4, Math.round(minutes / 10)) : polls;
        h.consecutive_failures = h.error_count;
        h.last_error = source.fault.error;
        h.last_error_at = new Date(now - Math.round(this.#rand() * 30000)).toISOString();
        continue;
      }
      h.success_count += polls;
      // A healthy source has polled within one interval, whether or not its last
      // poll happened to yield an event.
      h.last_success = new Date(
        now - Math.round(this.#rand() * this.#interval(source) * 1000),
      ).toISOString();
      const feedSize = source.kind === 'truth' ? 40 : 12 + Math.round(this.#rand() * 28);
      const seen = polls * feedSize;
      h.items_seen += seen;
      h.events_suppressed += Math.max(0, seen - h.events_new - h.events_merged);
    }
    this.#startedAt = new Date(now - minutes * 60000).toISOString();
    return this.#events;
  }

  start() {
    this.#paused = false;
    this.#schedule();
  }

  pause() {
    this.#paused = true;
    if (this.#timer) clearTimeout(this.#timer);
    this.#timer = null;
  }

  get paused() {
    return this.#paused;
  }

  #schedule() {
    if (this.#timer) clearTimeout(this.#timer);
    const delay = 4500 + this.#rand() * 6500;
    this.#timer = setTimeout(async () => {
      if (this.#paused) return;
      await this.#tick();
      this.#schedule();
    }, delay);
  }

  async #tick() {
    const story = this.#nextStory();
    const event = await this.#ingest(story, Date.now(), {});
    if (!event) return;
    // Corroboration lands seconds to a minute later, as a second wire picking up
    // the same story: one event, one more SourceRef, never a second card.
    story.corroborated_by?.forEach((sourceId, i) => {
      const delay = 6000 + i * 9000 + this.#rand() * 22000;
      setTimeout(() => {
        if (!this.#paused) this.#corroborate(event.id, sourceId);
      }, delay);
    });
  }

  #nextStory() {
    if (!this.#queue.length) {
      const shuffled = [...this.#corpus.stories];
      for (let i = shuffled.length - 1; i > 0; i -= 1) {
        const j = Math.floor(this.#rand() * (i + 1));
        [shuffled[i], shuffled[j]] = [shuffled[j], shuffled[i]];
      }
      this.#queue = shuffled;
      this.#cycle += 1;
    }
    return this.#queue.pop();
  }

  #interval(source) {
    return source.poll_interval_secs ?? this.config.default_poll_interval_secs;
  }

  /**
   * Publication -> ingestion lag in ms. Most of the distribution sits inside the
   * 30s target (poll interval plus the publisher's own delay), with a tail that
   * overshoots it — the shape the README says to expect, and the reason /health
   * reports p95 rather than a mean.
   */
  #publishLag() {
    const r = this.#rand();
    return r < 0.8
      ? Math.round(2000 + r * 33000) // inside the target
      : Math.round(30000 + (r - 0.8) * 250000); // slow publisher tail
  }

  #url(story) {
    const suffix = this.#cycle > 1 ? `-${this.#cycle}` : '';
    return `https://mock.vestitor.invalid/${story.source}/${story.slug}${suffix}`;
  }

  async #ingest(story, atMs, { quiet }) {
    const source = this.#sources.get(story.source);
    if (!source || source.fault) return null;
    const health = this.#health.get(story.source);
    health.items_seen += 1;

    const canonical = this.#url(story);
    const id = await eventId(canonical, story.title);
    if (this.#byId.has(id)) {
      // Same URL already seen: tier-1 dedup, nothing published.
      health.events_suppressed += 1;
      return null;
    }

    // One in eight items arrives with no publication timestamp, which is the
    // case worth showing: latency is unmeasurable and recency scores neutral.
    const hasPublished = this.#rand() > 0.125;
    const tsPublished = hasPublished
      ? new Date(atMs - this.#publishLag()).toISOString()
      : null;
    const tsIngested = new Date(atMs).toISOString();

    const hay = haystack(story.title, story.text);
    const tickers = matchKeys(hay, this.#corpus.tickers);
    const topics = mergeTopics(matchKeys(hay, this.#corpus.topics), source.topics);
    const { score, parts } = scoreEvent(
      {
        tier: source.tier,
        topics,
        tickers,
        title: story.title,
        rawText: story.text,
        tsPublished: tsPublished ? Date.parse(tsPublished) : null,
        now: atMs,
      },
      this.config,
    );

    const event = {
      id,
      ts_published: tsPublished,
      ts_ingested: tsIngested,
      source: story.source,
      title: story.title,
      canonical_url: canonical,
      raw_text: story.text,
      topics,
      tickers,
      score,
      alerted: score >= this.config.threshold,
      sources: [
        { source: story.source, url: canonical, ts_published: tsPublished, ts_ingested: tsIngested },
      ],
      score_parts: parts,
    };

    health.events_new += 1;
    if (tsPublished) {
      this.#recordLatency(story.source, (atMs - Date.parse(tsPublished)) / 1000, atMs);
    }

    this.#byId.set(id, event);
    this.#events.unshift(event);
    if (this.#events.length > this.config.recent_capacity) this.#events.pop();
    if (!quiet) this.#emit('event', event);
    return event;
  }

  /** A second source reports a story we already have: an `update`, not an event. */
  #corroborate(eventId_, sourceId, atMs = Date.now(), quiet = false) {
    const event = this.#byId.get(eventId_);
    const source = this.#sources.get(sourceId);
    if (!event || !source || source.fault) return;
    if (event.sources.some((s) => s.source === sourceId)) return;

    const now = atMs;
    const tsPublished = new Date(now - this.#publishLag()).toISOString();
    event.sources.push({
      source: sourceId,
      url: `https://mock.vestitor.invalid/${sourceId}/${event.id.slice(0, 8)}`,
      ts_published: tsPublished,
      ts_ingested: new Date(now).toISOString(),
    });

    const health = this.#health.get(sourceId);
    health.items_seen += 1;
    health.events_merged += 1;
    this.#recordLatency(sourceId, (now - Date.parse(tsPublished)) / 1000, now);

    // Corroboration may raise the score, never lower it, and an alert that has
    // already fired is never retracted.
    const topics = mergeTopics(event.topics, source.topics);
    const tier = Math.min(...event.sources.map((s) => this.#sources.get(s.source)?.tier ?? 3));
    const { score, parts } = scoreEvent(
      {
        tier,
        topics,
        tickers: event.tickers,
        title: event.title,
        rawText: event.raw_text,
        tsPublished: event.ts_published ? Date.parse(event.ts_published) : null,
        now: Date.parse(event.ts_ingested),
      },
      this.config,
    );
    event.topics = topics;
    if (score > event.score) {
      event.score = score;
      event.score_parts = parts;
    }
    event.alerted = event.alerted || event.score >= this.config.threshold;

    if (!quiet) this.#emit('update', event);
  }

  #recordLatency(sourceId, secs, atMs) {
    if (secs < 0) return; // source clock skew is not a measurement
    const h = this.#health.get(sourceId);
    h.success_count += 1;
    h.last_success = new Date(atMs).toISOString();
    h.consecutive_failures = 0;
    if (h.samples.length === LATENCY_WINDOW) h.samples.shift();
    h.samples.push(secs);
  }

  /** The /health payload, same shape as src/http.rs serves. */
  snapshot() {
    const adapters = [...this.#health.values()]
      .map((h) => ({
        id: h.id,
        tier: this.#sources.get(h.id).tier,
        kind: this.#sources.get(h.id).kind,
        poll_interval_secs: this.#interval(this.#sources.get(h.id)),
        last_success: h.last_success,
        last_error: h.last_error,
        last_error_at: h.last_error_at,
        success_count: h.success_count,
        error_count: h.error_count,
        consecutive_failures: h.consecutive_failures,
        items_seen: h.items_seen,
        events_new: h.events_new,
        events_merged: h.events_merged,
        events_suppressed: h.events_suppressed,
        latency_p50_secs: percentile(h.samples, 0.5),
        latency_p95_secs: percentile(h.samples, 0.95),
        latency_samples: h.samples.length,
      }))
      .sort((a, b) => a.id.localeCompare(b.id));

    const all = [...this.#health.values()].flatMap((h) => h.samples);
    const p95 = percentile(all, 0.95);
    const unhealthy = adapters
      .filter((a) => !a.last_success || a.consecutive_failures > 0)
      .map((a) => a.id);
    const now = new Date().toISOString();

    return {
      status: unhealthy.length === 0 && adapters.length > 0 ? 'ok' : 'degraded',
      now,
      started_at: this.#startedAt ?? now,
      uptime_secs: Math.round((Date.now() - Date.parse(this.#startedAt ?? now)) / 1000),
      adapters_configured: adapters.length,
      adapters_unhealthy: unhealthy,
      latency: {
        p50_secs: percentile(all, 0.5),
        p95_secs: p95,
        samples: all.length,
        target_secs: this.config.latency_target_secs,
        within_target: p95 === null ? null : p95 <= this.config.latency_target_secs,
        note: 'observed publication -> ingestion, from source-supplied timestamps only',
      },
      events: {
        recent_buffered: this.#events.length,
        dedup_index: this.#byId.size,
      },
      stream_subscribers: this.#listeners.size,
      adapters,
    };
  }
}

export const __test = { scoreEvent, matchKeys, percentile, haystack, normalizeTitle };
