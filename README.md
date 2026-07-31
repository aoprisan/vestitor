# Vestitor

News **alerting** ingestion for 0DTE index and single-name options. One process,
one task per source, one normalized event stream and a bundled live browser
console. No LLM in the ingestion path and no database.

**Phase 1 status: adapters 1 (RSS/Atom), 2 (keyword-filtered RSS/Atom),
and 3 (Truth Social) are complete.**

```sh
just run                  # start the service
open http://localhost:8787/
just probe                # fetch every source once, report what actually works
just probe-source asml-news
just replay               # re-score recorded history under the current config
curl -N localhost:8787/stream
just check                # fmt + clippy -D warnings + tests
just web                  # debug-mode alias; opens on the same port
```

---

## Read this first: what is and is not verified

The default configuration enables 19 sources that a live probe confirmed
reachable and parseable on 2026-07-30: NVIDIA, Apple, Microsoft, Google, Google
DeepMind, Meta, OpenAI, Intel, AMD, Broadcom, Micron, Texas Instruments, Arm,
Applied Materials, and the BIS Federal Register query, plus filtered feeds from
Al Jazeera, NPR World, Deutsche Welle, and USNI News. Nine candidates remain
disabled because their endpoint is broken/stale, needs operator identity, or
requires paid Truth Social access.

What that means concretely:

- **Verified:** the full ingestion path — fetch, parse, canonicalize, dedup,
  ticker/topic tagging, scoring, JSONL persistence, restart suppression, SSE
  fan-out, and the HTTP surface. The integration suite drives the real adapter
  over local HTTP and asserts on persisted and published output.
- **Verified from this machine:** `vestitor probe` fetched and parsed all 19
  enabled sources, with non-empty item sets and source timestamps. The
  keyword-filter adapter is also driven over local HTTP in its integration
  suite. A different VPS can still encounter host-specific DNS, TLS, or IP
  filtering.
- **Unavailable without credentials:** a live anonymous Truth Social probe on
  2026-07-30 reached the API but account lookup returned HTTP 403. It remains
  configured and disabled; the rest of the app does not depend on it.

**So the first thing to run on the VPS is `just probe`.** It fetches every
enabled source once and prints status, item count and the age of the newest entry,
exiting non-zero if any enabled source is broken:

```
SOURCE            KIND   TIER      MS  ITEMS  RESULT
microsoft-source  rss       1     421     10  ok  newest 11h ago  [Source]
nvidia-newsroom   rss       1     416     20  ok  newest 11h ago  [News Releases - NVIDIA Newsroom]
openai-news       rss       1     516   1055  ok  newest 17h ago  [OpenAI News]
```

Use `just probe-source <id>` to verify one disabled candidate without contacting
the rest. For Truth Social the probe exercises both calls the adapter makes —
account lookup then statuses — so a failure names the step that broke and, on a
401/403, whether a token is missing or was rejected.

Disabled candidates are flagged in the config comments. Enable one only after
its individual probe succeeds. Editing the list needs no rebuild and no restart.

---

## Design

```
                     ┌──────────────┐
   RSS feed     ───► │ adapter task │──┐
   RSS feed     ───► │ adapter task │──┤
   Truth Social ───► │ adapter task │──┤
   (one task,        │     ...      │  │   RawItem
    own interval,    └──────────────┘  ▼
    own backoff)                ┌────────────────────────────────────┐
                                │ pipeline                           │
                                │ resolve → canonicalize → dedup     │
                                │ → tag → score → persist → publish  │
                                └───────┬────────────────┬───────────┘
                                        ▼                ▼
                                   events.jsonl     /stream  /recent  /health
```

Adapters only fetch and parse. Everything else — identity, dedup, tagging,
scoring, persistence — lives in one pipeline, so every source is treated
identically and a new adapter is cheap to add.

**Failure isolation.** Each source is an independent tokio task with its own
poll interval and its own exponential backoff (5s doubling to a 600s cap, ±20%
jitter). A source that hangs, 500s, or serves garbage affects nothing but its own
task and its own `/health` row. Start times are staggered by a hash of the source
id so two dozen sources do not fire in lockstep.

**Permanent vs transient failures.** A 401, 403 or 410 means operator action is
needed — a missing token, a withdrawn endpoint, a blocked IP — so retrying every
30 seconds just buries the one error worth reading. Those are logged at `error`
once and drop straight to the maximum backoff; everything else (timeouts, 5xx,
429) keeps retrying on the normal curve.

**Hot reload.** All four config files are re-read on change
(`config_reload_secs`, default 5s). A supervisor reconciles running tasks
against config every `reconcile_secs`, so adding, removing, retiering or
disabling any source takes effect without a restart. A config file that fails to
parse is logged and ignored — the running config is never replaced with a broken
one.

### Event schema

As specified, plus additive fields:

| field | notes |
|---|---|
| `id` | `sha256(canonical_url + "\n" + normalized_title)`, first 16 bytes hex |
| `ts_published` | from the source; `null` if it gave us none — never guessed |
| `ts_ingested` | ours |
| `source` | adapter id of the **first** source to report it |
| `title`, `canonical_url`, `raw_text` | `raw_text` is HTML-stripped |
| `topics`, `tickers` | from `topics.toml` / `tickers.toml` plus the source's declared topics |
| `score` | 0.0–1.0 |
| `alerted` | fresh and (score threshold, configured priority, surging Narrative Ignition, or high-confidence Claim Collision matched) |
| **`sources`** | *added* — every source that reported this story, with its own URL and timestamps. This is where "the same story from three wires" lands. |
| **`score_parts`** | *added* — per-component score breakdown, so any score is explainable after the fact without re-deriving it. |
| **`catalysts`** | *added* — detected market-moving event classes (`guidance`, `mna`, `halt`, `exec_change`, ...), strongest first. See "Catalysts". |
| **`read_through`** | *added* — catalyst-gated, economically linked tickers with confidence and the exact graph path that produced each inference. See "Economic read-throughs". |
| **`market_session`** | *added* — U.S. equity session the story broke in: `pre_market`, `regular`, `after_hours` or `closed`, against the real NYSE calendar. See "Market sessions". |
| **`ignition`** | *added* — cross-story ticker acceleration with state, intensity, independent-source breadth, direct/read-through exposure and the exact weighted evidence. See "Narrative Ignition". |
| **`claim_collisions`** | *added* — opposing directional claims about the same ticker, classified as a cross-source conflict or same-source reversal with both exact evidence records. See "Claim Collision". |

All are additive; nothing specified was removed or renamed.

### HTTP

| route | |
|---|---|
| `GET /stream` | SSE. `event: event` for a new story, `event: update` when an existing one gains a source or a higher score. 15s keep-alive. Slow clients are dropped from the backlog rather than stalling ingest. |
| `GET /recent?n=100` | Newest first, from the in-memory ring (capped at `recent_capacity`, seeded from JSONL at startup). `n=0` is a 400. Beyond the ring, read `data/events-*.jsonl` directly. |
| `GET /health` | Per-adapter last-success, error counts, consecutive failures, item/event counters, and latency p50/p95. Plus overall latency against the 30s target. |
| `GET /config` | Non-secret scoring and source metadata used by the live console. |
| `GET /` | Bundled live console. Loads `/recent`, then stays current over `/stream`. |

### Latency

`/health` reports **observed publication → ingestion latency** for fresh items,
computed only from source-supplied `ts_published`. Stale startup backfill, items
without a timestamp, and negative values from source clock skew are excluded.
Missing the 30-second p95 target degrades overall health.

```json
"latency": { "p50_secs": 46.1, "p95_secs": 118.4, "samples": 212,
             "target_secs": 30.0, "within_target": false }
```

Be aware of what this measures. It is publisher-timestamp to our ingest, which
includes the publisher's own delay in putting the item in the feed. Our
controllable share is the poll interval (default 30s, so ~15s average) plus a
few hundred ms of fetch and processing. **If p95 exceeds 30s it is usually the
source, not us** — check per-adapter rows to see which. Drop
`poll_interval_secs` on the feeds that matter if you want to trade requests for
latency; conditional GET (ETag / If-Modified-Since) means an unchanged feed
costs a 304, so polling faster is cheaper than it looks.

### Dedup

Three tiers, cheapest first:

1. **URL seen before** — hash lookup, no network, no scan. Resolves nearly
   everything in steady state and after a restart.
2. **Identical canonical URL, different headline** — a revised title.
3. **Similar normalized title** — Jaro-Winkler ≥ `title_similarity` *or* token
   Jaccard ≥ `token_jaccard`. Headlines with fewer than 3 significant tokens are
   never fuzzy-matched. Fuzzy matching only joins different sources inside
   `max_time_delta_mins`; distinct URLs from the same feed always stay separate.

URLs are canonicalized before hashing: fragment dropped, `utm_*`/`fbclid`/`gclid`
and friends stripped, remaining params sorted, `www.` removed, trailing slash
removed. Redirects are followed to the real destination — but only on a URL's
*first* sighting, so steady-state polling pays nothing for it.

On a match the story keeps one event and gains a `SourceRef`. Corroboration can
only raise the score, never lower it, and an alert that already fired is never
retracted.

### Scoring

Weighted mean of seven components, each 0.0–1.0, weights in config:

| component | rule |
|---|---|
| `source_tier` | tier 1 primary = 1.0, tier 2 wire = 0.65, tier 3 blog = 0.35 |
| `topic_match` | 0 topics = 0.0, 1 = 0.7, 2+ = 1.0 |
| `ticker_match` | 0 = 0.0, 1 = 0.8, 2+ = 1.0 |
| `hard_numbers` | currency/percent symbols, magnitude words, digits — weighted toward digits **in the headline** |
| `recency` | exponential decay, `recency_halflife_mins`. No `ts_published` → neutral 0.5, not "fresh" |
| `catalyst` | severity of the strongest detected catalyst class (see "Catalysts"); 0.0 when none |
| `corroboration` | distinct sources inside `corroboration_window_mins` of first sighting: 1 = 0.0, 2 = 0.7, 3+ = 1.0 |

Calibration against the shipped `threshold = 0.62`:

- tier-1 newsroom, one ticker, one topic, a dollar figure, guidance catalyst → **0.82, alerts**
- tier-1 newsroom, on-topic, no ticker, no numbers, no catalyst → **0.47, stored, no alert**
- tier-3 blog, nothing tagged → **0.20, stored, no alert**

Tests pin these thresholds so the calibration cannot silently drift, plus one
more property worth naming: a tier-1 "CEO resigns" headline — no digits at all —
now outranks a product announcement with a price tag, which digit-driven
scoring alone got exactly backwards.

Everything is stored regardless of score. Fresh `priority_topics` (Hormuz by
default) and fresh `priority_catalysts` (`halt` by default) bypass the numeric
threshold, while anything older than `max_alert_age_mins` remains history and
cannot alert.

### Catalysts

`catalyst.rs` classifies what *kind* of event a headline describes — the thing
a 0DTE trader actually keys on. Eleven classes, each with a severity feeding
the `catalyst` score component: `halt` and `bankruptcy` (1.0), `mna` (0.95),
`guidance` (0.9), `regulatory` and `exec_change` (0.85), `incident` and
`offering` (0.8), `earnings` (0.75), `capital_return` (0.7), `contract`
(0.65). Detection is the same machinery as topic tagging: normalized keyword
phrases, word-boundary safe, no model, no network. A phrase found only in body
text scores 0.6× its severity — wire summaries quote background that is not
the story. When several wordings of one story merge, the event keeps the union
of every source's detected classes.

### Economic read-throughs

Headlines name the disclosing company, but economically material news often
travels through suppliers, customers, and infrastructure dependencies.
`impact.rs` walks the directed graph in `config/impacts.toml` for catalyst news
and attaches the strongest path to every indirectly exposed ticker. For
example, NVDA guidance can surface TSM through a foundry dependency and then
ASML through lithography demand.

Every read-through records its origin, catalyst, confidence, hop count, ticker
path, and relationship labels. Confidence combines catalyst severity, the
operator-authored link strengths, and a decay for each additional hop. Cycles
are rejected, low-confidence paths are pruned, and only the strongest path per
ticker survives. Inferred tickers remain separate from direct `tickers` and
**never increase the alert score**. The console renders them as dashed cyan
chips and exposes the full reasoning path in event details.

### Narrative Ignition: when weak headlines form a strong sequence

Single-story scoring misses a common intraday pattern: no individual headline
looks decisive, but several distinct developments around one name arrive in a
short interval. Narrative Ignition evaluates that sequence after deduplication,
so repeated copies of one story cannot inflate it.

For every ticker in a new event, the pipeline gathers distinct events from the
rolling `ignition.window_mins` window. Each item contributes:

```
(0.55 + 0.45 × event_score) × exposure_confidence × time_decay
```

Direct ticker mentions have `1.0` exposure confidence. Optional economic
read-throughs contribute their graph confidence multiplied by
`ignition.inferred_weight`, so supply-chain context helps without equaling a
direct disclosure. Time decay is an exponential half-life. The resulting mass
is normalized by `min_events` into a 0–1 intensity.

Signals progress through three inspectable states:

- `building`: at least two distinct stories, but not enough event/source breadth;
- `active`: the configured event and source minimums are met;
- `surging`: breadth is met and intensity crosses `alert_intensity`.

A fresh `surging` signal alerts even when the current headline's own score is
below threshold. By default this requires three distinct stories from at least
two sources in 45 minutes; one noisy feed cannot manufacture a surge. Every
signal persists its evidence headlines, URLs, source, age-adjusted weight, and
whether exposure was direct or inferred. The console uses a purple ignition
treatment and expands the complete evidence trail in event details.

All thresholds are hot-reloaded under `[ignition]`. Config files created before
this feature default it off rather than silently acquiring a new alert path;
the shipped config opts in explicitly. Replay re-evaluates
historical sequences chronologically, so tuning the window or intensity does
not require experimenting live.

### Claim Collision: disagreement is its own signal

Text similarity is dangerous around directional financial claims. “Nvidia
raises guidance” and “Nvidia cuts guidance” are nearly identical strings but
economic opposites; a conventional fuzzy deduplicator can erase the second as a
duplicate. Claim Collision checks directional posture before fuzzy matching, so
opposing claims always remain distinct events.

Seven deliberately narrow axes are recognized: `guidance`, `earnings`,
`regulatory`, `transaction`, `operations`, `capital_return`, and `contract`.
Each has explicit favorable/adverse phrases. A headline containing both sides
is treated as nuanced and skipped rather than forced into a direction; body-only
phrases carry 0.6 confidence. Generic sentiment is never used.

For a new direct-ticker claim, the pipeline searches the rolling
`claim_collision.window_mins` history for the strongest opposing claim on the
same axis and ticker. Confidence combines exact-phrase confidence, headline
quality, and exponential time decay. Disjoint source sets produce
`cross_source`; an overlapping source set produces `reversal`. A fresh pair
above `alert_confidence` alerts even when the current event score is below the
normal threshold.

Every collision persists the two headlines, URLs, sources, matched phrases,
directions, observation times, distance in minutes, and final confidence. Same-
URL revisions are retained in replay’s record-level history rather than lost to
the store’s normal last-write-wins restart view. Older configs remain opted out;
the shipped config enables `[claim_collision]` explicitly.

### Market sessions

Every event carries the U.S. equity session it broke in, computed against the
real NYSE calendar: weekends, all nine holidays (Good Friday included — Easter
is computed, not hardcoded), observed shifts, 13:00 ET early closes, and
DST-correct Eastern time. `pre_market` is 04:00–09:30 ET, `regular`
09:30–16:00, `after_hours` 16:00–20:00, `closed` otherwise. The console shows
a chip for anything outside regular hours, because "tradeable right now"
versus "gaps the open" is the first question every alert raises.

### Replay: tune the config against recorded history

```sh
cargo run --release -- replay            # last 24h, current config
just replay                              # same thing
cargo run --release -- replay --hours 72 --limit 30
```

Editing scoring, ignition, or collision settings was a leap of faith: change a
number, find out next week whether alerts improved. `vestitor replay` closes
that loop offline. It re-runs enrichment, catalyst detection, scoring, narrative
sequences, and opposing-claim pairing over every persisted record—including
same-ID revisions—exactly as the pipeline would. Alert freshness is evaluated
at each record's observation time, not the replay wall clock. The report adds
ignition and claim-collision counts to the alert diff, catalyst counts, and
largest score moves. Read-only — no store writes, no SSE, no polling.

### Restart behaviour

On startup the last `backfill_hours` of JSONL rebuild the dedup index and seed
`/recent`, before any adapter starts. History from disabled sources is omitted,
and retained events are re-tagged/re-scored with the current configuration.
Feed entries older than `backfill_hours` are ignored. Backfill remains visible
but cannot alert after `max_alert_age_mins`; a restart also re-reads each source
without emitting known events.

---

## Configuration

Four files in `config/`, all hot-reloaded.

### `vestitor.toml`

| key | default | |
|---|---|---|
| `service.bind` | `127.0.0.1:8787` | Loopback by default. Front it with your own TLS/auth if you expose it. |
| `service.data_dir` | `./data` | JSONL lives here, one file per UTC day. |
| `service.config_reload_secs` | 5 | |
| `ingest.default_poll_interval_secs` | 30 | Per-feed override: `poll_interval_secs`. |
| `ingest.http_timeout_secs` | 15 | |
| `ingest.user_agent` | `vestitor/0.1` | Generic identity for public feeds. Override per feed with `headers`; SEC EDGAR requires an operator contact and is disabled by default. |
| `ingest.backfill_hours` | 12 | Restart window and max entry age. |
| `ingest.resolve_redirects` | true | First sighting of a URL only. |
| `ingest.recent_capacity` | 1000 | `/recent` ring size. |
| `ingest.reconcile_secs` | 10 | How often config changes to the feed list take effect. |
| `dedup.window_hours` | 24 | |
| `dedup.title_similarity` | 0.90 | Raise to merge less. |
| `dedup.token_jaccard` | 0.75 | |
| `dedup.max_time_delta_mins` | 360 | Maximum publication-time gap for fuzzy cross-source matches. |
| `scoring.threshold` | 0.62 | Below this: stored, not alerted. |
| `scoring.recency_halflife_mins` | 45 | |
| `scoring.priority_topics` | `["hormuz"]` | Fresh matches alert regardless of numeric score. |
| `scoring.max_alert_age_mins` | 15 | Older items are history, never alerts or latency samples. |
| `scoring.weights.*` | see above | Need not sum to 1; normalized by their total. |
| `ignition.*` | see Narrative Ignition | Distinct-story acceleration window, breadth, decay, and alert intensity. |
| `claim_collision.*` | see Claim Collision | Opposing-claim window, decay, confidence threshold, and result cap. |
| `backoff.base_secs` / `max_secs` | 5 / 600 | |

Per feed: `id` (unique, keys health and dedup state), `url`, `tier`, `topics`,
`enabled`, optional `poll_interval_secs`, optional `headers` table.

Per `[[filtered_feeds]]` block: the same fields, plus a required `filter_topic`.
That value must name a non-empty key in `topics.toml`. Only entries whose title
or summary matches that topic reach the pipeline, and the filter topic is
automatically attached to each admitted event. Keyword edits are hot-reloaded;
the adapter deliberately drops its conditional-GET validators once so the
current feed body is re-evaluated even if the publisher would otherwise return
304.

Per `[[truthsocial]]` block:

| key | default | |
|---|---|---|
| `id` | — | Unique across **all** source kinds; ids key health rows and task identity. |
| `account` | — | Handle without the `@`. |
| `base_url` | `https://truthsocial.com` | |
| `account_id` | unset | Pin it after the first successful probe to skip the lookup call on every restart. |
| `bearer_token_env` | unset | **Name of an env var**, not the token. Naming a variable that is unset is a hard error, not a silent fallback to anonymous. |
| `exclude_replies` | true | Enforced locally as well as via the query param, since some implementations ignore it. |
| `include_reblogs` | true | A re-truth is surfaced with the *boosted* post's text and permalink. |
| `limit` | 40 | Clamped to the API's 1–40 range. |
| `tier`, `topics`, `poll_interval_secs`, `enabled` | | Same meaning as for feeds. |

### `tickers.toml`

```toml
[tickers]
NVDA = ["nvidia", "jensen huang", "blackwell"]
TSM  = ["tsmc", "taiwan semiconductor"]
```

Configured aliases are case-insensitive and word-boundary aware: `arm holdings`
does not match "alarm". Punctuation is ignored, so "Taiwan Semiconductor, Ltd."
matches. A bare ticker is implicit only in its uppercase form: `ON` matches the
symbol, while the ordinary word "on" does not.

### `topics.toml`

Same shape. Topics come from keyword matches **unioned with** the feed's
declared `topics`, which is why a NVIDIA newsroom item is tagged `semis` even
when the headline never says "semiconductor". The `hormuz` keyword set for
adapter 2 is also the admission filter for the four broad news and maritime
sources.

### `impacts.toml`

The optional directed economic graph is hot-reloaded. Each edge names known
tickers, a short relationship, its confidence, and the catalyst classes for
which it is meaningful:

```toml
[[relationships]]
from = "NVDA"
to = "TSM"
relationship = "foundry dependency"
confidence = 0.95
catalysts = ["guidance", "earnings", "incident"]
```

Keep edges directional and conservative. Config loading rejects unknown
tickers, unknown catalyst classes, self-links, duplicates, and out-of-range
confidence values.

---

## The source list, and why

28 configured sources: 15 enabled ordinary RSS feeds, four enabled
keyword-filtered RSS feeds, and nine disabled candidates (eight RSS, one Truth Social
account). Latency notes are expected publication → feed-visible delay; `/health`
reports what is actually observed.

**Company newsrooms (tier 1)** — `nvidia-newsroom`, `apple-newsroom`,
`microsoft-source`, `google-blog`, `google-deepmind`, `meta-newsroom`,
and `openai-news` are enabled. These are the wire itself, not coverage of it;
~1–5 min. NVIDIA is the single most market-moving name in this set.
`amazon-press` and `anthropic-news` remain disabled candidates.

**Semiconductor IR (tier 1)** — `intel-newsroom`, `amd-ir`, `broadcom-ir`,
`micron-ir`, `ti-ir`, `arm-ir`, and `applied-materials-ir` are enabled.
`qualcomm-ir`, `lam-research-ir`, `asml-news`, and `tsmc-news` remain disabled
candidates. Most use the shared Q4 Inc
`/rss/news-releases.xml` shape, but a plausible URL is not enough to enable a
source without a deployment probe.

**Regulator (tier 1)** — `sec-8k-current` is configured but disabled. EDGAR
requires a User-Agent with a real operator contact; add that header only in the
deployment config, probe the source, then enable it. It is a firehose across all
filers, with the ticker map and threshold suppressing unmapped filings.

`federal-register-bis` is BIS, the agency that writes semiconductor export
controls. **Not intraday** — documents post at 08:45 ET and public-inspection
copies appear the prior afternoon. It is the primary record for the largest
policy risk to this book, but treat it as same-day confirmation, never a first
alert. Polled every 5 min accordingly.

**Trade press (tier 3)** — `semianalysis` is configured but disabled because
the endpoint's newest item was 316 days old during the live probe. If it becomes
current again, its tier-3 score keeps it from alerting alone; its intended role
is corroboration.

**Filtered geopolitics and shipping (tiers 2–3)** — `aljazeera-all`,
`npr-world`, and `dw-world` provide broad international coverage;
`usni-news` adds maritime and naval depth. All four were live-probed on
2026-07-30. Their full streams are never ingested: adapter 2 admits only entries
matching the `hormuz` topic in the title or summary. The broad-news sources are
tier 2; USNI is tier 3 because analysis should corroborate rather than alert on
source weight alone.

General-interest aggregators and tech blogs remain excluded. Broad news is only
included where a narrow configured filter prevents the usual stream of repeats.

**Not included, and you should know why:** no paid wire (Bloomberg, Reuters,
Dow Jones). Those are where a 0DTE-relevant headline genuinely lands first, and
free RSS from them is either dead or badly delayed. The configured free sources
publish on their own schedules. If sub-minute wire latency matters for how you
trade, that is a paid feed and a different adapter, not a tuning problem with
this one.

---

## Layout

```
src/
  adapters/mod.rs   Adapter trait, PollError, supervisor (spawn, reconcile, backoff)
  adapters/rss.rs   Adapter 1: RSS/Atom with conditional GET
  adapters/filtered_rss.rs
                    Adapter 2: RSS/Atom admitted by one topics.toml keyword set
  adapters/truthsocial.rs
                    Adapter 3: one account over the Mastodon-compatible API
  pipeline.rs       resolve → dedup → tag → score → persist → publish
  dedup.rs          three-tier index over a rolling window
  normalize.rs      URL canonicalization, title normalization, HTML stripping
  enrich.rs         ticker + topic matching
  score.rs          rule-based scoring
  store.rs          append-only JSONL, one file per UTC day
  bus.rs            SSE broadcast + /recent ring
  health.rs         per-adapter health + latency percentiles
  http.rs           /stream /recent /health /config + bundled web assets
  probe.rs          source-list verification, all three kinds
  service.rs        process wiring
tests/ingestion.rs  adapter 1 end-to-end over real HTTP against a local server
tests/filtered_rss.rs
                    adapter 2 filtering + conditional GET over local HTTP
tests/truthsocial.rs
                    adapter 3 against a local server speaking the Mastodon shape
web/                live PWA console, served by the Rust process
scripts/            icon generator and static-asset checks for web/
.github/workflows/pages.yml
                    verifies and publishes the static shell to Pages
```

The test suite enforces that the service itself never manufactures an event:
test fixtures live in `tests/` and are unreachable from `just run`. If the
sources are down you get an empty stream and a `degraded` health report, not
fake data.

---

## Truth Social (adapter 3)

Built against the **Mastodon-compatible API**, avoiding a third-party bridge or
web scraper. Truth Social is a Mastodon fork, so the adapter uses the standard
endpoints below. Operators remain responsible for obtaining authorized access
and complying with the service terms:

```
GET /api/v1/accounts/lookup?acct=<account>   -> the account, for its stable id
GET /api/v1/accounts/<id>/statuses           -> the posts
```

The account id is resolved once and cached for the life of the process; pin
`account_id` in config to skip even that. Polling is incremental via `since_id`.

**Current access requirement.** A live probe on 2026-07-30 reached the endpoint,
but anonymous account lookup returned HTTP 403. Credentialed access remains
deployment-specific. `just probe-source truthsocial-realdonaldtrump` runs both
calls and reports which one failed and why, distinguishing "needs a token" from
"token rejected" from "endpoint not found".

If it wants a token, put the token in an environment variable and name that
variable via `bearer_token_env`. The token never goes in the config file.

Behaviour worth knowing:

- **Posts have no headline**, so one is derived from the first 180 characters of
  the text, cut at a word boundary. Full text lands in `raw_text`, which is what
  ticker and topic matching read.
- **A post with no readable text is skipped**, not given a placeholder. Media-only
  posts fall back to the attachment's alt text when there is one.
- **Re-truths** surface the boosted post's content and link to the original.
  Set `include_reblogs = false` to drop them.
- **Replies** are excluded by default.
- **No static topics** on this source, deliberately. The account posts about
  everything, so tagging every post with a topic would lift the whole stream's
  score. Keyword matching decides per post instead. This source remains disabled
  unless an operator chooses to supply paid credentials.

**The other two options, and why not.** A third-party RSS bridge stalls silently
and adds unbounded latency, which is fatal against a 30-second target, and it
moves the terms question onto an operator you have to trust. Scraping the web app
is fragile, near-certainly against the terms, and risks IP blocking. If the API
turns out to be closed, my recommendation is to take the gap rather than
substitute either — the adapter can be disabled with `enabled = false` without
touching anything else.

---

## The live console

The service embeds `web/` and serves it on the same loopback listener as the API:

```sh
just run          # http://localhost:8787/
just web-check    # validate JavaScript, manifest, service worker and icons
```

The browser loads real persisted events from `/recent`, fetches scoring/source
metadata from `/config`, refreshes `/health`, and subscribes to `/stream` for
new and updated stories. The UI does not generate events or duplicate scoring
rules. If every configured source is down, it honestly shows an empty stream and
the adapter failures from `/health`.

Click **Enable alerts** once to grant browser notification permission. Every new
live event marked `alerted` then produces a native notification, including while
the console tab is in the background. Clicking it opens the source article. The
console or installed PWA must still be running; this is local notification
delivery, not a hosted Web Push service.

### Deployment

`.github/workflows/pages.yml` can still publish the static shell for review, but
GitHub Pages has no Rust process behind it, so its data requests will report that
the service is unavailable. The functional app is the copy served by
`vestitor` at `http://localhost:8787/` (or by the same binary behind your own
TLS/auth reverse proxy).

The workflow is gated on `scripts/verify-web.mjs`: scripts parse as modules,
every service-worker precache path and manifest icon resolves, no root-absolute
asset paths are used, and generated icons are current.

`configure-pages` runs with `enablement: true`, so it points the Pages site at
the workflow itself and no repository setting has to be flipped by hand. If an
org policy blocks that, set *Settings → Pages → Build and deployment → Source*
to **GitHub Actions** manually. The site serves at
`https://<owner>.github.io/<repo>/` — for this repository,
<https://aoprisan.github.io/vestitor/>.

Nothing deploys until the workflow is on `main`: `workflow_dispatch` only offers
refs whose workflow also exists on the default branch, and the `github-pages`
environment normally refuses deployments from anywhere else. Merging this branch
is what publishes the site.

---

## Adapter 2: Hormuz / shipping disruption

The keyword set in `config/topics.toml` under `hormuz` is both normal enrichment
for every source and adapter 2's allow-list. Each `[[filtered_feeds]]` source
uses the ordinary RSS fetch/parser—including size limits, backfill cutoff,
relative-link resolution, permanent HTTP failures, and conditional GET—then
drops every item whose title and summary miss that set. Matching remains
case-insensitive, punctuation-normalized, and word-boundary aware.

The four default filtered sources cover broad international reporting and
maritime-specific reporting without feeding unrelated stories into dedup,
scoring, storage, or SSE. They are independent supervisor tasks, appear normally
in `/health` and `/config`, and can be added, changed, disabled, or retargeted
through hot-reloaded configuration. Every fresh admitted Hormuz event is a
priority alert even when it has no single-name ticker.
