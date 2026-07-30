# Vestitor

News **alerting** ingestion for 0DTE index and single-name options. One process,
one task per source, one normalized event stream. No UI, no browser polling, no
LLM in the ingestion path, no database.

**Phase 1 status: adapters 1 (RSS/Atom) and 3 (Truth Social) complete.**
Adapter 2 (Hormuz wire keyword filter) is not built — see [Next](#next-adapter-2).

```sh
just run                  # start the service
just probe                # fetch every source once, report what actually works
curl -N localhost:8787/stream
just check                # fmt + clippy -D warnings + tests
just web                  # the mock console — synthetic data, see below
```

---

## Read this first: what is and is not verified

This was built in a sandbox whose egress policy blocks every host except
package registries. Every source below — every feed URL and the Truth Social
API — returned `tunnel error: unsuccessful` at the proxy, so **the source list
has not been confirmed against the live web.**

What that means concretely:

- **Verified:** the full ingestion path — fetch, parse, canonicalize, dedup,
  ticker/topic tagging, scoring, JSONL persistence, restart suppression, SSE
  fan-out, and all three HTTP routes. Five integration tests
  (`tests/ingestion.rs`) drive the real adapter over real HTTP against a local
  server and assert on real output. `just check` passes clean.
- **Verified:** failure behaviour. With all 24 sources unreachable the service
  starts, each adapter fails independently, backs off, and `/health` reports
  `degraded` with a per-adapter error. The stream stays empty. That is the
  intended "clear failure", not a silent success.
- **Not verified:** that any given URL in `config/vestitor.toml` is live, still
  serves RSS, and is not IP-blocked from your VPS; and whether the Truth Social
  API still answers, needs a token, or has been withdrawn.

**So the first thing to run on the VPS is `just probe`.** It fetches every
source once and prints status, item count and the age of the newest entry,
exiting non-zero if any enabled source is broken:

```
SOURCE                       KIND   TIER      MS  ITEMS  RESULT
nvidia-newsroom              rss       1     412     25  ok  newest 34m ago  [NVIDIA Newsroom]
truthsocial-realdonaldtrump  truth     1     380     40  ok  newest 6m ago   [@realDonaldTrump id=1077...]
tsmc-news                    rss       1     180      -  FAIL  HTTP 404 Not Found
```

For Truth Social it exercises both calls the adapter makes — account lookup then
statuses — so a failure names the step that broke and, on a 401/403, whether a
token is missing or was rejected.

Sources most likely to need fixing are flagged in the config comments:
`tsmc-news`, `asml-news` and `anthropic-news` use the least conventional URL
shapes, and the Truth Social endpoint is unconfirmed. Editing the list needs no
rebuild and no restart.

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

**Hot reload.** All three config files are re-read on change
(`config_reload_secs`, default 5s). A supervisor reconciles running tasks
against config every `reconcile_secs`, so adding, removing, retiering or
disabling any source takes effect without a restart. A config file that fails to
parse is logged and ignored — the running config is never replaced with a broken
one.

### Event schema

As specified, plus two additive fields:

| field | notes |
|---|---|
| `id` | `sha256(canonical_url + "\n" + normalized_title)`, first 16 bytes hex |
| `ts_published` | from the source; `null` if it gave us none — never guessed |
| `ts_ingested` | ours |
| `source` | adapter id of the **first** source to report it |
| `title`, `canonical_url`, `raw_text` | `raw_text` is HTML-stripped |
| `topics`, `tickers` | from `topics.toml` / `tickers.toml` plus the source's declared topics |
| `score` | 0.0–1.0 |
| `alerted` | `score >= scoring.threshold` |
| **`sources`** | *added* — every source that reported this story, with its own URL and timestamps. This is where "the same story from three wires" lands. |
| **`score_parts`** | *added* — per-component score breakdown, so any score is explainable after the fact without re-deriving it. |

Both are additive; nothing specified was removed or renamed.

### HTTP

| route | |
|---|---|
| `GET /stream` | SSE. `event: event` for a new story, `event: update` when an existing one gains a source or a higher score. 15s keep-alive. Slow clients are dropped from the backlog rather than stalling ingest. |
| `GET /recent?n=100` | Newest first, from the in-memory ring (capped at `recent_capacity`, seeded from JSONL at startup). `n=0` is a 400. Beyond the ring, read `data/events-*.jsonl` directly. |
| `GET /health` | Per-adapter last-success, error counts, consecutive failures, item/event counters, and latency p50/p95. Plus overall latency against the 30s target. |

### Latency

`/health` reports **observed publication → ingestion latency**, computed only
from source-supplied `ts_published`. Items without one are excluded rather than
counted as zero, and negative values (source clock skew) are dropped rather than
reported as suspiciously good.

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
   never fuzzy-matched, so "Q3 results" from two companies stays two events.

URLs are canonicalized before hashing: fragment dropped, `utm_*`/`fbclid`/`gclid`
and friends stripped, remaining params sorted, `www.` removed, trailing slash
removed. Redirects are followed to the real destination — but only on a URL's
*first* sighting, so steady-state polling pays nothing for it.

On a match the story keeps one event and gains a `SourceRef`. Corroboration can
only raise the score, never lower it, and an alert that already fired is never
retracted.

### Scoring

Weighted mean of five components, each 0.0–1.0, weights in config:

| component | rule |
|---|---|
| `source_tier` | tier 1 primary = 1.0, tier 2 wire = 0.65, tier 3 blog = 0.35 |
| `topic_match` | 0 topics = 0.0, 1 = 0.7, 2+ = 1.0 |
| `ticker_match` | 0 = 0.0, 1 = 0.8, 2+ = 1.0 |
| `hard_numbers` | currency/percent symbols, magnitude words, digits — weighted toward digits **in the headline** |
| `recency` | exponential decay, `recency_halflife_mins`. No `ts_published` → neutral 0.5, not "fresh" |

Calibration against the shipped `threshold = 0.62`:

- tier-1 newsroom, one ticker, one topic, a dollar figure → **0.89, alerts**
- tier-1 newsroom, on-topic, no ticker, no numbers → **0.59, stored, no alert**
- tier-3 blog, nothing tagged → **0.25, stored, no alert**

Two tests pin these thresholds so the calibration cannot silently drift.
Everything is stored regardless of score; the threshold gates `alerted` only.

### Restart behaviour

On startup the last `backfill_hours` of JSONL rebuild the dedup index and seed
`/recent`, before any adapter starts. Feed entries older than `backfill_hours`
are ignored outright, so pointing at a deep archive does not flood the store.
The result: a restart re-reads each source and emits nothing you have already
seen. Covered by `a_restart_does_not_spam_previously_seen_events`.

---

## Configuration

Three files in `config/`, all hot-reloaded.

### `vestitor.toml`

| key | default | |
|---|---|---|
| `service.bind` | `127.0.0.1:8787` | Loopback by default. Front it with your own TLS/auth if you expose it. |
| `service.data_dir` | `./data` | JSONL lives here, one file per UTC day. |
| `service.config_reload_secs` | 5 | |
| `ingest.default_poll_interval_secs` | 30 | Per-feed override: `poll_interval_secs`. |
| `ingest.http_timeout_secs` | 15 | |
| `ingest.user_agent` | — | **SEC EDGAR 403s without a real contact address here.** |
| `ingest.backfill_hours` | 12 | Restart window and max entry age. |
| `ingest.resolve_redirects` | true | First sighting of a URL only. |
| `ingest.recent_capacity` | 1000 | `/recent` ring size. |
| `ingest.reconcile_secs` | 10 | How often config changes to the feed list take effect. |
| `dedup.window_hours` | 24 | |
| `dedup.title_similarity` | 0.90 | Raise to merge less. |
| `dedup.token_jaccard` | 0.75 | |
| `scoring.threshold` | 0.62 | Below this: stored, not alerted. |
| `scoring.recency_halflife_mins` | 45 | |
| `scoring.weights.*` | see above | Need not sum to 1; normalized by their total. |
| `backoff.base_secs` / `max_secs` | 5 / 600 | |

Per feed: `id` (unique, keys health and dedup state), `url`, `tier`, `topics`,
`enabled`, optional `poll_interval_secs`, optional `headers` table.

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

Matching is case-insensitive and word-boundary aware: `arm` matches "Arm
Holdings" but not "alarm". Punctuation is ignored, so "Taiwan Semiconductor,
Ltd." matches. The ticker itself is always an implicit alias. Prefer specific
aliases — short generic ones will fire on unrelated text.

### `topics.toml`

Same shape. Topics come from keyword matches **unioned with** the feed's
declared `topics`, which is why a NVIDIA newsroom item is tagged `semis` even
when the headline never says "semiconductor". The `hormuz` keyword set for
adapter 2 ships here already, so it tags any source that mentions it.

---

## The source list, and why

24 sources: 23 RSS feeds weighted heavily toward primary sources, plus one Truth
Social account (see [Truth Social](#truth-social-adapter-3)). Latency notes are expected
publication → feed-visible delay; `/health` reports what is actually observed.

**Company newsrooms (tier 1)** — `nvidia-newsroom`, `apple-newsroom`,
`microsoft-source`, `google-blog`, `google-deepmind`, `meta-newsroom`,
`amazon-press`. These are the wire itself, not coverage of it; ~1–5 min. NVIDIA
is the single most market-moving name in this set.

**AI labs (tier 1)** — `openai-news`, `anthropic-news`. Neither is listed, but
their releases move MSFT, NVDA and the AI complex, which is what is being
traded.

**Semiconductor IR (tier 1)** — `amd-ir`, `intel-newsroom`, `broadcom-ir`,
`micron-ir`, `qualcomm-ir`, `ti-ir`, `arm-ir`, `applied-materials-ir`,
`lam-research-ir`, `asml-news`, `tsmc-news`. Most run on the Q4 Inc IR platform
(hence the shared `/rss/news-releases.xml` shape), which publishes the feed from
the same event that pushes the release — the feed is not behind the newsroom
page. Specific reasons: Micron for HBM read-through, TI as the analog-cycle
tell, ASML for Netherlands/China policy, Applied Materials as the first casualty
of export-control news, TSMC for the monthly revenue release.

**Regulator (tier 1)** — `sec-8k-current` is the EDGAR current-filings Atom
feed, ~1–3 min from acceptance. It is a firehose across *all* filers, and that
is deliberate: it is the only source here where a material 8-K is visible before
any newsroom or wire carries it. The ticker map plus the threshold is what makes
it usable — unmapped filers score low and are stored without alerting. Set
`enabled = false` if the volume proves unhelpful; nothing depends on it.

`federal-register-bis` is BIS, the agency that writes semiconductor export
controls. **Not intraday** — documents post at 08:45 ET and public-inspection
copies appear the prior afternoon. It is the primary record for the largest
policy risk to this book, but treat it as same-day confirmation, never a first
alert. Polled every 5 min accordingly.

**Trade press (tier 3)** — `semianalysis`, polled every 2 min. Analysis, not
news. Included as the worked example of how tiering suppresses commentary: on
its own it scores 0.25 and never alerts; its job is to corroborate a story
already seen from a primary source.

Deliberately excluded: general-interest aggregators and tech blogs. They repeat
primary sources minutes later and would mostly generate merges.

**Not included, and you should know why:** no paid wire (Bloomberg, Reuters,
Dow Jones). Those are where a 0DTE-relevant headline genuinely lands first, and
free RSS from them is either dead or badly delayed. Everything here is a primary
source publishing on its own schedule. If sub-minute wire latency matters for
how you trade, that is a paid feed and a different adapter, not a tuning problem
with this one.

---

## Layout

```
src/
  adapters/mod.rs   Adapter trait, PollError, supervisor (spawn, reconcile, backoff)
  adapters/rss.rs   Adapter 1: RSS/Atom with conditional GET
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
  http.rs           /stream /recent /health
  probe.rs          source-list verification, both kinds
  service.rs        process wiring
tests/ingestion.rs  adapter 1 end-to-end over real HTTP against a local server
tests/truthsocial.rs
                    adapter 3 against a local server speaking the Mastodon shape
web/                mock PWA console, deployed to GitHub Pages (see below)
scripts/            icon generator and pre-deploy checks for web/
.github/workflows/pages.yml
                    builds nothing, uploads web/ to Pages
```

69 tests. The service itself never manufactures an event: test fixtures live in
`tests/` and are unreachable from `just run`. If the sources are down you get an
empty stream and a `degraded` health report, not fake data.

---

## Truth Social (adapter 3)

Built against the **Mastodon-compatible API** — the option with the best
reliability and the cleanest terms position of the three. Truth Social is a
Mastodon fork, so it exposes the standard endpoints:

```
GET /api/v1/accounts/lookup?acct=<account>   -> the account, for its stable id
GET /api/v1/accounts/<id>/statuses           -> the posts
```

The account id is resolved once and cached for the life of the process; pin
`account_id` in config to skip even that. Polling is incremental via `since_id`.

**What is not known.** The endpoint was unreachable from the build environment,
so whether it still answers anonymously, wants a bearer token, or has been
withdrawn is unverified. `just probe` settles it: it runs both calls and reports
which one failed and why, distinguishing "needs a token" from "token rejected"
from "endpoint not found".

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
  score. Keyword matching decides per post instead: an untagged post scores 0.45
  and is stored silently, while one naming a mapped company or a policy keyword
  clears the threshold and alerts.

**The other two options, and why not.** A third-party RSS bridge stalls silently
and adds unbounded latency, which is fatal against a 30-second target, and it
moves the terms question onto an operator you have to trust. Scraping the web app
is fragile, near-certainly against the terms, and risks IP blocking. If the API
turns out to be closed, my recommendation is to take the gap rather than
substitute either — the adapter can be disabled with `enabled = false` without
touching anything else.

---

## The mock console (GitHub Pages)

The service ships no UI, and this does not change that: `web/` is a **mock** front
end — a static PWA that shows what an alert console over this stream would look
like, deployed to GitHub Pages so it can be opened, installed and criticised
without running anything.

```sh
just web          # http://localhost:8080/
just web-check    # what the deploy is gated on
```

**Every event it shows is synthetic.** GitHub Pages is static, so there is no
service to poll: the events are generated in the browser from
`web/mock/corpus.json`. Headlines are invented, and every link uses the reserved
`.invalid` TLD so nothing there can resolve or be read as real news. A banner says
so on every screen. The rule that the service never manufactures an event still
holds — `web/` is not readable from `just run` and is not served by it.

What is faithful is the part worth reviewing: the event schema field for field,
the five-component scoring with the shipped weights and threshold, word-boundary
ticker and topic matching, `event` vs `update` semantics with corroboration that
can only raise a score, and the `/health` shape including nearest-rank
percentiles and two deliberately failing sources. Those rules are reimplemented
in JavaScript alongside the Rust, so **a change to `src/score.rs` or
`src/enrich.rs` needs the same change in `web/mock.js`** — nothing enforces it.
What is not simulated: fetching, canonicalization, the dedup index, backoff, hot
reload, persistence. `web/README.md` has the full split.

It does not talk to a running service, and cannot: a page served over HTTPS
cannot read `http://localhost:8787`, which also serves no CORS headers. For a
live stream, use `curl -N localhost:8787/stream` and `just health`.

### Deployment

`.github/workflows/pages.yml` uploads `web/` as-is — no build step, no
dependencies. It runs on pushes to `main` that touch `web/`, on pull requests
(checks only, no deploy), and on demand via **Actions → pages → Run workflow**.
The deploy is gated on `scripts/verify-web.mjs`: JSON parses, scripts parse as
modules, every service-worker precache path and manifest icon resolves, no
root-absolute asset paths (the site lives at `/<repo>/`, so `/app.css` would 404),
and the committed icons match what `scripts/gen-icons.py` generates.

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

## Next: adapter 2

**Hormuz / shipping disruption.** The keyword set already ships in
`config/topics.toml` under `hormuz` and is live for every source, so any feed
mentioning it is tagged today. What is missing is the broad wire/geopolitics
feeds to run it against, plus a filter adapter that only emits items matching the
keyword set — it slots in behind the same `Adapter` trait as the other two, which
is now proven to hold a second, quite different source kind.
