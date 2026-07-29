# Vestitor — Phase 2: the alert surface

A single-page client for the Phase 1 ingestion service. Static files; the only
backend it talks to is your own service.

**What is built so far:** the streaming list, the reconnect logic, and the
liveness signalling around both, plus the health strip. Filters and push
notifications are deliberately not here yet — see [Not built yet](#not-built-yet).

```
just web            # mock service + static server on http://localhost:5173
```

---

## Layout

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│ ●LIVE  hb 3s │ VESTITOR │ 14:41:07 local │ 09:41:07 EDT │ CASH OPEN · 4h19m ⟩    │  A
├──────────────────────────────────────────────────────────────────────────────────┤
│ HEALTH OK 22/22 │ p50 4.2s p95 8.1s │ nvidia-ir· apple· sec-8k· asml✕ …          │  B
├──────────────────────────────────────────────────────────────────────────────────┤
│SCORE  ET TIME  TICKER   HEADLINE                    SRC      P→I    I→UI   AGE   │  C
├──────────────────────────────────────────────────────────────────────────────────┤
│▊0.87  09:40:58 NVDA     Nvidia announces Rubin …    nvidia-ir 2.1s  0.3s    4s   │  D
│ 0.41  09:40:12 —        Some low-score headline     semianaly  14s  0.2s   50s   │
└──────────────────────────────────────────────────────────────────────────────────┘
```

Visual hierarchy, ordered by how far from the screen each one is still readable:

1. **Connection state.** Owns the top bar's colour, the tab title and the
   favicon. A dead connection greys the whole list and drops a red band with a
   retry countdown. This outranks everything: if it is wrong, nothing else on
   the screen means anything.
2. **Score.** A left gutter bar. Below the alert threshold it is a partial bar
   whose height and colour track the value; at or above the threshold it goes
   solid amber. Crossing the threshold is a hard edge, not one more increment.
3. **Recency.** New rows flash; rows fade toward the background over 30 minutes.
   Movement means new, dim means old. Alerted rows never fade.
4. **Tickers**, then the **headline**, then the dim right-hand columns —
   source, the two latencies, age.

Colour is disciplined, and this is the part most worth preserving if you change
anything: **red means broken** (connection down, adapter dead), **amber means
something happened** (alerted event, degraded health), **green means live**.
Overloading red onto "important news" would make a dead feed and a big print
look the same, which is the one confusion this surface cannot afford.

## Three decisions worth knowing about

**The list sorts by `ts_ingested`, not `ts_published`.** A press release
published forty minutes ago that the service only just picked up is new
information to you, and burying it mid-list because of its publication stamp is
how you miss it. The `P→I` column makes the staleness explicit rather than
hiding it in the sort order.

**It parses SSE by hand over `fetch`, instead of using `EventSource`.** The
service keeps connections warm with axum's `KeepAlive`, which emits a
`:keep-alive` *comment* every 15 seconds, and `EventSource` never surfaces
comments to JavaScript. Under `EventSource` a silently dead TCP connection and a
quiet market are indistinguishable — the exact failure this surface exists to
rule out. Reading the byte stream directly buys three things: a real heartbeat
watchdog, HTTP status visibility (a 502 from nginx reads differently from a
dropped socket), and control of the retry schedule. The cost is about a hundred
lines in `lib/sse.js` and no fallback on engines without streaming response
bodies, which `supportsStreaming()` reports up front.

**`LIVE` is entered on the first byte, never on the response headers.** A server
that accepts the connection and then says nothing would otherwise produce an
oscillation — sit green for 35s, notice, reconnect, sit green again — and show
`LIVE` for most of the time it was broken. Instead an accepted-but-silent
connection reads `NO DATA YET`, and escalates to `SERVER ACCEPTING BUT SILENT`
once it has happened more than once.

### Connection states

| State | Meaning |
|---|---|
| `CONNECTING` | Request in flight. |
| `NO DATA YET` | Socket open, headers in, nothing has come down it. Promotes to `LIVE` on the first byte; gives up after 20s. |
| `LIVE` | Bytes arriving. `hb` shows time since the last byte, keep-alives included. |
| `NO HEARTBEAT` | 35s of silence on an established connection. Forced reconnect at 50s. |
| `DISCONNECTED` | Retrying, with the countdown shown. Click the indicator to retry now. |

Backoff runs ~0.35s, 0.7s, 1.5s, 3s, 6s, then 5–10s, with half jitter. The cap
is deliberately low: the usual 30–60s advice exists to protect a shared service
from a stampede of clients, and what it actually costs here is that many seconds
of blindness after a routine restart or deploy. There is also a shortcut — a
successful `/health` poll while the stream is down is proof the service is back,
and triggers an immediate reconnect rather than waiting out the timer.

**Gaps are closed, not assumed away.** The service assigns an SSE `id:` but does
not replay from `Last-Event-ID`, so a dropped connection is a real hole. Every
successful connect pulls `/recent` and merges by id; anything recovered that way
flashes amber and the footer says how many, sticky for a minute so the next
incoming event does not wipe the notice before you read it.

## Latency, and the clock it depends on

Two numbers per row, deliberately separate:

- **`P→I`** — `ts_ingested − ts_published`. How late the source was. Blank when
  the source supplied no publication timestamp, matching the service's own
  refusal to guess one, and blank rather than negative when a source's clock
  runs fast.
- **`I→UI`** — client render time − `ts_ingested`, frozen at first render. How
  late this screen is. Shown as `·` for rows that arrived via backfill, where
  the number would mean nothing.

Both are a server stamp minus a client stamp, so a wrong browser clock biases
every one of them in the same direction. `/health` reports the service's own
`now`; the client measures the offset against it, corrects for it, and says so
in the footer when the skew is over two seconds.

## US market time

`lib/clock.js` converts to `America/New_York` via `Intl`, so DST is handled
without a library. The NYSE holiday and early-close table is hand-maintained and
covers **2026–2027**. It is the one thing here that rots silently, so past the
end of the table the session badge degrades to a visible `SESSION ?` rather than
quietly calling a holiday a normal session. Extend it from the published NYSE
calendar; do not infer it.

## Deploying

The service binds `127.0.0.1:8787` and sends no CORS headers, so a browser will
refuse a cross-origin `/stream`. **Serve the static files from the same origin.**
That is also the simplest deployment, and it means no change to Phase 1.

```nginx
server {
    listen 443 ssl;
    server_name vestitor.example.com;
    # ... your TLS config, and your auth: the service has none by design ...

    root /var/www/vestitor;          # this directory
    location / { try_files $uri $uri/ =404; }

    location ~ ^/(stream|recent|health)$ {
        proxy_pass http://127.0.0.1:8787;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_buffering off;          # required: buffering breaks SSE
        proxy_cache off;
        chunked_transfer_encoding off;
        proxy_read_timeout 1h;        # must exceed the 15s keep-alive by a lot
    }
}
```

`proxy_buffering off` is not optional. With buffering on, nginx holds event
frames until its buffer fills and the stream arrives in useless bursts.

The other option is to add an `Access-Control-Allow-Origin` layer to the Rust
service and host the client anywhere. That is a Phase 1 change and it widens who
can read your feed, so same-origin is the recommendation.

Leave the endpoint field blank for same-origin. Setting it is for pointing a
local client at a remote service, and only works if something is sending CORS
headers.

## Developing

```
node web/mock-service.mjs --port 8788      # stand-in for Phase 1
node web/dev-proxy.mjs --upstream http://127.0.0.1:8788
```

Against the real service on a VPS, tunnel and point the proxy at the tunnel:

```
ssh -N -L 8787:127.0.0.1:8787 you@vps
node web/dev-proxy.mjs                     # defaults to 127.0.0.1:8787
```

The mock exists mostly to reproduce failures the real service will not produce
on demand:

| Flag | What it does |
|---|---|
| `--rate 900` | ms between synthetic events |
| `--drop 20` | kill every stream connection after N seconds |
| `--silent` | accept `/stream`, then send nothing at all — the "looks connected, is dead" case |
| `--dead asml-news,tsmc-news` | report those adapters as failing in `/health` |

## Stack

Vanilla ES modules, no framework, no build step, no dependencies. Total shipped
weight is five small modules and one stylesheet.

The justification: a reactive layer earns its keep when many views depend on
overlapping state. This screen has one append-at-top list, one strip and one
status bar. Keyed direct DOM handles that in less code than the runtime of
anything that would manage it, with no diffing between a byte arriving and a row
appearing — which is the number the `I→UI` column is measuring. If the filter
work later turns this into genuinely derived state across several views, that is
the point to reconsider, and a ~3kB signals library would be the move rather
than a framework.

## Not built yet

Stopping here, per the brief, so this can be seen against live data first.

- **Filters** by topic and ticker, persisted across reloads.
- **Browser push notifications** for alerted events, and the service worker that
  requires. The manifest is present but there is no service worker yet, so the
  page is not installable on Chrome desktop and there is no offline shell. When
  that lands, the worker caches the shell only — never event data.
