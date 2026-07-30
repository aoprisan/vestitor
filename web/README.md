# web/ — live console (PWA)

An installable front end for the real Vestitor alert stream. The Rust binary
embeds these files and serves them from the same origin as its HTTP API.

```sh
just run          # http://localhost:8787/
just web-check    # static asset and icon checks
```

Opening `index.html` directly or serving `web/` with a standalone static server
does not provide data. Run the Vestitor process so `/config`, `/recent`,
`/health`, and `/stream` are available.

## Files

| | |
|---|---|
| `index.html` | app shell: three views (Stream, Health, About) |
| `app.css` | dark-first theme with a light scheme, no framework |
| `app.js` | rendering, filters, native alerts, score-breakdown dialog, PWA plumbing |
| `live-service.js` | loads history/health/config and maintains the live SSE connection |
| `notifications.js` | testable browser permission and native notification delivery |
| `sw.js` | precaches the shell; cache-first, network-first for navigations |
| `manifest.webmanifest` | install metadata |
| `icons/` | generated — see `scripts/gen-icons.py`, not hand-edited |

There is no build step, dependency or bundler.

## Data flow

The browser:

- reads persisted, newest-first events from `/recent`
- reads the score threshold, weights and source metadata from `/config`
- refreshes `/health` every ten seconds
- subscribes to `/stream` and merges `event` and `update` messages by event id
- shows an opt-in native notification for every new live event marked `alerted`

All fetching, normalization, matching, deduplication, scoring and persistence
remain in Rust. JavaScript only renders the event schema it receives.

## Regenerating the icons

```sh
python3 scripts/gen-icons.py             # stdlib only, writes web/icons/*.png
python3 scripts/gen-icons.py --check     # what the workflow runs
```

`--check` compares decoded pixels, not file bytes, so it does not fail merely
because the runner's zlib compresses differently.
