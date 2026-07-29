# web/ — mock console (PWA)

A static, installable front end for the alert stream, deployed to GitHub Pages by
[`.github/workflows/pages.yml`](../.github/workflows/pages.yml).

**Every event it shows is synthetic.** Pages serves static files only, so there is
no vestitor process to poll: `mock.js` generates events in the browser from
[`mock/corpus.json`](mock/corpus.json). Headlines are invented and every URL uses
the reserved `.invalid` TLD, so nothing here can resolve or be mistaken for real
news. The service itself never manufactures an event — that property is not
weakened by this directory, which the service cannot read and does not serve.

```sh
just web          # http://localhost:8080/
just web-check    # the checks the workflow gates the deploy on
```

A server is required rather than opening `index.html` directly: ES modules and
the service worker both need an origin.

## Files

| | |
|---|---|
| `index.html` | app shell: three views (Stream, Health, About) |
| `app.css` | dark-first theme with a light scheme, no framework |
| `app.js` | rendering, filters, score-breakdown dialog, PWA plumbing |
| `mock.js` | stands in for `/stream`, `/recent` and `/health` |
| `mock/corpus.json` | sources, ticker/topic maps, scoring config, story corpus |
| `sw.js` | precaches the shell; cache-first, network-first for navigations |
| `manifest.webmanifest` | install metadata |
| `icons/` | generated — see `scripts/gen-icons.py`, not hand-edited |

No build step, no dependencies, no bundler. Paths are relative throughout because
the site is served from `/<repo>/`, not from the domain root.

## What tracks the Rust, and what does not

Reimplemented here to match the service, so the UI explains a score the same way
`/stream` would:

- the event schema, including `sources` and `score_parts`
- scoring (`src/score.rs`): five weighted components, the shipped weights, and
  `threshold = 0.62`
- ticker/topic matching (`src/enrich.rs`): word-boundary aware,
  punctuation-insensitive, unioned with the source's declared topics
- latency and percentiles (`src/health.rs`): nearest-rank, source-supplied
  timestamps only, no timestamp means excluded rather than zero
- stream semantics: `event` for a new story, `update` when one gains a source or a
  higher score; corroboration never lowers a score or retracts an alert

Not simulated: fetching, conditional GET, redirect resolution, URL
canonicalization, the three-tier dedup index (corroboration is scripted in the
corpus), hot config reload, backoff curves, JSONL persistence.

If the scoring weights or the matching rules change in `src/`, the mirrored copies
in `mock.js` need the same change — they are duplicated deliberately (no
WASM build, no shared runtime) and nothing enforces the correspondence.

## Regenerating the icons

```sh
python3 scripts/gen-icons.py             # stdlib only, writes web/icons/*.png
python3 scripts/gen-icons.py --check     # what the workflow runs
```

`--check` compares decoded pixels, not file bytes, so it does not fail merely
because the runner's zlib compresses differently.
