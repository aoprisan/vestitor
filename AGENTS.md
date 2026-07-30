# Repository Guidelines

## Project Structure & Module Organization

The Rust 2024 service lives in `src/`. `main.rs` defines the CLI, `lib.rs` exposes shared modules, `adapters/` contains source-specific ingestion, and modules such as `pipeline.rs`, `dedup.rs`, `score.rs`, and `http.rs` own distinct processing stages. Cross-cutting integration tests are in `tests/`; keep small unit tests beside their implementation.

Runtime settings and matching data live in `config/*.toml`. The dependency-free mock PWA is under `web/`, with generated icons in `web/icons/` and synthetic fixtures in `web/mock/`. Maintenance scripts live in `scripts/`. Runtime JSONL output belongs in `data/` and should not be committed.

## Build, Test, and Development Commands

- `just dev`: run the service in debug mode with verbose project logging.
- `just run`: build and run the optimized service using `config/vestitor.toml`.
- `just probe`: fetch each enabled source once and report connectivity or parse failures.
- `just check`: run the required Rust gate: formatting, Clippy with warnings denied, and all tests.
- `cargo test --test ingestion`: run one integration-test target while iterating.
- `just web`: serve the mock PWA at `http://localhost:8080/`.
- `just web-check`: validate static assets and verify generated icons.

## Coding Style & Naming Conventions

Use standard `rustfmt` formatting (four-space indentation) and keep Clippy clean. Use `snake_case` for modules, functions, and test names; `UpperCamelCase` for types and traits; and `SCREAMING_SNAKE_CASE` for constants. Keep adapters limited to fetching and parsing; normalization, enrichment, deduplication, scoring, persistence, and publication belong in the shared pipeline.

Do not hand-edit files in `web/icons/`; regenerate them with `python3 scripts/gen-icons.py`. When scoring or matching behavior changes in `src/`, update its deliberate mirror in `web/mock.js`.

## Testing Guidelines

Tests use Rust’s built-in test harness, Tokio async tests, and local Axum HTTP servers. Name tests for observable behavior, for example `a_restart_does_not_spam_previously_seen_events`. Add regression coverage for pipeline, adapter, scoring, or restart changes. Run `just check` before every PR; run `just web-check` when touching `web/` or icon generation.

## Commit & Pull Request Guidelines

Follow the concise, imperative history style, optionally scoped (`pages: verify ...`, `Adapter 3: ...`). Keep commits focused. PRs should explain behavior and configuration changes, list verification commands, link relevant issues, and include screenshots for visible PWA changes. Never commit credentials or API tokens; configure secrets through the deployment environment.
