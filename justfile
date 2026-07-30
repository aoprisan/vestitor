config := "config/vestitor.toml"

_default:
    @just --list

# Run the ingestion service.
run:
    cargo run --release -- --config {{config}} run

# Run in debug with verbose logging.
dev:
    RUST_LOG=vestitor=debug,warn cargo run -- --config {{config}} run

# Format, lint and test. This is the gate.
check: fmt-check
    cargo clippy --all-targets -- -D warnings
    cargo test

fmt:
    cargo fmt

fmt-check:
    cargo fmt --check

# Fetch every enabled feed once and report what actually works.
# Exits non-zero if any enabled feed is unreachable or unparseable.
probe:
    cargo run --release -- --config {{config}} probe

# Probe including feeds marked enabled = false.
probe-all:
    cargo run --release -- --config {{config}} probe --all

# Live event stream.
stream port="8787":
    curl -N localhost:{{port}}/stream

# Adapter health and observed latency percentiles.
health port="8787":
    curl -s localhost:{{port}}/health | python3 -m json.tool

recent n="20" port="8787":
    curl -s "localhost:{{port}}/recent?n={{n}}" | python3 -m json.tool

# --- mock PWA console (web/, deployed to GitHub Pages) ----------------------

# Serve the mock console locally. Needs a server, not file://, for the service
# worker and ES modules.
web port="8080":
    @echo "http://localhost:{{port}}/"
    python3 -m http.server {{port}} --directory web

# The checks the pages workflow runs before deploying.
web-check:
    node scripts/verify-web.mjs
    python3 scripts/gen-icons.py --check
