config := "config/vestitor.toml"

_default:
    @just --list

# Run the ingestion service and bundled live console.
run:
    @echo "http://localhost:8787/"
    cargo run --release -- --config {{config}} run

# Run in debug with verbose logging.
dev:
    @echo "http://localhost:8787/"
    RUST_LOG=vestitor=debug,warn cargo run -- --config {{config}} run

# Format, lint and test. This is the gate.
check: fmt-check
    cargo clippy --all-targets -- -D warnings
    cargo test

fmt:
    cargo fmt

fmt-check:
    cargo fmt --check

# Fetch every enabled source once and report what actually works.
# Exits non-zero if any enabled source is unreachable or unparseable.
probe:
    cargo run --release -- --config {{config}} probe

# Probe including feeds marked enabled = false.
probe-all:
    cargo run --release -- --config {{config}} probe --all

# Probe one source, including a disabled source, before enabling it.
probe-source source:
    cargo run --release -- --config {{config}} probe --source {{source}}

# Re-score persisted history under the current config and print the alert diff.
# Run after editing [scoring] to see the impact before trusting it live.
replay hours="24":
    cargo run --release -- --config {{config}} replay --hours {{hours}}

# Live event stream.
stream port="8787":
    curl -N localhost:{{port}}/stream

# Adapter health and observed latency percentiles.
health port="8787":
    curl -s localhost:{{port}}/health | python3 -m json.tool

recent n="20" port="8787":
    curl -s "localhost:{{port}}/recent?n={{n}}" | python3 -m json.tool

# Start the real service-backed console (alias kept for discoverability).
web: dev

# Validate the bundled static assets.
web-check:
    node scripts/verify-web.mjs
    python3 scripts/gen-icons.py --check
