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

# --- Phase 2: the web client (web/README.md) -------------------------------

# Serve the client against the running service. Same-origin, as in production.
web port="5173" upstream="http://127.0.0.1:8787":
    node web/dev-proxy.mjs --port {{port}} --upstream {{upstream}}

# Serve the client against the mock service, no Rust process needed.
web-mock port="5173":
    node web/mock-service.mjs --port 8788 & \
    node web/dev-proxy.mjs --port {{port}} --upstream http://127.0.0.1:8788

# Reproduce the failure the client exists to catch: a server that accepts the
# stream and then says nothing. Expect NO DATA YET, never LIVE.
web-silent port="5173":
    node web/mock-service.mjs --port 8788 --silent & \
    node web/dev-proxy.mjs --port {{port}} --upstream http://127.0.0.1:8788
