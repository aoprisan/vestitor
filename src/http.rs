//! The read-only HTTP surface and the bundled alert console.

use crate::adapters::{SourceSpec, source_specs};
use crate::bus::{Bus, StreamMsg};
use crate::config::ConfigHandle;
use crate::health::HealthRegistry;
use crate::pipeline::Pipeline;
use axum::Router;
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{StatusCode, Uri, header};
use axum::response::Response;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::routing::get;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

/// The latency budget from the phase-1 brief. Reported alongside the measured
/// percentiles so /health answers "are we meeting it" directly.
const LATENCY_TARGET_SECS: f64 = 30.0;

#[derive(Clone)]
pub struct AppState {
    pub bus: Arc<Bus>,
    pub health: Arc<HealthRegistry>,
    pub cfg: ConfigHandle,
    pub pipeline: Arc<Pipeline>,
    pub started_at: DateTime<Utc>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/config", get(presentation_config))
        .route("/health", get(health))
        .route("/recent", get(recent))
        .route("/stream", get(stream))
        .fallback(web_asset)
        .with_state(state)
}

async fn presentation_config(State(state): State<AppState>) -> axum::Json<serde_json::Value> {
    let cfg = state.cfg.load();
    let sources: Vec<serde_json::Value> = source_specs(&cfg)
        .into_iter()
        .filter(SourceSpec::enabled)
        .map(|source| {
            let (kind, tier, poll_interval_secs) = source_details(&source, &cfg);
            json!({
                "id": source.id(),
                "kind": kind,
                "tier": tier,
                "poll_interval_secs": poll_interval_secs,
            })
        })
        .collect();

    axum::Json(json!({
        "threshold": cfg.scoring.threshold,
        "priority_topics": cfg.scoring.priority_topics,
        "max_alert_age_mins": cfg.scoring.max_alert_age_mins,
        "weights": cfg.scoring.weights,
        "read_through": {
            "max_hops": cfg.impacts.max_hops,
            "min_confidence": cfg.impacts.min_confidence,
            "relationships": cfg.impacts.relationships.len(),
        },
        "ignition": cfg.ignition,
        "claim_collision": cfg.claim_collision,
        "recent_capacity": cfg.ingest.recent_capacity,
        "sources": sources,
    }))
}

#[derive(Debug, Deserialize)]
pub struct RecentQuery {
    n: Option<usize>,
}

#[derive(Serialize)]
struct RecentResponse {
    count: usize,
    events: Vec<crate::event::Event>,
}

async fn recent(
    State(state): State<AppState>,
    Query(q): Query<RecentQuery>,
) -> Result<axum::Json<RecentResponse>, (StatusCode, String)> {
    let capacity = state.cfg.load().ingest.recent_capacity;
    let n = q.n.unwrap_or(100);
    if n == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "n must be greater than zero".to_string(),
        ));
    }
    // Served from the in-memory ring, which is capped at recent_capacity and
    // seeded from JSONL at startup. Beyond that, read the JSONL files directly.
    let events = state.bus.recent(n.min(capacity));
    Ok(axum::Json(RecentResponse {
        count: events.len(),
        events,
    }))
}

async fn health(State(state): State<AppState>) -> axum::Json<serde_json::Value> {
    let adapter_health = state.health.snapshot();
    let (p50, p95, samples) = state.health.overall_latency();
    let cfg = state.cfg.load();
    let specs = source_specs(&cfg);
    let adapters: Vec<serde_json::Value> = adapter_health
        .iter()
        .map(|adapter| {
            let mut value =
                serde_json::to_value(adapter).expect("AdapterHealth serialization cannot fail");
            if let Some(source) = specs
                .iter()
                .find(|source| source.id() == adapter.id.as_str())
            {
                let (kind, tier, poll_interval_secs) = source_details(source, &cfg);
                let object = value
                    .as_object_mut()
                    .expect("AdapterHealth serializes as an object");
                object.insert("kind".into(), json!(kind));
                object.insert("tier".into(), json!(tier));
                object.insert("poll_interval_secs".into(), json!(poll_interval_secs));
            }
            value
        })
        .collect();

    // Counted across every source kind, not just RSS feeds — otherwise this
    // silently under-reports whenever a non-feed adapter is configured.
    let configured = crate::adapters::source_specs(&cfg)
        .iter()
        .filter(|s| s.enabled())
        .count();
    // "Never succeeded" and "failing right now" are both degraded; a source that
    // has silently stopped delivering is the failure mode that matters here.
    let unhealthy: Vec<&str> = adapters
        .iter()
        .filter(|adapter| {
            adapter["last_success"].is_null()
                || adapter["consecutive_failures"].as_u64().unwrap_or_default() > 0
        })
        .filter_map(|adapter| adapter["id"].as_str())
        .collect();
    let latency_missed = p95.is_some_and(|value| value > LATENCY_TARGET_SECS);
    let status = if unhealthy.is_empty() && configured > 0 && !latency_missed {
        "ok"
    } else {
        "degraded"
    };
    let mut degraded_reasons = Vec::new();
    if !unhealthy.is_empty() {
        degraded_reasons.push("one or more sources are failing");
    }
    if latency_missed {
        degraded_reasons.push("publication-to-ingestion p95 exceeds the target");
    }

    axum::Json(json!({
        "status": status,
        "degraded_reasons": degraded_reasons,
        "now": Utc::now(),
        "started_at": state.started_at,
        "uptime_secs": Utc::now().signed_duration_since(state.started_at).num_seconds(),
        "adapters_configured": configured,
        "adapters_unhealthy": unhealthy,
        "latency": {
            "p50_secs": p50,
            "p95_secs": p95,
            "samples": samples,
            "target_secs": LATENCY_TARGET_SECS,
            "within_target": p95.map(|v| v <= LATENCY_TARGET_SECS),
            "note": "observed publication -> ingestion for fresh items only; stale startup backfill is excluded"
        },
        "events": {
            "recent_buffered": state.bus.buffered(),
            "dedup_index": state.pipeline.index_len().await,
        },
        "stream_subscribers": state.bus.subscriber_count(),
        "adapters": adapters,
    }))
}

fn source_details(source: &SourceSpec, cfg: &crate::config::Config) -> (&'static str, u8, u64) {
    match source {
        SourceSpec::Rss(feed) => (
            "rss",
            feed.tier,
            feed.poll_interval_secs
                .unwrap_or(cfg.ingest.default_poll_interval_secs)
                .max(1),
        ),
        SourceSpec::FilteredRss(feed) => (
            "filtered-rss",
            feed.tier,
            feed.poll_interval_secs
                .unwrap_or(cfg.ingest.default_poll_interval_secs)
                .max(1),
        ),
        SourceSpec::TruthSocial(account) => (
            "truth",
            account.tier,
            account
                .poll_interval_secs
                .unwrap_or(cfg.ingest.default_poll_interval_secs)
                .max(1),
        ),
    }
}

async fn stream(
    State(state): State<AppState>,
) -> Sse<impl futures::Stream<Item = Result<SseEvent, Infallible>>> {
    let rx = state.bus.subscribe();

    let updates = BroadcastStream::new(rx).filter_map(|result| async move {
        match result {
            Ok(msg) => sse_event(&msg).map(Ok),
            // A client too slow to keep up is dropped from the backlog rather
            // than allowed to stall the ingest path.
            Err(BroadcastStreamRecvError::Lagged(skipped)) => {
                tracing::warn!(skipped, "sse subscriber lagged");
                None
            }
        }
    });
    // Flush an SSE frame as soon as the subscription exists. Without this,
    // browsers may wait for the 15-second keep-alive before firing `open`,
    // leaving the console stuck on "connecting" despite a healthy subscriber.
    let ready = futures::stream::once(async {
        Ok::<_, Infallible>(SseEvent::default().comment("connected"))
    });
    let stream = ready.chain(updates);

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

fn sse_event(msg: &StreamMsg) -> Option<SseEvent> {
    match SseEvent::default()
        .id(msg.event.id.clone())
        .event(msg.kind)
        .json_data(msg)
    {
        Ok(event) => Some(event),
        Err(err) => {
            tracing::error!(error = %err, id = %msg.event.id, "failed to serialize event for sse");
            None
        }
    }
}

async fn web_asset(uri: Uri) -> Response {
    let asset = match uri.path() {
        "/" | "/index.html" => Some((
            include_bytes!("../web/index.html").as_slice(),
            "text/html; charset=utf-8",
        )),
        "/app.css" => Some((
            include_bytes!("../web/app.css").as_slice(),
            "text/css; charset=utf-8",
        )),
        "/app.js" => Some((
            include_bytes!("../web/app.js").as_slice(),
            "text/javascript; charset=utf-8",
        )),
        "/live-service.js" => Some((
            include_bytes!("../web/live-service.js").as_slice(),
            "text/javascript; charset=utf-8",
        )),
        "/notifications.js" => Some((
            include_bytes!("../web/notifications.js").as_slice(),
            "text/javascript; charset=utf-8",
        )),
        "/sw.js" => Some((
            include_bytes!("../web/sw.js").as_slice(),
            "text/javascript; charset=utf-8",
        )),
        "/manifest.webmanifest" => Some((
            include_bytes!("../web/manifest.webmanifest").as_slice(),
            "application/manifest+json",
        )),
        "/icons/favicon.svg" => Some((
            include_bytes!("../web/icons/favicon.svg").as_slice(),
            "image/svg+xml",
        )),
        "/icons/icon-192.png" => Some((
            include_bytes!("../web/icons/icon-192.png").as_slice(),
            "image/png",
        )),
        "/icons/icon-512.png" => Some((
            include_bytes!("../web/icons/icon-512.png").as_slice(),
            "image/png",
        )),
        "/icons/icon-maskable-512.png" => Some((
            include_bytes!("../web/icons/icon-maskable-512.png").as_slice(),
            "image/png",
        )),
        "/icons/apple-touch-icon.png" => Some((
            include_bytes!("../web/icons/apple-touch-icon.png").as_slice(),
            "image/png",
        )),
        _ => None,
    };

    match asset {
        Some((bytes, content_type)) => Response::builder()
            .header(header::CONTENT_TYPE, content_type)
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::from(bytes))
            .expect("static asset response is valid"),
        None => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from("not found"))
            .expect("not-found response is valid"),
    }
}
