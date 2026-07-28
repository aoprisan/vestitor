//! The read-only HTTP surface: /stream, /recent, /health.

use crate::bus::{Bus, StreamMsg};
use crate::config::ConfigHandle;
use crate::health::HealthRegistry;
use crate::pipeline::Pipeline;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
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
        .route("/health", get(health))
        .route("/recent", get(recent))
        .route("/stream", get(stream))
        .with_state(state)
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
    let adapters = state.health.snapshot();
    let (p50, p95, samples) = state.health.overall_latency();
    let cfg = state.cfg.load();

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
        .filter(|a| a.last_success.is_none() || a.consecutive_failures > 0)
        .map(|a| a.id.as_str())
        .collect();

    axum::Json(json!({
        "status": if unhealthy.is_empty() && configured > 0 { "ok" } else { "degraded" },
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
            "note": "observed publication -> ingestion, from source-supplied timestamps only"
        },
        "events": {
            "recent_buffered": state.bus.buffered(),
            "dedup_index": state.pipeline.index_len().await,
        },
        "stream_subscribers": state.bus.subscriber_count(),
        "adapters": adapters,
    }))
}

async fn stream(
    State(state): State<AppState>,
) -> Sse<impl futures::Stream<Item = Result<SseEvent, Infallible>>> {
    let rx = state.bus.subscribe();

    let stream = BroadcastStream::new(rx).filter_map(|result| async move {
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
