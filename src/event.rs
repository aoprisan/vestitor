//! The normalized event that every adapter produces and every consumer sees.

use crate::claim_collision::ClaimCollision;
use crate::ignition::IgnitionSignal;
use crate::impact::ReadThrough;
use crate::session::MarketSession;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// One source's view of a story. A deduped event carries one of these per wire
/// that reported it, so "the same story from three wires" stays one event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceRef {
    pub source: String,
    pub url: String,
    pub ts_published: Option<DateTime<Utc>>,
    pub ts_ingested: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub id: String,
    pub ts_published: Option<DateTime<Utc>>,
    pub ts_ingested: DateTime<Utc>,
    pub source: String,
    pub title: String,
    pub canonical_url: String,
    pub raw_text: String,
    pub topics: Vec<String>,
    pub tickers: Vec<String>,
    pub score: f64,
    pub alerted: bool,

    // --- additive fields beyond the phase-1 spec (see README "Schema notes") ---
    /// Every source that reported this story, including the first.
    #[serde(default)]
    pub sources: Vec<SourceRef>,
    /// Per-component scoring breakdown, so a score is always explainable.
    #[serde(default)]
    pub score_parts: BTreeMap<String, f64>,
    /// Detected catalyst classes, strongest first (see `catalyst`). Empty when
    /// the headline describes no recognized market-moving event type.
    #[serde(default)]
    pub catalysts: Vec<String>,
    /// Economically linked tickers inferred from the catalyst-gated impact
    /// graph. Kept separate from direct `tickers` and never used for scoring.
    #[serde(default)]
    pub read_through: Vec<ReadThrough>,
    /// U.S. equity session the story broke in (from `ts_published`, falling
    /// back to ingestion time). `None` only on events persisted before this
    /// field existed.
    #[serde(default)]
    pub market_session: Option<MarketSession>,
    /// Cross-story ticker acceleration, with exact evidence and decay weights.
    #[serde(default)]
    pub ignition: Vec<IgnitionSignal>,
    /// Opposing directional claims about the same ticker and event axis.
    #[serde(default)]
    pub claim_collisions: Vec<ClaimCollision>,
}

impl Event {
    /// Observed publication -> ingestion latency. `None` when the source gave us
    /// no publication timestamp (we refuse to guess one).
    pub fn latency_secs(&self) -> Option<f64> {
        let published = self.ts_published?;
        let delta = self.ts_ingested.signed_duration_since(published);
        let secs = delta.num_milliseconds() as f64 / 1000.0;
        // Clock skew at the source can produce a future timestamp; a negative
        // latency is not a measurement, so drop it rather than report a lie.
        if secs < 0.0 { None } else { Some(secs) }
    }

    /// Latest observation represented by this snapshot. `ts_ingested` is the
    /// story's first-seen time and intentionally stays stable across merges;
    /// revisions need this separate clock for storage and chronological replay.
    pub fn last_observed_at(&self) -> DateTime<Utc> {
        self.sources
            .iter()
            .map(|source| source.ts_ingested)
            .max()
            .unwrap_or(self.ts_ingested)
    }
}

/// What an adapter hands to the pipeline. Deliberately dumb: no scoring,
/// enrichment metadata, or canonicalization. Adapter 2 consults topic keywords
/// only to decide whether a broad-feed item is admitted; the pipeline still
/// performs the actual topic tagging for every item.
#[derive(Debug, Clone)]
pub struct RawItem {
    pub title: String,
    pub url: String,
    pub raw_text: String,
    pub ts_published: Option<DateTime<Utc>>,
}

/// Stable event id: hash of the canonical URL plus the normalized title.
///
/// Both halves matter. URL alone collides when a newsroom reuses a landing page;
/// title alone collides across unrelated sources with generic headlines.
pub fn event_id(canonical_url: &str, normalized_title: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(canonical_url.as_bytes());
    hasher.update(b"\n");
    hasher.update(normalized_title.as_bytes());
    hex::encode(&hasher.finalize()[..16])
}
