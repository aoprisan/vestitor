//! Cross-story narrative acceleration for a ticker.
//!
//! Dedup answers "is this the same story?". Ignition answers the different,
//! trader-facing question: "are several distinct stories becoming a market
//! narrative?" It is deliberately deterministic. Every signal carries the
//! evidence that produced it, including time decay and whether the exposure
//! was direct or inferred through the economic impact graph.

use crate::config::IgnitionConfig;
use crate::event::Event;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IgnitionState {
    Building,
    Active,
    Surging,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IgnitionEvidence {
    pub event_id: String,
    pub title: String,
    pub source: String,
    pub canonical_url: String,
    pub ts_ingested: DateTime<Utc>,
    pub score: f64,
    /// `direct` when the story names the ticker, `read_through` when it reaches
    /// the ticker through the configured economic impact graph.
    pub exposure: String,
    pub exposure_confidence: f64,
    /// Contribution after score quality, exposure confidence and time decay.
    pub weight: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IgnitionSignal {
    pub ticker: String,
    pub state: IgnitionState,
    pub intensity: f64,
    pub distinct_events: usize,
    pub distinct_sources: usize,
    pub window_mins: i64,
    pub catalysts: Vec<String>,
    pub evidence: Vec<IgnitionEvidence>,
}

#[derive(Clone, Copy)]
struct Exposure {
    confidence: f64,
    direct: bool,
}

/// Detect ticker-level acceleration in `candidate` plus earlier distinct
/// events. Signals with only one event are noise and are omitted entirely.
pub fn detect(
    candidate: &Event,
    history: &[Event],
    now: DateTime<Utc>,
    cfg: &IgnitionConfig,
) -> Vec<IgnitionSignal> {
    if !cfg.enabled {
        return Vec::new();
    }

    let candidate_exposures = exposures(candidate, cfg);
    let cutoff = now - chrono::Duration::minutes(cfg.window_mins.max(1));
    let mut signals = Vec::new();

    for ticker in candidate_exposures.keys() {
        let mut cohort: Vec<(&Event, Exposure)> = history
            .iter()
            .filter(|event| event.id != candidate.id && event.ts_ingested >= cutoff)
            .filter_map(|event| {
                exposures(event, cfg)
                    .get(ticker)
                    .copied()
                    .map(|x| (event, x))
            })
            .collect();
        cohort.push((candidate, candidate_exposures[ticker]));

        if cohort.len() < 2 {
            continue;
        }
        cohort.sort_by_key(|(event, _)| event.ts_ingested);

        let mut sources = BTreeSet::new();
        let mut catalysts = BTreeSet::new();
        let mut evidence = Vec::with_capacity(cohort.len());
        let mut mass = 0.0;

        for (event, exposure) in cohort {
            let visible_sources: Vec<&str> = event
                .sources
                .iter()
                .filter(|source| source.ts_ingested <= now)
                .map(|source| source.source.as_str())
                .collect();
            if visible_sources.is_empty() {
                sources.insert(event.source.clone());
            } else {
                sources.extend(visible_sources.into_iter().map(str::to_string));
            }
            catalysts.extend(event.catalysts.iter().cloned());

            let age_mins = now
                .signed_duration_since(event.ts_ingested)
                .num_seconds()
                .max(0) as f64
                / 60.0;
            let decay = 0.5f64.powf(age_mins / cfg.half_life_mins.max(0.1));
            // Even a modest headline carries evidence, while a high score can
            // add at most 45%. This prevents the feature from merely restating
            // the single-event score.
            let quality = 0.55 + 0.45 * event.score.clamp(0.0, 1.0);
            let weight = quality * exposure.confidence * decay;
            mass += weight;

            evidence.push(IgnitionEvidence {
                event_id: event.id.clone(),
                title: event.title.clone(),
                source: event.source.clone(),
                canonical_url: event.canonical_url.clone(),
                ts_ingested: event.ts_ingested,
                score: event.score,
                exposure: if exposure.direct {
                    "direct"
                } else {
                    "read_through"
                }
                .into(),
                exposure_confidence: round4(exposure.confidence),
                weight: round4(weight),
            });
        }

        let intensity = (mass / cfg.min_events.max(1) as f64).clamp(0.0, 1.0);
        let enough_breadth = evidence.len() >= cfg.min_events && sources.len() >= cfg.min_sources;
        let state = if enough_breadth && intensity >= cfg.alert_intensity {
            IgnitionState::Surging
        } else if enough_breadth {
            IgnitionState::Active
        } else {
            IgnitionState::Building
        };

        // Keep the newest, most actionable evidence in the payload and UI.
        evidence.sort_by_key(|item| std::cmp::Reverse(item.ts_ingested));
        evidence.truncate(cfg.max_evidence);
        signals.push(IgnitionSignal {
            ticker: ticker.clone(),
            state,
            intensity: round4(intensity),
            distinct_events: evidence_count(history, candidate, ticker, cutoff, cfg),
            distinct_sources: sources.len(),
            window_mins: cfg.window_mins,
            catalysts: catalysts.into_iter().collect(),
            evidence,
        });
    }

    signals.sort_by(|a, b| {
        b.intensity
            .total_cmp(&a.intensity)
            .then(a.ticker.cmp(&b.ticker))
    });
    signals.truncate(cfg.max_signals);
    signals
}

pub fn should_alert(signals: &[IgnitionSignal]) -> bool {
    signals
        .iter()
        .any(|signal| signal.state == IgnitionState::Surging)
}

fn exposures(event: &Event, cfg: &IgnitionConfig) -> BTreeMap<String, Exposure> {
    let mut result = BTreeMap::new();
    for ticker in &event.tickers {
        result.insert(
            ticker.clone(),
            Exposure {
                confidence: 1.0,
                direct: true,
            },
        );
    }
    if cfg.include_read_through {
        for impact in &event.read_through {
            result.entry(impact.ticker.clone()).or_insert(Exposure {
                confidence: (impact.confidence * cfg.inferred_weight).clamp(0.0, 1.0),
                direct: false,
            });
        }
    }
    result
}

fn evidence_count(
    history: &[Event],
    candidate: &Event,
    ticker: &str,
    cutoff: DateTime<Utc>,
    cfg: &IgnitionConfig,
) -> usize {
    history
        .iter()
        .filter(|event| {
            event.id != candidate.id
                && event.ts_ingested >= cutoff
                && exposures(event, cfg).contains_key(ticker)
        })
        .count()
        + 1
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{Event, SourceRef};
    use std::collections::BTreeMap;

    fn cfg() -> IgnitionConfig {
        IgnitionConfig {
            enabled: true,
            window_mins: 45,
            half_life_mins: 45.0,
            min_events: 3,
            min_sources: 2,
            alert_intensity: 0.65,
            max_evidence: 5,
            max_signals: 3,
            include_read_through: true,
            inferred_weight: 0.65,
        }
    }

    fn event(id: &str, source: &str, minutes_ago: i64, score: f64) -> Event {
        let now = Utc::now();
        Event {
            id: id.into(),
            ts_published: Some(now - chrono::Duration::minutes(minutes_ago)),
            ts_ingested: now - chrono::Duration::minutes(minutes_ago),
            source: source.into(),
            title: format!("NVDA development {id}"),
            canonical_url: format!("https://example.com/{id}"),
            raw_text: String::new(),
            topics: vec!["semis".into()],
            tickers: vec!["NVDA".into()],
            score,
            alerted: false,
            sources: vec![SourceRef {
                source: source.into(),
                url: format!("https://example.com/{id}"),
                ts_published: None,
                ts_ingested: now - chrono::Duration::minutes(minutes_ago),
            }],
            score_parts: BTreeMap::new(),
            catalysts: vec![],
            read_through: vec![],
            market_session: None,
            ignition: vec![],
            claim_collisions: vec![],
        }
    }

    #[test]
    fn three_fresh_distinct_stories_across_sources_surge() {
        let now = Utc::now();
        let history = vec![event("a", "wire-a", 8, 0.45), event("b", "wire-a", 4, 0.50)];
        let candidate = event("c", "wire-b", 0, 0.40);
        let signals = detect(&candidate, &history, now, &cfg());

        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].ticker, "NVDA");
        assert_eq!(signals[0].distinct_events, 3);
        assert_eq!(signals[0].distinct_sources, 2);
        assert_eq!(signals[0].state, IgnitionState::Surging);
        assert!(should_alert(&signals));
    }

    #[test]
    fn one_source_cannot_manufacture_a_surge() {
        let history = vec![event("a", "wire-a", 2, 0.9), event("b", "wire-a", 1, 0.9)];
        let candidate = event("c", "wire-a", 0, 0.9);
        let signals = detect(&candidate, &history, Utc::now(), &cfg());
        assert_eq!(signals[0].state, IgnitionState::Building);
        assert!(!should_alert(&signals));
    }

    #[test]
    fn replay_does_not_count_corroboration_that_arrived_later() {
        let now = Utc::now();
        let mut first = event("a", "wire-a", 2, 0.9);
        first.sources.push(SourceRef {
            source: "wire-b".into(),
            url: "https://example.com/a-pickup".into(),
            ts_published: None,
            ts_ingested: now + chrono::Duration::minutes(10),
        });
        let history = vec![first, event("b", "wire-a", 1, 0.9)];
        let candidate = event("c", "wire-a", 0, 0.9);
        let signals = detect(&candidate, &history, now, &cfg());
        assert_eq!(signals[0].distinct_sources, 1);
        assert_eq!(signals[0].state, IgnitionState::Building);
    }

    #[test]
    fn stale_evidence_falls_out_of_the_window() {
        let history = vec![event("a", "wire-a", 60, 0.9), event("b", "wire-b", 50, 0.9)];
        let candidate = event("c", "wire-c", 0, 0.9);
        assert!(detect(&candidate, &history, Utc::now(), &cfg()).is_empty());
    }
}
