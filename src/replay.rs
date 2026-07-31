//! `vestitor replay` — re-score persisted history under the *current* config
//! and report what would have changed.
//!
//! Tuning weights, the threshold, priority topics, or the catalyst list is
//! otherwise a leap of faith: an operator edits a number and finds out next
//! week whether alerts got better or worse. Replay closes that loop offline.
//! It reads the JSONL the service already writes, re-runs enrichment and
//! scoring exactly as the pipeline would, and evaluates the alert policy *as
//! of each event's original ingestion time* — so freshness is judged the way
//! it was judged live, not against the wall clock of the replay run.
//!
//! Read-only: no store writes, no SSE publishes, no adapter polls.

use crate::config::Config;
use crate::enrich::{match_haystack, match_keys, match_tickers};
use crate::event::Event;
use crate::pipeline::{corroborating_sources, first_ingest_time, merged_catalysts};
use crate::score::{ScoreInput, score, should_alert};
use crate::store::Store;
use anyhow::Result;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

/// One event's recorded outcome next to its outcome under the current config.
#[derive(Debug, Clone)]
pub struct Delta {
    pub title: String,
    pub source: String,
    pub tickers: Vec<String>,
    pub catalysts: Vec<String>,
    pub recorded_score: f64,
    pub replayed_score: f64,
    pub recorded_alert: bool,
    pub replayed_alert: bool,
}

impl Delta {
    pub fn score_delta(&self) -> f64 {
        self.replayed_score - self.recorded_score
    }
}

#[derive(Debug, Default)]
pub struct Report {
    pub total: usize,
    pub recorded_alerts: usize,
    pub replayed_alerts: usize,
    pub newly_alerting: Vec<Delta>,
    pub no_longer_alerting: Vec<Delta>,
    pub movers: Vec<Delta>,
    pub catalyst_counts: BTreeMap<String, usize>,
}

/// Re-evaluate one persisted event under `cfg`, as of its ingestion time.
fn replay_event(event: &Event, cfg: &Config) -> Delta {
    let parts = [event.title.as_str(), event.raw_text.as_str()];
    let haystack = match_haystack(&parts);
    let tickers = match_tickers(&parts, &cfg.tickers);

    let mut topics: BTreeSet<String> = match_keys(&haystack, &cfg.topics).into_iter().collect();
    for source in &event.sources {
        if let Some(meta) = cfg.source_meta(&source.source) {
            topics.extend(meta.topics);
        }
    }
    if event.sources.is_empty()
        && let Some(meta) = cfg.source_meta(&event.source)
    {
        topics.extend(meta.topics);
    }
    let topics: Vec<String> = topics.into_iter().collect();

    let hits = merged_catalysts(&[(&event.title, &event.raw_text)]);
    let catalysts: Vec<String> = hits.iter().map(|hit| hit.class.to_string()).collect();
    let first_ingest = first_ingest_time(event, event.ts_ingested);

    let tier = cfg
        .source_meta(&event.source)
        .map(|meta| meta.tier)
        .unwrap_or(3);

    // `now` is the moment the pipeline saw the story — recency and freshness
    // are replayed as they were, so the only variable is the config.
    let scored = score(
        &ScoreInput {
            tier,
            topics: &topics,
            tickers: &tickers,
            title: &event.title,
            raw_text: &event.raw_text,
            ts_published: event.ts_published,
            now: event.ts_ingested,
            catalyst_severity: crate::catalyst::max_severity(&hits),
            corroborating_sources: corroborating_sources(
                event,
                first_ingest,
                cfg.scoring.corroboration_window_mins,
            ),
        },
        &cfg.scoring,
    );
    let alert = should_alert(
        scored.score,
        &topics,
        &catalysts,
        event.ts_published,
        event.ts_ingested,
        &cfg.scoring,
    );

    Delta {
        title: event.title.clone(),
        source: event.source.clone(),
        tickers,
        catalysts,
        recorded_score: event.score,
        replayed_score: scored.score,
        recorded_alert: event.alerted,
        replayed_alert: alert,
    }
}

/// Pure analysis over a set of persisted events. Separated from IO so the
/// diffing logic is testable without a data directory.
pub fn analyze(events: &[Event], cfg: &Config) -> Report {
    let mut report = Report::default();
    let mut movers: Vec<Delta> = Vec::new();

    for event in events {
        let delta = replay_event(event, cfg);
        report.total += 1;
        if delta.recorded_alert {
            report.recorded_alerts += 1;
        }
        if delta.replayed_alert {
            report.replayed_alerts += 1;
        }
        for class in &delta.catalysts {
            *report.catalyst_counts.entry(class.clone()).or_insert(0) += 1;
        }
        match (delta.recorded_alert, delta.replayed_alert) {
            (false, true) => report.newly_alerting.push(delta.clone()),
            (true, false) => report.no_longer_alerting.push(delta.clone()),
            _ => {}
        }
        if delta.score_delta().abs() >= 0.05 {
            movers.push(delta);
        }
    }

    movers.sort_by(|a, b| {
        b.score_delta()
            .abs()
            .partial_cmp(&a.score_delta().abs())
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    report.movers = movers;
    report
        .newly_alerting
        .sort_by(|a, b| b.replayed_score.total_cmp(&a.replayed_score));
    report
        .no_longer_alerting
        .sort_by(|a, b| b.recorded_score.total_cmp(&a.recorded_score));
    report
}

fn print_section(label: &str, deltas: &[Delta], limit: usize) {
    if deltas.is_empty() {
        return;
    }
    println!("\n{label} ({}):", deltas.len());
    for delta in deltas.iter().take(limit) {
        let tags: Vec<&str> = delta
            .catalysts
            .iter()
            .map(String::as_str)
            .chain(delta.tickers.iter().map(String::as_str))
            .collect();
        let tags = if tags.is_empty() {
            String::new()
        } else {
            format!("[{}] ", tags.join(" "))
        };
        println!(
            "  {:>5.2} <- {:>5.2}  {}{}  ({})",
            delta.replayed_score,
            delta.recorded_score,
            tags,
            truncate(&delta.title, 80),
            delta.source
        );
    }
    if deltas.len() > limit {
        println!("  ... and {} more", deltas.len() - limit);
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let cut: String = s.chars().take(max.saturating_sub(1)).collect();
        format!("{cut}…")
    }
}

/// Load persisted events and print the replay report.
pub fn run(cfg: &Config, hours: i64, limit: usize) -> Result<()> {
    let store = Store::new(&cfg.service.data_dir)?;
    let events = store.load_since(hours)?;
    if events.is_empty() {
        println!(
            "no persisted events in the last {hours}h under {} — run the service first",
            cfg.service.data_dir.display()
        );
        return Ok(());
    }

    let report = analyze(&events, cfg);

    println!(
        "replayed {} events from the last {hours}h against the current config",
        report.total
    );
    println!(
        "alerts: {} recorded -> {} under current config ({} newly alerting, {} no longer alerting)",
        report.recorded_alerts,
        report.replayed_alerts,
        report.newly_alerting.len(),
        report.no_longer_alerting.len()
    );
    if !report.catalyst_counts.is_empty() {
        let counts: Vec<String> = report
            .catalyst_counts
            .iter()
            .map(|(class, n)| format!("{class}:{n}"))
            .collect();
        println!("catalysts detected: {}", counts.join("  "));
    }

    print_section("NEWLY ALERTING", &report.newly_alerting, limit);
    print_section("NO LONGER ALERTING", &report.no_longer_alerting, limit);
    print_section("LARGEST SCORE MOVES (>= 0.05)", &report.movers, limit);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::*;
    use chrono::{Duration, Utc};
    use std::collections::BTreeMap;

    fn cfg(threshold: f64) -> Config {
        Config {
            service: ServiceConfig {
                bind: "127.0.0.1:0".into(),
                data_dir: ".".into(),
                config_reload_secs: 5,
            },
            ingest: IngestConfig {
                default_poll_interval_secs: 30,
                http_timeout_secs: 15,
                user_agent: "test".into(),
                backfill_hours: 12,
                resolve_redirects: false,
                redirect_timeout_secs: 4,
                recent_capacity: 100,
                reconcile_secs: 10,
            },
            dedup: DedupConfig {
                window_hours: 24,
                title_similarity: 0.9,
                token_jaccard: 0.75,
                max_time_delta_mins: 360,
            },
            scoring: ScoringConfig {
                threshold,
                weights: ScoringWeights {
                    source_tier: 0.3,
                    topic_match: 0.2,
                    ticker_match: 0.25,
                    hard_numbers: 0.1,
                    recency: 0.15,
                    catalyst: 0.15,
                    corroboration: 0.10,
                },
                recency_halflife_mins: 45.0,
                priority_topics: vec![],
                priority_catalysts: vec![],
                max_alert_age_mins: 15,
                corroboration_window_mins: 30,
            },
            backoff: BackoffConfig {
                base_secs: 5,
                max_secs: 600,
            },
            feeds: vec![],
            filtered_feeds: vec![],
            truthsocial: vec![],
            tickers: BTreeMap::from([("NVDA".to_string(), vec!["nvidia".to_string()])]),
            topics: BTreeMap::from([("semis".to_string(), vec!["chip".to_string()])]),
            impacts: Default::default(),
        }
    }

    fn event(title: &str, score: f64, alerted: bool) -> Event {
        let now = Utc::now();
        Event {
            id: "e1".into(),
            ts_published: Some(now - Duration::minutes(1)),
            ts_ingested: now,
            source: "test-src".into(),
            title: title.to_string(),
            canonical_url: "https://example.com/a".into(),
            raw_text: String::new(),
            topics: vec![],
            tickers: vec![],
            score,
            alerted,
            sources: vec![],
            score_parts: BTreeMap::new(),
            catalysts: vec![],
            read_through: vec![],
            market_session: None,
        }
    }

    #[test]
    fn a_lowered_threshold_reports_newly_alerting_events() {
        // Recorded as a non-alert; under a permissive threshold it flips.
        let events = vec![event("Nvidia chip guidance cut by half", 0.55, false)];
        let strict = analyze(&events, &cfg(0.99));
        assert!(strict.newly_alerting.is_empty());

        let loose = analyze(&events, &cfg(0.10));
        assert_eq!(loose.newly_alerting.len(), 1);
        assert_eq!(loose.replayed_alerts, 1);
        assert_eq!(loose.recorded_alerts, 0);
    }

    #[test]
    fn a_raised_threshold_reports_no_longer_alerting_events() {
        let events = vec![event("Nvidia chip guidance cut by half", 0.80, true)];
        let report = analyze(&events, &cfg(0.99));
        assert_eq!(report.no_longer_alerting.len(), 1);
        assert_eq!(report.recorded_alerts, 1);
        assert_eq!(report.replayed_alerts, 0);
    }

    #[test]
    fn replay_detects_catalysts_on_historical_events() {
        // An event persisted before catalyst detection existed gains its
        // classification on replay.
        let events = vec![event("Nvidia cuts guidance for the quarter", 0.5, false)];
        let report = analyze(&events, &cfg(0.62));
        assert_eq!(report.catalyst_counts.get("guidance"), Some(&1));
    }

    #[test]
    fn freshness_is_judged_at_ingestion_time_not_replay_time() {
        // Published one minute before ingestion, replayed ten days later:
        // still eligible to alert, because the policy runs on the historical
        // clock, not the replay wall clock.
        let mut old = event(
            "Nvidia cuts guidance on chip glut, revenue down 40%",
            0.2,
            false,
        );
        old.ts_published = Some(Utc::now() - Duration::days(10) - Duration::minutes(1));
        old.ts_ingested = Utc::now() - Duration::days(10);
        let report = analyze(&[old], &cfg(0.10));
        assert_eq!(report.replayed_alerts, 1);
    }
}
