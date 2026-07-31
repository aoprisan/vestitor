//! Rule-based scoring. Every component is a 0.0..=1.0 number derived from the
//! event by readable rules, combined as a weighted mean. The per-component
//! values ride along on the event in `score_parts` so any score can be explained
//! after the fact without re-running anything.

use crate::config::ScoringConfig;
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;

/// Words that signal a concrete, tradeable number rather than commentary.
const NUMBER_WORDS: &[&str] = &[
    "billion",
    "million",
    "trillion",
    "percent",
    "basis points",
    "eps",
    "guidance",
    "revenue",
    "profit",
    "loss",
    "margin",
    "dividend",
    "buyback",
    "forecast",
    "outlook",
    "quarter",
];

pub struct ScoreInput<'a> {
    pub tier: u8,
    pub topics: &'a [String],
    pub tickers: &'a [String],
    pub title: &'a str,
    pub raw_text: &'a str,
    pub ts_published: Option<DateTime<Utc>>,
    pub now: DateTime<Utc>,
    /// Strongest detected catalyst severity (`catalyst::max_severity`), 0.0
    /// when the headline matches no recognized event class.
    pub catalyst_severity: f64,
    /// Distinct sources that reported this story within the corroboration
    /// window. 1 for a single-source story.
    pub corroborating_sources: usize,
}

pub struct Scored {
    pub score: f64,
    pub parts: BTreeMap<String, f64>,
}

/// Alert policy is deliberately separate from score calibration. Priority topics
/// such as Hormuz must wake the trader even when a broad-news headline has no
/// mapped single-name ticker, while stale backfill must never wake anyone.
/// Priority catalyst classes work the same way: a fresh trading halt alerts
/// regardless of what the numeric score worked out to.
pub fn should_alert(
    score: f64,
    topics: &[String],
    catalysts: &[String],
    ts_published: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    cfg: &ScoringConfig,
) -> bool {
    if !fresh_for_alert(ts_published, now, cfg) {
        return false;
    }

    score >= cfg.threshold
        || topics
            .iter()
            .any(|topic| cfg.priority_topics.contains(topic))
        || catalysts
            .iter()
            .any(|class| cfg.priority_catalysts.contains(class))
}

/// Shared freshness gate for every alert path, including sequence-level
/// ignition. Historical backfill may be informative but must never wake the
/// trader merely because it completes an old narrative.
pub fn fresh_for_alert(
    ts_published: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    cfg: &ScoringConfig,
) -> bool {
    ts_published.is_none_or(|published| {
        let age_secs = now.signed_duration_since(published).num_seconds();
        age_secs <= cfg.max_alert_age_mins.saturating_mul(60)
    })
}

/// Primary sources move markets; aggregators repeat them minutes later.
fn tier_component(tier: u8) -> f64 {
    match tier {
        1 => 1.0,
        2 => 0.65,
        3 => 0.35,
        _ => 0.2,
    }
}

fn topic_component(topics: &[String]) -> f64 {
    match topics.len() {
        0 => 0.0,
        1 => 0.7,
        _ => 1.0,
    }
}

/// One mapped ticker is already most of the signal; a second adds a little.
fn ticker_component(tickers: &[String]) -> f64 {
    match tickers.len() {
        0 => 0.0,
        1 => 0.8,
        _ => 1.0,
    }
}

/// Detects hard numbers: currency, percentages, magnitude words, and bare
/// numeric tokens. Deliberately cheap — a scan, not a regex engine.
fn hard_numbers_component(title: &str, raw_text: &str) -> f64 {
    let combined = format!("{title} {raw_text}");
    let lower = combined.to_lowercase();

    let symbols = lower
        .chars()
        .filter(|c| matches!(c, '%' | '$' | '€' | '£'))
        .count();
    let words = NUMBER_WORDS.iter().filter(|w| lower.contains(**w)).count();
    let digit_tokens = lower
        .split_whitespace()
        .filter(|t| t.chars().any(|c| c.is_ascii_digit()))
        .count();

    // The title is where a number matters most — a figure in the headline is a
    // stronger signal than the same figure buried in body text.
    let title_has_digit = title.chars().any(|c| c.is_ascii_digit());

    let mut score: f64 = 0.0;
    if symbols > 0 {
        score += 0.35;
    }
    if words > 0 {
        score += 0.25;
    }
    if digit_tokens > 0 {
        score += 0.15;
    }
    if title_has_digit {
        score += 0.25;
    }
    score.min(1.0)
}

/// The catalyst severity is already 0.0..=1.0; clamp defends against a future
/// taxonomy edit, not current inputs.
fn catalyst_component(severity: f64) -> f64 {
    severity.clamp(0.0, 1.0)
}

/// Independent confirmation arriving fast is the strongest tell that a story
/// is real and market-moving. One source is no corroboration at all; the
/// second buys most of the confidence; beyond three adds nothing.
fn corroboration_component(sources: usize) -> f64 {
    match sources {
        0 | 1 => 0.0,
        2 => 0.7,
        _ => 1.0,
    }
}

/// Exponential decay on publication age. Without a publication timestamp we
/// return a neutral 0.5 rather than assuming the item is fresh.
fn recency_component(
    ts_published: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    halflife_mins: f64,
) -> f64 {
    let Some(published) = ts_published else {
        return 0.5;
    };
    let age_mins = now.signed_duration_since(published).num_seconds() as f64 / 60.0;
    if age_mins <= 0.0 {
        return 1.0;
    }
    if halflife_mins <= 0.0 {
        return 0.0;
    }
    0.5f64.powf(age_mins / halflife_mins)
}

pub fn score(input: &ScoreInput, cfg: &ScoringConfig) -> Scored {
    let w = &cfg.weights;

    let source_tier = tier_component(input.tier);
    let topic_match = topic_component(input.topics);
    let ticker_match = ticker_component(input.tickers);
    let hard_numbers = hard_numbers_component(input.title, input.raw_text);
    let recency = recency_component(input.ts_published, input.now, cfg.recency_halflife_mins);
    let catalyst = catalyst_component(input.catalyst_severity);
    let corroboration = corroboration_component(input.corroborating_sources);

    let weighted = source_tier * w.source_tier
        + topic_match * w.topic_match
        + ticker_match * w.ticker_match
        + hard_numbers * w.hard_numbers
        + recency * w.recency
        + catalyst * w.catalyst
        + corroboration * w.corroboration;
    let total_weight = w.source_tier
        + w.topic_match
        + w.ticker_match
        + w.hard_numbers
        + w.recency
        + w.catalyst
        + w.corroboration;

    // Validated non-zero at config load; guard anyway so a hot-reloaded config
    // can never divide by zero in the hot path.
    let score = if total_weight > 0.0 {
        (weighted / total_weight).clamp(0.0, 1.0)
    } else {
        0.0
    };

    let parts = BTreeMap::from([
        ("source_tier".to_string(), round4(source_tier)),
        ("topic_match".to_string(), round4(topic_match)),
        ("ticker_match".to_string(), round4(ticker_match)),
        ("hard_numbers".to_string(), round4(hard_numbers)),
        ("recency".to_string(), round4(recency)),
        ("catalyst".to_string(), round4(catalyst)),
        ("corroboration".to_string(), round4(corroboration)),
        ("total".to_string(), round4(score)),
    ]);

    Scored {
        score: round4(score),
        parts,
    }
}

fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ScoringWeights;

    /// Mirrors the shipped config/vestitor.toml, so these tests pin the
    /// calibration documented in the README rather than an arbitrary one.
    fn cfg() -> ScoringConfig {
        ScoringConfig {
            threshold: 0.62,
            weights: ScoringWeights {
                source_tier: 0.30,
                topic_match: 0.20,
                ticker_match: 0.25,
                hard_numbers: 0.10,
                recency: 0.15,
                catalyst: 0.15,
                corroboration: 0.10,
            },
            recency_halflife_mins: 45.0,
            priority_topics: vec!["hormuz".into()],
            priority_catalysts: vec!["halt".into()],
            max_alert_age_mins: 15,
            corroboration_window_mins: 30,
        }
    }

    /// Runs real catalyst detection on the title, exactly as the pipeline
    /// does, so the calibration these tests pin is the shipped behavior.
    fn input<'a>(
        tier: u8,
        topics: &'a [String],
        tickers: &'a [String],
        title: &'a str,
        age_mins: i64,
    ) -> ScoreInput<'a> {
        let now = Utc::now();
        ScoreInput {
            tier,
            topics,
            tickers,
            title,
            raw_text: "",
            ts_published: Some(now - chrono::Duration::minutes(age_mins)),
            now,
            catalyst_severity: crate::catalyst::max_severity(&crate::catalyst::detect(title, "")),
            corroborating_sources: 1,
        }
    }

    #[test]
    fn primary_source_with_ticker_and_numbers_outranks_untagged_blog() {
        let topics = vec!["semis".to_string()];
        let tickers = vec!["NVDA".to_string()];
        let strong = score(
            &input(
                1,
                &topics,
                &tickers,
                "Nvidia guides Q3 revenue to $32.5 billion",
                1,
            ),
            &cfg(),
        );
        let weak = score(
            &input(3, &[], &[], "Some thoughts on the chip cycle", 1),
            &cfg(),
        );
        // The property that matters is which side of the threshold each lands on:
        // the primary-source item alerts, the untagged blog post does not.
        let threshold = cfg().threshold;
        assert!(strong.score > weak.score);
        assert!(
            strong.score >= threshold,
            "primary source must alert, got {}",
            strong.score
        );
        assert!(
            weak.score < threshold,
            "untagged tier-3 must not alert, got {}",
            weak.score
        );
    }

    #[test]
    fn a_tier_one_item_with_no_ticker_or_numbers_stays_below_the_threshold() {
        // Guards the configured threshold against drift: being primary and
        // on-topic alone is not enough to wake someone up.
        let topics = vec!["semis".to_string()];
        let s = score(
            &input(1, &topics, &[], "Company issues a statement", 1),
            &cfg(),
        );
        assert!(s.score < cfg().threshold, "got {}", s.score);
    }

    /// These three numbers are quoted in the README as the calibration of the
    /// shipped threshold. Pinning them here means the docs cannot drift away
    /// from the code without a test failing.
    #[test]
    fn documented_calibration_holds() {
        let topics = vec!["semis".to_string()];
        let tickers = vec!["NVDA".to_string()];

        let cases = [
            (
                "tier-1, ticker, topic, dollar figure, guidance catalyst",
                score(
                    &input(
                        1,
                        &topics,
                        &tickers,
                        "Nvidia raises guidance to $37 billion",
                        0,
                    ),
                    &cfg(),
                ),
                0.82,
                true,
            ),
            (
                "tier-1, on-topic, no ticker, no numbers, no catalyst",
                score(
                    &input(1, &topics, &[], "Company issues a statement", 0),
                    &cfg(),
                ),
                0.47,
                false,
            ),
            (
                "tier-3, nothing tagged",
                score(
                    &input(3, &[], &[], "Some thoughts on the chip cycle", 0),
                    &cfg(),
                ),
                0.20,
                false,
            ),
        ];

        for (label, scored, expected, should_alert) in cases {
            assert!(
                (scored.score - expected).abs() < 0.01,
                "{label}: expected ~{expected}, got {}",
                scored.score
            );
            assert_eq!(
                scored.score >= cfg().threshold,
                should_alert,
                "{label}: wrong side of the threshold at {}",
                scored.score
            );
        }
    }

    #[test]
    fn score_decays_with_age() {
        let topics = vec!["semis".to_string()];
        let tickers = vec!["NVDA".to_string()];
        let fresh = score(
            &input(1, &topics, &tickers, "Nvidia cuts guidance", 0),
            &cfg(),
        );
        let stale = score(
            &input(1, &topics, &tickers, "Nvidia cuts guidance", 600),
            &cfg(),
        );
        assert!(fresh.score > stale.score);
    }

    #[test]
    fn missing_publication_time_is_neutral_not_fresh() {
        assert_eq!(recency_component(None, Utc::now(), 45.0), 0.5);
    }

    #[test]
    fn parts_are_recorded_for_every_component() {
        let s = score(&input(1, &[], &[], "x", 1), &cfg());
        for key in [
            "source_tier",
            "topic_match",
            "ticker_match",
            "hard_numbers",
            "recency",
            "catalyst",
            "corroboration",
            "total",
        ] {
            assert!(s.parts.contains_key(key), "missing {key}");
        }
        assert_eq!(s.parts["total"], s.score);
    }

    #[test]
    fn score_stays_in_range_at_weight_extremes() {
        let topics = vec!["a".into(), "b".into()];
        let tickers = vec!["X".into(), "Y".into()];
        let s = score(
            &input(1, &topics, &tickers, "Revenue up 40% to $9 billion", 0),
            &cfg(),
        );
        assert!((0.0..=1.0).contains(&s.score));
    }

    #[test]
    fn fresh_priority_topics_alert_below_the_numeric_threshold() {
        let cfg = cfg();
        let now = Utc::now();
        assert!(should_alert(
            0.35,
            &["hormuz".into()],
            &[],
            Some(now - chrono::Duration::minutes(1)),
            now,
            &cfg
        ));
    }

    #[test]
    fn stale_items_never_alert_even_with_a_high_score_or_priority_topic() {
        let cfg = cfg();
        let now = Utc::now();
        assert!(!should_alert(
            0.99,
            &["hormuz".into()],
            &["halt".into()],
            Some(now - chrono::Duration::minutes(16)),
            now,
            &cfg
        ));
    }

    #[test]
    fn a_fresh_priority_catalyst_alerts_below_the_numeric_threshold() {
        let cfg = cfg();
        let now = Utc::now();
        // A trading halt from an untiered blog with no mapped ticker still
        // wakes the trader; a non-priority catalyst class does not.
        assert!(should_alert(
            0.30,
            &[],
            &["halt".into()],
            Some(now - chrono::Duration::minutes(1)),
            now,
            &cfg
        ));
        assert!(!should_alert(
            0.30,
            &[],
            &["contract".into()],
            Some(now - chrono::Duration::minutes(1)),
            now,
            &cfg
        ));
    }

    #[test]
    fn a_catalyst_outranks_a_price_tag() {
        // The failure mode this component exists to fix: digit-driven scoring
        // ranked a product announcement with a price above a CEO resignation.
        let topics = vec!["semis".to_string()];
        let tickers = vec!["NVDA".to_string()];
        let resignation = score(
            &input(1, &topics, &tickers, "Nvidia CEO Jensen Huang resigns", 0),
            &cfg(),
        );
        let product = score(
            &input(
                1,
                &topics,
                &tickers,
                "Nvidia announces new GeForce card at $599",
                0,
            ),
            &cfg(),
        );
        assert!(
            resignation.score > product.score,
            "resignation {} must outrank product news {}",
            resignation.score,
            product.score
        );
        assert!(
            resignation.score >= cfg().threshold,
            "a tier-1 exec change must alert, got {}",
            resignation.score
        );
    }

    #[test]
    fn corroboration_raises_the_score_monotonically() {
        let topics = vec!["semis".to_string()];
        let tickers = vec!["NVDA".to_string()];
        let mut single = input(1, &topics, &tickers, "Nvidia cuts guidance", 0);
        let mut double = input(1, &topics, &tickers, "Nvidia cuts guidance", 0);
        let mut triple = input(1, &topics, &tickers, "Nvidia cuts guidance", 0);
        single.corroborating_sources = 1;
        double.corroborating_sources = 2;
        triple.corroborating_sources = 3;

        let s1 = score(&single, &cfg());
        let s2 = score(&double, &cfg());
        let s3 = score(&triple, &cfg());
        assert!(s1.score < s2.score && s2.score < s3.score);
        assert_eq!(s1.parts["corroboration"], 0.0);
        assert_eq!(s2.parts["corroboration"], 0.7);
        assert_eq!(s3.parts["corroboration"], 1.0);
    }
}
