//! Explainable detection of opposing market claims across distinct stories.
//!
//! Similar wording is not always corroboration: "raises guidance" and "cuts
//! guidance" are lexically near-identical and economically opposite. This
//! module identifies those directional claims before fuzzy deduplication can
//! erase the disagreement, then pairs a new claim with recent opposing evidence.

use crate::config::ClaimCollisionConfig;
use crate::enrich::match_haystack;
use crate::event::Event;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const BODY_FACTOR: f64 = 0.6;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ClaimDirection {
    Favorable,
    Adverse,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CollisionKind {
    CrossSource,
    Reversal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimEvidence {
    pub event_id: String,
    pub title: String,
    pub source: String,
    pub canonical_url: String,
    pub ts_ingested: DateTime<Utc>,
    pub direction: ClaimDirection,
    pub matched_phrase: String,
    pub confidence: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimCollision {
    pub ticker: String,
    pub axis: String,
    pub kind: CollisionKind,
    pub confidence: f64,
    pub minutes_apart: i64,
    pub prior: ClaimEvidence,
    pub current: ClaimEvidence,
}

#[derive(Debug, Clone)]
struct ClaimHit {
    axis: &'static str,
    direction: ClaimDirection,
    phrase: &'static str,
    confidence: f64,
}

struct ClaimAxis {
    key: &'static str,
    favorable: &'static [&'static str],
    adverse: &'static [&'static str],
}

/// Axes are intentionally narrow: both sides describe mutually exclusive or
/// materially opposing states. Generic positive/negative sentiment is not a
/// contradiction and does not belong here.
const AXES: &[ClaimAxis] = &[
    ClaimAxis {
        key: "guidance",
        favorable: &[
            "raises guidance",
            "raised guidance",
            "lifts guidance",
            "raises outlook",
            "raised outlook",
            "lifts outlook",
            "raises forecast",
            "raised forecast",
            "lifts forecast",
        ],
        adverse: &[
            "cuts guidance",
            "cut guidance",
            "lowers guidance",
            "lowered guidance",
            "withdraws guidance",
            "suspends guidance",
            "cuts outlook",
            "lowers outlook",
            "withdraws outlook",
            "cuts forecast",
            "lowers forecast",
            "profit warning",
        ],
    },
    ClaimAxis {
        key: "earnings",
        favorable: &[
            "beats estimates",
            "beats expectations",
            "tops estimates",
            "above estimates",
            "above expectations",
        ],
        adverse: &[
            "misses estimates",
            "misses expectations",
            "falls short of estimates",
            "falls short of expectations",
            "below estimates",
            "below expectations",
        ],
    },
    ClaimAxis {
        key: "regulatory",
        favorable: &[
            "fda approves",
            "fda grants approval",
            "receives fda approval",
            "wins fda approval",
            "wins approval",
            "approval granted",
            "regulatory clearance",
            "clears the deal",
            "approves the deal",
            "approves merger",
        ],
        adverse: &[
            "fda rejects",
            "approval denied",
            "blocks the deal",
            "blocks merger",
            "sues to block",
            "ftc sues",
            "regulatory rejection",
        ],
    },
    ClaimAxis {
        key: "transaction",
        favorable: &[
            "agrees to acquire",
            "agrees to buy",
            "completes acquisition",
            "completes merger",
            "deal approved",
            "merger approved",
            "tender offer succeeds",
        ],
        adverse: &[
            "terminates merger",
            "terminates acquisition",
            "abandons acquisition",
            "abandons merger",
            "withdraws offer",
            "deal terminated",
            "deal blocked",
            "merger blocked",
            "rejects offer",
        ],
    },
    ClaimAxis {
        key: "operations",
        favorable: &[
            "trading resumes",
            "resumes trading",
            "resumes production",
            "production resumes",
            "service restored",
            "operations restored",
            "outage resolved",
        ],
        adverse: &[
            "trading halted",
            "trading suspended",
            "suspends trading",
            "suspends production",
            "production halted",
            "service outage",
            "operations halted",
            "fleet grounded",
        ],
    },
    ClaimAxis {
        key: "capital_return",
        favorable: &[
            "raises dividend",
            "dividend increase",
            "special dividend",
            "initiates dividend",
            "expands buyback",
            "increases buyback",
        ],
        adverse: &[
            "cuts dividend",
            "dividend cut",
            "suspends dividend",
            "cancels dividend",
            "cancels buyback",
            "suspends buyback",
        ],
    },
    ClaimAxis {
        key: "contract",
        favorable: &[
            "wins contract",
            "awarded contract",
            "contract award",
            "wins order",
        ],
        adverse: &[
            "loses contract",
            "contract cancelled",
            "contract canceled",
            "contract terminated",
            "order cancelled",
            "order canceled",
        ],
    },
];

/// Used by dedup before fuzzy title matching. Two headlines with opposing
/// claims must remain distinct even when every other token is identical.
pub fn titles_have_opposing_claims(a: &str, b: &str) -> bool {
    let a = detect(a, "");
    let b = detect(b, "");
    a.iter().any(|left| {
        b.iter()
            .any(|right| left.axis == right.axis && left.direction != right.direction)
    })
}

pub fn detect_collisions(
    candidate: &Event,
    history: &[Event],
    now: DateTime<Utc>,
    cfg: &ClaimCollisionConfig,
) -> Vec<ClaimCollision> {
    if !cfg.enabled || candidate.tickers.is_empty() {
        return Vec::new();
    }
    let current_claims = detect(&candidate.title, &candidate.raw_text);
    if current_claims.is_empty() {
        return Vec::new();
    }

    let cutoff = now - chrono::Duration::minutes(cfg.window_mins.max(1));
    let candidate_tickers: BTreeSet<&str> = candidate.tickers.iter().map(String::as_str).collect();
    let mut best: BTreeMap<(String, &'static str), ClaimCollision> = BTreeMap::new();

    for prior in history.iter().filter(|event| event.ts_ingested >= cutoff) {
        let shared_tickers: Vec<&str> = prior
            .tickers
            .iter()
            .map(String::as_str)
            .filter(|ticker| candidate_tickers.contains(ticker))
            .collect();
        if shared_tickers.is_empty() {
            continue;
        }
        let prior_claims = detect(&prior.title, &prior.raw_text);
        for current in &current_claims {
            for previous in prior_claims.iter().filter(|previous| {
                previous.axis == current.axis && previous.direction != current.direction
            }) {
                let minutes_apart = now
                    .signed_duration_since(prior.ts_ingested)
                    .num_minutes()
                    .max(0);
                let decay = 0.5f64.powf(minutes_apart as f64 / cfg.half_life_mins.max(0.1));
                let quality = 0.75 + 0.25 * candidate.score.max(prior.score).clamp(0.0, 1.0);
                let confidence = current.confidence * previous.confidence * decay * quality;
                let kind = if source_names(candidate, now).is_disjoint(&source_names(prior, now)) {
                    CollisionKind::CrossSource
                } else {
                    CollisionKind::Reversal
                };

                for ticker in &shared_tickers {
                    let collision = ClaimCollision {
                        ticker: (*ticker).to_string(),
                        axis: current.axis.to_string(),
                        kind,
                        confidence: round4(confidence),
                        minutes_apart,
                        prior: evidence(prior, previous, prior.ts_ingested),
                        current: evidence(candidate, current, now),
                    };
                    let key = ((*ticker).to_string(), current.axis);
                    if best
                        .get(&key)
                        .is_none_or(|existing| collision.confidence > existing.confidence)
                    {
                        best.insert(key, collision);
                    }
                }
            }
        }
    }

    let mut collisions: Vec<ClaimCollision> = best.into_values().collect();
    collisions.sort_by(|a, b| {
        b.confidence
            .total_cmp(&a.confidence)
            .then(a.ticker.cmp(&b.ticker))
            .then(a.axis.cmp(&b.axis))
    });
    collisions.truncate(cfg.max_results);
    collisions
}

pub fn should_alert(collisions: &[ClaimCollision], cfg: &ClaimCollisionConfig) -> bool {
    collisions
        .iter()
        .any(|collision| collision.confidence >= cfg.alert_confidence)
}

fn detect(title: &str, raw_text: &str) -> Vec<ClaimHit> {
    let title_hay = match_haystack(&[title]);
    let body_hay = match_haystack(&[raw_text]);
    let mut hits = Vec::new();

    for axis in AXES {
        let favorable = best_phrase(&title_hay, &body_hay, axis.favorable);
        let adverse = best_phrase(&title_hay, &body_hay, axis.adverse);
        // A headline explicitly containing both sides is nuanced or comparative,
        // not a clean directional claim. Do not pretend certainty.
        match (favorable, adverse) {
            (Some(_), Some(_)) | (None, None) => {}
            (Some((phrase, confidence)), None) => hits.push(ClaimHit {
                axis: axis.key,
                direction: ClaimDirection::Favorable,
                phrase,
                confidence,
            }),
            (None, Some((phrase, confidence))) => hits.push(ClaimHit {
                axis: axis.key,
                direction: ClaimDirection::Adverse,
                phrase,
                confidence,
            }),
        }
    }
    hits
}

fn best_phrase(
    title_hay: &str,
    body_hay: &str,
    phrases: &'static [&'static str],
) -> Option<(&'static str, f64)> {
    for phrase in phrases {
        let needle = match_haystack(&[phrase]);
        if title_hay.contains(&needle) {
            return Some((phrase, 1.0));
        }
    }
    for phrase in phrases {
        let needle = match_haystack(&[phrase]);
        if body_hay.contains(&needle) {
            return Some((phrase, BODY_FACTOR));
        }
    }
    None
}

fn evidence(event: &Event, claim: &ClaimHit, observed_at: DateTime<Utc>) -> ClaimEvidence {
    ClaimEvidence {
        event_id: event.id.clone(),
        title: event.title.clone(),
        source: event.source.clone(),
        canonical_url: event.canonical_url.clone(),
        ts_ingested: observed_at,
        direction: claim.direction,
        matched_phrase: claim.phrase.to_string(),
        confidence: claim.confidence,
    }
}

fn source_names(event: &Event, as_of: DateTime<Utc>) -> BTreeSet<String> {
    let mut names: BTreeSet<String> = event
        .sources
        .iter()
        .filter(|source| source.ts_ingested <= as_of)
        .map(|source| source.source.clone())
        .collect();
    if names.is_empty() {
        names.insert(event.source.clone());
    }
    names
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn cfg() -> ClaimCollisionConfig {
        ClaimCollisionConfig {
            enabled: true,
            window_mins: 240,
            half_life_mins: 120.0,
            alert_confidence: 0.55,
            max_results: 3,
        }
    }

    fn event(id: &str, source: &str, ticker: &str, title: &str, mins_ago: i64) -> Event {
        Event {
            id: id.into(),
            ts_published: None,
            ts_ingested: Utc::now() - chrono::Duration::minutes(mins_ago),
            source: source.into(),
            title: title.into(),
            canonical_url: format!("https://example.com/{id}"),
            raw_text: String::new(),
            topics: vec![],
            tickers: vec![ticker.into()],
            score: 0.45,
            alerted: false,
            sources: vec![],
            score_parts: BTreeMap::new(),
            catalysts: vec![],
            read_through: vec![],
            market_session: None,
            ignition: vec![],
            claim_collisions: vec![],
        }
    }

    #[test]
    fn opposing_guidance_headlines_are_never_fuzzy_corroboration() {
        assert!(titles_have_opposing_claims(
            "Nvidia raises guidance for the fourth quarter",
            "Nvidia cuts guidance for the fourth quarter"
        ));
        assert!(!titles_have_opposing_claims(
            "Nvidia raises guidance for the fourth quarter",
            "Nvidia lifts guidance for the fourth quarter"
        ));
    }

    #[test]
    fn cross_source_opposition_produces_a_high_confidence_collision() {
        let prior = event(
            "a",
            "wire-a",
            "NVDA",
            "Nvidia raises guidance for the fourth quarter",
            10,
        );
        let current = event(
            "b",
            "wire-b",
            "NVDA",
            "Nvidia cuts guidance for the fourth quarter",
            0,
        );
        let collisions = detect_collisions(&current, &[prior], Utc::now(), &cfg());
        assert_eq!(collisions.len(), 1);
        assert_eq!(collisions[0].axis, "guidance");
        assert_eq!(collisions[0].kind, CollisionKind::CrossSource);
        assert_eq!(collisions[0].prior.direction, ClaimDirection::Favorable);
        assert_eq!(collisions[0].current.direction, ClaimDirection::Adverse);
        assert!(should_alert(&collisions, &cfg()));
    }

    #[test]
    fn same_source_opposition_is_labeled_a_reversal() {
        let prior = event(
            "a",
            "company",
            "NVDA",
            "Nvidia raises guidance for the fourth quarter",
            5,
        );
        let current = event(
            "b",
            "company",
            "NVDA",
            "Nvidia cuts guidance for the fourth quarter",
            0,
        );
        let collisions = detect_collisions(&current, &[prior], Utc::now(), &cfg());
        assert_eq!(collisions[0].kind, CollisionKind::Reversal);
    }

    #[test]
    fn different_tickers_and_ambiguous_headlines_do_not_collide() {
        let prior = event(
            "a",
            "wire-a",
            "NVDA",
            "Nvidia raises guidance for the fourth quarter",
            5,
        );
        let other = event(
            "b",
            "wire-b",
            "MU",
            "Micron cuts guidance for the fourth quarter",
            0,
        );
        assert!(
            detect_collisions(&other, std::slice::from_ref(&prior), Utc::now(), &cfg()).is_empty()
        );

        let mixed = event(
            "c",
            "wire-b",
            "NVDA",
            "Nvidia raises guidance but cuts outlook for one division",
            0,
        );
        assert!(detect_collisions(&mixed, &[prior], Utc::now(), &cfg()).is_empty());
    }

    #[test]
    fn approval_denial_is_adverse_not_misread_as_generic_approval() {
        let prior = event(
            "a",
            "agency",
            "NVDA",
            "Agency grants regulatory clearance for Nvidia transaction",
            5,
        );
        let denied = event(
            "b",
            "wire",
            "NVDA",
            "Agency says approval denied for Nvidia transaction",
            0,
        );
        let collisions = detect_collisions(&denied, &[prior], Utc::now(), &cfg());
        assert_eq!(collisions.len(), 1);
        assert_eq!(collisions[0].axis, "regulatory");
        assert_eq!(collisions[0].current.matched_phrase, "approval denied");
    }
}
