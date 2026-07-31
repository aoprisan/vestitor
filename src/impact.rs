//! Catalyst-gated read-through intelligence for economically linked tickers.
//!
//! A headline normally names only the company disclosing the news. The market
//! impact can travel through customers, suppliers, competitors, and platform
//! dependencies. This module walks an operator-maintained directed graph and
//! records the strongest auditable path to each indirectly exposed ticker.
//!
//! Read-throughs are deliberately separate from direct ticker tags and never
//! feed the alert score. They add context without manufacturing confidence.

use crate::catalyst::CatalystHit;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactConfig {
    #[serde(default = "default_max_hops")]
    pub max_hops: u8,
    #[serde(default = "default_min_confidence")]
    pub min_confidence: f64,
    #[serde(default = "default_hop_decay")]
    pub hop_decay: f64,
    #[serde(default = "default_max_results")]
    pub max_results: usize,
    #[serde(default)]
    pub relationships: Vec<ImpactEdge>,
}

impl Default for ImpactConfig {
    fn default() -> Self {
        Self {
            max_hops: default_max_hops(),
            min_confidence: default_min_confidence(),
            hop_decay: default_hop_decay(),
            max_results: default_max_results(),
            relationships: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpactEdge {
    /// Direct ticker named by the story, or an intermediate graph node.
    pub from: String,
    /// Economically exposed ticker to surface.
    pub to: String,
    /// Short operator-authored explanation, such as "foundry dependency".
    pub relationship: String,
    /// Confidence in the economic link itself, before catalyst/path decay.
    pub confidence: f64,
    /// Catalyst classes for which this edge is relevant. Empty means any
    /// detected catalyst, but a story with no catalyst never propagates.
    #[serde(default)]
    pub catalysts: Vec<String>,
}

/// One inferred exposure attached to an event. Every field needed to audit the
/// inference is persisted; consumers do not need the current graph config.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReadThrough {
    pub ticker: String,
    pub origin: String,
    pub catalyst: String,
    pub confidence: f64,
    pub hops: u8,
    pub path: Vec<String>,
    pub relationships: Vec<String>,
}

#[derive(Debug, Clone)]
struct Walk {
    origin: String,
    current: String,
    catalyst: String,
    confidence: f64,
    path: Vec<String>,
    relationships: Vec<String>,
}

fn default_max_hops() -> u8 {
    2
}

fn default_min_confidence() -> f64 {
    0.50
}

fn default_hop_decay() -> f64 {
    0.70
}

fn default_max_results() -> usize {
    8
}

/// Infer indirect exposures from direct ticker matches and detected catalysts.
/// Cycles are rejected per path and only the highest-confidence path survives
/// for a ticker reachable in several ways.
pub fn infer(
    direct_tickers: &[String],
    hits: &[CatalystHit],
    cfg: &ImpactConfig,
) -> Vec<ReadThrough> {
    if direct_tickers.is_empty() || hits.is_empty() || cfg.relationships.is_empty() {
        return Vec::new();
    }

    let direct: BTreeSet<&str> = direct_tickers.iter().map(String::as_str).collect();
    let mut queue = VecDeque::new();
    for ticker in direct_tickers {
        queue.push_back(Walk {
            origin: ticker.clone(),
            current: ticker.clone(),
            catalyst: String::new(),
            confidence: 1.0,
            path: vec![ticker.clone()],
            relationships: Vec::new(),
        });
    }

    let mut best: BTreeMap<String, ReadThrough> = BTreeMap::new();
    while let Some(walk) = queue.pop_front() {
        let hops = walk.relationships.len() as u8;
        if hops >= cfg.max_hops {
            continue;
        }

        for edge in cfg
            .relationships
            .iter()
            .filter(|edge| edge.from == walk.current)
        {
            if walk.path.iter().any(|ticker| ticker == &edge.to) {
                continue;
            }
            let Some(hit) = strongest_eligible_hit(hits, &edge.catalysts) else {
                continue;
            };

            let next_hops = hops + 1;
            let next_confidence = if hops == 0 {
                edge.confidence * hit.severity
            } else {
                walk.confidence * edge.confidence * cfg.hop_decay
            };
            if next_confidence < cfg.min_confidence {
                continue;
            }

            let mut path = walk.path.clone();
            path.push(edge.to.clone());
            let mut relationships = walk.relationships.clone();
            relationships.push(edge.relationship.clone());
            let catalyst = if walk.catalyst.is_empty() {
                hit.class.to_string()
            } else {
                walk.catalyst.clone()
            };

            if !direct.contains(edge.to.as_str()) {
                let candidate = ReadThrough {
                    ticker: edge.to.clone(),
                    origin: walk.origin.clone(),
                    catalyst: catalyst.clone(),
                    confidence: round_confidence(next_confidence),
                    hops: next_hops,
                    path: path.clone(),
                    relationships: relationships.clone(),
                };
                let replace = best
                    .get(&candidate.ticker)
                    .is_none_or(|existing| candidate.confidence > existing.confidence);
                if replace {
                    best.insert(candidate.ticker.clone(), candidate);
                }
            }

            queue.push_back(Walk {
                origin: walk.origin.clone(),
                current: edge.to.clone(),
                catalyst,
                confidence: next_confidence,
                path,
                relationships,
            });
        }
    }

    let mut inferred: Vec<ReadThrough> = best.into_values().collect();
    inferred.sort_by(|a, b| {
        b.confidence
            .total_cmp(&a.confidence)
            .then(a.hops.cmp(&b.hops))
            .then(a.ticker.cmp(&b.ticker))
    });
    inferred.truncate(cfg.max_results);
    inferred
}

fn strongest_eligible_hit<'a>(
    hits: &'a [CatalystHit],
    allowed: &[String],
) -> Option<&'a CatalystHit> {
    hits.iter()
        .filter(|hit| allowed.is_empty() || allowed.iter().any(|class| class == hit.class))
        .max_by(|a, b| a.severity.total_cmp(&b.severity))
}

fn round_confidence(value: f64) -> f64 {
    (value * 1000.0).round() / 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edge(from: &str, to: &str, relationship: &str, confidence: f64) -> ImpactEdge {
        ImpactEdge {
            from: from.into(),
            to: to.into(),
            relationship: relationship.into(),
            confidence,
            catalysts: vec!["guidance".into()],
        }
    }

    #[test]
    fn walks_two_hops_and_keeps_auditable_path() {
        let cfg = ImpactConfig {
            min_confidence: 0.4,
            relationships: vec![
                edge("NVDA", "TSM", "foundry dependency", 0.9),
                edge("TSM", "ASML", "equipment demand", 0.9),
            ],
            ..ImpactConfig::default()
        };
        let hits = vec![CatalystHit {
            class: "guidance",
            severity: 0.9,
        }];

        let got = infer(&["NVDA".into()], &hits, &cfg);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].ticker, "TSM");
        assert_eq!(got[0].confidence, 0.81);
        assert_eq!(got[1].ticker, "ASML");
        assert_eq!(got[1].path, vec!["NVDA", "TSM", "ASML"]);
        assert_eq!(got[1].relationships.len(), 2);
    }

    #[test]
    fn catalyst_gate_and_direct_ticker_exclusion_prevent_noise() {
        let cfg = ImpactConfig {
            min_confidence: 0.1,
            relationships: vec![edge("NVDA", "TSM", "foundry dependency", 0.9)],
            ..ImpactConfig::default()
        };
        let incident = vec![CatalystHit {
            class: "incident",
            severity: 0.8,
        }];
        assert!(infer(&["NVDA".into()], &incident, &cfg).is_empty());

        let guidance = vec![CatalystHit {
            class: "guidance",
            severity: 0.9,
        }];
        assert!(infer(&["NVDA".into(), "TSM".into()], &guidance, &cfg).is_empty());
    }

    #[test]
    fn strongest_path_wins_and_cycles_do_not_loop() {
        let cfg = ImpactConfig {
            max_hops: 3,
            min_confidence: 0.1,
            relationships: vec![
                edge("NVDA", "TSM", "foundry", 0.9),
                edge("TSM", "NVDA", "customer", 0.9),
                edge("NVDA", "ASML", "direct", 0.8),
                edge("TSM", "ASML", "equipment", 0.4),
            ],
            ..ImpactConfig::default()
        };
        let hits = vec![CatalystHit {
            class: "guidance",
            severity: 0.9,
        }];
        let got = infer(&["NVDA".into()], &hits, &cfg);
        let asml = got.iter().find(|item| item.ticker == "ASML").unwrap();
        assert_eq!(asml.path, vec!["NVDA", "ASML"]);
    }
}
