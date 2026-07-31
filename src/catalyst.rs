//! Catalyst classification: what *kind* of market-moving event a headline
//! describes, not just whether it mentions a ticker or a number.
//!
//! The distinction matters for 0DTE alerting. "CEO resigns" contains no digits
//! and no currency symbol, so number-based scoring ranks it below a routine
//! product announcement with a price in it — exactly backwards for an options
//! trader. Each class below carries a severity calibrated to how reliably that
//! event type moves the underlying on the day it breaks.
//!
//! Same rules as the rest of the pipeline: keyword phrases, word-boundary safe,
//! no model, no network, no state. Phrases are normalized through the identical
//! haystack transform used for topic/ticker tagging, so matching behavior stays
//! uniform across the codebase.

use crate::enrich::match_haystack;

/// One detected catalyst class on an event.
#[derive(Debug, Clone, PartialEq)]
pub struct CatalystHit {
    pub class: &'static str,
    /// 0.0..=1.0 after any body-text dampening.
    pub severity: f64,
}

/// A phrase found only in body text is weaker evidence than one in the
/// headline: wire summaries quote background ("...following last year's
/// lawsuit") that is not the story. Body-only hits keep the class tag but at
/// reduced severity.
const BODY_ONLY_FACTOR: f64 = 0.6;

struct CatalystClass {
    key: &'static str,
    severity: f64,
    phrases: &'static [&'static str],
}

/// Ordered roughly by how violently the event type moves an underlying
/// intraday. Severities feed the `catalyst` score component directly, so they
/// live here next to the phrases that trigger them, not in config: the phrase
/// list and its calibration only make sense as one unit.
const CLASSES: &[CatalystClass] = &[
    CatalystClass {
        key: "halt",
        severity: 1.0,
        phrases: &[
            "trading halted",
            "trading halt",
            "halts trading",
            "trading suspended",
            "suspends trading",
            "shares halted",
            "stock halted",
            "delisting",
            "delisted",
        ],
    },
    CatalystClass {
        key: "bankruptcy",
        severity: 1.0,
        phrases: &[
            "bankruptcy",
            "chapter 11",
            "chapter 7",
            "insolvency",
            "insolvent",
            "liquidation",
        ],
    },
    CatalystClass {
        key: "mna",
        severity: 0.95,
        phrases: &[
            "acquire",
            "acquires",
            "acquired",
            "acquisition",
            "merger",
            "merges with",
            "to merge",
            "takeover",
            "buyout",
            "tender offer",
            "agrees to buy",
            "deal to buy",
            "go private",
            "going private",
            "all cash deal",
            "all stock deal",
        ],
    },
    CatalystClass {
        key: "guidance",
        severity: 0.9,
        phrases: &[
            "raises guidance",
            "raised guidance",
            "raises full year guidance",
            "cuts guidance",
            "cut guidance",
            "lowers guidance",
            "lowered guidance",
            "withdraws guidance",
            "raises outlook",
            "cuts outlook",
            "lowers outlook",
            "raises forecast",
            "cuts forecast",
            "lowers forecast",
            "profit warning",
            "warns on profit",
            "warns on revenue",
            "preannounces",
            "preliminary results",
        ],
    },
    CatalystClass {
        key: "regulatory",
        severity: 0.85,
        phrases: &[
            "sec investigation",
            "sec probe",
            "sec charges",
            "doj investigation",
            "doj probe",
            "antitrust",
            "subpoena",
            "consent decree",
            "export ban",
            "export controls",
            "export restrictions",
            "sanctions",
            "tariff",
            "tariffs",
            "fda approval",
            "fda approves",
            "fda rejects",
            "ftc sues",
            "regulatory probe",
        ],
    },
    CatalystClass {
        key: "exec_change",
        severity: 0.85,
        phrases: &[
            "resigns",
            "resignation",
            "steps down",
            "stepping down",
            "steps aside",
            "ousted",
            "names new ceo",
            "appoints new ceo",
            "new chief executive",
            "interim ceo",
            "ceo transition",
            "ceo departs",
            "cfo departs",
            "succession plan",
        ],
    },
    CatalystClass {
        key: "incident",
        severity: 0.8,
        phrases: &[
            "data breach",
            "cyberattack",
            "cyber attack",
            "ransomware",
            "hacked",
            "security incident",
            "outage",
            "recall",
            "recalls",
            "explosion",
            "grounded", // aviation: fleet groundings are instant single-name moves
        ],
    },
    CatalystClass {
        key: "offering",
        severity: 0.8,
        phrases: &[
            "secondary offering",
            "share offering",
            "stock offering",
            "public offering",
            "convertible notes",
            "convertible bond",
            "share sale",
            "sells shares",
            "at the market offering",
            "dilution",
        ],
    },
    CatalystClass {
        key: "earnings",
        severity: 0.75,
        phrases: &[
            "beats estimates",
            "misses estimates",
            "beats expectations",
            "misses expectations",
            "tops estimates",
            "falls short of estimates",
            "quarterly results",
            "first quarter results",
            "second quarter results",
            "third quarter results",
            "fourth quarter results",
            "reports record revenue",
            "record quarterly revenue",
        ],
    },
    CatalystClass {
        key: "capital_return",
        severity: 0.7,
        phrases: &[
            "raises dividend",
            "dividend increase",
            "special dividend",
            "initiates dividend",
            "cuts dividend",
            "suspends dividend",
            "buyback",
            "share repurchase",
            "stock split",
        ],
    },
    CatalystClass {
        key: "contract",
        severity: 0.65,
        phrases: &[
            "wins contract",
            "awarded contract",
            "contract award",
            "contract worth",
            "order worth",
            "wins order",
            "supply agreement",
            "multi year agreement",
        ],
    },
];

/// Detect catalyst classes in a headline and body. Returns at most one hit per
/// class, strongest first; ties break on class name so output is deterministic.
pub fn detect(title: &str, raw_text: &str) -> Vec<CatalystHit> {
    let title_hay = match_haystack(&[title]);
    let body_hay = match_haystack(&[raw_text]);

    let mut hits: Vec<CatalystHit> = Vec::new();
    for class in CLASSES {
        let mut best: Option<f64> = None;
        for phrase in class.phrases {
            let needle = match_haystack(&[phrase]);
            if title_hay.contains(&needle) {
                best = Some(class.severity);
                break; // a title hit is the maximum this class can score
            }
            if body_hay.contains(&needle) {
                best = Some(best.unwrap_or(0.0).max(class.severity * BODY_ONLY_FACTOR));
            }
        }
        if let Some(severity) = best {
            hits.push(CatalystHit {
                class: class.key,
                severity,
            });
        }
    }

    hits.sort_by(|a, b| {
        b.severity
            .partial_cmp(&a.severity)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.class.cmp(b.class))
    });
    hits
}

/// The strongest detected severity, 0.0 when nothing matched. This is the
/// `catalyst` score component.
pub fn max_severity(hits: &[CatalystHit]) -> f64 {
    hits.first().map(|hit| hit.severity).unwrap_or(0.0)
}

/// Whether a class name exists in the taxonomy. Used to validate
/// `scoring.priority_catalysts` at config load, so a typo fails loudly instead
/// of silently never alerting.
pub fn is_known_class(name: &str) -> bool {
    CLASSES.iter().any(|class| class.key == name)
}

/// Every class key, for error messages and docs.
pub fn known_classes() -> Vec<&'static str> {
    CLASSES.iter().map(|class| class.key).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classes(title: &str, body: &str) -> Vec<&'static str> {
        detect(title, body).into_iter().map(|h| h.class).collect()
    }

    #[test]
    fn ceo_resignation_is_a_catalyst_despite_having_no_numbers() {
        let hits = detect("Nvidia CEO Jensen Huang resigns", "");
        assert_eq!(hits[0].class, "exec_change");
        assert!((hits[0].severity - 0.85).abs() < 1e-9);
    }

    #[test]
    fn guidance_cut_and_raise_both_classify() {
        assert!(classes("Micron cuts guidance for Q3", "").contains(&"guidance"));
        assert!(classes("Micron raises outlook on AI demand", "").contains(&"guidance"));
    }

    #[test]
    fn halt_and_bankruptcy_are_maximum_severity() {
        let halt = detect("Trading halted in First Republic shares", "");
        assert_eq!(halt[0].class, "halt");
        assert!((halt[0].severity - 1.0).abs() < 1e-9);

        let bk = detect("Retailer files for Chapter 11 bankruptcy", "");
        assert_eq!(bk[0].class, "bankruptcy");
        assert!((bk[0].severity - 1.0).abs() < 1e-9);
    }

    #[test]
    fn matching_is_word_boundary_safe() {
        // "recalls" the verb must match; "recall" inside another word must not.
        assert!(classes("Tesla recalls 300,000 vehicles", "").contains(&"incident"));
        assert!(classes("A recollection of the chip cycle", "").is_empty());
        // "tariff" must not fire from a partial word.
        assert!(classes("Tariffville town council meets", "").is_empty());
    }

    #[test]
    fn body_only_hits_are_dampened_but_tagged() {
        let title_hit = detect("Apple faces antitrust lawsuit", "");
        let body_hit = detect(
            "Apple updates its app store terms",
            "The change follows last year's antitrust lawsuit in the EU.",
        );
        let t = title_hit.iter().find(|h| h.class == "regulatory").unwrap();
        let b = body_hit.iter().find(|h| h.class == "regulatory").unwrap();
        assert!(b.severity < t.severity, "body-only must score lower");
        assert!((b.severity - 0.85 * BODY_ONLY_FACTOR).abs() < 1e-9);
    }

    #[test]
    fn multiple_classes_sort_strongest_first() {
        let hits = detect(
            "Chipmaker cuts guidance, announces buyback amid takeover talk",
            "",
        );
        let keys: Vec<_> = hits.iter().map(|h| h.class).collect();
        assert_eq!(keys, vec!["mna", "guidance", "capital_return"]);
        assert!((max_severity(&hits) - 0.95).abs() < 1e-9);
    }

    #[test]
    fn plain_product_news_has_no_catalyst() {
        assert!(classes("Nvidia announces new GeForce graphics card lineup", "").is_empty());
        assert_eq!(max_severity(&[]), 0.0);
    }

    #[test]
    fn class_names_validate() {
        assert!(is_known_class("mna"));
        assert!(is_known_class("halt"));
        assert!(!is_known_class("meltdown"));
        assert!(known_classes().len() >= 10);
    }

    #[test]
    fn phrases_normalize_through_the_shared_haystack() {
        // Punctuation and case in the wild must not defeat a phrase.
        assert!(classes("NVIDIA: Trading HALTED pending news", "").contains(&"halt"));
        assert!(classes("Q3: company mis-guides? No — cuts guidance.", "").contains(&"guidance"));
    }
}
