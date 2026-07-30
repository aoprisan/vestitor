//! Topic and ticker tagging. Pure keyword matching against the config files —
//! no model, no network, no state.

use std::collections::BTreeSet;

/// Flatten text to lowercase alphanumeric tokens separated by single spaces, and
/// pad with a leading/trailing space so a substring search is word-boundary safe.
///
/// This is what makes `"arm"` match "Arm Holdings" but not "alarm".
pub fn match_haystack(parts: &[&str]) -> String {
    let mut out = String::from(" ");
    for part in parts {
        for ch in part.chars() {
            if ch.is_alphanumeric() {
                for lower in ch.to_lowercase() {
                    out.push(lower);
                }
            } else if !out.ends_with(' ') {
                out.push(' ');
            }
        }
        if !out.ends_with(' ') {
            out.push(' ');
        }
    }
    if !out.ends_with(' ') {
        out.push(' ');
    }
    out
}

/// Normalize a configured alias the same way, so `"Taiwan Semiconductor"` and
/// `"taiwan  semiconductor"` both match.
fn normalize_alias(alias: &str) -> String {
    let mut out = String::from(" ");
    for ch in alias.chars() {
        if ch.is_alphanumeric() {
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
        } else if !out.ends_with(' ') {
            out.push(' ');
        }
    }
    if !out.ends_with(' ') {
        out.push(' ');
    }
    out
}

/// Returns the keys whose aliases appear in the haystack.
///
/// Works for both tickers (`NVDA -> ["nvidia", "geforce"]`) and topics
/// (`semis -> ["foundry", "wafer"]`) because the config shape is identical.
pub fn match_keys(
    haystack: &str,
    map: &std::collections::BTreeMap<String, Vec<String>>,
) -> Vec<String> {
    let mut hits: BTreeSet<String> = BTreeSet::new();
    for (key, aliases) in map {
        // The key itself is always an implicit alias, so `NVDA` in a headline
        // tags NVDA without needing to be repeated in the alias list.
        if haystack.contains(&normalize_alias(key)) {
            hits.insert(key.clone());
            continue;
        }
        for alias in aliases {
            if !alias.trim().is_empty() && haystack.contains(&normalize_alias(alias)) {
                hits.insert(key.clone());
                break;
            }
        }
    }
    hits.into_iter().collect()
}

/// Ticker aliases are case-insensitive, but a bare symbol must preserve its
/// uppercase spelling. Otherwise short symbols such as `ON` match ordinary prose
/// ("guidance on Tuesday") and inflate almost every score.
pub fn match_tickers(
    parts: &[&str],
    map: &std::collections::BTreeMap<String, Vec<String>>,
) -> Vec<String> {
    let haystack = match_haystack(parts);
    let mut hits: BTreeSet<String> = BTreeSet::new();

    for (ticker, aliases) in map {
        let bare_symbol = parts.iter().any(|part| {
            part.split(|ch: char| !ch.is_ascii_alphanumeric())
                .any(|token| token == ticker)
        });
        let alias_match = aliases
            .iter()
            .any(|alias| !alias.trim().is_empty() && haystack.contains(&normalize_alias(alias)));
        if bare_symbol || alias_match {
            hits.insert(ticker.clone());
        }
    }

    hits.into_iter().collect()
}

/// Merge topics matched from text with the topics statically declared on the
/// feed, so an item from the NVIDIA newsroom is tagged `semis` even when the
/// headline never says "semiconductor".
pub fn merge_topics(matched: Vec<String>, feed_topics: &[String]) -> Vec<String> {
    let mut set: BTreeSet<String> = matched.into_iter().collect();
    set.extend(feed_topics.iter().cloned());
    set.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn map(pairs: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.iter().map(|s| s.to_string()).collect()))
            .collect()
    }

    #[test]
    fn matches_alias_on_word_boundary_only() {
        let m = map(&[("ARM", &["arm holdings"]), ("NVDA", &["nvidia"])]);
        let hay = match_haystack(&["Alarm bells ring at Nvidia", ""]);
        let hits = match_keys(&hay, &m);
        assert_eq!(
            hits,
            vec!["NVDA".to_string()],
            "'alarm' must not match 'arm'"
        );
    }

    #[test]
    fn bare_symbol_in_headline_tags_itself() {
        let m = map(&[("SPX", &["s&p 500"])]);
        assert_eq!(
            match_tickers(&["SPX gamma squeeze into the close", ""], &m),
            vec!["SPX".to_string()]
        );
    }

    #[test]
    fn short_ticker_does_not_match_an_ordinary_lowercase_word() {
        let m = map(&[("ON", &["onsemi", "on semiconductor"])]);
        assert!(match_tickers(&["Guidance lands on Tuesday", ""], &m).is_empty());
        assert_eq!(
            match_tickers(&["ON raises guidance", ""], &m),
            vec!["ON".to_string()]
        );
    }

    #[test]
    fn multiword_alias_matches_across_punctuation() {
        let m = map(&[("TSM", &["taiwan semiconductor"])]);
        let hay = match_haystack(&["Taiwan  Semiconductor, Ltd. raises capex", ""]);
        assert_eq!(match_keys(&hay, &m), vec!["TSM".to_string()]);
    }

    #[test]
    fn feed_topics_are_unioned_not_replaced() {
        let got = merge_topics(vec!["ai".into()], &["semis".into(), "ai".into()]);
        assert_eq!(got, vec!["ai".to_string(), "semis".to_string()]);
    }
}
