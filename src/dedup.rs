//! Dedup index over a rolling window.
//!
//! Three tiers of matching, cheapest first:
//!   1. the item's own URL, seen before -> definitely the same item
//!   2. an identical canonical URL under a different headline -> revised title
//!   3. a similar normalized title -> the same story off a different wire
//!
//! Tier 1 is what makes a restart quiet and what keeps steady-state polling
//! cheap: a feed re-serving the same 40 items every 30 seconds resolves entirely
//! on a hash lookup, with no redirect resolution and no similarity scan.

use crate::config::DedupConfig;
use crate::event::Event;
use crate::normalize::{jaccard, title_tokens};
use chrono::{Duration, Utc};
use std::collections::{BTreeSet, HashMap};

/// Below this many significant tokens a headline is too generic to fuzzy-match
/// safely ("Q3 results", "Company statement").
const MIN_TOKENS_FOR_FUZZY: usize = 3;

struct Entry {
    event: Event,
    norm_title: String,
    tokens: BTreeSet<String>,
    /// Every pre-redirect URL that resolved to this event.
    raw_urls: Vec<String>,
}

#[derive(Debug, PartialEq)]
pub enum Match {
    /// Known event; the caller decides whether this sighting adds anything.
    Known(String),
    New,
}

#[derive(Default)]
pub struct DedupIndex {
    entries: HashMap<String, Entry>,
    /// Canonicalized pre-redirect URL -> event id.
    by_raw_url: HashMap<String, String>,
}

impl DedupIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of distinct events currently inside the dedup window.
    pub fn tracked(&self) -> usize {
        self.entries.len()
    }

    /// Tier 1 lookup, done before any network call.
    pub fn by_raw_url(&self, raw_url: &str) -> Option<&Event> {
        let id = self.by_raw_url.get(raw_url)?;
        self.entries.get(id).map(|e| &e.event)
    }

    /// Tiers 2 and 3, run only for URLs never seen before.
    pub fn lookup(
        &self,
        id: &str,
        norm_title: &str,
        canonical_url: &str,
        cfg: &DedupConfig,
    ) -> Match {
        if self.entries.contains_key(id) {
            return Match::Known(id.to_string());
        }
        if let Some(hit) = self
            .entries
            .values()
            .find(|e| e.event.canonical_url == canonical_url)
        {
            return Match::Known(hit.event.id.clone());
        }

        let tokens = title_tokens(norm_title);
        if tokens.len() < MIN_TOKENS_FOR_FUZZY {
            return Match::New;
        }

        for entry in self.entries.values() {
            if entry.tokens.len() < MIN_TOKENS_FOR_FUZZY {
                continue;
            }
            let similar = strsim::jaro_winkler(norm_title, &entry.norm_title)
                >= cfg.title_similarity
                || jaccard(&tokens, &entry.tokens) >= cfg.token_jaccard;
            if similar {
                return Match::Known(entry.event.id.clone());
            }
        }
        Match::New
    }

    pub fn insert(&mut self, event: Event, norm_title: String, raw_url: Option<String>) {
        let id = event.id.clone();
        let tokens = title_tokens(&norm_title);
        let mut raw_urls = Vec::new();
        if let Some(raw) = raw_url {
            self.by_raw_url.insert(raw.clone(), id.clone());
            raw_urls.push(raw);
        }
        // The event's own canonical URL always routes back to it, so a later
        // sighting of the post-redirect URL short-circuits at tier 1 too.
        self.by_raw_url
            .insert(event.canonical_url.clone(), id.clone());
        raw_urls.push(event.canonical_url.clone());

        self.entries.insert(
            id,
            Entry {
                event,
                norm_title,
                tokens,
                raw_urls,
            },
        );
    }

    /// Attach an additional pre-redirect URL to an event already in the index.
    pub fn alias_raw_url(&mut self, raw_url: String, event_id: &str) {
        if let Some(entry) = self.entries.get_mut(event_id) {
            if !entry.raw_urls.contains(&raw_url) {
                entry.raw_urls.push(raw_url.clone());
            }
            self.by_raw_url.insert(raw_url, event_id.to_string());
        }
    }

    pub fn get(&self, id: &str) -> Option<&Event> {
        self.entries.get(id).map(|e| &e.event)
    }

    pub fn replace(&mut self, event: Event) {
        if let Some(entry) = self.entries.get_mut(&event.id) {
            entry.event = event;
        }
    }

    /// Drop everything ingested longer than `window_hours` ago, including its
    /// URL aliases, so the index tracks the window rather than growing forever.
    pub fn prune(&mut self, window_hours: i64) {
        let cutoff = Utc::now() - Duration::hours(window_hours.max(1));
        let mut dropped_urls = Vec::new();
        self.entries.retain(|_, entry| {
            let keep = entry.event.ts_ingested >= cutoff;
            if !keep {
                dropped_urls.extend(entry.raw_urls.iter().cloned());
            }
            keep
        });
        for url in dropped_urls {
            self.by_raw_url.remove(&url);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::normalize::normalize_title;
    use std::collections::BTreeMap;

    fn cfg() -> DedupConfig {
        DedupConfig {
            window_hours: 24,
            title_similarity: 0.90,
            token_jaccard: 0.75,
        }
    }

    fn event(id: &str, title: &str, url: &str) -> Event {
        Event {
            id: id.to_string(),
            ts_published: None,
            ts_ingested: Utc::now(),
            source: "s".into(),
            title: title.to_string(),
            canonical_url: url.to_string(),
            raw_text: String::new(),
            topics: vec![],
            tickers: vec![],
            score: 0.5,
            alerted: false,
            sources: vec![],
            score_parts: BTreeMap::new(),
        }
    }

    fn index_with(title: &str, url: &str) -> DedupIndex {
        let mut idx = DedupIndex::new();
        idx.insert(event("e1", title, url), normalize_title(title), None);
        idx
    }

    #[test]
    fn same_story_from_a_different_wire_is_one_event() {
        let idx = index_with(
            "Nvidia raises fourth quarter revenue guidance to $37 billion",
            "https://a.com/1",
        );
        let title = "Nvidia raises fourth-quarter revenue guidance to $37 billion";
        assert_eq!(
            idx.lookup("other", &normalize_title(title), "https://b.com/2", &cfg()),
            Match::Known("e1".to_string())
        );
    }

    #[test]
    fn unrelated_headlines_stay_separate() {
        let idx = index_with("Nvidia raises revenue guidance", "https://a.com/1");
        let title = "Apple announces new MacBook Pro lineup";
        assert_eq!(
            idx.lookup("other", &normalize_title(title), "https://b.com/2", &cfg()),
            Match::New
        );
    }

    #[test]
    fn identical_url_under_a_revised_headline_merges() {
        let idx = index_with("Original headline text here", "https://a.com/1");
        assert_eq!(
            idx.lookup(
                "other",
                &normalize_title("Completely rewritten wording"),
                "https://a.com/1",
                &cfg()
            ),
            Match::Known("e1".to_string())
        );
    }

    #[test]
    fn short_generic_titles_are_never_fuzzy_matched() {
        let idx = index_with("Q3 results", "https://a.com/1");
        assert_eq!(
            idx.lookup(
                "other",
                &normalize_title("Q3 results"),
                "https://b.com/2",
                &cfg()
            ),
            Match::New,
            "two-token headlines are too generic to merge across sources"
        );
    }

    #[test]
    fn raw_url_lookup_short_circuits_before_any_network_call() {
        let mut idx = DedupIndex::new();
        idx.insert(
            event("e1", "Some headline", "https://a.com/final"),
            normalize_title("Some headline"),
            Some("https://feedproxy.example/x".to_string()),
        );
        assert!(idx.by_raw_url("https://feedproxy.example/x").is_some());
        assert!(
            idx.by_raw_url("https://a.com/final").is_some(),
            "post-redirect url also aliases"
        );
        assert!(idx.by_raw_url("https://unknown.example/y").is_none());
    }

    #[test]
    fn prune_drops_stale_entries_and_their_url_aliases() {
        let mut idx = DedupIndex::new();
        let mut old = event("old", "An older headline about chips", "https://a.com/old");
        old.ts_ingested = Utc::now() - Duration::hours(48);
        idx.insert(old, normalize_title("An older headline about chips"), None);
        idx.insert(
            event("new", "A fresh headline about chips", "https://a.com/new"),
            normalize_title("A fresh headline about chips"),
            None,
        );

        idx.prune(24);
        assert_eq!(idx.tracked(), 1);
        assert!(
            idx.by_raw_url("https://a.com/old").is_none(),
            "alias must be cleaned up too"
        );
        assert!(idx.by_raw_url("https://a.com/new").is_some());
    }
}
