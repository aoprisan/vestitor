//! Adapter 2: keyword-filtered RSS/Atom polling.
//!
//! Broad world-news and maritime feeds are useful for geopolitical shocks but
//! far too noisy to send wholesale through an options-alerting pipeline. This
//! adapter uses the same fetch/parser implementation as adapter 1, then admits
//! only entries that match the configured topic's live keyword set.

use super::rss::FeedPoller;
use super::{Adapter, PollError, permanent};
use crate::config::Config;
use crate::enrich::{match_haystack, match_keys};
use crate::event::RawItem;
use anyhow::anyhow;
use async_trait::async_trait;
use std::sync::Mutex;

pub struct FilteredRssAdapter {
    id: String,
    poller: FeedPoller,
    last_keywords: Mutex<Option<Vec<String>>>,
}

impl FilteredRssAdapter {
    pub fn new(id: String) -> Self {
        Self {
            id,
            poller: FeedPoller::default(),
            last_keywords: Mutex::new(None),
        }
    }
}

#[async_trait]
impl Adapter for FilteredRssAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    async fn poll(
        &self,
        client: &reqwest::Client,
        cfg: &Config,
    ) -> Result<Vec<RawItem>, PollError> {
        let feed = cfg.filtered_feed(&self.id).ok_or_else(|| {
            permanent(anyhow!(
                "filtered feed {:?} is no longer in config",
                self.id
            ))
        })?;
        let keywords = cfg.topics.get(&feed.filter_topic).ok_or_else(|| {
            permanent(anyhow!(
                "filtered feed {:?} references unknown topic {:?}",
                self.id,
                feed.filter_topic
            ))
        })?;

        // A topics.toml edit must take effect even if the remote feed would
        // otherwise answer 304. Drop conditional validators exactly when this
        // filter's aliases change so the current feed body is re-evaluated.
        {
            let mut previous = self
                .last_keywords
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if previous.as_ref().is_some_and(|old| old != keywords) {
                self.poller.reset_validators();
            }
            *previous = Some(keywords.clone());
        }

        let items = self
            .poller
            .poll(&self.id, &feed.url, &feed.headers, client, cfg)
            .await?;
        let topic_map =
            std::collections::BTreeMap::from([(feed.filter_topic.clone(), keywords.clone())]);

        Ok(items
            .into_iter()
            .filter(|item| {
                let haystack = match_haystack(&[&item.title, &item.raw_text]);
                !match_keys(&haystack, &topic_map).is_empty()
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_uses_the_same_word_boundaries_as_pipeline_enrichment() {
        let map = std::collections::BTreeMap::from([(
            "hormuz".to_string(),
            vec!["hormuz".to_string(), "tanker seized".to_string()],
        )]);

        let matching = match_haystack(&["Tanker seized near the Strait of Hormuz", ""]);
        assert_eq!(match_keys(&matching, &map), vec!["hormuz".to_string()]);

        let unrelated = match_haystack(&["Hormuzian restaurant opens downtown", ""]);
        assert!(match_keys(&unrelated, &map).is_empty());
    }
}
