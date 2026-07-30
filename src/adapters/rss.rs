//! Adapter 1: RSS/Atom polling.
//!
//! Uses conditional GET (`ETag` / `If-Modified-Since`) so a feed that has not
//! changed costs a 304 instead of a full body. That is what makes a 30-second
//! poll interval polite enough to run against primary newsrooms all day.

use super::{Adapter, PollError, permanent};
use crate::config::Config;
use crate::event::RawItem;
use crate::normalize::html_to_text;
use anyhow::{Context, anyhow};
use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

/// A feed body larger than this is treated as a fault rather than parsed. Real
/// feeds are tens to hundreds of kilobytes.
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
struct CondGet {
    etag: Option<String>,
    last_modified: Option<String>,
}

pub struct RssAdapter {
    id: String,
    poller: FeedPoller,
}

impl RssAdapter {
    pub fn new(id: String) -> Self {
        Self {
            id,
            poller: FeedPoller::default(),
        }
    }
}

#[async_trait]
impl Adapter for RssAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    async fn poll(
        &self,
        client: &reqwest::Client,
        cfg: &Config,
    ) -> Result<Vec<RawItem>, PollError> {
        let feed = cfg
            .feed(&self.id)
            .ok_or_else(|| permanent(anyhow!("feed {:?} is no longer in config", self.id)))?;

        self.poller
            .poll(&self.id, &feed.url, &feed.headers, client, cfg)
            .await
    }
}

/// Shared HTTP and parsing machinery for the ordinary and keyword-filtered RSS
/// adapters. Each adapter instance owns one poller so conditional validators
/// never leak between source ids.
#[derive(Default)]
pub(super) struct FeedPoller {
    cond: Mutex<CondGet>,
}

impl FeedPoller {
    pub(super) fn reset_validators(&self) {
        let mut cond = self.cond.lock().unwrap_or_else(|e| e.into_inner());
        *cond = CondGet::default();
    }

    pub(super) async fn poll(
        &self,
        id: &str,
        url: &str,
        headers: &BTreeMap<String, String>,
        client: &reqwest::Client,
        cfg: &Config,
    ) -> Result<Vec<RawItem>, PollError> {
        let mut request = client
            .get(url)
            .timeout(Duration::from_secs(cfg.ingest.http_timeout_secs.max(1)))
            .header(
                reqwest::header::ACCEPT,
                "application/atom+xml, application/rss+xml, application/xml;q=0.9, */*;q=0.8",
            );

        for (name, value) in headers {
            request = request.header(name.as_str(), value.as_str());
        }
        {
            let cond = self.cond.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(etag) = &cond.etag {
                request = request.header(reqwest::header::IF_NONE_MATCH, etag.as_str());
            }
            if let Some(lm) = &cond.last_modified {
                request = request.header(reqwest::header::IF_MODIFIED_SINCE, lm.as_str());
            }
        }

        let response = request.send().await.with_context(|| format!("GET {url}"))?;
        let status = response.status();

        if status == reqwest::StatusCode::NOT_MODIFIED {
            tracing::debug!(adapter = id, "304 not modified");
            return Ok(Vec::new());
        }
        if !status.is_success() {
            let err = anyhow!("GET {url} returned HTTP {status}");
            // A feed that rejects us or has been withdrawn will not recover on a
            // retry loop; surface it once and stop hammering it.
            return Err(match status.as_u16() {
                401 | 403 => permanent(err.context(
                    "the feed rejected this request — it may need credentials, a different \
                     User-Agent, or it blocks datacenter IPs",
                )),
                410 => permanent(err.context("the feed is gone")),
                _ => PollError::from(err),
            });
        }

        let header = |name: reqwest::header::HeaderName| {
            response
                .headers()
                .get(&name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let etag = header(reqwest::header::ETAG);
        let last_modified = header(reqwest::header::LAST_MODIFIED);
        let final_url = response.url().clone();

        let body = response
            .bytes()
            .await
            .with_context(|| format!("reading body of {url}"))?;
        if body.len() > MAX_BODY_BYTES {
            return Err(PollError::from(anyhow!(
                "feed body of {} bytes exceeds the {MAX_BODY_BYTES} byte limit",
                body.len()
            )));
        }

        let parsed = feed_rs::parser::parse(body.as_ref())
            .with_context(|| format!("parsing feed body from {url}"))?;

        // Only remember the validators once the body actually parsed. Caching
        // them after a parse failure would turn one bad response into a
        // permanent 304 loop serving nothing.
        {
            let mut cond = self.cond.lock().unwrap_or_else(|e| e.into_inner());
            cond.etag = etag;
            cond.last_modified = last_modified;
        }

        let cutoff = Utc::now() - ChronoDuration::hours(cfg.ingest.backfill_hours.max(0));
        let mut items = Vec::with_capacity(parsed.entries.len());

        for entry in parsed.entries {
            let title = entry
                .title
                .map(|t| html_to_text(&t.content))
                .unwrap_or_default()
                .trim()
                .to_string();

            let href = entry
                .links
                .iter()
                .find(|l| l.rel.as_deref() != Some("enclosure"))
                .or_else(|| entry.links.first())
                .map(|l| l.href.clone());

            // No title or no link means nothing to alert on and nothing to
            // deduplicate against; skip rather than invent a placeholder.
            let (Some(href), false) = (href, title.is_empty()) else {
                continue;
            };
            let url = final_url.join(&href).map(|u| u.to_string()).unwrap_or(href);

            let ts_published = entry.published.or(entry.updated);
            // Everything older than the backfill window is deliberately ignored,
            // so pointing at a feed with a deep archive does not flood the store.
            if let Some(published) = ts_published
                && published < cutoff
            {
                continue;
            }

            let raw_text = entry
                .summary
                .map(|t| html_to_text(&t.content))
                .or_else(|| entry.content.and_then(|c| c.body).map(|b| html_to_text(&b)))
                .unwrap_or_default();

            items.push(RawItem {
                title,
                url,
                raw_text,
                ts_published,
            });
        }

        Ok(items)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Minimal RSS 2.0 body used to check parsing and filtering behaviour. This
    /// is a parser fixture, not a source of events — nothing here reaches the
    /// running service.
    fn rss_fixture(pub_date: &str) -> String {
        format!(
            r#"<?xml version="1.0"?>
<rss version="2.0"><channel>
  <title>Test Newsroom</title>
  <item>
    <title>Acme raises guidance &amp; announces buyback</title>
    <link>/news/acme-guidance</link>
    <description>&lt;p&gt;Revenue up 12%&lt;/p&gt;</description>
    <pubDate>{pub_date}</pubDate>
  </item>
  <item>
    <title>Item with no link</title>
    <pubDate>{pub_date}</pubDate>
  </item>
</channel></rss>"#
        )
    }

    #[test]
    fn parses_entries_decodes_html_and_skips_linkless_items() {
        let now = Utc::now().to_rfc2822();
        let parsed = feed_rs::parser::parse(rss_fixture(&now).as_bytes()).unwrap();
        assert_eq!(parsed.entries.len(), 2);

        let with_link: Vec<_> = parsed
            .entries
            .iter()
            .filter(|e| !e.links.is_empty())
            .collect();
        assert_eq!(
            with_link.len(),
            1,
            "the linkless item must be filtered out downstream"
        );

        let entry = with_link[0];
        assert_eq!(
            html_to_text(&entry.title.as_ref().unwrap().content),
            "Acme raises guidance & announces buyback"
        );
        assert_eq!(
            html_to_text(&entry.summary.as_ref().unwrap().content),
            "Revenue up 12%"
        );
    }

    #[test]
    fn relative_links_resolve_against_the_feed_url() {
        let base = url::Url::parse("https://newsroom.example.com/rss/feed.xml").unwrap();
        assert_eq!(
            base.join("/news/acme-guidance").unwrap().to_string(),
            "https://newsroom.example.com/news/acme-guidance"
        );
    }

    #[test]
    fn entries_older_than_the_backfill_window_are_dropped() {
        let old = (Utc::now() - ChronoDuration::hours(72)).to_rfc2822();
        let parsed = feed_rs::parser::parse(rss_fixture(&old).as_bytes()).unwrap();
        let cutoff = Utc::now() - ChronoDuration::hours(12);
        let kept = parsed
            .entries
            .iter()
            .filter(|e| e.published.or(e.updated).is_none_or(|p| p >= cutoff))
            .count();
        assert_eq!(kept, 0);
    }

    #[test]
    fn malformed_xml_is_an_error_not_a_panic() {
        assert!(feed_rs::parser::parse(b"<html><body>not a feed</body></html>".as_ref()).is_err());
    }
}
