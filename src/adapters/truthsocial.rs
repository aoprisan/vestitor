//! Adapter 3: a single Truth Social account, via the Mastodon-compatible API.
//!
//! Truth Social is a Mastodon fork, so it exposes (or exposed) the standard
//! endpoints:
//!
//!   GET /api/v1/accounts/lookup?acct=<handle>   -> account, for its stable id
//!   GET /api/v1/accounts/<id>/statuses          -> the posts
//!
//! This is the lowest-risk of the three options: a documented API used as
//! documented, rather than a third-party bridge or a scraper. What is *not*
//! established is whether the platform still serves it anonymously, requires a
//! bearer token, or has closed it entirely — that could not be checked from the
//! build environment. `vestitor probe` answers it in one command, and the
//! adapter reports auth failures as permanent rather than retrying forever.

use super::{Adapter, PollError, permanent};
use crate::config::Config;
use crate::event::RawItem;
use crate::normalize::html_to_text;
use anyhow::{Context, anyhow};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::Deserialize;
use std::sync::Mutex;
use std::time::Duration;

/// A post has no headline, so one is derived from the opening of its text.
const TITLE_CHARS: usize = 180;

#[derive(Debug, Deserialize)]
struct Account {
    id: String,
}

#[derive(Debug, Deserialize)]
struct MediaAttachment {
    /// Operator-supplied alt text; the only text a media-only post carries.
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Status {
    id: String,
    created_at: Option<DateTime<Utc>>,
    /// Permalink. Some Mastodon implementations only populate `uri`.
    url: Option<String>,
    uri: Option<String>,
    content: Option<String>,
    in_reply_to_id: Option<String>,
    /// Present when this status is a boost ("re-truth") of another.
    reblog: Option<Box<Status>>,
    #[serde(default)]
    media_attachments: Vec<MediaAttachment>,
}

impl Status {
    fn permalink(&self) -> Option<&str> {
        self.url.as_deref().or(self.uri.as_deref())
    }

    /// Post text, or the alt text of its media when the post is media-only.
    /// Returns `None` when there is genuinely nothing to read — we would rather
    /// skip a post than invent a headline for it.
    fn text(&self) -> Option<String> {
        let body = self
            .content
            .as_deref()
            .map(html_to_text)
            .unwrap_or_default();
        if !body.trim().is_empty() {
            return Some(body);
        }
        let alt: Vec<String> = self
            .media_attachments
            .iter()
            .filter_map(|m| m.description.as_deref())
            .map(html_to_text)
            .filter(|d| !d.trim().is_empty())
            .collect();
        if alt.is_empty() {
            None
        } else {
            Some(alt.join(" "))
        }
    }
}

#[derive(Default)]
struct State {
    account_id: Option<String>,
    /// Highest status id seen, used for incremental fetches.
    last_seen_id: Option<String>,
}

pub struct TruthSocialAdapter {
    id: String,
    state: Mutex<State>,
}

impl TruthSocialAdapter {
    pub fn new(id: String) -> Self {
        Self {
            id,
            state: Mutex::new(State::default()),
        }
    }
}

/// Truncate at a word boundary so a derived title reads like a headline rather
/// than a severed string.
pub fn derive_title(text: &str) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= TITLE_CHARS {
        return collapsed;
    }
    let cut: String = collapsed.chars().take(TITLE_CHARS).collect();
    let trimmed = match cut.rfind(' ') {
        // Only back up to a word boundary if it does not throw away most of the
        // title; a single very long token should still be shown.
        Some(idx) if idx > TITLE_CHARS / 2 => &cut[..idx],
        _ => cut.as_str(),
    };
    format!("{}…", trimmed.trim_end())
}

/// Mastodon ids are numeric snowflakes in string form: longer sorts higher, and
/// equal lengths compare lexicographically. Avoids assuming they fit in a u64.
fn id_is_newer(candidate: &str, current: &str) -> bool {
    match candidate.len().cmp(&current.len()) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => candidate > current,
    }
}

#[async_trait]
impl Adapter for TruthSocialAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    async fn poll(
        &self,
        client: &reqwest::Client,
        cfg: &Config,
    ) -> Result<Vec<RawItem>, PollError> {
        let account = cfg
            .truthsocial(&self.id)
            .ok_or_else(|| permanent(anyhow!("source {:?} is no longer in config", self.id)))?;

        let timeout = Duration::from_secs(cfg.ingest.http_timeout_secs.max(1));
        let base = account.base_url.trim_end_matches('/');

        // A token is optional, but a *named* env var that is unset is a config
        // mistake worth surfacing rather than silently falling back to anonymous.
        let token = match &account.bearer_token_env {
            None => None,
            Some(name) => match std::env::var(name) {
                Ok(value) if !value.trim().is_empty() => Some(value),
                _ => {
                    return Err(permanent(anyhow!(
                        "bearer_token_env = {name:?} is set in config but that environment \
                         variable is empty or missing"
                    )));
                }
            },
        };

        let authed = |builder: reqwest::RequestBuilder| match &token {
            Some(t) => builder.bearer_auth(t),
            None => builder,
        };

        let account_id = {
            let cached = self.state.lock().unwrap_or_else(|e| e.into_inner());
            cached
                .account_id
                .clone()
                .or_else(|| account.account_id.clone())
        };

        let account_id = match account_id {
            Some(id) => id,
            None => {
                let url = format!("{base}/api/v1/accounts/lookup");
                let response = authed(
                    client
                        .get(&url)
                        .timeout(timeout)
                        .query(&[("acct", account.account.as_str())]),
                )
                .send()
                .await
                .with_context(|| format!("GET {url}"))?;

                check_status(response.status(), &url)?;

                let resolved: Account = response
                    .json()
                    .await
                    .with_context(|| format!("parsing account lookup from {url}"))?;

                tracing::info!(
                    adapter = %self.id,
                    account = %account.account,
                    account_id = %resolved.id,
                    "resolved truth social account id"
                );
                self.state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .account_id = Some(resolved.id.clone());
                resolved.id
            }
        };

        let since_id = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_seen_id
            .clone();

        let url = format!("{base}/api/v1/accounts/{account_id}/statuses");
        let mut query: Vec<(&str, String)> = vec![
            ("limit", account.limit.clamp(1, 40).to_string()),
            ("exclude_replies", account.exclude_replies.to_string()),
        ];
        if let Some(since) = &since_id {
            query.push(("since_id", since.clone()));
        }

        let response = authed(client.get(&url).timeout(timeout).query(&query))
            .send()
            .await
            .with_context(|| format!("GET {url}"))?;

        check_status(response.status(), &url)?;

        let statuses: Vec<Status> = response
            .json()
            .await
            .with_context(|| format!("parsing statuses from {url}"))?;

        let cutoff = Utc::now() - ChronoDuration::hours(cfg.ingest.backfill_hours.max(0));
        let mut items = Vec::with_capacity(statuses.len());
        let mut highest = since_id;

        for status in &statuses {
            if id_is_newer(&status.id, highest.as_deref().unwrap_or("")) {
                highest = Some(status.id.clone());
            }

            // Some implementations ignore exclude_replies; enforce it locally.
            if account.exclude_replies && status.in_reply_to_id.is_some() {
                continue;
            }

            // For a boost, the content that matters belongs to the boosted post,
            // including its permalink and its original timestamp.
            let effective = match (&status.reblog, account.include_reblogs) {
                (Some(_), false) => continue,
                (Some(inner), true) => inner.as_ref(),
                (None, _) => status,
            };

            let Some(text) = effective.text() else {
                tracing::debug!(adapter = %self.id, status = %status.id, "skipping post with no readable text");
                continue;
            };
            let Some(permalink) = effective.permalink() else {
                tracing::debug!(adapter = %self.id, status = %status.id, "skipping post with no permalink");
                continue;
            };

            let ts_published = effective.created_at.or(status.created_at);
            if let Some(published) = ts_published
                && published < cutoff
            {
                continue;
            }

            items.push(RawItem {
                title: derive_title(&text),
                url: permalink.to_string(),
                raw_text: text,
                ts_published,
            });
        }

        // Only advance the cursor once the batch parsed, so a mid-parse failure
        // cannot skip posts on the next poll.
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_seen_id = highest;

        Ok(items)
    }
}

/// Auth and gone are operator problems, not transient ones — retrying on a
/// 30-second loop would just bury the real cause in a flapping error count.
fn check_status(status: reqwest::StatusCode, url: &str) -> Result<(), PollError> {
    if status.is_success() {
        return Ok(());
    }
    let err = anyhow!("GET {url} returned HTTP {status}");
    match status.as_u16() {
        401 | 403 => Err(permanent(err.context(
            "the API rejected this request — it likely needs a bearer token via bearer_token_env, \
             or no longer serves this endpoint",
        ))),
        410 => Err(permanent(err.context("the endpoint is gone"))),
        _ => Err(PollError::from(err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(json: &str) -> Status {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn derives_a_headline_at_a_word_boundary() {
        let long = "Nvidia ".repeat(60);
        let title = derive_title(&long);
        assert!(title.chars().count() <= TITLE_CHARS + 1, "{title}");
        assert!(title.ends_with('…'));
        assert!(!title.contains("Nvidi…"), "must not cut mid-word: {title}");
    }

    #[test]
    fn short_posts_are_used_verbatim() {
        assert_eq!(
            derive_title("  Tariffs   are   coming  "),
            "Tariffs are coming"
        );
    }

    #[test]
    fn html_content_is_stripped_into_readable_text() {
        let s =
            status(r#"{"id":"1","content":"<p>Big news about <b>NVDA</b> today&#39;s close</p>"}"#);
        assert_eq!(s.text().unwrap(), "Big news about NVDA today's close");
    }

    #[test]
    fn media_only_posts_fall_back_to_alt_text() {
        let s = status(
            r#"{"id":"1","content":"","media_attachments":[{"description":"Chart of oil prices"}]}"#,
        );
        assert_eq!(s.text().unwrap(), "Chart of oil prices");
    }

    #[test]
    fn a_post_with_nothing_readable_is_skipped_not_invented() {
        let s = status(r#"{"id":"1","content":"","media_attachments":[]}"#);
        assert!(s.text().is_none());
    }

    #[test]
    fn boosts_expose_the_boosted_posts_content_and_permalink() {
        let s = status(
            r#"{"id":"2","content":"","reblog":{"id":"1","content":"<p>Original claim</p>",
                "url":"https://truthsocial.com/@someone/1"}}"#,
        );
        let inner = s.reblog.as_ref().unwrap();
        assert_eq!(inner.text().unwrap(), "Original claim");
        assert_eq!(
            inner.permalink().unwrap(),
            "https://truthsocial.com/@someone/1"
        );
    }

    #[test]
    fn permalink_falls_back_to_uri() {
        let s = status(r#"{"id":"1","uri":"https://truthsocial.com/users/x/statuses/1"}"#);
        assert_eq!(
            s.permalink().unwrap(),
            "https://truthsocial.com/users/x/statuses/1"
        );
    }

    #[test]
    fn snowflake_ids_compare_by_length_then_value() {
        assert!(id_is_newer("109", "99"), "longer id is newer");
        assert!(id_is_newer("112", "111"));
        assert!(!id_is_newer("111", "112"));
        assert!(id_is_newer("1", ""), "anything beats no cursor");
    }

    #[test]
    fn auth_failures_are_permanent_but_server_errors_are_not() {
        let permanent_err =
            check_status(reqwest::StatusCode::UNAUTHORIZED, "http://x").unwrap_err();
        assert!(permanent_err.permanent);
        assert!(
            format!("{:#}", permanent_err.error).contains("bearer_token_env"),
            "the error should say how to fix it"
        );

        let transient = check_status(reqwest::StatusCode::BAD_GATEWAY, "http://x").unwrap_err();
        assert!(!transient.permanent);

        let rate_limited =
            check_status(reqwest::StatusCode::TOO_MANY_REQUESTS, "http://x").unwrap_err();
        assert!(
            !rate_limited.permanent,
            "rate limiting must back off, not give up"
        );
    }
}
