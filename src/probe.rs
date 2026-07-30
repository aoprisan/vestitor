//! `vestitor probe` — fetch every configured source once and report what
//! actually works.
//!
//! Feed URLs rot constantly: newsrooms migrate platforms, IR sites drop their
//! RSS, some hosts block datacenter IPs, and an API that was open last month may
//! want a token today. This is how a source list gets verified from the machine
//! that will actually be polling it, rather than assumed.

use crate::adapters::{SourceSpec, source_specs};
use crate::config::{Config, FeedConfig, FilteredFeedConfig, TruthSocialConfig};
use anyhow::{Context, Result};
use chrono::Utc;
use std::time::{Duration, Instant};

struct ProbeResult {
    id: String,
    kind: &'static str,
    enabled: bool,
    tier: u8,
    outcome: Outcome,
    elapsed: Duration,
}

enum Outcome {
    Ok {
        items: usize,
        newest_age_mins: Option<i64>,
        detail: String,
    },
    Failed(String),
}

impl Outcome {
    fn is_ok(&self) -> bool {
        matches!(self, Outcome::Ok { .. })
    }
}

pub async fn run(cfg: &Config, include_disabled: bool, selected_ids: &[String]) -> Result<()> {
    let sources = select_sources(cfg, include_disabled, selected_ids)?;

    if sources.is_empty() {
        println!("no sources selected (use --all to include disabled ones)");
        return Ok(());
    }

    let client = reqwest::Client::builder()
        // Match the running service exactly; otherwise `probe` can report a
        // different connectivity result from the fetchers it is validating.
        .no_proxy()
        .user_agent(cfg.ingest.user_agent.clone())
        .timeout(Duration::from_secs(cfg.ingest.http_timeout_secs.max(1)))
        .redirect(reqwest::redirect::Policy::limited(5))
        .build()
        .context("building http client")?;

    println!(
        "probing {} source(s) as {:?}\n",
        sources.len(),
        cfg.ingest.user_agent
    );

    let mut handles = Vec::new();
    for spec in sources {
        let client = client.clone();
        handles.push(tokio::spawn(async move {
            let started = Instant::now();
            let (kind, tier, outcome) = match &spec {
                SourceSpec::Rss(feed) => ("rss", feed.tier, probe_feed(&client, feed).await),
                SourceSpec::FilteredRss(feed) => (
                    "filter",
                    feed.tier,
                    probe_filtered_feed(&client, feed).await,
                ),
                SourceSpec::TruthSocial(account) => (
                    "truth",
                    account.tier,
                    probe_truthsocial(&client, account).await,
                ),
            };
            ProbeResult {
                id: spec.id().to_string(),
                kind,
                enabled: spec.enabled(),
                tier,
                outcome,
                elapsed: started.elapsed(),
            }
        }));
    }

    let mut results = Vec::new();
    for handle in handles {
        match handle.await {
            Ok(result) => results.push(result),
            Err(err) => anyhow::bail!("probe task panicked: {err}"),
        }
    }
    results.sort_by(|a, b| a.id.cmp(&b.id));

    let width = results.iter().map(|r| r.id.len()).max().unwrap_or(6).max(6);
    println!(
        "{:<width$}  {:<5}  {:>4}  {:>6}  {:>5}  RESULT",
        "SOURCE", "KIND", "TIER", "MS", "ITEMS"
    );

    let mut failures = Vec::new();
    for result in &results {
        let ms = result.elapsed.as_millis();
        match &result.outcome {
            Outcome::Ok {
                items,
                newest_age_mins,
                detail,
            } => {
                let age = match newest_age_mins {
                    Some(mins) => format!("newest {}", human_age(*mins)),
                    None => "no timestamps".to_string(),
                };
                println!(
                    "{:<width$}  {:<5}  {:>4}  {:>6}  {:>5}  ok  {age}  [{detail}]",
                    result.id, result.kind, result.tier, ms, items
                );
            }
            Outcome::Failed(err) => {
                println!(
                    "{:<width$}  {:<5}  {:>4}  {:>6}  {:>5}  FAIL  {err}",
                    result.id, result.kind, result.tier, ms, "-"
                );
                if result.enabled {
                    failures.push(result.id.as_str());
                }
            }
        }
    }

    let ok = results.iter().filter(|r| r.outcome.is_ok()).count();
    println!("\n{ok}/{} source(s) reachable and parseable", results.len());

    if !failures.is_empty() {
        println!(
            "{} enabled source(s) failed: {}",
            failures.len(),
            failures.join(", ")
        );
        // Exit non-zero so this is usable as a check, not just a report — but
        // without an error backtrace, since the table above is the real output.
        std::process::exit(1);
    }
    Ok(())
}

fn select_sources(
    cfg: &Config,
    include_disabled: bool,
    selected_ids: &[String],
) -> Result<Vec<SourceSpec>> {
    filter_sources(source_specs(cfg), include_disabled, selected_ids)
}

fn filter_sources(
    all: Vec<SourceSpec>,
    include_disabled: bool,
    selected_ids: &[String],
) -> Result<Vec<SourceSpec>> {
    if selected_ids.is_empty() {
        return Ok(all
            .into_iter()
            .filter(|source| include_disabled || source.enabled())
            .collect());
    }

    let selected: std::collections::HashSet<&str> =
        selected_ids.iter().map(String::as_str).collect();
    let known: std::collections::HashSet<&str> = all.iter().map(SourceSpec::id).collect();
    let mut unknown: Vec<&str> = selected.difference(&known).copied().collect();
    unknown.sort_unstable();
    anyhow::ensure!(
        unknown.is_empty(),
        "unknown source id(s): {}",
        unknown.join(", ")
    );

    Ok(all
        .into_iter()
        .filter(|source| selected.contains(source.id()))
        .collect())
}

#[cfg(test)]
mod selection_tests {
    use super::*;

    fn feed(id: &str, enabled: bool) -> SourceSpec {
        SourceSpec::Rss(FeedConfig {
            id: id.to_string(),
            url: format!("https://example.com/{id}.xml"),
            tier: 1,
            topics: vec![],
            poll_interval_secs: None,
            enabled,
            headers: Default::default(),
        })
    }

    #[test]
    fn default_selection_only_includes_enabled_sources() {
        let selected = filter_sources(
            vec![feed("enabled", true), feed("disabled", false)],
            false,
            &[],
        )
        .unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].id(), "enabled");
    }

    #[test]
    fn named_selection_can_probe_a_disabled_source() {
        let selected = filter_sources(
            vec![feed("enabled", true), feed("disabled", false)],
            false,
            &["disabled".to_string()],
        )
        .unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].id(), "disabled");
    }

    #[test]
    fn named_selection_rejects_unknown_ids_before_network_requests() {
        let err =
            filter_sources(vec![feed("known", true)], false, &["missing".to_string()]).unwrap_err();
        assert_eq!(err.to_string(), "unknown source id(s): missing");
    }
}

async fn probe_filtered_feed(client: &reqwest::Client, feed: &FilteredFeedConfig) -> Outcome {
    let endpoint = FeedConfig {
        id: feed.id.clone(),
        url: feed.url.clone(),
        tier: feed.tier,
        topics: feed.topics.clone(),
        poll_interval_secs: feed.poll_interval_secs,
        enabled: feed.enabled,
        headers: feed.headers.clone(),
    };
    let mut outcome = probe_feed(client, &endpoint).await;
    if let Outcome::Ok { detail, .. } = &mut outcome {
        detail.push_str(&format!("; filter={}", feed.filter_topic));
    }
    outcome
}

/// reqwest's Display stops at the top layer ("error sending request"), which
/// hides whether a source failed on DNS, TLS, a proxy denial or a timeout. On a
/// VPS that distinction is the whole diagnosis, so walk the source chain.
fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut parts = vec![err.to_string()];
    let mut source = err.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        if !parts.iter().any(|p| p == &text) {
            parts.push(text);
        }
        source = cause.source();
    }
    parts.join(": ")
}

async fn probe_feed(client: &reqwest::Client, feed: &FeedConfig) -> Outcome {
    let mut request = client.get(&feed.url).header(
        reqwest::header::ACCEPT,
        "application/atom+xml, application/rss+xml, application/xml;q=0.9, */*;q=0.8",
    );
    for (name, value) in &feed.headers {
        request = request.header(name.as_str(), value.as_str());
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(err) => return Outcome::Failed(error_chain(&err)),
    };

    let status = response.status();
    if !status.is_success() {
        return Outcome::Failed(format!("HTTP {status}"));
    }

    let body = match response.bytes().await {
        Ok(body) => body,
        Err(err) => return Outcome::Failed(format!("read error: {}", error_chain(&err))),
    };

    match feed_rs::parser::parse(body.as_ref()) {
        Ok(parsed) => {
            let newest = parsed
                .entries
                .iter()
                .filter_map(|e| e.published.or(e.updated))
                .max()
                .map(|ts| Utc::now().signed_duration_since(ts).num_minutes());
            Outcome::Ok {
                items: parsed.entries.len(),
                newest_age_mins: newest,
                detail: parsed
                    .title
                    .map(|t| t.content)
                    .unwrap_or_else(|| "untitled".to_string()),
            }
        }
        Err(err) => Outcome::Failed(format!("parse error ({} bytes): {err}", body.len())),
    }
}

/// Exercises both calls the adapter makes — account lookup then statuses — so a
/// failure points at the specific step that broke.
async fn probe_truthsocial(client: &reqwest::Client, account: &TruthSocialConfig) -> Outcome {
    let base = account.base_url.trim_end_matches('/');

    let token = match &account.bearer_token_env {
        None => None,
        Some(name) => match std::env::var(name) {
            Ok(value) if !value.trim().is_empty() => Some(value),
            _ => {
                return Outcome::Failed(format!(
                    "bearer_token_env = {name:?} is set in config but that environment variable \
                     is empty or missing"
                ));
            }
        },
    };
    let authed = |b: reqwest::RequestBuilder| match &token {
        Some(t) => b.bearer_auth(t),
        None => b,
    };

    let account_id = match &account.account_id {
        Some(id) => id.clone(),
        None => {
            let url = format!("{base}/api/v1/accounts/lookup");
            let response = match authed(
                client
                    .get(&url)
                    .query(&[("acct", account.account.as_str())]),
            )
            .send()
            .await
            {
                Ok(r) => r,
                Err(err) => return Outcome::Failed(format!("lookup: {}", error_chain(&err))),
            };
            if !response.status().is_success() {
                return Outcome::Failed(format!(
                    "lookup: HTTP {}{}",
                    response.status(),
                    auth_hint(response.status(), token.is_some())
                ));
            }
            match response.json::<serde_json::Value>().await {
                Ok(value) => match value.get("id").and_then(|v| v.as_str()) {
                    Some(id) => id.to_string(),
                    None => return Outcome::Failed("lookup: response has no account id".into()),
                },
                Err(err) => return Outcome::Failed(format!("lookup: {}", error_chain(&err))),
            }
        }
    };

    let url = format!("{base}/api/v1/accounts/{account_id}/statuses");
    let response = match authed(client.get(&url).query(&[
        ("limit", account.limit.clamp(1, 40).to_string()),
        ("exclude_replies", account.exclude_replies.to_string()),
    ]))
    .send()
    .await
    {
        Ok(r) => r,
        Err(err) => return Outcome::Failed(format!("statuses: {}", error_chain(&err))),
    };
    let status = response.status();
    if !status.is_success() {
        return Outcome::Failed(format!(
            "statuses: HTTP {status}{}",
            auth_hint(status, token.is_some())
        ));
    }

    let statuses: Vec<serde_json::Value> = match response.json().await {
        Ok(v) => v,
        Err(err) => return Outcome::Failed(format!("statuses: {}", error_chain(&err))),
    };

    let newest = statuses
        .iter()
        .filter_map(|s| s.get("created_at").and_then(|v| v.as_str()))
        .filter_map(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
        .map(|ts| ts.with_timezone(&Utc))
        .max()
        .map(|ts| Utc::now().signed_duration_since(ts).num_minutes());

    Outcome::Ok {
        items: statuses.len(),
        newest_age_mins: newest,
        detail: format!("@{} id={account_id}", account.account),
    }
}

fn auth_hint(status: reqwest::StatusCode, had_token: bool) -> &'static str {
    match (status.as_u16(), had_token) {
        (401 | 403, false) => " — needs a bearer token; set bearer_token_env",
        (401 | 403, true) => " — the supplied bearer token was rejected",
        (404, _) => " — endpoint not found; the API may have been withdrawn",
        _ => "",
    }
}

fn human_age(mins: i64) -> String {
    match mins {
        m if m < 0 => "in the future".to_string(),
        m if m < 60 => format!("{m}m ago"),
        m if m < 60 * 48 => format!("{}h ago", m / 60),
        m => format!("{}d ago", m / (60 * 24)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ages_render_at_sensible_units() {
        assert_eq!(human_age(5), "5m ago");
        assert_eq!(human_age(90), "1h ago");
        assert_eq!(human_age(60 * 24 * 3), "3d ago");
        assert_eq!(human_age(-2), "in the future");
    }

    #[test]
    fn auth_hints_distinguish_missing_from_rejected_credentials() {
        use reqwest::StatusCode;
        assert!(auth_hint(StatusCode::UNAUTHORIZED, false).contains("set bearer_token_env"));
        assert!(auth_hint(StatusCode::FORBIDDEN, true).contains("rejected"));
        assert!(auth_hint(StatusCode::NOT_FOUND, false).contains("withdrawn"));
        assert_eq!(auth_hint(StatusCode::BAD_GATEWAY, false), "");
    }
}
