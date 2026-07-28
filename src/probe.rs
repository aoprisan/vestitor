//! `vestitor probe` — fetch every configured feed once and report what actually
//! works.
//!
//! Feed URLs rot constantly: newsrooms migrate platforms, IR sites drop their
//! RSS, and some hosts block datacenter IPs outright. This is how a feed list
//! gets verified from the machine that will actually be polling it, rather than
//! assumed.

use crate::config::Config;
use anyhow::{Context, Result};
use chrono::Utc;
use std::time::{Duration, Instant};

struct ProbeResult {
    id: String,
    enabled: bool,
    tier: u8,
    outcome: Outcome,
    elapsed: Duration,
}

enum Outcome {
    Ok {
        items: usize,
        newest_age_mins: Option<i64>,
        feed_title: String,
    },
    Failed(String),
}

impl Outcome {
    fn is_ok(&self) -> bool {
        matches!(self, Outcome::Ok { .. })
    }
}

pub async fn run(cfg: &Config, include_disabled: bool) -> Result<()> {
    let feeds: Vec<_> = cfg
        .feeds
        .iter()
        .filter(|f| include_disabled || f.enabled)
        .cloned()
        .collect();

    if feeds.is_empty() {
        println!("no feeds configured (use --all to include disabled feeds)");
        return Ok(());
    }

    let client = reqwest::Client::builder()
        .user_agent(cfg.ingest.user_agent.clone())
        .timeout(Duration::from_secs(cfg.ingest.http_timeout_secs.max(1)))
        .redirect(reqwest::redirect::Policy::limited(5))
        .build()
        .context("building http client")?;

    println!(
        "probing {} feed(s) as {:?}\n",
        feeds.len(),
        cfg.ingest.user_agent
    );

    let mut handles = Vec::new();
    for feed in feeds {
        let client = client.clone();
        handles.push(tokio::spawn(async move {
            let started = Instant::now();
            let outcome = probe_one(&client, &feed).await;
            ProbeResult {
                id: feed.id.clone(),
                enabled: feed.enabled,
                tier: feed.tier,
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

    let width = results.iter().map(|r| r.id.len()).max().unwrap_or(4).max(4);
    println!(
        "{:<width$}  {:>4}  {:>6}  {:>7}  RESULT",
        "FEED", "TIER", "MS", "ITEMS"
    );

    let mut failures = Vec::new();
    for result in &results {
        let ms = result.elapsed.as_millis();
        match &result.outcome {
            Outcome::Ok {
                items,
                newest_age_mins,
                feed_title,
            } => {
                let age = match newest_age_mins {
                    Some(mins) => format!("newest {}", human_age(*mins)),
                    None => "no timestamps".to_string(),
                };
                println!(
                    "{:<width$}  {:>4}  {:>6}  {:>7}  ok  {age}  [{feed_title}]",
                    result.id, result.tier, ms, items
                );
            }
            Outcome::Failed(err) => {
                println!(
                    "{:<width$}  {:>4}  {:>6}  {:>7}  FAIL  {err}",
                    result.id, result.tier, ms, "-"
                );
                if result.enabled {
                    failures.push(result.id.as_str());
                }
            }
        }
    }

    let ok = results.iter().filter(|r| r.outcome.is_ok()).count();
    println!("\n{ok}/{} feed(s) reachable and parseable", results.len());

    if !failures.is_empty() {
        println!(
            "{} enabled feed(s) failed: {}",
            failures.len(),
            failures.join(", ")
        );
        // Exit non-zero so this is usable as a check, not just a report — but
        // without an error backtrace, since the table above is the real output.
        std::process::exit(1);
    }
    Ok(())
}

/// reqwest's Display stops at the top layer ("error sending request"), which
/// hides whether a feed failed on DNS, TLS, a proxy denial or a timeout. On a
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

async fn probe_one(client: &reqwest::Client, feed: &crate::config::FeedConfig) -> Outcome {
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
                feed_title: parsed
                    .title
                    .map(|t| t.content)
                    .unwrap_or_else(|| "untitled".to_string()),
            }
        }
        Err(err) => Outcome::Failed(format!("parse error ({} bytes): {err}", body.len())),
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
}
