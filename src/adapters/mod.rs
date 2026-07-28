//! Adapter interface and the supervisor that runs one independent task per
//! source.
//!
//! Isolation is the whole point: a task owns its own poll interval, its own
//! backoff, and its own errors. A feed that starts 500ing, hangs, or serves
//! garbage XML affects nothing but its own task and its own /health row.

pub mod rss;

use crate::config::{Config, ConfigHandle, FeedConfig};
use crate::event::RawItem;
use crate::health::HealthRegistry;
use crate::pipeline::Pipeline;
use anyhow::Result;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::task::JoinHandle;

#[async_trait]
pub trait Adapter: Send + Sync {
    fn id(&self) -> &str;
    /// Fetch and parse. No scoring, no dedup, no persistence — the pipeline owns
    /// all of that so every source is treated identically.
    async fn poll(&self, client: &reqwest::Client, cfg: &Config) -> Result<Vec<RawItem>>;
}

struct Running {
    handle: JoinHandle<()>,
    /// The config this task was started with; a change means restart it.
    feed: FeedConfig,
}

pub struct Supervisor {
    cfg: ConfigHandle,
    pipeline: Arc<Pipeline>,
    health: Arc<HealthRegistry>,
    client: reqwest::Client,
    tasks: HashMap<String, Running>,
}

impl Supervisor {
    pub fn new(
        cfg: ConfigHandle,
        pipeline: Arc<Pipeline>,
        health: Arc<HealthRegistry>,
        client: reqwest::Client,
    ) -> Self {
        Self {
            cfg,
            pipeline,
            health,
            client,
            tasks: HashMap::new(),
        }
    }

    /// Bring running tasks in line with config: start added feeds, stop removed
    /// or disabled ones, restart changed ones. Called on a timer, so editing
    /// vestitor.toml adds or drops a feed without a process restart.
    pub fn reconcile(&mut self) {
        let cfg = self.cfg.load_full();
        let desired: HashMap<&str, &FeedConfig> = cfg
            .feeds
            .iter()
            .filter(|f| f.enabled)
            .map(|f| (f.id.as_str(), f))
            .collect();

        let stale: Vec<String> = self
            .tasks
            .iter()
            .filter(|(id, running)| {
                desired
                    .get(id.as_str())
                    .is_none_or(|feed| **feed != running.feed)
            })
            .map(|(id, _)| id.clone())
            .collect();

        for id in stale {
            if let Some(running) = self.tasks.remove(&id) {
                running.handle.abort();
                tracing::info!(adapter = %id, "stopping adapter (removed or reconfigured)");
            }
            // Health history is dropped with the task; a reconfigured feed is
            // effectively a new source and its old error counts would mislead.
            self.health.forget(&id);
        }

        for (id, feed) in desired {
            if self.tasks.contains_key(id) {
                continue;
            }
            tracing::info!(adapter = %id, url = %feed.url, "starting adapter");
            self.health.register(id);
            let handle = tokio::spawn(run_feed(
                feed.id.clone(),
                self.cfg.clone(),
                self.pipeline.clone(),
                self.health.clone(),
                self.client.clone(),
            ));
            self.tasks.insert(
                id.to_string(),
                Running {
                    handle,
                    feed: feed.clone(),
                },
            );
        }
    }

    pub fn running(&self) -> usize {
        self.tasks.len()
    }
}

/// One feed's independent lifecycle.
async fn run_feed(
    feed_id: String,
    cfg: ConfigHandle,
    pipeline: Arc<Pipeline>,
    health: Arc<HealthRegistry>,
    client: reqwest::Client,
) {
    let adapter = rss::RssAdapter::new(feed_id.clone());

    // Spread startup across the poll interval so twenty feeds do not all fire in
    // the same instant on boot and then stay in lockstep forever.
    let stagger = stagger_offset(&feed_id, cfg.load().ingest.default_poll_interval_secs);
    tracing::debug!(
        adapter = adapter.id(),
        stagger_ms = stagger.as_millis(),
        "adapter task started"
    );
    tokio::time::sleep(stagger).await;

    loop {
        let snapshot = cfg.load_full();
        let Some(feed) = snapshot.feed(&feed_id).cloned() else {
            tracing::info!(adapter = %feed_id, "feed removed from config, task exiting");
            return;
        };
        if !feed.enabled {
            tracing::info!(adapter = %feed_id, "feed disabled, task exiting");
            return;
        }

        match adapter.poll(&client, &snapshot).await {
            Ok(items) => {
                let count = items.len();
                health.record_success(&feed_id, count);
                let outcome = pipeline
                    .ingest(&feed_id, feed.tier, &feed.topics, items)
                    .await;
                if outcome.new > 0 || outcome.merged > 0 {
                    tracing::info!(
                        adapter = %feed_id,
                        items = count,
                        new = outcome.new,
                        merged = outcome.merged,
                        suppressed = outcome.suppressed,
                        "poll complete"
                    );
                } else {
                    tracing::debug!(adapter = %feed_id, items = count, "poll complete, nothing new");
                }
            }
            Err(err) => {
                health.record_error(&feed_id, &format!("{err:#}"));
                tracing::warn!(adapter = %feed_id, error = %format!("{err:#}"), "poll failed");
            }
        }

        let failures = health.consecutive_failures(&feed_id);
        let delay = if failures == 0 {
            snapshot.poll_interval(&feed)
        } else {
            backoff_delay(failures, &snapshot)
        };
        tokio::time::sleep(jitter(delay)).await;
    }
}

/// Exponential backoff, capped. Uses the failure streak rather than any state of
/// its own so it survives a config reload.
fn backoff_delay(consecutive_failures: u32, cfg: &Config) -> Duration {
    let exponent = consecutive_failures.saturating_sub(1).min(16);
    let secs = cfg
        .backoff
        .base_secs
        .saturating_mul(1u64 << exponent)
        .min(cfg.backoff.max_secs.max(cfg.backoff.base_secs));
    Duration::from_secs(secs.max(1))
}

/// +/-20% so feeds that fail together do not retry together forever.
fn jitter(base: Duration) -> Duration {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let factor = 0.8 + (nanos % 400) as f64 / 1000.0;
    base.mul_f64(factor)
}

fn stagger_offset(id: &str, interval_secs: u64) -> Duration {
    let hash = id
        .bytes()
        .fold(0u64, |acc, b| acc.wrapping_mul(31).wrapping_add(b as u64));
    Duration::from_millis(hash % (interval_secs.max(1) * 1000))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::*;

    fn cfg() -> Config {
        Config {
            service: ServiceConfig {
                bind: "127.0.0.1:0".into(),
                data_dir: ".".into(),
                config_reload_secs: 5,
            },
            ingest: IngestConfig {
                default_poll_interval_secs: 30,
                http_timeout_secs: 15,
                user_agent: "test".into(),
                backfill_hours: 12,
                resolve_redirects: false,
                redirect_timeout_secs: 4,
                recent_capacity: 100,
                reconcile_secs: 10,
            },
            dedup: DedupConfig {
                window_hours: 24,
                title_similarity: 0.9,
                token_jaccard: 0.75,
            },
            scoring: ScoringConfig {
                threshold: 0.6,
                weights: ScoringWeights {
                    source_tier: 0.3,
                    topic_match: 0.2,
                    ticker_match: 0.25,
                    hard_numbers: 0.1,
                    recency: 0.15,
                },
                recency_halflife_mins: 45.0,
            },
            backoff: BackoffConfig {
                base_secs: 5,
                max_secs: 600,
            },
            feeds: vec![],
            tickers: Default::default(),
            topics: Default::default(),
        }
    }

    #[test]
    fn backoff_grows_then_caps() {
        let c = cfg();
        assert_eq!(backoff_delay(1, &c), Duration::from_secs(5));
        assert_eq!(backoff_delay(2, &c), Duration::from_secs(10));
        assert_eq!(backoff_delay(4, &c), Duration::from_secs(40));
        assert_eq!(
            backoff_delay(30, &c),
            Duration::from_secs(600),
            "must cap, not overflow"
        );
    }

    #[test]
    fn jitter_stays_within_twenty_percent() {
        let base = Duration::from_secs(100);
        for _ in 0..50 {
            let j = jitter(base);
            assert!(
                j >= Duration::from_secs(80) && j <= Duration::from_secs(120),
                "{j:?}"
            );
        }
    }

    #[test]
    fn stagger_is_stable_per_id_and_within_the_interval() {
        assert_eq!(
            stagger_offset("nvidia-ir", 30),
            stagger_offset("nvidia-ir", 30)
        );
        assert!(stagger_offset("nvidia-ir", 30) < Duration::from_secs(30));
        assert_ne!(
            stagger_offset("nvidia-ir", 30),
            stagger_offset("apple-newsroom", 30)
        );
    }
}
