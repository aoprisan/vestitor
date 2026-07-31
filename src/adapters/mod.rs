//! Adapter interface and the supervisor that runs one independent task per
//! source.
//!
//! Isolation is the whole point: a task owns its own poll interval, its own
//! backoff, and its own errors. A source that starts 500ing, hangs, or serves
//! garbage affects nothing but its own task and its own /health row.

pub mod filtered_rss;
pub mod rss;
pub mod truthsocial;

use crate::config::{Config, ConfigHandle, FeedConfig, FilteredFeedConfig, TruthSocialConfig};
use crate::event::RawItem;
use crate::health::HealthRegistry;
use crate::pipeline::Pipeline;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::task::JoinHandle;

/// A failed poll, and whether retrying could ever help.
///
/// The distinction matters operationally: a bad token or a withdrawn endpoint
/// retried every 30 seconds looks exactly like a flapping network, and buries
/// the one error the operator actually needs to read.
#[derive(Debug)]
pub struct PollError {
    pub error: anyhow::Error,
    pub permanent: bool,
}

impl<E: Into<anyhow::Error>> From<E> for PollError {
    fn from(error: E) -> Self {
        Self {
            error: error.into(),
            permanent: false,
        }
    }
}

/// Mark an error as needing operator action rather than another retry.
pub fn permanent(error: anyhow::Error) -> PollError {
    PollError {
        error,
        permanent: true,
    }
}

#[async_trait]
pub trait Adapter: Send + Sync {
    fn id(&self) -> &str;
    /// Fetch and parse. No scoring, no dedup, no persistence — the pipeline owns
    /// all of that so every source is treated identically.
    async fn poll(&self, client: &reqwest::Client, cfg: &Config)
    -> Result<Vec<RawItem>, PollError>;
}

/// A configured source, whatever its kind. Compared by value so the supervisor
/// can tell a reconfigured source from an unchanged one.
#[derive(Debug, Clone, PartialEq)]
pub enum SourceSpec {
    Rss(FeedConfig),
    FilteredRss(FilteredFeedConfig),
    TruthSocial(TruthSocialConfig),
}

impl SourceSpec {
    pub fn id(&self) -> &str {
        match self {
            SourceSpec::Rss(f) => &f.id,
            SourceSpec::FilteredRss(f) => &f.id,
            SourceSpec::TruthSocial(t) => &t.id,
        }
    }

    pub fn enabled(&self) -> bool {
        match self {
            SourceSpec::Rss(f) => f.enabled,
            SourceSpec::FilteredRss(f) => f.enabled,
            SourceSpec::TruthSocial(t) => t.enabled,
        }
    }

    pub fn kind(&self) -> SourceKind {
        match self {
            SourceSpec::Rss(_) => SourceKind::Rss,
            SourceSpec::FilteredRss(_) => SourceKind::FilteredRss,
            SourceSpec::TruthSocial(_) => SourceKind::TruthSocial,
        }
    }

    /// Human-readable target, for logs and the probe table.
    pub fn target(&self) -> String {
        match self {
            SourceSpec::Rss(f) => f.url.clone(),
            SourceSpec::FilteredRss(f) => f.url.clone(),
            SourceSpec::TruthSocial(t) => format!("{}/@{}", t.base_url, t.account),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceKind {
    Rss,
    FilteredRss,
    TruthSocial,
}

impl SourceKind {
    fn build(self, id: String) -> Box<dyn Adapter> {
        match self {
            SourceKind::Rss => Box::new(rss::RssAdapter::new(id)),
            SourceKind::FilteredRss => Box::new(filtered_rss::FilteredRssAdapter::new(id)),
            SourceKind::TruthSocial => Box::new(truthsocial::TruthSocialAdapter::new(id)),
        }
    }
}

/// Every configured source, in a stable order, regardless of kind.
pub fn source_specs(cfg: &Config) -> Vec<SourceSpec> {
    cfg.feeds
        .iter()
        .cloned()
        .map(SourceSpec::Rss)
        .chain(
            cfg.filtered_feeds
                .iter()
                .cloned()
                .map(SourceSpec::FilteredRss),
        )
        .chain(cfg.truthsocial.iter().cloned().map(SourceSpec::TruthSocial))
        .collect()
}

struct Running {
    handle: JoinHandle<()>,
    /// The config this task was started with; a change means restart it.
    spec: SourceSpec,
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

    /// Bring running tasks in line with config: start added sources, stop removed
    /// or disabled ones, restart changed ones. Called on a timer, so editing
    /// vestitor.toml adds or drops a source without a process restart.
    pub fn reconcile(&mut self) {
        let cfg = self.cfg.load_full();
        let desired: HashMap<String, SourceSpec> = source_specs(&cfg)
            .into_iter()
            .filter(|s| s.enabled())
            .map(|s| (s.id().to_string(), s))
            .collect();

        let stale: Vec<String> = self
            .tasks
            .iter()
            .filter(|(id, running)| desired.get(*id).is_none_or(|spec| *spec != running.spec))
            .map(|(id, _)| id.clone())
            .collect();

        for id in stale {
            if let Some(running) = self.tasks.remove(&id) {
                running.handle.abort();
                tracing::info!(source = %id, "stopping source (removed or reconfigured)");
            }
            // Health history is dropped with the task; a reconfigured source is
            // effectively a new one and its old error counts would mislead.
            self.health.forget(&id);
        }

        for (id, spec) in desired {
            if self.tasks.contains_key(&id) {
                continue;
            }
            tracing::info!(source = %id, target = %spec.target(), "starting source");
            self.health.register(&id);
            let handle = tokio::spawn(run_source(
                id.clone(),
                spec.kind(),
                self.cfg.clone(),
                self.pipeline.clone(),
                self.health.clone(),
                self.client.clone(),
            ));
            self.tasks.insert(id, Running { handle, spec });
        }
    }

    pub fn running(&self) -> usize {
        self.tasks.len()
    }
}

/// One source's independent lifecycle.
async fn run_source(
    id: String,
    kind: SourceKind,
    cfg: ConfigHandle,
    pipeline: Arc<Pipeline>,
    health: Arc<HealthRegistry>,
    client: reqwest::Client,
) {
    // Built once and kept for the life of the task: adapters hold per-source
    // state (conditional-GET validators, account ids, status cursors).
    let adapter = kind.build(id.clone());

    // Spread startup across the poll interval so twenty sources do not all fire
    // in the same instant on boot and then stay in lockstep forever.
    let stagger = stagger_offset(&id, cfg.load().ingest.default_poll_interval_secs);
    tracing::debug!(
        source = adapter.id(),
        stagger_ms = stagger.as_millis(),
        "source task started"
    );
    tokio::time::sleep(stagger).await;

    loop {
        let snapshot = cfg.load_full();
        let Some(meta) = snapshot.source_meta(&id) else {
            tracing::info!(source = %id, "source removed from config, task exiting");
            return;
        };
        if !meta.enabled {
            tracing::info!(source = %id, "source disabled, task exiting");
            return;
        }

        let mut permanent_failure = false;
        match adapter.poll(&client, &snapshot).await {
            Ok(items) => {
                let count = items.len();
                health.record_success(&id, count);
                let outcome = pipeline.ingest(&id, meta.tier, &meta.topics, items).await;
                if outcome.new > 0 || outcome.merged > 0 {
                    tracing::info!(
                        source = %id,
                        items = count,
                        new = outcome.new,
                        merged = outcome.merged,
                        suppressed = outcome.suppressed,
                        "poll complete"
                    );
                } else {
                    tracing::debug!(source = %id, items = count, "poll complete, nothing new");
                }
            }
            Err(err) => {
                permanent_failure = err.permanent;
                let message = format!("{:#}", err.error);
                health.record_error(&id, &message);
                if permanent_failure {
                    // Logged at error, not warn: this one will not fix itself.
                    tracing::error!(
                        source = %id,
                        error = %message,
                        "poll failed permanently, backing off to the maximum interval until config changes"
                    );
                } else {
                    tracing::warn!(source = %id, error = %message, "poll failed");
                }
            }
        }

        let failures = health.consecutive_failures(&id);
        let delay = if permanent_failure {
            Duration::from_secs(snapshot.backoff.max_secs.max(1))
        } else if failures == 0 {
            meta.poll_interval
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

/// +/-20% so sources that fail together do not retry together forever.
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
                max_time_delta_mins: 360,
            },
            scoring: ScoringConfig {
                threshold: 0.62,
                weights: ScoringWeights {
                    source_tier: 0.3,
                    topic_match: 0.2,
                    ticker_match: 0.25,
                    hard_numbers: 0.1,
                    recency: 0.15,
                    catalyst: 0.15,
                    corroboration: 0.10,
                },
                recency_halflife_mins: 45.0,
                priority_topics: vec![],
                priority_catalysts: vec![],
                max_alert_age_mins: 15,
                corroboration_window_mins: 30,
            },
            backoff: BackoffConfig {
                base_secs: 5,
                max_secs: 600,
            },
            ignition: IgnitionConfig::default(),
            claim_collision: ClaimCollisionConfig::default(),
            feeds: vec![],
            filtered_feeds: vec![],
            truthsocial: vec![],
            tickers: Default::default(),
            topics: Default::default(),
            impacts: Default::default(),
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

    #[test]
    fn errors_default_to_transient_and_are_marked_permanent_explicitly() {
        let transient = PollError::from(anyhow::anyhow!("connection reset"));
        assert!(!transient.permanent);
        assert!(permanent(anyhow::anyhow!("bad token")).permanent);
    }

    fn truth(id: &str, account: &str) -> TruthSocialConfig {
        TruthSocialConfig {
            id: id.into(),
            account: account.into(),
            base_url: "https://truthsocial.com".into(),
            account_id: None,
            tier: 1,
            topics: vec![],
            poll_interval_secs: None,
            enabled: true,
            bearer_token_env: None,
            exclude_replies: true,
            include_reblogs: true,
            limit: 40,
        }
    }

    #[test]
    fn source_specs_cover_every_kind_and_expose_a_uniform_identity() {
        let mut c = cfg();
        c.feeds.push(FeedConfig {
            id: "nvidia".into(),
            url: "https://example.com/rss".into(),
            tier: 1,
            topics: vec![],
            poll_interval_secs: None,
            enabled: true,
            headers: Default::default(),
        });
        c.filtered_feeds.push(FilteredFeedConfig {
            id: "world-filter".into(),
            url: "https://example.com/world.xml".into(),
            filter_topic: "hormuz".into(),
            tier: 2,
            topics: vec![],
            poll_interval_secs: Some(60),
            enabled: true,
            headers: Default::default(),
        });
        c.truthsocial.push(truth("truth-acct", "someone"));

        let specs = source_specs(&c);
        assert_eq!(specs.len(), 3);
        assert_eq!(specs[0].kind(), SourceKind::Rss);
        assert_eq!(specs[1].kind(), SourceKind::FilteredRss);
        assert_eq!(specs[2].kind(), SourceKind::TruthSocial);
        assert_eq!(specs[2].id(), "truth-acct");
        assert_eq!(specs[2].target(), "https://truthsocial.com/@someone");
    }

    #[test]
    fn source_meta_is_kind_agnostic() {
        let mut c = cfg();
        c.filtered_feeds.push(FilteredFeedConfig {
            id: "world-filter".into(),
            url: "https://example.com/world.xml".into(),
            filter_topic: "hormuz".into(),
            tier: 2,
            topics: vec!["shipping".into()],
            poll_interval_secs: Some(60),
            enabled: true,
            headers: Default::default(),
        });
        c.truthsocial.push(TruthSocialConfig {
            poll_interval_secs: Some(15),
            tier: 1,
            topics: vec!["politics".into()],
            ..truth("truth-acct", "someone")
        });

        let meta = c.source_meta("truth-acct").unwrap();
        assert_eq!(meta.tier, 1);
        assert_eq!(meta.poll_interval, Duration::from_secs(15));
        assert!(meta.enabled);
        assert_eq!(meta.topics, vec!["politics".to_string()]);

        let filtered = c.source_meta("world-filter").unwrap();
        assert_eq!(filtered.tier, 2);
        assert_eq!(filtered.poll_interval, Duration::from_secs(60));
        assert_eq!(
            filtered.topics,
            vec!["shipping".to_string(), "hormuz".to_string()]
        );
        assert!(c.source_meta("nope").is_none());
    }
}
