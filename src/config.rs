//! TOML configuration, split across four files so matching data and the impact
//! graph are separate from service wiring.
//!
//! Everything here is hot-reloaded: a background task stats the files and
//! swaps in a new [`Config`] on change. A file that fails to parse is logged
//! and ignored — the running config is never replaced with a broken one.

use crate::impact::ImpactConfig;
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

pub type ConfigHandle = Arc<ArcSwap<Config>>;

/// Wrap a loaded config in the hot-swappable handle every component reads from.
pub fn handle(cfg: Config) -> ConfigHandle {
    Arc::new(ArcSwap::from_pointee(cfg))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub service: ServiceConfig,
    pub ingest: IngestConfig,
    pub dedup: DedupConfig,
    pub scoring: ScoringConfig,
    pub backoff: BackoffConfig,
    /// Cross-story ticker acceleration. Defaulted for older configs.
    #[serde(default = "d_legacy_ignition")]
    pub ignition: IgnitionConfig,
    /// Opposing directional claims across distinct events. Older configs stay
    /// opted out until they add the explicit table.
    #[serde(default = "d_legacy_claim_collision")]
    pub claim_collision: ClaimCollisionConfig,
    #[serde(default)]
    pub feeds: Vec<FeedConfig>,
    #[serde(default)]
    pub filtered_feeds: Vec<FilteredFeedConfig>,
    #[serde(default)]
    pub truthsocial: Vec<TruthSocialConfig>,

    /// Loaded from tickers.toml, merged in at load time.
    #[serde(skip)]
    pub tickers: BTreeMap<String, Vec<String>>,
    /// Loaded from topics.toml, merged in at load time.
    #[serde(skip)]
    pub topics: BTreeMap<String, Vec<String>>,
    /// Loaded from impacts.toml, merged in at load time.
    #[serde(skip)]
    pub impacts: ImpactConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IgnitionConfig {
    #[serde(default = "d_true")]
    pub enabled: bool,
    #[serde(default = "d_ignition_window")]
    pub window_mins: i64,
    #[serde(default = "d_ignition_halflife")]
    pub half_life_mins: f64,
    #[serde(default = "d_ignition_events")]
    pub min_events: usize,
    #[serde(default = "d_ignition_sources")]
    pub min_sources: usize,
    #[serde(default = "d_ignition_alert")]
    pub alert_intensity: f64,
    #[serde(default = "d_ignition_evidence")]
    pub max_evidence: usize,
    #[serde(default = "d_ignition_signals")]
    pub max_signals: usize,
    #[serde(default = "d_true")]
    pub include_read_through: bool,
    #[serde(default = "d_ignition_inferred_weight")]
    pub inferred_weight: f64,
}

impl Default for IgnitionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            window_mins: d_ignition_window(),
            half_life_mins: d_ignition_halflife(),
            min_events: d_ignition_events(),
            min_sources: d_ignition_sources(),
            alert_intensity: d_ignition_alert(),
            max_evidence: d_ignition_evidence(),
            max_signals: d_ignition_signals(),
            include_read_through: true,
            inferred_weight: d_ignition_inferred_weight(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimCollisionConfig {
    #[serde(default = "d_true")]
    pub enabled: bool,
    #[serde(default = "d_collision_window")]
    pub window_mins: i64,
    #[serde(default = "d_collision_halflife")]
    pub half_life_mins: f64,
    #[serde(default = "d_collision_alert")]
    pub alert_confidence: f64,
    #[serde(default = "d_collision_results")]
    pub max_results: usize,
}

impl Default for ClaimCollisionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            window_mins: d_collision_window(),
            half_life_mins: d_collision_halflife(),
            alert_confidence: d_collision_alert(),
            max_results: d_collision_results(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceConfig {
    pub bind: String,
    pub data_dir: PathBuf,
    #[serde(default = "d_reload")]
    pub config_reload_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestConfig {
    #[serde(default = "d_poll")]
    pub default_poll_interval_secs: u64,
    #[serde(default = "d_timeout")]
    pub http_timeout_secs: u64,
    /// Default identity sent on outbound requests. Sources can override it in
    /// their headers; SEC EDGAR requires such an override with a real contact.
    pub user_agent: String,
    #[serde(default = "d_backfill")]
    pub backfill_hours: i64,
    #[serde(default = "d_true")]
    pub resolve_redirects: bool,
    #[serde(default = "d_redirect_timeout")]
    pub redirect_timeout_secs: u64,
    #[serde(default = "d_recent_cap")]
    pub recent_capacity: usize,
    /// How often the supervisor reconciles running adapter tasks against config.
    #[serde(default = "d_reconcile")]
    pub reconcile_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DedupConfig {
    #[serde(default = "d_dedup_window")]
    pub window_hours: i64,
    /// Jaro-Winkler similarity on normalized titles, above which two items are
    /// the same story.
    #[serde(default = "d_title_sim")]
    pub title_similarity: f64,
    /// Jaccard overlap on title token sets. Catches reordered/reworded headlines
    /// that string distance misses.
    #[serde(default = "d_jaccard")]
    pub token_jaccard: f64,
    /// Fuzzy title matches farther apart than this are treated as distinct news.
    #[serde(default = "d_dedup_time_delta")]
    pub max_time_delta_mins: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoringConfig {
    /// Events at or above this score set `alerted: true`. Everything is stored
    /// regardless.
    pub threshold: f64,
    pub weights: ScoringWeights,
    #[serde(default = "d_halflife")]
    pub recency_halflife_mins: f64,
    /// Topics that alert whenever they are fresh, regardless of numeric score.
    #[serde(default)]
    pub priority_topics: Vec<String>,
    /// Catalyst classes (see `catalyst::known_classes`) that alert whenever
    /// fresh, regardless of numeric score. A trading halt should wake the
    /// trader even from a source with no mapped ticker.
    #[serde(default)]
    pub priority_catalysts: Vec<String>,
    /// An old backfill item is useful history, but must never wake the trader.
    #[serde(default = "d_max_alert_age")]
    pub max_alert_age_mins: i64,
    /// Sources arriving within this many minutes of the first sighting count
    /// as corroboration momentum; a pickup hours later is archival, not signal.
    #[serde(default = "d_corroboration_window")]
    pub corroboration_window_mins: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoringWeights {
    pub source_tier: f64,
    pub topic_match: f64,
    pub ticker_match: f64,
    pub hard_numbers: f64,
    pub recency: f64,
    /// Weight of the detected catalyst class (guidance cut, M&A, halt, ...).
    /// Defaulted so a pre-catalyst config file keeps loading.
    #[serde(default = "d_w_catalyst")]
    pub catalyst: f64,
    /// Weight of multi-source corroboration momentum.
    #[serde(default = "d_w_corroboration")]
    pub corroboration: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackoffConfig {
    #[serde(default = "d_backoff_base")]
    pub base_secs: u64,
    #[serde(default = "d_backoff_max")]
    pub max_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeedConfig {
    pub id: String,
    pub url: String,
    /// 1 = primary (company IR, regulator, exchange), 2 = wire, 3 = trade press.
    #[serde(default = "d_tier")]
    pub tier: u8,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub poll_interval_secs: Option<u64>,
    #[serde(default = "d_true")]
    pub enabled: bool,
    /// Per-feed request headers, merged over the defaults.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

/// An RSS/Atom source whose broad stream is reduced to entries matching one
/// configured topic. This keeps high-volume world-news feeds out of the shared
/// pipeline unless they contain a signal the service was explicitly asked to
/// watch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FilteredFeedConfig {
    pub id: String,
    pub url: String,
    /// Topic key from topics.toml. Its aliases are the adapter's allow-list.
    pub filter_topic: String,
    /// 1 = primary, 2 = wire/broad news, 3 = trade press.
    #[serde(default = "d_tier")]
    pub tier: u8,
    /// Additional static source topics. The filter topic is added automatically.
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub poll_interval_secs: Option<u64>,
    #[serde(default = "d_true")]
    pub enabled: bool,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

/// A single Truth Social account, read through the Mastodon-compatible API the
/// platform is built on. See README "Truth Social" for what is and is not known
/// about this endpoint.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TruthSocialConfig {
    pub id: String,
    /// Handle without the leading `@`.
    pub account: String,
    #[serde(default = "d_truth_base")]
    pub base_url: String,
    /// Skips the `/accounts/lookup` call when set. Account ids are stable, so
    /// pinning one after the first successful probe saves a request per restart.
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default = "d_tier")]
    pub tier: u8,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub poll_interval_secs: Option<u64>,
    #[serde(default = "d_true")]
    pub enabled: bool,
    /// Name of the environment variable holding a bearer token. The token is
    /// never stored in config, so this file stays safe to commit.
    #[serde(default)]
    pub bearer_token_env: Option<String>,
    #[serde(default = "d_true")]
    pub exclude_replies: bool,
    /// Re-truths carry the boosted post's content and permalink.
    #[serde(default = "d_true")]
    pub include_reblogs: bool,
    #[serde(default = "d_status_limit")]
    pub limit: u32,
}

/// Everything the supervisor needs to run a source, independent of its kind.
#[derive(Debug, Clone)]
pub struct SourceMeta {
    pub tier: u8,
    pub topics: Vec<String>,
    pub poll_interval: std::time::Duration,
    pub enabled: bool,
}

fn d_true() -> bool {
    true
}
fn d_truth_base() -> String {
    "https://truthsocial.com".to_string()
}
fn d_status_limit() -> u32 {
    40
}
fn d_tier() -> u8 {
    2
}
fn d_reload() -> u64 {
    5
}
fn d_poll() -> u64 {
    30
}
fn d_timeout() -> u64 {
    15
}
fn d_backfill() -> i64 {
    12
}
fn d_redirect_timeout() -> u64 {
    4
}
fn d_recent_cap() -> usize {
    1000
}
fn d_reconcile() -> u64 {
    10
}
fn d_dedup_window() -> i64 {
    24
}
fn d_title_sim() -> f64 {
    0.90
}
fn d_jaccard() -> f64 {
    0.75
}
fn d_dedup_time_delta() -> i64 {
    360
}
fn d_halflife() -> f64 {
    45.0
}
fn d_max_alert_age() -> i64 {
    15
}
fn d_corroboration_window() -> i64 {
    30
}
fn d_w_catalyst() -> f64 {
    0.15
}
fn d_w_corroboration() -> f64 {
    0.10
}
fn d_backoff_base() -> u64 {
    5
}
fn d_backoff_max() -> u64 {
    600
}
fn d_ignition_window() -> i64 {
    45
}
fn d_ignition_halflife() -> f64 {
    45.0
}
fn d_ignition_events() -> usize {
    3
}
fn d_ignition_sources() -> usize {
    2
}
fn d_ignition_alert() -> f64 {
    0.65
}
fn d_ignition_evidence() -> usize {
    5
}
fn d_ignition_signals() -> usize {
    3
}
fn d_ignition_inferred_weight() -> f64 {
    0.65
}
/// An older config that has no `[ignition]` block must not silently acquire a
/// new alert path on upgrade. The shipped config opts in explicitly.
fn d_legacy_ignition() -> IgnitionConfig {
    IgnitionConfig {
        enabled: false,
        ..IgnitionConfig::default()
    }
}
fn d_collision_window() -> i64 {
    240
}
fn d_collision_halflife() -> f64 {
    120.0
}
fn d_collision_alert() -> f64 {
    0.55
}
fn d_collision_results() -> usize {
    3
}
fn d_legacy_claim_collision() -> ClaimCollisionConfig {
    ClaimCollisionConfig {
        enabled: false,
        ..ClaimCollisionConfig::default()
    }
}

/// The four files that make up a configuration.
#[derive(Debug, Clone)]
pub struct ConfigPaths {
    pub main: PathBuf,
    pub tickers: PathBuf,
    pub topics: PathBuf,
    pub impacts: PathBuf,
}

impl ConfigPaths {
    pub fn from_main(main: impl AsRef<Path>) -> Self {
        let main = main.as_ref().to_path_buf();
        let dir = main.parent().unwrap_or(Path::new(".")).to_path_buf();
        Self {
            tickers: dir.join("tickers.toml"),
            topics: dir.join("topics.toml"),
            impacts: dir.join("impacts.toml"),
            main,
        }
    }

    fn all(&self) -> [&Path; 4] {
        [&self.main, &self.tickers, &self.topics, &self.impacts]
    }

    /// Fingerprint used to detect edits. Missing files fingerprint as absent
    /// rather than erroring, so creating tickers.toml later still triggers a reload.
    pub fn fingerprint(&self) -> Vec<Option<SystemTime>> {
        self.all()
            .iter()
            .map(|p| std::fs::metadata(p).and_then(|m| m.modified()).ok())
            .collect()
    }
}

#[derive(Debug, Deserialize)]
struct KeywordFile {
    #[serde(flatten)]
    entries: BTreeMap<String, Vec<String>>,
}

pub fn load(paths: &ConfigPaths) -> Result<Config> {
    let text = std::fs::read_to_string(&paths.main)
        .with_context(|| format!("reading {}", paths.main.display()))?;
    let mut cfg: Config =
        toml::from_str(&text).with_context(|| format!("parsing {}", paths.main.display()))?;

    cfg.tickers = load_keyword_file(&paths.tickers, "tickers")?;
    cfg.topics = load_keyword_file(&paths.topics, "topics")?;
    cfg.impacts = load_impact_file(&paths.impacts)?;

    validate(&cfg)?;
    Ok(cfg)
}

fn load_impact_file(path: &Path) -> Result<ImpactConfig> {
    if !path.exists() {
        return Ok(ImpactConfig::default());
    }
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

/// Both keyword files use the same shape: `[section]` then `KEY = ["alias", ...]`.
/// An absent file is not an error — it just means no mappings.
fn load_keyword_file(path: &Path, section: &str) -> Result<BTreeMap<String, Vec<String>>> {
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let parsed: BTreeMap<String, KeywordFile> =
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    Ok(parsed
        .get(section)
        .map(|f| f.entries.clone())
        .unwrap_or_default())
}

fn validate(cfg: &Config) -> Result<()> {
    // Ids are shared across every source kind: they key health rows, dedup
    // provenance and the supervisor's task table.
    let mut seen = std::collections::HashSet::new();
    for feed in &cfg.feeds {
        anyhow::ensure!(
            seen.insert(feed.id.as_str()),
            "duplicate source id {:?} — ids must be unique, they key health and dedup state",
            feed.id
        );
        url::Url::parse(&feed.url)
            .with_context(|| format!("feed {:?} has an unparseable url {:?}", feed.id, feed.url))?;
    }
    for feed in &cfg.filtered_feeds {
        anyhow::ensure!(
            seen.insert(feed.id.as_str()),
            "duplicate source id {:?} — ids must be unique, they key health and dedup state",
            feed.id
        );
        url::Url::parse(&feed.url).with_context(|| {
            format!(
                "filtered feed {:?} has an unparseable url {:?}",
                feed.id, feed.url
            )
        })?;
        anyhow::ensure!(
            cfg.topics.contains_key(&feed.filter_topic),
            "filtered feed {:?} references unknown topic {:?}",
            feed.id,
            feed.filter_topic
        );
        anyhow::ensure!(
            cfg.topics
                .get(&feed.filter_topic)
                .is_some_and(|aliases| aliases.iter().any(|alias| !alias.trim().is_empty())),
            "filtered feed {:?} topic {:?} has no usable keywords",
            feed.id,
            feed.filter_topic
        );
    }
    for account in &cfg.truthsocial {
        anyhow::ensure!(
            seen.insert(account.id.as_str()),
            "duplicate source id {:?} — ids must be unique, they key health and dedup state",
            account.id
        );
        url::Url::parse(&account.base_url).with_context(|| {
            format!(
                "truthsocial {:?} has an unparseable base_url {:?}",
                account.id, account.base_url
            )
        })?;
        anyhow::ensure!(
            !account.account.trim().is_empty(),
            "truthsocial {:?} has an empty account handle",
            account.id
        );
    }
    anyhow::ensure!(
        (0.0..=1.0).contains(&cfg.scoring.threshold),
        "scoring.threshold must be within 0.0..=1.0, got {}",
        cfg.scoring.threshold
    );
    let w = &cfg.scoring.weights;
    let total = w.source_tier
        + w.topic_match
        + w.ticker_match
        + w.hard_numbers
        + w.recency
        + w.catalyst
        + w.corroboration;
    anyhow::ensure!(
        total > 0.0,
        "scoring weights sum to zero — every event would score 0"
    );
    anyhow::ensure!(
        cfg.dedup.max_time_delta_mins >= 0,
        "dedup.max_time_delta_mins must be non-negative"
    );
    anyhow::ensure!(
        cfg.scoring.max_alert_age_mins >= 0,
        "scoring.max_alert_age_mins must be non-negative"
    );
    for topic in &cfg.scoring.priority_topics {
        anyhow::ensure!(
            cfg.topics.contains_key(topic),
            "scoring.priority_topics references unknown topic {topic:?}"
        );
    }
    for class in &cfg.scoring.priority_catalysts {
        anyhow::ensure!(
            crate::catalyst::is_known_class(class),
            "scoring.priority_catalysts references unknown catalyst class {class:?} — known: {}",
            crate::catalyst::known_classes().join(", ")
        );
    }
    anyhow::ensure!(
        (1..=3).contains(&cfg.impacts.max_hops),
        "impacts.max_hops must be within 1..=3, got {}",
        cfg.impacts.max_hops
    );
    anyhow::ensure!(
        (0.0..=1.0).contains(&cfg.impacts.min_confidence),
        "impacts.min_confidence must be within 0.0..=1.0, got {}",
        cfg.impacts.min_confidence
    );
    anyhow::ensure!(
        (0.0..=1.0).contains(&cfg.impacts.hop_decay),
        "impacts.hop_decay must be within 0.0..=1.0, got {}",
        cfg.impacts.hop_decay
    );
    anyhow::ensure!(
        cfg.impacts.max_results > 0,
        "impacts.max_results must be positive"
    );
    let mut impact_edges = std::collections::HashSet::new();
    for edge in &cfg.impacts.relationships {
        anyhow::ensure!(
            cfg.tickers.contains_key(&edge.from),
            "impact edge references unknown from ticker {:?}",
            edge.from
        );
        anyhow::ensure!(
            cfg.tickers.contains_key(&edge.to),
            "impact edge references unknown to ticker {:?}",
            edge.to
        );
        anyhow::ensure!(
            edge.from != edge.to,
            "impact edge cannot point {:?} to itself",
            edge.from
        );
        anyhow::ensure!(
            !edge.relationship.trim().is_empty(),
            "impact edge {:?} -> {:?} has an empty relationship",
            edge.from,
            edge.to
        );
        anyhow::ensure!(
            (0.0..=1.0).contains(&edge.confidence),
            "impact edge {:?} -> {:?} confidence must be within 0.0..=1.0",
            edge.from,
            edge.to
        );
        anyhow::ensure!(
            impact_edges.insert((&edge.from, &edge.to, &edge.relationship)),
            "duplicate impact edge {:?} -> {:?} ({:?})",
            edge.from,
            edge.to,
            edge.relationship
        );
        for class in &edge.catalysts {
            anyhow::ensure!(
                crate::catalyst::is_known_class(class),
                "impact edge {:?} -> {:?} references unknown catalyst {:?}",
                edge.from,
                edge.to,
                class
            );
        }
    }
    anyhow::ensure!(
        cfg.scoring.corroboration_window_mins >= 0,
        "scoring.corroboration_window_mins must be non-negative"
    );
    anyhow::ensure!(
        cfg.ignition.window_mins > 0,
        "ignition.window_mins must be positive"
    );
    anyhow::ensure!(
        cfg.ignition.half_life_mins > 0.0,
        "ignition.half_life_mins must be positive"
    );
    anyhow::ensure!(
        cfg.ignition.min_events >= 2,
        "ignition.min_events must be at least 2"
    );
    anyhow::ensure!(
        cfg.ignition.min_sources >= 2,
        "ignition.min_sources must be at least 2"
    );
    anyhow::ensure!(
        (0.0..=1.0).contains(&cfg.ignition.alert_intensity),
        "ignition.alert_intensity must be within 0.0..=1.0"
    );
    anyhow::ensure!(
        cfg.ignition.max_evidence > 0,
        "ignition.max_evidence must be positive"
    );
    anyhow::ensure!(
        cfg.ignition.max_signals > 0,
        "ignition.max_signals must be positive"
    );
    anyhow::ensure!(
        (0.0..=1.0).contains(&cfg.ignition.inferred_weight),
        "ignition.inferred_weight must be within 0.0..=1.0"
    );
    anyhow::ensure!(
        cfg.claim_collision.window_mins > 0,
        "claim_collision.window_mins must be positive"
    );
    anyhow::ensure!(
        cfg.claim_collision.half_life_mins > 0.0,
        "claim_collision.half_life_mins must be positive"
    );
    anyhow::ensure!(
        (0.0..=1.0).contains(&cfg.claim_collision.alert_confidence),
        "claim_collision.alert_confidence must be within 0.0..=1.0"
    );
    anyhow::ensure!(
        cfg.claim_collision.max_results > 0,
        "claim_collision.max_results must be positive"
    );
    Ok(())
}

impl Config {
    pub fn poll_interval(&self, feed: &FeedConfig) -> std::time::Duration {
        std::time::Duration::from_secs(
            feed.poll_interval_secs
                .unwrap_or(self.ingest.default_poll_interval_secs)
                .max(1),
        )
    }

    pub fn feed(&self, id: &str) -> Option<&FeedConfig> {
        self.feeds.iter().find(|f| f.id == id)
    }

    pub fn filtered_feed(&self, id: &str) -> Option<&FilteredFeedConfig> {
        self.filtered_feeds.iter().find(|f| f.id == id)
    }

    pub fn truthsocial(&self, id: &str) -> Option<&TruthSocialConfig> {
        self.truthsocial.iter().find(|t| t.id == id)
    }

    fn interval(&self, override_secs: Option<u64>) -> std::time::Duration {
        std::time::Duration::from_secs(
            override_secs
                .unwrap_or(self.ingest.default_poll_interval_secs)
                .max(1),
        )
    }

    /// Kind-agnostic view of a source, so the supervisor loop does not branch on
    /// adapter type on every iteration.
    pub fn source_meta(&self, id: &str) -> Option<SourceMeta> {
        if let Some(feed) = self.feed(id) {
            return Some(SourceMeta {
                tier: feed.tier,
                topics: feed.topics.clone(),
                poll_interval: self.interval(feed.poll_interval_secs),
                enabled: feed.enabled,
            });
        }
        if let Some(feed) = self.filtered_feed(id) {
            let mut topics = feed.topics.clone();
            if !topics.contains(&feed.filter_topic) {
                topics.push(feed.filter_topic.clone());
            }
            return Some(SourceMeta {
                tier: feed.tier,
                topics,
                poll_interval: self.interval(feed.poll_interval_secs),
                enabled: feed.enabled,
            });
        }
        let account = self.truthsocial(id)?;
        Some(SourceMeta {
            tier: account.tier,
            topics: account.topics.clone(),
            poll_interval: self.interval(account.poll_interval_secs),
            enabled: account.enabled,
        })
    }
}
