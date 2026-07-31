//! End-to-end tests for adapter 1.
//!
//! These drive the real RSS adapter over real HTTP against a local test server,
//! through the real pipeline, onto real JSONL and the real axum routes. The only
//! thing standing in for production is the feed body itself.
//!
//! To be explicit about a rule this project takes seriously: the *running*
//! service never manufactures an event. These fixtures exist so the ingestion
//! path can be proven correct offline; they are not reachable from `just run`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use vestitor::adapters::Adapter;
use vestitor::adapters::rss::RssAdapter;
use vestitor::bus::Bus;
use vestitor::config::{self, Config, ConfigPaths};
use vestitor::event::{Event, RawItem};
use vestitor::health::HealthRegistry;
use vestitor::pipeline::{Outcome, Pipeline};
use vestitor::store::Store;

/// An RSS 2.0 body with items timestamped now, so they fall inside the backfill
/// window the way live entries would.
fn feed_body(items: &[(&str, &str)]) -> String {
    let now = chrono::Utc::now().to_rfc2822();
    let entries: String = items
        .iter()
        .map(|(title, path)| {
            format!(
                r#"<item>
                     <title>{title}</title>
                     <link>{path}</link>
                     <description>&lt;p&gt;Full statement from the company.&lt;/p&gt;</description>
                     <pubDate>{now}</pubDate>
                   </item>"#
            )
        })
        .collect();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Test Newsroom</title><link>http://localhost/</link>
{entries}
</channel></rss>"#
    )
}

async fn serve_feed(body: String) -> String {
    let app = axum::Router::new().route(
        "/feed.xml",
        axum::routing::get(move || {
            let body = body.clone();
            async move {
                (
                    [(axum::http::header::CONTENT_TYPE, "application/rss+xml")],
                    body,
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://127.0.0.1:{}/feed.xml", addr.port())
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vestitor-it-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("config")).unwrap();
    std::fs::create_dir_all(dir.join("data")).unwrap();
    dir
}

/// Writes a real three-file configuration and loads it through the real loader,
/// so config parsing is covered too.
fn write_config(dir: &Path, feeds: &[(&str, &str, u8)]) -> Config {
    let feed_blocks: String = feeds
        .iter()
        .map(|(id, url, tier)| {
            format!(
                "\n[[feeds]]\nid = \"{id}\"\nurl = \"{url}\"\ntier = {tier}\ntopics = [\"semis\"]\n"
            )
        })
        .collect();

    std::fs::write(
        dir.join("config/vestitor.toml"),
        format!(
            r#"
[service]
bind = "127.0.0.1:0"
data_dir = "{data}"

[ingest]
default_poll_interval_secs = 30
user_agent = "vestitor-test"
backfill_hours = 12
resolve_redirects = false
recent_capacity = 100

[dedup]
window_hours = 24
title_similarity = 0.90
token_jaccard = 0.75
max_time_delta_mins = 360

[scoring]
threshold = 0.62
recency_halflife_mins = 45.0
priority_topics = ["hormuz"]
max_alert_age_mins = 15

[scoring.weights]
source_tier = 0.30
topic_match = 0.20
ticker_match = 0.25
hard_numbers = 0.10
recency = 0.15

[backoff]
base_secs = 5
max_secs = 600

[ignition]
enabled = true

[claim_collision]
enabled = true
{feed_blocks}"#,
            data = dir.join("data").display(),
        ),
    )
    .unwrap();

    std::fs::write(
        dir.join("config/tickers.toml"),
        "[tickers]\nNVDA = [\"nvidia\"]\nMU = [\"micron\"]\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("config/topics.toml"),
        "[topics]\nsemis = [\"semiconductor\", \"hbm\"]\nhormuz = [\"hormuz\", \"strait of hormuz\"]\n",
    )
    .unwrap();

    config::load(&ConfigPaths::from_main(dir.join("config/vestitor.toml"))).unwrap()
}

/// A client that ignores any ambient proxy environment, so the test talks to the
/// local server directly.
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("vestitor-test")
        .no_proxy()
        .build()
        .unwrap()
}

struct Harness {
    dir: PathBuf,
    pipeline: Arc<Pipeline>,
    bus: Arc<Bus>,
    health: Arc<HealthRegistry>,
    cfg: config::ConfigHandle,
}

impl Harness {
    fn new(dir: PathBuf, cfg: Config) -> Self {
        let store = Arc::new(Store::new(dir.join("data")).unwrap());
        let bus = Arc::new(Bus::new(cfg.ingest.recent_capacity));
        let health = Arc::new(HealthRegistry::new());
        let cfg = config::handle(cfg);
        let pipeline = Arc::new(Pipeline::new(
            cfg.clone(),
            store,
            bus.clone(),
            health.clone(),
            client(),
        ));
        Self {
            dir,
            pipeline,
            bus,
            health,
            cfg,
        }
    }

    async fn poll_once(&self, feed_id: &str) -> Outcome {
        let snapshot = self.cfg.load_full();
        let feed = snapshot.feed(feed_id).unwrap().clone();
        let adapter = RssAdapter::new(feed_id.to_string());
        let items = adapter.poll(&client(), &snapshot).await.unwrap();
        self.pipeline
            .ingest(feed_id, feed.tier, &feed.topics, items)
            .await
    }

    fn jsonl_lines(&self) -> Vec<Event> {
        let mut events = Vec::new();
        for entry in std::fs::read_dir(self.dir.join("data")).unwrap() {
            let text = std::fs::read_to_string(entry.unwrap().path()).unwrap();
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                events.push(serde_json::from_str::<Event>(line).unwrap());
            }
        }
        events
    }
}

#[tokio::test]
async fn a_real_feed_flows_end_to_end_and_lands_on_disk_scored_and_tagged() {
    let dir = scratch("e2e");
    let url = serve_feed(feed_body(&[
        (
            "Nvidia raises fourth-quarter revenue guidance to $37 billion",
            "/news/nvda-guidance",
        ),
        (
            "Micron begins volume shipment of HBM memory",
            "/news/mu-hbm",
        ),
    ]))
    .await;
    let cfg = write_config(&dir, &[("test-newsroom", &url, 1)]);
    let harness = Harness::new(dir.clone(), cfg);

    let outcome = harness.poll_once("test-newsroom").await;
    assert_eq!(outcome.new, 2, "both items are new on the first poll");
    assert_eq!(outcome.merged, 0);

    let events = harness.bus.recent(10);
    assert_eq!(events.len(), 2);

    let nvda = events
        .iter()
        .find(|e| e.tickers.contains(&"NVDA".into()))
        .unwrap();
    assert!(
        nvda.topics.contains(&"semis".to_string()),
        "feed topic applied"
    );
    assert_eq!(nvda.source, "test-newsroom");
    assert!(
        nvda.canonical_url.ends_with("/news/nvda-guidance"),
        "relative link resolved against the feed url: {}",
        nvda.canonical_url
    );
    assert!(nvda.ts_published.is_some());
    assert_eq!(nvda.sources.len(), 1);
    assert!(
        !nvda.raw_text.is_empty(),
        "description decoded into raw_text"
    );
    // Tier 1 + ticker + topic + "$37 billion" clears the configured threshold.
    assert!(nvda.alerted, "score {} should have alerted", nvda.score);
    assert!(nvda.score_parts.contains_key("hard_numbers"));

    let mu = events
        .iter()
        .find(|e| e.tickers.contains(&"MU".into()))
        .unwrap();
    assert!(
        mu.topics.contains(&"semis".to_string()),
        "'hbm' keyword matched the semis topic"
    );

    // Everything is persisted regardless of whether it alerted.
    let persisted = harness.jsonl_lines();
    assert_eq!(persisted.len(), 2);

    // Latency was measured, not assumed.
    let (p50, _p95, samples) = harness.health.overall_latency();
    assert_eq!(samples, 2);
    assert!(p50.unwrap() >= 0.0);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn repolling_the_same_feed_emits_nothing_new() {
    let dir = scratch("steady");
    let url = serve_feed(feed_body(&[(
        "Nvidia raises fourth-quarter revenue guidance to $37 billion",
        "/news/nvda-guidance",
    )]))
    .await;
    let cfg = write_config(&dir, &[("test-newsroom", &url, 1)]);
    let harness = Harness::new(dir.clone(), cfg);

    assert_eq!(harness.poll_once("test-newsroom").await.new, 1);

    let second = harness.poll_once("test-newsroom").await;
    assert_eq!(
        second.new, 0,
        "a feed re-serving its window must not re-emit"
    );
    assert_eq!(second.merged, 0);
    assert_eq!(second.suppressed, 1);
    assert_eq!(
        harness.jsonl_lines().len(),
        1,
        "no duplicate record written"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_restart_does_not_spam_previously_seen_events() {
    let dir = scratch("restart");
    let url = serve_feed(feed_body(&[
        (
            "Nvidia raises fourth-quarter revenue guidance to $37 billion",
            "/news/nvda-guidance",
        ),
        (
            "Micron begins volume shipment of HBM memory",
            "/news/mu-hbm",
        ),
    ]))
    .await;
    let cfg = write_config(&dir, &[("test-newsroom", &url, 1)]);

    // First process: ingests both items.
    let first = Harness::new(dir.clone(), cfg.clone());
    assert_eq!(first.poll_once("test-newsroom").await.new, 2);
    drop(first);

    // Second process over the same data dir: rebuild state from JSONL, then poll
    // the same still-populated feed.
    let restarted = Harness::new(dir.clone(), cfg);
    let loaded = restarted.pipeline.load_backfill().await.unwrap();
    assert_eq!(loaded, 2, "backfill rebuilt the dedup index from disk");

    let outcome = restarted.poll_once("test-newsroom").await;
    assert_eq!(outcome.new, 0, "restart must not re-alert on known events");
    assert_eq!(outcome.suppressed, 2);
    assert_eq!(
        restarted.jsonl_lines().len(),
        2,
        "restart must not duplicate records on disk"
    );
    // /recent is still useful immediately after the restart.
    assert_eq!(restarted.bus.recent(10).len(), 2);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_same_story_from_two_sources_is_one_event_with_both_attached() {
    let dir = scratch("dedup");
    // Same story, different outlet: reworded headline, different host and path.
    let wire_a = serve_feed(feed_body(&[(
        "Nvidia raises fourth-quarter revenue guidance to $37 billion",
        "/news/nvda-guidance",
    )]))
    .await;
    let wire_b = serve_feed(feed_body(&[(
        "Nvidia raises fourth quarter revenue guidance to $37 billion",
        "/story/nvidia-guidance-raise",
    )]))
    .await;

    let cfg = write_config(&dir, &[("wire-a", &wire_a, 2), ("wire-b", &wire_b, 1)]);
    let harness = Harness::new(dir.clone(), cfg);

    let a = harness.poll_once("wire-a").await;
    assert_eq!(a.new, 1);
    let first_score = harness.bus.recent(1)[0].score;

    let b = harness.poll_once("wire-b").await;
    assert_eq!(b.new, 0, "the second wire must not create a second event");
    assert_eq!(b.merged, 1);

    let events = harness.bus.recent(10);
    assert_eq!(events.len(), 1, "three wires, one story, one event");
    let event = &events[0];
    assert_eq!(event.sources.len(), 2, "both sources attached");
    let names: Vec<&str> = event.sources.iter().map(|s| s.source.as_str()).collect();
    assert!(names.contains(&"wire-a") && names.contains(&"wire-b"));
    // wire-b is tier 1 against wire-a's tier 2, so corroboration raised the score.
    assert!(
        event.score > first_score,
        "a higher-tier corroboration should raise the score: {first_score} -> {}",
        event.score
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn catalysts_corroboration_and_session_ride_the_real_pipeline() {
    let dir = scratch("catalyst");
    // Same catalyst story from two *same-tier* wires: any score lift can only
    // come from corroboration, not from a tier upgrade.
    let wire_a = serve_feed(feed_body(&[(
        "Micron cuts guidance on weakening HBM demand",
        "/news/mu-warning",
    )]))
    .await;
    let wire_b = serve_feed(feed_body(&[(
        "Micron cuts guidance citing weakening HBM demand",
        "/story/micron-guidance-cut",
    )]))
    .await;

    let cfg = write_config(&dir, &[("wire-a", &wire_a, 2), ("wire-b", &wire_b, 2)]);
    let harness = Harness::new(dir.clone(), cfg);

    harness.poll_once("wire-a").await;
    let single = harness.bus.recent(1)[0].clone();
    assert_eq!(
        single.catalysts,
        vec!["guidance".to_string()],
        "a guidance cut must classify"
    );
    assert!(
        single.market_session.is_some(),
        "every live event carries its market session"
    );
    assert_eq!(single.score_parts["corroboration"], 0.0);
    assert!(single.score_parts["catalyst"] > 0.0);

    let outcome = harness.poll_once("wire-b").await;
    assert_eq!(outcome.merged, 1);

    let merged = harness.bus.recent(1)[0].clone();
    assert_eq!(merged.sources.len(), 2);
    assert!(
        merged.score > single.score,
        "a second same-tier source must raise the score via corroboration: {} -> {}",
        single.score,
        merged.score
    );
    assert_eq!(
        merged.score_parts["corroboration"], 0.7,
        "two sources inside the window score the two-source corroboration value"
    );
    assert_eq!(merged.catalysts, vec!["guidance".to_string()]);

    // The persisted JSONL carries the new fields, so replay and restart see them.
    let stored = harness.jsonl_lines();
    let last = stored.last().unwrap();
    assert_eq!(last.catalysts, vec!["guidance".to_string()]);
    assert!(last.market_session.is_some());

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn distinct_weak_headlines_escalate_when_a_cross_source_narrative_ignites() {
    let dir = scratch("ignition");
    let cfg = write_config(
        &dir,
        &[
            ("wire-a", "https://example.com/a.xml", 3),
            ("wire-b", "https://example.com/b.xml", 3),
        ],
    );
    let harness = Harness::new(dir.clone(), cfg);
    let now = chrono::Utc::now();

    for (index, title) in [
        "Nvidia expands its developer software program",
        "Nvidia updates its data center partner network",
    ]
    .into_iter()
    .enumerate()
    {
        let outcome = harness
            .pipeline
            .ingest(
                "wire-a",
                3,
                &[],
                vec![RawItem {
                    title: title.into(),
                    url: format!("https://example.com/a/{index}"),
                    raw_text: String::new(),
                    ts_published: Some(now),
                }],
            )
            .await;
        assert_eq!(outcome.new, 1);
    }

    let before = harness.bus.recent(2);
    assert!(before.iter().all(|event| !event.alerted));
    assert!(
        before.iter().any(|event| {
            event
                .ignition
                .iter()
                .any(|signal| signal.state == vestitor::ignition::IgnitionState::Building)
        }),
        "the second distinct headline should expose a building narrative"
    );

    let outcome = harness
        .pipeline
        .ingest(
            "wire-b",
            3,
            &[],
            vec![RawItem {
                title: "Nvidia changes its enterprise distribution strategy".into(),
                url: "https://example.com/b/third".into(),
                raw_text: String::new(),
                ts_published: Some(now),
            }],
        )
        .await;
    assert_eq!(outcome.new, 1, "distinct stories must not be deduplicated");

    let event = harness.bus.recent(1).pop().unwrap();
    assert!(
        event.score < harness.cfg.load().scoring.threshold,
        "the individual headline must remain below the normal alert threshold"
    );
    assert!(
        event.alerted,
        "the sequence, not the weak headline, should alert"
    );
    let signal = event
        .ignition
        .iter()
        .find(|signal| signal.ticker == "NVDA")
        .expect("NVDA ignition signal");
    assert_eq!(signal.state, vestitor::ignition::IgnitionState::Surging);
    assert_eq!(signal.distinct_events, 3);
    assert_eq!(signal.distinct_sources, 2);
    assert_eq!(signal.evidence.len(), 3);
    assert!(
        signal
            .evidence
            .iter()
            .all(|evidence| evidence.exposure == "direct")
    );

    let persisted = harness.jsonl_lines();
    assert_eq!(persisted.last().unwrap().ignition[0].distinct_events, 3);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn opposing_cross_source_claims_stay_distinct_and_alert_below_threshold() {
    let dir = scratch("claim-collision");
    let cfg = write_config(
        &dir,
        &[
            ("wire-a", "https://example.com/a.xml", 3),
            ("wire-b", "https://example.com/b.xml", 3),
        ],
    );
    let harness = Harness::new(dir.clone(), cfg);
    let now = chrono::Utc::now();

    let first = RawItem {
        title: "Nvidia raises guidance for the fourth quarter".into(),
        url: "https://example.com/a/raise".into(),
        raw_text: String::new(),
        ts_published: Some(now),
    };
    assert_eq!(
        harness
            .pipeline
            .ingest("wire-a", 3, &[], vec![first])
            .await
            .new,
        1
    );
    assert!(!harness.bus.recent(1)[0].alerted);

    let second = RawItem {
        title: "Nvidia cuts guidance for the fourth quarter".into(),
        url: "https://example.com/b/cut".into(),
        raw_text: String::new(),
        ts_published: Some(now),
    };
    let outcome = harness
        .pipeline
        .ingest("wire-b", 3, &[], vec![second])
        .await;
    assert_eq!(outcome.new, 1, "opposing claims must not fuzzy-deduplicate");
    assert_eq!(outcome.merged, 0);

    let events = harness.bus.recent(10);
    assert_eq!(events.len(), 2);
    let collision_event = &events[0];
    assert!(collision_event.score < harness.cfg.load().scoring.threshold);
    assert!(collision_event.alerted, "the claim collision should alert");
    let collision = &collision_event.claim_collisions[0];
    assert_eq!(collision.ticker, "NVDA");
    assert_eq!(collision.axis, "guidance");
    assert_eq!(
        collision.kind,
        vestitor::claim_collision::CollisionKind::CrossSource
    );
    assert_eq!(collision.prior.matched_phrase, "raises guidance");
    assert_eq!(collision.current.matched_phrase, "cuts guidance");

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn same_url_opposing_revision_is_preserved_as_a_reversal() {
    let dir = scratch("claim-reversal");
    let cfg = write_config(&dir, &[("company", "https://example.com/feed", 3)]);
    let harness = Harness::new(dir.clone(), cfg);
    let now = chrono::Utc::now();

    harness
        .pipeline
        .ingest(
            "company",
            3,
            &[],
            vec![RawItem {
                title: "Nvidia raises guidance for the fourth quarter".into(),
                url: "https://example.com/live-guidance".into(),
                raw_text: String::new(),
                ts_published: Some(now),
            }],
        )
        .await;
    let outcome = harness
        .pipeline
        .ingest(
            "company",
            3,
            &[],
            vec![RawItem {
                title: "Nvidia cuts guidance for the fourth quarter".into(),
                url: "https://example.com/live-guidance".into(),
                raw_text: String::new(),
                ts_published: Some(now + chrono::Duration::minutes(1)),
            }],
        )
        .await;
    assert_eq!(outcome.merged, 1);

    let event = harness.bus.recent(1).pop().unwrap();
    assert!(event.alerted);
    assert_eq!(event.claim_collisions.len(), 1);
    assert_eq!(
        event.claim_collisions[0].kind,
        vestitor::claim_collision::CollisionKind::Reversal
    );
    assert_eq!(event.claim_collisions[0].prior.event_id, event.id);
    assert_eq!(event.claim_collisions[0].current.event_id, event.id);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn catalyst_news_surfaces_auditable_second_order_tickers_without_score_inflation() {
    let dir = scratch("read-through");
    let url = serve_feed(feed_body(&[(
        "Nvidia raises full year guidance on accelerating AI demand",
        "/news/nvda-guidance",
    )]))
    .await;
    let _ = write_config(&dir, &[("test-newsroom", &url, 1)]);
    std::fs::write(
        dir.join("config/impacts.toml"),
        r#"
max_hops = 2
min_confidence = 0.5
hop_decay = 0.7
max_results = 8

[[relationships]]
from = "NVDA"
to = "MU"
relationship = "HBM demand"
confidence = 0.9
catalysts = ["guidance"]
"#,
    )
    .unwrap();
    let cfg = config::load(&ConfigPaths::from_main(dir.join("config/vestitor.toml"))).unwrap();
    let harness = Harness::new(dir.clone(), cfg);

    assert_eq!(harness.poll_once("test-newsroom").await.new, 1);
    let event = &harness.bus.recent(1)[0];
    assert_eq!(
        event.tickers,
        vec!["NVDA"],
        "only explicit entities are direct tags"
    );
    assert_eq!(event.read_through.len(), 1);
    let impact = &event.read_through[0];
    assert_eq!(impact.ticker, "MU");
    assert_eq!(impact.catalyst, "guidance");
    assert_eq!(impact.path, vec!["NVDA", "MU"]);
    assert_eq!(impact.relationships, vec!["HBM demand"]);
    assert_eq!(impact.confidence, 0.81);
    assert_eq!(
        event.score_parts["ticker_match"], 0.8,
        "inferred tickers must not increase the direct-ticker score component"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn same_source_boilerplate_urls_stay_separate() {
    let dir = scratch("same-source-dedup");
    let url = serve_feed(feed_body(&[
        (
            "8-K - First Company reports financial results",
            "/filing/first",
        ),
        (
            "8-K - Second Company reports financial results",
            "/filing/second",
        ),
    ]))
    .await;
    let cfg = write_config(&dir, &[("filings", &url, 1)]);
    let harness = Harness::new(dir.clone(), cfg);

    let outcome = harness.poll_once("filings").await;
    assert_eq!(outcome.new, 2);
    assert_eq!(outcome.merged, 0);
    assert_eq!(harness.bus.recent(10).len(), 2);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_revised_item_at_the_same_url_publishes_an_update() {
    let dir = scratch("revision");
    let cfg = write_config(&dir, &[("test-newsroom", "https://example.com/feed", 1)]);
    let harness = Harness::new(dir.clone(), cfg);
    let published = chrono::Utc::now();

    let first = RawItem {
        title: "Nvidia issues an initial statement".into(),
        url: "https://example.com/live-story".into(),
        raw_text: "Initial details".into(),
        ts_published: Some(published),
    };
    assert_eq!(
        harness
            .pipeline
            .ingest("test-newsroom", 1, &["semis".into()], vec![first])
            .await
            .new,
        1
    );

    let revised = RawItem {
        title: "Nvidia cuts guidance to $30 billion".into(),
        url: "https://example.com/live-story".into(),
        raw_text: "Updated market-moving details".into(),
        ts_published: Some(published + chrono::Duration::seconds(30)),
    };
    let outcome = harness
        .pipeline
        .ingest("test-newsroom", 1, &["semis".into()], vec![revised])
        .await;
    assert_eq!(outcome.merged, 1);
    assert_eq!(outcome.suppressed, 0);
    let event = &harness.bus.recent(1)[0];
    assert_eq!(event.title, "Nvidia cuts guidance to $30 billion");
    assert_eq!(event.raw_text, "Updated market-moving details");
    assert_eq!(harness.jsonl_lines().len(), 2, "the update is persisted");

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn stale_backfill_is_visible_but_never_alerts_or_pollutes_latency() {
    let dir = scratch("stale-alert");
    let cfg = write_config(&dir, &[("test-newsroom", "https://example.com/feed", 1)]);
    let harness = Harness::new(dir.clone(), cfg);
    let item = RawItem {
        title: "Nvidia raises guidance to $99 billion".into(),
        url: "https://example.com/stale".into(),
        raw_text: "Hormuz semiconductor update".into(),
        ts_published: Some(chrono::Utc::now() - chrono::Duration::hours(2)),
    };

    harness
        .pipeline
        .ingest(
            "test-newsroom",
            1,
            &["semis".into(), "hormuz".into()],
            vec![item],
        )
        .await;
    assert!(!harness.bus.recent(1)[0].alerted);
    assert_eq!(harness.health.overall_latency().2, 0);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn disabled_sources_are_not_restored_into_recent_history() {
    let dir = scratch("disabled-history");
    let mut cfg = write_config(&dir, &[("old-source", "https://example.com/feed", 1)]);
    let first = Harness::new(dir.clone(), cfg.clone());
    first
        .pipeline
        .ingest(
            "old-source",
            1,
            &["semis".into()],
            vec![RawItem {
                title: "Nvidia publishes an update".into(),
                url: "https://example.com/old".into(),
                raw_text: String::new(),
                ts_published: Some(chrono::Utc::now()),
            }],
        )
        .await;
    drop(first);

    cfg.feeds[0].enabled = false;
    let restarted = Harness::new(dir.clone(), cfg);
    assert_eq!(restarted.pipeline.load_backfill().await.unwrap(), 0);
    assert_eq!(restarted.bus.buffered(), 0);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn http_surface_serves_recent_health_and_a_live_stream() {
    let dir = scratch("http");
    let url = serve_feed(feed_body(&[(
        "Nvidia raises fourth-quarter revenue guidance to $37 billion",
        "/news/nvda-guidance",
    )]))
    .await;
    let cfg = write_config(&dir, &[("test-newsroom", &url, 1)]);
    let harness = Harness::new(dir.clone(), cfg);
    harness.health.register("test-newsroom");

    let state = vestitor::http::AppState {
        bus: harness.bus.clone(),
        health: harness.health.clone(),
        cfg: harness.cfg.clone(),
        pipeline: harness.pipeline.clone(),
        started_at: chrono::Utc::now(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, vestitor::http::router(state))
            .await
            .unwrap();
    });

    let http = client();

    // Subscribe to the stream *before* ingesting, then confirm the event arrives
    // live rather than only via /recent.
    let mut sse = http.get(format!("{base}/stream")).send().await.unwrap();
    assert_eq!(sse.status(), 200);
    assert_eq!(
        sse.headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/event-stream"
    );
    let ready = tokio::time::timeout(std::time::Duration::from_secs(1), sse.chunk())
        .await
        .expect("stream did not flush its ready frame")
        .unwrap()
        .expect("stream closed before its ready frame");
    assert!(
        String::from_utf8_lossy(&ready).contains(": connected"),
        "stream must flush immediately so EventSource fires open"
    );
    // Wait until the subscriber is actually attached, so the publish cannot race it.
    while harness.bus.subscriber_count() == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    assert_eq!(harness.poll_once("test-newsroom").await.new, 1);

    let recent: serde_json::Value = http
        .get(format!("{base}/recent?n=10"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recent["count"], 1);
    assert_eq!(recent["events"][0]["source"], "test-newsroom");
    assert_eq!(recent["events"][0]["tickers"][0], "NVDA");
    assert_eq!(recent["events"][0]["alerted"], true);

    let health: serde_json::Value = http
        .get(format!("{base}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["adapters_configured"], 1);
    assert_eq!(health["events"]["recent_buffered"], 1);
    assert_eq!(health["latency"]["target_secs"], 30.0);
    assert!(
        health["latency"]["p95_secs"].is_number(),
        "latency must be measured and reported, got {}",
        health["latency"]
    );
    assert_eq!(health["adapters"][0]["id"], "test-newsroom");
    assert_eq!(health["adapters"][0]["kind"], "rss");
    assert_eq!(health["adapters"][0]["tier"], 1);
    assert_eq!(health["adapters"][0]["poll_interval_secs"], 30);

    harness.health.record_latency("test-newsroom", 45.0);
    let degraded: serde_json::Value = http
        .get(format!("{base}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(degraded["status"], "degraded");
    assert!(
        degraded["degraded_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|reason| reason == "publication-to-ingestion p95 exceeds the target")
    );

    let presentation_config: serde_json::Value = http
        .get(format!("{base}/config"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(presentation_config["threshold"], 0.62);
    assert_eq!(presentation_config["priority_topics"][0], "hormuz");
    assert_eq!(presentation_config["max_alert_age_mins"], 15);
    assert_eq!(presentation_config["weights"]["ticker_match"], 0.25);
    assert_eq!(presentation_config["ignition"]["enabled"], true);
    assert_eq!(presentation_config["claim_collision"]["enabled"], true);
    assert_eq!(
        presentation_config["claim_collision"]["alert_confidence"],
        0.55
    );
    assert_eq!(presentation_config["sources"][0]["id"], "test-newsroom");
    assert_eq!(presentation_config["sources"][0]["kind"], "rss");

    let console = http.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(console.status(), 200);
    assert_eq!(
        console
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap(),
        "text/html; charset=utf-8"
    );
    let console_html = console.text().await.unwrap();
    assert!(console_html.contains("Vestitor — live alert console"));
    assert!(console_html.contains("./app.js"));

    let live_client = http
        .get(format!("{base}/live-service.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(live_client.status(), 200);
    assert_eq!(
        live_client
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap(),
        "text/javascript; charset=utf-8"
    );
    assert!(live_client.text().await.unwrap().contains("EventSource"));

    let notification_client = http
        .get(format!("{base}/notifications.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(notification_client.status(), 200);
    assert!(
        notification_client
            .text()
            .await
            .unwrap()
            .contains("showAlertNotification")
    );

    let missing = http
        .get(format!("{base}/not-a-real-asset"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);

    // A bad query is rejected rather than silently coerced.
    let bad = http.get(format!("{base}/recent?n=0")).send().await.unwrap();
    assert_eq!(bad.status(), 400);

    // Read the open-ended stream incrementally until the event shows up. Reading
    // to end would block forever — SSE connections stay open by design.
    let mut buf = String::new();
    let deadline = std::time::Duration::from_secs(10);
    let read = tokio::time::timeout(deadline, async {
        while let Some(chunk) = sse.chunk().await.unwrap() {
            buf.push_str(&String::from_utf8_lossy(&chunk));
            if buf.contains("NVDA") {
                return buf.clone();
            }
        }
        buf.clone()
    })
    .await
    .expect("timed out waiting for the event on /stream");

    assert!(
        read.contains("event: event"),
        "sse event type missing: {read}"
    );
    assert!(
        read.contains("NVDA"),
        "sse payload missing the event: {read}"
    );
    assert!(
        read.contains("\"alerted\":true"),
        "sse payload not the full event: {read}"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}
