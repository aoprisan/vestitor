//! End-to-end tests for adapter 3, against a local server speaking the
//! Mastodon-compatible API shape.
//!
//! The live endpoint rejects anonymous account lookup, so this is how the
//! adapter's behaviour is pinned without putting credentials in the test suite:
//! request shape, account-id caching, reply/boost handling, bearer auth, and the
//! permanent-vs-transient error split. If the real API differs from this shape,
//! `just probe` says so and these tests say exactly what the adapter expected.
//!
//! As in `ingestion.rs`: fixtures live here, never in the running service.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vestitor::adapters::rss::RssAdapter;
use vestitor::adapters::truthsocial::TruthSocialAdapter;
use vestitor::adapters::{Adapter, SourceKind, source_specs};
use vestitor::config::{self, Config, ConfigPaths};

const ACCOUNT_ID: &str = "107780257626128497";

/// Counts of each endpoint hit, so the test can assert the adapter is not
/// re-resolving the account on every poll.
#[derive(Default)]
struct Hits {
    lookup: AtomicUsize,
    statuses: AtomicUsize,
}

/// A local stand-in for the Mastodon-compatible API.
async fn serve_api(statuses_json: serde_json::Value, status_code: u16) -> (String, Arc<Hits>) {
    let hits = Arc::new(Hits::default());

    let lookup_hits = hits.clone();
    let statuses_hits = hits.clone();
    let app = axum::Router::new()
        .route(
            "/api/v1/accounts/lookup",
            axum::routing::get(move || {
                let hits = lookup_hits.clone();
                async move {
                    hits.lookup.fetch_add(1, Ordering::SeqCst);
                    axum::Json(serde_json::json!({ "id": ACCOUNT_ID, "acct": "someone" }))
                }
            }),
        )
        .route(
            &format!("/api/v1/accounts/{ACCOUNT_ID}/statuses"),
            axum::routing::get(move || {
                let hits = statuses_hits.clone();
                let body = statuses_json.clone();
                async move {
                    hits.statuses.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::from_u16(status_code).unwrap(),
                        axum::Json(body),
                    )
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://127.0.0.1:{port}"), hits)
}

/// A mock API that rejects either request unless the configured bearer token is
/// present. Success therefore proves auth is attached to both lookup and status
/// polling, not merely read from the environment.
async fn serve_authenticated_api(
    statuses_json: serde_json::Value,
    token: String,
) -> (String, Arc<Hits>) {
    let hits = Arc::new(Hits::default());
    let expected = format!("Bearer {token}");

    let lookup_hits = hits.clone();
    let lookup_auth = expected.clone();
    let statuses_hits = hits.clone();
    let app = axum::Router::new()
        .route(
            "/api/v1/accounts/lookup",
            axum::routing::get(move |headers: axum::http::HeaderMap| {
                let hits = lookup_hits.clone();
                let expected = lookup_auth.clone();
                async move {
                    hits.lookup.fetch_add(1, Ordering::SeqCst);
                    let authorized = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .is_some_and(|value| value == expected);
                    let status = if authorized {
                        axum::http::StatusCode::OK
                    } else {
                        axum::http::StatusCode::UNAUTHORIZED
                    };
                    (
                        status,
                        axum::Json(serde_json::json!({ "id": ACCOUNT_ID, "acct": "someone" })),
                    )
                }
            }),
        )
        .route(
            &format!("/api/v1/accounts/{ACCOUNT_ID}/statuses"),
            axum::routing::get(move |headers: axum::http::HeaderMap| {
                let hits = statuses_hits.clone();
                let expected = expected.clone();
                let body = statuses_json.clone();
                async move {
                    hits.statuses.fetch_add(1, Ordering::SeqCst);
                    let authorized = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .is_some_and(|value| value == expected);
                    let status = if authorized {
                        axum::http::StatusCode::OK
                    } else {
                        axum::http::StatusCode::UNAUTHORIZED
                    };
                    (status, axum::Json(body))
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://127.0.0.1:{port}"), hits)
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vestitor-ts-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("config")).unwrap();
    std::fs::create_dir_all(dir.join("data")).unwrap();
    dir
}

fn write_config(dir: &Path, base_url: &str, extra: &str) -> Config {
    std::fs::write(
        dir.join("config/vestitor.toml"),
        format!(
            r#"
[service]
bind = "127.0.0.1:0"
data_dir = "{data}"

[ingest]
default_poll_interval_secs = 20
user_agent = "vestitor-test"
backfill_hours = 12
resolve_redirects = false

[dedup]
window_hours = 24

[scoring]
threshold = 0.62

[scoring.weights]
source_tier = 0.30
topic_match = 0.20
ticker_match = 0.25
hard_numbers = 0.10
recency = 0.15

[backoff]
base_secs = 5
max_secs = 600

[[truthsocial]]
id = "truth-acct"
account = "someone"
base_url = "{base_url}"
tier = 1
topics = []
{extra}
"#,
            data = dir.join("data").display(),
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("config/tickers.toml"),
        "[tickers]\nNVDA = [\"nvidia\"]\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("config/topics.toml"),
        "[topics]\npolicy = [\"tariff\"]\n",
    )
    .unwrap();

    config::load(&ConfigPaths::from_main(dir.join("config/vestitor.toml"))).unwrap()
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("vestitor-test")
        .no_proxy()
        .build()
        .unwrap()
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}

#[tokio::test]
async fn resolves_the_account_then_reads_posts_into_items() {
    let dir = scratch("basic");
    let (base, hits) = serve_api(
        serde_json::json!([{
            "id": "112233",
            "created_at": now(),
            "url": "https://truthsocial.com/@someone/112233",
            "content": "<p>Massive new <b>tariff</b> on chips. Nvidia will pay 25%!</p>",
        }]),
        200,
    )
    .await;

    let cfg = write_config(&dir, &base, "");
    let adapter = TruthSocialAdapter::new("truth-acct".into());

    let items = adapter.poll(&client(), &cfg).await.unwrap();
    assert_eq!(items.len(), 1);
    let item = &items[0];

    assert_eq!(item.url, "https://truthsocial.com/@someone/112233");
    assert_eq!(
        item.raw_text, "Massive new tariff on chips. Nvidia will pay 25%!",
        "html must be stripped and entities decoded"
    );
    assert_eq!(item.title, item.raw_text, "short posts are used verbatim");
    assert!(item.ts_published.is_some(), "created_at must be parsed");
    assert_eq!(hits.lookup.load(Ordering::SeqCst), 1);
    assert_eq!(hits.statuses.load(Ordering::SeqCst), 1);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_account_id_is_resolved_once_and_reused() {
    let dir = scratch("cache");
    let (base, hits) = serve_api(serde_json::json!([]), 200).await;
    let cfg = write_config(&dir, &base, "");
    let adapter = TruthSocialAdapter::new("truth-acct".into());

    for _ in 0..3 {
        adapter.poll(&client(), &cfg).await.unwrap();
    }

    assert_eq!(
        hits.lookup.load(Ordering::SeqCst),
        1,
        "the account id is stable; re-resolving it every poll is wasted latency"
    );
    assert_eq!(hits.statuses.load(Ordering::SeqCst), 3);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_pinned_account_id_skips_the_lookup_entirely() {
    let dir = scratch("pinned");
    let (base, hits) = serve_api(serde_json::json!([]), 200).await;
    let cfg = write_config(&dir, &base, &format!("account_id = \"{ACCOUNT_ID}\""));
    let adapter = TruthSocialAdapter::new("truth-acct".into());

    adapter.poll(&client(), &cfg).await.unwrap();

    assert_eq!(hits.lookup.load(Ordering::SeqCst), 0);
    assert_eq!(hits.statuses.load(Ordering::SeqCst), 1);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn replies_are_dropped_and_boosts_surface_the_original_post() {
    let dir = scratch("filters");
    let (base, _) = serve_api(
        serde_json::json!([
            {
                "id": "3",
                "created_at": now(),
                "url": "https://truthsocial.com/@someone/3",
                "content": "<p>A normal post about Nvidia</p>",
            },
            {
                "id": "2",
                "created_at": now(),
                "url": "https://truthsocial.com/@someone/2",
                "content": "<p>A reply nobody needs</p>",
                "in_reply_to_id": "1",
            },
            {
                "id": "1",
                "created_at": now(),
                "url": "https://truthsocial.com/@someone/1",
                "content": "",
                "reblog": {
                    "id": "999",
                    "created_at": now(),
                    "url": "https://truthsocial.com/@other/999",
                    "content": "<p>The boosted claim that matters</p>",
                },
            },
        ]),
        200,
    )
    .await;

    let cfg = write_config(&dir, &base, "");
    let items = TruthSocialAdapter::new("truth-acct".into())
        .poll(&client(), &cfg)
        .await
        .unwrap();

    assert_eq!(items.len(), 2, "the reply must be filtered out");
    assert!(items.iter().all(|i| !i.raw_text.contains("reply")));

    let boosted = items
        .iter()
        .find(|i| i.raw_text.contains("boosted claim"))
        .expect("the boost should surface its inner content");
    assert_eq!(
        boosted.url, "https://truthsocial.com/@other/999",
        "a boost must link to the original post, not the re-truth"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn replies_and_boosts_can_both_be_switched_off() {
    let dir = scratch("noboost");
    let (base, _) = serve_api(
        serde_json::json!([{
            "id": "1",
            "created_at": now(),
            "url": "https://truthsocial.com/@someone/1",
            "content": "",
            "reblog": {
                "id": "999",
                "created_at": now(),
                "url": "https://truthsocial.com/@other/999",
                "content": "<p>A boosted post</p>",
            },
        }]),
        200,
    )
    .await;

    let cfg = write_config(&dir, &base, "include_reblogs = false");
    let items = TruthSocialAdapter::new("truth-acct".into())
        .poll(&client(), &cfg)
        .await
        .unwrap();
    assert!(items.is_empty(), "include_reblogs = false must drop boosts");

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn an_auth_failure_is_permanent_and_says_how_to_fix_it() {
    let dir = scratch("auth");
    let (base, _) = serve_api(serde_json::json!([]), 401).await;
    let cfg = write_config(&dir, &base, "");

    let err = TruthSocialAdapter::new("truth-acct".into())
        .poll(&client(), &cfg)
        .await
        .expect_err("a 401 must not look like success");

    assert!(
        err.permanent,
        "retrying a rejected request every 20s buries the real cause"
    );
    let message = format!("{:#}", err.error);
    assert!(
        message.contains("bearer_token"),
        "unhelpful error: {message}"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_server_error_stays_transient_so_it_keeps_retrying() {
    let dir = scratch("transient");
    let (base, _) = serve_api(serde_json::json!([]), 503).await;
    let cfg = write_config(&dir, &base, "");

    let err = TruthSocialAdapter::new("truth-acct".into())
        .poll(&client(), &cfg)
        .await
        .expect_err("503 is still a failure");
    assert!(!err.permanent, "an outage must be retried, not given up on");

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_named_but_missing_token_env_var_fails_loudly_instead_of_going_anonymous() {
    let dir = scratch("token");
    let (base, hits) = serve_api(serde_json::json!([]), 200).await;
    let cfg = write_config(
        &dir,
        &base,
        "bearer_token_env = \"VESTITOR_TEST_TOKEN_DEFINITELY_UNSET\"",
    );

    let err = TruthSocialAdapter::new("truth-acct".into())
        .poll(&client(), &cfg)
        .await
        .expect_err("a misconfigured token must not silently degrade to anonymous");

    assert!(err.permanent);
    assert_eq!(
        hits.lookup.load(Ordering::SeqCst),
        0,
        "it must fail before making a request"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_configured_bearer_token_is_sent_to_lookup_and_status_requests() {
    let dir = scratch("bearer");
    let token = std::env::var("PATH").expect("the test runner must have PATH");
    let (base, hits) = serve_authenticated_api(serde_json::json!([]), token).await;
    let cfg = write_config(&dir, &base, "bearer_token_env = \"PATH\"");

    TruthSocialAdapter::new("truth-acct".into())
        .poll(&client(), &cfg)
        .await
        .unwrap();

    assert_eq!(hits.lookup.load(Ordering::SeqCst), 1);
    assert_eq!(hits.statuses.load(Ordering::SeqCst), 1);

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn health_counts_every_source_kind_not_just_feeds() {
    let dir = scratch("healthcount");
    let (base, _) = serve_api(serde_json::json!([]), 200).await;
    let mut cfg = write_config(&dir, &base, "");
    cfg.feeds.push(vestitor::config::FeedConfig {
        id: "a-feed".into(),
        url: "https://example.com/rss".into(),
        tier: 2,
        topics: vec![],
        poll_interval_secs: None,
        enabled: true,
        headers: Default::default(),
    });

    let store = Arc::new(vestitor::store::Store::new(dir.join("data")).unwrap());
    let bus = Arc::new(vestitor::bus::Bus::new(100));
    let health = Arc::new(vestitor::health::HealthRegistry::new());
    let handle = config::handle(cfg);
    let pipeline = Arc::new(vestitor::pipeline::Pipeline::new(
        handle.clone(),
        store,
        bus.clone(),
        health.clone(),
        client(),
    ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let state = vestitor::http::AppState {
        bus,
        health,
        cfg: handle,
        pipeline,
        started_at: chrono::Utc::now(),
    };
    tokio::spawn(async move {
        axum::serve(listener, vestitor::http::router(state))
            .await
            .unwrap();
    });

    let health_json: serde_json::Value = client()
        .get(format!("{addr}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        health_json["adapters_configured"], 2,
        "one RSS feed plus one Truth Social account is two sources, not one"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn both_adapter_kinds_share_one_interface_and_one_supervisor_view() {
    let dir = scratch("kinds");
    let (base, _) = serve_api(serde_json::json!([]), 200).await;
    let mut cfg = write_config(&dir, &base, "");
    cfg.feeds.push(vestitor::config::FeedConfig {
        id: "a-feed".into(),
        url: "https://example.com/rss".into(),
        tier: 2,
        topics: vec!["semis".into()],
        poll_interval_secs: Some(60),
        enabled: true,
        headers: Default::default(),
    });

    // The supervisor sees both kinds through one uniform list...
    let specs = source_specs(&cfg);
    assert_eq!(specs.len(), 2);
    let kinds: Vec<SourceKind> = specs.iter().map(|s| s.kind()).collect();
    assert!(kinds.contains(&SourceKind::Rss) && kinds.contains(&SourceKind::TruthSocial));

    // ...and both adapters satisfy the same trait object.
    let adapters: Vec<Box<dyn Adapter>> = vec![
        Box::new(RssAdapter::new("a-feed".into())),
        Box::new(TruthSocialAdapter::new("truth-acct".into())),
    ];
    assert_eq!(adapters[0].id(), "a-feed");
    assert_eq!(adapters[1].id(), "truth-acct");

    // Disabling one is a config edit, not a code change.
    cfg.truthsocial[0].enabled = false;
    assert_eq!(source_specs(&cfg).iter().filter(|s| s.enabled()).count(), 1);
    assert!(!cfg.source_meta("truth-acct").unwrap().enabled);

    std::fs::remove_dir_all(&dir).unwrap();
}
