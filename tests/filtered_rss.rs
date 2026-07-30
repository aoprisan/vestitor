//! End-to-end coverage for adapter 2 over a real local HTTP server.

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Response, StatusCode, header};
use axum::routing::get;
use chrono::Utc;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vestitor::adapters::Adapter;
use vestitor::adapters::filtered_rss::FilteredRssAdapter;
use vestitor::config::Config;

#[derive(Clone)]
struct FeedState {
    body: Arc<String>,
    conditional_requests: Arc<AtomicUsize>,
}

async fn feed(State(state): State<FeedState>, headers: HeaderMap) -> Response<Body> {
    if headers
        .get(header::IF_NONE_MATCH)
        .is_some_and(|value| value == "\"adapter-2\"")
    {
        state.conditional_requests.fetch_add(1, Ordering::SeqCst);
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .body(Body::empty())
            .unwrap();
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/rss+xml")
        .header(header::ETAG, "\"adapter-2\"")
        .body(Body::from((*state.body).clone()))
        .unwrap()
}

fn config(base_url: &str) -> Config {
    let text = format!(
        r#"
[service]
bind = "127.0.0.1:0"
data_dir = "."

[ingest]
user_agent = "vestitor-test"
backfill_hours = 12
resolve_redirects = false

[dedup]

[scoring]
threshold = 0.62

[scoring.weights]
source_tier = 0.30
topic_match = 0.20
ticker_match = 0.25
hard_numbers = 0.10
recency = 0.15

[backoff]

[[filtered_feeds]]
id = "world-wire"
url = "{base_url}/world.xml"
filter_topic = "hormuz"
tier = 2
"#
    );
    let mut cfg: Config = toml::from_str(&text).unwrap();
    cfg.topics = BTreeMap::from([(
        "hormuz".to_string(),
        vec!["strait of hormuz".to_string(), "tanker seized".to_string()],
    )]);
    cfg
}

fn rss() -> String {
    let published = Utc::now().to_rfc2822();
    format!(
        r#"<?xml version="1.0"?>
<rss version="2.0"><channel>
  <title>World Wire</title>
  <item>
    <title>Tanker seized near the Strait of Hormuz</title>
    <link>/story/title-match</link>
    <description>Shipping is disrupted.</description>
    <pubDate>{published}</pubDate>
  </item>
  <item>
    <title>Insurers reassess a key shipping route</title>
    <link>/story/summary-match</link>
    <description>A tanker seized overnight has raised rates.</description>
    <pubDate>{published}</pubDate>
  </item>
  <item>
    <title>European leaders meet for scheduled summit</title>
    <link>/story/unrelated</link>
    <description>Talks cover agriculture and education.</description>
    <pubDate>{published}</pubDate>
  </item>
</channel></rss>"#
    )
}

#[tokio::test]
async fn broad_feed_emits_only_topic_matches_and_preserves_conditional_get() {
    let conditional_requests = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/world.xml", get(feed))
        .with_state(FeedState {
            body: Arc::new(rss()),
            conditional_requests: conditional_requests.clone(),
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let cfg = config(&base_url);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let adapter = FilteredRssAdapter::new("world-wire".into());

    let first = adapter.poll(&client, &cfg).await.unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(
        first
            .iter()
            .map(|item| item.title.as_str())
            .collect::<Vec<_>>(),
        vec![
            "Tanker seized near the Strait of Hormuz",
            "Insurers reassess a key shipping route"
        ]
    );
    assert!(
        first
            .iter()
            .all(|item| !item.url.ends_with("/story/unrelated"))
    );

    let second = adapter.poll(&client, &cfg).await.unwrap();
    assert!(second.is_empty());
    assert_eq!(conditional_requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn changing_filter_keywords_forces_the_current_feed_to_be_rechecked() {
    let conditional_requests = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/world.xml", get(feed))
        .with_state(FeedState {
            body: Arc::new(rss()),
            conditional_requests: conditional_requests.clone(),
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let mut cfg = config(&base_url);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let adapter = FilteredRssAdapter::new("world-wire".into());
    assert_eq!(adapter.poll(&client, &cfg).await.unwrap().len(), 2);

    cfg.topics
        .insert("hormuz".to_string(), vec!["scheduled summit".to_string()]);
    let after_reload = adapter.poll(&client, &cfg).await.unwrap();
    assert_eq!(
        after_reload
            .iter()
            .map(|item| item.title.as_str())
            .collect::<Vec<_>>(),
        vec![
            "Tanker seized near the Strait of Hormuz",
            "European leaders meet for scheduled summit"
        ],
        "the topic key remains an implicit alias while the edited keyword set is live"
    );
    assert_eq!(
        conditional_requests.load(Ordering::SeqCst),
        0,
        "a keyword edit must clear validators instead of accepting a 304"
    );
}
