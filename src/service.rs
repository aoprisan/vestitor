//! Process wiring: build the shared components, load backfill, start the
//! supervisor and config watcher, serve HTTP until shutdown.

use crate::{adapters, bus, config, health, http, pipeline, store};
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use std::sync::Arc;
use std::time::Duration;

pub fn build_client(cfg: &config::Config) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        // Source polling is direct. On macOS reqwest's system-proxy discovery
        // can select a stale GUI proxy even when command-line networking works,
        // making every unrelated feed time out in lockstep.
        .no_proxy()
        .user_agent(cfg.ingest.user_agent.clone())
        .timeout(Duration::from_secs(cfg.ingest.http_timeout_secs.max(1)))
        .redirect(reqwest::redirect::Policy::limited(5))
        .build()
        .context("building http client")
}

pub async fn run(paths: config::ConfigPaths, initial: config::Config) -> Result<()> {
    let bind = initial.service.bind.clone();
    let data_dir = initial.service.data_dir.clone();
    let reload_secs = initial.service.config_reload_secs.max(1);
    let reconcile_secs = initial.ingest.reconcile_secs.max(1);
    let recent_capacity = initial.ingest.recent_capacity;

    let client = build_client(&initial)?;
    let cfg: config::ConfigHandle = Arc::new(ArcSwap::from_pointee(initial));

    let store = Arc::new(store::Store::new(&data_dir)?);
    let bus = Arc::new(bus::Bus::new(recent_capacity));
    let health = Arc::new(health::HealthRegistry::new());
    let pipeline = Arc::new(pipeline::Pipeline::new(
        cfg.clone(),
        store.clone(),
        bus.clone(),
        health.clone(),
        client.clone(),
    ));

    // Must complete before any adapter runs, or the first poll after a restart
    // re-emits everything still inside the feed's window.
    let backfilled = pipeline
        .load_backfill()
        .await
        .context("loading backfill from jsonl")?;
    tracing::info!(
        events = backfilled,
        dir = %data_dir.display(),
        "backfill loaded, restart will be quiet"
    );

    tokio::spawn(watch_config(paths, cfg.clone(), reload_secs));

    let mut supervisor =
        adapters::Supervisor::new(cfg.clone(), pipeline.clone(), health.clone(), client);
    supervisor.reconcile();
    tracing::info!(adapters = supervisor.running(), "adapters started");
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(reconcile_secs));
        ticker.tick().await;
        loop {
            ticker.tick().await;
            supervisor.reconcile();
        }
    });

    let state = http::AppState {
        bus,
        health,
        cfg,
        pipeline,
        started_at: chrono::Utc::now(),
    };
    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .with_context(|| format!("binding {bind}"))?;
    tracing::info!(
        addr = %listener.local_addr()?,
        "listening: console /, API /stream /recent /health /config"
    );

    axum::serve(listener, http::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("http server failed")?;

    tracing::info!("shutdown complete");
    Ok(())
}

/// Poll config mtimes and hot-swap on change. A file that fails to parse is
/// logged and skipped — the running config is never replaced with a broken one.
async fn watch_config(paths: config::ConfigPaths, cfg: config::ConfigHandle, interval_secs: u64) {
    let mut fingerprint = paths.fingerprint();
    let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
    ticker.tick().await;

    loop {
        ticker.tick().await;
        let current = paths.fingerprint();
        if current == fingerprint {
            continue;
        }
        fingerprint = current;

        match config::load(&paths) {
            Ok(new) => {
                tracing::info!(
                    feeds = new.feeds.iter().filter(|f| f.enabled).count(),
                    filtered_feeds = new.filtered_feeds.iter().filter(|f| f.enabled).count(),
                    tickers = new.tickers.len(),
                    topics = new.topics.len(),
                    impact_edges = new.impacts.relationships.len(),
                    threshold = new.scoring.threshold,
                    "config reloaded"
                );
                cfg.store(Arc::new(new));
            }
            Err(err) => tracing::error!(
                error = %format!("{err:#}"),
                "config reload failed, keeping the previous configuration"
            ),
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received ctrl-c, shutting down"),
        _ = terminate => tracing::info!("received sigterm, shutting down"),
    }
}
