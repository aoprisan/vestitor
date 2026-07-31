//! Binary entrypoint. All behaviour lives in the library; this is CLI wiring.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use vestitor::{config, probe, replay, service};

#[derive(Parser)]
#[command(name = "vestitor", version, about = "News alerting ingestion service")]
struct Cli {
    #[arg(long, default_value = "config/vestitor.toml", global = true)]
    config: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Run the ingestion service and HTTP surface.
    Run,
    /// Fetch every configured source once and report what actually works.
    ///
    /// Use this to validate a feed list before trusting it: it reports HTTP
    /// status, parse result, item count and the age of the newest entry per
    /// feed, and exits non-zero if any enabled feed is broken.
    Probe {
        /// Include feeds marked `enabled = false`.
        #[arg(long)]
        all: bool,
        /// Probe only this source id. Repeat to check a small set. Named
        /// sources are probed even when disabled.
        #[arg(long = "source")]
        sources: Vec<String>,
    },
    /// Re-score persisted events under the current config and report the
    /// alert diff.
    ///
    /// Edit scoring weights, the threshold, priority topics or catalysts in
    /// config, then run this to see — before going live — which recorded
    /// events would newly alert, which would stop alerting, and where scores
    /// moved most. Freshness is judged at each event's original ingestion
    /// time, so the only variable is the config.
    Replay {
        /// How many hours of persisted history to replay.
        #[arg(long, default_value_t = 24)]
        hours: i64,
        /// Maximum rows to print per section.
        #[arg(long, default_value_t = 15)]
        limit: usize,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "vestitor=info,warn".into()),
        )
        .init();

    let paths = config::ConfigPaths::from_main(&cli.config);
    let initial = config::load(&paths)
        .with_context(|| format!("loading config from {}", paths.main.display()))?;

    match cli.command.unwrap_or(Command::Run) {
        Command::Run => service::run(paths, initial).await,
        Command::Probe { all, sources } => probe::run(&initial, all, &sources).await,
        Command::Replay { hours, limit } => replay::run(&initial, hours, limit),
    }
}
