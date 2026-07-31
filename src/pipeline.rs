//! The single path every raw item takes on its way to disk and the stream:
//! resolve -> canonicalize -> dedup -> enrich -> score -> persist -> publish.
//!
//! Adapters never touch this logic; they only produce [`RawItem`]s. That is what
//! keeps a new adapter cheap and keeps scoring consistent across sources.

use crate::adapters::source_specs;
use crate::bus::Bus;
use crate::catalyst;
use crate::claim_collision;
use crate::config::Config;
use crate::config::ConfigHandle;
use crate::dedup::{DedupIndex, Match};
use crate::enrich::{match_haystack, match_keys, match_tickers, merge_topics};
use crate::event::{Event, RawItem, SourceRef, event_id};
use crate::health::HealthRegistry;
use crate::ignition;
use crate::impact;
use crate::normalize::{canonicalize_url, normalize_title};
use crate::score::{ScoreInput, fresh_for_alert, score, should_alert};
use crate::session::session_at;
use crate::store::Store;
use chrono::{DateTime, Utc};
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Default, Clone, Copy)]
pub struct Outcome {
    pub new: u64,
    pub merged: u64,
    /// Already known, with nothing new to record. The normal case for a feed
    /// re-serving its window, and for everything replayed after a restart.
    pub suppressed: u64,
}

pub struct Pipeline {
    cfg: ConfigHandle,
    store: Arc<Store>,
    bus: Arc<Bus>,
    health: Arc<HealthRegistry>,
    index: tokio::sync::Mutex<DedupIndex>,
    client: reqwest::Client,
}

impl Pipeline {
    pub fn new(
        cfg: ConfigHandle,
        store: Arc<Store>,
        bus: Arc<Bus>,
        health: Arc<HealthRegistry>,
        client: reqwest::Client,
    ) -> Self {
        Self {
            cfg,
            store,
            bus,
            health,
            index: tokio::sync::Mutex::new(DedupIndex::new()),
            client,
        }
    }

    /// Rebuild dedup state from JSONL and seed /recent. Must run before any
    /// adapter starts, otherwise the first poll after a restart re-emits
    /// everything the feed still has in its window.
    pub async fn load_backfill(&self) -> anyhow::Result<usize> {
        let cfg = self.cfg.load_full();
        let enabled: HashSet<String> = source_specs(&cfg)
            .into_iter()
            .filter(|source| source.enabled())
            .map(|source| source.id().to_string())
            .collect();
        let mut events: Vec<Event> = self
            .store
            .load_since(cfg.ingest.backfill_hours)?
            .into_iter()
            .filter(|event| {
                enabled.contains(&event.source)
                    || event
                        .sources
                        .iter()
                        .any(|source| enabled.contains(&source.source))
            })
            .collect();
        let mut history = Vec::with_capacity(events.len());
        for event in &mut events {
            refresh_event(event, &cfg);
            event.ignition = ignition::detect(event, &history, event.ts_ingested, &cfg.ignition);
            let collisions = claim_collision::detect_collisions(
                event,
                &history,
                event.ts_ingested,
                &cfg.claim_collision,
            );
            if !collisions.is_empty() {
                event.claim_collisions = collisions;
            }
            if fresh_for_alert(event.ts_published, event.ts_ingested, &cfg.scoring)
                && (ignition::should_alert(&event.ignition)
                    || claim_collision::should_alert(&event.claim_collisions, &cfg.claim_collision))
            {
                event.alerted = true;
            }
            history.push(event.clone());
        }
        let count = events.len();

        let mut index = self.index.lock().await;
        for event in &events {
            let norm_title = normalize_title(&event.title);
            index.insert(event.clone(), norm_title, None);
            // Every URL any source used for this story must route back to it.
            for source in &event.sources {
                index.alias_raw_url(source.url.clone(), &event.id);
            }
        }
        drop(index);

        self.bus.seed(events);
        Ok(count)
    }

    pub async fn index_len(&self) -> usize {
        self.index.lock().await.tracked()
    }

    pub async fn ingest(
        &self,
        adapter_id: &str,
        tier: u8,
        feed_topics: &[String],
        items: Vec<RawItem>,
    ) -> Outcome {
        let mut outcome = Outcome::default();
        for item in items {
            match self.ingest_one(adapter_id, tier, feed_topics, item).await {
                Ok(o) => {
                    outcome.new += o.new;
                    outcome.merged += o.merged;
                    outcome.suppressed += o.suppressed;
                }
                // One bad item must not abandon the rest of the batch.
                Err(err) => tracing::warn!(adapter = adapter_id, error = %err, "dropping item"),
            }
        }

        {
            let cfg = self.cfg.load();
            self.index.lock().await.prune(cfg.dedup.window_hours);
        }
        self.health
            .record_outcome(adapter_id, outcome.new, outcome.merged, outcome.suppressed);
        outcome
    }

    async fn ingest_one(
        &self,
        adapter_id: &str,
        tier: u8,
        feed_topics: &[String],
        item: RawItem,
    ) -> anyhow::Result<Outcome> {
        let cfg = self.cfg.load();
        let raw_canonical = canonicalize_url(&item.url);

        // Tier 1: URL seen before. Resolves the overwhelming majority of items
        // without a network round trip or a similarity scan.
        let known_id = self
            .index
            .lock()
            .await
            .by_raw_url(&raw_canonical)
            .map(|e| e.id.clone());
        if let Some(id) = known_id {
            return self
                .record_sighting(&id, adapter_id, tier, feed_topics, &item, &raw_canonical)
                .await;
        }

        // Genuinely new URL — now it is worth paying for redirect resolution.
        let resolved = if cfg.ingest.resolve_redirects {
            self.resolve_redirect(&item.url, cfg.ingest.redirect_timeout_secs)
                .await
        } else {
            item.url.clone()
        };
        let canonical_url = canonicalize_url(&resolved);
        let norm_title = normalize_title(&item.title);
        let id = event_id(&canonical_url, &norm_title);

        let matched = {
            let index = self.index.lock().await;
            index.lookup(
                &id,
                &norm_title,
                &canonical_url,
                adapter_id,
                item.ts_published,
                &cfg.dedup,
            )
        };

        if let Match::Known(existing_id) = matched {
            self.index
                .lock()
                .await
                .alias_raw_url(raw_canonical.clone(), &existing_id);
            return self
                .record_sighting(
                    &existing_id,
                    adapter_id,
                    tier,
                    feed_topics,
                    &item,
                    &canonical_url,
                )
                .await;
        }

        let now = Utc::now();
        let haystack = match_haystack(&[&item.title, &item.raw_text]);
        let tickers = match_tickers(&[&item.title, &item.raw_text], &cfg.tickers);
        let topics = merge_topics(match_keys(&haystack, &cfg.topics), feed_topics);
        let hits = catalyst::detect(&item.title, &item.raw_text);
        let catalysts: Vec<String> = hits.iter().map(|hit| hit.class.to_string()).collect();
        let read_through = impact::infer(&tickers, &hits, &cfg.impacts);

        let scored = score(
            &ScoreInput {
                tier,
                topics: &topics,
                tickers: &tickers,
                title: &item.title,
                raw_text: &item.raw_text,
                ts_published: item.ts_published,
                now,
                catalyst_severity: catalyst::max_severity(&hits),
                corroborating_sources: 1,
            },
            &cfg.scoring,
        );
        let score_alert = should_alert(
            scored.score,
            &topics,
            &catalysts,
            item.ts_published,
            now,
            &cfg.scoring,
        );

        let mut event = Event {
            id: id.clone(),
            ts_published: item.ts_published,
            ts_ingested: now,
            source: adapter_id.to_string(),
            title: item.title.clone(),
            canonical_url: canonical_url.clone(),
            raw_text: item.raw_text.clone(),
            topics,
            tickers,
            score: scored.score,
            alerted: score_alert,
            sources: vec![SourceRef {
                source: adapter_id.to_string(),
                url: canonical_url.clone(),
                ts_published: item.ts_published,
                ts_ingested: now,
            }],
            score_parts: scored.parts,
            catalysts,
            read_through,
            market_session: Some(session_at(item.ts_published.unwrap_or(now))),
            ignition: vec![],
            claim_collisions: vec![],
        };

        let history = self
            .index
            .lock()
            .await
            .events_since(now - chrono::Duration::minutes(history_window_mins(&cfg)));
        event.ignition = ignition::detect(&event, &history, now, &cfg.ignition);
        event.claim_collisions =
            claim_collision::detect_collisions(&event, &history, now, &cfg.claim_collision);
        event.alerted |= fresh_for_alert(item.ts_published, now, &cfg.scoring)
            && (ignition::should_alert(&event.ignition)
                || claim_collision::should_alert(&event.claim_collisions, &cfg.claim_collision));

        if let Some(latency) = event.latency_secs()
            && latency <= cfg.scoring.max_alert_age_mins.max(0) as f64 * 60.0
        {
            self.health.record_latency(adapter_id, latency);
        }

        self.store.append(&event).await?;
        self.index
            .lock()
            .await
            .insert(event.clone(), norm_title, Some(raw_canonical));
        self.bus.publish("event", event);

        Ok(Outcome {
            new: 1,
            ..Default::default()
        })
    }

    /// A second sighting of a known story. Adds a new source, publishes a content
    /// revision from an existing source, or stays silent for an identical replay.
    async fn record_sighting(
        &self,
        event_id: &str,
        adapter_id: &str,
        tier: u8,
        feed_topics: &[String],
        item: &RawItem,
        url: &str,
    ) -> anyhow::Result<Outcome> {
        let cfg = self.cfg.load();
        let Some(mut event) = self.index.lock().await.get(event_id).cloned() else {
            return Ok(Outcome {
                suppressed: 1,
                ..Default::default()
            });
        };

        let same_source = event
            .sources
            .iter()
            .any(|source| source.source == adapter_id);
        let revised = same_source
            && (event.title != item.title
                || event.raw_text != item.raw_text
                || event.ts_published != item.ts_published);
        if same_source && !revised {
            return Ok(Outcome {
                suppressed: 1,
                ..Default::default()
            });
        }

        let now = Utc::now();
        if revised {
            event.title.clone_from(&item.title);
            event.raw_text.clone_from(&item.raw_text);
            event.ts_published = item.ts_published;
            if let Some(source) = event
                .sources
                .iter_mut()
                .find(|source| source.source == adapter_id)
            {
                source.url = url.to_string();
                source.ts_published = item.ts_published;
                source.ts_ingested = now;
            }
        } else {
            event.sources.push(SourceRef {
                source: adapter_id.to_string(),
                url: url.to_string(),
                ts_published: item.ts_published,
                ts_ingested: now,
            });
        }

        // Corroboration can only raise confidence: a higher-tier source
        // reporting the same story lifts the score, never lowers it.
        let haystack = match_haystack(&[&item.title, &item.raw_text]);
        let tickers: BTreeSet<String> = event
            .tickers
            .iter()
            .cloned()
            .chain(match_tickers(&[&item.title, &item.raw_text], &cfg.tickers))
            .collect();
        let topics: BTreeSet<String> = event
            .topics
            .iter()
            .cloned()
            .chain(merge_topics(
                match_keys(&haystack, &cfg.topics),
                feed_topics,
            ))
            .collect();
        event.tickers = tickers.into_iter().collect();
        event.topics = topics.into_iter().collect();

        // Catalysts union across every wording of the story: one wire's
        // headline may name the halt, another the bankruptcy filing.
        let hits = merged_catalysts(&[
            (&event.title, &event.raw_text),
            (&item.title, &item.raw_text),
        ]);
        event.catalysts = hits.iter().map(|hit| hit.class.to_string()).collect();
        event.read_through = impact::infer(&event.tickers, &hits, &cfg.impacts);

        let first_ingest = first_ingest_time(&event, now);
        event.market_session = Some(session_at(event.ts_published.unwrap_or(first_ingest)));

        let scored = score(
            &ScoreInput {
                tier,
                topics: &event.topics,
                tickers: &event.tickers,
                title: &item.title,
                raw_text: &item.raw_text,
                ts_published: item.ts_published,
                now,
                catalyst_severity: catalyst::max_severity(&hits),
                corroborating_sources: corroborating_sources(
                    &event,
                    first_ingest,
                    cfg.scoring.corroboration_window_mins,
                ),
            },
            &cfg.scoring,
        );
        if scored.score > event.score {
            event.score = scored.score;
            event.score_parts = scored.parts;
        }
        let current_alert = should_alert(
            event.score,
            &event.topics,
            &event.catalysts,
            item.ts_published,
            now,
            &cfg.scoring,
        );
        let history = self
            .index
            .lock()
            .await
            .events_since(now - chrono::Duration::minutes(history_window_mins(&cfg)));
        event.ignition = ignition::detect(&event, &history, now, &cfg.ignition);
        let collisions =
            claim_collision::detect_collisions(&event, &history, now, &cfg.claim_collision);
        if !collisions.is_empty() {
            event.claim_collisions = collisions;
        }
        let ignition_alert = fresh_for_alert(item.ts_published, now, &cfg.scoring)
            && ignition::should_alert(&event.ignition);
        let collision_alert = fresh_for_alert(item.ts_published, now, &cfg.scoring)
            && claim_collision::should_alert(&event.claim_collisions, &cfg.claim_collision);
        // Corroboration never retracts an alert. A content revision is different:
        // its own freshness decides whether it should notify again.
        event.alerted = if revised {
            current_alert || ignition_alert || collision_alert
        } else {
            event.alerted || current_alert || ignition_alert || collision_alert
        };

        if let Some(published) = item.ts_published {
            let latency = now.signed_duration_since(published).num_milliseconds() as f64 / 1000.0;
            if latency >= 0.0 && latency <= cfg.scoring.max_alert_age_mins.max(0) as f64 * 60.0 {
                self.health.record_latency(adapter_id, latency);
            }
        }

        self.store.append(&event).await?;
        self.index.lock().await.replace(event.clone());
        self.bus.publish("update", event);

        Ok(Outcome {
            merged: 1,
            ..Default::default()
        })
    }

    /// Follow redirects to the destination URL. Falls back to the input on any
    /// failure — an unresolvable redirect is not a reason to drop a headline.
    async fn resolve_redirect(&self, url: &str, timeout_secs: u64) -> String {
        let timeout = Duration::from_secs(timeout_secs.max(1));

        if let Ok(resp) = self.client.head(url).timeout(timeout).send().await
            && resp.status().is_success()
        {
            return resp.url().to_string();
        }
        // Plenty of newsrooms reject HEAD; retry as GET and drop the body unread.
        match self.client.get(url).timeout(timeout).send().await {
            Ok(resp) if resp.status().is_success() => resp.url().to_string(),
            _ => url.to_string(),
        }
    }
}

fn history_window_mins(cfg: &Config) -> i64 {
    cfg.ignition
        .window_mins
        .max(cfg.claim_collision.window_mins)
        .max(1)
}

/// Union of catalyst detections across several wordings of the same story,
/// keeping the strongest severity seen per class, strongest class first.
pub(crate) fn merged_catalysts(texts: &[(&str, &str)]) -> Vec<catalyst::CatalystHit> {
    let mut best: std::collections::BTreeMap<&'static str, f64> = std::collections::BTreeMap::new();
    for (title, raw_text) in texts {
        for hit in catalyst::detect(title, raw_text) {
            let entry = best.entry(hit.class).or_insert(0.0);
            if hit.severity > *entry {
                *entry = hit.severity;
            }
        }
    }
    let mut hits: Vec<catalyst::CatalystHit> = best
        .into_iter()
        .map(|(class, severity)| catalyst::CatalystHit { class, severity })
        .collect();
    hits.sort_by(|a, b| {
        b.severity
            .partial_cmp(&a.severity)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.class.cmp(b.class))
    });
    hits
}

/// When the story was first seen by any source; the anchor the corroboration
/// window is measured from.
pub(crate) fn first_ingest_time(event: &Event, fallback: DateTime<Utc>) -> DateTime<Utc> {
    event
        .sources
        .iter()
        .map(|source| source.ts_ingested)
        .min()
        .unwrap_or(fallback)
}

/// Distinct sources that reported the story within the corroboration window of
/// its first sighting. A pickup hours later is archival, not momentum.
pub(crate) fn corroborating_sources(
    event: &Event,
    first_ingest: DateTime<Utc>,
    window_mins: i64,
) -> usize {
    let window = chrono::Duration::minutes(window_mins.max(0));
    event
        .sources
        .iter()
        .filter(|source| source.ts_ingested.signed_duration_since(first_ingest) <= window)
        .map(|source| source.source.as_str())
        .collect::<HashSet<_>>()
        .len()
        .max(1)
}

fn refresh_event(event: &mut Event, cfg: &Config) {
    let parts = [event.title.as_str(), event.raw_text.as_str()];
    let haystack = match_haystack(&parts);
    event.tickers = match_tickers(&parts, &cfg.tickers);

    let mut topics: BTreeSet<String> = match_keys(&haystack, &cfg.topics).into_iter().collect();
    for source in &event.sources {
        if let Some(meta) = cfg.source_meta(&source.source)
            && meta.enabled
        {
            topics.extend(meta.topics);
        }
    }
    if event.sources.is_empty()
        && let Some(meta) = cfg.source_meta(&event.source)
        && meta.enabled
    {
        topics.extend(meta.topics);
    }
    event.topics = topics.into_iter().collect();

    let hits = merged_catalysts(&[(&event.title, &event.raw_text)]);
    event.catalysts = hits.iter().map(|hit| hit.class.to_string()).collect();
    event.read_through = impact::infer(&event.tickers, &hits, &cfg.impacts);
    let first_ingest = first_ingest_time(event, event.ts_ingested);
    event.market_session = Some(session_at(event.ts_published.unwrap_or(first_ingest)));

    let tier = cfg
        .source_meta(&event.source)
        .map(|meta| meta.tier)
        .unwrap_or(3);
    let scored = score(
        &ScoreInput {
            tier,
            topics: &event.topics,
            tickers: &event.tickers,
            title: &event.title,
            raw_text: &event.raw_text,
            ts_published: event.ts_published,
            now: Utc::now(),
            catalyst_severity: catalyst::max_severity(&hits),
            corroborating_sources: corroborating_sources(
                event,
                first_ingest,
                cfg.scoring.corroboration_window_mins,
            ),
        },
        &cfg.scoring,
    );
    event.score = scored.score;
    event.score_parts = scored.parts;
    event.alerted = should_alert(
        event.score,
        &event.topics,
        &event.catalysts,
        event.ts_published,
        Utc::now(),
        &cfg.scoring,
    );
}
