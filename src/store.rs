//! Append-only JSONL persistence. One file per UTC day so the on-disk footprint
//! stays greppable and external log rotation cannot corrupt an open handle.
//!
//! Every event is written, regardless of score. A merge (same story, second
//! source) appends an updated record with the same `id`; readers resolve
//! duplicates last-wins, which keeps the file strictly append-only.

use crate::event::Event;
use anyhow::{Context, Result};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;

pub struct Store {
    dir: PathBuf,
    /// Serializes appends so two adapters cannot interleave a partial line.
    write_lock: tokio::sync::Mutex<()>,
}

impl Store {
    pub fn new(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("creating data dir {}", dir.display()))?;
        Ok(Self {
            dir,
            write_lock: tokio::sync::Mutex::new(()),
        })
    }

    fn path_for(&self, date: NaiveDate) -> PathBuf {
        self.dir
            .join(format!("events-{}.jsonl", date.format("%Y-%m-%d")))
    }

    pub async fn append(&self, event: &Event) -> Result<()> {
        let mut line = serde_json::to_string(event).context("serializing event")?;
        line.push('\n');

        let path = self.path_for(event.last_observed_at().date_naive());
        let _guard = self.write_lock.lock().await;

        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await
            .with_context(|| format!("opening {}", path.display()))?;
        file.write_all(line.as_bytes())
            .await
            .with_context(|| format!("appending to {}", path.display()))?;
        file.flush()
            .await
            .with_context(|| format!("flushing {}", path.display()))?;
        Ok(())
    }

    /// Events ingested within the last `hours`, oldest first, duplicates by id
    /// collapsed last-wins.
    ///
    /// This is what makes a restart quiet: it rebuilds the dedup index from disk
    /// so a re-poll of the same feed recognizes everything it already has.
    pub fn load_since(&self, hours: i64) -> Result<Vec<Event>> {
        let mut by_id: HashMap<String, Event> = HashMap::new();
        for event in self.load_records_since(hours)? {
            by_id.insert(event.id.clone(), event);
        }

        let mut events: Vec<Event> = by_id.into_values().collect();
        events.sort_by_key(|e| e.ts_ingested);
        Ok(events)
    }

    /// Every persisted revision inside the window, oldest first. Replay uses
    /// this instead of the last-wins view so a same-URL claim reversal remains
    /// observable and can be evaluated under current collision settings.
    pub fn load_records_since(&self, hours: i64) -> Result<Vec<Event>> {
        let cutoff = Utc::now() - Duration::hours(hours.max(0));
        let mut events = Vec::new();

        for path in self.files_covering(cutoff)? {
            let Ok(text) = std::fs::read_to_string(&path) else {
                tracing::warn!(path = %path.display(), "could not read event file, skipping");
                continue;
            };
            for (lineno, line) in text.lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Event>(line) {
                    // A partially written final line is normal after an unclean
                    // shutdown — skip it rather than failing the whole load.
                    Err(err) => tracing::warn!(
                        path = %path.display(),
                        line = lineno + 1,
                        error = %err,
                        "skipping malformed jsonl record"
                    ),
                    Ok(event) if event.last_observed_at() >= cutoff => {
                        events.push(event);
                    }
                    Ok(_) => {}
                }
            }
        }

        events.sort_by_key(Event::last_observed_at);
        Ok(events)
    }

    /// Day files that could contain events at or after `cutoff`. Includes the day
    /// before the cutoff, since a record's file is chosen by latest observation.
    fn files_covering(&self, cutoff: DateTime<Utc>) -> Result<Vec<PathBuf>> {
        let first = (cutoff - Duration::days(1)).date_naive();
        let mut files: Vec<(NaiveDate, PathBuf)> = Vec::new();

        for entry in std::fs::read_dir(&self.dir)
            .with_context(|| format!("listing {}", self.dir.display()))?
        {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(date_part) = name
                .strip_prefix("events-")
                .and_then(|n| n.strip_suffix(".jsonl"))
            else {
                continue;
            };
            let Ok(date) = NaiveDate::parse_from_str(date_part, "%Y-%m-%d") else {
                continue;
            };
            if date >= first {
                files.push((date, path));
            }
        }

        files.sort();
        Ok(files.into_iter().map(|(_, p)| p).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{Event, SourceRef};
    use std::collections::BTreeMap;

    fn event(id: &str, ts: DateTime<Utc>) -> Event {
        Event {
            id: id.to_string(),
            ts_published: Some(ts),
            ts_ingested: ts,
            source: "test".into(),
            title: "t".into(),
            canonical_url: "https://example.com/a".into(),
            raw_text: String::new(),
            topics: vec![],
            tickers: vec![],
            score: 0.5,
            alerted: false,
            sources: vec![],
            score_parts: BTreeMap::new(),
            catalysts: vec![],
            read_through: vec![],
            market_session: None,
            ignition: vec![],
            claim_collisions: vec![],
        }
    }

    fn tempdir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vestitor-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn roundtrips_events_and_collapses_duplicate_ids_last_wins() {
        let dir = tempdir("roundtrip");
        let store = Store::new(&dir).unwrap();
        let now = Utc::now();

        store.append(&event("a", now)).await.unwrap();
        let mut updated = event("a", now);
        updated.score = 0.9;
        store.append(&updated).await.unwrap();
        store.append(&event("b", now)).await.unwrap();

        let loaded = store.load_since(24).unwrap();
        assert_eq!(loaded.len(), 2, "duplicate id must collapse to one record");
        let a = loaded.iter().find(|e| e.id == "a").unwrap();
        assert_eq!(a.score, 0.9, "later record must win");

        let records = store.load_records_since(24).unwrap();
        assert_eq!(records.len(), 3, "replay must retain the updated revision");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn events_outside_the_window_are_not_loaded() {
        let dir = tempdir("window");
        let store = Store::new(&dir).unwrap();
        store
            .append(&event("old", Utc::now() - Duration::hours(50)))
            .await
            .unwrap();
        store.append(&event("new", Utc::now())).await.unwrap();

        let loaded = store.load_since(12).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id, "new");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn malformed_line_does_not_abort_the_load() {
        let dir = tempdir("malformed");
        let store = Store::new(&dir).unwrap();
        store.append(&event("good", Utc::now())).await.unwrap();

        let path = store.path_for(Utc::now().date_naive());
        // Simulate a torn write from an unclean shutdown.
        std::fs::write(
            &path,
            format!(
                "{}{{\"id\":\"trunc\"",
                std::fs::read_to_string(&path).unwrap()
            ),
        )
        .unwrap();

        let loaded = store.load_since(24).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id, "good");

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_recent_revision_of_an_old_story_is_stored_and_loaded_as_recent() {
        let dir = tempdir("recent-revision");
        let store = Store::new(&dir).unwrap();
        let old_time = Utc::now() - Duration::days(2);
        let old = event("long-lived", old_time);
        store.append(&old).await.unwrap();

        let mut revision = old.clone();
        revision.score = 0.9;
        revision.sources = vec![SourceRef {
            source: "test".into(),
            url: revision.canonical_url.clone(),
            ts_published: None,
            ts_ingested: Utc::now(),
        }];
        store.append(&revision).await.unwrap();

        let records = store.load_records_since(1).unwrap();
        assert_eq!(
            records.len(),
            1,
            "only the recent revision is in the window"
        );
        assert_eq!(records[0].score, 0.9);
        assert_eq!(store.load_since(1).unwrap().len(), 1);

        std::fs::remove_dir_all(&dir).unwrap();
    }
}
