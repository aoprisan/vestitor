//! Fan-out to SSE subscribers plus the in-memory ring that backs /recent.

use crate::event::Event;
use serde::Serialize;
use std::collections::VecDeque;
use std::sync::Mutex;
use tokio::sync::broadcast;

#[derive(Debug, Clone, Serialize)]
pub struct StreamMsg {
    /// `event` for a newly seen story, `update` when an existing event gained a
    /// source or a higher score.
    pub kind: &'static str,
    #[serde(flatten)]
    pub event: Event,
}

pub struct Bus {
    tx: broadcast::Sender<StreamMsg>,
    recent: Mutex<VecDeque<Event>>,
    capacity: usize,
}

impl Bus {
    pub fn new(capacity: usize) -> Self {
        // Slow SSE clients lag rather than block the ingest path; the channel
        // depth just bounds how far behind they may fall before being dropped.
        let (tx, _rx) = broadcast::channel(1024);
        Self {
            tx,
            recent: Mutex::new(VecDeque::with_capacity(capacity.min(4096))),
            capacity,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StreamMsg> {
        self.tx.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    /// Seed the ring from disk at startup so /recent is useful immediately after
    /// a restart. Does not broadcast — nobody is listening yet, and replaying old
    /// events onto the stream is exactly the restart spam we are avoiding.
    pub fn seed(&self, events: Vec<Event>) {
        let mut ring = self.recent.lock().unwrap_or_else(|e| e.into_inner());
        for event in events {
            push_capped(&mut ring, event, self.capacity);
        }
    }

    pub fn publish(&self, kind: &'static str, event: Event) {
        {
            let mut ring = self.recent.lock().unwrap_or_else(|e| e.into_inner());
            // An update replaces the existing entry in place rather than adding a
            // second copy of the same story to /recent.
            if kind == "update"
                && let Some(slot) = ring.iter_mut().find(|e| e.id == event.id)
            {
                *slot = event.clone();
            } else {
                push_capped(&mut ring, event.clone(), self.capacity);
            }
        }
        // Err just means no subscribers; that is not a failure.
        let _ = self.tx.send(StreamMsg { kind, event });
    }

    /// Most recent first.
    pub fn recent(&self, n: usize) -> Vec<Event> {
        let ring = self.recent.lock().unwrap_or_else(|e| e.into_inner());
        ring.iter().rev().take(n).cloned().collect()
    }

    /// Number of events currently held in the /recent ring.
    pub fn buffered(&self) -> usize {
        self.recent.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

fn push_capped(ring: &mut VecDeque<Event>, event: Event, capacity: usize) {
    while ring.len() >= capacity.max(1) {
        ring.pop_front();
    }
    ring.push_back(event);
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use std::collections::BTreeMap;

    fn event(id: &str) -> Event {
        Event {
            id: id.to_string(),
            ts_published: None,
            ts_ingested: Utc::now(),
            source: "test".into(),
            title: id.to_string(),
            canonical_url: format!("https://example.com/{id}"),
            raw_text: String::new(),
            topics: vec![],
            tickers: vec![],
            score: 0.1,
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

    #[test]
    fn recent_returns_newest_first_and_respects_capacity() {
        let bus = Bus::new(3);
        for id in ["a", "b", "c", "d"] {
            bus.publish("event", event(id));
        }
        let ids: Vec<String> = bus.recent(10).into_iter().map(|e| e.id).collect();
        assert_eq!(ids, vec!["d", "c", "b"], "oldest must be evicted");
    }

    #[test]
    fn update_replaces_in_place_instead_of_duplicating() {
        let bus = Bus::new(10);
        bus.publish("event", event("a"));
        let mut updated = event("a");
        updated.score = 0.99;
        bus.publish("update", updated);

        let recent = bus.recent(10);
        assert_eq!(recent.len(), 1, "update must not add a second copy");
        assert_eq!(recent[0].score, 0.99);
    }

    #[tokio::test]
    async fn subscribers_receive_published_events() {
        let bus = Bus::new(10);
        let mut rx = bus.subscribe();
        bus.publish("event", event("a"));
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg.kind, "event");
        assert_eq!(msg.event.id, "a");
    }

    #[test]
    fn seeding_fills_recent_without_broadcasting() {
        let bus = Bus::new(10);
        let mut rx = bus.subscribe();
        bus.seed(vec![event("a"), event("b")]);
        assert_eq!(bus.buffered(), 2);
        assert!(
            rx.try_recv().is_err(),
            "seeding must not replay onto the stream"
        );
    }
}
