//! Per-adapter health and the observed publication -> ingestion latency that the
//! 30-second target is measured against.

use chrono::{DateTime, Utc};
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

/// Rolling window of latency samples per adapter. Bounded so a long-running
/// process cannot grow this without limit.
const LATENCY_WINDOW: usize = 512;

#[derive(Debug, Default, Clone, Serialize)]
pub struct AdapterHealth {
    pub id: String,
    pub last_success: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub last_error_at: Option<DateTime<Utc>>,
    pub success_count: u64,
    pub error_count: u64,
    /// Drives the backoff delay; resets to 0 on any successful poll.
    pub consecutive_failures: u32,
    pub items_seen: u64,
    pub events_new: u64,
    pub events_merged: u64,
    pub events_suppressed: u64,
    pub latency_p50_secs: Option<f64>,
    pub latency_p95_secs: Option<f64>,
    pub latency_samples: usize,
    #[serde(skip)]
    samples: VecDeque<f64>,
}

#[derive(Default)]
pub struct HealthRegistry {
    adapters: Mutex<BTreeMap<String, AdapterHealth>>,
}

impl HealthRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    fn with<R>(&self, id: &str, f: impl FnOnce(&mut AdapterHealth) -> R) -> R {
        let mut guard = self.adapters.lock().unwrap_or_else(|e| e.into_inner());
        let entry = guard
            .entry(id.to_string())
            .or_insert_with(|| AdapterHealth {
                id: id.to_string(),
                ..Default::default()
            });
        f(entry)
    }

    /// Register an adapter so it appears in /health as soon as it is scheduled,
    /// before its first poll has produced anything.
    pub fn register(&self, id: &str) {
        self.with(id, |_| ());
    }

    pub fn forget(&self, id: &str) {
        let mut guard = self.adapters.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(id);
    }

    pub fn record_success(&self, id: &str, items: usize) {
        self.with(id, |h| {
            h.last_success = Some(Utc::now());
            h.success_count += 1;
            h.consecutive_failures = 0;
            h.items_seen += items as u64;
        });
    }

    pub fn record_error(&self, id: &str, error: &str) {
        self.with(id, |h| {
            h.last_error = Some(error.to_string());
            h.last_error_at = Some(Utc::now());
            h.error_count += 1;
            h.consecutive_failures = h.consecutive_failures.saturating_add(1);
        });
    }

    pub fn record_outcome(&self, id: &str, new: u64, merged: u64, suppressed: u64) {
        self.with(id, |h| {
            h.events_new += new;
            h.events_merged += merged;
            h.events_suppressed += suppressed;
        });
    }

    pub fn record_latency(&self, id: &str, secs: f64) {
        self.with(id, |h| {
            if h.samples.len() == LATENCY_WINDOW {
                h.samples.pop_front();
            }
            h.samples.push_back(secs);
        });
    }

    pub fn consecutive_failures(&self, id: &str) -> u32 {
        self.with(id, |h| h.consecutive_failures)
    }

    /// Snapshot with percentiles computed. Cloning is fine here: this is called
    /// once per /health request, not in the ingest path.
    pub fn snapshot(&self) -> Vec<AdapterHealth> {
        let guard = self.adapters.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .values()
            .map(|h| {
                let mut out = h.clone();
                out.latency_samples = h.samples.len();
                out.latency_p50_secs = percentile(&h.samples, 0.50);
                out.latency_p95_secs = percentile(&h.samples, 0.95);
                out.samples.clear();
                out
            })
            .collect()
    }

    /// Latency across all adapters combined.
    pub fn overall_latency(&self) -> (Option<f64>, Option<f64>, usize) {
        let guard = self.adapters.lock().unwrap_or_else(|e| e.into_inner());
        let all: VecDeque<f64> = guard
            .values()
            .flat_map(|h| h.samples.iter().copied())
            .collect();
        (percentile(&all, 0.50), percentile(&all, 0.95), all.len())
    }
}

/// Nearest-rank percentile. `None` for an empty sample set — reporting 0.0 for
/// "no data" would read as a suspiciously good latency.
fn percentile(samples: &VecDeque<f64>, q: f64) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted: Vec<f64> = samples.iter().copied().collect();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let rank = (q * sorted.len() as f64).ceil().max(1.0) as usize;
    let value = sorted[rank.min(sorted.len()) - 1];
    Some((value * 1000.0).round() / 1000.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_are_none_without_samples() {
        let reg = HealthRegistry::new();
        reg.register("a");
        let snap = reg.snapshot();
        assert_eq!(snap.len(), 1);
        assert!(snap[0].latency_p50_secs.is_none());
    }

    #[test]
    fn percentiles_use_nearest_rank() {
        let reg = HealthRegistry::new();
        for v in 1..=100 {
            reg.record_latency("a", v as f64);
        }
        let snap = reg.snapshot();
        assert_eq!(snap[0].latency_p50_secs, Some(50.0));
        assert_eq!(snap[0].latency_p95_secs, Some(95.0));
        assert_eq!(snap[0].latency_samples, 100);
    }

    #[test]
    fn success_resets_the_failure_streak() {
        let reg = HealthRegistry::new();
        reg.record_error("a", "boom");
        reg.record_error("a", "boom");
        assert_eq!(reg.consecutive_failures("a"), 2);
        reg.record_success("a", 3);
        assert_eq!(reg.consecutive_failures("a"), 0);

        let snap = reg.snapshot();
        assert_eq!(
            snap[0].error_count, 2,
            "history is kept even after recovery"
        );
        assert_eq!(snap[0].items_seen, 3);
    }

    #[test]
    fn latency_window_is_bounded() {
        let reg = HealthRegistry::new();
        for v in 0..(LATENCY_WINDOW * 2) {
            reg.record_latency("a", v as f64);
        }
        assert_eq!(reg.snapshot()[0].latency_samples, LATENCY_WINDOW);
    }
}
