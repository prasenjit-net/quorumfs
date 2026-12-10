//! Metrics sampled once a second: under-replication and memory. Events, such as
//! elections and lease renewals, are counted where they happen, in the internal crates.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::time::Duration;

use tokio::time::Instant;

/// How often [`Observer`] samples.
pub(crate) const SAMPLE_EVERY: Duration = Duration::from_secs(1);

/// What this node sees at one moment. A field is `None` without its extension.
#[derive(Debug, Default)]
pub(crate) struct Sample {
    pub(crate) control_leader: bool,
    pub(crate) namespaces: Option<Vec<String>>,
    pub(crate) partitions: Option<Vec<u32>>,
    pub(crate) store_memory: Option<Memory>,
    pub(crate) cache_memory: Option<Memory>,
    pub(crate) notifications: Option<NotifySample>,
}

/// What this node's notifications hold.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct NotifySample {
    /// Bytes of published notifications held, against `notification_memory`.
    pub(crate) held_bytes: u64,
    /// This node's subscriptions.
    pub(crate) subscriptions: usize,
}

/// A memory pool, in bytes.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Memory {
    pub(crate) budget: u64,
    pub(crate) reserved: u64,
    pub(crate) used: u64,
}

/// Since when each namespace and partition has been under-replicated.
///
/// Only the control leader reports under-replication: every node sees the same tables,
/// so reporting it everywhere would count each repair once per node. A new leader starts
/// its timers from its first sample.
#[derive(Debug, Default)]
pub(crate) struct Observer {
    namespaces: HashMap<String, Instant>,
    partitions: HashMap<u32, Instant>,
}

impl Observer {
    pub(crate) fn record(&mut self, sample: Sample, now: Instant) {
        if let Some(memory) = sample.store_memory {
            record_memory("store", memory);
        }
        if let Some(memory) = sample.cache_memory {
            record_memory("cache", memory);
        }
        if let Some(n) = sample.notifications {
            metrics::gauge!("quorumfs_notifications_held_bytes").set(n.held_bytes as f64);
            metrics::gauge!("quorumfs_notifications_subscriptions").set(n.subscriptions as f64);
        }
        let leader = sample.control_leader;
        if let Some(names) = sample.namespaces {
            track(&mut self.namespaces, names, leader, now, "namespace");
        }
        if let Some(partitions) = sample.partitions {
            track(&mut self.partitions, partitions, leader, now, "partition");
        }
    }
}

fn record_memory(pool: &'static str, memory: Memory) {
    for (kind, bytes) in [
        ("budget", memory.budget),
        ("reserved", memory.reserved),
        ("used", memory.used),
    ] {
        metrics::gauge!("quorumfs_memory_bytes", "pool" => pool, "kind" => kind).set(bytes as f64);
    }
}

/// Update `since` from the items under-replicated now. An item that recovered records how
/// long its repair took.
fn track<K: Eq + Hash>(
    since: &mut HashMap<K, Instant>,
    under: Vec<K>,
    leader: bool,
    now: Instant,
    kind: &'static str,
) {
    if leader {
        let under: HashSet<K> = under.into_iter().collect();
        let repair = metrics::histogram!("quorumfs_repair_duration_seconds", "kind" => kind);
        since.retain(|item, start| {
            let still = under.contains(item);
            if !still {
                repair.record(now.duration_since(*start).as_secs_f64());
            }
            still
        });
        for item in under {
            since.entry(item).or_insert(now);
        }
    } else {
        since.clear();
    }
    let oldest = since
        .values()
        .map(|start| now.duration_since(*start))
        .max()
        .unwrap_or_default();
    metrics::gauge!("quorumfs_under_replicated", "kind" => kind).set(since.len() as f64);
    metrics::gauge!("quorumfs_under_replicated_seconds", "kind" => kind).set(oldest.as_secs_f64());
}

#[cfg(test)]
mod tests {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use metrics_util::{CompositeKey, MetricKind};

    use super::*;

    /// Metrics recorded while `f` ran.
    struct Recorded(Vec<(CompositeKey, DebugValue)>);

    fn recorded(recorder: &DebuggingRecorder, f: impl FnOnce()) -> Recorded {
        metrics::with_local_recorder(recorder, f);
        // A snapshot drains: gauges and counters go back to zero, histograms empty.
        let snapshot = recorder.snapshotter().snapshot().into_vec();
        Recorded(snapshot.into_iter().map(|(k, _, _, v)| (k, v)).collect())
    }

    impl Recorded {
        fn value(
            &self,
            kind: MetricKind,
            name: &str,
            labels: &[(&str, &str)],
        ) -> Option<&DebugValue> {
            self.0
                .iter()
                .find(|(key, _)| {
                    let (k, key) = (key.kind(), key.key());
                    k == kind
                        && key.name() == name
                        && labels
                            .iter()
                            .all(|(n, v)| key.labels().any(|l| l.key() == *n && l.value() == *v))
                })
                .map(|(_, value)| value)
        }

        fn gauge(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
            match self.value(MetricKind::Gauge, name, labels) {
                Some(DebugValue::Gauge(v)) => v.into_inner(),
                other => panic!("{name}: {other:?}"),
            }
        }

        fn histogram(&self, name: &str, labels: &[(&str, &str)]) -> Vec<f64> {
            match self.value(MetricKind::Histogram, name, labels) {
                Some(DebugValue::Histogram(values)) => {
                    values.iter().map(|v| v.into_inner()).collect()
                }
                None => Vec::new(),
                other => panic!("{name}: {other:?}"),
            }
        }
    }

    /// Whether `actual` is `expected`, give or take rounding.
    #[track_caller]
    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-9,
            "{actual} is not {expected}"
        );
    }

    fn sample(leader: bool, namespaces: &[&str]) -> Sample {
        Sample {
            control_leader: leader,
            namespaces: Some(namespaces.iter().map(|n| (*n).to_owned()).collect()),
            partitions: Some(Vec::new()),
            store_memory: Some(Memory {
                budget: 100,
                reserved: 40,
                used: 7,
            }),
            cache_memory: None,
            notifications: Some(NotifySample {
                held_bytes: 300,
                subscriptions: 2,
            }),
        }
    }

    #[test]
    fn the_leader_times_under_replication_and_records_repairs() {
        let recorder = DebuggingRecorder::new();
        let mut observer = Observer::default();
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let ns = [("kind", "namespace")];

        let r = recorded(&recorder, || {
            observer.record(sample(true, &["a"]), at(0));
            observer.record(sample(true, &["a", "b"]), at(5));
        });
        assert_close(r.gauge("quorumfs_under_replicated", &ns), 2.0);
        assert_close(r.gauge("quorumfs_under_replicated_seconds", &ns), 5.0);
        assert_close(
            r.gauge("quorumfs_under_replicated", &[("kind", "partition")]),
            0.0,
        );
        assert_close(
            r.gauge(
                "quorumfs_memory_bytes",
                &[("pool", "store"), ("kind", "used")],
            ),
            7.0,
        );
        assert!(
            r.histogram("quorumfs_repair_duration_seconds", &ns)
                .is_empty()
        );
        assert_close(r.gauge("quorumfs_notifications_held_bytes", &[]), 300.0);
        assert_close(r.gauge("quorumfs_notifications_subscriptions", &[]), 2.0);

        // `a` is repaired after 8 s.
        let r = recorded(&recorder, || observer.record(sample(true, &["b"]), at(8)));
        assert_close(r.gauge("quorumfs_under_replicated", &ns), 1.0);
        assert_close(r.gauge("quorumfs_under_replicated_seconds", &ns), 3.0);
        let repairs = r.histogram("quorumfs_repair_duration_seconds", &ns);
        assert_eq!(repairs.len(), 1);
        assert_close(repairs[0], 8.0);

        // Not the leader any more: nothing to report, and no repair recorded.
        let r = recorded(&recorder, || observer.record(sample(false, &["b"]), at(9)));
        assert_close(r.gauge("quorumfs_under_replicated", &ns), 0.0);
        assert_close(r.gauge("quorumfs_under_replicated_seconds", &ns), 0.0);
        assert!(
            r.histogram("quorumfs_repair_duration_seconds", &ns)
                .is_empty()
        );
    }
}
