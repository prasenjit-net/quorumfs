//! Capture the metrics a cluster records.

use std::collections::HashMap;
use std::sync::Mutex;

use metrics::LocalRecorderGuard;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use metrics_util::{CompositeKey, MetricKind};

/// Records the metrics emitted while it lives, summed over every node.
///
/// A snapshot of the recorder drains it, so this keeps running figures: counters' totals,
/// every histogram sample, and each gauge's largest value.
pub struct Metrics {
    snapshotter: Snapshotter,
    seen: Mutex<HashMap<CompositeKey, Seen>>,
    _guard: Option<LocalRecorderGuard<'static>>,
}

#[derive(Default)]
struct Seen {
    total: u64,
    max: f64,
    samples: Vec<f64>,
}

impl Metrics {
    /// Capture on this thread. A simulation runs on the test's thread, so this captures
    /// every simulated node. Create it before the cluster, so handles made at start-up
    /// register here too.
    pub fn capture() -> Self {
        // One small recorder per test: leaked so the thread-local guard can borrow it.
        let recorder: &'static DebuggingRecorder = Box::leak(Box::new(DebuggingRecorder::new()));
        Self {
            snapshotter: recorder.snapshotter(),
            seen: Mutex::new(HashMap::new()),
            _guard: Some(metrics::set_default_local_recorder(recorder)),
        }
    }

    /// Capture on every thread, as the process's global recorder: for nodes running on
    /// their own runtimes. Once per test binary.
    pub fn global() -> Self {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder
            .install()
            .expect("the first global recorder of this test binary");
        Self {
            snapshotter,
            seen: Mutex::new(HashMap::new()),
            _guard: None,
        }
    }

    /// The total of counter `name` over every label set that includes `labels`.
    pub fn counter(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        self.fold(MetricKind::Counter, name, labels, |s| s.total)
            .into_iter()
            .sum()
    }

    /// The largest value gauge `name` has had, over every label set that includes
    /// `labels`; `None` if it was never set.
    pub fn gauge_max(&self, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
        self.fold(MetricKind::Gauge, name, labels, |s| s.max)
            .into_iter()
            .reduce(f64::max)
    }

    /// Every sample of histogram `name`, over every label set that includes `labels`.
    pub fn histogram(&self, name: &str, labels: &[(&str, &str)]) -> Vec<f64> {
        self.fold(MetricKind::Histogram, name, labels, |s| s.samples.clone())
            .concat()
    }

    fn fold<R>(
        &self,
        kind: MetricKind,
        name: &str,
        labels: &[(&str, &str)],
        f: impl Fn(&Seen) -> R,
    ) -> Vec<R> {
        let mut seen = self.seen.lock().expect("metrics lock");
        for (key, _, _, value) in self.snapshotter.snapshot().into_vec() {
            let s = seen.entry(key).or_default();
            match value {
                DebugValue::Counter(n) => s.total += n,
                DebugValue::Gauge(v) => s.max = s.max.max(v.into_inner()),
                DebugValue::Histogram(values) => {
                    s.samples.extend(values.into_iter().map(|v| v.into_inner()));
                }
            }
        }
        seen.iter()
            .filter(|(key, _)| {
                let (k, key) = (key.kind(), key.key());
                k == kind
                    && key.name() == name
                    && labels
                        .iter()
                        .all(|(n, v)| key.labels().any(|l| l.key() == *n && l.value() == *v))
            })
            .map(|(_, s)| f(s))
            .collect()
    }
}
