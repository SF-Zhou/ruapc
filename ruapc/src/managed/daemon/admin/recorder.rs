//! The bundled daemon installs this recorder only with --admin-sock.
//! Store fixed-size summaries for known device and scheduling series. Do
//! not retain method names, request identifiers or samples in the recorder.
use crate::managed::admin::Series;
use metrics::{
    Counter, CounterFn, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit, atomics::AtomicU64,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, atomic::Ordering::Relaxed},
};

#[derive(Default)]
struct Summary {
    count: AtomicU64,
    sum: AtomicU64,
}

struct TrackedCounter {
    local: Arc<AtomicU64>,
    export: Counter,
}

impl CounterFn for TrackedCounter {
    fn increment(&self, value: u64) {
        self.local.increment(value);
        self.export.increment(value);
    }

    fn absolute(&self, value: u64) {
        self.local.absolute(value);
        self.export.absolute(value);
    }
}

struct TrackedHistogram {
    local: Arc<Summary>,
    export: Histogram,
    seconds: bool,
}

impl HistogramFn for TrackedHistogram {
    fn record(&self, value: f64) {
        // Only the admin snapshot converts seconds to integer nanoseconds.
        let sample = if self.seconds { value * 1e9 } else { value };
        self.local.count.fetch_add(1, Relaxed);
        self.local.sum.fetch_add(sample.round() as u64, Relaxed);
        self.export.record(value);
    }
}

#[derive(Default)]
struct Registry {
    counters: HashMap<Key, Arc<AtomicU64>>,
    histograms: HashMap<Key, Arc<Summary>>,
}

#[derive(Clone, Default)]
pub struct Diagnostics {
    registry: Arc<Mutex<Registry>>,
}

pub(super) struct AdminRecorder<R> {
    pub(super) local: Diagnostics,
    pub(super) exporter: R,
}

fn tracked(key: &Key) -> bool {
    key.name().starts_with("ruapc.managed.") || key.name().starts_with("ruapc.rdma.read.")
}

impl Diagnostics {
    pub(super) fn snapshot(&self) -> Vec<Series> {
        let registry = self.registry.lock().unwrap();
        let mut rows = Vec::new();
        let mut push = |key: &Key, value, count| {
            rows.push(Series {
                name: key.name().to_owned(),
                labels: key
                    .labels()
                    .map(|l| (l.key().to_owned(), l.value().to_owned()))
                    .collect(),
                value,
                count,
            });
        };
        for (key, counter) in &registry.counters {
            push(key, counter.load(Relaxed), None);
        }
        for (key, histogram) in &registry.histograms {
            push(
                key,
                histogram.sum.load(Relaxed),
                Some(histogram.count.load(Relaxed)),
            );
        }
        rows.sort_by(|a, b| (&a.name, &a.labels).cmp(&(&b.name, &b.labels)));
        rows
    }
}

impl<R: Recorder> Recorder for AdminRecorder<R> {
    fn describe_counter(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.exporter.describe_counter(key, unit, description);
    }

    fn describe_histogram(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.exporter.describe_histogram(key, unit, description);
    }

    fn describe_gauge(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.exporter.describe_gauge(key, unit, description);
    }

    fn register_gauge(&self, key: &Key, metadata: &Metadata<'_>) -> Gauge {
        self.exporter.register_gauge(key, metadata)
    }

    fn register_counter(&self, key: &Key, metadata: &Metadata<'_>) -> Counter {
        let export = self.exporter.register_counter(key, metadata);
        if !tracked(key) {
            return export;
        }
        let mut registry = self.local.registry.lock().unwrap();
        let local = registry.counters.entry(key.clone()).or_default().clone();
        Counter::from_arc(Arc::new(TrackedCounter { local, export }))
    }

    fn register_histogram(&self, key: &Key, metadata: &Metadata<'_>) -> Histogram {
        let export = self.exporter.register_histogram(key, metadata);
        if !tracked(key) {
            return export;
        }
        let mut registry = self.local.registry.lock().unwrap();
        let local = registry.histograms.entry(key.clone()).or_default().clone();
        Histogram::from_arc(Arc::new(TrackedHistogram {
            local,
            export,
            seconds: key.name().ends_with(".seconds"),
        }))
    }
}

// Per-SDK handles live for that connection only. Never store a PID or a
// client ID as a label in the process-wide recorder.
#[derive(Default)]
pub(in crate::managed::daemon) struct Traffic {
    accepted: Arc<AtomicU64>,
    rejected: Arc<AtomicU64>,
}

impl Traffic {
    pub(super) fn handles(&self) -> Handles {
        Handles {
            accepted: Counter::from_arc(self.accepted.clone()),
            rejected: Counter::from_arc(self.rejected.clone()),
        }
    }
    pub(super) fn counts(&self) -> (u64, u64) {
        (self.accepted.load(Relaxed), self.rejected.load(Relaxed))
    }
}

pub(in crate::managed::daemon) struct Handles {
    pub accepted: Counter,
    pub rejected: Counter,
}

#[test]
fn admin_filters_and_converts_only_its_own_samples() {
    use crate::test_utils::{DebugValue, TestRecorder};

    const SECONDS: &str = "ruapc.managed.drain.duration.seconds";
    const REQUESTS: &str = "ruapc.managed.requests.total";
    const ACTIVE: &str = "ruapc.connections.active";
    let exporter = TestRecorder::new();
    let (config, recorder) = super::Config::with_exporter("admin.sock".into(), exporter.clone());
    metrics::with_local_recorder(&recorder, || {
        metrics::histogram!(SECONDS).record(0.25);
        let requests = metrics::counter!(REQUESTS);
        requests.absolute(4);
        requests.increment(1);
        metrics::gauge!(ACTIVE).set(2.0);
    });

    let local = config.recorder.snapshot();
    assert_eq!(local.len(), 2);
    let row = |name| local.iter().find(|row| row.name == name).unwrap();
    assert_eq!(row(SECONDS).value, 250_000_000);
    assert_eq!(row(SECONDS).count, Some(1));
    assert_eq!(row(REQUESTS).value, 5);

    let exported = exporter.snapshot();
    let value = |name| {
        &exported
            .iter()
            .find(|(key, ..)| key.name() == name)
            .unwrap()
            .3
    };
    assert!(matches!(value(SECONDS), DebugValue::Histogram(samples) if samples == &[0.25]));
    assert!(matches!(value(REQUESTS), DebugValue::Counter(5)));
    assert!(matches!(value(ACTIVE), DebugValue::Gauge(2.0)));
}

#[test]
fn admin_collects_local_samples_without_an_exporter() {
    const FRAMES: &str = "ruapc.managed.drain.frames";
    const BYTES: &str = "ruapc.rdma.read.bytes.total";
    let (config, recorder) = super::Config::with_recorder("admin.sock".into());
    metrics::with_local_recorder(&recorder, || {
        metrics::counter!(BYTES, "device" => "test0").increment(1024);
        metrics::histogram!(FRAMES).record(3.0);
        metrics::histogram!(FRAMES).record(5.0);
    });

    let rows = config.recorder.snapshot();
    assert_eq!(rows.len(), 2);
    let row = |name| rows.iter().find(|row| row.name == name).unwrap();
    assert_eq!(row(BYTES).labels["device"], "test0");
    assert_eq!(row(BYTES).value, 1024);
    assert_eq!(row(FRAMES).count, Some(2));
    assert_eq!(row(FRAMES).value, 8);
}

#[test]
fn admin_forwards_untracked_metrics_and_their_descriptions() {
    use crate::test_utils::{DebugValue, TestRecorder};

    const CALLS: &str = "ruapc.client.calls.total";
    const ACTIVE: &str = "ruapc.client.calls.inflight";
    const DURATION: &str = "ruapc.client.call.duration.seconds";
    let exporter = TestRecorder::new();
    let (config, recorder) = super::Config::with_exporter("admin.sock".into(), exporter.clone());
    metrics::with_local_recorder(&recorder, || {
        metrics::describe_counter!(CALLS, Unit::Count, "Completed calls");
        metrics::describe_gauge!(ACTIVE, Unit::Count, "Active calls");
        metrics::describe_histogram!(DURATION, Unit::Seconds, "Call duration");
        metrics::counter!(CALLS).increment(3);
        metrics::gauge!(ACTIVE).set(2.0);
        metrics::histogram!(DURATION).record(0.125);
    });

    assert!(config.recorder.snapshot().is_empty());
    let exported = exporter.snapshot();
    assert_eq!(exported.len(), 3);
    let sample = |name, unit, description| {
        let row = exported
            .iter()
            .find(|(key, ..)| key.name() == name)
            .unwrap();
        assert_eq!(row.1, Some(unit));
        assert_eq!(row.2.as_deref(), Some(description));
        &row.3
    };
    assert!(matches!(
        sample(CALLS, Unit::Count, "Completed calls"),
        DebugValue::Counter(3)
    ));
    assert!(matches!(
        sample(ACTIVE, Unit::Count, "Active calls"),
        DebugValue::Gauge(2.0)
    ));
    assert!(matches!(
        sample(DURATION, Unit::Seconds, "Call duration"),
        DebugValue::Histogram(values) if values == &[0.125]
    ));
}
