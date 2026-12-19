//! The bundled daemon installs this recorder only with --admin-sock.
//! Store fixed-size summaries for known device and scheduling series. Do
//! not retain method names, request identifiers or samples in the recorder.
use crate::managed::admin::Series;
use metrics::{
    Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

#[derive(Default)]
struct Summary {
    count: AtomicU64,
    sum: AtomicU64,
}

impl HistogramFn for Summary {
    fn record(&self, value: f64) {
        self.count.fetch_add(1, Relaxed);
        // Keep seconds as integer nanoseconds, and frames/units as integers.
        self.sum.fetch_add(value.round() as u64, Relaxed);
    }
}

struct Seconds(Arc<Summary>);
impl HistogramFn for Seconds {
    fn record(&self, value: f64) {
        self.0.record(value * 1e9);
    }
}

#[derive(Default)]
struct Registry {
    counters: HashMap<Key, Arc<AtomicU64>>,
    histograms: HashMap<Key, Arc<Summary>>,
}

#[derive(Clone, Default)]
pub struct Diagnostics(Arc<Mutex<Registry>>);

fn tracked(key: &Key) -> bool {
    key.name().starts_with("ruapc.managed.") || key.name().starts_with("ruapc.rdma.read.")
}

impl Diagnostics {
    pub(super) fn snapshot(&self) -> Vec<Series> {
        let registry = self.0.lock().unwrap();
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

impl Recorder for Diagnostics {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        if !tracked(key) {
            return Counter::noop();
        }
        Counter::from_arc(
            self.0
                .lock()
                .unwrap()
                .counters
                .entry(key.clone())
                .or_default()
                .clone(),
        )
    }

    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        if !tracked(key) {
            return Histogram::noop();
        }
        let handle = self
            .0
            .lock()
            .unwrap()
            .histograms
            .entry(key.clone())
            .or_default()
            .clone();
        if key.name().ends_with(".seconds") {
            Histogram::from_arc(Arc::new(Seconds(handle)))
        } else {
            Histogram::from_arc(handle)
        }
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
