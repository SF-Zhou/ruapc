//! Recorder fixture shared by the unit and integration tests.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, atomic::Ordering},
};

use metrics::{
    Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SetRecorderError,
    SharedString, Unit, atomics::AtomicU64,
};

/// Recorded values for one metric series.
#[derive(Debug)]
pub enum DebugValue {
    Counter(u64),
    Gauge(f64),
    Histogram(Vec<f64>),
}

/// All registered series and their optional descriptions and units.
pub type Snapshot = Vec<(Key, Option<Unit>, Option<SharedString>, DebugValue)>;

/// Collects metrics in memory for test assertions.
#[derive(Clone, Default)]
pub struct TestRecorder {
    metrics: Arc<Mutex<TestMetrics>>,
}

impl TestRecorder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn install(self) -> Result<(), SetRecorderError<Self>> {
        metrics::set_global_recorder(self)
    }

    /// Drains samples and resets counters and gauges while retaining their keys.
    pub fn snapshot(&self) -> Snapshot {
        let metrics = self.metrics.lock().unwrap();
        let mut snapshot = Snapshot::new();
        metrics.counters.snapshot(&mut snapshot, |counter| {
            DebugValue::Counter(counter.swap(0, Ordering::SeqCst))
        });
        metrics.gauges.snapshot(&mut snapshot, |gauge| {
            DebugValue::Gauge(f64::from_bits(gauge.swap(0, Ordering::SeqCst)))
        });
        metrics.histograms.snapshot(&mut snapshot, |histogram| {
            DebugValue::Histogram(std::mem::take(&mut *histogram.0.lock().unwrap()))
        });
        snapshot
    }
}

impl Recorder for TestRecorder {
    fn describe_counter(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.metrics
            .lock()
            .unwrap()
            .counters
            .describe(key, unit, description);
    }

    fn describe_gauge(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.metrics
            .lock()
            .unwrap()
            .gauges
            .describe(key, unit, description);
    }

    fn describe_histogram(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.metrics
            .lock()
            .unwrap()
            .histograms
            .describe(key, unit, description);
    }

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(self.metrics.lock().unwrap().counters.handle(key))
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(self.metrics.lock().unwrap().gauges.handle(key))
    }

    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(self.metrics.lock().unwrap().histograms.handle(key))
    }
}

#[derive(Default)]
struct TestMetrics {
    counters: Series<AtomicU64>,
    gauges: Series<AtomicU64>,
    histograms: Series<Samples>,
}

#[derive(Default)]
struct Series<T> {
    handles: HashMap<Key, Arc<T>>,
    descriptions: HashMap<KeyName, (Option<Unit>, SharedString)>,
}

impl<T: Default> Series<T> {
    fn describe(&mut self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        let metadata = self.descriptions.entry(key).or_default();
        metadata.0 = unit.or(metadata.0);
        metadata.1 = description;
    }

    fn handle(&mut self, key: &Key) -> Arc<T> {
        self.handles.entry(key.clone()).or_default().clone()
    }

    fn snapshot(&self, snapshot: &mut Snapshot, value: impl Fn(&T) -> DebugValue) {
        snapshot.extend(self.handles.iter().map(|(key, handle)| {
            let (unit, description) = self
                .descriptions
                .get(&key.name_shared())
                .map_or((None, None), |(unit, description)| {
                    (*unit, Some(description.clone()))
                });
            (key.clone(), unit, description, value(handle))
        }));
    }
}

#[derive(Default)]
struct Samples(Mutex<Vec<f64>>);

impl HistogramFn for Samples {
    fn record(&self, value: f64) {
        self.0.lock().unwrap().push(value);
    }
}
