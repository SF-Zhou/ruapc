//! Metric instrumentation via the [`metrics`] facade, enabled by default.
//!
//! RuaPC only *emits* metrics; it never renders or exports them. Install
//! any [`metrics::Recorder`] (e.g. `metrics-exporter-prometheus`,
//! `metrics-exporter-statsd`, ...) to collect them — without one, every
//! emission is a no-op.
//!
//! Per-method handles are cached in each [`State`](crate::State). Install the
//! recorder before traffic so newly registered handles bind to it. See the
//! [metrics guide] for call boundaries, labels and Prometheus queries.
//!
//! [metrics guide]: https://github.com/SF-Zhou/ruapc/blob/main/docs/metrics.md
//!
//! # Emitted metrics
//!
//! | name | type | labels |
//! |------|------|--------|
//! | `ruapc.server.calls.total` | counter | `method`, `transport`, `status` |
//! | `ruapc.server.call.duration.seconds` | histogram | `method`, `transport`, `status` |
//! | `ruapc.client.calls.total` | counter | `method`, `transport`, `status` |
//! | `ruapc.client.call.duration.seconds` | histogram | `method`, `transport`, `status` |
//! | `ruapc.server.calls.inflight` | gauge | `method` |
//! | `ruapc.client.calls.inflight` | gauge | `method` |
//! | `ruapc.connections.active` | gauge | `transport` |
//! | `ruapc.data.frames.total` | counter | `direction` |
//! | `ruapc.data.bytes.total` | counter | `direction` |
//! | `ruapc.data.frames.discarded.total` | counter | |
//! | `ruapc.managed.requests.total` | counter | `path` |
//! | `ruapc.managed.drain.frames` | histogram | |
//! | `ruapc.managed.drain.duration.seconds` | histogram | |
//! | `ruapc.managed.submission.frames` | histogram | |
//! | `ruapc.managed.completion.frames` | histogram | |

use std::{
    sync::{Arc, OnceLock},
    time::Instant,
};

use dashmap::DashMap;
use foldhash::fast::RandomState;
use metrics::{
    Counter, Gauge, Histogram, Label, Unit, counter, describe_counter, describe_gauge,
    describe_histogram, gauge, histogram,
};

use crate::{ErrorKind, Socket, Transport};

/// Transport labels use the same spelling as the connection gauge.
#[derive(Clone, Copy)]
pub(crate) enum MetricTransport {
    Tcp,
    Ws,
    Http,
    Rdma,
    Unknown,
}

impl MetricTransport {
    const COUNT: usize = Self::Unknown as usize + 1;

    const fn label(self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Ws => "WS",
            Self::Http => "HTTP",
            Self::Rdma => "RDMA",
            Self::Unknown => "unknown",
        }
    }
}

impl From<Transport> for MetricTransport {
    fn from(transport: Transport) -> Self {
        match transport {
            Transport::TCP => Self::Tcp,
            Transport::WS => Self::Ws,
            Transport::HTTP => Self::Http,
            Transport::RDMA => Self::Rdma,
        }
    }
}

impl From<&Socket> for MetricTransport {
    fn from(socket: &Socket) -> Self {
        match socket {
            Socket::TCP(_) => Self::Tcp,
            Socket::WS(_) => Self::Ws,
            Socket::HTTP(_) => Self::Http,
            #[cfg(feature = "rdma")]
            Socket::RDMA(_) => Self::Rdma,
        }
    }
}

/// Bounded completion classification shared with generated dispatch code.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CallStatus {
    Ok,
    Cancelled,
    ApplicationError,
    Timeout,
    Overloaded,
    HandlerPanic,
    MethodNotFound,
    InvalidArgument,
    CodecError,
    ConnectionError,
    TransportError,
    BufferError,
    InternalError,
}

impl CallStatus {
    const COUNT: usize = Self::InternalError as usize + 1;

    const fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Cancelled => "cancelled",
            Self::ApplicationError => "application_error",
            Self::Timeout => "timeout",
            Self::Overloaded => "overloaded",
            Self::HandlerPanic => "handler_panic",
            Self::MethodNotFound => "method_not_found",
            Self::InvalidArgument => "invalid_argument",
            Self::CodecError => "codec_error",
            Self::ConnectionError => "connection_error",
            Self::TransportError => "transport_error",
            Self::BufferError => "buffer_error",
            Self::InternalError => "internal_error",
        }
    }
}

impl From<&ErrorKind> for CallStatus {
    fn from(kind: &ErrorKind) -> Self {
        use ErrorKind::*;
        match kind {
            Timeout | RdmaReadTimeout => Self::Timeout,
            Overloaded | RdmaRateLimited => Self::Overloaded,
            HandlerPanic => Self::HandlerPanic,
            InvalidArgument | InvalidCopyOp => Self::InvalidArgument,
            BufferTooSmall | BuffersInUse | MissingBufferInfo => Self::BufferError,
            SerializeFailed | DeserializeFailed | SerdeJsonError | ParseMsgFailed => {
                Self::CodecError
            }
            NotConnected
            | ConnectionClosed
            | TcpConnectFailed
            | TcpBindFailed
            | WebSocketConnectFailed
            | WebSocketAcceptFailed
            | WebSocketClosed
            | HttpUpgradeFailed => Self::ConnectionError,
            TcpSendMsgFailed | TcpRecvMsgFailed | WebSocketSendFailed | WebSocketRecvFailed
            | HttpWaitRspFailed | HttpBuildReqFailed | HttpSendReqFailed | RdmaSendFailed
            | RdmaRecvFailed => Self::TransportError,
            RdmaError(_) => Self::TransportError,
            Unknown(_) => Self::InternalError,
        }
    }
}

#[derive(Clone, Copy)]
enum Side {
    Client,
    Server,
}

impl Side {
    const fn metric_names(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Client => (
                "ruapc.client.calls.total",
                "ruapc.client.call.duration.seconds",
                "ruapc.client.calls.inflight",
            ),
            Self::Server => (
                "ruapc.server.calls.total",
                "ruapc.server.call.duration.seconds",
                "ruapc.server.calls.inflight",
            ),
        }
    }
}

struct CompletionMetrics {
    calls: Counter,
    duration: Histogram,
}

type StatusHandles = [OnceLock<CompletionMetrics>; CallStatus::COUNT];

/// Handles for one method, with completion series initialized as they occur.
pub(crate) struct MethodMetrics {
    method: String,
    side: Side,
    inflight: Gauge,
    completions: [OnceLock<Box<StatusHandles>>; MetricTransport::COUNT],
}

impl MethodMetrics {
    /// Starts accounting that settles on completion, cancellation or panic.
    #[inline]
    pub(crate) fn start_at(
        self: Arc<Self>,
        transport: MetricTransport,
        start: Instant,
    ) -> MethodCall {
        self.inflight.increment(1.0);
        MethodCall {
            metrics: self,
            transport,
            start,
            status: None,
        }
    }

    fn new(side: Side, method: &str) -> Self {
        let (_, _, inflight) = side.metric_names();
        Self {
            method: method.to_owned(),
            inflight: gauge!(inflight, "method" => method.to_owned()),
            side,
            completions: Default::default(),
        }
    }

    pub(crate) fn record_unadmitted(
        &self,
        transport: MetricTransport,
        start: Instant,
        status: CallStatus,
    ) {
        self.record_completion(transport, start.elapsed().as_secs_f64(), status);
    }

    fn record_completion(&self, transport: MetricTransport, seconds: f64, status: CallStatus) {
        let by_status = self.completions[transport as usize].get_or_init(Box::default);
        let completion = by_status[status as usize].get_or_init(|| {
            let (calls, duration, _) = self.side.metric_names();
            let labels = [
                Label::new("method", self.method.clone()),
                Label::from_static_parts("transport", transport.label()),
                Label::from_static_parts("status", status.label()),
            ];
            CompletionMetrics {
                calls: counter!(calls, labels.iter()),
                duration: histogram!(duration, Vec::from(labels)),
            }
        });
        completion.calls.increment(1);
        completion.duration.record(seconds);
    }
}

/// Owns the accounting for one started call.
pub(crate) struct MethodCall {
    metrics: Arc<MethodMetrics>,
    transport: MetricTransport,
    start: Instant,
    status: Option<CallStatus>,
}

impl MethodCall {
    pub(crate) fn finish(mut self, status: CallStatus) {
        self.status = Some(status);
    }
}

impl Drop for MethodCall {
    fn drop(&mut self) {
        let status = self.status.unwrap_or_else(|| {
            if std::thread::panicking() {
                match self.metrics.side {
                    Side::Client => CallStatus::InternalError,
                    Side::Server => CallStatus::HandlerPanic,
                }
            } else {
                CallStatus::Cancelled
            }
        });
        let duration = self.start.elapsed().as_secs_f64();
        self.metrics.inflight.decrement(1.0);
        self.metrics
            .record_completion(self.transport, duration, status);
    }
}

/// Data-frame metric handles, bound to the recorder at first use.
struct DataMetrics {
    sent_frames: Counter,
    sent_bytes: Counter,
    received_frames: Counter,
    received_bytes: Counter,
    discarded_frames: Counter,
}

impl DataMetrics {
    fn new() -> Self {
        Self {
            sent_frames: counter!("ruapc.data.frames.total", "direction" => "sent"),
            sent_bytes: counter!("ruapc.data.bytes.total", "direction" => "sent"),
            received_frames: counter!("ruapc.data.frames.total", "direction" => "received"),
            received_bytes: counter!("ruapc.data.bytes.total", "direction" => "received"),
            discarded_frames: counter!("ruapc.data.frames.discarded.total"),
        }
    }
}

#[derive(Default)]
struct MethodCache {
    described: OnceLock<()>,
    by_method: DashMap<String, Arc<MethodMetrics>, RandomState>,
}

impl MethodCache {
    fn intern(&self, side: Side, method: &str) -> Arc<MethodMetrics> {
        if let Some(handles) = self.by_method.get(method) {
            return handles.clone();
        }
        self.described.get_or_init(|| {
            let (calls, duration, inflight) = side.metric_names();
            describe_counter!(calls, Unit::Count, "RPC calls completed on this side");
            describe_histogram!(
                duration,
                Unit::Seconds,
                "Duration of completed RPC calls on this side"
            );
            describe_gauge!(
                inflight,
                Unit::Count,
                "RPC calls currently in flight on this side"
            );
        });
        self.by_method
            .entry(method.to_owned())
            .or_insert_with(|| Arc::new(MethodMetrics::new(side, method)))
            .clone()
    }
}

/// Bounded, per-daemon handles. One observation per ready group avoids
/// looking up per-method labels in the ring or dispatch workers.
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub(crate) struct ManagedMetrics {
    window: Histogram,
    scheduling: Histogram,
    drain: Histogram,
    duration: Histogram,
    submission: Histogram,
    completion: Histogram,
    inline: Counter,
    forwarded: Counter,
    rejected: Counter,
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
impl ManagedMetrics {
    fn new() -> Self {
        Self {
            window: histogram!("ruapc.managed.bulk.window.units"),
            scheduling: histogram!("ruapc.managed.bulk.admission.seconds"),
            drain: histogram!("ruapc.managed.drain.frames"),
            duration: histogram!("ruapc.managed.drain.duration.seconds"),
            submission: histogram!("ruapc.managed.submission.frames"),
            completion: histogram!("ruapc.managed.completion.frames"),
            inline: counter!("ruapc.managed.requests.total", "path" => "inline"),
            forwarded: counter!("ruapc.managed.requests.total", "path" => "forwarded"),
            rejected: counter!("ruapc.managed.requests.total", "path" => "rejected"),
        }
    }

    pub(crate) fn dispatched(&self, limit: usize, start: Instant) {
        self.window.record(limit as f64);
        self.scheduling.record(start.elapsed().as_secs_f64());
    }

    pub(crate) fn drained(&self, count: usize, start: Instant) {
        let elapsed = start.elapsed();
        self.drain.record(count as f64);
        self.duration.record(elapsed.as_secs_f64());
    }

    pub(crate) fn submitted(&self, frames: usize) {
        self.inline.increment(frames as u64);
        self.submission.record(frames as f64);
    }

    pub(crate) fn completions(&self, frames: usize) {
        self.completion.record(frames as f64);
    }

    pub(crate) fn forwarded(&self) {
        self.forwarded.increment(1);
    }

    pub(crate) fn rejected(&self) {
        self.rejected.increment(1);
    }
}

/// Per-[`State`](crate::State) instrumentation helpers.
///
/// Storage belongs to the user-installed [`metrics::Recorder`].
#[derive(Default)]
pub(crate) struct Metrics {
    server_methods: MethodCache,
    client_methods: MethodCache,
    data: OnceLock<DataMetrics>,
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    managed: OnceLock<Arc<ManagedMetrics>>,
}

impl Metrics {
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    pub(crate) fn managed(&self) -> Arc<ManagedMetrics> {
        self.managed
            .get_or_init(|| Arc::new(ManagedMetrics::new()))
            .clone()
    }

    /// Interned per-method server-side metrics.
    pub(crate) fn server_method(&self, method: &str) -> Arc<MethodMetrics> {
        self.server_methods.intern(Side::Server, method)
    }

    /// Interned per-method client-side metrics.
    pub(crate) fn client_method(&self, method: &str) -> Arc<MethodMetrics> {
        self.client_methods.intern(Side::Client, method)
    }

    /// Records a new live connection for `transport`.
    pub(crate) fn connection_opened(&self, transport: &'static str) {
        gauge!("ruapc.connections.active", "transport" => transport).increment(1.0);
    }

    /// Records a closed connection for `transport`.
    pub(crate) fn connection_closed(&self, transport: &'static str) {
        gauge!("ruapc.connections.active", "transport" => transport).decrement(1.0);
    }

    /// Records a data frame of `bytes` raw bytes that a connection accepted.
    pub(crate) fn data_frame_sent(&self, bytes: usize) {
        let data = self.data.get_or_init(DataMetrics::new);
        data.sent_frames.increment(1);
        data.sent_bytes.increment(bytes as u64);
    }

    /// Records a consumed data frame of `bytes` raw bytes. `written` tells
    /// whether all of them reached a write space.
    pub(crate) fn data_frame_received(&self, bytes: usize, written: bool) {
        let data = self.data.get_or_init(DataMetrics::new);
        data.received_frames.increment(1);
        data.received_bytes.increment(bytes as u64);
        if !written {
            data.discarded_frames.increment(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{DebugValue, Snapshot, TestRecorder};

    fn record(f: impl FnOnce(&Metrics)) -> Snapshot {
        let recorder = TestRecorder::new();
        let metrics = Metrics::default();
        metrics::with_local_recorder(&recorder, || f(&metrics));
        recorder.snapshot()
    }

    fn find<'a>(snapshot: &'a Snapshot, name: &str, label: Option<(&str, &str)>) -> &'a DebugValue {
        &snapshot
            .iter()
            .find(|(key, ..)| {
                key.name() == name
                    && label.is_none_or(|(k, v)| {
                        key.labels()
                            .any(|label| label.key() == k && label.value() == v)
                    })
            })
            .unwrap_or_else(|| panic!("metric {name} not found"))
            .3
    }

    #[cfg(all(target_os = "linux", feature = "rdma"))]
    #[test]
    fn managed_counts_requests_separately_from_batches() {
        let snapshot = record(|metrics| {
            let lane = metrics.managed();
            assert!(Arc::ptr_eq(&lane, &metrics.managed()));
            lane.drained(8, Instant::now());
            lane.submitted(4);
            lane.submitted(1);
            lane.forwarded();
            lane.rejected();
            lane.completions(3);
        });
        for (path, count) in [("inline", 5), ("forwarded", 1), ("rejected", 1)] {
            assert!(
                matches!(find(&snapshot, "ruapc.managed.requests.total", Some(("path", path))),
                DebugValue::Counter(value) if *value == count)
            );
        }
        for (metric, count) in [
            ("drain.frames", 1),
            ("drain.duration.seconds", 1),
            ("submission.frames", 2),
            ("completion.frames", 1),
        ] {
            assert!(
                matches!(find(&snapshot, &format!("ruapc.managed.{metric}"), None),
                DebugValue::Histogram(values) if values.len() == count)
            );
        }
    }

    #[test]
    fn test_method_metrics_emission() {
        let snapshot = record(|metrics| {
            metrics
                .server_method("Svc/echo")
                .start_at(MetricTransport::Tcp, Instant::now())
                .finish(CallStatus::Ok);
        });
        let label = Some(("method", "Svc/echo"));
        assert!(matches!(
            find(&snapshot, "ruapc.server.calls.total", label),
            DebugValue::Counter(1)
        ));
        assert!(matches!(
            find(&snapshot, "ruapc.server.call.duration.seconds", label),
            DebugValue::Histogram(v) if v.len() == 1
        ));
        assert!(matches!(
            find(&snapshot, "ruapc.server.calls.inflight", label),
            DebugValue::Gauge(0.0)
        ));
    }

    #[test]
    fn test_connection_gauge_up_down() {
        let snapshot = record(|metrics| {
            metrics.connection_opened("HTTP");
            metrics.connection_opened("HTTP");
            metrics.connection_closed("HTTP");
        });
        let value = find(
            &snapshot,
            "ruapc.connections.active",
            Some(("transport", "HTTP")),
        );
        assert!(matches!(value, DebugValue::Gauge(1.0)));
    }

    #[test]
    fn data_frames_are_counted_by_direction_and_fate() {
        let snapshot = record(|metrics| {
            metrics.data_frame_sent(10);
            metrics.data_frame_sent(5);
            metrics.data_frame_received(7, true);
            metrics.data_frame_received(4, false);
            metrics.data_frame_received(0, false);
        });
        let counter = |name: &str, direction: Option<&str>| match find(
            &snapshot,
            name,
            direction.map(|value| ("direction", value)),
        ) {
            DebugValue::Counter(value) => *value,
            other => panic!("{name} is not a counter: {other:?}"),
        };
        assert_eq!(counter("ruapc.data.frames.total", Some("sent")), 2);
        assert_eq!(counter("ruapc.data.bytes.total", Some("sent")), 15);
        assert_eq!(counter("ruapc.data.frames.total", Some("received")), 3);
        assert_eq!(counter("ruapc.data.bytes.total", Some("received")), 11);
        assert_eq!(counter("ruapc.data.frames.discarded.total", None), 2);
    }

    #[test]
    fn test_method_interning_reuses_handles() {
        let snapshot = record(|metrics| {
            let a = metrics.client_method("Svc/x");
            let b = metrics.client_method("Svc/x");
            assert!(Arc::ptr_eq(&a, &b));
            for method in [a, b] {
                method
                    .start_at(MetricTransport::Tcp, Instant::now())
                    .finish(CallStatus::Ok);
            }
        });
        assert!(matches!(
            find(
                &snapshot,
                "ruapc.client.calls.total",
                Some(("method", "Svc/x"))
            ),
            DebugValue::Counter(2)
        ));
    }

    #[test]
    fn test_noop_without_recorder() {
        // Without a recorder every emission must be a silent no-op.
        let metrics = Metrics::default();
        metrics
            .server_method("Svc/echo")
            .start_at(MetricTransport::Tcp, Instant::now())
            .finish(CallStatus::Ok);
        metrics.connection_opened("TCP");
        metrics.data_frame_sent(1);
        metrics.data_frame_received(1, false);
    }
}
