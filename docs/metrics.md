# RPC metrics

The `metrics` Cargo feature is enabled by default. Set `default-features = false`
on the `ruapc` dependency to build without the `metrics` facade or instrumentation.

Install a [`metrics` 0.25 recorder](https://docs.rs/metrics/0.25/metrics/)
before making or serving calls. RuaPC caches metric handles per `State` on
first use. A recorder installed through `metrics` 0.24 cannot receive
events emitted through 0.25. The bundled `ruapcd`, `client` and `server` can
[install a recorder from the environment](#collector-export) at startup.

The recorder collects and exports the metrics. The monitoring backend computes
rates and percentiles. Completion metrics use the client/server split and duration
units from the [OpenTelemetry RPC conventions](https://opentelemetry.io/docs/specs/semconv/rpc/rpc-metrics/).

## Completed calls

| Recorder key | Type | Labels |
|---|---|---|
| `ruapc.client.calls.total` | Counter | `method`, `transport`, `status` |
| `ruapc.client.call.duration.seconds` | Histogram | `method`, `transport`, `status` |
| `ruapc.server.calls.total` | Counter | `method`, `transport`, `status` |
| `ruapc.server.call.duration.seconds` | Histogram | `method`, `transport`, `status` |

Each measured call records one completion and one duration with the same
labels. Use the counter for completed calls per second and the fraction of
calls that fail. Use the histogram for latency distributions.

On the client, timing starts when the call future is first polled. It includes
connection acquisition, retries before transport acceptance, and decoding the
response. Local recovery of attached write buffers takes place outside this
interval. An unfinished call counts as `cancelled` when its future is dropped.

For an admitted server call, timing covers dispatch through the response
handoff attempt. Generated handlers include request decoding, application
execution, and response serialization and handoff. If the response cannot be
encoded or handed off, the status reflects that failure. Overload, expiry before
execution, and unknown framed methods are recorded at the dispatch decision.
Unary HTTP requests that fail before RPC dispatch, such as requests to
unregistered paths, do not count as RPC calls. Custom callbacks registered
directly with `Router::add_method` own their execution and response lifecycle.
Generated built-in services, including large-payload transfer RPCs, are measured
by their own method names. On the RDMA sender, `RdmaService/offer` starts when
the transport accepts the offer and ends when its acknowledgement settles.

`method` is the registered wire name, such as `Echo/echo`. All unrecognized
framed methods share the server label `_OTHER`. `transport` is `TCP`, `WS`,
`HTTP` (unary or streaming), `RDMA`, or `unknown` when the client has no
destination. These labels exclude addresses, connection IDs, request IDs, and
error text.

| `status` | Outcome |
|---|---|
| `ok` | Successful RPC result |
| `cancelled` | A call was dropped before completion |
| `application_error` | An error returned by a service in its declared error type |
| `timeout` | An RPC or transfer deadline expired |
| `overloaded` | Handler admission, stream reply backlog, message byte budget or RDMA bandwidth wait limit reached |
| `handler_panic` | A service handler panicked |
| `method_not_found` | The server received an unregistered framed method |
| `invalid_argument` | The framework rejected an invalid argument, call context, or copy operation |
| `codec_error` | Serialization, deserialization, or message parsing failed |
| `connection_error` | Connection setup failed, a connection closed, or a required connection was absent |
| `transport_error` | A transport operation failed |
| `buffer_error` | Buffers were too small, unavailable, or missing required metadata |
| `internal_error` | Another framework failure occurred |

Client and server outcomes describe what each side observed. A client can time
out while the server is still executing the same request. An unknown framed
request records `method_not_found` on the server and returns
`ErrorKind::InvalidArgument` to the client.

## Linux RDMA manager

The SDK's recorder covers the client RPC. Applications embedding
`ruapc::managed::serve` install their own recorder in the daemon process.
The bundled `ruapcd` can [export to a collector](#collector-export) with or
without [the admin socket](rdma-manager.md#read-only-diagnostics).

With the `metrics` feature, the admin socket reports cumulative manager
and RDMA READ series independently of export. In `ruapcctl stats --json`,
`value` holds the counter value or histogram sum. Histograms include a
`count` and encode duration sums as integer nanoseconds. The text `metrics`
view displays durations in seconds. Per-SDK counts disappear on disconnect.
The admin snapshot reports physical resources separately. Group clients
by `account` for process scheduling and use `id` for an SDK connection.
`rx_bytes` counts registered reply storage, independently of SDK
`staging_bytes` and application buffers. See [capacity](rdma-manager.md#capacity).

| Recorder key | Type | Meaning |
|---|---|---|
| `ruapc.managed.bulk.window.units` | Histogram | Software window at submission for each admitted bulk attempt |
| `ruapc.managed.bulk.admission.seconds` | Histogram | Scheduling time including queueing for admitted bulk attempts |
| `ruapc.managed.requests.total` | Counter | Requests by admission `path` |
| `ruapc.managed.drain.frames` | Histogram | Complete IPC frames per nonempty drain, including controls |
| `ruapc.managed.drain.duration.seconds` | Histogram | Time handling a decoded drain, ending before the next read |
| `ruapc.managed.submission.frames` | Histogram | Requests accepted together by a synchronous submission |
| `ruapc.managed.completion.frames` | Histogram | Short replies grouped for a single lane by a dispatch worker |
| `ruapc.rdma.read.posted.total` | Counter | READ WRs accepted by the provider |
| `ruapc.rdma.read.bytes.total` | Counter | Payload bytes in READ plans observed to complete successfully |
| `ruapc.rdma.read.rate_limited.total` | Counter | Attempts refused by the payload rate limiter |
| `ruapc.rdma.read.wait.seconds` | Histogram | Time spent waiting by READ stage |

READ series use a local `device` label and also apply to direct RDMA.
Wait stages distinguish payload pacing (`bandwidth`), send queue space
(`sq`), device credits (`nic`) and time from the final post to observing
the batch result (`completion`). Interrupted waits contribute elapsed time.
The first three stages sample contention. A single operation can wait
multiple times. Use the byte counter for useful payload throughput and
NIC counters for wire traffic.

Each incoming call or transfer counts once. The `inline` path binds a
session completion slot and accepts a packed buffer or shared frames. The `forwarded` path
uses general forwarding, including fallback before transport acceptance.
The `rejected` path reports a refusal by the daemon's admission budget.
Use the SDK's completed-call metrics to measure outcomes.

The poller can combine pending SENDs again. A completion group can split
when the reply ring is full. Count actual WRs and CQEs separately when
profiling the device.

## Collector export

With the default `metrics` feature, `ruapcd` and the demo `client` and `server`
check their own environments before handling RPCs. Set both variables to enable the
[`metrics-exporter-summary` recorder](https://docs.rs/metrics-exporter-summary/0.1.0-rc.3/metrics_exporter_summary/).
Applications using RuaPC as a library still install their own recorder.

| Environment variable | Value |
|---|---|
| `METRICS_COLLECTOR_URL` | Full HTTP or HTTPS ingestion URL such as `https://collector.example.com/v1/batches`, or `tcp://127.0.0.1:9091` for framed TCP with a numeric address |
| `METRICS_COLLECTOR_TOKEN` | Raw bearer token without the `Bearer ` prefix |

If either value is missing or blank, or local configuration validation fails,
the process logs a warning and continues without export. The daemon can still
serve local metrics on `--admin-sock`. HTTP and TCP send the token in clear
text. Use HTTPS for encrypted transport.

Each source includes the OS hostname, instance `pid-<pid>` and an application
name identifying the process.

| Binary | Source application |
|---|---|
| Linux RDMA manager | `ruapcd` |
| Demo `client` | `ruapc-demo-client` |
| Demo `server` | `ruapc-demo-server` |

The recorder collects every second and sends batches on a background thread.
Counters report increments per window and histograms summarize samples in
that window. Acknowledgements confirm admission to the collector queue.
For ClickHouse, provision matching string columns for each label in the
tables receiving those metrics, including `method`, `transport`, `status`,
`direction`, `path`, `device` and `stage` where applicable.

On normal shutdown each process waits up to two seconds to deliver the
final batch. This includes one-shot client calls and a server stopped with
Ctrl-C. A fatal daemon exit, including a watchdog failure, skips this wait.

## Prometheus

Enable the Prometheus exporter's `http-listener` feature to serve scrape requests.

```toml
[dependencies]
metrics-exporter-prometheus = { version = "0.19", default-features = false, features = ["http-listener"] }
```

Configure bucket boundaries for the call durations so Prometheus can aggregate
p95 latency across instances. The example adds buckets below 100 µs to the
OpenTelemetry boundaries for fast calls such as RDMA. See the
[exporter bucket configuration](https://docs.rs/metrics-exporter-prometheus/0.19/metrics_exporter_prometheus/struct.PrometheusBuilder.html#method.set_buckets_for_metric).

```rust,ignore
use metrics_exporter_prometheus::{BuildError, Matcher, PrometheusBuilder};

fn install_metrics() -> Result<(), BuildError> {
    const BUCKETS: &[f64] = &[
        0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025,
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
    ];

    PrometheusBuilder::new()
        .with_http_listener(([127, 0, 0, 1], 9000))
        .set_buckets_for_metric(Matcher::Suffix(".call.duration.seconds".into()), BUCKETS)?
        .install()
}
```

Scrape the exporter's `/metrics` endpoint. It replaces dots in recorder keys
with underscores, so `ruapc.server.calls.total` is exposed as
`ruapc_server_calls_total`. The queries below show the server side. Substitute
`ruapc_client_` for `ruapc_server_` to see the client's view.

Completed calls per second by method and transport.

```promql
sum by (method, transport) (rate(ruapc_server_calls_total[5m]))
```

Failed calls per second broken down by status.

```promql
sum by (method, transport, status) (rate(ruapc_server_calls_total{status!="ok"}[5m]))
```

Fraction of completed calls with a non-`ok` status, including cancellations.
The zero fallback covers methods that have reported only `ok`.

```promql
(
  sum by (method, transport) (rate(ruapc_server_calls_total{status!="ok"}[5m]))
  or 0 * sum by (method, transport) (rate(ruapc_server_calls_total[5m]))
)
/
sum by (method, transport) (rate(ruapc_server_calls_total[5m]))
```

p95 server-side call duration in seconds across all outcomes. Add a
`{status="ok"}` filter for the latency of successful calls. See the
[Prometheus histogram guide](https://prometheus.io/docs/practices/histograms/).

```promql
histogram_quantile(
  0.95,
  sum by (le, method, transport) (
    rate(ruapc_server_call_duration_seconds_bucket[5m])
  )
)
```

## Runtime metrics

| Recorder key | Type | Labels |
|---|---|---|
| `ruapc.client.calls.inflight` | Gauge | `method` |
| `ruapc.server.calls.inflight` | Gauge | `method` |
| `ruapc.connections.active` | Gauge | `transport` |
| `ruapc.data.frames.total`, `ruapc.data.bytes.total` | Counter | `direction` |
| `ruapc.data.frames.discarded.total` | Counter | |

Client in-flight calls cover the same interval as client duration. The server
in-flight gauge covers admitted handlers until their response handoff attempts
finish. Use the completed-call counter with `status="overloaded"` or
`status="timeout"` to monitor rejected or expired calls.

The data counters measure frames that carry remote-memory bytes over stream
connections. A frame counts as `sent` when its connection accepts it and as
`received` when the receiver consumes it. The discard counter counts received
frames whose bytes did not all reach a write space. That can happen when the
request is gone or on another connection, or the write space is sealed or
rejects the frame.
