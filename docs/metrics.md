# RPC metrics

The `metrics` Cargo feature is enabled by default. Set `default-features = false`
on the `ruapc` dependency to build without the `metrics` facade or instrumentation.

Install a [`metrics` 0.25 recorder](https://docs.rs/metrics/0.25/metrics/)
before creating a client context or server. Each `State` caches method
handles on first use. RDMA caches READ handles per local port.
The bundled `ruapcd`, `client` and `server` can
[install a recorder from the environment](#collector-export) at startup.

Completion metrics follow the client/server split and duration units in the
[OpenTelemetry RPC conventions](https://opentelemetry.io/docs/specs/semconv/rpc/rpc-metrics/).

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
[middleware](middleware.md), connection acquisition, retries before transport
acceptance and response decoding. Local recovery of attached write buffers
takes place outside this interval. An unfinished call counts as `cancelled`
when its future is dropped.

Generated server handlers measure from dispatch through the response handoff
attempt, including scheduling, middleware, decoding, execution and encoding.
The status reflects encoding and reported handoff errors. It cannot confirm
delivery to the caller. Overload, expiry at dispatch and unknown framed
methods are recorded immediately. Expiry during scheduling, middleware
admission or decoding also records `timeout` and skips the handler. Unary HTTP
requests rejected before RPC dispatch contribute no samples. Custom
`Router::add_method` callbacks manage their own execution and reporting.

Built-in methods in the router have their own method labels. A large-body call
records the original RPC method. Internal delivery, credit and validation
calls do not increase the original method's call count.

`method` is the registered wire name, such as `Echo/echo`. All unrecognized
framed methods share the server label `_OTHER`. Dynamic `ruapc::call_json`
calls share the client label `_DYNAMIC` so arbitrary wire names cannot grow
the client metrics cache. `transport` is `TCP`, `WS`,
`HTTP` (unary or streaming), `RDMA`, or `unknown` when the client has no
destination. Local `RuapcdService/snapshot` calls over the Unix socket
use the TCP framing channel and share its `TCP` label. Reverse calls over
RDMA retain the `RDMA` label. These labels exclude addresses, connection
IDs, request IDs, and error text.

| `status` | Outcome |
|---|---|
| `ok` | Successful RPC result |
| `cancelled` | A call was dropped before completion |
| `application_error` | An error returned by a service in its declared error type |
| `timeout` | An RPC or transfer deadline expired |
| `overloaded` | A limit on handler capacity, stream replies, message bytes, managed admission or RDMA bandwidth waits was reached |
| `handler_panic` | A panic escaped server middleware, decoding or a service handler |
| `method_not_found` | The server received an unregistered framed method |
| `invalid_argument` | The framework rejected an invalid argument, call context, or copy operation |
| `unauthenticated` | The RPC was rejected because credentials were missing or invalid |
| `permission_denied` | The RPC was rejected because the caller lacked permission |
| `codec_error` | Serialization, deserialization, or message parsing failed |
| `connection_error` | TCP or WebSocket setup failed, an HTTP upgrade failed, or a connection closed or was absent |
| `transport_error` | A send, receive, HTTP/2 stream setup or RDMA operation failed |
| `buffer_error` | Buffers were too small, unavailable, or missing required metadata |
| `internal_error` | Another framework failure occurred |

Client and server outcomes describe what each side observed. A client can time
out while the server is still executing the same request. An unknown framed
request records `method_not_found` on the server. If the rejection reaches
the client, it receives `ErrorKind::InvalidArgument`.

## Linux RDMA manager

The SDK's recorder covers the client RPC. Applications embedding
`ruapc::managed::serve` install their own recorder in the daemon process.
With the default `metrics` feature, the bundled `ruapcd` reports
cumulative manager and RDMA READ series through its control socket,
independently of [collector export](#collector-export).

```bash
ruapc admin metrics --ruapcd /run/ruapc/manager.sock --json
```

The same rows appear under `metrics` in the `stats --json` view. Each
`value` is a counter or histogram sum. Histograms also report `count`.
Duration sums use **nanoseconds in JSON** and **seconds in text**.

The [diagnostic snapshot](rdma-manager.md#read-only-diagnostics) reports
resources and per-SDK admissions separately. Group clients by `account`
for process scheduling and use `id` for an SDK connection. Per-SDK counts
disappear on disconnect.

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
| `ruapc.rdma.read.rate_limited.total` | Counter | SEND or RECV reservations rejected with `RdmaRateLimited` on this NIC |
| `ruapc.rdma.read.wait.seconds` | Histogram | Time spent waiting by READ stage |

### RDMA READ waits

The READ series also apply to direct RDMA. The `device` label aggregates
a local NIC's ports and peers. For a managed client, look at the daemon
that owns the NIC. Use the `stage` label on `ruapc.rdma.read.wait.seconds`
to locate delays in [READ admission](rdma-capacity.md#nic-limits).

| Stage | Recorded by | Sample |
|---|---|---|
| `peer_read_slot` | Client | Wait for a peer-read permit when the server requests a credit for `remote_read` |
| `remote_write_slot` | Server | Wait for a `remote_write` permit, including on a replacement NIC during key refresh |
| `send_bandwidth` | Source | Wait for SEND bandwidth on the selected port, including up-front reservations, credit grants, key refreshes and large transport payloads |
| `credit_rpc` | Server | Each attempt to acquire or transfer a peer-read credit, including source-side waits and the reply |
| `bandwidth` | Reader | Wait for RECV bandwidth on the selected port |
| `sq` | Reader | Wait for space in the QP's send queue |
| `nic` | Reader | Wait for a device-wide READ WR permit |
| `completion` | Reader | Time from the final post to observing the batch result |

Permit and bandwidth stages record contention only. One operation can
wait several times. Interrupted waits contribute elapsed time, including
when a deadline expires, a path closes or the future is dropped.

When the client or its `ruapcd` leaves `max_inflight_peer_reads` at zero
(the default), its calls produce no `peer_read_slot` or `credit_rpc`
samples. Reusing a grant on the same source port also skips the RPC.

When `credit_rpc` rises, check `peer_read_slot` and `send_bandwidth` on the
client. The RPC duration already includes these waits, so adding them would
double count the delay. For outcomes, filter the [call metrics](#completed-calls)
by `method="RdmaService/acquire_read_credit"` and group by `status`.
The application server acts as the RPC client for this reverse call.

The READ byte counter includes transport payloads and can advance before
[source validation](safe-boundaries.md#application-read-source-validation-and-recovery)
or RPC completion. Use application results for verified throughput and NIC
counters for wire traffic.

### Manager requests

`ruapc.managed.requests.total` records three paths for SDK requests,
including callback READs. `inline` counts synchronous acceptance of packed
or shared frames. `forwarded` counts requests sent to a worker, including
fallback. `rejected` counts daemon admission refusals. A request that
expires after an unsuccessful inline attempt and before fallback counts
in none of these paths. Use SDK completion metrics for RPC outcomes.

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
the process logs a warning and continues without export. Daemon snapshots
still include metrics. HTTP and TCP send the token in clear text. Use
HTTPS for encrypted transport.

Each source includes the OS hostname, instance `pid-<pid>` and an application
name identifying the process.

| Binary | Source application |
|---|---|
| Linux RDMA manager | `ruapcd` |
| Demo `client` | `ruapc-demo-client` |
| Demo `server` | `ruapc-demo-server` |

The recorder collects every second and sends batches on a background thread.
Counters report increments per window. Histogram summaries estimate p50,
p90, p95 and p99 for each series in that window. These estimates cannot be
merged across instances or windows. For a fleet-wide percentile, aggregate
[histogram buckets](#prometheus) before computing the quantile.

Acknowledgements confirm admission to the collector queue.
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

For HTTP, `ruapc.connections.active` counts bidirectional RPC streams.
Unary HTTP requests contribute call metrics without changing this gauge.

The data counters measure frames that carry remote-memory bytes over stream
connections. A frame counts as `sent` when its connection accepts it and as
`received` when the receiver consumes it. The discard counter counts received
frames whose bytes did not all reach a write space. That can happen when the
request is gone or on another connection, or the write space is sealed or
rejects the frame.
