# RuaPC CLI

Use `ruapc` to explore an API and call methods without a service trait.
Install it from the workspace root. These commands keep the default
[`jemalloc` feature](benchmark.md#allocator) and disable metrics. Building
jemalloc requires a C compiler, `sh` and `make`. For TCP, WebSocket, HTTP/2
and Linux clients using `ruapcd`, the CLI needs no RDMA libraries.

```bash
cargo install --path ruapc --bin ruapc --no-default-features --features jemalloc
```

For [direct RDMA](#direct-rdma), install the
[RDMA prerequisites](../ruapc-rdma/README.md#requirements-and-discovery)
and enable the `rdma` feature.

```bash
cargo install --path ruapc --bin ruapc --no-default-features --features jemalloc,rdma
```

To run from the checkout, use `cargo run -p ruapc -- URL [ACTION]`. Add
`--features rdma` before `--` for direct RDMA.

## Try the demo

Start the [demo server](../ruapc-demo/README.md#quick-start) in one terminal.

```bash
cargo run -p ruapc-demo --bin server -- 127.0.0.1:8000
```

In another terminal, pass the server URL to see methods grouped by service.
Append `/Service/method` to inspect a method. Add `call` after the method
URL to invoke it once or `bench` to repeat it.

```bash
ruapc tcp://localhost:8000

ruapc tcp://localhost:8000/EchoService/echo
# EchoService/echo
#   Request   string
#   Response  { Ok: string } | { Err: Error }

ruapc tcp://localhost:8000/EchoService/echo call --text hello --timeout 2s
# {"Ok":"hello"}

ruapc tcp://localhost:8000/EchoService/echo bench -d '"hello"' -n 100
```

Only `call` and `bench` invoke the selected method. A `?` in the summary
marks an optional property.

## Inspect schemas

`--schema` writes JSON to standard output. A server URL returns the full
OpenAPI document. A method URL returns an object with `method`, `request`,
`response` and `components`. The schemas include constraints and retain
local references to definitions in `components.schemas`.

```bash
ruapc tcp://localhost:8000 --schema > api.json
ruapc tcp://localhost:8000/EchoService/echo --schema
```

[Built-in services](builtin-services.md) appear alongside application
methods. Some require a specific connection or buffer attachments.

## Choose a transport

Use `scheme://HOST:PORT` for the server and
`scheme://HOST:PORT/Service/method` for a method. To reuse the same server,
set `RUAPC_URL` to the server address and pass the method name on its own.
An explicit URL overrides this default.

```bash
export RUAPC_URL=tcp://localhost:8000
ruapc
ruapc --schema > api.json
ruapc EchoService/echo
ruapc EchoService/echo call --text hello
```

All transports use the RuaPC SDK for discovery, calls and benchmarks.
Service listings, method summaries, `--schema` and `--example` send any
[request metadata](#request-metadata) you supply to
[`SchemaService/openapi`](builtin-services.md#schema-discovery).
By default the CLI sends no application metadata.

| Address | RPC transport |
|---|---|
| `tcp://localhost:8000` | TCP |
| `ws://127.0.0.1:8000` | WebSocket |
| `http://localhost:8000` | Cleartext HTTP/2 stream at `POST /_rpc` |
| `http://localhost:8000/api/v1/` | Cleartext HTTP/2 stream at `POST /api/v1/_rpc` |
| `tcp+rdma://192.0.2.10:8000` | RDMA with TCP bootstrap |
| `ws+rdma://192.0.2.10:8000` | RDMA with WebSocket bootstrap |
| `http+rdma://192.0.2.10:8000` | RDMA with HTTP bootstrap |

For HTTP, include the configured `http_base_path` before the service and
method. Use a trailing slash to inspect a server at a multi-segment base
path. Without it, the CLI reads the last two segments as `Service/method`.

```bash
ruapc http://localhost:8000/api/v1/
ruapc http://localhost:8000/api/v1/EchoService/echo
ruapc http://localhost:8000/api/v1/EchoService/echo call --text hello
```

The CLI sends RPC frames over the HTTP/2 stream and never falls back to
`GET /openapi.json` or unary JSON POSTs.

The CLI resolves a single hostname with a port.
It also accepts [groups of equivalent numeric addresses](endpoints.md#string-format)
such as `tcp://192.0.2.10:8000,192.0.2.11:8000`.

Discovery, `call` and `bench` apply `--timeout` (default `30s`) separately
for setup, connection acquisition and response. Setup includes reading
`--rdma-config`, DNS resolution, RDMA device discovery and any local
`ruapcd` handshake. For each RPC, the SDK applies `Client::connect_timeout`
to connection acquisition and `Client::timeout` to the response, including
send queue admission. A call that needs a new connection can take longer
than `--timeout` in total. A timeout can leave the handler running.

Specify [time and size units](configuration.md) for all durations and
memory limits, for example `--timeout 500ms --pool-mem 1GiB`.

For any `+rdma` URL, the client selects [QoS for both ends](rdma-connection.md#request-level-rdma-qos).
Use `--service-level 3` for native InfiniBand (0–15) and `--traffic-class 104`
for the RoCE GRH traffic class (0–255, including DSCP and ECN bits).
Both flags default to zero and apply to discovery, `call` and `bench`,
including through `ruapcd`.

### Direct RDMA

`+rdma` addresses use direct RDMA by default and require a CLI built
with `--features rdma` unless you [select a manager](#call-through-ruapcd).
Match the scheme to the server's [bootstrap listener](rdma-connection.md).
All three schemes carry calls over RDMA. For HTTP bootstrap, include the server's
base path if configured, for example `http+rdma://192.0.2.10:8000/api/v1/`.

```bash
ruapc tcp+rdma://192.0.2.10:8000/EchoService/echo call -d '"0123456789abcdef"'
ruapc tcp+rdma://192.0.2.10:8000/EchoService/echo bench -d '"0123456789abcdef"' -c 256
```

Direct connections use the SDK defaults unless you supply
`--rdma-config PATH`. This option takes a JSON file containing the
[`RdmaSocketPoolConfig`](../ruapc/src/rdma/config.rs) object directly.
Omit the outer `rdma` key used in the daemon's configuration. For example,
select a local device and poll its completion queue for 50 µs after the
latest completion.

```bash
printf '%s\n' '{"path":{"device_filter":["mlx5_0"]},"polling":{"poll_spin":"50us"}}' > rdma.json
ruapc tcp+rdma://192.0.2.10:8000 --rdma-config rdma.json
```

Use `--pool-mem` to set the client buffer pool limit. The default `0B`
keeps the SDK limit. Size both peers for the
[receive rings and concurrent traffic](rdma-capacity.md). This flag leaves
the daemon's pool unchanged.

### Call through ruapcd

On Linux, [start a local manager](rdma-manager.md#start-and-configure)
and use the same `+rdma` addresses. Pass the control socket configured
with `ruapcd --sock` to `--ruapcd PATH` or set `RUAPC_RUAPCD` to its path.

```bash
ruapc tcp+rdma://192.0.2.10:8000 --ruapcd /run/ruapc/manager.sock
ruapc tcp+rdma://192.0.2.10:8000/EchoService/echo call \
  --ruapcd /run/ruapc/manager.sock --service-level 3 --text hello
```

For `http+rdma://`, omit the base path from the URL and configure it on
the daemon. See the [16-byte echo benchmark](#benchmark-a-method).

`--ruapcd` and `--rdma-config` are mutually exclusive. Either
flag overrides `RUAPC_RUAPCD`. To use direct RDMA with the
SDK defaults while the variable is set, pass `--rdma-config` a file
containing `{}`. Addresses without `+rdma` ignore the variable and reject
either flag.

If the SDK loses its established manager connection, the process
[exits with status 70](rdma-manager.md#containers-and-process-lifetime).
This applies to commands using managed RDMA. The [`admin` command](#inspect-a-linux-daemon)
uses a short-lived connection and reports connection failures as RPC errors.

## Start with a request example

Add `--example` to a method URL to generate a JSON request. Review or edit
it, call the method once and reuse the same file for a fixed number of calls.

```bash
ruapc tcp://localhost:8000/EchoService/echo --example > request.json
cat request.json
# "hello"
ruapc tcp://localhost:8000/EchoService/echo call --file request.json
ruapc tcp://localhost:8000/EchoService/echo bench --file request.json -n 1000
```

The CLI prefers an explicit example, then a default or the first enum
value. Otherwise it fills required fields, uses the first union variant,
chooses numbers within their bounds and creates arrays with their minimum
length. Generated placeholders may need editing to satisfy constraints
or business rules. If a required shape is recursive, too large or unsupported,
use `--schema` to inspect it.

Service authors can provide realistic values with Schemars, for example
`#[schemars(example = 42)]` on a numeric field. Use only public sample data
because the listener publishes examples in its OpenAPI document.

## Send a request

Both `call` and `bench` accept one JSON value. Choose one input source.

| Source | Option |
|---|---|
| Inline JSON | `-d JSON` or `--data JSON` |
| JSON file | `--file request.json` or `-d @request.json` |
| Standard input | `--file -` or `-d -` |

`bench` requires an explicit input. For a Rust `()` request, use `-d null`.
`call` sends `null` by default and also accepts two shortcuts.

- `-t` or `--text` encodes a literal string. Use `--text=-value` for text
  starting with a dash.
- Repeat `-f` or `--field` to build an object from top-level fields.

For a service that exposes `Users/search`, these calls send the same object.

```bash
ruapc tcp://localhost:8000/Users/search call -d '{"name":"alice","limit":10}'
ruapc tcp://localhost:8000/Users/search call -f name=alice -f limit=10
```

Each field splits at the first `=`. JSON values retain their types, so
`-f id=42` sends a number and `-f 'id="42"'` sends a string. Other plain text
becomes a string. Values beginning with `[`, `{` or `"` must be valid JSON.
Duplicate keys and mixing input sources are errors.

`call` sends a single RPC without fetching the schema first or retrying.
It preserves the JSON result envelope, including custom errors and integers
wider than 64 bits. Use a typed client for reverse RPCs or buffer attachments.

| Exit code | Meaning for `call` | Standard output |
|---|---|---|
| 0 | The RPC returned `Ok` | The complete `{"Ok":…}` response |
| 1 | Input, transport or response format error | Empty |
| 2 | Invalid command syntax | Empty |
| 3 | The RPC returned `Err` | The complete `{"Err":…}` response |
| 70 | Lost the established `ruapcd` connection | No response guaranteed |

Diagnostics go to standard error. An `Err` can come from the application or
the framework. An unknown method returns a framework `Err` (exit 3) on
every transport.

The CLI limits each input to 64 MiB. On TCP, WebSocket and HTTP/2, each
RuaPC frame including headers and metadata must be smaller than 64 MiB.

### Request metadata

Use `--metadata KEY=VALUE` to send a UTF-8 string with discovery, `call`
or `bench`. Repeat the option for distinct keys. The first
`=` separates the key from the value, which may be empty or contain more
`=` characters. The [metadata key and size limits](middleware.md#metadata-and-extensions)
apply on every transport. Even with an `http://` URL, the CLI sends these
fields inside the RPC frame.

```bash
ruapc tcp://localhost:8000 --metadata-file credentials.json
ruapc tcp://localhost:8000 --schema --metadata-file credentials.json > api.json
ruapc tcp://localhost:8000/Users/get --example --metadata-file credentials.json
ruapc tcp://localhost:8000/Users/get call -d '{"id":42}' \
  --metadata tenant=demo --metadata trace-id=abc
ruapc tcp://localhost:8000/Users/get bench -d '{"id":42}' -c 4 -n 100 \
  --metadata tenant=demo --metadata-file credentials.json
```

For credentials, use `--metadata-file PATH` to keep values out of process
arguments. The file must contain a JSON object of strings such as
`{"authorization":"Bearer example"}`. Use `--metadata-file -` for standard
input when the request body comes from another source. You can pass
metadata options before or after `call` or `bench`. The CLI accepts one
metadata file and rejects duplicate keys within or across sources.

`bench` reads the fields once and reuses them for warmup and measured
calls. Its `request_bytes` counts only the JSON body.

## Benchmark a method

`bench` reads the JSON request once and repeats it, including during
warmup. Choose a method that is safe to repeat. Check the response with
`call` first. The `--json` flag controls only the report format.

```bash
# Benchmark the example search service for ten seconds after warmup.
ruapc tcp://localhost:8000/Users/search bench \
  -d '{"name":"alice","limit":10}' -c 4 --warmup 1s --duration 10s --progress

# Send a 16-byte string through ruapcd.
ruapc tcp+rdma://192.0.2.10:8000/EchoService/echo bench \
  --ruapcd /run/ruapc/manager.sock \
  -d '"0123456789abcdef"' -c 256 --threads 8 --json
```

| Option | Meaning | Default |
|---|---|---|
| `-c`, `--concurrency` | 1–4096 tasks, each waiting for one reply before sending again | 1 |
| `-n`, `--requests` | Total measured attempts across tasks, mutually exclusive with `--duration` | Timed run |
| `--duration` | Time to issue measured calls, in whole seconds | `5s` |
| `--warmup` | Extra traffic before measurement, in whole seconds | `0s` |
| `--threads` | 1–256 Tokio threads in the CLI process | 4 |
| `--timeout` | Separate budgets for setup, connection acquisition and response | `30s` |
| `--progress` | Print per-second statistics to stderr after warmup | Off |
| `--json` | Print a single machine-readable final report | Off |

With `--progress`, each line covers the latest interval. QPS counts
successful calls per second. Mean, p50, p95, p99 and maximum latency
are in microseconds for successful calls. An interval with no successes
shows `n/a` for latency. The failure count covers that interval only.

The final report includes all measured calls, including any partial last
second. Combine `--progress --json > report.json` to watch progress in
the terminal while saving just the final report.

The report counts encoded request bytes before framing. The CLI drops
whitespace around the JSON value and preserves its contents, including
number spelling. The 16-byte string above occupies 18 JSON bytes including
quotes, even if the input file ends with a newline.

All tasks share one SDK context and connection pool. Before warmup, each task
prepares a method name to reuse across calls. Each request uses the SDK's
connection and response timeouts. The CLI allocates latency histograms per
runtime thread that records completions.

The CLI waits for warmup calls to finish before starting the timer. The
measured time includes draining outstanding calls. `rps` counts successful
calls per elapsed second. Latency statistics in microseconds cover successful
calls only. An `Ok` envelope counts as success regardless of its value.
If a call fails, including during warmup, the CLI prints the report,
sends a sample error to stderr and exits with status 1. Losing an established
manager connection can terminate the process before it prints the report.

## Inspect a Linux daemon

`ruapcd` provides [read-only diagnostics](rdma-manager.md#read-only-diagnostics)
by default. Use the same control socket path as for managed calls.

```bash
ruapc admin health --ruapcd /run/ruapc/manager.sock
export RUAPC_RUAPCD=/run/ruapc/manager.sock
ruapc admin clients --sample 1s
ruapc admin connections
ruapc admin stats --json
```

`admin` calls `RuapcdService/snapshot` locally and displays the
requested view. An explicit `--ruapcd` overrides `RUAPC_RUAPCD`.
`RUAPC_URL` has no effect on this command. Set `--sample` to the interval
between snapshots for rates in the text `stats`, `clients` and `devices`
views. The default `0s` takes one snapshot.

The `connections` view groups paths by session. The `SL` and `TC` columns
show each session's requested service level and traffic class. In JSON, a
missing `qos` field means both values default to zero.
