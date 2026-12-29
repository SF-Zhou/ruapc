# RuaPC CLI

Use `ruapc` to explore an API and call methods without a service trait.
Install it from the workspace root. For TCP, WebSocket, HTTP/2 and Linux
clients using `ruapcd`, the CLI needs no RDMA libraries.

```bash
cargo install --path ruapc --bin ruapc --no-default-features
```

For [direct RDMA](#direct-rdma), install the
[RDMA prerequisites](../ruapc-rdma/README.md#requirements-and-discovery)
and enable the `rdma` feature.

```bash
cargo install --path ruapc --bin ruapc --no-default-features --features rdma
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
URL to invoke it once.

```bash
ruapc tcp://localhost:8000

ruapc tcp://localhost:8000/EchoService/echo
# EchoService/echo
#   Request   string
#   Response  { Ok: string } | { Err: Error }

ruapc tcp://localhost:8000/EchoService/echo call --text hello
# {"Ok":"hello"}
```

Only `call` invokes the selected method. A `?` in the summary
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

All transports use the RuaPC SDK for discovery and calls.
Discovery calls [`SchemaService/openapi`](builtin-services.md#schema-discovery).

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

Discovery and `call` use `--timeout-ms` (default 30,000 ms) separately
for setup, connection acquisition and response. Setup includes reading
`--rdma-config`, DNS resolution, RDMA device discovery and any local
`ruapcd` handshake. For each RPC, the SDK applies `Client::connect_timeout`
to connection acquisition and `Client::timeout` to the response, including
send queue admission. A call that needs a new connection can take longer
than `--timeout-ms` in total. A timeout can leave the handler running.

### Direct RDMA

`+rdma` addresses use direct RDMA by default and require a CLI built
with `--features rdma` unless you [select a manager](#call-through-ruapcd).
Match the scheme to the server's [bootstrap listener](rdma-connection.md).
All three schemes carry calls over RDMA. For HTTP bootstrap, include the server's
base path if configured, for example `http+rdma://192.0.2.10:8000/api/v1/`.

```bash
ruapc tcp+rdma://192.0.2.10:8000/EchoService/echo call -d '"0123456789abcdef"'
```

Direct connections use the SDK defaults unless you supply
`--rdma-config PATH`. This option takes a JSON file containing the
[`RdmaSocketPoolConfig`](../ruapc/src/rdma/config.rs) object directly.
Omit the outer `rdma` key used in the daemon's configuration. For example,
select a local device and poll its completion queue for 50 µs after the
latest completion.

```bash
printf '%s\n' '{"path":{"device_filter":["mlx5_0"]},"polling":{"poll_spin_us":50}}' > rdma.json
ruapc tcp+rdma://192.0.2.10:8000 --rdma-config rdma.json
```

Use `--pool-mem-mb N` to set the client buffer pool limit in MiB. Zero
keeps the SDK default. Size both peers for the [receive rings and concurrent
traffic](rdma-capacity.md). This flag leaves the daemon's pool unchanged.

### Call through ruapcd

On Linux, [start a local manager](rdma-manager.md#start-and-configure)
and use the same `+rdma` addresses. Pass the control socket configured
with `ruapcd --sock` to `--ruapcd PATH` or set `RUAPC_RUAPCD` to its path.

```bash
ruapc tcp+rdma://192.0.2.10:8000 --ruapcd /run/ruapc/manager.sock
ruapc tcp+rdma://192.0.2.10:8000/EchoService/echo call \
  --ruapcd /run/ruapc/manager.sock --text hello
```

For `http+rdma://`, omit the base path from the URL and configure it on
the daemon.

`--ruapcd` and `--rdma-config` are mutually exclusive. Either
flag overrides `RUAPC_RUAPCD`. To use direct RDMA with the
SDK defaults while the variable is set, pass `--rdma-config` a file
containing `{}`. Addresses without `+rdma` ignore the variable and reject
either flag.

If the SDK loses its established manager connection, the process
[exits with status 70](rdma-manager.md#containers-and-process-lifetime).

## Start with a request example

Add `--example` to a method URL to generate a JSON request. Review or edit
it before sending it to the server.

```bash
ruapc tcp://localhost:8000/EchoService/echo --example > request.json
cat request.json
# "hello"
ruapc tcp://localhost:8000/EchoService/echo call --file request.json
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

`call` accepts one JSON value. Choose one input source.

| Source | Option |
|---|---|
| Inline JSON | `-d JSON` or `--data JSON` |
| JSON file | `--file request.json` or `-d @request.json` |
| Standard input | `--file -` or `-d -` |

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
