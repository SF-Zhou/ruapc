# Built-in RPC services

Both `Router::default()` and `Router::new(middleware)` register `SchemaService`
and `MemoryService` in every build and `RdmaService` with the `rdma` feature.
`Router::new` applies [middleware](middleware.md) to these services.
Built-in methods return `Result<T, ruapc::Error>`. A `()` request is JSON
`null` or MessagePack `nil`.
`ruapcd` also registers [`RuapcdService`](rdma-manager.md#read-only-diagnostics)
on its transport router.

## Discovery and dispatch

Wire names use `Service/method`. Both parts must be nonempty. The service
allows only ASCII letters, digits and `-._~`, excluding the names `.` and
`..`. The method cannot contain `/` or have leading or trailing whitespace.

The [service macro](../ruapc-macro/src/lib.rs) checks the service name at
compile time, using `name` if set or the trait name otherwise. For example,
`#[ruapc::service(name = "Control.v1")]` maps `ping` to `Control.v1/ping`.
[`Router::add_method`](../ruapc/src/core/router.rs) panics on invalid or
duplicate wire names at registration. Use `Router::is_valid_method_name` to
check syntax and `Router::has_method` to check registration.

`Router::method_names()` and `Router::method_schemas()` list every registered
method. Server and context creation build the [OpenAPI document](../ruapc-schema/README.md)
from this directory. Built-in and generated application handlers share
`max_inflight_requests` and per-method metrics. Allow enough slots for
nested calls and reverse memory RPCs.
Use `Router::default()` to register raw callbacks with `Router::add_method`.
They manage their own execution and reporting.

[HTTP listeners](endpoints.md#listener-modes) serve `/openapi.json` and
`/rapidoc`, and route unary JSON POSTs at `/Service/method`. The router
matches the path without percent-decoding it. Framed calls use the same
directory and carry the wire name directly. Handlers still check the
transport, request state and attachments. Routing does not authenticate callers.

For example, query a server listening on `127.0.0.1:8000` at the root path.

```bash
curl -s http://127.0.0.1:8000/openapi.json

# Requires the rdma feature and an initialized RDMA pool.
curl -s -H 'content-type: application/json' -d 'null' \
  http://127.0.0.1:8000/RdmaService/discover
```

Prefix the routes with `http_base_path` when configured. A unary request
body larger than 64 MiB returns HTTP 413. This limit applies only to the
request body. A JSON response encoding failure returns HTTP 500.
On framed transports, each [`RUA!` frame](../DESIGN.md#frame-layouts)
must be smaller than 64 MiB including headers and metadata.

Generated handlers return HTTP 200 with the declared JSON `Result<T, E>`.
Request decoding failures, handler panics and
[middleware](middleware.md) rejections, including `Unauthenticated` and
`PermissionDenied`, also produce HTTP 200. Their `Err` contains a
`ruapc::Error` even for custom `E`. When the error schemas differ, OpenAPI
uses `anyOf` for the declared result and the framework `Err` envelope.
Both alternatives may match the same JSON. A raw `Router::add_method`
registration describes only its supplied response type.
Unary HTTP carries no framework-error flag. Typed clients use that flag
to convert framework errors to `E`.

### Unary HTTP request metadata

On a unary JSON POST, server middleware reads [application fields](middleware.md#metadata-and-extensions)
through `call.metadata()`. The handler sees the same fields through
`ctx.metadata()`. Only headers listed in `SocketPoolConfig::http_metadata_headers`
enter metadata. The list applies to all unary methods on the listener.

| Configuration | Headers imported into metadata |
|---|---|
| Field omitted | Only `Authorization`. For example, `Authorization: Bearer example` becomes `authorization` with value `Bearer example`. |
| `[]` | None. Each unary request has empty application metadata. |
| `["X-API-Key", "Traceparent"]` | Only `x-api-key` and `traceparent`. The list replaces the default. |

To accept all three headers, include each name explicitly.

```rust
use ruapc::{ListenMode, SocketPoolConfig};

let config = SocketPoolConfig {
    listen_mode: ListenMode::HTTP,
    http_metadata_headers: vec![
        "Authorization".into(),
        "X-API-Key".into(),
        "Traceparent".into(),
    ],
    ..SocketPoolConfig::stream_only()
};
```

The server lowercases names at startup and rejects duplicates, invalid
metadata keys and names starting with `x-ruapc-`. Each selected header
keeps its full lowercase name. Unlisted headers are ignored.

Values retain the bytes accepted by the HTTP parser, including any
authentication scheme. RuaPC does not split commas, decode credentials or
authenticate callers. Middleware must validate credentials before storing a
verified identity in [local extensions](middleware.md#metadata-and-extensions).
Native RPC clients can supply the same metadata keys.

Repeated selected headers and exceeded metadata limits return HTTP 400
before body collection and RPC dispatch. The timeout header below applies
even when the list is empty. Framed HTTP/2 calls carry each request's
metadata inside the RPC stream, independently of this setting.

### Unary HTTP response timeout

On a unary JSON POST, send `X-RuaPC-Timeout-Ms` to set the response budget for
that request. The header accepts one ASCII decimal integer from 1 to
4,294,967,295 milliseconds. An invalid or repeated header returns HTTP 400.
Omit the header to use the default budget of 30,000 milliseconds.

The budget starts after the complete request body arrives. It sets the handler's
`Context` deadline and the HTTP response waiter's expiry. The shared waiter sweep
checks expiry every 50 milliseconds, subject to scheduler delay. If the waiter
expires, the HTTP exchange ends with a transport error. A running handler can
check `Context::is_expired()` to stop cooperatively.

## Schema discovery

The [`ruapc` CLI](cli.md#inspect-schemas) groups methods by service and
builds request examples from a live listener. Use `ruapc URL --schema`
to print the full server document or one method's schemas.

Use `ruapc::fetch_openapi(&client, &ctx).await?` to retrieve the peer's
OpenAPI document over the selected RPC transport. A TCP-only listener
supports discovery directly. The call uses the client's normal payload
codec, deadlines and retry policy. Older peers without this method return
`InvalidArgument` for a framed call. You can still call known methods by name.

The wire method `SchemaService/openapi` accepts `()` and returns
`Result<String>`. For a JSON call, send `null` and parse the string inside
`Ok` as JSON. The document describes the same methods and components as
`GET /openapi.json`, including built-ins, application services and the
configured HTTP base path. The base path does not change wire names.

**Exposure.** By default every RPC peer can fetch the complete document,
including through a reverse call to a client router on an established
connection. With `ruapcd`, [reverse discovery](rdma-manager.md#reverse-calls)
requires a live parent request and returns that SDK's document.

[Router middleware](middleware.md) on the receiving peer can restrict
`SchemaService/openapi`. To supply credentials, call
`fetch_openapi(client.with_metadata(fields), &ctx).await?`. Protect HTTP GET
access to `/openapi.json` and `/rapidoc` separately. Disabling HTTP leaves
RPC discovery available. Review schema descriptions and examples for
sensitive data.

## Remote memory: `MemoryService`

These [reverse RPCs](../ruapc/src/remote_memory/rpc_transfer.rs) implement
the [remote-memory API](remote-memory.md). Their Rust types are crate-private.

| Method | Request | Success value | Data path |
|---|---|---|---|
| `MemoryService/read_inline` | `{ request_id, ranges }` with ordered `[src_offset, len]` pairs | `()` after the packed frames | TCP/WS/HTTP stream read into the reader's local destination plan. |
| `MemoryService/read_into_target` | `{ request_id, ops }` with a `CopyOp` batch and source in `MsgMeta.read_regions` | `()` | Client reads the server buffers into its write target using RDMA READ. |
| `MemoryService/validate_read_source` | `{ request_id, credit_id? }` | `()` | Post-READ validation serviced by the original borrowing future. |

The [binding](safe-boundaries.md#routes-belong-to-the-requests-connection)
must match the original stream, RDMA application session or probe QP. A
lookup missing the request or attachment returns `Timeout`. Unary HTTP has
no binding, so `read_inline` and `validate_read_source` return `Timeout`.
`read_into_target` first checks for source regions and returns
`MissingBufferInfo` when they are absent, including on unary HTTP.

- `read_inline` accepts at most 1024 ranges (`MAX_COPY_OPS`) in either
  codec. The handler checks bounds before queuing work. The borrowing
  future gathers up to 1 MiB per piece. The reader owns the destination
  plan. Stream writes go directly in [data frames](remote-memory.md#stream-transports-data-frames).
- `read_into_target` requires RDMA and replies after the client's READs
  complete. This reply completes the reverse write.
- `validate_read_source` requires a fresh answer from the original borrowing
  future after READ completion. See [source validation and recovery](safe-boundaries.md#application-read-source-validation-and-recovery)
  for deadlines and the limits of this guarantee.

## RDMA: `RdmaService`

The [service implementation](../ruapc/src/rdma/rdma_service.rs) checks
each method's transport requirements. Registration alone does not enable
a local RDMA pool.

### Connection bootstrap

The connection pool uses these methods over the RDMA endpoint's declared
bootstrap transport (`tcp`, `ws` or `http`).
Peers must advertise bootstrap protocol version **12**.
Bootstrap RPCs use the endpoint's full equivalent-address group. Every address
must share the acceptor's `State`, opening batches and lease records. See
[group identity](endpoints.md#identity-and-caller-obligations).

| Method | Request | Success value | Purpose |
|---|---|---|---|
| `RdmaService/discover` | `()` | `RdmaPeerAdvertisement` | Protocol version and currently connectable devices. |
| `RdmaService/prepare_connection` | `PrepareConnectionRequest` | `PrepareConnectionResponse` | Stage a QP with `OpenBatch(id)` or `Join(token)`. Return the server-issued session token, acceptor endpoint, lease and actual limits. |
| `RdmaService/cancel_connection` | `ConnectionLease` | `()` | Best-effort rollback of a prepared connection before activation. |
| `RdmaService/check_path` | `{ session_token, accepted_id }` | `Present`, `PathGone` or `SessionGone` | [Check membership](rdma-connection.md#fast-stall-detection) for a stalled path, pending request or outstanding body delivery. |
| `RdmaService/drain_path` | `{ session_token, accepted_id, grace_ms }` | `()` | Stop new session sends on the named path and schedule closure. Zero grace also rolls back a candidate after a lost activation reply. |

The advertisement includes device load, directional limits, ports and GIDs.
Concurrent prepares for paths intended to share a new session use one
batch ID. All paths in a [session](rdma-connection.md#logical-sessions)
must agree on QoS and `managed`.
[Attempts competing for a single slot](rdma-connection.md#acquisition-repair-and-backoff)
use separate batch IDs.
Each [lease](../ruapc/src/rdma/endpoint.rs) contains `attempt_id` and
`accepted_connection_id`. The controller sends `drain_path` over the
bootstrap stream. The handler also accepts unary HTTP. It matches the
session token and accepted connection ID before draining a path. See
[connection establishment](rdma-connection.md#establishment-and-activation)
for activation and rollback.

### Session maintenance

These methods run over a specific RDMA QP. The receiver derives
the [session](rdma-connection.md#logical-sessions) from that path.

| Method | Request | Success value | Purpose |
|---|---|---|---|
| `RdmaService/activate_path` | `()` | `()` | Activate the prepared inbound QP and retire its lease. A successful reply on the same QP permits local publication by the initiator. |
| `RdmaService/retire_path` | Acceptor connection ID (`u64`) | `()` | Close a sibling. An unknown ID has no effect. Zero or the receiving path's own ID is invalid. |
| `RdmaService/acquire_read_credit` | `{ request_id, bytes, previous_credit_id?, read_timeout_limited }` | Credit ID (`u64`) | Reserve one [source credit and SEND bandwidth](rdma-capacity.md#nic-limits) for a planned READ batch on this path. |
| `RdmaService/read_regions` | `{ request_id, read_timeout_limited }` | `Vec<RemoteBufferInfo>` | Ask a live borrowing future for source regions registered on this path's NIC. |

When the original request sets `RDMA_READ_CREDIT_REQUIRED`, the reader
must acquire a credit before each nonempty `remote_read` batch. It returns
the credit ID in `MemoryService/validate_read_source` after READ completion.

### Health probe

Both sides can probe a specific RDMA path. The initiator also probes
planned replacements before activation. Probes over other transports
return `InvalidArgument`.

| Method | Request | Success value | Purpose |
|---|---|---|---|
| `RdmaService/probe` | RPC nonce (`u64`) and eight bytes of read space in `MsgMeta.read_regions` | `ProbeReply { rpc_nonce, read_nonce }` | Verify RPC and RDMA READ on one QP. |

The handler uses `Context::remote_read` to fetch a distinct little-endian
`u64` nonce. The probe and post-READ validation stay on that QP.
[`probe_connection`](../ruapc/src/rdma/probe.rs) verifies both nonces
within one deadline. See [periodic probes](rdma-connection.md#periodic-connection-probes)
for scheduling, timeout thresholds and reconnection.

## Payload transfer

A large encoded body travels through the path-bound runtime methods
`RdmaDelivery/deliver` and `RdmaDelivery/validate`, carried in [ordinary RPC frames](../ruapc-wire/README.md#rdma-remote-bodies).
The dispatch worker routes those frames to the physical QP's transfer table.
Application RDMA calls to these reserved methods return `InvalidArgument` before submission.
Payload reception, read completion and refusal use [transport admission](rdma-capacity.md#large-payload-admission-and-cleanup).
After [source confirmation](safe-boundaries.md#large-payload-source-ownership),
the runtime dispatches the inner request or callback to its handler, or routes
the inner response to the original waiter.
