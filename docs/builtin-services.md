# Built-in RPC services

Built-in and application services default to their Rust trait name as their
wire name. Services can choose a different wire name with
`#[ruapc::service(name = "...")]`.

This page catalogs wire methods and their exposure. The methods return
serialized `Result<T, Error>` envelopes; a `()` request is JSON `null` or
MessagePack `nil`.

## Discovery and dispatch

Every registered method appears in `Router::method_names()`,
`Router::method_schemas()` and the OpenAPI document. Built-in and application
methods use the same dispatch, `max_inflight_requests` admission limit and
per-method metrics, including payload-transfer RPCs. Configure enough handler
capacity for nested calls and their transport RPCs; see
[large-payload admission](rdma-capacity.md#large-payload-admission-and-cleanup).
Registration rejects duplicate wire method names instead of replacing handlers.

Any [listener mode](endpoints.md#listener-modes) containing `ListenMode::HTTP`
serves the OpenAPI 3.0 document at `/openapi.json` and interactive documentation
at `/rapidoc`. It accepts unary JSON POSTs at
`/Service/method` for every registered method. Framed TCP, WebSocket, HTTP/2
stream and RDMA calls use the same method directory. Each handler still checks
its required transport, request state and buffer metadata; discovery does not
promise that a method can succeed over every transport. Routing does not
authenticate callers.

For a server listening on `127.0.0.1:8000` with `ListenMode::HTTP` enabled:

```bash
curl -s http://127.0.0.1:8000/openapi.json

# Requires the rdma feature and an initialized RDMA pool.
curl -s -H 'content-type: application/json' -d 'null' \
  http://127.0.0.1:8000/RdmaService/discover
```

Include the configured `http_base_path` in these URLs when it is nonempty.
These routes are unavailable when the `HTTP` flag is absent.
[`ruapc-schema`](../ruapc-schema/README.md) owns schema registration and OpenAPI
projection independently of the RPC runtime.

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

## Remote memory: `MemoryService`

These reverse RPCs implement the [remote-memory API](remote-memory.md).
Their Rust trait and request types are crate-private.

| Method | Request | Success value | Data path |
|---|---|---|---|
| `MemoryService/read_inline` | `{ request_id, ranges }` with ordered `[src_offset, len]` pairs | `()` after the packed frames | TCP/WS/HTTP stream read into the reader's local destination plan. |
| `MemoryService/read_into_target` | Original request ID and `CopyOp` batch; source in `MsgMeta.read_regions` | `()` | Client RDMA-READs server buffers into its pinned target. |
| `MemoryService/validate_read_source` | Original request ID | `()` | Post-READ validation serviced by the original borrowing future. |

Each method requires the original request's connection binding. Stream
transports use the exact stream. RDMA application calls use their logical
session, and health probes use the exact QP. A lookup returns `Timeout` if
the original request or its required attachment is missing on that connection.
Unary HTTP has no such binding, so `read_inline` and `validate_read_source`
return `Timeout`. See
[route binding](safe-boundaries.md#routes-belong-to-the-requests-connection).

`validate_read_source` succeeds only with a fresh answer from the borrowing
future; an expired or unresponsive source returns an RPC error. It is not a
waiter-membership query.

For `read_inline`, the JSON and MessagePack decoders accept at most
`MAX_COPY_OPS` source ranges (1024). The handler checks those ranges against
the original request's borrowed source before queueing work. Its owner gathers at
most 1 MiB per piece while polled. The reader keeps its destination plan local
and places packed bytes in that order. Stream writes use explicit ranges in
[data frames](remote-memory.md#stream-transports-data-frames). The request
layouts and validation handlers are in
[rpc_transfer.rs](../ruapc/src/remote_memory/rpc_transfer.rs).

`read_into_target` requires an established RDMA connection. It checks the
reverse request's `MsgMeta.read_regions` before looking up the original write
target. Empty regions return `MissingBufferInfo`, including on unary HTTP.

For the meaning of a successful READ, future-driven validation, error-buffer contents,
and source recovery, see
[read validation and recovery](safe-boundaries.md#application-read-source-validation-and-recovery).

## RDMA: `RdmaService`

With the `rdma` feature, `RdmaService` groups connection bootstrap, session
maintenance, serialized payload transfer and health probes. Its methods share
the router and method directory. Each group has its own transport prerequisites. The crate-private trait, payload request types and probe
reply type are defined in
[rdma_service.rs](../ruapc/src/rdma/rdma_service.rs).

### Connection bootstrap

The connection pool uses these methods over the RDMA endpoint's declared
bootstrap transport (`tcp`, `ws` or `http`).
Peers must advertise bootstrap protocol version **6**.
Bootstrap RPCs use the endpoint's full equivalent-address group. Every address
must share the acceptor's `State`, opening batches and lease records. See
[group identity](endpoints.md#identity-and-caller-obligations).

| Method | Request | Success value | Purpose |
|---|---|---|---|
| `RdmaService/discover` | `()` | `RdmaPeerAdvertisement` | Protocol version and currently connectable devices. |
| `RdmaService/prepare_connection` | `PrepareConnectionRequest` | `PrepareConnectionResponse` | Stage a QP with `OpenBatch(id)` or `Join(token)`. Return the server-issued session token, acceptor endpoint, lease and actual limits. |
| `RdmaService/cancel_connection` | `ConnectionLease` | `()` | Best-effort rollback of a prepared connection before activation. |
| `RdmaService/drain_path` | Session token, accepted path ID and remaining grace in ms | `()` | Stop new session sends and schedule closure. Zero grace also rolls back a candidate after a lost activation reply. |

The advertisement carries device load, directional limits, ports, and GIDs.
The initiator uses one batch ID for concurrent prepares of a new session.
Each path has a separate lease containing `attempt_id` and
`accepted_connection_id`. See [connection establishment](rdma-connection.md)
for negotiation, activation, lease expiry and rollback. Wire types live in
[rdma_service.rs](../ruapc/src/rdma/rdma_service.rs) and
[endpoint.rs](../ruapc/src/rdma/endpoint.rs).

### Session maintenance

These methods run over a specific RDMA QP. The receiver derives
the [session](rdma-connection.md#logical-sessions) from that path.

| Method | Request | Success value | Purpose |
|---|---|---|---|
| `RdmaService/activate_path` | `()` | `()` | Activate the prepared inbound QP and retire its lease. A successful reply on the same QP permits local publication by the initiator. |
| `RdmaService/retire_path` | Acceptor connection ID (`u64`) | `()` | Close a failed sibling. A stale ID has no effect. |
| `RdmaService/read_regions` | `{ request_id, read_timeout_limited }` | `Vec<RemoteBufferInfo>` | Ask a live borrowing future for source regions registered on this path's NIC. |

### Payload transfer

These methods transfer serialized payloads larger than the negotiated
inline-message limit. They require the established RDMA
connection that owns the transfer.

| Method | Request | Success value | Purpose |
|---|---|---|---|
| `RdmaService/offer` | `LargePayloadOffer { transfer_id, payload_len, regions, meta }` | `()` | Start receiving immutable transport-owned source bytes with READ. |
| `RdmaService/finish` | `FinishPayloadRequest { transfer_id }` | `bool` | Release a source after every READ settled, or none was posted, and report whether the payload remains valid. |

Both methods use ordinary RPC metadata, payload codecs, framing, routing and
response waiters. They appear in the method directory and OpenAPI; unary HTTP
and other non-RDMA transports receive `InvalidArgument`. There is no separate
control-frame format. The public RDMA send API reserves these method names for
transport code; application raw calls cannot assert READ completion. The offer
preserves the application's read regions and write length in its metadata
and carries serialized-payload regions in a separate field. Its successful reply
acknowledges the receive task, not completed READs or application execution.

The runtime checks negotiated limits and connection-local transfer state.
Incoming message dispatch is internal to the transports.
The receiver calls `finish` only after all payload READs completed or none was
posted, then dispatches the original message only after a positive reply.
These RPCs do not authenticate a peer: the peer must honor the advertised-memory
protocol, and a finish request is its assertion that READs no longer need the
source. Local posted destinations still require CQ-issued completion evidence.

See [framing](../DESIGN.md#message-ownership-and-framing),
[source ownership](safe-boundaries.md#large-payload-source-ownership), and
[admission and cleanup](rdma-capacity.md#large-payload-admission-and-cleanup).
This source-retention protocol does not extend to application attachments.

### Health probe

With the `rdma` feature, both sides of an established RDMA connection use this
method to check that specific connection. The initiator also probes a
planned replacement before activation. Calling the probe through an RDMA
endpoint selects a path and binds both the probe and validation to that path. It rejects other transports.

| Method | Request | Success value | Purpose |
|---|---|---|---|
| `RdmaService/probe` | RPC nonce (`u64`); eight bytes of read space in `MsgMeta.read_regions` | `ProbeReply { rpc_nonce, read_nonce }` | Validate an ordinary RPC round trip and a remote READ on the same connection. |

The read-space nonce is a little-endian `u64` and differs from the RPC nonce.
The caller requires both
returned values to match; the receiver uses `Context::remote_read`, including
its post-READ validation by the original borrowing future. The method appears in OpenAPI, but a
unary HTTP call returns an RPC error because it has no established RDMA
connection. The handler and `ProbeReply` are defined in
[rdma_service.rs](../ruapc/src/rdma/rdma_service.rs);
[probe.rs](../ruapc/src/rdma/probe.rs) owns the client's `probe_connection`
round trip, nonce verification and total deadline. See
[periodic connection probes](rdma-connection.md#periodic-connection-probes)
for scheduling, timeout thresholds and reconnection ownership.
