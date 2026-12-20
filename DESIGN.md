# RuaPC architecture

This document maps modules and the RPC lifecycle. Detailed contracts live in
the [topic guides](docs/README.md); public types and methods are documented in
rustdoc.

## Workspace and dependency direction

| Crate | Responsibility | Workspace dependencies |
|---|---|---|
| `ruapc-bufpool` | Allocation, caches and device registration | None |
| `ruapc-memory` | Logical copy spaces, validation, planning, CPU copies and immutable read sources | Bufpool |
| `ruapc-rdma-policy` | Path ranking, per-NIC coverage and rebalancing decisions from snapshots | None |
| `ruapc-rdma` | Verbs resources, owned work requests and completions | `ruapc-bufpool` |
| `ruapc-macro` | Service validation and code generation | None at runtime |
| `ruapc-schema` | Schema registry and OpenAPI projection | None |
| `ruapc-wire` | Message codecs, framing and codec errors | Bufpool |
| `ruapc` | RPC lifecycle, routing, transports and remote-memory execution | Bufpool, memory, macro, schema and wire, plus RDMA and RDMA policy with `rdma` |
| `ruapc-demo` | Service host, typed caller and verified workloads | `ruapc` |

Transport selection uses concrete enums (`Socket`, `SocketPool`, `HttpSocket`)
and statically dispatched futures. Registered service closures and device
registrars are the trait-object extension boundaries.

The core, memory, RDMA policy and wire crates forbid unsafe code. Allocation,
registration and verbs belong in bufpool and RDMA, whose APIs enforce local
memory ownership and completion evidence. See [safety boundaries](docs/safe-boundaries.md)
for these contracts and the separate application-source validation scheme.
Bufpool allocation and RDMA completion futures are runtime independent.
They share a safe single-value notification implementation in bufpool's hidden
`completion` module; it supplies notification, not completion authority.
The core owns Tokio integration and READ deadline/connection-failure policy;
the dependencies retain buffer ownership and completion authority.

## Core library boundaries

| Module | Responsibility |
|---|---|
| `client` | Settings, attachments, connection acquisition, retries and response decoding |
| `core` | Contexts, listeners, method registration and handler admission |
| `managed` | Linux [virtual queues](docs/rdma-manager.md#virtual-queues), request planning, shared workers, process scheduling, RX delivery and callback routing |
| `msg` | Owned messages and payloads, delegating codecs to `ruapc-wire` |
| `sockets` | Concrete transports, connection queues, maps and closure |
| `remote_memory` | Context transfer APIs, reverse RPCs, stream data frames, write targets and completion witnesses |
| `rdma_report` | Serializable device and path snapshots shared by the RDMA runtime and Linux diagnostics client |
| `rdma` | Device and path discovery, bootstrap, connection maintenance, READ execution and CQ polling |
| `task` | Background-task supervision and response waiters |
| `metrics` | Cached recorder handles and scoped request accounting |

`ruapc-schema` owns schema generation and OpenAPI projection. `Router` retains
handler dispatch and delegates schema registration to that crate. Its method
directory and OpenAPI document include every registered method. Built-in and
application services use the same dispatch and metrics; see
[built-in services](docs/builtin-services.md#discovery-and-dispatch) for their
wire names, HTTP discovery and handler prerequisites.

Generated clients and registrations store the full wire name in static
storage. Each router's method directory also owns its dynamic names.
Framed requests borrow the name during decoding and look up both the handler
and the shared name in that directory. The context owns a handle independent
of the frame. An unknown name stays local to the message, including when
the manager forwards a reverse call.

The Linux SDK communicates with the manager over local rings. On the daemon,
`managed/daemon/handshake.rs` sets up SDK lanes and arena growth,
`submit.rs` plans incoming requests and `forward.rs` runs forwarded RPCs and
reverse transfers. The daemon's `slots.rs` matches completions to the
original SDK requests. See [virtual queues](docs/rdma-manager.md#virtual-queues).

The service macro implements each declared service trait for `Client` and
`ClientWithBuffers`. Handlers and clients share the same method return types;
the internal response contract selects decoding and buffer recovery without
changing those types. See the [service macro](ruapc-macro/src/lib.rs) for the
declaration rules.

`ruapc-wire` owns `MsgMeta`, `MsgFlags`, direct serialization, shared transport
frame codecs, and `CodecError`. It accepts payload byte slices and reports
encoding, decoding, framing and argument failures without depending on the
RPC runtime or verbs. The core owns `Message` / `Payload` storage and the
`ErrorKind` / `Error` / `Result` API, including typed RDMA error conversion and
`RemoteIoError` recovery. `Message::parse` and `Payload::deserialize` delegate to
wire codecs and retain their `ruapc::Result` signatures, mapping failures to the
original RPC error categories. Storage hooks and RDMA
frame callbacks propagate caller errors through static generic dispatch. See
the [wire crate guide](ruapc-wire/README.md) for these interfaces.

`Context` combines shared `State`, a destination, incoming metadata and a
deadline. Changing its destination preserves the deadline and clears message
metadata. Its `remote_*` methods live in `remote_memory/context.rs`.
An endpoint selects one transport and a complete group of equivalent server
addresses. An RDMA endpoint also names the stream transport that carries
bootstrap RPCs. Transport pools own address fallback and group connection
caching. TCP, WebSocket and HTTP/2 share `sockets/connect.rs`. Each complete
endpoint has one cache entry containing a stream and address history or
a subscription to the current dial. The elected caller owns address history
while dividing its deadline among addresses. No cache guard spans network
I/O. Publishing the stream wakes all subscribers.
See [endpoint identity](docs/endpoints.md) for normalization and caller obligations.

An RDMA application context holds its session and an ingress QP hint for
attachment reads. Path controls hold the exact QP. The endpoint group's
controller owns placement and repair across session generations. The
request hot path selects directly from published paths. See
[logical sessions](docs/rdma-connection.md#logical-sessions).

## Request lifecycle

1. Generated methods enter `client/call.rs`. Plain and buffer-returning calls
   use the same executor in `client/request.rs`. Direct and forwarded
   requests supply statically dispatched bodies in `client/request/body.rs`.
   The body selects the payload, region export, source driver and response
   type. Both use the same network attempt cycle. A [ready managed
   template](docs/rdma-manager.md#response-delivery) can submit a batch
   synchronously before handing any unaccepted work to that cycle.
2. The call checks attachment region limits before acquiring a connection for
   its endpoint.
   The transport pool tries the group's equivalent addresses within the
   connection budget, independently of the request retry count.
3. The response budget starts after connection acquisition and includes
   bandwidth and send-queue admission. Nested calls cap both budgets at the
   parent's remaining time. The client allocates its waiter after bandwidth
   admission, already holding the source-operation route and the owned write
   target. Reverse RPCs require the original request's connection binding.
4. Before queueing, the transport binds the waiter to its connection ID and
   checks closure. A full queue waits for capacity, deadline or closure;
   submission rechecks state and advertises the remaining admission budget.
   TCP/WS/HTTP share this logic in `sockets/channel.rs`; RDMA uses the same
   admission helper. Ordinary dequeue preserves accepted messages even if
   their requests expire. An RDMA session can [move unposted requests](docs/rdma-connection.md#unposted-requests-on-a-failed-qp)
   to a surviving QP within their remaining budget.
5. Only failures before transport acceptance can retry. After acceptance the
   client waits for one result while its request future services borrowed-source
   copies and validation; ambiguous timeouts and connection loss do not trigger
   automatic retries.
6. Server dispatch reserves capacity atomically from the shared
   `max_inflight_requests` cap for built-in and application methods, and drops
   expired requests before execution. Generated handlers check again when
   scheduled and after decoding. They release the decoded request before
   waiting for a reply slot. They contain panics and let running methods
   finish even if their deadline expires. Handlers can poll
   `Context::is_expired()` to stop cooperatively. Stream replies wait for a
   queue entry only until the handler's deadline.
7. A network response removes the waiter matching both its message ID and
   the receiving connection's binding. Closure, cancellation or expiry also
   remove waiters. Response expiry uses a shared 50 ms sweep, subject to
   scheduler delay. Unary HTTP allocates an unbound waiter after receiving its
   complete request body and completes it locally. A unary response encoding
   failure completes that waiter with an error and returns HTTP 500.

Connection closure is idempotent and eagerly fails its waiters. Eviction checks
connection identity so an old connection cannot remove its replacement.
TCP, WebSocket and HTTP/2 share queue setup and teardown in
`sockets/lifecycle.rs`. Losing either direction ends the RPC stream.
A close request stops admission and wakes I/O. One task fails the waiters
before evicting the connection. Dropping an outgoing HTTP/2 body signals
closure synchronously so a reader dispatching buffered requests observes
the reset without waiting for another I/O poll.
Each client connection drives one RPC stream, so cancelling a dial or ending
that stream also stops its driver. On the server, Hyper runs each HTTP/2
request and its response body in a separate task. The RPC receive task holds
a cancellation guard for that task so teardown also stops a flow-controlled
write that has stopped polling the body. Other streams on the connection
stay open. RDMA shutdown additionally follows the
[poller and DMA cleanup rules](docs/qp-registry.md#closing-a-connection).

The default `metrics` feature enables [RPC instrumentation](docs/metrics.md).
Applications install a recorder before traffic. `State` caches handles, and
guards record completed calls with an outcome and duration. With a nonzero
`max_inflight_requests`, server admission tracks occupied slots independently
of the feature. An unlimited server skips the local count. Its per-method
gauges still track running handlers when metrics are enabled.

## Message ownership and framing

Metadata is always named-field MessagePack. `UseMessagePack` selects only the
payload decoder; default clients use MessagePack, otherwise JSON. Compatible
metadata fields use `#[serde(default)]` and omit empty/default values where
appropriate. See [`MsgMeta`](ruapc-wire/src/meta.rs) for fields and defaults.

Responses preserve the serialized `Result` envelope. Framework-generated errors
set `MsgFlags::IsFrameworkError`: clients decode their error value as
`ruapc::Error`, then convert it through the declared error type's
`From<ruapc::Error>` implementation. Unflagged responses use the declared
application result type, including handler-returned errors. This distinction
requires upgraded clients and servers; clients do not infer framework errors
from unflagged responses sent by older servers.

[`ruapc-wire/src/encode.rs`](ruapc-wire/src/encode.rs) serializes directly into
transport storage through the generic `SendMsg` interface and backfills lengths.
[`message.rs`](ruapc-wire/src/message.rs) validates bounds and returns decoded
metadata with the payload offset. The core's
[`Message`](ruapc/src/msg/message.rs) retains its original storage and advances
the payload view without copying.

| Carrier | Frame |
|---|---|
| TCP, HTTP/2 stream, RDMA | `[RUA!: 4B][body_len: 4B][meta_len: 4B][meta][payload]` |
| TCP, HTTP/2 stream data | `[RUAD: 4B][body_len: 4B][head_len: 4B][head][raw bytes]` |
| [Local manager ring](docs/rdma-manager.md#data-flow-and-resource-sizing) | 16–64 byte descriptor with optional memory extension and inline bytes, or `[control_len: 4B][inline_len: 4B][named MessagePack control][inline bytes]` |
| WebSocket binary message | one or more complete `RUA!` frames or a single complete `RUAD` frame |
| Unary HTTP | JSON bodies; routing comes from the URL |

Lengths are big-endian `u32`s. `body_len` counts everything after it.
A data frame's named-field MessagePack head identifies the pending request and
selects the placement of up to 1 MiB of raw bytes. A packed frame advances the
reader's local copy plan. An explicit write frame supplies destination ranges
as `[offset, len]` pairs and may request an acknowledgement. The raw byte count
is `body_len - 4 - head_len`. See the [wire crate](ruapc-wire/README.md).

Stream send queues hold 1024 frames. Each entry covers a message of up to
16 KiB. Larger messages reserve their full encoded length in 16 KiB increments
from a separate 64 MiB budget per connection. The encoder reserves before
growing and releases the reservation on failure. A successful reservation
travels with the frame through queueing and carrier writes. Exhaustion returns
`Overloaded` before submission. If a handler's reply cannot be encoded or
admitted for lack of bytes, the server reuses the same queue slot for one
small framework error. It checks closure and the deadline again before
committing either frame. The method may already have executed. These limits
count wire bytes and exclude application values, allocator overhead and
transport buffers.

After 1024 completed handlers on one connection are waiting for a full
send queue, new generated calls receive `Overloaded`. Up to 1024 more
handlers already running may wait for their results to be queued. Beyond
this limit the server discards the result and sends a small framework
error. An `Overloaded` response can therefore follow method execution.
These counts exclude application heap sizes and do not limit running
handlers. The per-`State` handler cap remains independent.

Overload errors, unknown-method replies and data acknowledgements never block
a receive loop. When the queue is full, they share a limit of 1024 deferred
responses per connection. If another response needs deferral, the connection
closes and the receiver stops processing the current batch.

WebSocket and HTTP/2 combine up to 64 consecutive small message frames in
queue order without waiting for more work. A batch of two or more frames must
fit in 64 KiB, including all RuaPC frame headers. Larger messages travel
individually and must stay below `MAX_MSG_SIZE` (64 MiB).

Each WebSocket binary message carries one such batch or one data frame
with exactly the raw bytes its head describes. The receiver enforces these
boundaries and limits. The HTTP/2 sender yields a batch as one body
chunk. The receiver reads a byte stream whose chunk boundaries can fall
anywhere in a frame.

Producers reserve wire bytes before preparing a data frame's payload.
TCP and HTTP/2 can share source buffers through a bounded list of `Bytes`
segments. WebSocket writes each data frame contiguously. TCP can receive
data with nonblocking vectored reads under the write target's mutex.
HTTP/2 and WebSocket copy from incoming chunks. See
[stream data frames](docs/remote-memory.md#stream-transports-data-frames).

TCP, HTTP/2, WebSocket and RDMA share header validation and per-frame size
limits in [`ruapc-wire/src/frame.rs`](ruapc-wire/src/frame.rs).
Every stream carrier rejects oversized messages before sending.
Message metadata and MessagePack payloads share the `MAX_DECODE_DEPTH`
nesting limit. `serde_json` bounds JSON payloads at the same depth.
HTTP/2 decodes complete frames directly from incoming byte chunks; only frames
that span chunks need a lazily allocated assembly buffer. TCP keeps its
incremental receive buffer. Both paths split complete bodies without copying.
HTTP routing and unary JSON responses live in `sockets/http/service.rs`, while
`http_socket_pool.rs` owns HTTP/2 handshakes and connects Hyper bodies to
the shared stream lifecycle.
RDMA dispatch workers decode complete, concatenated frames outside the poll
loop using the same `frame` module. The whole SEND consumes one receive credit.
Large payloads use the [offer and finish RPCs](docs/builtin-services.md#payload-transfer),
with per-connection [storage and transfer budgets](docs/rdma-capacity.md#large-payload-admission-and-cleanup).
The core checks connection identity, negotiated limits and transfer state;
decoding an RPC does not provide local DMA completion authority.

## Remote memory

Client attachments and local buffer lists form logical spaces by concatenating
buffer lengths. `CopyOp` addresses those spaces independently of segmentation.
[`ruapc-memory`](ruapc-memory/README.md) validates bounds, overflow, region/op
limits and destination overlap, then fragments operations at buffer boundaries.
`SpaceLayout::from_buffers`, `BufferSet::new` and `ReadSource::new` construct
local buffer layouts without returning errors. RPC calls check attachment
region limits before connection acquisition; copying, planning and slice
traversal check layouts at their operation boundaries. `RemoteSpace::new` checks
advertised regions, and `SpaceLayout::from_lens` validates arbitrary segment
lengths at construction.
The memory crate owns synchronous CPU gather/scatter operations.
`CopyBatch` checks operation structure once and caches the required source and
destination extents. Gather checks the actual source, scatter checks the actual
destination and packed byte count, and planning checks both real layouts.
`BufferSet` owns buffers with a cached layout; callers can change buffer lengths
only by consuming the set. Slice traversal validates the layout and range before
invoking callbacks. The crate also defines `RemoteSpace` and borrowed `ReadSource` views,
independently of the RPC runtime, async executors and verbs. `ruapc` re-exports
the public copy-space types and converts memory errors into RPC errors.
The RDMA dependency independently validates the owned destination plan before
posting.

| Component | Role |
|---|---|
| `ruapc-memory` | Space validation and planning, CPU gather/scatter and immutable borrowed sources with cached layouts |
| `context.rs` | Public transfer APIs |
| `transfer.rs` | Owned preparation, convenience allocation and centralized enum dispatch |
| `rpc_transfer.rs` | Reverse-RPC protocol and handlers (inline reads, RDMA `read_into_target` and source validation) |
| `data.rs` | Stream data frames: pending-request routing, destination checks, frame pushes and acknowledgements |
| `write_target.rs` | Exclusive destination checkout for CPU copies or owned RDMA READ plans, their recovery, and final sealing |
| `reply.rs` | Write receipts and shared reply types with local destination availability |
| `rdma/rdma_socket/read.rs` | Concrete READ planning and execution |
| `rdma/rdma_socket/read/credits.rs` | SQ/NIC admission, closure and completion credits |
| `rdma/rdma_socket/read/pending.rs` | Weak READ tracking, deadline policy and failure notification |

Public `Context` methods prepare each transfer once. Preparation binds the
request context, remote space, checked batch and owned local buffers with their
layout through private read/write objects. The executor selects the transport through the
`Socket` enum, which also dispatches message sends. Incoming reverse RPCs validate
their own peer inputs. Empty batches follow the same preparation checks and then
skip target checkout and I/O.

Write-target checkout and `WriteReceipt` construction remain private to the
core runtime. A receipt creates a `BufferReply<T>`, the return type shared by
handlers and clients. It carries the application response and local destination
availability; only the application response is serialized. Waiters retain write
targets and route read operations to the original borrowing request futures.
Stream receivers borrow a target's `BufferSet` under its mutex during each
synchronous copy or socket read. The caller seals the target when it returns
or is dropped. Read sources likewise cache their logical layouts, whose
region limits are checked before publication or copying. The memory crate
supplies these synchronous operations without its own request registry or
completion authority.

RDMA transfers use READ in both directions: `remote_write` asks the client to
read the server's source. Application reads ask the original borrowing future to validate after
READ completion; large serialized messages use a separate finish protocol.
See the [API guide](docs/remote-memory.md) for use and recovery, and
[safety boundaries](docs/safe-boundaries.md) for success assumptions and failure behavior.

## RDMA execution

The connection pool enumerates usable NIC pairs and supplies load snapshots
and random draws to [`ruapc-rdma-policy`](ruapc-rdma-policy/README.md). The pool
applies the resulting decisions and owns connection setup, migration and shutdown.

CQ poll threads route completion tokens and batch received buffers. Dispatch
workers parse frames and invoke routing away from the poll thread.
[Logical sessions](docs/rdma-connection.md#logical-sessions) bind application
waiters across QPs. Each physical connection owns its NIC pair, control
waiters, SEND window and posted READs. Peer identity is its bootstrap transport and
complete normalized group of user-declared bootstrap addresses. Group addresses
must share server state and lease records; different or overlapping groups
remain independent.

| Contract | Reference |
|---|---|
| Bootstrap, path selection and peer maintenance | [Connection lifecycle](docs/rdma-connection.md) |
| CQ-issued evidence, WR sequences and QPN reuse | [Completion identity](docs/wrid.md) |
| CQ reservations, send queues and READ limits | [Capacity](docs/rdma-capacity.md) |
| Completion routing, bounded drains and shutdown | [Poller](docs/qp-registry.md) |

## Buffer-pool ownership

The pool combines buddy allocation, slabs and thread caches. Public buffers
retain the pool; internal backing tokens avoid ownership cycles. See the
[bufpool guide](ruapc-bufpool/README.md) for allocation, lock order and internals.

`BufferPool` holds an immutable `Vec<Arc<dyn MemoryRegistrar>>`. The runtime
retains a separate `Arc<[RdmaDevice]>` for RDMA configuration and connection
setup, with indices matching the pool's registrar order. RDMA registration
delegates directly to the shared `ActiveDevice` in
`ruapc-rdma/src/buffer_registration.rs`. Stream transports advertise logical
buffer lengths without memory registration; `Socket` exports attachment metadata
for the selected transport. The unsafe registrar contract is
documented in [registration and byte access](docs/safe-boundaries.md#registration-and-byte-access).

## Generated services and examples

`ruapc-macro` separates attribute parsing, a validated service/method model and
token generation. Unsupported signatures produce diagnostics at their source
spans; conditional compilation carries through generated declarations and
registrations. Buffer-returning contracts follow types, including aliases.

<a id="validation"></a>

The [demo guide](ruapc-demo/README.md) owns binary setup, CLI behavior, workload
verification and its source map. See [CONTRIBUTING.md](CONTRIBUTING.md) for
checks and [benchmarks](docs/benchmark.md) for performance comparisons.
