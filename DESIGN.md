# RuaPC architecture

This document maps modules and the RPC lifecycle. Detailed contracts live in
the [topic guides](docs/README.md). Rustdoc covers public types and methods.

## Workspace and dependency direction

| Crate | Responsibility | Workspace dependencies |
|---|---|---|
| `ruapc-bufpool` | Allocation, caches, registration and Linux shared memory | None |
| `ruapc-memory` | Logical copy spaces, validation, planning, CPU copies and immutable read sources | `ruapc-bufpool` |
| `ruapc-rdma-policy` | Path ranking, per-NIC coverage and rebalancing decisions from snapshots | None |
| `ruapc-rdma` | Verbs resources, owned work requests and completions | `ruapc-bufpool` |
| `ruapc-macro` | Service validation and code generation | None at runtime |
| `ruapc-schema` | Schema registry and OpenAPI projection | None |
| `ruapc-wire` | Message codecs, network framing and manager IPC | `ruapc-bufpool` |
| `ruapc` | RPC lifecycle, routing, transports and remote-memory execution | Bufpool, memory, macro, schema and wire, plus RDMA and RDMA policy with `rdma` |
| `ruapc-demo` | Service host, typed caller and verified workloads | `ruapc` |

`SocketPool` selects a pool by `Transport`. The `Socket` and `HttpSocket`
enums dispatch operations with statically dispatched futures. Registered
service closures and device registrars are the trait-object extension points.

The core, memory, schema, RDMA policy and wire crates forbid unsafe code. Allocation,
registration and verbs belong in bufpool and RDMA, whose APIs enforce local
memory ownership and completion evidence. See [safety boundaries](docs/safe-boundaries.md)
for these contracts and the separate application-source validation scheme.
Bufpool allocation and RDMA completion futures share a runtime-independent
notification mechanism in bufpool's hidden `completion` module. Only the
RDMA crate can certify DMA completion. The core owns Tokio integration,
READ deadlines and connection failure policy.

## Core library boundaries

| Module | Responsibility |
|---|---|
| `client` | Settings, attachments, connection acquisition, retries and response decoding |
| `core` | Contexts, listeners, method registration and handler admission |
| `middleware` | Static composition, per-call metadata and cancellation of inner futures |
| `managed` | Linux [virtual queues](docs/rdma-manager.md#virtual-queues), request planning, shared workers, process scheduling, RX delivery and callback routing |
| `msg` | Owned messages and payloads, delegating codecs to `ruapc-wire` |
| `sockets` | Concrete transports, connection queues, maps and closure |
| `remote_memory` | Context transfer APIs, reverse RPCs, stream data frames, write targets and completion witnesses |
| `rdma_report` | Serializable device and path snapshots shared by the RDMA runtime and Linux diagnostics client |
| `rdma` | Device and path discovery, bootstrap, connection maintenance, READ execution and CQ polling |
| `task` | Background-task supervision and response waiters |
| `units` | Parse [time and size settings](docs/configuration.md) into integers or durations for Serde, Rust callers and the bundled CLIs |
| `metrics`, `metrics_export` | Cached handles and request accounting in the library, collector setup for the bundled binaries |

The [`ruapc` CLI](docs/cli.md) in `ruapc/src/bin/ruapc` uses `fetch_openapi`
for discovery and `JsonMethod::call` for calls and benchmarks. Both receive
the supplied [request metadata](docs/cli.md#request-metadata) through
`ClientRequest` on TCP, WebSocket, HTTP/2, direct RDMA and managed RDMA.
All `bench` tasks share one SDK context. The Linux `admin` command calls
[`RuapcdService/snapshot`](docs/rdma-manager.md#read-only-diagnostics)
over the daemon's Unix control socket. The daemon registers this service
on the same router that handles reverse memory and RDMA RPCs.

### Services and routing

The [service macro](ruapc-macro/src/lib.rs) generates registration and
implements the declared trait for `Client`, `ClientRequest` and
`ClientWithBuffers`. A request borrows the client and holds initial
metadata and an optional [RDMA QoS override](docs/rdma-connection.md#request-level-rdma-qos).
Only the buffer wrapper tracks write destination checkout.
The response type selects decoding and buffer recovery. Handlers and
clients share the same signature, including aliases.

[RPC middleware](docs/middleware.md) is part of the client type and the
generated method registration. `Router<M>` installs the root chain before
registering built-in services. Borrowed `Routes` add group or service layers.
The runtime keeps a plain `Router`. Each request clones one handle for the
service and its entire chain. Each layer reborrows the same `Call`. Its
continuation checks that the call still belongs to this invocation before
running the next layer or the operation. The client freezes outgoing metadata before
the first attempt. The handler borrows the server context after middleware
has populated its local [typed extensions](ruapc/src/middleware/extensions.rs).

`Router` owns one [method directory](docs/builtin-services.md#discovery-and-dispatch)
for built-in and application methods. It delegates schema generation and
OpenAPI projection to `ruapc-schema`. Generated methods use static wire
names. A framed request borrows the name during decoding and looks up both
the handler and a shared `MethodName`. The context keeps that handle after
the frame is released. Unknown names stay local to the message.

`Context::with_endpoint` shares `State` and preserves the deadline. It clears
visible incoming fields and extensions, retaining a metadata snapshot for
[explicit propagation](docs/middleware.md#nested-and-reverse-calls).
Pools identify peers by the
[complete endpoint](docs/endpoints.md#identity-and-caller-obligations).

- **Streams.** `sockets/connect.rs` caches a stream and address history or
  a subscription to the current dial. The elected caller takes the address
  history, dials without holding a cache lock and wakes subscribers.
- **RDMA.** An incoming application context holds its [session](docs/rdma-connection.md#logical-sessions)
  and an ingress queue pair (QP) hint. Control calls bind to a specific QP.
  Each endpoint and QoS pair has a controller for setup and repair across
  session generations. `rdma/rdma_socket_pool/qos.rs` tracks use and
  [retires idle sessions](docs/rdma-connection.md#idle-session-retirement).
  Requests select from published paths.
- **Managed RDMA.** Linux clients submit through [shared rings](docs/rdma-manager.md#virtual-queues).
  Under `managed/daemon/`, `handshake.rs` sets up lanes and arena service,
  `submit.rs` plans requests, `forward.rs` runs forwarded RPCs and callback
  READs, and `slots.rs` matches completions to SDK requests.

## Request lifecycle

1. **Prepare.** Generated calls enter `client/call.rs`. The executor in
   `client/request.rs` checks the parent deadline and attachment limits and
   resolves outbound RDMA QoS before IPC or acquisition. Direct and
   forwarded calls supply different request bodies through
   `client/request/body.rs`. A ready [managed
   template](docs/rdma-manager.md#request-submission) can submit a batch
   synchronously and pass unaccepted work to the same attempt cycle.
2. **Acquire.** `client/attempt.rs` divides the connection budget among
   remaining attempts. [Address fallback](docs/endpoints.md#acquisition-and-retries)
   happens within each acquisition. Nested calls cap both connection and
   response budgets at the parent's remaining time.
3. **Admit.** The response budget starts once a connection is available.
   It includes bandwidth and send-queue admission. By default the client
   reserves RDMA bandwidth for read attachments before allocating the network
   waiter. With [peer read limits](docs/rdma-capacity.md#nic-limits) enabled,
   the client charges each batch when the peer asks to read it. The waiter
   owns the grants. Large RDMA payloads reserve bandwidth separately during
   submission. The request future handles source copies and validation while
   submitting and awaiting a reply.
4. **Submit.** The transport binds the waiter before checking closure.
   A full queue waits for capacity, expiry or closure. The sender rechecks
   the request and advertises its remaining budget in milliseconds, rounded
   up. Streams share `sockets/channel.rs`. RDMA uses the same admission
   helper in `sockets/send_queue.rs`. The submission result records whether
   a path yielded, a transport refused the work or the operation must stop.
   A later change in QP health cannot change that decision.
5. **Retry.** Only transient failures before acceptance can trigger another
   client attempt. Accepted messages normally stay queued even after expiry.
   An RDMA session can [move unposted requests](docs/rdma-connection.md#unposted-requests-on-a-failed-qp)
   within their original deadline. Ambiguous in-flight calls are never replayed.
6. **Dispatch.** `core/dispatch.rs` atomically reserves a slot when
   `max_inflight_requests` is nonzero. Generated handlers check expiry at
   admission, on first poll, after middleware admission and after decoding.
   They contain middleware and method panics and drop the decoded request
   before waiting for a reply slot. Running handlers can stop cooperatively
   via `Context::is_expired()`. Stream
   replies wait for queue capacity only until the handler deadline.
7. **Complete.** A network response must match both message ID and binding
   (stream, RDMA session or control QP). Closure, cancellation and expiry
   also remove waiters. A shared sweep checks network waiter expiry every
   50 ms, subject to scheduling delay. [Unary HTTP](docs/builtin-services.md#unary-http-response-timeout)
   uses a local unbound waiter. The Linux SDK has separate
   [IPC slots and timers](docs/rdma-manager.md#request-identity).

### Connection closure

Closing a stream is idempotent. It stops admission, wakes I/O and fails bound
waiters before eviction. Eviction checks identity to protect replacement connections.
TCP, WebSocket and HTTP/2 share `sockets/lifecycle.rs`. Losing either
direction ends the RPC stream.

Each HTTP/2 client connection drives one RPC stream. Cancelling the dial or
ending the stream stops its driver. Dropping the outgoing body signals
closure synchronously, even during dispatch of buffered requests. On the
server, a cancellation guard stops the corresponding Hyper task even if flow
control has stalled a write. Other streams on the connection stay open.
RDMA follows the [poller and DMA cleanup rules](docs/qp-registry.md#closing-a-connection).

The default `metrics` feature enables [RPC instrumentation](docs/metrics.md).
Applications install a recorder before traffic. `State` caches handles, and
guards record completed calls with an outcome and duration. With a nonzero
`max_inflight_requests`, server admission tracks occupied slots independently
of the feature. An unlimited server skips the local count. Its per-method
gauges still track running handlers when metrics are enabled.

## Message ownership and framing

[`ruapc-wire`](ruapc-wire/README.md) encodes [`MsgMeta`](ruapc-wire/src/meta.rs)
as named-field MessagePack. Compatible fields use `#[serde(default)]` and
omit empty or default values where appropriate. `MsgMeta::payload_format()`
selects the payload codec. Typed clients default to MessagePack and can opt
into JSON. The wire crate owns [application metadata](ruapc-wire/src/app_metadata.rs)
and enforces its limits on insertion and decoding. The core re-exports
`AppMetadata` as `ruapc::Metadata`.
The [packed representation](ruapc-wire/src/app_metadata/packed.rs)
keeps sorted key offsets beside the MessagePack bytes. The SDK, daemon and
ordinary request encoder can copy the map without serializing each field
again. The [manager protocol](docs/rdma-manager.md#virtual-queues) uses
its encoded length to locate the payload in shared storage.

Every request and response must include `msgid`, an unsigned 64-bit integer.
Each `State` starts allocating IDs at zero. A response echoes its request's
ID, including zero. The outer
[RDMA delivery RPCs](ruapc-wire/README.md#rdma-remote-bodies) use a separate
per-QP sequence of nonzero IDs.

The optional `metadata` field is a MessagePack map with unique string keys
and binary values. Writers sort entries by key and omit an empty map.
All [reverse requests on managed sessions](docs/rdma-manager.md#reverse-calls)
include the reserved key `ruapc-parent`. Its binary value contains exactly
eight bytes encoding the original request's `msgid` in big-endian order.
Eight zero bytes identify request zero. Only an absent key means no parent.
`AppMetadata::insert` and SDK submissions reject this key.
The [application limits](docs/middleware.md#metadata-and-extensions)
apply to the map with this entry removed.

For `ReplyKind::Application`, the typed client decodes the declared result,
including handler errors. A `ReplyKind::FrameworkError` reply must carry
`Err(ruapc::Error)`. Typed clients convert the error via `From<ruapc::Error>`.
Both typed and dynamic JSON calls reject an `Ok` payload with this flag as
`DeserializeFailed`. Clients do not infer framework errors from unmarked replies.

[`SendMsg`](ruapc-wire/src/encode.rs) writes directly into transport storage
and backfills lengths. [`parse_body`](ruapc-wire/src/message.rs) validates
metadata bounds and returns metadata and a payload offset. The core's
[`Message`](ruapc/src/msg/message.rs) advances the payload view without
copying. Network and IPC readers hand off contiguous payloads as shared
byte views. A view retains its backing allocation and any associated permit
until it is dropped. A segmented `Payload` owns its blocks in wire order. Typed handlers
and clients decode MessagePack and JSON across those blocks. Callers can borrow the slices with
`segments()` or consume the payload with `into_bytes()` to join them. The core converts `CodecError` and
typed RDMA errors into RPC errors and handles destination recovery through
`RemoteIoError`.

### Frame layouts

| Carrier | Frame |
|---|---|
| TCP, HTTP/2 stream, RDMA SEND | `[RUA!: 4B][body_len: 4B][meta_len: 4B][meta][payload]` |
| RDMA SEND remote body | [Inline delivery and validation RPCs](ruapc-wire/README.md#rdma-remote-bodies) |
| TCP, HTTP/2 stream data | `[RUAD: 4B][body_len: 4B][head_len: 4B][head][raw bytes]` |
| WebSocket binary message | One or more complete `RUA!` frames or one complete `RUAD` frame |
| [Local manager ring](docs/rdma-manager.md#data-flow-and-resource-sizing) | Binary descriptor with optional extensions and inline bytes, or `[control_len: 4B][inline_len: 4B][named MessagePack control][inline bytes]` |
| Unary HTTP | JSON body with the method in the URL |

The four-byte lengths are big-endian. `body_len` counts everything after
it. Each complete `RUA!` frame must be **smaller than 64 MiB**, including
headers. The [shared frame codec](ruapc-wire/src/frame.rs) enforces this
limit on all framed transports. A [large RDMA payload](docs/rdma-capacity.md#large-payload-admission-and-cleanup)
travels as registered blocks with a 64-bit length. Its delivery and validation RPCs fit in posted
receive buffers. The [manager ring](docs/rdma-manager.md#request-submission)
also supports a 64-bit extended body.

A `RUAD` head identifies a pending request and selects placement. Packed
reads advance the reader's local copy plan. Explicit writes supply
`[offset, len]` ranges and may request an acknowledgement. Raw bytes total
`body_len - 4 - head_len`, at most 1 MiB per frame.

### Stream admission and batching

Each stream connection has independent limits in [`sockets/channel.rs`](ruapc/src/sockets/channel.rs).

| Resource | Limit and behavior |
|---|---|
| Send queue | 1024 entries. Each covers one message up to 16 KiB without a byte reservation. |
| Larger messages | 64 MiB shared budget. Reserve the full encoded size in 16 KiB increments before growing. Exhaustion returns `Overloaded`. |
| [Data frames](docs/remote-memory.md#stream-transports-data-frames) | 8 MiB shared budget. Reserve wire bytes before gathering the payload and take a queue slot only when ready. |
| Handler results awaiting a queue slot | At 1024 waiting replies, reject new generated calls. Up to 1024 additional running handlers can wait. Beyond that, discard the result and attempt a framework error. |
| Deferred rejections and data acknowledgements | Up to 1024 tasks so the receive loop can keep reading. Further deferral closes the connection and stops the current batch. |

Byte reservations cover preparation, queueing and carrier writes. Dropping
the frame releases the reservation. These budgets exclude application
values, allocator overhead and transport buffers. The per-`State` handler
cap applies independently.

If reply encoding or byte admission fails, the server reuses the queue slot
for one small framework error. It rechecks closure and deadline before
committing either frame. **An `Overloaded` reply can follow method execution.**

WebSocket and HTTP/2 senders combine up to 64 consecutive message frames in
queue order without waiting for more work. A batch of two or more frames must
fit in 64 KiB, including all RuaPC frame headers. Senders transmit data
frames and messages over 16 KiB individually.

Each WebSocket binary message carries one or more complete message frames
or one data frame with exactly the raw bytes its head describes. For a
batch, the receiver enforces the frame count and total size limits. The
16 KiB threshold applies only to the sender. HTTP/2 sends a batch as one
body chunk, but received chunks can end anywhere in a frame.

TCP keeps an incremental receive buffer. HTTP/2 assembles frames that span
chunks. Both can split complete message bodies without copying. TCP can
also receive raw data directly into destination slices. WebSocket and
HTTP/2 copy raw data from incoming chunks. HTTP routing and unary responses
live in `sockets/http/service.rs`. `http_socket_pool.rs` owns handshakes
and connects Hyper bodies to the shared lifecycle.

### RDMA framing

RDMA dispatch workers decode complete, concatenated frames outside the poll
loop using the same `frame` module. The whole SEND consumes one receive credit.
Large payloads use [physical-QP transfer controls](ruapc-wire/README.md#rdma-remote-bodies),
with per-connection [storage and transfer budgets](docs/rdma-capacity.md#large-payload-admission-and-cleanup).
The core checks connection identity, negotiated limits and transfer state.
Only the RDMA crate can certify local DMA completion.

## Remote memory

[`ruapc-memory`](ruapc-memory/README.md) concatenates logical buffer lengths,
validates copy batches and splits operations at buffer boundaries. It also
owns synchronous CPU gather/scatter and immutable source views. The core
converts memory errors, binds transfers to requests and executes I/O.
`ruapc-rdma` independently validates owned destination plans before posting.

The following modules are under `ruapc/src/remote_memory/` unless prefixed
with `rdma/`.

| Component | Role |
|---|---|
| `context.rs` | Public transfer APIs |
| `transfer.rs` | Transfer validation, convenience allocation and transport dispatch |
| `rpc_transfer.rs` | Reverse-RPC protocol and handlers (inline reads, RDMA `read_into_target` and source validation) |
| `data.rs` | Stream data frames: pending-request routing, destination checks, frame pushes and acknowledgements |
| `write_target.rs` | Exclusive destination checkout for CPU copies or owned RDMA READ plans, their recovery, and final sealing |
| `write_target/managed.rs` | Granting and recovering SDK destinations through the daemon |
| `read_source.rs` | Mailbox and source operations driven by the original borrowing future |
| `reply.rs` | Write receipts and shared reply types with local destination availability |
| `rdma/rdma_socket/transport.rs` | QP lifetime, large-transfer holds and final READ settlement |
| `rdma/rdma_socket/read.rs` | Concrete READ planning and execution |
| `rdma/rdma_socket/read/credits.rs` | SQ/NIC admission, closure and completion credits |
| `rdma/rdma_socket/read/pending.rs` | Weak READ tracking, deadline policy and failure notification |

Public `Context` methods bind each transfer to the request's connection,
remote space and checked copy batch. A read owns its local destinations.
A write borrows its local source buffers and checks destination bounds
against the advertised `write_len`. The destination layout stays local.
Reverse RPCs validate the received inputs. Empty batches pass through the
same preparation checks, then skip target checkout and I/O.

The runtime seals the target when the owning call returns or is dropped.
Only the receiving side can recover its buffers. A `WriteReceipt` records a
completed write or an explicit `sent_nothing()`. A `BufferReply<T>` serializes
only `T`. The client adds the availability of owned destinations.

RDMA transfers use READ in both directions. After READ completion,
`remote_read` asks the original borrowing future to validate the source.
For `remote_write`, the client completes its READs before replying to
`read_into_target`. Large serialized messages confirm their owned sources on the physical QP.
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
buffer lengths without memory registration. `Socket` exports read regions
for the selected transport. The unsafe registrar contract is
documented in [registration and byte access](docs/safe-boundaries.md#registration-and-byte-access).

## Generated services and examples

`ruapc-macro` separates attribute parsing, a validated service/method model and
token generation. Unsupported signatures produce diagnostics at their source
spans; conditional compilation carries through generated declarations and
registrations. Buffer-returning contracts follow types, including aliases.

<a id="validation"></a>

See the [demo guide](ruapc-demo/README.md) for CLI usage and workload
verification, and [benchmarks](docs/benchmark.md) for performance comparisons.
