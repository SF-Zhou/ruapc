# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/), and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed

- **Breaking** Upgrade RDMA servers and initiators, including `ruapcd`,
  together for bootstrap v12. Add `managed: false` to direct clients'
  `PrepareConnectionRequest` literals.
- **Breaking** RPC request IDs now start at zero. Requests and responses
  must explicitly include `msgid`, even when it is zero. Upgrade the Linux SDK
  and `ruapcd` together to `RUAIPC22`. Older SDKs reject
  [ID blocks](docs/rdma-manager.md#request-identity) starting at zero.
- **Breaking** All [reverse requests on managed sessions](docs/rdma-manager.md#reverse-calls)
  carry a parent request ID. Replace reads of `MsgMeta.parent_msgid` with
  `MsgMeta::parent_msgid()`, which returns `Option<u64>`. `Some(0)` identifies
  request zero. The daemon removes the reserved `ruapc-parent` metadata
  entry before forwarding the callback to the SDK.

## [0.2.0-alpha.13] - 2026-12-31

Upgrade RDMA servers and initiators together for bootstrap v11 (previously
v9). The Linux SDK and `ruapcd` must both use `RUAIPC21` (previously
`RUAIPC19`). Before restarting, migrate [durations and sizes](docs/configuration.md)
in configuration files and scripts. Move RDMA traffic class selection to
the initiating application, including for managed clients.

### Added

- Set [`rdma.remote_memory.max_inflight_peer_reads`](docs/rdma-capacity.md#nic-limits)
  on the client or `ruapcd` to limit concurrent peer reads per NIC and
  charge only requested bytes. The default of zero skips the extra RPC.
- Limit concurrent RDMA `remote_write` calls on each source NIC with
  [`rdma.remote_memory.max_inflight_remote_writes`](docs/rdma-capacity.md#nic-limits)
  (default 32). Device reports include the limit and current usage.
- [RDMA READ wait metrics](docs/metrics.md#rdma-read-waits) now distinguish
  source permit waits, SEND bandwidth waits and read-credit RPC latency.
- Select [RDMA QoS](docs/rdma-connection.md#request-level-rdma-qos) with
  `SocketPoolConfig::default_rdma_qos`, `Client::rdma_qos` or
  `client.with_rdma_qos(qos)` for a request. Both direct clients and SDKs
  using `ruapcd` select the InfiniBand service level and RoCE traffic class.
  Path reports show the pair requested for each session.
- [Drain idle QoS sessions](docs/rdma-connection.md#idle-session-retirement)
  after `rdma.peers.qos_idle_timeout` (default one hour). At the
  endpoint's connection limit, a new pair can reclaim a slot from the least
  recently used idle session even with the timeout disabled.
- [RPC middleware](docs/middleware.md) for generated services, typed clients
  and dynamic JSON calls. Use `Router::new` to share a chain across all
  generated RPCs, including built-ins. Compose layers with `Middleware::then`
  and use `with_middleware` for nested groups, individual service exports or
  clients. Import `OutcomeExt` to inspect `result.status()` after the next
  layer returns.
- [Request metadata and typed extensions](docs/middleware.md#metadata-and-extensions).
  Use `client.with_metadata(fields)` or client middleware to attach bounded
  binary fields to one RPC. `Propagate` checks keys at construction and
  forwards selected fields on nested calls. Local extensions let server
  middleware share values with a handler.
- Metadata keys accept the lowercase HTTP token character set.
  [Unary HTTP](docs/builtin-services.md#unary-http-request-metadata)
  imports only the headers in `SocketPoolConfig::http_metadata_headers`.
  The default selects `Authorization`. An empty list disables imports.
- `ErrorKind::Unauthenticated` and `ErrorKind::PermissionDenied` for
  authentication and authorization failures.
- [CLI request metadata](docs/cli.md#request-metadata) for discovery, `call`
  and `bench`. Repeat `--metadata KEY=VALUE` or supply `--metadata-file PATH`.
- An optional [Echo middleware benchmark](docs/benchmark.md#echo-middleware)
  in `ruapc-demo` for client layers, metadata and extensions.
- The [two-host RDMA recovery test](ruapc-demo/README.md#two-host-rdma-recovery)
  checks per-call metadata and receive ring reclamation. The optional
  `capacity` fault exercises refill under CQ pressure with direct RDMA
  and `ruapcd`. Add [`--source-credits`](ruapc-demo/README.md#source-credit-recovery)
  to verify that both peers can reuse source slots after recovery and
  release them when traffic stops.
- A [two-NIC RDMA cold-start test](ruapc-demo/README.md#cold-start-with-one-failing-server-nic)
  verifies that clients can establish a session and keep serving calls when
  one advertised server NIC fails every transition to RTR. An optional
  blocking fault measures the effect on a second cold client.

### Changed

- **Breaking** Pool settings, `ruapcd`, the CLI and demo tools
  require [explicit time and size units](docs/configuration.md). For example,
  replace `"read_timeout_ms": 10000` with `"read_timeout": "10s"`,
  `--pool-mem-mb 1024` with `--pool-mem 1GiB` and `--timeout-ms 500` with
  `--timeout 500ms`. Rust duration and size fields keep their names and
  types. Use `ruapc::units` for checked conversion.
- **Breaking** Update exhaustive `RdmaRemoteMemoryConfig` literals with
  `max_inflight_remote_writes` and `max_inflight_peer_reads`. `RdmaDeviceLoad`
  adds `remote_write_limit`, `remote_writes_in_use`, `peer_read_limit` and
  `peer_reads_in_use`.
- **Breaking** Both RDMA peers must support source read credits. Prepare
  requests now carry `service_level`. Include this field in exhaustive
  `QpConnectionConfig` literals.
- **Breaking** Move `rdma.connection.traffic_class` to the SDK's top-level
  `default_rdma_qos` object. Set the new InfiniBand `service_level` there
  as well. Both default to zero. Remove `traffic_class` from daemon settings
  and [CLI](docs/cli.md) `--rdma-config` files. The CLI accepts
  `--traffic-class` and `--service-level`.
- **Breaking** In `RdmaConnectionTuningConfig` literals remove
  `traffic_class` and add `setup_threads_per_device` (default 2). Add
  `default_rdma_qos` and `http_metadata_headers` to `SocketPoolConfig`,
  `qos_idle_timeout_ms` to `RdmaPeerPoolConfig` and `qos` to `RdmaPathEntry`.
  `preconnect_max_per_peer` is shared across the endpoint's QoS pairs.
- RDMA connection setup now uses [dedicated threads per local NIC](docs/rdma-connection.md#establishment-and-activation).
  Each device starts two threads on first use. Configure the count with
  `rdma.connection.setup_threads_per_device`. A blocked QP transition no
  longer occupies a Tokio worker. Outbound setup can switch local devices
  when a provider call stalls and another eligible device has a free worker.
- [Single-slot RDMA opens](docs/rdma-connection.md#acquisition-repair-and-backoff)
  can try a second remote NIC after 250 ms. The first verified connection
  serves the request while the pool cleans up the other attempt.
- **Breaking** Add `metadata`, `service_level` and `traffic_class` to
  `ruapc_wire::ipc::Submission` literals. Use `AppMetadata::new()` for a
  call without metadata. The fixed `Descriptor::Submit` header stores the traffic
  class in the high byte of the template field. Template indices must fit
  in 0–255. Shared requests reserve header space based on the size of the
  encoded metadata map.
- The wire codec reuses the encoded application fields across ordinary
  requests, attempts and daemon forwarding. It rejects trailing bytes
  inside a message's declared metadata section.
- **Breaking** Handle `Unauthenticated` and `PermissionDenied` in exhaustive
  matches on `ErrorKind`.
- **Breaking** `Client` and `ClientWithBuffers` now have a defaulted middleware
  type. Add `middleware: ()` and `rdma_qos: None` to exhaustive `Client`
  literals or use `..Client::default()`.
- **Breaking** Dynamic JSON requests must implement `Sync`. Replace `JsonReply::is_ok`
  field access with `reply.is_ok()` or match `reply.status` to distinguish
  application and remote framework errors.
- **Breaking** `ruapc_export` accepts `&mut Router<M>`, `&mut Routes` or an
  owned `Routes`. When reusing a mutable router reference, pass `&mut *router`
  to reborrow it. `Router::default()` keeps the empty root chain.

## [0.2.0-alpha.12] - 2026-12-29

Upgrade the RDMA server and all initiators, including `ruapcd`, together
for bootstrap v9 (previously v6). The Linux SDK and `ruapcd` must both use
local protocol `RUAIPC19`. Review access to RPC schemas and daemon diagnostics
before deploying. Both are now available to connected peers by default.

### Added

- The [`ruapc` CLI](docs/cli.md) discovers services over TCP, WebSocket,
  HTTP/2 and RDMA. Use `ruapc URL` to inspect a server or method. Add
  `--schema` to print the full schema or `--example` to generate a request.
  Append `call` or `bench` to a method URL to invoke it once or measure
  throughput and latency. Add `--progress` to `bench` for per-second QPS,
  latency percentiles and failures on stderr. RDMA defaults to direct
  connections with optional `--rdma-config PATH`. Use `--ruapcd PATH`
  for managed RDMA.
- `ruapc::fetch_openapi` retrieves a peer's OpenAPI document over RPC,
  including TCP-only connections.
- `ruapc::call_json` calls methods by name over TCP, WebSocket, HTTP/2,
  direct RDMA or `ruapcd`. Pass a borrowed `Serialize + JsonSchema` value
  such as `&serde_json::json!({"id": 42})`. A `String` sends a JSON string.
  Check `JsonReply::is_ok` for success and read `body` for the original JSON
  result envelope, including any remote error. Use `ruapc::JsonMethod` to
  validate and store a name once for repeated calls.
- `Router::is_valid_method_name` checks wire names without registering a method.
- The [demo client](ruapc-demo/README.md#load-testing) accepts a list of
  echo sizes such as `--payload-size 16,64,1024` and a retry limit with
  `--max-retries N`. The [two-host recovery test](ruapc-demo/README.md#two-host-rdma-recovery)
  checks direct and managed RDMA under mixed workloads and can measure
  the impact of path loss on a second peer.

### Changed

- The `ruapc` and `ruapc-demo` packages now enable
  [`jemalloc`](docs/benchmark.md#allocator) by default for `ruapc`, `ruapcd`,
  `client` and `server`. Library builds also compile jemalloc but leave the
  application's global allocator unchanged.
- **Breaking** Replace `ruapcctl` with `ruapc admin` in Linux diagnostic
  scripts. Run `ruapc admin health --ruapcd /run/ruapc/manager.sock`
  on the daemon's control socket. Remove `--admin-sock` from `ruapcd`.
  In the demo client, replace `--rdma-manager-sock` with `--ruapcd`.
  All processes with socket access and connected RDMA peers can read
  [diagnostics](docs/rdma-manager.md#read-only-diagnostics) for all clients.
  Use `ruapcd` only in trusted environments.
- **Breaking** Every default router now registers
  [`SchemaService/openapi`](docs/builtin-services.md#schema-discovery).
  Rename any application method using that wire name before upgrading.
  RPC peers can read the full document, including client callback schemas,
  even when HTTP is disabled.
- **Breaking** `Payload` now has private storage. Replace enum variants with
  `Payload::empty()`, `From` or `Payload::from_segments`. Replace `as_slice()`
  and slice dereferences with `contiguous()` for an optional slice or
  `segments()` for all parts in order. `into_bytes()` joins segmented data
  and retains a contiguous pool buffer until the last view drops.
- **Breaking** `ruapc_wire::frame::encode_with_reservation` now accepts
  `impl EncodePayload` and returns `BytesMut`. Pass a shared reference to a
  serializable value or use `EncodedPayload` for pre-encoded bytes. Call
  `.freeze()` for `Bytes`. The simpler `frame::encode` still returns `Bytes`.
- **Breaking** In [`ruapc_wire::ipc`](ruapc-wire/README.md#local-manager-ipc),
  initialize `Memory::body` to an empty vector for inline payloads. Replace
  the `offset` field of `Descriptor::RxReply` with `slot` and handle
  `Descriptor::RxGroup` for replies spanning multiple blocks.
- **Breaking** Handle `ErrorKind::RdmaSessionGone` in exhaustive matches,
  including builds without the `rdma` feature.
- Raise the per-call [attachment limits](docs/remote-memory.md#spaces-and-copy-operations)
  from 64 to 1024 buffers for each of the read and write spaces.
- **Breaking** On 64-bit hosts, direct and managed RDMA support encoded
  requests, replies and callbacks up to 4 GiB inclusive. Replace
  `rdma.connection.max_large_msg_size` with `max_body_bytes`, which counts
  only encoded payload bytes. Both this field and `max_inflight_large_bytes`
  use `u64`. The inline frame limit is now `MAX_INLINE_FRAME_SIZE`. Review
  the [RDMA limits](docs/rdma-connection.md#parameter-negotiation-and-validation)
  and size the registered pool for the intended concurrency.
- Large requests, responses and callbacks use the path-bound RPCs
  `RdmaDelivery/deliver` and `RdmaDelivery/validate`. The delivery receipt
  settles the transfer independently of the business response. Refusal before
  READ fails the call and leaves the QP usable. Linux SDKs and daemons can
  exchange registered block vectors through local descriptors for large bodies
  within their shared-memory quotas.
- Built-in transports stream MessagePack maps and sequences with unknown
  lengths into the send buffers, including structs that use `#[serde(flatten)]`.
- RDMA receives reuse their slot under pool pressure. The poller can lend
  up to one ring of registered buffers to dispatch without growing the pool.
  Requests and ordinary replies rank paths from the same load signals.
  Replies can reuse a [ready ingress QP](docs/rdma-connection.md#routing-within-a-session).
- Prefer the same idle dispatch worker across a session's QPs for single
  receive buffers. Check the queue in short bursts while spinning.
- Recheck an empty shared-memory ring in short bursts during active polling
  between the SDK and `ruapcd`.

### Fixed

- Return `HandlerPanic` even if dropping the handler's panic payload
  triggers a second panic.
- Project inline unit and nullable types into OpenAPI 3.0 so `()` requests
  describe JSON `null` and `Option<T>` schemas can be converted at startup.
- Enforce the negotiated RDMA SEND size and the 1024 read-attachment limit
  at receive time. A large response waiting for READ capacity observes the
  caller's deadline, and cold destination registration runs on a blocking worker.
- Fail a queued large request promptly when its QP is lost before posting.
  Exhausted RDMA send byte credits and exhausted managed callback reply
  tickets report `Overloaded`.
- Recover RDMA coverage without keeping extra QPs after a NIC returns.
  A capacity failure on one route no longer blocks other feasible replacements.
- Retire a lost RDMA session when the acceptor explicitly rejects its token.
- Check path membership over the bootstrap transport for stalled outbound
  paths, missing replies and missing body delivery receipts. Confirmed
  remote loss can trigger repair before hardware retries expire.

## [0.2.0-alpha.11] - 2026-12-25

Calls with write attachments require both peers to upgrade together.
For RDMA, upgrade the server and all initiators, including `ruapcd`, together
as bootstrap moves from v5 to v6. The Linux SDK and `ruapcd` must both use
local protocol `RUAIPC16`.

### Added
- With the default `metrics` feature, `ruapcd` and the demo `client` and `server`
  [export metrics to a collector](docs/metrics.md#collector-export) every second
  when both `METRICS_COLLECTOR_URL` and `METRICS_COLLECTOR_TOKEN` are set.
  The exporter's TLS dependency requires a C compiler even without a
  collector. Set `default-features = false` on `ruapc` to omit metrics.
- The RDMA client starts [parallel handshakes](docs/rdma-connection.md#establishment-and-activation)
  and serves requests on the first verified QP. Placement and migration
  spread connections across local NICs while preserving remote coverage.

### Changed
- **Breaking** Invalid [service names](docs/builtin-services.md#discovery-and-dispatch)
  now cause a compile error in `#[service]` or a panic in `Router::add_method`.
  Use only ASCII letters, digits and `-._~`. Empty names, `.` and `..` are invalid.
  Override an incompatible trait name with `#[ruapc::service(name = "Echo")]`
  on both peers. Method naming rules are unchanged.
- **Breaking** `Context::remote_write` and `remote_write_all` now borrow
  `&[Buffer]` and return `Result<WriteReceipt>`. Pass `&buffers` and keep
  them on both success and failure. Remove calls to `WriteReceipt::source_buffers`
  and `take_sources`. Handle `ruapc::Error` directly on write failure.
  `remote_read` still returns `RemoteIoError` on failure.
  [Stream writes](docs/remote-memory.md#stream-transports-data-frames) copy
  bytes into each queued frame. RDMA still reads registered buffers directly.
- **Breaking** `MsgMeta::write_len` replaces `write_regions`. Destination
  boundaries, addresses and keys stay local. Replace
  `ctx.remote_write_space()?.total_len()` with `ctx.remote_write_len()?`.
  If the [write space](docs/remote-memory.md#spaces-and-copy-operations) is
  empty, `remote_write_len()` returns `MissingBufferInfo`. Use
  `ctx.sent_nothing()` to skip a write.
- **Breaking** `Context::msg_meta()` replaces the public field and returns
  `&MsgMeta`. Read the request ID with `ctx.msg_meta().msgid`.
- **Breaking** `ruapc` and `ruapc-wire` no longer expose `MsgFlags` or
  `MsgMeta::flags`. Use `MsgMeta::request(...).with_timeout_ms(ms)`,
  `MsgMeta::response` or `request.response_to(kind)`. A zero budget expires
  on arrival. In [`ruapc-wire`](ruapc-wire/README.md#metadata-and-payloads),
  `EncodePayload::encode_payload` and `deserialize_payload` now take
  `PayloadFormat`. The flags byte keeps its wire encoding.
- **Breaking** IPC reply descriptors replace `flags` with `header: ReplyHeader`.
  A successful [callback READ](docs/rdma-manager.md#reverse-calls) requires
  an empty inline application reply marked as MessagePack.
  Borrowed writes from callbacks use nested RPCs.
- **Breaking** In `rdma.peers`, rename `min_connections_per_remote_nic` to
  `connections_per_remote_nic`. The default is one connection per compatible
  remote NIC. Set it to zero to use only the `connections_per_peer` minimum.
  [`preconnect_max_per_peer`](docs/rdma-connection.md#connection-targets)
  now defaults to `u32::MAX`. `RdmaPathEntry::slot` gives the zero-based
  outbound slot on the remote NIC and is `None` for inbound paths.
- **Breaking** Add `buffer_pool_thp: false` and, on Linux,
  `buffer_pool_preallocate: false` to exhaustive `SocketPoolConfig` literals
  or use `..Default::default()`. On 64-bit Linux, `buffer_pool_thp` requests
  transparent huge pages for [ordinary pools](ruapc-bufpool/README.md#allocation)
  and [shared mappings](docs/rdma-manager.md#transparent-huge-pages).
- **Breaking** Each Linux SDK state allocates and populates its own
  [application pool](docs/rdma-manager.md#application-memory). Review
  [SDK container permissions](docs/rdma-manager.md#containers-and-process-lifetime). Set
  `buffer_pool_memory` on the client. To register the full pool at startup,
  enable `buffer_pool_preallocate` and use a positive multiple of 1 MiB.
  The daemon no longer caps aggregate application memory. Size its locked
  memory allowance for all clients and devices. Disconnects release unused
  arenas while preserving outstanding DMA holds.
- **Breaking** In `ruapc-bufpool`, `ArenaServer::new` takes only registrars.
  Replace `with_budget` with `with_usage` to share an `ArenaUsage` counter.
- **Breaking** In `ruapc-rdma-policy`, move `local_index` from `Candidate`
  to `Path`. Replace `new_nics` with `session_local_count` and
  `session_remote_count`, counting active and reserved paths. Replace
  `retain_preferred_paths` with `retain_preferred_paths_per_remote`.

### Fixed
- `ruapcd` now returns the temporary buffer used to warm the
  [RX pool](docs/rdma-manager.md#response-delivery) before checking it
  for idle reclamation.
- Fixed a Linux crash in `ruapc-bufpool` where cleanup after a failed
  [shared mapping](ruapc-bufpool/README.md#shared-mappings-and-grants)
  could unmap memory another thread had already reused.
- The Linux SDK now stops waiting for IPC queue space when a
  [callback response](docs/rdma-manager.md#reverse-calls) reaches its deadline.

## [0.2.0-alpha.10] - 2026-12-21

Upgrade both ends of WebSocket and RDMA connections together. Older WebSocket
receivers reject batches, and RDMA bootstrap moves from v4 to v5. For managed
RDMA, deploy matching versions of the Linux SDK, `ruapcd` and the server.

If you collect RuaPC metrics, upgrade your recorder to support `metrics` 0.25.
For Prometheus, use [`metrics-exporter-prometheus` 0.19](docs/metrics.md#prometheus).

### Security
- **Breaking** `ruapc-rdma` now limits one-sided remote access to RDMA READ
  in `ActiveDevice::register` and `QueuePair::connect`. Explicit access flags
  passed to `MemoryRegion::register` and `QueuePair::modify` are unaffected.
  RuaPC's `remote_write` already uses a
  [client-side READ](docs/safe-boundaries.md#remote_write-and-transport-payloads).

### Added
- The [Linux client manager](docs/rdma-manager.md) lets mutually trusted
  applications share RDMA sessions and registered memory through `ruapcd`.
  Set `SocketPoolConfig::rdma_manager_sock` to opt in. The SDK and the
  [read-only diagnostics client](docs/rdma-manager.md#read-only-diagnostics)
  `ruapcctl` work without libibverbs. The daemon and server need `rdma`.
  Use `ruapcctl connections` to see current and cumulative QP stalls in
  the `STALLED` and `STALLS` columns.
- The SDK and daemon check local protocol `RUAIPC12` during setup. Losing an
  established manager stream or missing the [watchdog](docs/rdma-manager.md#worker-watchdog)
  heartbeat for the full timeout (default 30 seconds) makes a process with
  live managed state exit with code 70. Stop clients before the daemon.
  Remote connection failures still return RPC errors.
- The daemon leases request IDs per lane, batches small calls and returns
  replies to their original lanes. The SDK activates up to 16 lanes on
  demand. Their ring pairs occupy less than 4 MiB per SDK state.
  Shared buffers support direct SEND and READ. A separate RX pool allocates
  replies by actual size. Idle pools can release registrations while the
  SDK stays connected.
- The manager [limits SDK connections and handshakes](docs/rdma-manager.md#sdk-connection-limits),
  schedules processes with equal weights and reserves capacity for nested
  calls and less busy clients. It charges bulk work by estimated bytes and
  adapts admission windows per device and direction. It can separate small
  RPCs, reads and writes within a NIC pair and registration domain.
  Managed callbacks inherit the original deadline. Aborting a lane
  releases completion slots. Temporary socket resource failures during
  setup leave established clients connected.
- [Manager and device metrics](docs/metrics.md#linux-rdma-manager) expose
  READ pressure. The [demo benchmark](ruapc-demo/README.md#comparing-direct-and-managed-rdma)
  accepts `--offered-rps` to measure scheduled arrivals, skipped requests
  and dispatch delay. In `manifest.json`, per-binary `features` from
  `--build-features` replace the fixed `profile` string.
- [Two-host measurements](docs/benchmark-results.md) cover verified echo,
  remote reads and writes over TCP, WebSocket, HTTP/2, direct RDMA and
  managed RDMA.
- [`ruapc-rdma-policy`](ruapc-rdma-policy/README.md) evaluates RDMA path selection,
  per-NIC coverage and rebalancing without the RPC runtime or libibverbs.
  Applications can keep using `ruapc::rdma::RdmaSubnetPolicy`.
- `ruapc_rdma::QueuePair::send_with_status` reports whether a SEND
  requested a completion. `send_with_signal_if` lets the sender force a
  completion in posting order. Use the CQ to confirm completion.

### Changed
- **Breaking** `MsgMeta::method` now uses `MethodName` so generated calls and
  decoded requests can reuse registered names. Convert strings with `.into()`.
  Set the new `parent_msgid: Option<NonZeroU64>` to `None` for top-level calls
  and responses. The encoder omits absent parents and the decoder rejects
  an explicit zero. Remove the second explicit type argument from
  `MsgMeta::serialize_to` and let the compiler infer the payload type.
- **Breaking** Update Rust config literals for the Linux `SocketPoolConfig`
  fields prefixed with `rdma_manager_`, `RdmaPollingConfig::numa_affinity`
  and `RdmaProbeConfig::stall_timeout_ms`, or use `..Default::default()`.
  Exhaustive matches must handle `StripePhase::Prepared`, the new
  `RdmaPathEntry` fields (`session_id`, `suspect`, `stalled`, `stall_count`)
  and the READ usage and limit fields on `RdmaDeviceLoad`.
- TCP, WebSocket and HTTP/2 wake all callers waiting for the same
  [endpoint](docs/endpoints.md#acquisition-and-retries) after connection
  setup. Disconnected single-address entries are removed from the cache.
- A stream with 1024 blocked replies rejects new generated calls. Up to 1024
  additional handlers already running can wait before replies are replaced
  with `Overloaded`. Acknowledgements and errors have a separate limit.
- Stream replies reuse their queue slot on encoding failure. Small messages
  start with a smaller buffer, and servers with no handler limit skip the
  shared admission counter while keeping per-method metrics.
- TCP, WebSocket and HTTP/2 [bound queued message bytes and deferred replies](DESIGN.md#message-ownership-and-framing).
  A large request or response can return `Overloaded` when its connection's
  budget runs out. The server may already have executed the method when
  its response encounters this limit. Do not automatically retry an
  ambiguous request.
- [Stream connection setup](docs/endpoints.md) shares failures among concurrent
  callers. Typed `POST /_rpc` requires HTTP/2. Unary JSON calls still support
  HTTP/1.1. Shared listeners enforce the same WebSocket request line as
  dedicated listeners.
- **Breaking** WebSocket can now carry a [batch of message frames](DESIGN.md#message-ownership-and-framing)
  in one binary message. HTTP/2 also groups queued messages into
  body chunks without changing its wire format.
- Core tests, README doctests and [RPC benchmarks](docs/benchmark.md#rpc-harnesses)
  now follow the selected transport features. Add `--features rdma` to
  include direct RDMA. Use `SocketPoolConfig::stream_only()` for stream
  transports even when another dependency enables RDMA.
- **Breaking** Recorders using `metrics` 0.24 cannot receive events emitted
  through 0.25. Metric names and labels are unchanged.
- Cargo benchmarks now use `tikv-jemallocator` 0.8. Keep the
  [allocator version](docs/benchmark.md#process-allocator) fixed when
  comparing results. The demo still uses the system allocator.
- **Breaking** The implicit `ruapc-rdma` feature on `ruapc` has been removed.
  Enable `rdma` for the direct transport or depend on the `ruapc-rdma` crate
  directly for low-level verbs access.
- **Breaking** RDMA bootstrap v5 groups multiple QPs into a logical session.
  Business RPCs bind to the session and path control RPCs bind to one QP.
  A per-endpoint controller owns connection attempts and repairs independently
  of waiting callers. Migration verifies the replacement QP before switching
  and bounds both ends' drain time. [Path reports](docs/rdma-connection.md#path-policy-and-maintenance)
  include phase, session ID and suspect status.
- On hard QP failure, RDMA sessions can [move unposted requests](docs/rdma-connection.md#unposted-requests-on-a-failed-qp)
  to a surviving member with their original message IDs and deadlines.
  Queued inline replies can move when a sibling has capacity.
- RDMA sessions [avoid stalled QPs](docs/rdma-connection.md#fast-stall-detection)
  while retaining accepted work on the original path. Existing configuration
  files default to a 3 ms stall threshold even with periodic probes disabled.
  Set both `rdma.probe.stall_timeout_ms` and `rdma.probe.interval_ms` to zero
  to disable both checks.
- RDMA receive batches prefer idle dispatch workers. Short bandwidth waits
  can yield until the grant is due to reduce timer jitter. On Linux, CQ
  pollers prefer CPUs local to the NIC when the allowed CPU set has room.
- Share [READ credits](docs/rdma-capacity.md#nic-limits) on each registered
  RDMA device. Report credit use and payload rate limits, update existing
  QPs on link speed changes and charge sub-nanosecond transfers. Defaults
  remain 32 outstanding READ WRs per NIC and 95% of link speed per port.
- Attachment reads reuse descriptors on the same remote registration domain
  and admitted port. Path selection, fresh keys, bandwidth admission and DMA
  completion share the [READ budget](docs/rdma-capacity.md#read-admission-and-failure).

### Fixed
- Prevent both RDMA peers from exhausting their standalone ACK credits
  while waiting for data acknowledgements on small receive queues.
- Unary HTTP returns 500 immediately if a reply cannot be encoded as JSON.
  Stream readers skip new requests after closure, including buffered input.
  Generated handlers release decoded requests before waiting to send.
- Ending either side of an HTTP/2 RPC stream wakes the other side and fails
  pending calls. Cancelling a connection attempt stops its HTTP/2 driver.
- Generated handlers skip requests that expire during scheduling or decoding.
  Stream response queue waits respect the request deadline.

## [0.2.0-alpha.9] - 2026-12-10

### Security
- Remote-memory reverse RPCs and stream data frames reach a request's
  attachments only on its connection. Network responses, including the
  acknowledgement behind a stream `WriteReceipt`, must match both connection
  and message ID. A response arriving elsewhere leaves the waiter pending.
  See [route binding](docs/safe-boundaries.md#routes-belong-to-the-requests-connection).
- `MemoryService/read_inline` checks source bounds and operation limits
  before queueing work to the borrowing request future. Each piece holds
  at most 1 MiB of raw bytes and each poll serves at most 32 pieces.
- Cancelling the owning call seals its write target even if a partial frame
  already holds a reference. Outstanding RDMA READs retain their buffers
  through settlement.

### Added
- Unary JSON POST requests accept an optional `X-RuaPC-Timeout-Ms` header.
  See [unary HTTP response timeout](docs/builtin-services.md#unary-http-response-timeout).
- `ruapc_wire::frame` data frames: `DataHead`, `DataPlacement`, `DataRange`, `Frame`,
  `Parsed`, `parse_frame`, `FrameDecoder::decode_frame`,
  `FrameDecoder::has_partial`, `encode_data_head`, `DATA_MAGIC_NUM`,
  `MAX_DATA_LEN`, `MAX_DATA_RANGES`, `MAX_DATA_HEAD_LEN` and `EAGER_RESERVE`. `parse_frame`
  reports how many bytes an incomplete frame still needs and reserves room for
  them within the `EAGER_RESERVE` bound.
- `ruapc_memory`: `RangeCursor` and `CopyBatch::destination_cursor` for
  traversing ordered spans, `BufferSet::slices_mut` and `write_at` for
  contiguous destination ranges, `CopyBatch::split` for bounded pieces,
  `ReadSource::for_each_slice` and `SpaceLayout::check_range`.
- `ruapc_rdma::QueuePair::post_reads` posts up to 16 READ requests as one
  linked WR chain and reports how many the provider accepted;
  `QueuePair::recv_many` posts up to 32 receives per call. `MAX_READ_CHAIN` and
  `MAX_RECV_CHAIN` expose those limits.
- `RdmaPathReport::pending_fill_peers` lists peers whose last reconciliation
  pass ended below the stripe-count or per-remote-NIC coverage target, and
  `recovering_peers` lists peers recovering from health-detected failures,
  including peers with no remaining connections.

### Changed
- **BREAKING** Recorder keys use the `ruapc.*` dotted namespace. Client and
  server completion counters and duration histograms share method, transport and
  status labels for throughput and failure analysis. The default `metrics`
  feature enables instrumentation and the recorder facade. See [RPC metrics](docs/metrics.md).
- **BREAKING** `ruapc_wire::frame::DataRange` is the pair `(u64, u64)`.
  An addressed frame can pass its ranges directly to `RangeCursor::new`, which
  takes ownership of their vector. Use `RangeCursor::from_slice` to build an
  owned cursor from borrowed ranges.
- **BREAKING** TCP, WebSocket and HTTP/2 carry remote-memory bytes in
  `RUAD` [data frames](docs/remote-memory.md#stream-transports-data-frames)
  of at most 1 MiB, removing the previous 64 MiB per-batch limit.
  `remote_write` sends explicit ranges and requests an acknowledgement on
  the last frame. The client's receive loop applies them directly, removing
  `MemoryService/write_inline`. `MemoryService/read_inline` takes ordered
  source ranges and returns `()` after the packed frames. The reader keeps
  its destination plan locally and requires complete delivery.
- Stream writes share source buffers on TCP and HTTP/2 when the source fits
  the carrier's segment limit. Highly fragmented writes and WebSocket writes
  gather into contiguous storage. Each shared source returns to its pool
  after its final reference is dropped if the transfer fails.
- **BREAKING** `Waiter::post` takes the response's connection ID. Pass
  `None` for locally generated unary HTTP responses.
- **BREAKING** (API): `tcp::TcpSocket::new`, `ws::WebSocket::new` and
  `http::ChannelBody::new` are crate-private: their send queues now carry
  crate-private multi-segment frame entries instead of `Bytes`.
- Stream receivers reserve buffer space for an incomplete frame once, after
  its header, but at most the larger of `EAGER_RESERVE` (1 MiB) and the bytes
  received so far.
- Each stream connection reserves the wire size of a data frame before
  gathering its bytes. Its fair 8 MiB budget covers frames being prepared,
  queued and written. A producer takes a queue entry only after the payload
  is ready. The reservation returns when the frame's last segment is written
  or the frame is dropped.
- A receive loop that cannot queue the acknowledgement of a data frame hands
  it to a task instead of waiting for its own send queue. A connection keeps
  at most 1024 such tasks and closes when a peer asks for more without
  reading the answers.
- `CopyBatch::split` rejects `max_ops` above `MAX_COPY_OPS`, which would
  otherwise produce pieces that are not valid batches.
- **BREAKING** (API): `RdmaPathReport` is `#[non_exhaustive]`; obtain it from
  `State::rdma_path_report()` instead of constructing it.
- **BREAKING** (wire): RDMA bootstrap protocol version 4 removes
  `RdmaService/commit_connection`. The acceptor's first data-plane receive,
  which only a published connection sends, now retires its accept lease, and
  the initiator abandons setup that used more than half of
  `peers.connect_lease_ms`. Establishing a connection takes one bootstrap round
  trip fewer. The poller sends no idle ACK or keepalive until the
  initiator publishes the connection or the acceptor observes its first
  data-plane receive, so a pre-publication packet cannot retire the lease.
- **BREAKING** (behavior): the first RDMA acquisition for a peer publishes one
  stripe and returns it; the remaining `connections_per_peer` stripes connect
  in the background instead of all being established before the first call. A
  failed background fill stays pending, so health probes, the periodic
  maintenance pass, or a later slow-path acquisition retry it; a pending fill
  does not prevent an idle peer from being evicted.
- RDMA requests select stripes from a lock-free snapshot of the peer's
  active set.
- RDMA READ plans post every run of admitted requests (up to 16) as one
  linked WR chain, the poll thread returns READ permits once per maintenance
  pass, and a drain's replacement receives are posted as linked chains of up
  to 32.
- Large RDMA messages are encoded into appended chunks past the inline limit
  instead of being copied into ever larger buffers; offers carry the payload
  remainder of the first buffer plus one region per chunk, with each
  allocation rounded up to the pool size class. 1 MiB serial echo improves by
  about 20% on mlx5.
- **BREAKING** (wire): `MemoryService/request_is_pending` is renamed to
  `MemoryService/validate_read_source` and returns `()` instead of `bool`. A
  request without a source route now fails with `Timeout` like an
  unresponsive one. Peers must run the same version to complete an RDMA
  `remote_read`.
- Declare Rust 1.100 as the minimum supported version and check the library
  targets at that toolchain in CI.
- Allocate zero-initialized, aligned buffer-pool backing memory through the stable
  `std::alloc::Allocator` API with the process global allocator, replacing raw
  allocator calls and the private anonymous-mapping path.
- The `ruapc` documentation on docs.rs now enables the `rdma` feature, so RDMA
  items appear in the published API reference.
- RDMA dispatch workers keep checking their queue for the new
  `rdma.polling.dispatch_spin_us` (default 50 µs, yielding to the runtime)
  before parking, so the poll thread no longer wakes a sleeping runtime thread
  per received batch. Serial RDMA echo latency on mlx5 drops from about 25 µs
  to about 14 µs, at a few percent of concurrent throughput; zero restores
  immediate parking.
- RDMA wakers write the poll thread's wake pipe only while it sleeps, and
  pending-send, activation and error wakeups maintain only their own
  connection instead of scanning every connection on the CQ.
- **BREAKING** (config): small RDMA SENDs are posted inline
  (`rdma.connection.qp.max_inline_data`, default 256 bytes; zero disables).
- RDMA connections expose `rdma.connection.ack_timeout` and `retry_count`
  (defaults 18 and 6, the previous fixed values).
- RDMA stripe acquisition waits for the short stripe lock instead of queueing
  behind the peer's connect lock, records last use without a mutex, and
  maintenance replenishes peers concurrently.
- Window-blocked RDMA sends aggregate into the head frame's spare capacity and
  refresh their timeout metadata without allocating or shifting the payload.

### Fixed
- TCP and WebSocket connections whose peer sent EOF stayed half open: the
  receive loop evicted the socket, but the independent send loop kept the write
  half and the connection's only send-queue sender alive, so its queue never
  closed and the task never ended. The peer never received a FIN and each
  leaked connection held one descriptor in `CLOSE_WAIT` on servers (and in
  `FIN-WAIT-2` on clients) until the pool stopped. Both loops now race their
  I/O against the connection's teardown signal, so either direction ending
  drops the halves, releases the descriptor and evicts the socket. A
  half-closed peer is therefore treated as gone; requests on such a connection
  already failed with `ConnectionClosed` once its receive side ended, so the
  remaining write direction had no users.
- HTTP/2 RPC streams report a body that ends inside a partially received
  header or data frame instead of treating it as a clean stream end.
- A provider-rejected direct RDMA SEND consumed a non-refundable window credit
  without closing the connection, so repeated failures could stall it forever;
  the connection now fails like the poller's own posts.
- RDMA bandwidth shaping tolerates at least 1 ms of burst. With the default
  zero burst, overlapping transfers turned microseconds of debt into
  full-millisecond Tokio sleeps.
- RDMA connections that fail before any successful completion now blacklist
  their NIC pair for 30 seconds, so reconnection avoids an unreachable pair.

## [0.2.0-alpha.8] - 2026-11-11

### Added
- `with_write_buffer_mut(&mut Buffer)` and `with_write_buffers_mut(&mut [Buffer])`
  on `Client` and `ClientWithBuffers` lend caller-owned write destinations.
  Every call that returns, with any result, has moved the original buffers back
  into their slots, waiting without a time limit for a READ that still owns
  them; the same slots then serve the wrapper's next call. Only a dropped or
  forgotten call can leave empty buffers in the slots. See
  [lending write destinations](docs/remote-memory.md#lend-write-destinations).
- `ruapc_bufpool::Buffer::take` moves a buffer out of a `&mut Buffer`, leaving
  an empty buffer of the same pool.
- `ClientWithBuffers::wait_for_write_buffers(grace)` optionally waits for a
  READ that still owns the attached write destinations when a call ends. If
  they remain unavailable after the grace period, it closes the shared
  connection (and its QP) and waits without a time limit for safe buffer
  recovery, preserving the RPC result. The guarantee requires polling the call
  to completion; see
  [waiting for write destinations](docs/remote-memory.md#wait-for-write-destinations).
- `ruapc-rdma::QueuePair::prepare_recoverable_reads` provides separate
  `ReadStatus` and `ReadRecovery` futures. Early failure notification is
  independent of destination recovery, which waits for CQ-issued completion
  evidence or successful provider QP destruction, including failed transfers.
- `ruapc-memory` provides logical spaces, copy validation and planning,
  synchronous CPU gather/scatter, and immutable read sources without the RPC
  runtime, an async executor or verbs. `CopyBatch` reuses structural validation;
  `BufferSet` caches logical buffer layouts. Memory errors are converted to RPC
  errors by `ruapc`, which retains transfer execution and completion witnesses.
  See the [memory crate guide](ruapc-memory/README.md).
- Standalone memory planning and CPU-copy benchmarks cover fragmented spaces,
  reusable batches, cached layouts and inline-write receiver copies.
- `ruapc-wire` provides message metadata, payload codecs, direct serialization,
  and shared transport framing independently of the RPC runtime and verbs.
  It reports `CodecError`; `ruapc` retains its owned message/payload APIs and
  RPC error types, mapping codec failures to the existing error categories.
  Storage hooks and frame callbacks preserve caller errors through static
  generic dispatch. Frame codecs need no RDMA libraries.
- `ruapc-wire` exposes `MAX_DECODE_DEPTH` (128), the nesting limit shared by
  message metadata and MessagePack payloads.
- `ruapc-schema` provides schema registration and OpenAPI projection independently
  of the RPC runtime. `ruapc::MethodSchema` remains available through a re-export.
- `ruapc` adds `rdma-ibv-query-gid-ex`, which enables RDMA and forwards to
  `ruapc-rdma`'s `ibv-query-gid-ex` backend for libibverbs' extended GID query
  APIs.

### Changed
- **BREAKING**: `ListenMode` is now a composable flag set. Combine `TCP`, `HTTP`
  and `WS` with `|`; `UNIFIED` remains their union. HTTP RPC/documentation routes
  and WebSocket upgrades are enabled independently. Parsing accepts
  case-insensitive combinations; serialization emits the canonical flag names.
  Empty or unknown modes are rejected. See [listener modes](docs/endpoints.md#listener-modes).
- **BREAKING**: `BufferPool::new` and `BufferPoolBuilder::new` now accept an
  ordered `Vec<Arc<dyn MemoryRegistrar>>`. Registration indices are pool-local
  `usize` positions, including `QueuePair::create`'s device index. Stream-only
  pools use `Vec::new()` and need no registration. This replaces the `Device`,
  `Devices`, `DeviceSet`, `EmptyDevices`, `DeviceIndex` and TCP registration
  wrappers, including `ruapc::Devices`. See
  [registration and byte access](docs/safe-boundaries.md#registration-and-byte-access).
- `ClientWithBuffers<'a>` is now invariant in `'a` because it can hold
  `&'a mut [Buffer]`. Code that relied on coercing a wrapper to a shorter
  lifetime no longer compiles.
- **BREAKING**: Write destinations follow one recovery rule on every call. When
  a call ends, with any result, its write target is sealed against reverse
  handlers that still hold it, and the set is returned unless an RDMA READ
  still owns it. A set no longer becomes unavailable because a stale handler
  shares the target, and a READ that failed or was cancelled returns its
  settled destinations to the target. Successful plain `Result<T, E>` calls no
  longer drop the set: like errors, they leave it in the wrapper for
  `take_write_buffers()`, where a later call on the same wrapper reattaches it.
  Every READ into client write destinations uses
  `prepare_recoverable_reads`. `Waiter` responses no longer carry the write
  target.
- **BREAKING**: `with_read_buffer` and `with_read_buffers` on `Client` and
  `ClientWithBuffers` now borrow `&Buffer` / `&[Buffer]` and return the wrapper
  directly. RPC calls check attachment region limits before connection
  acquisition and report `InvalidCopyOp` through the method's existing error result.
  Callers retain ownership of read buffers; `ClientWithBuffers::take_read_buffers`
  is removed. Replacing an attachment consumes the wrapper and replaces the
  borrowed source list.
  The original request future services inline reads and post-READ validation
  while polled, so forgetting that future cannot authorize new source access or a
  new positive validation. See the [source contract](docs/safe-boundaries.md#application-read-source-validation-and-recovery).
- **BREAKING**: `ruapc-memory::ReadSource<'a>` borrows its source buffers.
  `ReadSource::new(&[Buffer])` and `BufferSet::new(Vec<Buffer>)` replace their
  fallible `try_new` constructors; `SpaceLayout::from_buffers` is also infallible.
  Copying, planning, traversal and RPC transfer preparation enforce region
  limits when used, including empty batches. `BufferSetError` and
  `ReadSource::into_buffers` are removed, and `From<&BufferSet>` replaces
  `From<BufferSet>`; callers retain ownership of borrowed sources.
- **BREAKING**: `MsgMeta::read_regions` and `write_regions` now use
  `thin_vec::ThinVec<RemoteBufferInfo>` instead of `Vec`, reducing inline
  metadata size. Use `.into()` or iterator `.collect()` when constructing
  these fields. Named-field MessagePack encoding and defaults are unchanged.
- **BREAKING**: `SentBuffers`, `WithBuffers<T>` and `ResultWithBuffers<T>`
  are replaced by `WriteReceipt`, `BufferReply<T>` and `ResultBufferReply<T>`.
  `Context::remote_write`, `remote_write_all` and `sent_nothing` return receipts;
  use `into_reply` instead of `reply`, and `source_buffers` / `take_sources`
  instead of `buffers` / `take_buffers`. Replies expose `response()` instead
  of `rsp()`. Handlers, `Client` and `ClientWithBuffers` share the declared
  result type through static response dispatch, including aliases and custom
  errors. Only the application response is serialized. See the
  [remote-memory guide](docs/remote-memory.md).
- **BREAKING**: `ClientWithBuffers::take_write_buffers` returns
  `BufferAvailability` instead of `Option<Vec<Buffer>>`.
  `BufferReply::destinations()` reports this state, and `into_parts()` returns
  `(T, BufferAvailability)`. `NotAttached`, `Available(Vec<Buffer>)` and
  `Unavailable` distinguish missing attachments, recoverable sets (including
  explicitly attached empty sets), and unavailable memory. Transfer success
  is separate from local buffer availability.
- **BREAKING**: `RemoteIoError::buffers` and `take_buffers` are renamed to
  `recovered_buffers` and `take_recovered_buffers`; their return types remain
  `Option`.
- **BREAKING**: Empty and all-zero remote-memory transfers now validate the
  connected context, attached spaces, layouts and operation limits before
  skipping checkout and I/O. Use `ctx.sent_nothing().into_reply(value)` for an
  intentional no-transfer reply that does not access remote memory.
- `CopyOp`, `RemoteSpace` and the region/operation limits move to `ruapc-memory`
  and remain re-exported by `ruapc`. `CopyOp::schema_id()` now uses the
  `ruapc_memory` module prefix; its schema name and wire fields are unchanged.
- Remote-memory execution reuses checked batches and cached layouts. Read
  bandwidth charges are resolved once per request and reused across retries;
  RDMA write-target planning and checkout use one mutex guard, preserving
  the complete target when planning fails.
- **BREAKING**: RDMA uses the shared `frame` format and `RdmaService/offer`
  and `RdmaService/finish` RPCs instead of private large-payload control frames.
  Connection bootstrap, payload transfer and health probes share `RdmaService`;
  their wire names include `RdmaService/probe`. Bootstrap protocol version 3
  requires matching peers.
- `ruapc-wire` serialization into `BytesMut` now starts a fresh message while
  retaining capacity, matching the `Buffer` implementation. It no longer appends
  a message after existing contents; transport prefixes belong in a custom
  `SendMsg::prepare` hook. The built-in length backfill hooks also reject empty
  metadata spans.
- Message metadata and MessagePack payloads are decoded
  with the shared `MAX_DECODE_DEPTH` limit (128) instead of relying on codec
  defaults; JSON payloads keep `serde_json`'s matching built-in limit.
- **BREAKING**: WebSocket binary messages carry the shared stream frame
  (`[RUA!][body_len][meta_len][meta][payload]`), one frame per binary message,
  instead of a body-only form. TCP, HTTP/2 and WebSocket now share framing,
  validation and size limits, including the WebSocket frame limit.
- **BREAKING**: `ErrorKind::TcpParseMsgFailed` is renamed to
  `ErrorKind::ParseMsgFailed`; it also reports stream frame failures on
  WebSocket and HTTP/2.
- The moved `MethodSchema` type now has a `JsonSchema::schema_id()` under
  `ruapc_schema`; its schema name is unchanged.
- **BREAKING**: Built-in services use their trait names on the wire:
  `MemoryService/*` and `RdmaService/*` replace
  the `_ruapc.memory/*` and `_ruapc.rdma/*` names. Peers must use matching names.
- **BREAKING**: All registered services share one method directory. Router
  inspection and OpenAPI include built-ins, and unary HTTP dispatches them
  subject to each handler's transport and request-state prerequisites.
  `SchemaRegistry::register` no longer takes a visibility argument.
- Benchmark harnesses install `tikv-jemallocator` as the process global
  allocator, so measurements no longer depend on the host's system allocator.
  The `initialization` harness reports its raw controls as `std alloc` because
  they now use jemalloc as well. See the
  [benchmark guide](docs/benchmark.md#allocator).
- HTTP/2 decodes complete frames directly from incoming byte chunks; only
  frames spanning chunks require an assembly buffer. RapiDoc HTML is cached.
- The project README explains the service and remote-memory design through a
  complete multi-transport example. A standalone `ruapc` crate README provides
  installation and API first use on crates.io.

### Fixed
- Framework-generated errors now carry `MsgFlags::IsFrameworkError`. Clients
  decode these as `ruapc::Error` and convert them through the declared error
  type's `From<ruapc::Error>` implementation, while handler-returned errors keep
  their application type. This fixes decoding of overload, panic and request
  errors for services with custom errors; both peers must support the flag.
- Cyclic development dependencies from `ruapc` to itself and `ruapc-macro` to
  `ruapc` remain path-only, so publishing does not resolve the new core release
  from crates.io before it has been uploaded.

### Removed
- **BREAKING**: `SentBuffers::merge` and `WithBuffers::into_buffers`. Use
  `WriteReceipt::take_sources` to recover sources from each receipt and
  `reply.into_parts().1.into_available()` to extract available
  destinations.
- **BREAKING**: `SocketTrait` and `SocketPoolTrait`. Transport operations use
  concrete types and enum dispatch; execute remote transfers through the
  corresponding `Context` methods.
- **BREAKING**: The public raw-SGE READ API (`ReadSge` and
  `QueuePair::read_sges`). Use owned READ plans through `QueuePair::prepare_reads`
  or `prepare_recoverable_reads` so the runtime retains destination ownership.
- **BREAKING**: `ReflectionService`, its `_ruapc.meta/describe` and
  `_ruapc.meta/openapi` RPCs, reflection data types and the `ruapc_info` binary.
  Query `/openapi.json` through an HTTP or unified listener for service schemas.
- **BREAKING**: The `#[service(internal)]` flag, `Router::add_internal_method`
  and `Router::is_public_method`. Use ordinary service registration and
  `Router::has_method` to test whether a method is registered.

## [0.2.0-alpha.7] - 2026-10-25

### Added
- Both ends of RDMA connections run background probes that verify an ordinary
  RPC round trip and `remote_read` on each connection. `rdma.probe` configures
  the interval, total timeout and consecutive-timeout threshold, defaulting to
  60 seconds, 1 second and 3 timeouts. Failed connections close and the original
  initiator rebuilds them, independently of periodic maintenance.
- RDMA starts background remote-NIC preconnection immediately after initial
  acquisition, independently of the periodic maintenance interval. Coverage
  skips NICs without a compatible local path, isolates failed attempts, and
  can replace redundant stripes when the active-connection limit is reached.
- By default, `ruapc-rdma::Context::query_gid_entry` returns a GID and its
  type from one kernel query on Linux 5.10+, falling back to `ibv_query_gid`
  and the sysfs GID type when driver discovery or the ioctl is unavailable.
- `ruapc-rdma` adds the optional `ibv-query-gid-ex` feature to query GIDs
  through libibverbs' public APIs. Disabled by default, it requires headers
  and a runtime library from rdma-core v32 or later. See
  [GID query backends](ruapc-rdma/README.md#gid-query-backends).
- `ruapc-rdma::QueuePair::read_slot_spills` reports how often a READ had to use
  the fallback map because an older in-flight READ still occupied its
  sequence-indexed slot. The per-QP counter is a diagnostic snapshot, not
  completion evidence.

### Changed
- **BREAKING**: RDMA endpoints now name their bootstrap transport in the
  scheme: `tcp+rdma://`, `ws+rdma://` or `http+rdma://`. Bare `rdma://` is
  rejected. `Endpoint::rdma(bootstrap, addrs)` replaces
  `Endpoint::new(Transport::RDMA, ...)`; `bootstrap_transport()`, `scheme()`
  and `bootstrap_endpoint()` expose the selected transport and canonical
  scheme, while `Transport::scheme()` remains the raw transport name.
  Discovery and prepare/commit/cancel RPCs use the bootstrap transport; the
  data plane remains RDMA. Servers may use any listener mode that serves the
  selected bootstrap transport, including WS and HTTP.
- **BREAKING**: `ruapc-rdma::QueuePair::prepare_reads` no longer takes a
  deadline and returns the runtime-independent `ReadCompletion` instead of a
  Tokio `ReadReceiver`. Its future yields a single `Result`; `try_recv` returns
  `None` while pending. `prepare_reads_with_deadlines`, `expire_reads` and
  `fail_pending_reads` are removed. Applications can use `ReadPosting::handle`
  to observe progress and notify failure; RuaPC owns its deadline and
  connection-failure registry in the core. DMA ownership remains in the verbs
  crate and failure notification never authorizes buffer recovery.
- `ruapc-bufpool` and `ruapc-rdma` no longer depend on Tokio in production.
  Allocation waiters use runtime-independent futures, with channel delivery
  and cancellation cleanup outside the allocator mutex.
- Allocation and READ completion notifications share a safe implementation
  without a channel dependency. Waiting allocations avoid constructing unused
  errors; pools that have never used slabs skip their reclaim scans.
- **BREAKING**: `ruapc-rdma::QueuePair::create` takes one completion queue.
  SEND, RECV and READ work all post to it and every completion returns through
  it. `QueuePair::send_cq`, `recv_cq`, `send_identity` and `recv_identity` are
  replaced by `cq` and `identity`.
- **BREAKING**: `ruapc-rdma::ReadFailure` adds `RequestTimeout` to distinguish
  request expiry from the connection-level READ watchdog. Exhaustive matches
  must handle the new variant.
- **BREAKING**: RDMA over Ethernet requires matching GID types on both ends.
  The best-effort fallback across different GID types has been removed;
  NIC pairs without a common GID type are no longer connection candidates.
- **BREAKING**: `Endpoint` now identifies one server through a nonempty,
  sorted and deduplicated address group and one transport. Constructors accept
  address iterators and return `Result`; `addrs()` replaces `addr()`, and
  `Endpoint` is `Clone` rather than `Copy`. URI and serde strings use
  `scheme://address,address`, including bracketed IPv6 addresses.
- **BREAKING**: Removed `Context::with_endpoints` and client selection across
  servers or transports. TCP, WebSocket, HTTP and RDMA acquire connections for
  one complete address group; address fallback works even with zero request
  retries. Different or overlapping groups keep independent caches and
  acquisition locks. RDMA peer state uses the full declared bootstrap group;
  callers guarantee shared server state and lease records across its addresses.
- **BREAKING**: `RdmaPathEntry.peer` is now `Option<Endpoint>`; outbound path
  reports serialize the complete `<bootstrap>+rdma://address,address` group,
  such as `tcp+rdma://192.0.2.10:8000,192.0.2.11:8000`.
- `Endpoint` serialization and deserialization use the same canonical string
  in JSON and MessagePack. `Transport::RDMA` and the `<bootstrap>+rdma`
  schemes remain available without the RDMA feature for storage and
  interchange; connection acquisition requires the feature and an enabled
  RDMA pool.
- By default, RDMA GID queries use the kernel `QUERY_GID_ENTRY` and
  `QUERY_GID_TABLE` ioctls when available, so a device snapshot collects all
  GIDs with one ioctl instead of one query per index. Driver IDs come from
  RDMA netlink and are bound to the opened uverbs device; kernels or drivers
  without the methods keep using `ibv_query_gid` and the sysfs GID type.
  Native InfiniBand ports no longer need the sysfs `gid_attrs/types` file on
  the legacy path.
- RDMA READ completion bookkeeping uses a per-QP sequence-indexed slot table
  instead of a sharded hash map, and destination validation uses one shared
  scatter-list allocation with packed overlap keys. A sequence collides only
  when an older READ stays in flight across a full table of later SQ
  sequences; it then spills into a fallback map, so a READ is never rejected
  for bookkeeping contention.

### Fixed
- RDMA READ posting accounts provider acceptance before pending registration,
  so an unwind in that window cannot release buffers the NIC already owns.
  Deadline sweeps only consider WRs the provider accepted; an unposted suffix
  waiting for admission no longer closes a healthy connection. The pending
  weak list is pruned on a bounded registration cadence even while idle.
- RDMA READ deadlines cover bandwidth and SQ/NIC permit admission, including
  waits before the first posted WR. Request deadlines also bound completion
  without closing healthy connections or disabling the independent READ
  watchdog. Connection closure wakes posted READ waiters even when the
  watchdog is disabled; posted DMA memory and permits remain held until
  completion or successful QP destruction.
- RDMA pending sends retain backpressure across the ingress channel and
  poller FIFO, with a combined limit of 2048 reserved or queued business
  messages per connection. FIFO refill keeps available SEND credits usable
  without adding per-message capacity bookkeeping to the send path.
- Send-queue admission for TCP, WebSocket, HTTP/2 and RDMA observes the
  request deadline and wakes on connection closure. Expired requests waiting
  for capacity are rejected before transport acceptance and are not retried.
  Wire time budgets account for admission waits without serializing payloads
  twice; messages already accepted retain their existing delivery semantics.

## [0.2.0-alpha.6] - 2026-10-13

### Added
- Large RDMA requests and responses use READ rendezvous with completion
  confirmation before dispatch, without enlarging receive buffers.
  `rdma.connection.max_large_msg_size` defaults to 64 MiB; zero or a peer
  without this capability disables the extension.
  `rdma.connection.max_inflight_large_bytes` bounds source and destination
  storage independently, defaulting to 128 MiB per connection.
- Owned RDMA READ submission through `QueuePair::prepare_reads` / `post_read`.
  Plans take destination buffers and buffer-index/offset/length descriptors,
  validate bounds and cross-request overlap, and return a non-cloneable posting
  cursor. The dependency retains posted memory through cancellation, timeout
  and error/flush completion.
- Structured built-in reflection through
  `_ruapc.meta/describe`, including the RuaPC version, public service/method
  schemas, and resolvable OpenAPI components.
- `#[service(name = "...", internal)]` support for stable wire names and
  dispatchable control-plane methods that stay out of public discovery and
  OpenAPI.
- `rdma.path.allow_down_ports` (default `false`) can retain devices whose ports
  are currently DOWN during discovery, allowing the port refresher to make them
  available after the link becomes active.
- `ruapc-rdma` exposes nominal port link bandwidth through
  `Port::bandwidth_bps()` and helpers on `ibv_port_attr`.
- Per-port, per-direction RDMA remote read/write bandwidth shaping based on a lock-free GCRA.
  `rdma.remote_memory.bandwidth_limit_ratio` defaults to 95% of the port's reported link
  bandwidth, `bandwidth_limit_burst_ms` controls burst tolerance, and
  `bandwidth_limit_max_wait_ms` bounds admission delay and rejects
  immediately when set to zero.

### Changed
- **BREAKING**: `ruapc_bufpool::Device::register` is replaced by an associated
  `Registrar: MemoryRegistrar` and `registrar()` accessor. Safe device wrappers
  no longer receive pool backing memory; custom registration implementations
  require the unsafe `MemoryRegistrar` contract. `ruapc::Devices` now aliases
  `DeviceSet<RdmaDevice>` with RDMA enabled, or `DeviceSet` otherwise; device
  access uses `tcp_device()` / `devices()`, and insertion uses `push()`.
- **BREAKING**: Raw-ID buffer reclamation methods `QueuePair::take_buffer`,
  `take_send_buffer` and `reclaim_send_buffers` are replaced by `complete`,
  which consumes a non-cloneable `Completion` from
  `CompletionQueue::poll_batch` and checks CQ, QPN and sequence identity.
  CQ-owned QPN leases and retirement floors replace caller-assigned tags;
  WRIDs use 2 type bits and 62 sequence bits, independent of CQ capacity.
  QP creation requires an RC QP, matching PD/CQ contexts, and no external SRQ
  or raw context pointer.
- **BREAKING**: `MemoryRegion::register` rejects offset-based addressing;
  owned buffer operations require ordinary virtual-address registration.
- The `ruapc` core now enforces `#![forbid(unsafe_code)]`. Registration,
  raw verbs and DMA ownership enforcement reside in `ruapc-bufpool` and
  `ruapc-rdma`; core operations use their safe ownership and completion APIs.
- **BREAKING**: `AlignedMemory::as_mut_slice` requires a mutable receiver;
  implementing `Devices` and calling raw TCP/RDMA memory operations now require
  explicit unsafe contracts. `QueuePair::poll_send` / `poll_recv` and unchecked
  public task registration were removed; unsupported service declarations now
  produce explicit macro diagnostics. See the
  [safety boundaries](docs/safe-boundaries.md).
- **BREAKING**: Read attachments take ownership through
  `with_read_buffer(Buffer)` / `with_read_buffers(Vec<Buffer>)`; setting an
  attachment replaces the source list. Wrappers reuse immutable sources across
  calls, expose shared `read_buffers()` views, and support conditional ownership
  recovery through `take_read_buffers(&mut self)`. Local reverse-RPC readers
  retain the source through cancellation; `read_inline` now sends logical ops
  and a request ID without duplicating region metadata.
- **BREAKING**: Built-in services now use the reserved `_ruapc.*` wire
  namespace. Remote-memory methods are named `read_inline`, `write_inline`,
  `read_into_target`, and `request_is_pending`; RDMA bootstrap methods are
  named `discover`, `prepare_connection`, `commit_connection`, and
  `cancel_connection`. Internal methods are hidden from OpenAPI and unary HTTP.
- **BREAKING**: RDMA bootstrap types now separate peer-advertised directional
  limits from local QP settings. Per-connection CQ and wire SGE fields were
  removed, endpoint leases are returned separately from QP endpoints, and
  asymmetric send/receive limits are negotiated in the correct direction.
- **BREAKING**: Router registration rejects duplicate wire names. `MethodInfo` is replaced
  by `MethodSchema` with explicit `request_schema` / `response_schema` fields;
  `method_names()` and `method_schemas()` expose public methods only.
- **BREAKING**: `RdmaSocketPoolConfig` is grouped into `connection`, `polling`,
  `path`, `peers`, `maintenance`, and `remote_memory` sub-configurations.
  RDMA configuration and path-report types now live under `ruapc::rdma`.
- RDMA connection admission reserves completion credits against actual CQ
  capacity and balances connections across shards by reserved load. Credits
  remain reserved until QP destruction and a subsequent empty CQ poll.
- `SocketPoolConfig::buffer_pool_memory` now defaults explicitly to
  `DEFAULT_BUFFER_POOL_MEMORY` (256 MiB); zero is rejected instead of acting as
  an implicit default.
- When built with the `rdma` feature, `SocketPoolConfig::default()` now enables
  RDMA resources with `RdmaSocketPoolConfig::default()`; set `rdma` to `None`
  to disable them explicitly.

### Fixed
- RDMA shutdown serializes QP error transitions with receive reposting and
  stops dispatching or reposting on closed connections, preventing
  `Server::join()` from hanging on Soft-RoCE after successful transfers.
- Bounded CQ drains keep connection maintenance and shutdown responsive
  under sustained traffic; minimum receive rings no longer trigger endless
  ACK-only exchanges.
- Write targets move their buffers into owned RDMA READ plans for the entire
  transfer. CPU copies and competing READs now return `BuffersInUse` while the
  target is checked out, preventing concurrent CPU/NIC access to the same
  destination. Cancelled or failed transfers can leave the target empty while
  the QP retains and eventually recycles its buffers.
- QPN retirement floors and non-wrapping WR sequences prevent stale CQEs
  from reclaiming newer work. If the provider fails to destroy a QP or deregister
  memory, the process aborts rather than releasing memory that DMA may still access.

### Removed
- **BREAKING**: Removed the dead `Metadata` type and the redundant
  `MetaService/list_methods` API. The public raw message-waiter probe was also
  removed; its safety-critical use is now an internal remote-memory method.

## [0.2.0-alpha.5] - 2026-08-23

### Changed
- RDMA device discovery is sorted by device name and supports an explicit
  `rdma.device_exclude` list. `rdma.subnets` now groups CIDRs into multiple
  connectivity domains for path matching.

## [0.2.0-alpha.4] - 2026-08-20

### Changed
- **BREAKING**: RDMA subnet matching is now client-only. `rdma.subnets` is a
  plain CIDR list and `rdma.subnet_policy` prefers or requires paths whose two
  NIC addresses belong to the same configured CIDR; named virtual zones and
  server-side zone matching were removed.

## [0.2.0-alpha.3] - 2026-08-19

### Added
- Transport-aware endpoint failover across equivalent addresses and protocols,
  with healthy established connections preferred and alternatives preconnected
  (#96)
- HTTP base path support for serving RPC, OpenAPI, and RapiDoc endpoints below a
  configurable URL prefix (#99)
- Client-selected RDMA GRH traffic class configuration for RoCE connections
  (`rdma.traffic_class`) (#89)
- CRC32C-verified remote read/write throughput benchmarks in `ruapc-demo` (#90)
- `ruapc-rdma` README with feature overview, C-shim rationale, and crate layout

### Changed
- **BREAKING**: RDMA NIC policy is now static per `Context`. Removed request-level
  path selectors/modes and remote-name filters. `rdma.device_filter` and
  CIDR-backed virtual zones now define path policy at initialization; automatic
  failure avoidance, NIC coverage, and connection rebalancing remain internal
  (#97, #100)
- **BREAKING** (`ruapc-rdma`): removed the unused `RdmaBuffer` trait, a
  leftover from before `QueuePair` took `ruapc_bufpool::Buffer` directly
- **BREAKING** (`ruapc-rdma`): `ibv_device_cap_flags`, `ibv_port_cap_flags`,
  and `ibv_port_cap_flags2` are generated as `enumflags2` enums instead of
  integer newtypes. Combining variants yields a serializable `BitFlags` value,
  which is also used directly by capability fields in device/port attributes
- `ruapc-rdma`: extensions on generated FFI types moved into `src/ffi/`
  (`gid`, `wc`, `flags`, `pthread`); lint allowances are now scoped to the
  generated bindings instead of crate-wide; the build script reruns when the
  bound C headers change (#94)
- Client, socket, RDMA poller, and RDMA socket pool internals were split into
  focused modules without changing their public API (#98)

### Fixed
- `ruapc-rdma`: `ibv_port_cap_flags2` now uses the bound struct field's `u16`
  width, so reading `ibv_port_attr.port_cap_flags2` no longer includes adjacent
  padding. `query_port` now uses a zeroed `MaybeUninit` out buffer and constructs
  `ibv_port_attr` only after a successful FFI call, avoiding invalid zero
  discriminants in Rust enum fields such as `ibv_mtu` (#94)
- Link `libibverbs` after the C shim so static-link symbol resolution succeeds
  (#91)

## [0.2.0-alpha.2] - 2026-07-26

### Changed
- **BREAKING**: remote read/write redesigned around vectored, multi-buffer
  *logical contiguous spaces* (#85). Clients attach a read space
  (`with_read_buffers`, borrowed) and/or a write space (`with_write_buffers`,
  ownership moved and pinned until the call resolves); the regions travel in
  `MsgMeta.read_regions` / `write_regions` (replacing `buffer_info`). Servers
  issue validated `CopyOp` batches with explicit offsets through
  `Context::remote_read` / `remote_write` (`remote_read_all` /
  `remote_write_all` for whole-space transfers); on RDMA the ops fragment into
  concurrent one-sided READ work requests with scatter-gather lists, on
  TCP/WS/HTTP into reverse-RPC copies. `WithBuffer` / `SentBuffer` /
  `ClientWithBuffer` / `ResultWithBuffer` become plural (`WithBuffers` etc.)
  and carry every attached buffer back; `remote_read_request` /
  `request_buffer_info` are replaced by `remote_read_all` /
  `remote_read_space`
- **BREAKING**: `remote_write` requires the client to pre-provide pinned
  destination buffers; the transfer runs as client-initiated RDMA READs
  (reverse `pull`), with an `Arc`-pinned write target guaranteeing the NIC
  can never DMA into recycled memory even across request timeouts (#85)
- RDMA config structs use inline serde defaults throughout; partial `rdma`
  config objects now deserialize with documented defaults for the omitted
  fields (#87)

### Added
- Software timeout for RDMA READ completions (`rdma.read_timeout_ms`,
  default 10s, `0` disables), enforced by a poll-thread sweep instead of
  per-operation timers; timed-out connections are flushed via QP error state
  and read-held memory is only released once every completion arrived (#85)
- Per-NIC in-flight RDMA READ budget (`rdma.max_inflight_read_wrs`, default
  32): all connections on a device — server-side `remote_read` and
  client-side `pull` alike — share one FIFO semaphore, giving a single
  congestion-control knob for read traffic; a derived per-connection
  `qp.max_send_wr / 2` guard protects individual send queues (#86)
- `max_rd_atomic` / `max_dest_rd_atomic` negotiation via the endpoint
  exchange (`Endpoint.rd_atomic_cap`, min of both device caps, up to 16), so
  batched reads actually proceed in parallel inside the NIC (#85)
- Multi-SGE RDMA READ posting (`QueuePair::read_sges`) with race-free
  completion registration in `ruapc-rdma` (#85)

## [0.2.0-alpha.1] - 2026-07-23

### Added
- Remote Read/Write: server-side access to client memory with typed contracts.
  `remote_read` / `remote_read_request` let the server read a client-provided
  buffer; `ctx.remote_write(buf)` returns a `SentBuffer` witness and
  `sent.reply(rsp)` builds a `Result<WithBuffer<T>>` return value recognized by
  the type system through any alias. Transfers use data-copy over TCP or
  zero-copy RDMA READ, with request-liveness (message ID) validation for
  buffer lifetime safety (#42–#48, #61–#63, #76)
- New `ruapc-bufpool` crate: buddy memory allocator with slab layer, lazy
  merging, async waiters, subtree reservation, and transport-independent
  device registration (#44, #51, #64, #65, #72)
- RDMA multi-NIC path awareness: least-connections local NIC placement,
  power-of-two-choices remote NIC selection, per-peer blacklist with
  connect-phase failover, and a maintenance task that prunes dead stripes,
  replenishes peers, and rate-limits rebalancing migrations. Explicit control
  via `Context::with_rdma_path`, `rdma.device_filter` config, and
  `State::rdma_path_report()` introspection (#77)
- Production-readiness: per-method client/server metrics via the `metrics`
  facade, deadline propagation (`Client.timeout` → `Context::deadline()`),
  server load shedding (`max_inflight_requests`), handler panic containment,
  client retries with round-robin multi-address failover (#78, #79)
- RDMA Queue Pair config negotiation and device query handshake with
  periodic port refresh (#67, #68, #70)
- `ibv_devinfo` Rust binary in `ruapc-rdma` (behind the `bin` feature) (#66)
- End-to-end echo benchmark (`cargo bench -p ruapc --bench echo`) with usage
  and reference results in `docs/benchmark.md` (#80)
- trybuild UI tests for the `#[service]` macro (#80)

### Changed
- **BREAKING**: the `rdma` feature is no longer enabled by default; opt in
  with `features = ["rdma"]` (#80)
- **BREAKING**: `ruapc-rdma` rewritten as low-level ibverbs FFI bindings with
  type-safe device management; higher-level RDMA logic now lives in `ruapc`
  (#55, #58–#60)
- RDMA data path reworked for performance: dedicated poll-thread, fixed
  dispatch worker pool, gather-list sends, self-delimiting framed wire format,
  and flow-control hardening (#73, #75)
- Buffer pool replaced with the buddy allocator from `ruapc-bufpool` (#64)
- All workspace crates now share a single version (`workspace.package`);
  `ruapc` pins `ruapc-macro` with an exact `=` requirement

### Fixed
- TCP/WS/HTTP connection lifecycle hardening: dead sockets evicted exactly
  once, pending waiters failed eagerly on connection close (#78)
- RDMA memory registration `rkey()` bug (#46)
- crates.io publish chain: `ruapc-bufpool` is published first and internal
  dependencies carry version requirements (#80)

## [0.1.3] - 2026-04-11

### Added
- HTTP/2 h2c support with automatic HTTP/1.1 and HTTP/2 protocol negotiation (#37)
- Reverse RPC: server can call back into client services over HTTP/2 bidirectional streaming (#37)
- OpenAPI 3.0 specification auto-generation with JSON Schema support (#17)
- RapiDoc integration for interactive API documentation (#18)
- Message ID (UUID) validation on server side (#28)
- Comprehensive API documentation and doc comments (#26, #30)

### Changed
- HTTP client switched from HTTP/1.1 to HTTP/2 with single-connection multiplexing (#37)
- Message ID allocation moved to client side (#27)
- Socket module refactored for cleaner architecture (#34)

### Fixed
- Message ID leak in waiter (#15)
- RDMA `ibv_reg_mr` return value check (#24)
- HTTP socket content type (#21)
- RDMA socket periodic health check (#16)
- CI: prefer RXE device in RDMA unit tests for reliable CI (#36)

## [0.1.2] - 2025-08-26

### Added
- RDMA transport support (optional `rdma` feature) (#13)
- Unified socket pool: single port for TCP, WebSocket, and HTTP (#10)
- HTTP transport (#9)
- `MetaService::list_methods` for service discovery (#11)
- JSON Schema support for request/response types (#7)
- Task supervisor for graceful async task management (#6)
- Body-less request support (#12)

### Fixed
- MessagePack deserialization failure (#4)

## [0.1.1] - 2025-07-26

### Added
- Initial release
- TCP and WebSocket transport
- MessagePack serialization support
- RPC callback (bidirectional RPC over TCP)
- Proc macro `#[service]` for service definition

### Fixed
- Waiter cleanup on timeout (#1)
- RPC callback failure (#2)
