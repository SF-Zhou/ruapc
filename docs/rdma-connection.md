# RDMA connection establishment

<a id="rdma-连接建立"></a>

RuaPC uses [`RdmaService`](builtin-services.md#connection-bootstrap) to
discover devices and exchange queue pair (QP) parameters over the endpoint's
bootstrap transport (`tcp+rdma`, `ws+rdma` or `http+rdma`). Each QP uses
its own local and remote device, port and GID. Activation runs over that QP.

The bootstrap transport and complete normalized address group identify the
peer. Discovery, acquisition and failure tracking use this identity even if
different addresses handle setup and rollback. Callers must ensure every
address reaches one server `State` with shared opening batches and leases.
Bootstrap cannot verify this. See [endpoint identity](endpoints.md#identity-and-caller-obligations).

## Logical sessions

A logical connection (a session) groups physical QP pairs for one endpoint
and one [RDMA QoS setting](#request-level-rdma-qos).
By default the client targets one QP per compatible remote NIC and spreads
these QPs across its local NICs. It starts up to eight handshakes concurrently.
The first verified path can serve requests while the others finish. See
[path policy and maintenance](#path-policy-and-maintenance) for examples.

Initial prepares for paths that will share a session carry `OpenBatch(id)`
with the same nonzero 128-bit random ID chosen by the initiator. Each QP
has its own `attempt_id`.
The acceptor coalesces the batch in its pool and issues a distinct nonzero
128-bit random session token. The initiator binds the batch to one local
session and requires every successful prepare to return the same token.

The first prepare fixes the session's service level, traffic class and
`PrepareConnectionRequest.managed`. As an initiator, `ruapcd` sets `managed`
to `true` to route [callbacks to SDKs](rdma-manager.md#reverse-calls).
Direct clients omit the field, which defaults to `false`. A later `OpenBatch`
or `Join` that changes any of these values returns `InvalidArgument` and
leaves the existing session intact.

As soon as the initiator has bound the session, newly launched prepares
use `Join(token)`, even during the initial fill. A join requires
a live inbound member in the accepting pool. A draining member still
qualifies, as does a prepared member with an unexpired lease. Once the
acceptor issues the first lease, the same rule applies to later prepares
in the opening batch. The pool rechecks membership when issuing each lease.
The acceptor indexes sessions by token through weak references. If a
member retires during a join, a sibling granted a lease during the
lookup can still authorize it. A failed join never opens a session implicitly.
The last detach closes the generation permanently, even if a handler
still holds an old socket.

If the acceptor has no record of the token, it rejects the join with
`RdmaSessionGone`. The initiator closes only the generation that sent
that join, including pending candidates. It can reopen without waiting
for the last QP to report a transport error. A generic `ConnectionClosed`
or a temporarily missing join anchor cannot revoke a session.

The token identifies a session within the trusted bootstrap control plane.
It does not establish endpoint equivalence. Each side allocates
a process-local session ID and a separate connection ID per physical QP.
Ordinary messages belong to the receiving QP's session. Physical control
messages carry a distinct wire binding. The receiver constructs either a
session context with a weak ingress path hint or a physical control context.
A session handler can keep its context across retirement of its ingress QP.
The hint retains the original registration domain and port for later READs.
The context supplies the binding for reverse calls and replies. Waiters use
the local identity associated with that binding. See
[route binding](safe-boundaries.md#routes-belong-to-the-requests-connection).

### Request-level RDMA QoS

An outbound RDMA call selects a complete `RdmaQos` pair before acquiring
a connection. The first setting present wins.

1. `client.with_rdma_qos(qos)` applies to calls through that request.
2. `Client::rdma_qos` applies to calls through that client. It defaults to `None`.
3. `SocketPoolConfig::default_rdma_qos` supplies the pool default, initially
   `{ service_level: 0, traffic_class: 0 }`.

Configure the pool default in the application, including when using
[`ruapcd`](rdma-manager.md#start-and-configure). The SDK exposes all three
settings without the `rdma` feature. Each override replaces both fields.
An explicit `RdmaQos::default()` selects zeros even over a nonzero default.
The SDK rejects `service_level` above 15 with `InvalidArgument` before
acquiring an RDMA connection or submitting to the daemon.

For example, this SDK configuration sends the same pair through a local
manager for every new RDMA call unless the client or request overrides it.

```json
{
  "rdma_manager_sock": "/run/ruapc/manager.sock",
  "default_rdma_qos": { "service_level": 3, "traffic_class": 104 }
}
```

A client with `rdma_qos: Some(RdmaQos::default())` selects zeros for its
own calls. A request can still select a different pair on that client.

```rust
use ruapc::{Client, Context, RdmaQos, Result};

#[ruapc::service]
trait Store {
    async fn get(&self, ctx: &Context, key: &u64) -> Result<String>;
}

async fn query(client: &Client, ctx: &Context) -> Result<String> {
    let qos = RdmaQos { service_level: 1, traffic_class: 32 };
    client.with_rdma_qos(qos).get(ctx, &7).await
}
```

Pass the configured request to [JSON calls](../ruapc/README.md#call-a-method-by-name)
or combine it with buffer attachments on typed calls. QoS guides connection selection.
It adds no application metadata or service arguments. Stream calls ignore
it. A nested call to a new endpoint selects its own pair.

The pool reuses a session when the complete endpoint and **both** values
match, including when one caller inherits the pair and another sets it
explicitly. Different pairs open separate sessions on demand. A retry
keeps the selected pair even if another session is healthy. Responses,
callbacks and remote-memory transfers follow the original session or its
bound physical path. See [QP configuration](#parameter-negotiation-and-validation)
and [connection targets](#connection-targets).

### Routing within a session

An application request, its reverse calls and its response can use different
active QPs. Both directions prefer paths without recent probe timeouts or
progress stalls. Among paths of equal health, selection compares these
signals in order.

1. Occupied or reserved [ingress slots](rdma-capacity.md#pending-business-sends)
   on the QP, excluding the poller's FIFO.
2. Whether the QP or device has exhausted its READ credits.
3. Estimated transfer time.
4. The higher of SEND window and READ queue utilization.

Ties rotate. A verified idle path with the lowest possible rank can win
without examining the remaining members.

Ordinary replies apply the same ranking to the QP that received the request
first. On that QP alone, the responder discounts SEND utilization when a SEND
credit is free and no ingress slot is occupied or reserved. Batched ACKs and
selective completions can otherwise make an idle link appear busy. READ
pressure and all higher-priority costs still count. Only a minimum rank
allows immediate reuse. Other ties follow the usual rotation.
Explicit ingress preferences for managed traffic and path retirement
still take priority while the ingress QP is healthy.

For the time estimate, the sender counts bytes held by outstanding
body deliveries. The reader estimates bytes in active READ plans while its READ
queue is occupied. The slower of the local rate and the remote port
speed advertised at bootstrap sets the conversion from bytes to time.
If shaping is off, the local physical speed supplies the local rate.
When only one speed is known, the estimate uses it. With neither speed
known, busy paths compare by byte count behind paths with known rates.

The estimate takes the maximum across directions and the local port's
outstanding bandwidth reservations. This avoids counting the same bytes
twice. The per-QP estimate breaks ties on a shared port.

When choosing among active QPs for a request with a read source, the
client adds half the time to transmit the attached bytes. This estimates
when the average byte would arrive given the backlog. A small transfer
can use an idle slower path while a larger transfer benefits from waiting
for the faster one. Reverse calls for remote writes use the copy plan's
byte count. Sampling consumes no credits or bandwidth. With
[peer read limits](rdma-capacity.md#nic-limits) enabled, routing still
uses the advertised length but admission charges each planned read.
Cancelling a READ can remove its byte estimate while posted WRs retain
credits until settlement.

### Managed traffic classes

These classes schedule work within the selected QoS session.
After the pool selects a path, the Linux [RDMA manager](rdma-manager.md)
can choose a sibling with the same local and remote NICs, ports, GIDs and
remote registration domain. It partitions matching QPs in registration
order across classes active in the last four milliseconds. The classes
are ordinary RPCs, requests with read sources and requests with write
targets. A request with both belongs to the last class. Four matching QPs
and three active classes give a 1 / 1 / 2 split.

The manager ranks verified, healthy members of the preferred partition by
ingress occupancy, directional bytes in flight and window pressure. Write
targets also consider READ queue availability. A busy partition yields to
the pool's choice if that QP is healthy and has spare capacity. Ordinary
selection also applies with one class, too few members, no suitable member
or a retry avoiding a failed NIC.
The [device window](rdma-manager.md#capacity) uses separate congestion
signals shared across QPs.

When the manager selects a class-specific QP, it asks the peer to use
that QP for replies and reverse calls while it stays healthy. Session
binding and failover still apply.

### Path failure

When a QP fails, its own waiters fail immediately. Waiters for session RPCs
remain live until a response, cancellation, deadline or loss of the last
member. If only a prepared QP remains, responses and reverse calls can wait
for its activation within their original deadlines. Cancellation or expiry
of the final lease closes the session.

The detecting side sends a best-effort `retire_path` on a surviving member
to stop its peer using the failed path. The notice names the
acceptor's connection ID within this session, so a late notice cannot retire
a replacement. If the initiator has no surviving path or the notice fails,
it also attempts a zero-grace `drain_path` over the bootstrap transport.
That request names the original session token and accepted connection ID.
Repair proceeds independently of both notices.

A new request can reach the peer ahead of its retirement
notice. While any retirement remains unacknowledged, the detecting side
sets the ingress preference on new session requests and on requests moved
from a failed QP's software queue. This reduces the chance of sending
the response down a path that only the requester knows has failed.
A lost acknowledgement leaves the preference in effect for that session.
An unhealthy ingress still allows another path.

The initiator schedules [background repair](#acquisition-repair-and-backoff)
even when periodic maintenance and probes are disabled. Losing a verified
path does not itself penalize the NIC pair.

For example, a handler that received a request on QP A can continue after A
fails and return the result on B. Both ends must learn of the failure in
time. Once a request leaves the software queues for posting, neither a
missing response nor a failed completion proves whether the peer executed
it. RuaPC never replays such requests. A READ or payload transfer already
started on A can fail. The original deadline still applies.
See [DMA ownership](safe-boundaries.md#completion-and-destination-ownership).

### Unposted requests on a failed QP

On hard closure, the session takes ownership of the failed QP's
[pending queues](rdma-capacity.md#pending-business-sends). Only buffers
still in those queues are eligible. A session request can complete its
first SEND on an active sibling, even with `Client::max_retries = 0`.
It keeps the same waiter, message ID, encoded payload and absolute deadline.
The session can wait for a prepared sibling to activate within that budget.
It never acquires a replacement session.

The recovery task checks each request in a packed manager buffer
independently. Cancelled, completed and expired calls are skipped.
The sender refreshes the remaining wire budget and uses the new QP's
ordinary submission gate, window and queue. A change of sender port
requires the original source future to export READ regions. With peer read
limits enabled the reader requests bandwidth later on its selected port.
Otherwise the export includes bandwidth admission. A change of device
rechecks local registration of direct write destinations. The advertised
write length stays the same.
Managed requests holding a per-device scheduling reservation need a sibling
on that device. The re-encoded frame must fit the new QP's inline limit.
If handoff fails, only that request's waiter receives the error. Physical
controls including body delivery RPCs stay path-bound. A delivery that carries a request still
in the failed software queue fails its original waiter with `ConnectionClosed`
even when a sibling remains active.

An ordinary inline reply in the failed QP's software queues can also
move. The task forwards its encoded result without invoking the handler
again. If a queued delivery carries a large session response, the source
buffers stay on the failed QP. The recovery task sends a small
`ConnectionClosed` framework error with the original message ID on a
surviving QP, reporting that the response could not be posted.
Queued replies carry the peer's message ID and no local deadline,
so recovery takes only immediately available submission capacity. The
peer's original waiter and deadline still govern delivery. A reply can
be lost if no active sibling can accept it immediately.

<a id="模块职责"></a>

## Implementation map

Paths are relative to the repository root.

| Module | Responsibility |
|---|---|
| `ruapc/src/rdma/rdma_service.rs` | Connection bootstrap, session maintenance and health-probe RPCs, protocol version, connectable-device advertisements. |
| `ruapc/src/rdma/rdma_socket/large.rs` | Path-bound body delivery, READ, source validation and dispatch of the original message. |
| `ruapc/src/rdma/rdma_socket.rs` | Physical path identity, load ranking and RPC bindings. |
| `ruapc/src/rdma/rdma_socket/lifecycle.rs` | Submission gates, drain synchronization and failure notification. |
| `ruapc/src/rdma/rdma_socket/transport.rs` | QP ownership, READ settlement and large-transfer retention. |
| `ruapc/src/rdma/rdma_socket/send.rs` | Bandwidth reservation, posting, queueing and resuming unposted frames. |
| `ruapc/src/rdma/session.rs` | Session identity, membership, waiter lifetime and active routes. |
| `ruapc/src/rdma/session/placement.rs` | Verified slot admission, activation, replacement and withdrawal. |
| `ruapc/src/rdma/session/pending.rs` | Recovery of unposted session requests and replies on hard closure. |
| `ruapc/src/rdma/endpoint.rs` | Wire types, endpoint validation, directional negotiation, prepare-response validation. |
| `ruapc-rdma-policy/src/lib.rs` | Filter and rank paths using load snapshots and caller-supplied random draws. |
| `ruapc-rdma-policy/src/coverage.rs` | Choose the next action to meet per-NIC coverage and connection targets. |
| `ruapc-rdma-policy/src/assignment.rs` | Assign new paths across the eligible topology. |
| `ruapc-rdma-policy/src/rebalance.rs` | Choose a lower-load replacement. |
| `ruapc/src/rdma/rdma_socket_pool/placement.rs` | Enumerate usable NIC pairs, match GIDs and gather live load and failure information. |
| `ruapc/src/rdma_report.rs` | Path report and device load types for the runtime and diagnostics. |
| `ruapc/src/rdma/rdma_socket_pool/report.rs` | Collect live device, CQ and peer information for a report. |
| `ruapc/src/rdma/rdma_socket_pool/connect.rs` | Discovery cache, verification policy and path failover. |
| `ruapc/src/rdma/rdma_socket_pool/slots.rs` | Per-NIC slot reservations and attempt identity. |
| `ruapc/src/rdma/rdma_socket_pool/handshake.rs` | Batch identity, outbound preparation, activation and rollback until publication. |
| `ruapc/src/rdma/rdma_socket_pool/setup.rs` | Shared negotiation, poller/QP creation, endpoint generation, connection and registration. |
| `ruapc/src/rdma/rdma_socket_pool/setup_workers.rs` | Per-device setup threads, admission, deadlines and disposal of late registrations. |
| `ruapc/src/rdma/rdma_socket_pool/accept.rs` | Coalesce opening batches, prepare and activate inbound QPs, cancel and expire leases. |
| `ruapc/src/rdma/probe.rs` | Client health-check round trip, RPC and READ nonce verification, per-probe deadline. |
| `ruapc/src/rdma/poller/progress.rs` | Sample posted work, detect stalls and restore path preference. |
| `ruapc/src/rdma/rdma_socket_pool/probe.rs` | Periodic checks, recovery challenges, timeout counts and reconnect scheduling. |
| `ruapc/src/rdma/rdma_socket_pool/reconcile.rs` | Parallel placement, coverage and target counts. |
| `ruapc/src/rdma/rdma_socket_pool/retry.rs` | Group, remote NIC and local resource backoff. |
| `ruapc/src/rdma/rdma_socket_pool/controller.rs` | Shared acquisitions, placement passes and maintenance scheduling. |
| `ruapc/src/rdma/rdma_socket_pool/peer.rs` | Session publication and recovery intent for an endpoint and QoS pair. |
| `ruapc/src/rdma/rdma_socket_pool/qos.rs` | Shared connection targets, QoS admission, activity tracking and idle retirement. |
| `ruapc/src/rdma/rdma_socket_pool/maintenance.rs` | Local port health checks, idle sweeps, rebalancing and drain deadlines. |
| `ruapc-rdma/src/verbs/qp_connection.rs`, `ruapc-rdma/src/verbs/queue_pair.rs` | Verbs parameter validation and RESET → INIT → RTR → RTS transitions. |
| `ruapc/src/rdma/poller/conn.rs` | Receive authorization during setup, completion handling and failure detection. |

<a id="完整时序"></a>

## Establishment and activation

Discovery must return bootstrap protocol version **12**. The controller
negotiates queue and message limits separately for each candidate.
A successful prepare means that the acceptor brought its QP to RTS,
posted receives, registered the QP with a poller and granted a lease.
The initiator validates the response, connects and registers its own QP,
then verifies the path over RDMA. RTS alone provides no delivery evidence.

Each socket pool starts `rdma.connection.setup_threads_per_device` OS
threads on first use of a local NIC. The range is 1–64, with a default of 2.
Incoming and outgoing paths on that NIC share the threads. They sleep
between jobs.
For managed clients, configure this on `ruapcd`. A larger value such as 4
can accommodate more simultaneous slow calls on the same device.

These threads create CQs and QPs, run the transitions through RTR and RTS,
allocate receive buffers, post initial receives and register the socket.
Waiting for a worker, negotiating with the peer and activating a path are
asynchronous. A blocked provider call leaves the RPC runtime and other
devices' setup threads available. Independent candidates can still run
within the peer's [connection targets](#connection-targets). A single-slot
open can also [try a second remote NIC](#acquisition-repair-and-backoff).
Server-wide handler limits, shared provider internals and buffer registration
across devices can still delay setup.

For outbound setup, the initiator checks for a free worker on an eligible
alternative local NIC every 250 ms while creating, connecting or registering
a QP. If one is available, it rolls back the pending attempt and retries
placement without the stalled device for this pass. Parallel additions look
for a route to the same remote NIC. With just one connection slot, another
remote NIC can also qualify. A required subnet still applies. This check
does not shorten peer RPC deadlines or retry an accepted application RPC.

The setup deadline includes waiting for a worker. Cancellation removes
a waiting attempt. A running call retains its resources and thread until
it returns, even if the caller has timed out. A late registration closes
without issuing a lease or publishing a path. Pool shutdown rejects new
work and waits for running calls during join. A provider that never returns
can therefore delay shutdown. Established traffic continues to use the
normal [CQ and dispatch threads](qp-registry.md#receive-dispatch).

On the first outbound prepare, a client with an empty buffer pool starts
one background allocation to register the first 64 MiB block while the
acceptor prepares its QP. Concurrent attempts share that work. The client
arms rollback as soon as it receives a valid lease. Waiting for registration
uses the same setup budget. Receive allocation and posting still run for
each QP and determine whether it can be activated.

For example, the second of two parallel handshakes can finish first.

```mermaid
sequenceDiagram
    participant W as Waiting callers
    participant C as Client controller
    participant S as Server bootstrap
    participant R as Server RDMA
    W->>C: Acquire for the endpoint and QoS pair
    C->>S: discover()
    S-->>C: Version, devices, ports, GIDs, loads and limits
    C->>C: Reserve candidate paths A and B
    par Prepare A
        C->>S: prepare_connection(OpenBatch(id), attempt A, ...)
    and Prepare B
        C->>S: prepare_connection(OpenBatch(id), attempt B, ...)
    end
    S-->>C: Token, endpoint B, lease B and limits
    C->>C: Validate, connect and register B
    C->>R: activate_path() on B
    R-->>C: B activated, lease B retired
    C->>C: Publish B and notify waiters
    C-->>W: B is ready
    S-->>C: Same token, endpoint A, lease A and limits
    C->>C: Validate, connect and register A
    C->>R: activate_path() on A
    R-->>C: A activated, lease A retired
    C->>C: Add A to the active session and notify waiters
```

Every new path starts in `Prepared`. The initiator enables physical sends
for verification. The acceptor checks the lease on receive and allows
inline physical controls while the path is prepared. It rejects session
traffic and body delivery RPCs during that period. The
[`activate_path` RPC](builtin-services.md#session-maintenance) uses the
candidate's own DATA SEND window in each direction. The acceptor activates
the path when handling the request. On the initiator, only a successful
activation reply on that QP converts a `PreparedSocket` into a
`VerifiedSocket`. It stays out of rotation until the controller rechecks
the path and [publishes it](#deadlines-rollback-and-publication).

For an addition, including repair after a hard failure, the activation
round trip has a one-second limit. A planned replacement also exercises
a reverse READ before activation while the incumbent continues serving
requests. See [replacement and drain](#replacement-and-drain).

<a id="路径策略与维护"></a>

## Path policy and maintenance

### Connection targets

Configure the initiating pool through `SocketPoolConfig.rdma`. For
managed clients, set these resource limits on `ruapcd`. Tables show
[JSON settings and units](configuration.md).

| Setting | Default | Purpose |
|---|---:|---|
| `peers.connections_per_remote_nic` | 1 | Desired active connections per compatible remote NIC in each session. Zero disables the per-NIC target. |
| `peers.connections_per_peer` | 1 | Minimum target per session before applying the shared cap. Must be positive. |
| `peers.preconnect_max_per_peer` | `u32::MAX` | Total connection slots across all QoS pairs for the complete endpoint. Must cover `connections_per_peer`. |
| `peers.qos_idle_timeout` | `1h` | Idle time before [session retirement](#idle-session-retirement). Zero disables timeout-based retirement of live sessions. |
| `maintenance.interval` | `5s` | Base interval for periodic upkeep and rebalancing. Zero disables both but leaves QoS expiry enabled. |
| `maintenance.rebalance_threshold` | 2 | Minimum device load improvement for an optional migration outside a session-balancing sequence. |
| `maintenance.drain_timeout` | `10s` | Maximum local drain duration, including notice delivery, retries and outstanding work. |

For `N` compatible remote NICs and one QoS pair, the desired count is

```text
min(preconnect_max_per_peer, max(connections_per_peer, N * connections_per_remote_nic))
```

Applications choose how many QoS pairs to use. Each additional pair
needs at least one free connection slot. Its controller can
reserve more up to the same target as capacity allows. Opening and
recovering paths hold their reservations. When discovery finds fewer
compatible remote NICs, the controller returns any slots above the new
target that active paths no longer need.

For example, with two compatible remote NICs, the default targets and
two QoS pairs, the pool normally
opens four QPs. A shared cap of three leaves only one slot for the second
pair if the first already holds two. Size the cap for all pairs that
need their full coverage at the same time.

The controller fills the least-covered remote NICs first, then adds paths
as needed to meet the total floor. A remote NIC that cannot be reached can
leave coverage incomplete even when the total floor is met. CQ capacity
and [receive-ring memory](rdma-capacity.md#completion-credit-budget) can
also limit the number of QPs. A planned replacement temporarily needs one
extra QP during setup and drain. A single-slot open that tries two remote
NICs concurrently also needs temporary capacity for one extra QP.

For example, suppose the server advertises compatible NICs A and B.
With the default floor and cap, these are possible steady states.

| Client routes | Per remote NIC | Result |
|---|---:|---|
| X reaches both | 1 | X–A and X–B |
| X and Y each reach both equally well | 1 | X–A and Y–B, or the reverse pairing |
| Only X reaches A, both X and Y reach B | 1 | X–A and Y–B |
| X and Y each reach both equally well | 2 | Four QPs, two per remote and two per local NIC |

### Path selection

A context fixes its device set at creation. Use separate contexts for
different device policies.

| `path` setting | Behavior |
|---|---|
| `device_filter` | A nonempty list restricts local devices to those names. |
| `device_exclude` | Excludes names, taking precedence over the filter. |
| `allow_down_ports` | Default `false`. Retains devices with DOWN ports for later recovery. A DOWN port itself remains ineligible. |
| `subnets` | A list of connectivity domains, each a list of CIDRs. A pair matches when each NIC address belongs to any CIDR in the same domain. |
| `subnet_policy` | Default `prefer` favors matching paths and permits fallback. With `require`, both NICs must match a domain, so an empty domain list excludes every pair. |

Only the initiator applies connectivity-domain policy. A remote NIC counts
once across all ports and GIDs. It needs at least one pair with usable
ports, compatible link layers, negotiable limits and any required domain
match. Ethernet requires matching GID types on both ends. Without
`subnets`, each port pair contributes only its first compatible GID pair,
preferring RoCE v2. With `subnets`, the initiator considers every compatible
Ethernet GID pair.

1. Keep active QPs and in-flight attempts on their assigned NICs. Exclude
   remote NICs in backoff. For each remaining remote NIC, avoid penalized
   pairs when alternatives exist. Prefer a shared connectivity domain,
   then InfiniBand, RoCE v2 and other RoCE in that order.
2. Fill the least-covered remote NICs first. Break coverage ties by the
   fewest distinct local NICs among preferred paths. A retry can defer a
   remote NIC that failed an earlier send. For connections above these
   targets, consider all eligible NICs to meet the total floor. Among
   equally preferred paths, minimize the session's remote and then local
   counts. If multiple remote NICs remain, sample two distinct NICs and
   favor the lower advertised load plus session count.
3. Plan the local assignments together. For each new connection, follow
   eligible paths to local NICs, including those that can be freed by
   reassigning another planned connection. Choose the least occupied
   reachable local NIC. Break ties by overall device load, including
   inbound and outbound QPs, then by the fewest changes to the plan.
   Among equally preferred port and GID pairs on the chosen NICs,
   favor the pair with fewer active and reserved paths in this session.
4. Fill the free handshake slots. Reserve each path until its attempt
   fails, loses a single-slot race or publishes the QP. Each publication
   can serve requests immediately. Recompute the plan as slots become free.

For example, suppose A can use Y or Z, while B and C can each use X or Y.
Each remote needs one connection. Choosing Y for A would leave Z idle.
An **augmenting path** lets the planner move A to Z so C can use Y.

| Remote NIC | Eligible local NICs | One balanced assignment |
|---|---|---|
| A | Y, Z | Z |
| B | X, Y | X |
| C | X, Y | Y |

For the selected remote demands, this minimizes the sum of squared local
connection counts within the planning window. The planner looks ahead by
up to 64 additions or one round across the eligible remote NICs, whichever
is larger. The active cap still applies. Even a single free handshake slot
can use the first assignment of a larger plan.

The policy aims to balance connection counts. Actual traffic also depends
on request sizes, queue pressure and [session routing](#logical-sessions).
Only the physical round trip establishes reachability.

### Acquisition, repair and backoff

Each endpoint and QoS pair has a controller and one published session.
The controller serializes acquisition, replenishment and migration. Each pass
has exclusive access to retry timers. All pairs for one endpoint share
the device advertisement cache. Each pair keeps its own path penalties
and retry timers.

The session owns membership and outbound slots. Requests and replies
rotate independently over a lock-free snapshot of active paths. Prepared
and draining members keep the generation alive but take no turns. The
snapshot holds weak path references. Submission rechecks the chosen path.

On a miss, callers with the same placement preference coalesce before
queueing. Each successful publication wakes waiting callers, including
those whose commands are still queued. They can immediately select a
suitable path. If a retry would avoid every advertised remote NIC, it
can reuse a healthy path while other handshakes are pending. Each caller
can leave at its own deadline.

Each outbound path has a slot identified by its remote device and a
zero-based ordinal within the session. An addition reserves one vacant slot
and one NIC pair. The controller matches completions by `attempt_id` even
when several slots use the same ports and GIDs. It rechecks the session
and slot before publication. A migration on the same remote device keeps
the slot and checks the identity of the incumbent.

The controller runs up to eight additions in parallel or stages one
replacement. Handshakes continue even if all callers leave.

When opening a new session with a target of one active connection, the
controller starts one attempt. If it is still pending after 250 ms, the
controller can start one extra attempt against a different remote NIC.
This applies on cold start and when reopening after loss of the last path.
The second attempt can use the same local NIC. It respects required subnets,
remote backoff, caller avoidance and path penalties. An early failure
continues through normal failover without waiting for the timer.

Single-slot contenders use separate opening batches and attempt IDs.
This lets one attempt survive even if the other fails activation and loses
its last session member. They can prepare concurrently. Only one enters
activation at a time.
The first verified path admitted by the controller wins the slot. A failed
backup leaves the original attempt running. When a winner is published,
an outstanding prepare can finish under its own bootstrap deadline so the
initiator can revoke a late lease. Lost replies still rely on lease expiry.
Callers keep their own connection deadlines. A caller with less than 250 ms
remaining may time out before the second attempt starts. This mechanism
never sends a second copy of the application request.

| Fill state | Transition |
|---|---|
| `Idle` | No fill is pending. Reaching all placement targets returns the controller here. |
| `Filling` | An initial or incomplete fill retries while the pair remains desired. |
| `Recovering` | Losing an active path keeps the pair desired until it meets all targets or retires. Further fills preserve recovery. |

A hard failure closes the QP to new work and interrupts any pending
replacement so repairs can start immediately. If the last member closes
while prepares are pending, the controller cancels those attempts and
opens a new generation without waiting for their deadlines.
An unfinished replacement drain also keeps the pair eligible for repair. Completing
a planned drain does not start recovery.

The acceptor can revoke the last lease while another prepare is in flight.
If a prepare returns `ConnectionClosed` before a session is available,
the controller retries setup once in the same pass. It joins the session
as soon as a sibling publishes or reopens one if all siblings fail.

The controller caches device advertisements for 30 seconds. A prepare RPC
failure, invalid prepare response or path enumeration failure invalidates
the cache. Retry scope depends on the failure.

| Failure | Controller behavior |
|---|---|
| Local CQ reservation refused | Try another device or a pair that may need fewer CQ entries on the same device. |
| Other local setup or registration failure | Stop starting new attempts in the pass. Pace background retries separately, leaving the remote NIC and foreground acquisition unpenalized. |
| Acceptor returns `Overloaded` during prepare | Defer every route to that remote NIC until its retry timer expires. Other NICs may still have capacity. |
| Local QP connection failure, or an `activate_path` timeout or transport error when adding a QP | Exclude the pair for this round and penalize it for 30 seconds. Later rounds can fall back to it. |
| Connection attempts exhaust the routes to a remote NIC | Back off that NIC. Continue filling targets on other NICs. |
| Discovery failure or exhaustion of remote routes with no surviving path | Back off this endpoint and QoS pair. Existing paths remain available during discovery backoff. |

Backoff starts at 100 ms and doubles to 25.6 s, with up to 50% additional
jitter. The first exhaustion of a NIC starts its timer immediately.
Concurrent failures on that NIC count once per round. If another handshake
is still pending when the timer expires, the controller can retry the
NIC once in the same pass. It reconsiders every compatible local route
that still has capacity. A late failure from the previous round cannot
penalize the new one. The pass ends when no handshakes remain.
A successful connection clears backoff unless that round exhausted the
NIC's routes and left the fill incomplete. `RdmaSessionGone` does not
count against the selected NIC. If the session or incumbent changes,
discarding the replacement preserves the target's retry history.

If the last verified path fails while every compatible NIC is in backoff
from earlier fills, recovery can try the NIC with the earliest retry time
immediately. Controller backoff still applies if recovery fails. When a cold
retry reaches the end of controller backoff before any NIC timer expires,
the controller also tries the earliest NIC.

Periodic maintenance starts on use with 0.5–1.5× interval jitter. An
independent task refreshes device properties every 15 seconds. Maintenance
fails connections on unusable local ports and skips busy controllers for
replenishment and migration. It queues work for each idle controller,
so a slow handshake cannot delay the next port check. It considers pairs
with active or draining connections, use within the last 60 seconds, or
pending recovery from verified path loss. After 60 seconds of inactivity,
the pool can discard an empty session with no pending recovery. This
cleanup never closes a healthy connection.

Initial connection attempts, repairs and the independent
[health probes](#periodic-connection-probes) can run with periodic
maintenance disabled.

### Idle session retirement

The initiating pool tracks use separately for each endpoint and QoS pair,
including the default pair. Acquiring a path, waiting for admission and
waiting for a response count as use. A reverse application call can
keep the session busy beyond the initiating RPC, up to the callback's
deadline. The idle interval starts when the last active call ends.
Probes, background repairs and requests on other pairs do not refresh it.
Keeping a `ClientRequest` for reuse holds no session.

- A session becomes eligible for retirement after `peers.qos_idle_timeout`
  of inactivity (one hour by default), even with healthy QPs or pending
  recovery. A periodic sweep retires eligible sessions and skips busy
  controllers until a later sweep. A nonzero timeout enables sweeps even
  with `maintenance.interval = "0s"`.
- When all `peers.preconnect_max_per_peer` slots are reserved, a new pair
  can claim a slot by retiring the least recently used idle pair before
  the timeout. This also applies with `qos_idle_timeout = "0s"`. If no
  pair can yield a slot, the call returns `Overloaded`.

Retirement stops new acquisitions and repairs for that generation, returns
its logical slots and [drains its QPs](#replacement-and-drain). A later
request for the same pair opens a fresh session. Draining QPs still
consume physical CQ and memory capacity until teardown.

### Replacement and drain

Once the [desired count](#connection-targets) is reached, the controller
restores coverage by replacing one path at a time, even if the cap allows
more connections. It prefers a path to an ineligible NIC, then one to a
NIC with at least two more connections than the target. It scores candidates
against the paths that would remain. A low cap can leave some NICs uncovered.

If a local CQ is full or the acceptor refuses a prepare for lack of capacity,
the controller tries other feasible coverage targets in the same pass.
Only a successful replacement starts a migration drain.

Each maintenance pass considers one controller for rebalancing. Optional
migration skips penalized pairs and preserves remote coverage. A remote
NIC can keep its only connection while changing the local NIC used to
reach it. A local count difference of at least two justifies migration
independently of overall device load.

A series of moves can improve balance even when no single move helps.
In the [example above](#path-selection), suppose A already uses Y and
both B and C use X. The controller first moves A to Z. That leaves the
same imbalance but frees Y for a connection from X. The policy starts
at the less occupied end of a shortest improving path and recomputes
after each move. Another planned replacement waits for the current
drain to end.

When no such improvement is available, a migration must preserve local
balance and reduce combined device load by at least
`maintenance.rebalance_threshold`, discounting the departing QP.

In both cases, the incumbent continues serving requests while the candidate
completes a [nonce probe](builtin-services.md#health-probe), its reverse READ
and `activate_path` on the new QP. These checks share a five-second budget.
The initiator rechecks the candidate, session and incumbent before publishing
the replacement and withdrawing the old QP. Failed checks roll back only
the candidate. If the probe times out or encounters a transport error,
the controller penalizes the pair. For coverage, it can then try another
pair to the same remote NIC. Probe overload, local allocation failure or
a failed `activate_path` ends the replacement attempt without a pair penalty.

The controller sends `drain_path` over the group's bootstrap transport with
the session token, the old acceptor path ID and the remaining grace period.
The acceptor stops admitting new session sends and schedules closure on its
own clock. A positive grace period requires an activated path. Zero-grace
rollback revokes any matching prepare lease and closes the path immediately.

Both sides bound the drain even if the acknowledgement is lost. Duplicate
notices cannot extend it. Physical controls for accepted work remain
available during the grace period. Closure may fail that work. Only
completion evidence or successful provider QP destruction can release DMA
ownership.

### Checking placement

Use `state.rdma_path_report().await?` on the state that owns the RDMA pool.
Servers obtain it through `Server::state()`. For placement, count healthy
`Active` outbound entries in `paths` by endpoint group, QoS pair, local device and
remote device. Outbound QPs appear after publication. The report also
includes prepared inbound QPs and draining paths.

| Field | Interpretation |
|---|---|
| `session_id`, `qp_num` | Local logical session and physical QP number. |
| `qos` | Requested service level and traffic class for this session. Omitted when both are zero. |
| `slot` | Outbound slot on a remote NIC within one QoS session. A draining path and its active replacement can share one. Inbound paths and paths draining after session retirement have no slot. |
| `healthy`, `suspect` | A healthy QP has no transport error. It must also be active for session routing. A timeout or progress stall can lower its preference. |
| `stalled`, `stall_count` | A stall includes recovery verification. The count covers distinct episodes over the QP's lifetime, including the current one. |
| `pending_fill_peers` | Endpoints filling targets or waiting for a retry, including during the first batch. An endpoint can appear once per QoS pair. |
| `recovering_peers` | The subset of `pending_fill_peers` recovering from active path loss. |

See [capacity introspection](rdma-capacity.md#introspection-and-implementation)
for device and CQ fields.

## Fast stall detection

Each end watches its own transport progress. For a QP with accepted work,
the [poller](qp-registry.md#bounded-drains-and-maintenance) samples two
independent clocks at roughly 1 ms intervals.

- An outstanding signaled DATA SEND or posted READ starts the send queue
  clock. RC orders completions on that queue. Each successful SQ completion
  advances the clock, including earlier READs ahead of a waiting SEND.
  The first direct SEND after an idle watch requests a completion. Senders
  recheck window exhaustion in SQ posting order so a full window ends with
  a signaled WR even when threads obtained credits in a different order.
  Selective signaling still applies within a burst. An unsignaled tail
  alone does not start this clock.
- A full window of locally completed DATA starts the peer ACK clock.
  Only new peer DATA acknowledgements advance it. Smaller tails can
  legitimately wait for batching.

The first sample starts each clock. When the SQ clock reaches the base
timeout with READs outstanding, the poller checks the existing weak plan
registry. It allows the largest WR among plans with accepted, unsettled
READs time to cross the local link at its latest known physical speed.
Each [port refresh](rdma-capacity.md#nic-limits) updates this allowance
for existing QPs, including outstanding READs. An unavailable speed gives
no extra time. Each overlapping plan keeps its own size information.
Bandwidth shaping applies before posting and does not affect this allowance.

New posts, inbound RPCs, slow handlers, queue waits and bandwidth reservations
do not indicate SQ progress. Scheduling delays can lengthen detection time.
Congestion and a link interruption can produce the same observation.

When either clock reaches its threshold, the QP loses preference locally.
The session wakes senders still waiting for admission when a healthy sibling
exists, including on the same NIC. New requests prefer that sibling even
with `Client::max_retries = 0`. An interrupted request needs one remaining
retry to change QPs and keeps its original response deadline. This also
applies to a group that the manager tried to submit in one SEND.

Before using a stalled path, the pool checks for a healthy sibling that
may have activated during selection. After a SEND failure,
retries prefer a different remote NIC. If that preference would select a
stalled QP while a healthy sibling exists on the original NIC, the retry
uses that sibling without spending another attempt.

Replies and READs waiting for their first post can move within their deadlines.
The `read_regions` and `acquire_read_credit` control RPCs stay on the
chosen QP once accepted. A drain cannot turn a peer error or a lost reply
into permission to replay it.
If all paths are suspect the session can still use them. A stall alone
leaves accepted sends on their QP.
Only [hard closure](#unposted-requests-on-a-failed-qp) transfers unposted
requests. After the first accepted READ, the entire plan stays there. A stall
leaves session waiters, DMA ownership and credit accounting intact.

With RPC probes enabled, a sustained stall also prompts the initiator to
ask the acceptor for [path membership](builtin-services.md#connection-bootstrap)
over the group's bootstrap transport. This works even with a full DATA
window. The first check waits 50–150 ms. Subsequent checks double the
base delay up to 5 seconds with the same jitter. Each uses at most 250 ms
or the configured probe timeout, whichever is shorter. Checks share the
per-device recovery slots and stop on progress, drain or closure.

Only explicit absence retires a path (`PathGone`) or its entire original
generation (`SessionGone`). Presence says nothing about transport health.
Errors and timeouts leave the path and periodic timeout count unchanged.
No result permits replay of an accepted RPC.

A lone request can lose its reply without either clock firing. With both
fast detection and RPC probes enabled, the poller samples one request ID
per QP from direct session SENDs during its 100 ms housekeeping pass.
If two passes see the same ID, the watcher checks that the request is still
pending on that session. It waits just 5–15 ms before the first query since
a full sampling interval has elapsed. A present member ends
this check. A slow handler alone never lowers the path's preference. This
is a sampling heuristic. Overlapping requests can replace the sampled ID,
and queued or gathered sends do not publish one.

With both checks enabled, the initiator also samples the oldest outstanding
[body delivery](rdma-capacity.md#large-payload-admission-and-cleanup) on
each active QP during the same pass. A missing receipt can leave the source
charged to that QP even after its descriptor SEND completes and the
application waiter disappears. New traffic may then prefer other paths.
Seeing the same delivery ID twice prompts a bootstrap membership query with
the same 5–15 ms initial delay. The watcher rechecks the delivery before
and after the query. A receipt clears that reason to act on a late reply.
Presence ends the check for this delivery. Later loss may still need other
transport activity, periodic probes or the delivery cleanup deadline to
surface. A slow transfer alone neither demotes the path nor changes the
[source release rules](safe-boundaries.md#large-payload-source-ownership).

The poller waits for progress on each stalled clock before starting
recovery. A new READ cannot clear a stall by increasing the time allowance.
Detection itself posts no extra WR to a potentially full SQ. Restoration
requires a full stable interval and, when RPC probes are enabled, two
successful [physical challenges](#periodic-connection-probes) on this QP
without an intervening failure. Another stall during verification invalidates
the earlier results and keeps the QP suspect.

After progress resumes, recovery checks start after a jittered 5–15 ms
delay, use at most 50 ms per attempt and back off on failure. They defer
when the DATA window is full, ingress is busy or local SEND pacing would
exceed the budget. These checks are advisory. A racing sender can still
consume the last credit before submission. Overload and rate limiting
defer verification without erasing an earlier success. Up to four checks
can run per device. They share a per-QP lock with periodic probes and
never count as periodic strikes. The independent READ watchdog, transport
errors and periodic timeout threshold continue to govern hard failure and
replacement. A replacement QP can carry a late reply. A request that the
transport accepted may still time out if its reply never arrives.

## Periodic connection probes

Both clients and servers periodically probe active QPs in both directions.
Each probe uses the selected RDMA socket without retries. The
[`RdmaService/probe`](builtin-services.md#health-probe) RPC carries a nonce and
eight bytes of immutable read space.
The receiver performs `Context::remote_read` on the same connection and returns
both the RPC nonce and the value read. Success requires both values to match,
including the normal post-READ source-request validation. Probes from both ends
therefore exercise RPC and RDMA READ in both directions.

Each peer sets its own schedule and thresholds in `SocketPoolConfig.rdma.probe`.

| Setting | Default | Purpose |
|---|---:|---|
| `stall_timeout` | `3ms` | Base interval without progress for [fast detection](#fast-stall-detection). Zero disables fast detection and recovery checks. |
| `interval` | `1m` | Base delay before the first round and after each completed round, with 0.5–1.5× jitter. Zero disables periodic and recovery RPC probes. Passive monitoring can still run. |
| `timeout` | `1s` | Total budget for one probe's RPC and remote READ checks. Must be positive when enabled. |
| `max_consecutive_timeouts` | 3 | Consecutive timed-out probes before closing the connection. Must be positive when enabled. |

Rounds run sequentially, with a fresh jittered delay before each one.
Within a round, probes run concurrently across QPs. Periodic and recovery
probes share a per-QP lock. Each `conn_id` has its own timeout count.

| Periodic probe result | Effect on this QP |
|---|---|
| `Timeout` or `RdmaReadTimeout` | Mark suspect and increment the consecutive timeout count. |
| Other error, including `Overloaded` | Reset the count and preserve suspicion. Ordinary handler admission can reject a probe or its reverse validation RPC. |
| Success | Reset the count and clear probe suspicion. An independent [progress stall](#fast-stall-detection) can still lower preference. |

Reaching the threshold fails the socket and its path-local waiters.
The poller starts normal QP teardown. The initiator restores the original
group's [connection targets](#connection-targets) using the shared
[retry policy](#acquisition-repair-and-backoff).

The acceptor does not have the initiator's bootstrap address group. When it
closes an inbound connection, the original initiator detects that closure
through a retirement notice, its probes or transport errors and rebuilds
the connection. An inbound NIC address never establishes peer identity.
Without a surviving path for notification or local detection, an idle peer
with probes disabled may need another application call. A full DATA window
can also block new SENDs after all posted work has completed. If no new
join is attempted and the [bootstrap check](#fast-stall-detection) cannot
confirm a loss, detection may depend on periodic probes.

Timeouts accumulate across scheduled rounds, not three immediate attempts.
With defaults, persistent probe timeouts normally close a connection after
roughly three minutes. Existing verbs failures and the independent
`remote_memory.read_timeout` can close it sooner. Probe failure never
replays an application RPC already accepted by the transport.

The probe timer retains only a weak `State` reference while sleeping. Pool
shutdown cancels in-flight probes and reconnect tasks. Posted READs keep
their memory and permits through [settlement](safe-boundaries.md#completion-and-destination-ownership).

<a id="参数协商与验证"></a>

## Parameter negotiation and validation

The initiator combines its device-clamped limits `L` with the acceptor's
advertised limits `R`.

```text
send = min(L.max_send_wr, R.max_recv_wr)
recv = min(L.max_recv_wr, R.max_send_wr)
ring = min(L.recv_queue_len, R.recv_queue_len, send, recv)
message = min(L.max_msg_size, R.max_msg_size)
body_bytes = min(L.max_body_bytes, R.max_body_bytes)
```

`PrepareConnectionRequest.limits` carries these resolved values. The acceptor
negotiates again against current capabilities and returns its actual limits.
The initiator requires reversed send/receive limits and identical ring,
inline-frame and encoded-body limits. If a capability change alters
these negotiated values, the initiator rolls back setup.

| Field | Validation and meaning |
|---|---|
| `recv_queue_len` | At least 2 and no greater than either negotiated WR direction. The derived SEND window is defined in [capacity](rdma-capacity.md#completion-credit-budget). |
| `max_msg_size` | Complete inline frame limit and requested receive-buffer size before [pool rounding](rdma-capacity.md#completion-credit-budget). Defaults to 256 KiB. Must be at least 16 KiB and less than 64 MiB. |
| `max_body_bytes` | Inclusive limit on encoded payload bytes. A positive value must cover `max_msg_size` and can reach 4 GiB (4,294,967,296 bytes). Defaults to 4 GiB on 64-bit hosts and 64 MiB on 32-bit hosts. Zero enables inline frames only. |
| `qp_num`, `psn` | Both fit in 24 bits. QPN must be nonzero. PSN is randomized per QP and may be zero. |
| `registration_domain` | Nonzero identifier of the endpoint's registration domain in the peer process. Reusing attachment keys requires the same remote domain and port. |
| `bandwidth_bps` | Optional physical port speed in bits/s, sampled at bootstrap for [route selection](#routing-within-a-session). |
| `port_num`, `gid_index` | Ports start at 1. The response must match the requested port and GID index. |
| `link_layer`, `lid`, `gid` | Link layers must match. IB requires a unicast LID and allows a zero GID. RoCE requires a nonzero unicast GID. |
| `active_mtu` | Use the smaller of the peers' verbs MTUs (256–4096 bytes). |
| `rd_atomic_cap` | Both peers advertise 1–16. The smaller value sets both `max_rd_atomic` and `max_dest_rd_atomic`. |
| `traffic_class` | RoCE GRH traffic class. The initiator selects the value for both ends. |
| `service_level` | Native InfiniBand SL, 0–15. The initiator selects the value for both ends. |
| `attempt_id`, `accepted_connection_id` | Both IDs must be nonzero and the reply must match the attempt. Together they identify an accepted connection. |

During the transition to RTR, both peers program the
[selected QoS](#request-level-rdma-qos) in the QP address vector. Native
InfiniBand uses `service_level` (0–15). RoCE uses `traffic_class`, the full
DSCP/ECN byte (0–255). Each path ignores the other field. Priority and
bandwidth depend on NIC and switch configuration.

Bootstrap v12 requires support for [source read credits](rdma-capacity.md#nic-limits)
and [managed callback routing](#logical-sessions). Every prepare request
includes `service_level`. Upgrade the RDMA server and initiators, including
`ruapcd`, together.

`max_body_bytes` counts only encoded payload bytes. The inline limit
`max_msg_size` counts the full frame, including metadata and any transfer
descriptors. An advertisement omits `max_body_bytes` when zero. A missing
field or an explicit zero on either peer selects inline-only transfer in
both directions.

Each peer sets its own
[`max_inflight_large_bytes` budget](rdma-capacity.md#large-payload-admission-and-cleanup),
SGE limits, inline SEND capacity, P_Key index, selective signaling,
transport ACK timeout, retry count and CQ settings. The defaults
(`ack_timeout = 18`, `retry_count = 6`) request a nominal ACK timeout of
about 1.07 s and allow six transport retries. These settings do not bound
the elapsed time until the provider reports a SEND failure.

Lease IDs identify lifecycle operations. Bootstrap assumes a trusted control plane.

<a id="lease-状态与期限"></a>

## Lease states and deadlines

`peers.connect_lease` defaults to `30s` and must be at least `15s`.
The acceptor starts a separate lease for each prepared connection. The first
successful receive permits physical sends and keeps the lease in place.
The acceptor retires the lease only when `activate_path` succeeds. Expiry
closes the prepared QP. A later receive cannot revive it. A matching cancel
closes a still-leased connection. Duplicate, unmatched and post-activation
cancels have no effect. A live duplicate prepare attempt ID is rejected.

The initiator abandons a handshake if local connection and registration
take more than half its configured lease duration, measured from sending
prepare. This leaves time for the physical activation round trip.

The acceptor also keeps a weak reference to the session for one lease
duration from the start of the opening batch. Further prepares cannot
extend this window. Expiry of the batch record leaves existing QPs and
their individual leases intact. Later joins use the server-issued token.

A sweeper runs every `clamp(connect_lease / 4, 100ms, 1s)` to reclaim
expired leases and expired or unused batch records. The acceptor also checks
expiry when processing prepares, receives and activations. A prepared QP
whose lease has expired cannot authorize a join even before the next sweep.

<a id="期限回滚与发布"></a>

## Deadlines, rollback, and publication

The foreground deadline bounds a caller's wait for a suitable path. The
controller uses its own bootstrap client budgets (default five seconds each
for acquisition and response). Timing out a caller leaves shared handshakes
and pending repairs running. Pool shutdown cancels the controller.

Once prepare returns a valid lease, `BootstrapRollback` owns cleanup through
publication. Before local registration it sends a best-effort
`cancel_connection`. After registration it closes the local QP and requests
a zero-grace `drain_path` over bootstrap, naming the session token and
accepted connection ID. This also covers a lost activation reply after the
acceptor has already retired the lease. A lost prepare reply leaves the
acceptor's finite lease responsible for reclamation.

A batch can publish a new session only over the generation it observed
at launch. A late reply cannot reclaim the peer even if the replacement
has since lost all its paths. Under the membership lock the session
rechecks the verified candidate, slot and any incumbent before
disarming rollback. It publishes the new routes before closing admission
on the old path. After releasing both locks the controller wakes callers
and waits for senders already inside the old path's submission gate.
A failed sender can therefore detach without waiting for the drain.

Detaching an active outbound path publishes its ID with the remaining
members. The controller observes the loss even if its notification arrives
late. A planned drain leaves no new loss to repair.

<a id="日志定位"></a>

## Diagnostics

With an `EnvFilter` tracing subscriber, use `RUST_LOG=ruapc::rdma=debug`.
Correlate bootstrap by `attempt_id`, then poller events by each side's `conn_id`
and `local_qp`. Connection IDs differ between peers; prepare's
`accepted_connection_id` belongs to the acceptor.

| Span or message | Useful evidence |
|---|---|
| `rdma_connect` | Peer, attempt, both device/port/GID selections, QPs, local connection ID. |
| `rdma.accept.prepare` | Same attempt ID, acceptor device, remote QP. |
| `RDMA local endpoint prepared` | Complete endpoint and negotiated config: MTU, PSN, READ cap, queue sizes. |
| `RDMA connection attempt failed` | `error_kind`, stage context, `elapsed_ms`; discovery errors include peer and stage. |
| `ibv_modify_qp failed` | RESET→INIT / INIT→RTR / RTR→RTS stage, target state, attribute mask, provider errno, connection parameters. |
| `RDMA connection established; awaiting publication` | Both QPs reached RTS and registered; reachability is still unproven. |
| `RDMA accepted connection activated after verification` | The acceptor processed the physical activation RPC and retired the lease. |
| `RDMA stripe verified and published` | The initiator received the activation reply and made this QP available to callers. |
| `RDMA replacement verified and published` | The new QP is active and the old QP is draining. |
| `RDMA replacement discarded; previous stripe is no longer active` | Peer and old/new connection IDs; a concurrent failure removed the victim, so the unpublished replacement rolls back. |
| `RDMA accept lease expired before activation` | The acceptor did not complete activation of this QP before its lease elapsed. |
| `RDMA work completion failed; closing connection` | Connection, QP, path, WR ID, status, `vendor_err`; activation may expose reachability failure. |
| `RDMA progress stalled, avoiding path` | Local QP, connection and stalled signal (Send, Read or Ack). |
| `RDMA progress restored` | Local QP and connection that completed recovery. |
| `RDMA connection probe failed` | Connection, NIC pair, error and consecutive-timeout count. Non-timeout errors interrupt the count. |
| `RDMA connection probe timeout threshold reached; closing connection` | Connection, NIC pair and timeout count that triggered closure. |
| `rdma_bootstrap_cancel` | Rollback of an unpublished connection. A still-leased QP expires if cleanup fails. |

Stage wrappers preserve `ErrorKind`; verbs errors retain their `RdmaError`
category, and insufficient CQ capacity reports `Overloaded`. Find the first
stage/completion failure before examining later closure and lease logs;
subsequent flush completions do not repeat the error. Completion identity and
release authority are documented in [WRIDs](wrid.md).
