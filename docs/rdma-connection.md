# RDMA connection establishment

<a id="rdma-连接建立"></a>

RuaPC discovers devices and exchanges QP parameters through `RdmaService`
RPCs over the endpoint's declared bootstrap transport (`tcp+rdma`, `ws+rdma`,
or `http+rdma`), then activates the connection through the RDMA data plane.
A peer is identified by that bootstrap transport and its complete normalized
group of bootstrap addresses. Each connection stripe chooses its own local and
remote device, port, and GID. Discovery caches, acquisition locks, path
failures and stripes belong to that full group, independently of which address
answered a bootstrap RPC. Different or overlapping groups are not
automatically merged.

Callers declare all group addresses equivalent. They must reach one server
`State` with shared opening batches and lease records. Bootstrap does not
negotiate an instance ID to verify this. A later RPC or rollback can use
another group address. See [endpoint identity and strings](endpoints.md).

This page owns bootstrap, path selection, negotiation, peer maintenance, and
connection health probes.
See the [built-in method catalog](builtin-services.md#connection-bootstrap),
[capacity budgets](rdma-capacity.md), and [poller routing](qp-registry.md) for
the adjacent contracts.

## Logical sessions

One logical connection (a session) groups the physical QP pairs for a peer.
By default the client targets one QP per compatible remote NIC and spreads
these QPs across its local NICs. It starts up to eight handshakes concurrently.
The first verified path can serve requests while the others finish. See
[path policy and maintenance](#path-policy-and-maintenance) for examples.

The initial prepares all carry `OpenBatch(id)` with the same nonzero
128-bit random ID chosen by the initiator. Each QP has its own `attempt_id`.
The acceptor coalesces the batch in its pool and issues a distinct nonzero
128-bit random session token. The initiator binds the batch to one local
session and requires every successful prepare to return the same token.

As soon as the initiator has bound the session, newly launched prepares
use `Join(token)`, even during the initial fill. A join requires
a live inbound member in the accepting pool. A draining member still
qualifies, as does a prepared member with an unexpired lease. Once the
acceptor issues the first lease, the same rule applies to later prepares
in the opening batch. The pool rechecks membership when issuing each lease.
A failed join never opens a session implicitly. Closing the last member ends
that generation. The next open assigns new identities on both ends, even
when an old handler still owns a socket.

The token is private to bootstrap. It identifies a session within a trusted
control plane and does not establish endpoint equivalence. Each side allocates
a process-local session ID and a separate connection ID per physical QP.
Ordinary messages belong to the receiving QP's session. Physical control
messages carry a distinct wire binding. The receiver constructs either a
session context with a weak ingress path hint or a physical control context.
A session handler can keep its context across retirement of its ingress QP.
The hint retains the original registration domain and port for later READs.
The context supplies the binding for reverse calls and replies. Waiters use
the local identity associated with that binding. See
[route binding](safe-boundaries.md#routes-belong-to-the-requests-connection).

An application request, its reverse calls and its response can use different
active QPs. Both directions prefer paths without recent probe timeouts or
progress stalls. Among paths of equal health, selection compares the
number of queued SENDs, whether the QP or device has run out of READ
credits, estimated transfer time, then the higher of SEND window and
READ queue utilization. Ties rotate. A verified idle path can win without
examining the remaining members.

For the time estimate, the sender counts bytes held by large payload
offers. The reader estimates bytes in active READ plans while its READ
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
byte count. Sampling consumes no credits or bandwidth. Admission still
charges the full transfer on the selected port. Cancelling a READ can remove its byte estimate,
while its posted WRs still retain credits until settlement. See
[capacity](rdma-capacity.md) for the admission and completion rules.

A new QP can return a response for an older request in its session.
[Progress monitoring](#fast-stall-detection) can move new work away from a
stalled member before a transport failure or a periodic probe timeout.

The Linux [RDMA manager](rdma-manager.md) first groups session members by
NIC pair and remote registration domain. It partitions each group in
registration order when multiple traffic classes have submitted work there
in the last four milliseconds. The classes are ordinary RPCs, requests with
read sources and requests with write targets. A request with both belongs
to the last class. Four matching QPs and three active classes give a
1 / 1 / 2 split. The manager selects verified healthy members using SEND
queue depth, directional bytes in flight and window pressure. Write
targets also consider READ queue availability.
If the preferred class is busy and the pool chose a healthy idle path, it
keeps the pool's choice. A single class, too few members, an unavailable
group or a retry avoiding a failed NIC also preserves ordinary selection.
The [device window](rdma-manager.md#capacity) uses separate congestion
signals shared across QPs.

Grouped submissions use the `PreferRdmaIngress` flag to ask the peer to
send replies and reverse calls on the ingress QP while it remains healthy.
Session binding and failover still apply.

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
sets `PreferRdmaIngress` on new session requests and on requests moved
from a failed QP's software queue. This reduces the chance of sending
the response down a path that only the requester knows has failed.
A lost acknowledgement leaves the preference in effect for that session.
An unhealthy ingress still allows another path.

The initiator schedules background repair even with both periodic tasks
disabled. Failed attempts and failed activations use backoff.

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
requires the original source future to export READ regions and account for
bandwidth on that port. A change of device rechecks local registration of
direct write destinations. The advertised write length stays the same.
Managed requests holding a per-device scheduling reservation need a sibling
on that device. The re-encoded frame must fit the new QP's inline limit.
If handoff fails, only that request's waiter receives the error. Physical
controls including large-payload offers stay path-bound.

An ordinary inline reply in the failed QP's software queues can also
move. The task forwards the encoded result without invoking the handler
again. Queued replies carry the peer's message ID and no local deadline,
so recovery takes only immediately available submission capacity. The
peer's original waiter and deadline still govern delivery. A reply can
be lost if no active sibling can accept it immediately.

<a id="模块职责"></a>

## Implementation map

Paths are relative to the repository root.

| Module | Responsibility |
|---|---|
| `ruapc/src/rdma/rdma_service.rs` | Connection bootstrap, payload-transfer and health-probe RPCs and types, protocol version, connectable-device advertisements. |
| `ruapc/src/rdma/rdma_socket.rs` | Physical connection ownership, path ranking and RPC bindings. |
| `ruapc/src/rdma/rdma_socket/lifecycle.rs` | Activation, session admission during drain, path withdrawal and shutdown. |
| `ruapc/src/rdma/rdma_socket/send.rs` | Bandwidth reservation, posting, queueing and resuming unposted frames. |
| `ruapc/src/rdma/session.rs` | Logical connection identity, membership, path retirement and response routing. |
| `ruapc/src/rdma/session/pending.rs` | Recovery of unposted session requests and replies on hard closure. |
| `ruapc/src/rdma/endpoint.rs` | Wire types, endpoint validation, directional negotiation, prepare-response validation. |
| `ruapc-rdma-policy/src/lib.rs` | Filter and rank paths using load snapshots and caller-supplied random draws. |
| `ruapc-rdma-policy/src/coverage.rs` | Choose the next action to meet per-NIC coverage and connection targets. |
| `ruapc-rdma-policy/src/assignment.rs` | Assign new paths across the eligible topology. |
| `ruapc-rdma-policy/src/rebalance.rs` | Choose a lower-load replacement. |
| `ruapc/src/rdma/rdma_socket_pool/placement.rs` | Enumerate usable NIC pairs, match GIDs and gather live load and failure information. |
| `ruapc/src/rdma_report.rs` | Path report and device load types for the runtime and diagnostics. |
| `ruapc/src/rdma/rdma_socket_pool/report.rs` | Collect live device, CQ and peer information for a report. |
| `ruapc/src/rdma/rdma_socket_pool/connect.rs` | Discovery cache, physical verification, path failover and publication. |
| `ruapc/src/rdma/rdma_socket_pool/slots.rs` | Per-NIC slot reservations and attempt identity. |
| `ruapc/src/rdma/rdma_socket_pool/handshake.rs` | Shared session identity for a batch, individual outbound handshakes and rollback until publication. |
| `ruapc/src/rdma/rdma_socket_pool/setup.rs` | Shared negotiation, poller/QP creation, endpoint generation, connection and registration. |
| `ruapc/src/rdma/rdma_socket_pool/accept.rs` | Coalesce opening batches, prepare and activate inbound QPs, cancel and expire leases. |
| `ruapc/src/rdma/probe.rs` | Client health-check round trip, RPC and READ nonce verification, per-probe deadline. |
| `ruapc/src/rdma/poller/progress.rs` | Sample posted work, detect stalls and restore path preference. |
| `ruapc/src/rdma/rdma_socket_pool/probe.rs` | Periodic checks, recovery challenges, timeout counts and reconnect scheduling. |
| `ruapc/src/rdma/rdma_socket_pool/reconcile.rs` | Parallel placement, coverage, target counts and retry backoff. |
| `ruapc/src/rdma/rdma_socket_pool/controller.rs` | Per-address-group ownership of connection acquisition, replenishment and migration. |
| `ruapc/src/rdma/rdma_socket_pool/peer.rs` | Group state, connection identity checks and recovery intent synchronized with publication. |
| `ruapc/src/rdma/rdma_socket_pool/maintenance.rs` | Local port health checks, idle-peer eviction, rebalancing and drain deadlines. |
| `ruapc-rdma/src/verbs/qp_connection.rs`, `ruapc-rdma/src/verbs/queue_pair.rs` | Verbs parameter validation and RESET → INIT → RTR → RTS transitions. |
| `ruapc/src/rdma/poller/conn.rs` | Receive authorization during setup, completion handling and failure detection. |

<a id="完整时序"></a>

## Establishment and activation

Discovery must return bootstrap protocol version **6**. The controller
negotiates queue and message limits separately for each candidate.
A successful prepare means that the acceptor brought its QP to RTS,
posted receives, registered the QP with a poller and granted a lease.
The initiator validates the response, connects and registers its own QP,
then verifies the path over RDMA. RTS alone provides no delivery evidence.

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
    W->>C: Acquire for the endpoint group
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
traffic and large-payload offers during that period. The
[`activate_path` RPC](builtin-services.md#session-maintenance) uses the
candidate's own DATA SEND window in each direction. The acceptor activates
the path when handling the request. The initiator publishes the path only
after a successful reply on that QP and a final local health check.

For an addition, including repair after a hard failure, the activation
round trip has a one-second limit. A planned replacement also exercises
a reverse READ before activation while the incumbent continues serving
requests. See [replacement and drain](#replacement-and-drain).

<a id="路径策略与维护"></a>

## Path policy and maintenance

### Connection targets

Configure the initiating pool through `SocketPoolConfig.rdma`.

| Setting | Default | Purpose |
|---|---:|---|
| `peers.connections_per_remote_nic` | 1 | Desired number of active connections per compatible remote NIC. Zero disables the per-NIC target. |
| `peers.connections_per_peer` | 1 | Additional floor on the group's total active count. Must be positive. |
| `peers.preconnect_max_per_peer` | `u32::MAX` | Active connection cap for the group. Must cover the total floor. |
| `maintenance.interval_ms` | 5000 | Base interval for periodic upkeep and rebalancing. Zero disables both. |
| `maintenance.rebalance_threshold` | 2 | Minimum device load improvement for an optional migration outside a session-balancing sequence. |
| `maintenance.drain_timeout_ms` | 10000 | Maximum local drain duration, including notice delivery, retries and outstanding work. |

For `N` compatible remote NICs, the desired count when all are reachable is

```text
min(preconnect_max_per_peer, max(connections_per_peer, N * connections_per_remote_nic))
```

The controller fills the least-covered remote NICs first, then adds paths
as needed to meet the total floor. A remote NIC that cannot be reached can
leave coverage incomplete even when the total floor is met. CQ capacity
and [receive-ring memory](rdma-capacity.md#completion-credit-budget) can
also limit the number of QPs. A planned replacement temporarily needs one
extra QP during setup and drain.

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
once across all its ports and GIDs. It is eligible if at least one local
pair has usable ports, compatible link layers, negotiable limits and any
required domain match. Ethernet requires matching GID types on both ends,
so a RoCE v1 GID cannot pair with a RoCE v2 GID.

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
4. Launch only as many connections as the free handshake slots allow.
   Reserve each chosen path until its attempt fails or the controller
   publishes the QP. Each publication can serve requests immediately.
   Recompute the plan as slots become free.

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

One controller per complete endpoint group owns acquisition, replenishment
and migration. Requests select an existing QP from a lock-free snapshot.
After a miss, callers with the same placement preference share a pending
acquisition. Each successful publication wakes waiting callers, including
those whose commands are still queued. They can immediately select a
suitable path. If a retry would avoid every advertised remote NIC, it
can reuse a healthy path while other handshakes are pending. Each caller
can leave at its own deadline.

Each outbound path has a slot identified by its remote device and a
zero-based ordinal within the group. An addition reserves one vacant slot
and one NIC pair. The controller matches completions by `attempt_id` even
when several slots use the same ports and GIDs. It rechecks the session
and slot before publication. A migration on the same remote device keeps
the slot and checks the identity of the incumbent.

The controller keeps up to eight additions in flight or stages a single
replacement. Completing any attempt frees room to start the next one.
It continues the remaining handshakes even if all
original callers leave. A partial fill stays pending while the peer is
desired. Hard failure closes the QP to new work immediately and wakes the
controller to recompute the missing paths. It interrupts a pending
replacement so repairs can start immediately. If the last member closes
while other prepares are still waiting, the controller cancels the stale
attempts and opens a new generation without waiting for their deadlines.
Losing a verified path keeps an idle group eligible for repair until the
targets recover. An unfinished drain also keeps the group eligible.

The acceptor can revoke the last lease while another prepare is in
flight. If a prepare reports a closed connection before any member is
available, other outstanding prepares can still publish. The controller
retries setup once in the same pass, joining as soon as a sibling
publishes or reopening when all outstanding prepares have failed. This retry applies only
to connection setup.

The controller caches device advertisements for 30 seconds. A prepare RPC
failure, invalid prepare response or path enumeration failure invalidates
the cache. Retry scope depends on the failure.

| Failure | Controller behavior |
|---|---|
| Local CQ reservation refused | Try another device or a pair that may need fewer CQ entries on the same device. |
| Other local setup or registration failure | Stop starting new attempts in the pass. Pace background retries separately, leaving the remote NIC and foreground acquisition unpenalized. |
| Acceptor returns `Overloaded` during prepare | Defer every route to that remote NIC until its retry timer expires. Other NICs may still have capacity. |
| Local QP connection failure, activation timeout or transport error on an addition | Prefer another pair. A failed pair is removed from this round and penalized for 30 seconds. Later rounds can fall back to it. |
| Remote target exhausted | Back off that NIC. Both coverage and total-count fills can continue on other NICs. |
| Discovery failure or exhaustion of remote routes with no surviving path | Back off the group. Existing paths remain available during discovery backoff. |

Backoff starts at 100 ms and doubles to 25.6 s, with up to 50% additional
jitter. The first exhaustion of a NIC starts its timer immediately.
Concurrent failures on that NIC count once per round. If another handshake
is still pending when the timer expires, the controller can retry the
NIC once in the same pass. It reconsiders every compatible local route
that still has capacity. A late failure from the previous round cannot
penalize the new one. When no handshake remains, the pass ends immediately.
A successful connection clears backoff unless that round exhausted the
NIC's routes and left the fill incomplete. Discarding
a replacement because the session or incumbent changed leaves the target's
retry history intact.

If the last verified path fails while every compatible NIC is in backoff
from earlier fills, recovery can try the NIC with the earliest retry time
immediately. Group backoff still applies if recovery fails. When a cold
retry reaches the end of group backoff before any NIC timer expires,
the controller also tries the earliest NIC.

Periodic maintenance starts on use with 0.5–1.5× interval jitter. An
independent task refreshes device properties every 15 seconds. Maintenance
fails connections on unusable local ports and skips busy groups for
replenishment and migration. It queues work for each idle controller,
so a slow handshake cannot delay the next port check. It considers peers with active or draining
connections, recent use within 60 seconds, or pending recovery from verified
path loss. An incomplete initial fill alone allows idle eviction.
Initial connection attempts, repairs and the independent
[health probes](#periodic-connection-probes) can run with periodic
maintenance disabled.

### Replacement and drain

At the active cap, the controller can restore missing remote coverage by
replacing a path to an ineligible NIC or a NIC with at least two more
connections than the target. It scores candidates against the paths that
would remain. A cap below the full target can leave some NICs uncovered.

Each maintenance pass considers one group for rebalancing. Optional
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
the replacement and withdrawing the old QP. Failed verification or activation
rolls back the candidate alone. For coverage, a probe timeout or transport
failure penalizes the pair and allows another pair to the same remote NIC.
Probe overload, local allocation failure and a failed replacement activation
end that attempt without penalizing the pair.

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

Use `State::rdma_path_report()` to check the actual distribution. For the
endpoint group, count healthy `Active` outbound paths by local and remote
device. The report includes draining paths and prepared inbound QPs.
Each entry shows the NIC pair, direction, QP number, local `session_id`,
phase and `suspect` status. Outbound entries also include `slot`. A draining
QP can share its slot with its active replacement.
A healthy QP can be suspect due to a periodic timeout, a progress stall or
both. `stalled` includes recovery verification. `stall_count` counts separate
stall episodes over this QP's lifetime, including the current episode.
`pending_fill_peers` lists peers filling their connection targets or
waiting for a retry, including during the first batch.
`recovering_peers` lists peers that lost a verified path until their replacements
are verified and meet the targets. Servers access the report through
`Server::state()`. CQ fields are described in
[capacity introspection](rdma-capacity.md#introspection-and-implementation).
The [implementation map](#implementation-map) separates policy decisions from
connection setup and reporting.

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
  alone has no timer.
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

If the pool snapshot points to a stalled or retired member, selection
checks the same session for newly activated siblings. After a SEND failure,
retries prefer a different remote NIC. If that preference would select a
stalled QP while a healthy sibling exists on the original NIC, the retry
uses that sibling without spending another attempt.

Replies and READs waiting for their first post can move within their deadlines.
If all paths are suspect the session can still use them. Physical control
traffic stays pinned. A stall alone leaves accepted sends on their QP.
Only [hard closure](#unposted-requests-on-a-failed-qp) transfers unposted
requests. After the first accepted READ, the entire plan stays there. A stall
leaves session waiters, DMA ownership and credit accounting intact.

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

Both clients and servers periodically probe each published outbound connection
and each activated inbound connection. A probe uses that exact RDMA socket;
it does not acquire another stripe or retry the request. The
[`RdmaService/probe`](builtin-services.md#health-probe) RPC carries a nonce and
eight bytes of immutable read space.
The receiver performs `Context::remote_read` on the same connection and returns
both the RPC nonce and the value read. Success requires both values to match,
including the normal post-READ source-request validation. Probes from both ends
therefore exercise RPC and RDMA READ in both directions.

These settings are under `SocketPoolConfig.rdma.probe` and apply locally;
the peers may configure different schedules and thresholds.

| Setting | Default | Purpose |
|---|---:|---|
| `stall_timeout_ms` | 3 | Base interval without progress for [fast detection](#fast-stall-detection). Zero disables fast detection and recovery checks. |
| `interval_ms` | 60000 | Base delay before the first round and after each completed round, with 0.5–1.5× jitter. Zero disables periodic and recovery RPC probes. Passive monitoring can still run. |
| `timeout_ms` | 1000 | Total budget for one probe's RPC and remote READ checks; must be nonzero when enabled. |
| `max_consecutive_timeouts` | 3 | Consecutive timed-out probes before closing the connection; must be nonzero when enabled. |

Each pool draws a new randomized delay for the first round and every later
round, spreading clients that start together. Rounds do not overlap or catch
up after a slow check. Connections are probed concurrently within a round,
so one unresponsive connection does not serialize checks of the others. A
connection has at most one probe in flight. Timeout counts belong to its process-unique `conn_id` and
never carry over to a replacement. `Timeout` and `RdmaReadTimeout` count toward
the threshold. A timeout immediately demotes the path to suspect. A successful
periodic probe clears that suspicion and the count. An independent progress
stall can still keep the path suspect. A non-timeout error
interrupts the consecutive-timeout sequence and preserves any suspect status. In particular, `Overloaded` and local allocation failures do not count
as connection timeouts. Internal RPCs use ordinary handler admission, so load
can reject a probe or its reverse source-validation RPC.

Reaching the threshold marks that socket failed and immediately fails its
path-local RPC waiters. The poller performs normal QP teardown. The initiator queues
background replenishment for the original address group under its connection
lock, preserving compatible-NIC coverage and the total connection target.
With `peers.connections_per_remote_nic = 0` the controller still restores
the configured `peers.connections_per_peer` floor.
Reconnection uses the shared [background retry policy](#path-policy-and-maintenance).

The acceptor does not have the initiator's bootstrap address group. When it
closes an inbound connection, the original initiator detects that closure
through a retirement notice, its probes or transport errors and rebuilds
the connection. An inbound NIC address never establishes peer identity.
Without a surviving path for notification or local detection, an idle peer
with probes disabled may need another application call.

Timeouts accumulate across scheduled rounds, not three immediate attempts.
With defaults, persistent probe timeouts normally close a connection after
roughly three minutes. Existing verbs failures and the independent
`remote_memory.read_timeout_ms` can close it sooner. Probe failure never
replays an application RPC already accepted by the transport.

The probe timer retains only a weak `State` reference while sleeping. Pool
shutdown cancels in-flight probes and reconnect tasks. Probe timeout or
cancellation does not release posted READ memory or permits early; the usual
[completion and source-lifetime rules](safe-boundaries.md) still apply.

<a id="参数协商与验证"></a>

## Parameter negotiation and validation

Let `L` be the initiator's configured limits clamped to device capabilities,
and `R` the acceptor advertisement. From the initiator's perspective:

```text
send = min(L.max_send_wr, R.max_recv_wr)
recv = min(L.max_recv_wr, R.max_send_wr)
ring = min(L.recv_queue_len, R.recv_queue_len, send, recv)
message = min(L.max_msg_size, R.max_msg_size)
large_message = min(L.max_large_msg_size, R.max_large_msg_size)
```

`PrepareConnectionRequest.limits` carries these resolved values. The acceptor
negotiates again against current capabilities and returns its actual limits.
The initiator requires reversed send/receive limits and identical ring,
inline-message, and large-message limits. Capabilities changing after discovery
therefore fail and roll back setup rather than produce incompatible peers.

| Field | Validation and meaning |
|---|---|
| `recv_queue_len` | At least 2 and no greater than either negotiated WR direction. The derived SEND window is defined in [capacity](rdma-capacity.md#completion-credit-budget). |
| `max_msg_size` | Complete inline frame limit and each posted receive-buffer size. At least 16 KiB and less than 64 MiB; local default 256 KiB. |
| `max_large_msg_size` | Complete serialized-message limit, including metadata and framing. Local default 64 MiB minus one byte, the largest shared frame. Zero disables large payloads; otherwise it must cover `max_msg_size` and be less than 64 MiB. Registered storage may round up to the maximum single pool allocation of 64 MiB. |
| `qp_num`, `psn` | 24 bits; QPN must be nonzero. PSN is randomized per QP and may be zero. |
| `registration_domain` | Nonzero process-local identifier of the registration domain backing this endpoint. Sibling paths compare the peer's identifier before reusing attachment keys. |
| `port_num`, `gid_index` | Ports start at 1; the response must match the requested port and GID index. |
| `link_layer`, `lid`, `gid` | Link layers must match. IB uses a unicast LID and may omit GID; RoCE requires a nonzero unicast GID. |
| `active_mtu` | One of the verbs MTUs, 256–4096 bytes; use the smaller peer value. |
| `rd_atomic_cap` | 1–16; the smaller peer value configures both `max_rd_atomic` and `max_dest_rd_atomic`. |
| `traffic_class` | Chosen by the initiator and reused by the acceptor. |
| `attempt_id`, `accepted_connection_id` | Nonzero; the response attempt must match. Together they identify an accepted connection. |

`max_large_msg_size` is an optional named MessagePack field. It defaults
to zero when missing, and zero is omitted. Zero selects inline-only operation. The local
[`max_inflight_large_bytes` budget](rdma-capacity.md#large-payload-admission-and-cleanup)
is not negotiated. SGE limits, inline SEND capacity, P_Key index, selective
signaling, transport ACK timeout and retry count, and CQ settings also remain
local; CQs are shared by device shards. The default `ack_timeout` of 18 with
`retry_count` 6 makes a SEND on an unreachable path fail after about 7.5 s.

Lease IDs identify lifecycle operations, not authentication credentials.
Bootstrap assumes a trusted control plane.

<a id="lease-状态与期限"></a>

## Lease states and deadlines

`peers.connect_lease_ms` defaults to 30000 ms and must be at least 15000 ms.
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

A sweeper runs every `clamp(connect_lease_ms / 4, 100ms, 1s)` to reclaim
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

The controller disarms rollback and makes each verified member routable
before publishing the active snapshot. It then wakes waiters without waiting
for any other handshakes. A concurrent failure either prevents publication
or wakes the controller to repair the newly published member.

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
