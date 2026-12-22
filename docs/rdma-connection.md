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

Callers declare all group addresses equivalent: they must reach one server
`State`, including shared prepare/cancel lease records. Bootstrap does
not negotiate an instance ID to verify this. A later RPC or rollback can use
another group address. See [endpoint identity and strings](endpoints.md).

This page owns bootstrap, path selection, negotiation, peer maintenance, and
connection health probes.
See the [built-in method catalog](builtin-services.md#connection-bootstrap),
[capacity budgets](rdma-capacity.md), and [poller routing](qp-registry.md) for
the adjacent contracts.

## Logical sessions

An RDMA peer uses one logical connection (a session) with multiple physical
QP pairs. The first prepare sends `Open`. The acceptor returns a fresh nonzero
128-bit random token. Subsequent prepares for the same endpoint send
`Join(token)` and must receive the same token back. The acceptor requires a
live inbound member in its own pool. Planned migrations use
`StageReplacement(token)` to lease a candidate for a physical probe before
publishing it. A draining member can still authorize a join.
A prepared member can authorize a join until its activation lease
expires. A failed join never opens a session implicitly.
Closing the last member ends that generation. The next open assigns new
identities on both ends, even when an old handler still owns a socket.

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
active QPs. Both directions prefer verified paths, followed by unverified
and then suspect paths. They compare queued messages, local port bandwidth
already reserved for sends, and the fraction of the SEND window in use.
Ties rotate. A new QP can return a response for an older request in its session.
[Progress monitoring](#fast-stall-detection) can move new work away from a
stalled member before a transport failure or a periodic probe timeout.

The Linux [RDMA manager](rdma-manager.md) first groups session members by
NIC pair and remote registration domain. It partitions each group in
registration order when multiple traffic classes have submitted work there
in the last four milliseconds. The classes are ordinary RPCs, requests with
read sources and requests with write targets. A request with both belongs
to the last class. Four matching QPs and three active classes give a
1 / 1 / 2 split. The manager selects verified healthy members using SEND
queue depth, window pressure and, for write targets, READ queue availability.
If the preferred class is busy and the pool chose a healthy idle path, it
keeps the pool's choice. A single class, too few members, an unavailable
group or a retry avoiding a failed NIC also preserves ordinary selection.
The [device window](rdma-manager.md#capacity) uses separate congestion
signals shared across QPs.

For grouped submissions the `PreferRdmaIngress` flag asks the peer to send
replies and reverse calls on the ingress QP while it remains healthy.
Session binding and failover still apply. Upgrade the server and manager
together. An older server may send those replies through competing queues
and severely delay memory operations.

When a QP fails, its own waiters fail immediately. Waiters for session RPCs
remain live until a response, cancellation, deadline or loss of the last
member. If only a prepared QP remains, responses and reverse calls can wait
for its activation within their original deadlines. Cancellation or expiry
of the final lease closes the session.

The detecting side sends a best-effort `retire_path` on a surviving member
to stop its peer using the failed path. The notice names the
acceptor's connection ID within this session, so a late notice cannot retire
a replacement. A new request can reach the peer ahead of its retirement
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
bandwidth on that port. A change of device also refreshes write regions.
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
| `ruapc-rdma-policy/src/rebalance.rs` | Choose a lower-load replacement. |
| `ruapc/src/rdma/rdma_socket_pool/placement.rs` | Enumerate usable NIC pairs, match GIDs and gather live load and failure information. |
| `ruapc/src/rdma_report.rs` | Path report and device load types for the runtime and diagnostics. |
| `ruapc/src/rdma/rdma_socket_pool/report.rs` | Collect live device, CQ and peer information for a report. |
| `ruapc/src/rdma/rdma_socket_pool/connect.rs` | Discovery cache, path failover, stripe publication. |
| `ruapc/src/rdma/rdma_socket_pool/handshake.rs` | One outbound handshake and rollback until publication. |
| `ruapc/src/rdma/rdma_socket_pool/setup.rs` | Shared negotiation, poller/QP creation, endpoint generation, connection and registration. |
| `ruapc/src/rdma/rdma_socket_pool/accept.rs` | Acceptor prepare/cancel, activation leases, expiry. |
| `ruapc/src/rdma/probe.rs` | Client health-check round trip, RPC and READ nonce verification, per-probe deadline. |
| `ruapc/src/rdma/poller/progress.rs` | Sample posted work, detect stalls and restore path preference. |
| `ruapc/src/rdma/rdma_socket_pool/probe.rs` | Periodic checks, recovery challenges, timeout counts and reconnect scheduling. |
| `ruapc/src/rdma/rdma_socket_pool/reconcile.rs` | Coverage, target counts and retry backoff. |
| `ruapc/src/rdma/rdma_socket_pool/controller.rs` | Per-address-group ownership of connection acquisition, replenishment and migration. |
| `ruapc/src/rdma/rdma_socket_pool/peer.rs` | Group state, connection identity checks and recovery intent synchronized with publication. |
| `ruapc/src/rdma/rdma_socket_pool/maintenance.rs` | Local port health checks, idle-peer eviction, rebalancing and drain deadlines. |
| `ruapc-rdma/src/verbs/qp_connection.rs`, `ruapc-rdma/src/verbs/queue_pair.rs` | Verbs parameter validation and RESET → INIT → RTR → RTS transitions. |
| `ruapc/src/rdma/poller/conn.rs` | Activation SEND, first successful receive, completion failures. |

<a id="完整时序"></a>

## Establishment and activation

Opening the first connection and adding an ordinary stripe use this
sequence. Planned migration uses the staged activation described under
[path policy and maintenance](#path-policy-and-maintenance).
Discovery must return bootstrap protocol version **5**.

```mermaid
sequenceDiagram
    participant I as Initiator pool
    participant IP as Initiator poller
    participant A as Acceptor bootstrap
    participant AP as Acceptor poller
    I->>A: bootstrap discover()
    A-->>I: version, devices/ports/GIDs, load, limits
    I->>I: Validate version and select paths
    loop Each stripe (the controller publishes the first before filling additional paths)
        I->>I: Negotiate limits; create local QP and endpoint
        I->>A: bootstrap prepare_connection(session, attempt_id, endpoint, target, limits)
        A->>A: Validate; create QP and connect to RTS
        A->>AP: Post receives and register socket
        A->>A: Create accept lease
        A-->>I: Session token, endpoint, lease, actual limits
        I->>I: Hold rollback guard; validate response
        I->>I: Connect local QP to RTS
        I->>IP: Post receives and register socket
        I->>I: Check half the lease remains; retain rollback guard
        I->>I: Publish the stripe
        I->>IP: Request activation and wake poller
        Note over I,IP: Acquire may return before activation completes
        IP->>AP: Empty RDMA SEND_WITH_IMM
        AP->>A: First successful receive completion
        A->>A: Remove lease; enable probes
    end
```

RTS records local NIC configuration. For ordinary connections, the
initiator publishes before requesting activation, so the
acceptor's first successful receive proves initiator QP ownership without a
separate bootstrap confirmation; routing failures may first appear in the
activation SEND's completion. Publication and acquire do not wait for
activation. Either the activation packet or ordinary traffic can provide the
acceptor's first successful receive. For these connections the poller
suppresses idle ACKs and keepalives until initiator publication or the
acceptor's first receive. On a staged replacement, pre-publication traffic
serves physical verification and the acceptor retains its lease.

When a local CQ reservation fails, placement can try another device or a
pair whose negotiated queue depths may require fewer entries. Other local
setup and registration failures stop the pass. Background fills retry with
a separate delay that neither penalizes the remote NIC nor delays a new
foreground acquisition. If the peer returns `Overloaded` during prepare,
another remote NIC may have capacity. Placement skips all remaining pairs
on the refusing remote NIC for this pass.

If QP connection fails, the initiator can try another candidate. It penalizes
a NIC pair for 30 seconds if local QP connection fails, a published path fails
before its first successful SEND or receive completion, or a staged path's
physical probe times out or encounters a transport failure. Selection prefers
other pairs but can fall back to penalized paths. Each placement pass tries
each pair at most once. Advertisements are cached for 30 seconds. Prepare RPC
failure, invalid prepare responses, and path enumeration failure invalidate
that cache for subsequent discovery.

<a id="路径策略与维护"></a>

## Path policy and maintenance

These settings are under `SocketPoolConfig.rdma`. A context fixes its device
set at creation; use separate contexts for different device policies.

| `path` setting | Behavior |
|---|---|
| `device_filter` | A nonempty list restricts local devices to those names. |
| `device_exclude` | Excludes names, taking precedence over the filter. |
| `allow_down_ports` | Default `false`. Retains devices with DOWN ports for later recovery; a DOWN port itself remains ineligible. |
| `subnets` | A list of connectivity domains, each a list of CIDRs. A pair matches when each NIC address belongs to any CIDR in the same domain. |
| `subnet_policy` | Default `prefer`: prefer matching paths, otherwise fall back. `require`: reject nonmatching paths; an empty domain list matches nothing. |

Only the initiator applies connectivity-domain policy. After that filter,
selection prefers InfiniBand, then RoCE v2, then other RoCE, before comparing
load. Within the preferred paths it first maximizes the number of new NICs
covered across both ends. It then draws two remote NIC candidates and
chooses the lighter one using
advertised connection count plus locally known healthy stripes. Among local
NICs able to reach that candidate, it chooses the lowest connection count,
including both inbound and outbound connections. These policies rank paths;
they do not establish reachability.

Ethernet paths require a matching GID type on both ends. RoCE v1 and RoCE v2
do not match each other; a NIC with no compatible local GID pair is skipped.

After the first foreground stripe is published, the pool immediately
schedules background preconnection for that address group. The first request
does not wait for this work. A background fill that ends below its target
stays pending. The task retries under backoff while the peer remains desired.
Losing a verified active path keeps recovery pending until verified
replacements restore the targets, including for idle peers with probes disabled.
An incomplete initial fill or failed activation alone allows idle eviction.
Each remote NIC is a coverage target only if at least one local device/port/GID
pair passes the connection constraints, including limit negotiation and a
required connectivity domain. A remote NIC without such a pair is skipped.
Subnet `prefer`, link-class preferences and load ranking choose paths within
each target NIC; they do not exclude other compatible NICs from coverage.

One controller per full endpoint group owns slow-path acquisition, coverage,
repair and migration. Requests select an existing QP from a lock-free
snapshot. After a miss, requests with the same placement preference wait for
the same connection attempt. Each caller can leave at its own deadline.
The controller completes the handshake and reconciles any missing verified
paths even after all original callers have left. Queued foreground work
gets a turn between background placement decisions. A failure immediately closes the
QP to new traffic and wakes the controller to compare actual membership with
the configured targets. An unfinished drain also keeps the peer desired.
A failed remote coverage attempt backs off the target NIC and leaves slots
free for other NICs. Total-count fills also skip NICs in backoff.
A replacement discarded because its generation or
incumbent changed leaves the target's retry history intact. Discovery
failures and published paths that fail before the first successful
completion back off the peer as a whole. Delays start at
100 ms and double to 25.6 s, with up to 50% additional jitter. Shutdown
cancels the task and rolls back unpublished connections through the normal
handshake cleanup.

Periodic maintenance starts on use and runs every `maintenance.interval_ms`
(default 5000), with 0.5–1.5× jitter. Zero disables periodic upkeep and
rebalancing. Background preconnection, repairs and the independent
[health probes](#periodic-connection-probes) still run. An independent
task refreshes device properties every 15 seconds. Maintenance fails connections
on unusable local ports and wakes their controllers to prune dead stripes.
Periodic replenishment and rebalancing skip groups with a queued or running
foreground acquisition, including one waiting for backoff after its callers
have left. For peers with active stripes or use within the last 60 seconds,
and peers recovering from verified path loss, maintenance replenishes
remote-NIC coverage first, then total connections.

| Setting | Default | Purpose |
|---|---:|---|
| `peers.min_connections_per_remote_nic` | 1 | Coverage target per compatible remote NIC; zero disables per-NIC preconnection. |
| `peers.connections_per_peer` | 1 | Total healthy-stripe target; stripes beyond the first connect in the background. |
| `peers.preconnect_max_per_peer` | 16 | Upper bound on active connections for replenishment/additional connections. |
| `maintenance.rebalance_threshold` | 2 | Required load improvement before migration. |
| `maintenance.drain_timeout_ms` | 10000 | Maximum local drain duration, including notice delivery, retry and outstanding work. |

For two independent paths, make both NICs eligible on each side and set
`peers.connections_per_peer` to at least 2. Keep
`peers.min_connections_per_remote_nic` at 1 or higher and allow enough slots
in `peers.preconnect_max_per_peer`. Inspect `State::rdma_path_report()` to
verify that the paths actually use different NICs on both ends. The first
call can run before the second path is ready.

Coverage takes priority over extra connections to an already covered NIC.
At the active-connection cap, a missing NIC can replace a redundant connection.
Selection scores NIC diversity against the stripes that would remain after
the planned removal. The replacement is published before the old stripe drains.
If the cap cannot hold the configured per-NIC targets, coverage is distributed
across eligible NICs within that cap. Set the cap high enough to cover every
desired NIC.

Each maintenance pass considers one peer for rebalancing. Both coverage
replacement and rebalancing stage a candidate under a prepare lease. A
physical nonce probe and its reverse READ complete on the candidate while
the incumbent stays active. The controller then calls `activate_path` on
the candidate and publishes it locally after the acceptor acknowledges it.
Failed verification or activation rolls back the candidate alone.
For coverage, a probe timeout or transport failure triggers another attempt
on a different eligible pair for the same remote NIC before backing off.
Probe overload, local allocation failure and activation errors end the pass
without penalizing the pair. A lost activation reply can follow successful
activation on the acceptor.

The controller withdraws the old QP from local selection and sends
`drain_path` over the endpoint's bootstrap transport. The notice carries
the server-issued session token, the old acceptor path ID and the remaining
grace period. If a graceful notice overtakes the first data frame, the
acceptor returns `NotConnected` while the path still has a prepare lease.
The initiator retries within the original grace period, allowing the first
receive to activate an ordinary path. Zero-grace rollback revokes any
matching lease and closes the path immediately.

On an active path the acceptor stops admitting new session traffic and
schedules closure on its own clock. Both sides bound the drain even when the ACK is
lost. Duplicate notices cannot extend it. Path-local controls for work
already accepted remain available during the grace period. Closure may fail
that work. Only completion evidence or successful provider QP destruction
can release DMA ownership.

`State::rdma_path_report()` reports each NIC pair, direction, QP, health
and device connection counts. Each entry shows its phase (`Prepared`,
`Active` or `Draining`), local `session_id` and `suspect` status.
A healthy QP can be suspect due to a periodic timeout, a progress stall or
both. `stalled` includes recovery verification. `stall_count` counts separate
stall episodes over this QP's lifetime, including the current episode.
`pending_fill_peers` lists peers whose last reconciliation pass ended
below the stripe-count or per-remote-NIC coverage target, and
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
`peers.min_connections_per_remote_nic = 0` disables coverage, but does not
disable replacement of the configured `peers.connections_per_peer` target.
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

`max_large_msg_size` is an optional named MessagePack field: missing defaults
to zero, and zero is omitted. Zero selects inline-only operation. Protocol
version 5 negotiates registration domains and staged replacement membership. The local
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
An ordinary connection holds its prepare lease until the first successful
receive. That receive removes the lease and enables probes. A staged
replacement retains its lease through physical verification until its
`activate_path` request succeeds. Lease expiry closes either kind of
prepared connection. A receive after
expiry cannot revive it. A matching cancel closes a still-leased connection;
duplicate, unmatched or post-activation cancels do nothing. A live duplicate
prepare attempt ID is rejected.

The initiator abandons, and rolls back, a handshake whose local connect and
registration finish after half the lease has elapsed since it sent prepare,
leaving the other half for publication and the activation round trip.

A separate sweeper runs every `clamp(connect_lease_ms / 4, 100ms, 1s)`.
The first receive and repeated prepare also check expiry. A join whose sole
anchor is a prepared QP must still have a live lease when adding its member,
even if the sweeper has yet to run.

<a id="期限回滚与发布"></a>

## Deadlines, rollback, and publication

The foreground connection deadline bounds a caller's wait for the peer
controller. The controller uses the pool's bootstrap client budgets
(default 5 seconds each for acquisition and response). A caller timing out
during discovery or prepare can leave without cancelling another caller's
handshake or pending repair. Shutdown cancels the controller.

Once prepare returns a valid lease, `BootstrapRollback` owns cleanup through
publication. Ordinary unpublished connections close locally and send
`cancel_connection` over bootstrap. A staged replacement can already have
been activated remotely if its ACK was lost. After local registration its
rollback uses a generation-qualified zero-grace drain. A lost prepare reply
leaves the acceptor's finite lease responsible for reclamation.

The first published path serves waiting requests while the controller fills
additional paths. Ordinary additions disarm rollback before requesting
data-plane activation. A staged candidate accepts physical controls during
verification and keeps its accept lease until explicit activation. While
leased, the acceptor admits inline physical controls and rejects application
traffic, including offers to transfer a large serialized message.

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
| `RDMA ... published; activation requested` | Selectable connection; activation remains asynchronous. |
| `RDMA replacement discarded; previous stripe is no longer active` | Peer and old/new connection IDs; a concurrent failure removed the victim, so the unpublished replacement rolls back. |
| `RDMA accept lease expired before activation` | Attempt, connection, QP, path; the initiator never published or its activation never arrived. |
| `RDMA work completion failed; closing connection` | Connection, QP, path, WR ID, status, `vendor_err`; activation may expose reachability failure. |
| `RDMA progress stalled, avoiding path` | Local QP, connection and stalled signal (Send, Read or Ack). |
| `RDMA progress restored` | Local QP and connection that completed recovery. |
| `RDMA connection probe failed` | Connection, NIC pair, error and consecutive-timeout count. Non-timeout errors interrupt the count. |
| `RDMA connection probe timeout threshold reached; closing connection` | Connection, NIC pair and timeout count that triggered closure. |
| `rdma_bootstrap_cancel` | Unpublished-connection rollback; failed peer cleanup falls back to lease expiry. |

Stage wrappers preserve `ErrorKind`; verbs errors retain their `RdmaError`
category, and insufficient CQ capacity reports `Overloaded`. Find the first
stage/completion failure before examining later closure and lease logs;
subsequent flush completions do not repeat the error. Completion identity and
release authority are documented in [WRIDs](wrid.md).
