# RDMA connection capacity

Connection admission reserves software completion credits before creating a
QP. It uses the CQ capacity returned by the provider, which may exceed the
requested `rdma.polling.device_cq_len`. This page owns resource budgets,
admission, and credit retirement. See [connection setup](rdma-connection.md)
for negotiated limits, [poller scheduling](qp-registry.md) for progress, and
[completion identities](wrid.md) for QPN/WRID reuse.

## Completion-credit budget

For each connection, define:

| Symbol | Resource |
|---|---|
| `R` | Negotiated receive-ring length (`recv_queue_len`). |
| `W` | Data SEND window: `max(1, R / 2)`, with integer division. |
| `A` | Standalone ACK limit: `max(2, W)`. |
| `K` | Per-connection READ admission: `max(1, negotiated max_send_wr / 2)`. |
| `H` | Per-local-NIC READ limit: `rdma.remote_memory.max_inflight_read_wrs`. |

A CQ admits the connection only if the resulting reservation satisfies:

```text
sum(R + W + A) + min(H, sum(K)) <= actual CQ capacity
```

With default `R=8`, `W=4`, `A=4`, `K=32`, `H=32`, this is `16*N + 32`
for `N > 0`. A CQ with actual capacity 65536 therefore admits at most 4094
such reservations. This is an arithmetic credit bound, not a measured limit
on hardware QPs or application throughput. Receive-ring memory alone costs
`R * max_msg_size` per connection.

Every candidate in a [parallel connection attempt](rdma-connection.md#establishment-and-activation)
reserves its own CQ credits and receive ring. Include prepared and draining
QPs when sizing a pool. A replacement needs capacity while the incumbent
still serves traffic. The group's active connection cap applies only to the
published set.

Queue depths cannot bound unpolled CQEs: a provider can reuse a WQE before
software consumes its completion. The budget therefore follows software
credits, including error/flush CQEs from unsignaled SENDs:

- Data and standalone ACK credits return only after local completion and
  peer confirmation. The physical `activate_path` request and reply each
  consume a DATA credit in the sending direction.
- Receive replacement follows consumption of the previous receive CQE.
- Posted READ permits return after completion processing while the CQ runs,
  batched per connection once per maintenance pass.
- Each CQ reserves up to `H` READ credits because all per-NIC READs may
  concentrate on any one shard. `sum(K)` caps the demand of its connections.

### Standalone ACK progress

Both peers can fill their DATA windows before either processes the other's
ACKs. The poller reserves the last of its `A` peer credits for a standalone
ACK that confirms at least one standalone ACK from the opposite direction.
Empty keepalives and ACKs that confirm only DATA cannot spend
that reserve. A keepalive carrying a standalone ACK confirmation can use
it. Local completions still gate all `A` slots. Piggybacking either kind
of confirmation on a DATA SEND consumes only a DATA slot.

On a healthy connection, once all posted messages and completions have
arrived, both peers cannot have `A` unconfirmed standalone ACKs. If they
did, the last standalone ACK posted across both peers would have used the
reserve. Its delivery returned at least one credit to the other peer,
which posted no later standalone ACK to spend it.

If one peer has `A - 1` unconfirmed ACKs and owes no ACK confirmations, it
cannot spend the reserve to return DATA credits alone. For `A >= 3` the
other peer has enough ACKs to trigger a batched confirmation. For `A = 2`
it confirms even one ACK when it has locally completed DATA awaiting peer
confirmation. A full DATA window ends in a
[signaled SEND](wrid.md#sendrecv-slots-and-selective-signaling) even when
senders reserve credits out of posting order, so a blocked sender observes
that condition. After DATA confirmations
catch up, a lone ACK cannot start an endless exchange. Progress does not
depend on the keepalive timer.

## Pending business sends

Each connection has 1024 ingress slots and a poller FIFO limited to another
1024 messages. The combined bound is **2048 reserved or accepted, unposted
messages**, including payload-transfer RPC requests and replies. Reserved ingress slots
count toward the channel limit. Moving a message into the FIFO frees an
ingress slot only while there is space in the bounded FIFO; repeated poller
maintenance cannot move an unlimited backlog out of the channel.

A batch being aggregated or synchronously posted still fits this bound: only
the poller refills the FIFO, after the preceding batch's posting returns.
Full queues wait within the request's absolute deadline and wake on connection
closure. Ordinary dequeue does not check accepted messages for expiry. See
[poller scheduling](qp-registry.md#bounded-drains-and-maintenance) for FIFO
refill and priority.

On [hard closure](rdma-connection.md#unposted-requests-on-a-failed-qp),
the session can wait for new send capacity with at most 2048 detached
queue entries across failed QPs. Each handoff reserves its entire backlog,
including outstanding ingress permits. If it cannot fit, the task drains
the batch, drops replies and fails live requests with `Overloaded`.

Each admitted batch processes up to 16 messages concurrently. A buffer
returns its recovery slot as soon as its last message finishes handoff or
is discarded. Other failed QPs can reuse that slot while the batch still
waits for late producers. Any unused reservations return when the closed
ingress drains. The destination QP applies its own queue and SEND window
limits.

With aggregation enabled, a daemon worker can gather adjacent frames in
shared client buffers directly into a SEND. The poller can also gather
queued frames in FIFO order. Both respect the QP's SGE limit and the
smaller of 64 KiB and the receive buffer. Each SEND consumes one credit.
A QP with one SGE can still use copying aggregation in the poller.
Gathered and single shared-buffer SENDs are signaled so an idle QP can
release the corresponding grants.

When the send window is full, the worker reserves one ingress slot per
shared frame before publishing any of them. An incomplete reservation
publishes nothing. Once accepted, the poller can regroup the frames.
Credits still count actual WRs.

The send queue is bounded by message count.
Caller-owned serialization buffers waiting for admission are outside it.
Posted WRs use the separate SEND window. Large serialized sources retain their
byte budget independently of send-queue slots. Draining a queue slot does not
release that storage budget. DMA ownership follows
[safety boundaries](safe-boundaries.md#completion-and-destination-ownership).

## Large-payload admission and cleanup

A [managed request](rdma-manager.md#request-submission) can arrive already
serialized in registered storage. Its large-message reservation covers
the original buffer size class including reserved headroom, plus any
registered tail allocation. If that reservation cannot fit, the ordinary
encoder tries its own chunked allocation under the same budget.

For ordinary calls each send attempt serializes directly into registered storage. If
the QP closes during encoding, a session response can start a fresh attempt
on a surviving QP before the transport accepts the response. Large sends
that retry on the same local port reuse the bandwidth already reserved for
their payload. A larger encoding reserves the additional bytes. Messages
within `max_msg_size` grow one contiguous buffer and keep the inline format.
Past that limit, further bytes go to appended chunks (64 KiB to 4 MiB,
following the encoded length) instead of being copied into larger buffers; one
serializer write larger than that gets a single chunk of its own size (rounded
up to the pool allocation class). Such messages use a
[payload offer RPC](builtin-services.md#payload-transfer) whose regions are the
payload part of the first buffer followed by each chunk.
`max_msg_size` still sizes each posted receive buffer, so large messages do
not enlarge the receive ring. The complete serialized size includes metadata
and the twelve-byte frame and metadata-length prefix; negotiation and version
rules are in [connection limits](rdma-connection.md#parameter-negotiation-and-validation).

`rdma.connection.max_inflight_large_bytes` defaults to 128 MiB per connection
and applies independently to outgoing source storage and incoming destination
storage. It is local rather than negotiated, must be nonzero, and must cover
the configured large-message limit. Accounting uses allocation capacity,
including buffers retained after READ completion until their payload owner
is dropped. If a READ fails or its receive task is cancelled before recovering
the destination, its byte reservation remains quarantined until QP destruction;
failing a waiter does not return that budget. A large message charges its
first buffer and every chunk, and each allocation is rounded up to the pool
size class (16 KiB, 64 KiB, 256 KiB, 1 MiB, 4 MiB, 16 MiB or 64 MiB).
Incremental serialization therefore retains at most about one chunk beyond the
encoded size, while one serializer write larger than 4 MiB can round up to
16 MiB or 64 MiB; size `max_inflight_large_bytes` with that rounding in mind.
The default 128 MiB admits one maximum-size message. Payload READs use the
existing READ permits and bandwidth admission.

A [managed reply](rdma-manager.md#response-delivery) can place the READ
directly in the daemon's RX pool for that SDK state. It pays the same
rounded transport charge through READ completion and finish confirmation.
At publication the RX pool retains the allocation independently until
the last SDK view drops. Failed READs follow the same quarantine rule.

Each connection admits at most 128 active outgoing and 128 active incoming
transfers, plus at most 128 pending offer acknowledgements. An outgoing send
returns at queue acceptance; a supervised task handles its offer reply without
holding the sending handler's capacity. Its acknowledgement permit remains held
even if `finish` has already released the source. Offers start supervised receive
tasks and acknowledge them immediately; the incoming transfer limit covers those
tasks after their offer handlers return.

`RdmaService/offer` and `finish` use the same `max_inflight_requests` handler cap
as every other RPC, with ordinary router dispatch, deadline checks, panic
containment and per-method metrics. A finite cap must cover handlers still
running while they await nested or reverse calls, plus those calls and their
payload-transfer RPCs. Insufficient handler capacity rejects these requests
with `Overloaded`; transfer failure then follows the cleanup rules below.
The transfer, acknowledgement-task and byte limits above account for their own
resources and do not reserve additional handler capacity.
All payload RPCs and replies use the normal send queue and data SEND credits.

Receiver replay tracking retains compressed transfer-ID intervals for the
connection's lifetime; more than 128 disjoint intervals closes the connection.
The source keeps at most 256 finished-transfer results for replying to duplicate
finishes.

An independent 30-second transfer cleanup deadline bounds retained offers and
READ/confirmation tasks, including when the business request has expired.
READs also remain subject to `rdma.remote_memory.read_timeout_ms`. Exceeding a
transfer deadline or failing a receiving transfer closes the connection.
Source release and dispatch validity follow the
[large-payload ownership protocol](safe-boundaries.md#large-payload-source-ownership).

## CQ shards and admission

`rdma.polling.poll_threads_per_device` bounds CQ shards, each with one OS
poll thread. Shards start lazily and share the pool's dispatcher workers.
Admission tries shards in increasing reserved fraction, rotates equal loads,
and rechecks the budget before creating the QP. Failure to fit on one shard,
or to create another shard, does not prevent admission on another fitting
shard. Incoming and outgoing connections use the same path.

`ReservedQueuePair` drops the QP before its reservation, including setup errors
and handoff to the socket. Removing a connection from the poller's map does
not release its reservation while another owner retains the QP. Posting and
ordinary completion dispatch never acquire the CQ budget lock.

## Retirement and credit reuse

QP identity retirement and CQ capacity reclamation have different boundaries:

1. Successful provider QP destruction permits
   [identity retirement](wrid.md); it does not yet return CQ capacity.
2. The reservation guard marks its credits retired and wakes the poller.
   They remain charged because a provider may leave CQEs behind.
3. The poller takes a retirement snapshot **before polling**. Only a later
   poll returning zero releases the credits included in that snapshot.

Snapshots survive the 16-batch drain limit and short nonempty batches across
poll-loop rounds. A retirement occurring after a snapshot requires a new
snapshot and a subsequent empty poll. An earlier empty CQ or a retired QPN
alone cannot authorize capacity reuse: a stale CQE still occupies physical
CQ space even when it can no longer release memory.

## READ admission and failure

### NIC limits

Configure the process that issues the READ. For a managed client this is
`ruapcd` when the server calls `remote_write`, and the server when it calls
`remote_read`. A large payload is read by its receiver. The following
fragment shows the defaults in `SocketPoolConfig`.

```json
{
  "rdma": {
    "remote_memory": {
      "max_inflight_read_wrs": 32,
      "bandwidth_limit_ratio": 0.95
    }
  }
}
```

One local RDMA device owns the READ credits for all its ports, QPs, peers
and CQ shards. All SDKs connected to one daemon share these credits.
Independently opened devices in separate runtimes or daemons have separate
budgets. Each WR in a chain needs a credit, even within a single RPC.

Every posted READ holds both a per-connection SQ permit (`K`) and a shared
per-local-NIC permit (`H`, default 32). The SQ permit is acquired first so a
congested connection does not reserve NIC capacity while waiting for its own
queue. Connection closure wakes blocked admission tasks without closing the
NIC semaphore used by other connections.

Each port shapes sustained payload throughput to the configured fraction
of its active link speed. A 200 Gb/s link admits 23,750,000,000 bytes/s
at the default ratio. A multiport NIC partitions its total budget by link
speed. Adding QPs or GIDs cannot multiply a port's rate. The reader charges
the sum of the planned segment lengths to the receive budget before
acquiring credits. The source has an independent send budget. Protocol
overhead and traffic from other runtimes can raise wire counters above this
payload rate.

The port refresher runs every 15 seconds. A successful refresh updates
existing QPs in place and preserves previously reserved link time. Down
ports and ports with unknown speed reject new reservations. A ratio of
zero disables shaping and allows active links with unknown speed. The WR
limit still applies.

Reservations allow a burst of `bandwidth_limit_burst_ms` (at least 1 ms)
or one complete transfer plan, whichever is larger. Short measurement
windows may exceed the sustained rate. A reservation requiring more than
`bandwidth_limit_max_wait_ms` (default 1000) fails with `RdmaRateLimited`
unless a tighter deadline applies. A zero wait limit allows immediate
reservations only.

For a wait shorter than 1 ms, one task per port and direction may repeatedly
yield to Tokio until its reservation is due. This reduces timer delays at the
cost of extra CPU near saturation. Other short waits can take over as soon as
that task finishes waiting. Each retains its own timer so a suspended caller
cannot stall the port. Longer waits use a timer alone.

### Deadlines and settlement

`rdma.remote_memory.read_timeout_ms` defaults to 10000. Its budget starts
before attachment path selection and covers QP activation, remote key refresh
(including sender-port admission), local RECV bandwidth, SQ/NIC permit waits
and completion. A QP that closes or drains before the provider accepts the
first WR can be replaced within that same budget. RECV bandwidth reservations
are reused on the same local port during this retry. Once any WR is accepted,
the executing QP owns the entire batch through settlement. The request's
remaining budget independently limits the same stages. Setting the READ
budget to zero leaves request deadlines in force.
During key refresh the reader identifies which budget limits admission.
The source enforces both its original deadline and the refresh deadline.
If it refuses bandwidth in advance, it uses the reader's budget choice
to distinguish `RdmaReadTimeout` from `Timeout`. Rounding the remaining
RPC time to milliseconds cannot change that choice. An expired or missing
source still returns `Timeout`.
Normal server RPC contexts always carry a request deadline. An internal or
low-level READ with neither deadline has no automatic expiry and must rely on
completion or connection closure.
Permit waits use the earlier absolute deadline, including before the first WR
is posted and between later WRs. Uncontended permit acquisition creates no
timer; the posting path checks expiry before handing a WR to the provider.

The poll thread checks posted READ deadlines during its 100 ms housekeeping
sweep, skipping QPs with all READ permits available; completion waits do not
create per-operation timers. The core socket owns the pending registry and
both deadlines; the verbs crate provides weak observation/failure handles
and retains exclusive completion authority. The registry prunes on a bounded
registration cadence, including when idle sweeps are skipped. Temporary strong
observations are dropped and failures notified outside the registry lock, so
closing a result producer cannot invoke a waker under that lock.
The sweep starts tracking a batch after its first provider-accepted post.
Only accepted, unsettled WRs can trigger QP closure. While an unposted suffix
waits for admission, the earlier READ or request deadline limits its wait. Request
expiry in application remote-memory operations reports `Timeout` without
itself closing the connection. An original client call using
[`wait_for_write_buffers`](remote-memory.md#wait-for-write-destinations) or
[lent write buffers](remote-memory.md#lend-write-destinations)
can additionally close the connection (and its QP) executing the READ that
owns its destinations after its recovery grace period; this neither extends
READ admission deadlines nor releases posted permits.
Large-payload cancellation still closes its
connection under the separate
[source-ownership protocol](safe-boundaries.md#large-payload-source-ownership).
The independent READ watchdog remains armed after request expiry or receiver
cancellation: when accepted work exceeds that budget, the sweep moves the QP
to ERR. A waiting caller receives `RdmaReadTimeout` unless an earlier request
deadline applies. Admission expiry alone does not prove a connection failure.

Connection closure immediately fails READ waiters even with the watchdog
disabled or missing flush completions. Expiry and closure never release
posted DMA holds or return their permits. If no WR was posted, admission
failure can restore the complete destination vector; after partial posting,
the unposted suffix is cancelled and the QP retains the posted destinations.

A poster that holds one permit pair also takes any further pairs free at that
moment, up to `MAX_READ_CHAIN` (16), and posts that many requests as one
linked WR chain with one SQ sequence reservation, provider lock and doorbell.
Ownership of every chained WR is recorded first; WRs after a provider-rejected
`bad_wr` are rolled back with their permits and stay in the unposted suffix,
while accepted WRs keep theirs. A partly accepted chain registers the batch
for deadline tracking like any accepted post.

The [poller](qp-registry.md#closing-a-connection) owns normal removal and fatal
shutdown. Shutdown closes all connection admission before releasing socket
owners. A READ published after the shutdown sweep rechecks socket health
before awaiting its batch and repeats failure notification; that notification
leaves posted permits and memory held.

When the final socket owner drops, it captures the QP's actual outstanding
READ count, destroys the QP, then returns those NIC permits. Unposted requests
and already processed completions are excluded. External socket owners delay
this recovery. A stopped CQ admits no new connections and cannot reuse its
remaining reservations without an empty-poll proof.

For destination ownership and the separate application source contract, see
[safety boundaries](safe-boundaries.md#completion-and-destination-ownership)
and [read validation and recovery](safe-boundaries.md#application-read-source-validation-and-recovery).

## Introspection and implementation

`State::rdma_path_report().devices` reports each NIC's `read_wr_limit`,
`read_wrs_in_use` (reserved and posted) and `read_bytes_per_sec_limit`
(sum across usable ports with known speeds, absent when disabled). Inspect
the state that owns the physical QPs. Startup logs include the configured
limits under `RDMA READ admission configured`.

`State::rdma_path_report().completion_queues` exposes actual CQ capacity,
reserved entries/connections, live `registered_qps`, `next_sequence_floor`
and fixed `sequence_bits = 62`. Reserved connections include setup and retired
QPs awaiting a drain. Registry counts include setup and externally retained
QPs, but exclude destroyed QPs whose leases have retired; these counts need
not match established paths.

The implementation and adjacent tests are in
[poller/budget.rs](../ruapc/src/rdma/poller/budget.rs),
[poller routing](../ruapc/src/rdma/poller/mod.rs),
[shard selection](../ruapc/src/rdma/poller/shards.rs),
[device budgets](../ruapc/src/rdma/rdma_device.rs),
[bandwidth reservations](../ruapc/src/rdma/rate_limiter.rs),
[READ execution](../ruapc/src/rdma/rdma_socket/read.rs) and
[READ admission and credits](../ruapc/src/rdma/rdma_socket/read/credits.rs), with
[deadline tracking](../ruapc/src/rdma/rdma_socket/read/pending.rs) in the core.
Tests cover concurrent admission, retirement races, short/full drain bounds,
shard fallback and cancelled permit waits. Routing and maintenance are
covered in [QP registry](qp-registry.md).
