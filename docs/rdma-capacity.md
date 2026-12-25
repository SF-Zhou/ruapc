# RDMA connection capacity

Before creating a queue pair (QP), RuaPC reserves credits on its completion
queue (CQ). The request for `rdma.polling.device_cq_len` entries is capped at
the device limit. Admission uses the actual capacity returned by the provider,
which may round up. See [connection setup](rdma-connection.md) for negotiated
limits and [completion identities](wrid.md) for QPN and WRID reuse.

## Completion-credit budget

The CQ budget uses four per-connection terms and one device limit.

| Symbol | Resource |
|---|---|
| `R` | Negotiated receive-ring length (`recv_queue_len`). |
| `W` | Data SEND window, `max(1, R / 2)` with integer division. |
| `A` | Standalone ACK limit, `max(2, W)`. |
| `K` | Per-connection READ limit, `max(1, negotiated max_send_wr / 2)`. |
| `H` | Local NIC's READ limit, `rdma.remote_memory.max_inflight_read_wrs`. |

Admission requires the total to fit the CQ.

```text
sum(R + W + A) + min(H, sum(K)) <= actual CQ capacity
```

With default `R=8`, `W=4`, `A=4`, `K=32`, `H=32`, this is `16*N + 32`
for `N > 0`. A CQ with actual capacity 65536 therefore admits at most 4094
such reservations. Other device limits and memory can reduce this count.

Each receive ring requests `R` buffers of `max_msg_size` bytes, 2 MiB per
QP with the defaults. The pool rounds each allocation up to its size class.
For example, raising `max_msg_size` from 256 KiB to 256 KiB + 1 increases
the capacity needed by an eight-buffer ring from 2 MiB to 8 MiB.
Use `BufferPool::allocation_capacity` when sizing custom rings.

Every candidate in a [parallel connection attempt](rdma-connection.md#establishment-and-activation)
reserves its own CQ credits and receive ring. Include prepared and draining
QPs when sizing a pool. A replacement needs capacity while the incumbent
still serves traffic. The group's active connection cap applies only to the
published set.

A provider can reuse a work queue entry before software consumes its
completion. Software credits bound unpolled CQ entries (CQEs), including
error and flush completions from unsignaled SENDs.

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

Each connection has 1024 ingress slots and a 1024-entry poller FIFO.
The combined limit is **2048 queue entries**, including reserved ingress
slots. Each occupied entry holds one buffer. A packed manager buffer can
contain multiple RPCs. Payload-transfer requests and replies share the queues.

Only the poller refills the FIFO, after the previous batch's synchronous
post returns. Producers blocked on a full queue wait within the request
deadline and wake on closure. Ordinary dequeue does not recheck expiry.
See [poller scheduling](qp-registry.md#bounded-drains-and-maintenance) for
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

Caller-owned serialization buffers awaiting admission are outside the
queue limit. Posted WRs use the SEND window. Large serialized sources
retain their byte budget independently of queue slots. DMA ownership follows
[safety boundaries](safe-boundaries.md#completion-and-destination-ownership).

## Large-payload admission and cleanup

A [managed request](rdma-manager.md#request-submission) can arrive already
serialized in registered storage. Its large-message reservation covers
the original buffer size class including reserved headroom, plus any
registered tail allocation. If that reservation cannot fit, the ordinary
encoder tries its own chunked allocation under the same budget.

Ordinary sends serialize directly into registered storage. The
[negotiated limits](rdma-connection.md#parameter-negotiation-and-validation)
count the entire frame, including metadata and 12 bytes of framing.
Frames up to `max_msg_size` use one contiguous buffer. For larger frames
the encoder keeps that buffer and appends chunks as needed. A
[payload offer](builtin-services.md#payload-transfer) describes the payload
portion of the first buffer and any chunks. The receiver uses normal READ
permits and bandwidth admission without enlarging its receive ring.

If the QP closes during encoding, a session response can retry on a surviving
QP before transport acceptance. Retries on the same local port reuse the
payload bandwidth reservation and charge any increase in encoded size.

`rdma.connection.max_inflight_large_bytes` sets two independent local budgets
per QP, one for outgoing sources and one for incoming destinations. Each
defaults to 128 MiB, enough for one maximum-size message. The setting must
be positive and cover `max_large_msg_size`. Budget for the allocation
capacity of the first buffer and all chunks. Small writes normally grow in
64 KiB to 4 MiB chunks. A single larger write can require a 16 MiB or
64 MiB allocation after rounding.

After a successful READ the received payload holds its reservation until
the last view drops. If the READ fails or the task is cancelled before
recovering the destination, the reservation stays with the QP until
destruction.

A [managed reply](rdma-manager.md#response-delivery) can place the READ
directly in the daemon's RX pool for that SDK state. It pays the same
rounded transport charge through READ completion and finish confirmation.
At publication the RX pool retains the allocation independently until
the last SDK view drops. Failed READs follow the same quarantine rule.

Each connection admits at most 128 outgoing transfers, 128 incoming
transfers and 128 pending offer acknowledgements. An outgoing send returns
at queue acceptance. A supervised task handles its offer reply without
holding handler capacity. Its acknowledgement permit remains held even
if `finish` has already released the source. An offer handler acknowledges
the transfer as soon as it starts a supervised receive task. The task
still counts against the incoming transfer limit.

`RdmaService/offer` and `finish` share the `max_inflight_requests` cap with
application handlers. Allow room for nested and reverse calls and their
payload transfers while the original handlers wait. At capacity, the
router rejects the control RPC with `Overloaded`. Failure of either control
RPC closes the QP. The transport has already accepted the business call,
so the client does not retry it.

Transfer and byte limits reserve no handler capacity. All payload RPCs
and replies use the normal send queue and DATA credits.

The receiver tracks transfer IDs as intervals for the connection's lifetime.
It closes the connection if more than 128 disjoint intervals accumulate.
The source caches up to 256 results for duplicate `finish` requests.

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

Capacity returns in three steps.

1. Successful provider QP destruction permits
   [identity retirement](wrid.md). CQ capacity remains reserved.
2. The reservation guard marks its credits retired and wakes the poller.
   They remain charged because a provider may leave CQEs behind.
3. The poller takes a retirement snapshot **before polling**. Only a later
   poll returning zero releases the credits included in that snapshot.

Snapshots survive the 16-batch drain limit and short nonempty batches across
poll-loop rounds. A retirement occurring after a snapshot requires a new
snapshot and a subsequent empty poll. A stale CQE still occupies physical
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

Each physical port has independent send and receive budgets, each set to
the configured fraction of its active link speed. A 200 Gb/s link admits
23,750,000,000 payload bytes/s per direction at the default ratio. All QPs
and GIDs on the port share those budgets. The reader charges the sum of the
planned segment lengths to the receive budget before acquiring credits.
Protocol overhead and traffic from other runtimes can raise wire counters
above this payload rate.

The port refresher runs every 15 seconds. A successful refresh updates
existing QPs in place and preserves previously reserved link time. Down
ports and ports with unknown speed reject new reservations. A ratio of
zero disables shaping and allows active links with unknown speed. The WR
limit still applies.

Reservations allow a burst of `bandwidth_limit_burst_ms` (default 0, clamped
to at least 1 ms) or one complete transfer plan, whichever is larger.
Short measurements may exceed the sustained rate. A reservation requiring
more than `bandwidth_limit_max_wait_ms` (default 1000) fails with `RdmaRateLimited`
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
budget to zero leaves request deadlines in force. With neither deadline,
an internal READ relies on completion or connection closure.

During key refresh the reader identifies which budget limits admission.
The source enforces both its original deadline and the refresh deadline.
If it refuses bandwidth in advance, it uses the reader's budget choice
to distinguish `RdmaReadTimeout` from `Timeout`. Rounding the remaining
RPC time to milliseconds cannot change that choice. An expired or missing
source still returns `Timeout`.

Every permit wait uses the earlier absolute deadline, including waits
between posts. Uncontended acquisition creates no timer. The posting path
checks expiry before calling the provider.

After acquiring one permit pair, a poster takes any additional pairs
immediately available, up to `MAX_READ_CHAIN` (16) WRs in total. It posts
the chain with one SQ sequence reservation and one provider call. On
partial acceptance, the first rejected WR (`bad_wr`) and all later WRs
return their permits. The accepted prefix keeps its permits and starts
deadline tracking. See [READ ownership](wrid.md#read-ownership-and-source-lifetime)
for the case where the provider fails to identify the rejected WR.

The poll thread checks accepted, unsettled READs every 100 ms, skipping
QPs with all READ permits available. Completion waits need no per-operation
timer. The core socket tracks both deadlines through weak observation
handles and prunes stale entries periodically on registration. It drops
strong observations and notifies failures outside the registry lock.
The verbs crate retains exclusive completion authority.

| Event | Effect |
|---|---|
| Admission deadline expires | Stop posting. Cancel the unposted suffix. Admission expiry alone does not close the QP. |
| Application request expires first | Report `Timeout`. The independent READ watchdog remains armed, even after receiver cancellation. |
| READ watchdog expires with accepted work outstanding | Request QP transition to ERR. Report `RdmaReadTimeout` unless the request deadline was earlier or equal. |
| Connection closes | Immediately fail READ waiters, even with the watchdog disabled or flush completions missing. |

An expired recovery grace period for [owned](remote-memory.md#wait-for-write-destinations)
or [lent write buffers](remote-memory.md#lend-write-destinations) can also
trigger closure of the QP executing the READ. Large-payload cancellation
follows the separate [source-ownership protocol](safe-boundaries.md#large-payload-source-ownership).
Expiry and closure never release posted DMA holds or return their permits.
Before any post, admission failure can restore the whole vector. After
partial posting, the QP retains all destinations until settlement.

The [poller](qp-registry.md#closing-a-connection) owns normal removal and fatal
shutdown. Shutdown closes all connection admission before releasing socket
owners. A READ published after the shutdown sweep rechecks socket health
before awaiting its batch and repeats failure notification if necessary.

When the final socket owner drops, it captures the QP's actual outstanding
READ count, destroys the QP, then returns those NIC permits. Unposted requests
and already processed completions are excluded. External socket owners delay
this recovery. A stopped CQ admits no new connections and cannot reuse its
remaining reservations without an empty-poll proof.

For destination ownership and the separate application source contract, see
[safety boundaries](safe-boundaries.md#completion-and-destination-ownership)
and [read validation and recovery](safe-boundaries.md#application-read-source-validation-and-recovery).

## Introspection and implementation

Use `let report = state.rdma_path_report().await?;` on the state that
owns the physical QPs. For a managed client, use the
[daemon diagnostics](rdma-manager.md#read-only-diagnostics).

`report.devices` reports each NIC's `read_wr_limit`,
`read_wrs_in_use` (reserved and posted) and `read_bytes_per_sec_limit`
(sum across usable ports with known speeds, absent when disabled).
Startup logs include the limits under `RDMA READ admission configured`.

`report.completion_queues` exposes actual CQ capacity,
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
