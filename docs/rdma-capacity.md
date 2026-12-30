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
[Receive dispatch](qp-registry.md#receive-dispatch) can retain up to
`R` additional buffers per QP from installed capacity. It falls back to
copying when no replacement is available. These loans can outlive the QP
if a consumer holds a payload view.

Copied batches also retain storage until the last view drops. At
`R × max_msg_size` copied wire bytes on one QP, the poller pauses DATA
credit return. A peer respecting the negotiated window can still send
up to one window of DATA, so allow for another `W × max_msg_size` bytes,
plus queue and allocation overhead. This bound covers the retained copies
on that QP, excluding application values and other connections.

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
contain multiple RPCs. A body delivery request uses these queues. Its validation and terminal
controls have [separate admission](#large-payload-admission-and-cleanup).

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

Automatic body delivery lets ordinary typed RPCs carry serialized requests
and responses beyond the inline limit. Applications that need to control
data placement, pipeline reads, or choose which ranges to transfer can design
their data path with [read and write attachments](remote-memory.md).

A [managed request](rdma-manager.md#request-submission) can arrive already
serialized in registered storage. For a single staged frame, its large-message
reservation covers the original buffer size class including headroom, plus
any registered tail. If that reservation cannot fit, the ordinary encoder
tries its own chunked allocation under the same budget. For a shared block
vector, the daemon reserves the full 4 MiB capacity of every block, including
the tail. Insufficient budget fails that submission with `Overloaded`.

Ordinary sends serialize once. A complete frame up to `max_msg_size` uses
inline SEND from registered storage. For a larger message the encoder writes
full 4 MiB body chunks into registered buffers and stages the partial tail
in up to 4 MiB of heap storage. It reserves the tail's rounded capacity
before growth and copies the final tail into its registered size class.
The writer checks the RPC deadline during growth and between registered
blocks, including when a single Serde write spans many blocks. User
serialization and a body block's synchronous pool registration can each
run until they return. Cold delivery-descriptor registration runs on a
blocking worker. Each QP admits up to 128 queued or running descriptor
registrations. Further cold deliveries return `Overloaded` until a worker exits.
Cancellation releases the caller's unpublished body and send queue slot
immediately. The worker keeps its registration slot until it exits.
The negotiated `max_body_bytes`
counts the payload bytes, excluding metadata, framing and the transfer
description. The [delivery descriptor](../ruapc-wire/README.md#rdma-remote-bodies)
must itself fit in an inline frame. A small negotiated `max_msg_size` can
therefore limit how many body or application regions fit in one delivery request. An
oversized descriptor fails before transport acceptance. A handler whose response
cannot be submitted attempts one small framework error within the original
deadline. The caller can receive the encoding or admission error even though
the handler has already executed. The receiver uses its
normal READ permits and bandwidth admission. Only inline frames occupy
its receive ring.

If the QP closes during encoding, a session response can retry on a surviving
QP before transport acceptance. Retries on the same local port reuse the
payload bandwidth reservation and charge any increase in encoded size.

`rdma.connection.max_inflight_large_bytes` sets two independent local budgets
per QP, one for outgoing sources and one for incoming destinations. Each
defaults to 4 GiB + 64 MiB on 64-bit hosts and 128 MiB on 32-bit hosts.
The value must be positive, cover `max_body_bytes` and fit in the platform's
semaphore. Admission charges the actual capacity of each registered buffer,
including unused space from allocation rounding. Concurrent transfers share
each direction's budget.

The budget charges storage on use. A state's underlying transport pool
has a separate `SocketPoolConfig::buffer_pool_memory` limit of 256 MiB
by default.
To transfer a 4 GiB body, give both endpoints more than 4 GiB of registered
pool capacity, accounting for the receive rings, allocation rounding,
live application buffers and concurrent calls. In managed mode the daemon
owns the network QPs and their registered pool.

Size process memory for the decoded application values and codec scratch
in addition to these transport budgets. For example, decoding a single
65 MiB MessagePack string from 4 MiB blocks can hold the encoded body, a
65 MiB or larger temporary allocation and the owned 65 MiB string at the
same time. Concurrent decodes can each reach this peak.
See the [codec memory probe](benchmark.md#large-messagepack-strings) to
measure the effect with the allocator and build you deploy.

On a host with enough registered memory for both endpoints, run the
opt-in boundary test with
`cargo test -p ruapc --features rdma --test test_rdma_large_payload exact_four_gibibyte_typed_body_boundary -- --ignored --exact`.
It verifies every byte of a 4 GiB request and a 4 GiB response, and checks
that requests and responses one encoded byte over the limit return
`SerializeFailed` to the caller. The request also carries 1024 application
read buffers and 1024 write buffers. The server copies between the two
spaces and the client checks each returned buffer. Set
`RUAPC_TEST_LARGE_MANAGED=1` to run the same test with a child `ruapcd` as
the client transport.

After READ completion and confirmation, each directly delivered block holds its
rounded capacity charge until its last view drops. If the READ fails or the task is cancelled before
recovering the destination, the reservation stays with the QP until
destruction.

Managed replies may READ into registered shared buffers owned by the daemon's
RX pool for the matching SDK state. The transport charges the rounded capacity
through READ and confirmation. Publication transfers ownership to that pool.
Pool misses use ordinary segmented destinations. See [managed response
delivery](rdma-manager.md#response-delivery) for placement and quotas.

Each physical QP admits up to 128 outgoing and 128 incoming transfers. Accepting
a delivery request into the send queue finishes the submitting send. The receiver
supervises READ, validation and the delivery reply under its transfer slot. Ordinary handler
admission applies when the confirmed application message is dispatched.

Validation requests, validation replies and delivery receipts bypass the application send queue and handler cap. Each QP
negotiating remote bodies preallocates a registered terminal SEND buffer. Its
separate bounded queue holds up to 512 notices. The poller packs notices into
that buffer and gives them first use of a returned DATA credit before ordinary
backlog and direct senders. The buffer becomes usable again after its signaled
SEND completion. This preserves the full idle window for regular calls,
including on QPs negotiating a single DATA credit.

A valid first delivery request may be refused while no READ has been posted. The refusal
settles that transfer on both peers and the QP can accept later calls.
Connection-scoped, nonwrapping IDs and bounded interval tracking reject
replays. Unknown, duplicate or out-of-sequence terminal controls fail the QP.
The [source ownership protocol](safe-boundaries.md#large-payload-source-ownership)
defines when buffer reuse and message dispatch are permitted.

The receiver uses the incoming request budget or the local response waiter's
absolute deadline through allocation and READ admission. After validation, a
request keeps that absolute deadline through dispatch. Its `timeout_ms` reports
the whole milliseconds remaining at confirmation. A managed callback also
uses its parent's deadline when it expires sooner. Direct receive
buffers come from existing pool storage when available. On a cold miss, a
blocking worker handles registration and checks cancellation between blocks.
Each QP admits up to 128 queued or running destination registration jobs.
A cold receive beyond that limit returns `Overloaded` before posting a READ.
A timed-out receive's worker keeps its job slot and the byte reservation
with its buffers until it exits.

Each peer sets a cleanup deadline for a delivery and its READ/validation task.
It allows the longer of the configured `rdma.remote_memory.read_timeout_ms`
and the body's transmission time at the local physical link speed, plus
30 seconds for control traffic. A disabled READ watchdog or unknown link speed
contributes zero to the estimate. The cleanup deadline also applies after the
business request expires. READs themselves keep their original watchdog and
request deadline. Exceeding the cleanup deadline or failing a receiving
transfer closes the connection.
Source release and dispatch validity follow the
[large-payload ownership protocol](safe-boundaries.md#large-payload-source-ownership).

## CQ shards and admission

`rdma.polling.poll_threads_per_device` bounds CQ shards, each with one OS
poll thread. Shards start lazily and share the pool's dispatcher workers.
Only starts for the same device serialize. Provider CQ creation runs
outside the pool lock, so other devices can reserve credits and reports
can inspect the shards already published.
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

Configure each end of the transfer in the process that owns its QPs.
For managed clients, configure `ruapcd`. All SDKs connected to the same
daemon share its limits. The following fragment shows the defaults in
`SocketPoolConfig`.

```json
{
  "rdma": {
    "remote_memory": {
      "max_inflight_read_wrs": 32,
      "max_inflight_remote_writes": 32,
      "max_inflight_peer_reads": 0,
      "bandwidth_limit_ratio": 0.95
    }
  }
}
```

Each NIC has three independent concurrency limits shared by all its ports,
QPs, peers and CQ shards. Separate runtimes or daemons that open the same
device have separate budgets. Of these three limits, only
`max_inflight_peer_reads` accepts zero.

| Setting | Configure on | Unit | Released when |
|---|---|---|---|
| `max_inflight_read_wrs` | Reader (data receiver) | One local READ WR | The WR completes or QP destruction succeeds. |
| `max_inflight_remote_writes` | Server supplying `remote_write` data | One nonempty write call | The reverse RPC ends. |
| `max_inflight_peer_reads` | Client supplying `remote_read` data | One nonempty read batch | Validation arrives or the original call ends. |

Use the [RDMA READ wait metrics](metrics.md#rdma-read-waits) to distinguish
source permit contention, SEND pacing and the credit RPC round trip.

#### Local READ work requests

The server issues READs for `remote_read` and the client issues them for
`remote_write`. A large payload is read by its receiver. Every posted WR
in a chain holds both a per-connection SQ permit (`K`) and a shared
per-local-NIC permit (`H`, default 32). The SQ permit is acquired first so a
congested connection does not reserve NIC capacity while waiting for its own
queue. Connection closure wakes blocked admission tasks without closing the
NIC semaphore used by other connections.

#### Outgoing writes

Each nonempty `remote_write` or `remote_write_all` reserves one source slot
on the selected NIC before reserving SEND bandwidth and advertising keys.
If the selected NIC has no free slot, the sender first looks for a healthy
path in the same session with a free slot and enough SEND bandwidth
within the remaining budget. Otherwise it waits on the selected NIC.
The wait uses the reverse RPC's response deadline, capped by the parent
request. An expired wait returns `Timeout`. The slot is released when the
reverse call completes, fails or is dropped. A successful reply follows READ
completion. On failure or cancellation, [remote DMA may still be in
flight](safe-boundaries.md#remote_write-and-transport-payloads).

Only the reader knows the destination layout and the number of WRs it will
post. Separate source slots and local READ credits let concurrent writes
in opposite directions make progress.
Stream writes consume no source slots.

During path recovery, a new port on the same NIC reuses the slot.
Exporting keys on another NIC requires a slot there too. The original keys
can still be used, so the source keeps both slots until the call ends.
If the replacement NIC is full, the export queues on its semaphore.
Concurrent refreshes for the same write share one slot on that NIC.
Both the slot wait and the SEND bandwidth wait run outside the source
mailbox, so other probes can still validate their reads. The source
rechecks the deadline after each wait and before exporting fresh keys.
The earlier of the request and refresh deadlines bounds the wait, including
when two writes moving in opposite directions each hold the other's slot.
Ending the write releases all its slots and wakes pending refreshes.

#### Reads by peers

By default, `max_inflight_peer_reads = 0` disables the client-side limit
and skips the extra RPC. The client reserves SEND bandwidth for the full
length of the advertised `read_regions` once per source port, even if the
server reads only part of the attachment or skips the read entirely.

Set `rdma.remote_memory.max_inflight_peer_reads` to a positive value such
as `32` to limit concurrent reads across all servers per client NIC and
charge SEND bandwidth for the ranges each server requests.

1. Advertising or refreshing regions consumes no SEND bandwidth. A handler
   that skips the read or requests zero bytes uses no credit.
2. After planning a nonempty `remote_read` or `remote_read_all` and
   reserving local RECV bandwidth, the reader calls
   `RdmaService/acquire_read_credit` on the chosen QP. The source reserves
   one slot for this batch and charges the selected port for the actual
   copy lengths, including repeated ranges. No READ WR is posted before
   the grant. Each batch adds one round trip.
3. Once the READs complete, the existing
   [validation RPC](safe-boundaries.md#read-first-then-validate) returns
   that batch's slot before asking the borrowing future to validate the
   source. The handler can continue working without holding the slot.
   If validation never arrives, the original request releases all remaining
   slots on success, error, cancellation, timeout or session failure.
   Abandoning a single READ without validation can therefore hold a slot
   until the enclosing call ends.

The client dispatches both acquisition and validation through its handler
pool. If `max_inflight_requests` is set, leave room for these reverse RPCs.
An acquisition that finds no free credit and no remaining handler capacity
returns `Overloaded` so a validation can run.

Closing a QP cancels pending acquisitions on that QP. The original
request keeps grants already issued, since a READ may be in flight.
A batch that has posted no WRs can reuse its grant on the same source
port. On migration it transfers the grant, releasing the old NIC's slot
before waiting for another NIC.
Returning to a previously charged port does not spend bandwidth twice.
A credit controls admission only. It cannot authorize buffer reuse or
replace completion or source validation.

#### Port bandwidth

Each physical port has independent send and receive budgets, each set to
the configured fraction of its active link speed. A 200 Gb/s link admits
23,750,000,000 payload bytes/s per direction at the default ratio. All QPs
and GIDs on the port share those budgets. The reader charges the sum of the
planned segment lengths to the receive budget before acquiring credits.
For `remote_write` the sender charges the sum of the copy lengths, including
repeated source ranges, once per port across retries and key refreshes.
Protocol overhead and traffic from other runtimes can raise wire counters
above this payload rate.

The port refresher runs every 15 seconds. A successful refresh updates
existing QPs in place and preserves previously reserved link time. Down
ports and ports with unknown speed reject new reservations. A ratio of
zero disables shaping and allows active links with unknown speed. All
configured concurrency limits still apply.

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
(including sender-port admission), source credits, local RECV bandwidth,
SQ/NIC permit waits and completion. A QP that closes or drains before the provider accepts the
first WR can be replaced within that same budget. RECV bandwidth reservations
are reused on the same local port during this retry. Once any WR is accepted,
the executing QP owns the entire batch through settlement. The request's
remaining budget independently limits the same stages. Setting the READ
budget to zero leaves request deadlines in force. With neither deadline,
an internal READ relies on completion or connection closure.

During key refresh and credit acquisition the reader identifies which budget
limits admission. The source enforces both its original deadline and the
control RPC deadline.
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
`read_wrs_in_use` (reserved and posted), `remote_write_limit`,
`remote_writes_in_use` (held write slots), `peer_read_limit`,
`peer_reads_in_use` (reserved or granted) and `read_bytes_per_sec_limit`
(sum across usable ports with known speeds, absent when disabled).
Startup logs include the limits under `RDMA remote memory admission configured`.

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
[source admission](../ruapc/src/rdma/source_admission.rs),
[READ execution](../ruapc/src/rdma/rdma_socket/read.rs) and
[READ admission and credits](../ruapc/src/rdma/rdma_socket/read/credits.rs), with
[deadline tracking](../ruapc/src/rdma/rdma_socket/read/pending.rs) in the core.
Tests cover concurrent admission, retirement races, short/full drain bounds,
shard fallback and cancelled permit waits. Routing and maintenance are
covered in [QP registry](qp-registry.md).
