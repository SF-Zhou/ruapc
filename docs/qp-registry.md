# QP routing and poller maintenance

Each CQ poll thread owns a `HashMap<u32, ConnState>` keyed by the provider's
local QP number. This connection map is separate from the verbs CQ's live
identity registry: the former routes completions and maintains flow state;
the latter prevents identity reuse while QPs or borrowed completions can
still matter. This page owns routing and poll-loop scheduling; see
[completion identities](wrid.md), [capacity](rdma-capacity.md), and
[connection establishment](rdma-connection.md) for the adjacent contracts.

## Completion routing

The poller looks up `completion.qp_num()` and checks the connection's immutable
sequence floor before passing the CQ-issued token to `QueuePair::complete`.
Only accepted completions update flow credits; the QP owns the
[identity and completion checks](wrid.md). Established routing requires a
hash lookup and floor comparison, without locking the CQ identity registry
or allocating an entry per completion.

The connection map retains its peak allocation rather than a history of every
QPN. Full hash-map scans can therefore scale with retained capacity after a
connection peak, even when few connections remain.

## Initial-receive publication

A QP can receive a completion before its connection reaches the poller's map:
initial receives must be posted before the peer can send. Registration uses
the shared inbox mutex as a publication barrier:

1. Allocate receive buffers before taking the inbox mutex; verify the QP and
   reservation belong to this poller's CQ.
2. Hold the mutex across initial receive posting and inbox insertion, setting
   `has_incoming` before unlocking.
3. On a routing miss, take that same mutex, drain the inbox and retry routing.
   Bypass the hint because it may still be false while receives are posted.

A failed setup can leave no registered owner; its completion is discarded and
QP ownership handles cleanup. Normal drains and the poll after notification
arming use this same path. Established-QPN hits avoid the inbox mutex.

While an accepted QP has a prepare lease, the poller checks the lease on
receive before dispatching frames. A live lease permits physical control
traffic. The [activation RPC](rdma-connection.md#establishment-and-activation)
runs through normal DATA dispatch and enables session traffic on success.

## Bounded drains and maintenance

A drain processes at most 16 batches of 64 CQEs (1024 completions); a short
batch returns earlier. This bounds work before maintenance and shutdown
checks even under continuous traffic. A short nonempty batch is not an empty
CQ and cannot release retired [capacity reservations](rdma-capacity.md#retirement-and-credit-reuse).

CQE handling and registration add touched QPNs to a deduplicated dirty list.
The poller maintains those connections after draining, including completions
found after notification arming, so credit publication and pending sends do
not wait for a periodic scan. List membership belongs to the poll thread and
needs no shared atomic per CQE.

A separate list tracks [transport progress](rdma-connection.md#fast-stall-detection).
The first post requiring observation wakes the poller. Both registration and
wake handling check for an armed watch, covering either order of arrival.
The poller samples the list after drains about once per millisecond and
caps idle sleep at 1 ms while the list is nonempty. Each entry carries the
QP number and connection ID so a replacement cannot inherit an old watch.
The poller disarms idle watches and rechecks for racing posts. These
observations cannot settle a WR or release a credit.

Every 100 ms a full pass checks keepalives, READ deadlines and teardown that
became ready without a CQE. Pending-send and error wakeups queue
their QPN once (a per-socket flag deduplicates them) and only those
connections join the dirty list, so wake cost does not grow with the number
of connections on the CQ. The poller clears a socket's flag before
maintaining it, and consumes the shared wake hint before maintenance, so a
concurrent wake requests another pass.

Wakers write the wake pipe only while the poll thread announces that it is
sleeping. The poll thread sets that flag and rechecks the wake hint before
`poll(2)`; both sides use sequentially consistent operations, so either the
sleep is skipped or the pipe is written. A busy poller costs senders no
syscall.

Only receive-buffer deficits remain dirty for timed recovery: retry every
100 microseconds while busy and use a 1 ms idle wait. Window-blocked sends
wait for a completion, wake or housekeeping pass and do not force spinning.
After `rdma.polling.poll_spin_us` (default 50 microseconds), the poller arms CQ
notifications, re-polls to close the event race, and sleeps on the completion
channel and wake pipe. Zero disables spinning.

While flushing, the poller refills an empty business FIFO so remaining SEND
credits can serve ingress messages in the same pass. Queued messages retain
priority over direct senders. Payload-transfer RPCs use the same queue. Queue
bounds and deadline admission are in
[pending business sends](rdma-capacity.md#pending-business-sends).

### NUMA placement on Linux

With `rdma.polling.numa_affinity` enabled (default), each CQ thread
intersects its inherited CPU set with the CPUs on the NIC's NUMA node.
It keeps the original mask when topology is unavailable or the local set
cannot accommodate the configured CQ threads on that node plus one CPU.
The kernel can balance the threads within the mask. This hint never
widens the allowed set or changes memory policy. Set the option to
`false` to retain externally managed placement. The standalone
[manager](rdma-manager.md#data-workers) also sizes its runtime at startup.

## Receive dispatch

The poll thread never parses RPC frames. One receive completion consumes one
flow credit regardless of how many frames it contains. Received buffers are
batched and handed to `rdma.polling.dispatch_workers` Tokio tasks (default 32)
that walk the frames and dispatch messages. The flush threshold is 256 receive
buffers; a CQ drain also flushes its remaining batch before returning.

Each worker has an unbounded Tokio mpsc queue shared by the pollers. Each
poller clone gets a home worker in round-robin order. Every batch goes to
the first idle worker in a circular scan from home. A worker stays busy until
it finishes its current batch. If all workers are busy, the poller uses the
first worker with the fewest unfinished batches. If all have at least 32,
a one-shot Tokio task handles the batch. Concurrent pollers may observe the
same backlog before enqueueing, so queues can grow beyond 32. A failed send
to a stopped worker drops the batch.

With a continuously ready queue a worker yields to Tokio after eight
batches. Nonblocking receives can otherwise keep the runtime thread busy
indefinitely, delaying handlers and other dispatch tasks on that thread.
The worker finishes each batch and publishes the ready replies before
yielding.

After a batch, a worker keeps checking its queue for `rdma.polling.dispatch_spin_us`
(default 50 microseconds),
yielding to the runtime between checks, before parking on the queue. Waking a
parked worker from the poll thread costs a futex wake and thread wake-up
latency in each direction of a round trip; a spinning worker registers no
receiver waker, so the poller's enqueue wakes nothing. On a pinned 32-core
mlx5 run this halves serial echo latency (about 25 to 14 microseconds) at a
few percent of concurrent throughput. Zero disables this.

Small received frame batches (up to 1 KiB total) are copied out so registered
receive buffers can be reused promptly; larger batches retain the zero-copy
path. This reduces receive-pool pressure without moving parsing onto the poller.
A drain's replacement receives are queued and posted as linked chains (up to 32
per provider call) when maintenance starts, before it publishes ACKs; the peer
can only use those slots after such an ACK, so batching adds no
receiver-not-ready retries. A closed connection drops its pending replacements
instead of posting them.

## Closing a connection

Closing a socket marks it failed, closes READ admission, fails posted READ
waiters without releasing their DMA holds, and wakes the poller.
The poll thread performs the provider QP transition to ERR, serialized with
receive reposting. A repost already in progress therefore precedes the ERR
flush. Posting a receive after that flush can leave it without a completion
on providers such as Soft-RoCE, preventing teardown.

Successful receive completions queued before closure still settle their
receive counts, but do not dispatch messages or replenish the receive ring.
On the first error pass the poller closes the pending SEND receiver and
hands it and the staged FIFO to the [session](rdma-connection.md#unposted-requests-on-a-failed-qp).
The supervised task drains the FIFO and receives until all previously
reserved slots have been published or released. Frame decoding and waits
for capacity run outside the poller. The task holds no reference to the
retired QP. Buffers removed for aggregation or posting cannot be recovered
from this handoff.
Removal requires the provider ERR request, settled receive/ACK flow, empty
pending sends, and closed, idle READ admission with no pending batches.
Waiting for every SQ permit also covers a poster paused before registering
its READ batch. See [READ admission and failure](rdma-capacity.md#read-admission-and-failure)
for permit recovery.

Fatal shutdown closes admission, requests ERR, and fails READ batches for all
incoming and registered connections before releasing any socket owner. It
notifies incoming ordinary waiters explicitly; registered-connection guards
notify theirs when the connection map is cleared. External socket owners can
delay QP destruction. ERR and failure notification do not themselves release
DMA memory; see
[destination ownership](safe-boundaries.md#completion-and-destination-ownership).

## Implementation and regression coverage

[Poller routing](../ruapc/src/rdma/poller/mod.rs),
[wakeups](../ruapc/src/rdma/poller/wake.rs),
[per-connection maintenance](../ruapc/src/rdma/poller/conn.rs),
[flow control](../ruapc/src/rdma/poller/flow.rs) and
[dispatch](../ruapc/src/rdma/poller/dispatch.rs) own these paths.
Adjacent tests cover early receive publication, stale routing, bounded drains,
dirty-list maintenance, minimum-window ACK behavior, and shutdown. Verbs
identity tests are indexed in [WRIDs](wrid.md).
