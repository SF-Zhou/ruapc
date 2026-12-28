# QP routing and poller maintenance

Each completion queue (CQ) has one poll thread. Its `HashMap<u32, ConnState>`
maps local QP numbers to connections and their flow state. The verbs layer
maintains a separate [identity registry](wrid.md#live-qpn-leases-and-the-retired-floor)
to prevent stale completions from affecting a replacement QP.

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

A completion can arrive between posting the initial receives and adding
the connection to the poller's map. The shared inbox mutex closes this race.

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

Window-blocked sends wait for a completion, wake or housekeeping pass
and do not force spinning.
After `rdma.polling.poll_spin_us` (default 50 microseconds), the poller arms CQ
notifications, re-polls to close the event race, and sleeps on the completion
channel and wake pipe. Zero disables spinning.

When the published SEND window is full, a sender can go directly to the
bounded business queue. It still checks the route and request lifetime before
publishing the frame. The poller drains ingress in batches and returns those
queue slots together. Polling an empty queue arms a wake for its next
publication. If the FIFO already holds work and SEND credits run out, credit
return schedules the next drain.

While flushing, the poller refills an empty business FIFO so remaining SEND
credits can serve ingress messages in the same pass. Queued messages retain
priority over direct senders. The initial body delivery request uses the
[business queue](rdma-capacity.md#pending-business-sends). Validation requests,
validation replies and delivery receipts use a [separate priority queue](rdma-capacity.md#large-payload-admission-and-cleanup).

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

Each successful DATA receive on a live QP consumes one flow credit and
queues one buffer for repost, regardless of the number of frames. The
poller passes the completed buffer to dispatch if it can immediately
replace it from installed pool memory and fewer than one ring of buffers
are on loan. One loan lasts until the last view of the batch is dropped.
Otherwise the poller copies the completed bytes and reuses the same
registered buffer. Standalone ACKs always reuse their buffer.

When live copies reach [one ring of bytes](rdma-capacity.md#completion-credit-budget),
the poller withholds DATA credits. Standalone ACK credits and keepalives
can still pass. Dropping the last view that brings the copied byte count
below this level wakes the poller to resume normal credit return. A long
pause can trigger the peer's existing progress checks.

The poller never grows the pool or registers memory to replenish the ring.
Maintenance posts the queued buffers in chains of up to 32 before checking
for ACKs. Closure discards unposted replacements.

Only Tokio tasks parse RPC frames. The poller hands off a batch at 256
receive buffers and flushes any remainder at the end of each CQ drain.
The handoff timestamp starts each request’s relative timeout, so time spent
waiting for a dispatch worker consumes the caller’s budget.
The pool shares `rdma.polling.dispatch_workers` workers (default 32) across
pollers. Each has an unbounded Tokio channel.

For a single receive buffer, all pollers first try the same worker for
that session. This keeps serial calls on one dispatch task across QPs
when the worker is idle. If busy, or for larger batches, the poller scans
from its own home worker and chooses the first idle worker, then the
least busy if all are occupied. Load includes the
batch in progress. If every worker has at least 32 unfinished batches, a
one-shot task handles the new batch. Concurrent pollers can observe the
same backlog, so queues can grow beyond 32. Sending to a stopped worker
drops the batch.

A worker flushes ready managed replies after each batch and yields to
Tokio after eight consecutive batches. Once the queue empties, it checks
for more work until `rdma.polling.dispatch_spin_us` (default 50 microseconds)
has elapsed since the last batch. It yields first so newly woken callers
and handlers can run, then makes up to 64 spin iterations between yields.
This trades CPU time for fewer wakeups. Zero parks the worker immediately
on an empty queue.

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
