# Safety boundaries

`ruapc`, `ruapc-memory`, `ruapc-rdma-policy` and `ruapc-wire` forbid unsafe
Rust. Allocation, registration and verbs operations live in `ruapc-bufpool`
and `ruapc-rdma`.
Their safe interfaces retain posted local buffers until completion evidence
or successful QP destruction permits reclamation. Application remote sources
use the separate [validation and recovery contract](#application-read-source-validation-and-recovery)
below. See [remote-memory usage](remote-memory.md) for the public API.

## Registration and byte access

`BufferPool` owns an immutable ordered list of `Arc<dyn MemoryRegistrar>` and
registers each new backing block in that order, outside the allocator lock.
Buffer key lookups and QPs use zero-based positions in this list. These positions
do not identify a pool or validate that a buffer belongs to a QP's protection
domain; the runtime constructs its RDMA device list and registrar list together
to keep their order aligned.

Custom `MemoryRegistrar` implementations have an unsafe contract: registration
grants no independent access to bytes owned by pool buffers, and deregistration
must finish before backing memory is released. The pool drops registrations
already created on partial failure and restores the allocation budget. It keeps
registrars alive until all backing blocks have been released; each block drops
its registrations before its memory.

TCP, WebSocket and HTTP/2 need no memory registration. Their read regions
contain logical buffer lengths with zero addresses and keys. Reverse reads
route copy requests to the original borrowing future. Incoming data frames
resolve write targets through the waiter. RDMA exports source addresses
and keys for the connection's actual NIC. All transports advertise only the
[total writable length](remote-memory.md#spaces-and-copy-operations) to
the peer. The receiver checks incoming writes against its own target.

`ActiveDevice::register` and `QueuePair::connect` restrict one-sided remote
access to RDMA READ. The local NIC retains write access to the registered
memory for RECV and READ destinations, including the client's destination
for [`remote_write`](#remote_write-and-transport-payloads). An `rkey` covers
the entire registered block, so peers must still respect the advertised
source ranges and lifetimes.

The [buffer pool](../ruapc-bufpool/README.md#allocation) ensures that every
new block is fully zero-initialized before registration or slice access,
even if the kernel rejects an optional transparent huge page hint.
Reused buffers retain their contents. Mutable slices require exclusive
access, and logical buffer lengths determine which bytes a transfer exposes.

RDMA registration requires ordinary virtual addresses. QP creation requires
an RC QP and matching PD/CQ contexts, and rejects an external SRQ or raw context
pointer. Failure to destroy a QP or deregister an MR aborts the process before
device-visible memory can be freed.

## Completion and destination ownership

Posted destinations remain owned until all posted READs have completion
evidence or provider QP destruction succeeds. Timeout, cancellation, a dropped
result receiver and moving a QP to ERR do not authorize early release.
Forgetting an owner can retain resources indefinitely.

`ruapc-rdma` takes ownership of destination buffers, validates the concrete
READ plan and derives local addresses and keys itself. CQ-issued tokens are
the only completion authority; copied WRIDs and raw CQE metadata cannot
release buffers. See [WRID ownership](wrid.md) for token validation, posting
cursors and reclamation, and [capacity](rdma-capacity.md) for permits and CQ
retirement.

Stream receivers hold the `WriteTarget` mutex during each synchronous copy
or nonblocking read into destination slices.
Under that same mutex, `WriteTarget` moves its entire destination vector into
an owned READ plan and keeps the plan's recovery receiver in its place; no
await separates the two. CPU copies and competing transfers that access bytes
fail with `BuffersInUse` while the READ owns the vector. Empty and all-zero
batches still validate the request, spaces and operations, then succeed
without checkout.

Only that recovery receiver returns the vector. It resolves after all posted
work settles or provider QP destruction succeeds, including when the transfer
failed or its handler was cancelled, and for a plan that never posted. Early
READ failure notification does not resolve it. The next access to the target
restores a settled vector.

The original RPC seals the target on return or drop. A reverse handler
holding an older target reference cannot start another READ or CPU write
afterwards, so the final destination
set can be returned even if such references still exist. A vector that a READ
still owns is not returned: by default the call drops the recovery receiver
and reports the set unavailable, and the QP releases the memory once the READ
settles.

With [`wait_for_write_buffers`](remote-memory.md#wait-for-write-destinations),
the call awaits that receiver instead. If destinations remain unavailable
after the configured grace period, it closes the connection (and its QP)
executing the READ and waits without a further deadline. Waiting uses only a
weak connection reference, so it does not itself prevent QP destruction. This
guarantees local availability on a normally awaited return, not successful
transfer contents or a remote completion lease for borrowed read sources. See
the [API guide](remote-memory.md#wait-for-write-destinations) for return paths
and cancellation behavior.

[Lent write destinations](remote-memory.md#lend-write-destinations) use the
same owned target. A call moves the buffers out of the caller's `&mut` slots
and leaves empty buffers that own no memory, so the caller's borrow never
covers bytes that a READ can write. Only buffers returned by the target or its
recovery receiver are moved back. A call polled to completion always awaits
that receiver, as above. A dropped call restores the slots only when that
needs no wait, and a forgotten call leaves them empty while retaining the
original buffers indefinitely.

## Large-payload source ownership

Large RDMA requests and responses use transport-owned serialized source
buffers and the built-in `RdmaService/offer` and `finish` RPCs.
Publishing an offer installs the
immutable source in its connection's transfer table in the same synchronous
step that accepts the offer into the send queue. A send failure before that
step is safe to retry. Once accepted, cancellation, request expiry and
connection failure cannot trigger an automatic retry or return the source.
Offer acknowledgements are supervised independently of the business call.
An acknowledgement failure, expiry or supervision shutdown closes the
connection without releasing its unconfirmed sources. These tasks hold only
weak socket references so they cannot delay provider QP destruction.

The receiving connection validates the advertised length, region bounds and
allocation budget before posting an owned READ plan. It calls `finish` only
after every READ has completed successfully, or after deciding to post none
for an unwanted request or response. The source accepts `finish` on the same
physical QP that carried the offer. It releases the corresponding source and
replies whether the message remains valid. Request validity checks the
original waiter's binding and deadline. An application request can be bound
to the session even though its offer and finish use a specific QP. The receiver
dispatches only after a positive reply and another request-deadline check.

The public RDMA send API rejects application-generated requests for these two
reserved methods. Only transport code can send them, after source publication
or READ completion; a raw RPC call cannot fabricate completion evidence.

Transfer IDs are connection-scoped and never wrap. Receiver replay tracking
persists for the connection's lifetime, including after completed transfers
leave the active table. The two methods share ordinary RPC framing, routing,
response correlation and discovery. Their handlers reject non-RDMA transports;
incoming message dispatch is internal to the runtime. They share the same
`max_inflight_requests` cap as other RPCs; see
[admission and cleanup](rdma-capacity.md#large-payload-admission-and-cleanup)
for capacity requirements during nested calls.

Cancelling a receive task, abandoning a posted READ, or failing confirmation
moves the connection to ERR. Unconfirmed sources remain owned until provider
QP destruction succeeds; `RdmaSocket` destroys its QP before its transfer
table. Transfer cleanup deadlines close a connection rather than releasing
memory on a timer. A successful offer response acknowledges the receive task,
not READ completion. Peers must honor the advertised-memory protocol: a finish
RPC asserts that the peer has settled its READs and is not itself a local
CQ-issued completion token. Access to
registration keys is a trust boundary, even with this source-retention
protocol.

<a id="application-read-source-limitation"></a>

## Application read-source validation and recovery

`ReadSource<'a>` borrows an immutable `&'a [Buffer]` and caches its logical
layout. Constructing a source or attachment is infallible; the RPC checks read
and write attachment region limits before connection acquisition and source
publication. Local copy operations and transfer preparation validate their
layouts before accessing bytes, including empty batches. The client wrapper
borrows these buffers; ownership remains with the caller. The original request
future handles source operations while it is polled. The waiter stores only a
control-message route, never a source reference
or address that a background CPU reader can dereference.

`read_inline` accepts the original request ID and ordered source ranges.
The decoder limits the list to `MAX_COPY_OPS` entries. Before queueing work,
the handler checks each nonempty range against the source and the sum of the
lengths for overflow.
For each piece it reserves the frame's wire bytes, allocates storage for
the header and payload, and keeps the buffer and its byte permit together.
The source mailbox receives the ranges and a weak handle to that pair.
Cancelling the handler before the pair is claimed releases both resources,
even if the borrowing request future has been forgotten.

While polled, the borrowing future claims the buffer and permit together,
copies at most 1 MiB from its source, and returns the pair to the handler for
sending. If the handler is cancelled during the copy, the permit stays with
the buffer until the copy ends and the buffer is dropped. The source loop
serves at most `SOURCE_REQUEST_CAPACITY` pieces per poll.

The reader holds the destinations and a cursor into its own validated copy
plan. It assigns each packed frame the next spans in operation order, then
counts the actual bytes written there. An explicit-range frame, a packed
frame beyond the remaining plan, or a successful response before every
destination is filled fails the read. Dropping the
owning call seals its target, revoking access even from an already routed
frame. Bytes placed before failure follow the usual error-buffer rules.

### Routes belong to the request's connection

The waiter entry holds a request's source route and write target from the
moment its ID exists. Every access requires both the request ID and the
connection binding. `Context::msg_meta()` gives handlers read-only access to
the incoming metadata, including the request ID used for replies and transfers.
Streams use the exact TCP, WebSocket or HTTP/2 stream.
An RDMA application request uses its [logical session](rdma-connection.md#logical-sessions).
Responses and reverse RPCs may use another member of that session. A new
session to the same endpoint has a different binding. Probes, their source
validation and transport payload controls use the exact physical QP.

Before an attachment READ on a different remote registration domain or port, the reader calls
`RdmaService/read_regions` on that QP. The receiver checks the request ID
against the receiving QP's session and asks the original borrowing future
for admission on the selected port and addresses and keys on its registered device. The reader requires the same
ordered region lengths. This also applies to the reverse request implementing
`remote_write`. An unpolled future cannot export new keys. Re-export does
not validate the result of a READ or transfer ownership of posted work.

Request IDs are sequential and easy to guess. A reverse RPC from another
connection or from a unary HTTP exchange gets the same `Timeout` as one for
a missing request. A data frame from elsewhere is consumed without writing
anything and its acknowledgement, if requested, carries that error. These
checks do not authenticate the peer.

Each network response, including an explicit write frame's acknowledgement,
completes its waiter only when the message ID and connection ID both match.
A response on another connection leaves the waiter pending. Locally generated
unary HTTP responses complete their own unbound waiters.

A receive loop answers a write frame immediately if its send queue has room.
It can hand up to 1024 replies per connection to tasks while it continues
reading. If another acknowledgement would exceed that limit, the connection
closes.

### Read first, then validate

For an RDMA `remote_read` that transfers bytes, the reader waits for all READ
completions, then calls `MemoryService/validate_read_source` on the source peer.
It returns `Ok(buffers)` only if that call succeeds. Empty or
all-zero-length batches validate the connected request, advertised space and
copy ranges, then return the local buffers without I/O or a source-validation
probe.

The validation handler routes the probe to the original request future. A
positive answer is produced only while that future is polled with its immutable
source borrow. Background waiter membership alone cannot answer positively.
Assuming no request-ID reuse during the READ and validation window, a positive
answer after READ completion proves that the original source remained immutable
through that READ. Later source reuse cannot change the completed copy. Each
completed READ batch needs its own subsequent probe; a previous answer cannot
validate later READs.

Source operations honor the earlier of the original request's deadline and the
reverse RPC's deadline, and reject expiry before accessing the source or
validating it. Connection failure and waiter removal prevent new route lookups;
already-routed operations still require the original future to be polled.
The validity proof still depends on the live source borrow, not the clock or
waiter membership alone. A positive probe is not a local CQ-issued completion
token or a remote DMA completion lease.

The validation protocol assumes that a request ID cannot be reused while
an earlier request or probe can still affect the result. The waiter in each
`State` allocates IDs from a checked `u64` sequence. It skips all
[blocks leased to local clients](rdma-manager.md#request-identity), including
unused IDs after disconnect. Exhaustion rejects another block and a direct
allocation at the end of the sequence panics before wraparound. The same
numeric ID can exist in a different state. Connection binding and a positive
answer from the borrowing future remain essential.

Planned follow-up: once Rust stabilizes `!Forget` with the required destruction
guarantees, make borrowing request futures non-forgettable and simplify
post-READ `msgid` validation to a direct check of the original source's waiter,
avoiding the extra handoff to the source future. The constraint must survive
public future wrappers and cover safe ways to skip cleanup. Every completion,
cancellation and error path must
synchronously revoke validation eligibility before releasing the source borrow,
with validation ordered against revocation. READ completion must still precede
the probe, and the same request-ID non-reuse assumption applies. This plan
concerns `msgid` validation; inline copies still require protected source access.
Until then, the future-driven protocol above remains required.

### Cancellation, forgetting and source reuse

The source borrow is **not a remote DMA completion lease**. Timeout,
cancellation or failure can end the original request before an already posted
remote READ finishes. Once no wrapper or future borrows the source, the caller
can mutate or release its buffers without waiting for that READ. For example,
while the backing storage remains registered:

| Step | Source peer | Reader |
|---|---|---|
| 1 | Original request future borrows the immutable source. | Posts a READ. |
| 2 | Cancels the request and reuses the source storage after its borrow ends. | READ may still be in flight. |
| 3 | Original future can no longer service a probe. | READ completes, possibly with bytes from reused storage. |
| 4 | Probe cannot return a new positive answer. | Returns an error instead of a successful read result. |

Forgetting a future with safe `mem::forget` can also end the caller's borrow
without running its cleanup. A stale waiter or control route does not grant
source access: the forgotten future is no longer polled, so it cannot perform
an inline copy or produce a new positive validation answer. Probe requests may
instead wait until their deadlines, and forgotten resources can remain leaked.
An answer produced before forgetting remains valid only for the READ batch that
had already completed before that probe.

An unsuccessful probe, including a probe RPC error, can return completed
destinations in `RemoteIoError`. Its `recovered_buffers()`,
`take_recovered_buffers()` and `into_parts()` expose their bytes without clearing
them. Recovery permits reuse, **not acceptance as a valid transfer result**.

This protocol assumes cooperating peers. It rejects invalid read results but
does not prevent a failed READ from fetching bytes written after source reuse
or isolate those bytes from the reader. The
[destination ownership guarantee](#completion-and-destination-ownership) still
applies on failure.

### `remote_write` and transport payloads

`remote_write` and `remote_write_all` borrow an immutable `&[Buffer]`.
On streams, the write future reserves each frame's wire bytes and copies
the requested ranges into that frame before queueing it. The queue never
holds a reference to the borrowed buffers.

On RDMA, the reverse `read_into_target` RPC borrows the source while
awaiting the client's reply. The client reports success only after its
READs complete, so no separate `remote_read` validation probe is needed.
Failure, cancellation or forgetting the future can end the borrow while
remote DMA is still in flight. A failed transfer can therefore read bytes
from reused storage. Recovered destinations carry no guarantee of valid
results on failure.

The [large-payload protocol](#large-payload-source-ownership) retains separate
serialized sources until finish or successful QP destruction. It does not
extend that source-retention contract to application read attachments or
`remote_write` sources.

## Managed client ownership

The [Linux manager](rdma-manager.md) and its local applications form one
trust domain. The socket, descriptors and writable mappings must be protected
from other processes. The grant protocol assumes cooperative participants.
It cannot make an adversarial local process safe. Neither peer may fork and
continue allocating from the same inherited state.

The IPC rings occupy a separate size-sealed mapping. Each lane has one
producer and one consumer per direction. A lane-local lock serializes
publication in the local process. Request IDs are disjoint across lanes.
A callback stays on its parent's lane, including any later grant recovery.
The client ticket reserves its slot until return or drop. Completing the
slot withdraws it from further probes and transfers any RX view to the
stored result. Dropping the ticket also releases an unread result.
Release publication makes initialized bytes visible to an acquiring
reader. Its release of consumed space authorizes reuse only after copying.
The wakeup bit shares the cursor word so a waiter either observes progress
or arms the next publication. The socket wakeup itself conveys no ownership
or DMA completion evidence. IPC never borrows slices into recycled slots.

A managed client allocates and populates each application block before
sharing it. The daemon registers the data area in the same device order
as its RDMA pool. Attachment descriptors use an
arena ID, offset and logical length. The daemon resolves these only in the
sending connection's arena table and derives keys for the selected path.
The descriptor alone supplies no CPU access to borrowed sources. The
[buffer pool](../ruapc-bufpool/README.md#managed-pools-on-linux) owns mapping,
sealing and atomic grant details.

Request staging retires as a complete idle pool. The SDK
must account for every byte in public free nodes. Under its arena table
write lock the daemon independently checks that it exclusively owns every
staging arena. Each imported vector belongs to one pool. Its claim holds
the head and every other arena in that vector, including their registrations
and providers, until the last imported buffer drops.

After a session closes and growth stops, the daemon detaches the arena
table. New claims and lookups fail. Unrelated arenas can be released even
while a task retains the session. Neither lane EOF nor process exit
authorizes early release of a DMA hold. Borrowed application sources
continue to follow [read-then-validate](#application-read-source-validation-and-recovery).
Exporting a key supplies no completion evidence.

- **Serialized requests.** A separate grant owns the shared staging buffer.
  The SDK holds it for the call and seals it on return or drop. Each send
  attempt claims the exact region before touching its reserved prefix.
  Reframing and timeout refresh change only that prefix. A retry before
  acceptance can claim the original payload again. An accepted SEND moves
  the view to the queue or SQ, where a gathered WR holds every participating
  buffer through completion or successful QP destruction. A copying path
  can release the view once copying finishes. An offered READ source uses
  the [large-payload lifetime](#large-payload-source-ownership). Neither
  consuming a descriptor nor receiving an RPC reply settles outstanding
  DMA. The SDK defers recycling while any claim remains.
- **Reused requests.** An ordinary SEND response can reuse a request
  allocation only after forwarding has ended and a new exclusive claim
  succeeds. The SDK checks the receipt's generation and length and
  recovers the grant before exposing bytes.
- **Daemon RX storage.** A separate [per-state mapping](../ruapc-bufpool/README.md#managed-pools-on-linux)
  has a read-only data prefix on the SDK side. The daemon checks the
  request ID and connection before choosing the pool. An offer transfers
  the allocation to the owned READ plan. Publication requires successful
  READ completion and positive finish confirmation. A SEND can instead
  copy a complete demultiplexed payload into an available allocation.
  Only the completion matching the current waiter, connection and route
  can commit its publication. A racing loss or a local enqueue failure
  revokes an unclaimed publication. If a reader has already acquired the
  bytes, only the last view can return the allocation. The SDK validates
  offset, generation and length and takes the publication **before**
  matching the ticket, so a late reply also returns its storage. An idle
  sweep can deregister the whole pool only after all readers and DMA
  holds have released their allocations. A surviving view retains the
  mapping across disconnect. No SDK allocator can reuse its backing.
- **Borrowed sources.** The original call publishes the initial read ranges.
  A post-READ validation or a request to export keys on a replacement path
  needs a fresh round trip through the original borrowing future. Its mailbox
  has no source pointer. Dropping a call removes the mailbox route and
  forgetting the future leaves it unable to answer. A connection, waiter,
  descriptor or delayed answer to another probe cannot validate a new READ.
  The same source-reuse limitations described above apply across processes.
- **Destination vectors.** The client moves the whole vector into a grant,
  leaving lent slots empty. One shared atomic word orders a daemon claim
  against the owner's seal. A claim imports only the exact ordered vector.
  The final imported buffer releases the claim, so a posted READ retains
  ownership until actual settlement. A later claim is possible only before
  sealing. Cancellation is safe even if its IPC notification is delayed.
- **Recovery.** A failed call may expose recovered memory without valid
  results. The client can request closure of a pending READ's path after
  grace expires. Only a released claim authorizes recovery. Abandoning
  recovery preserves the hold. A single SDK task per state checks outstanding
  sealed grants across lanes and both pools on one timer. It returns recovered
  vectors to waiting calls and releases abandoned ones, even after the link
  closes. If the task stops with a live waiter, the waiter resumes checking
  the same sealed grant. An abandoned allocation may remain held indefinitely
  if the runtime stops before settlement. Losing the daemon terminates live
  clients. Restart creates fresh connections and arenas.
- **Callbacks.** The callback token resolves the original session. The daemon
  preserves the request ID and region lengths in the forwarded metadata and
  clears region addresses and keys. A callback's
  `remote_read` grants the daemon exclusive access to its destinations.
  Its [`remote_write`](#remote_write-and-transport-payloads) borrows sources
  through a nested RPC bound to the original callback's write target.

## Validation

Logical spaces and immutable read sources live in
[`ruapc-memory`](../ruapc-memory/README.md). The application paths are implemented
in [client attachments](../ruapc/src/client/with_buffers.rs),
[write targets](../ruapc/src/remote_memory/write_target.rs) and
[RDMA transfers](../ruapc/src/rdma/rdma_socket/read.rs).

Run the checks in [CONTRIBUTING.md](../CONTRIBUTING.md). Relevant tests cover
registration rollback, overlap and overflow, partial posting, cancelled READs,
completion identity, exclusive write targets, large-payload framing and
confirmation, and buffer recovery. Compile-fail
rustdoc examples check that safe callers cannot construct completion proofs or
implement an unaudited registrar. Tests exercise these contracts; they do not
constitute a proof of soundness or a performance guarantee.
