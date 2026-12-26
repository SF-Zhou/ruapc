# Safety boundaries

`ruapc`, `ruapc-memory`, `ruapc-rdma-policy`, `ruapc-schema` and `ruapc-wire`
forbid unsafe Rust. Allocation, registration and verbs operations live in
`ruapc-bufpool` and `ruapc-rdma`. Their safe interfaces retain posted local
buffers until completion evidence or successful QP destruction permits
reclamation. Application read sources have a separate
[validation and recovery contract](#application-read-source-validation-and-recovery).
See [remote-memory usage](remote-memory.md) for the public API.

## Registration and byte access

`BufferPool` owns an immutable ordered list of `Arc<dyn MemoryRegistrar>` and
registers each new backing block in that order, outside the allocator lock.
Buffer key lookups and QPs use zero-based positions in this list. An index
alone cannot identify a pool or validate a buffer's protection domain. The
runtime builds its device and registrar lists together in the same order.

Implementing `MemoryRegistrar` is unsafe. A registrar may retain memory
only to keep the registration alive. It must never expose the backing block
to callers or access its bytes independently of the pool's allocations.
CPU and device access must respect each allocation's lifetime and borrowing
rules. Dropping a registration must end all use of its region before returning.

On partial failure the pool drops completed registrations and restores the
growth budget. Registrars outlive the blocks, and each block drops its
registrations before its backing memory.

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

The [buffer pool](../ruapc-bufpool/README.md#allocation) zero-initializes
new ordinary blocks before registration or slice access,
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
the only completion authority. Copied WRIDs and raw CQE metadata cannot
release buffers. See [WRID ownership](wrid.md) for token validation, posting
cursors and reclamation, and [capacity](rdma-capacity.md) for permits and CQ
retirement.

Stream receivers hold the `WriteTarget` mutex during each synchronous copy
or nonblocking read into destination slices. Under the same mutex a direct
RDMA transfer moves the whole destination vector into an owned READ plan and
installs its recovery receiver without yielding. While the plan owns the set,
CPU copies and competing READs fail with `BuffersInUse`. A validated zero-byte
batch needs no checkout.

The receiver returns the vector only after settlement, including on failure
or cancellation. A plan that posted nothing can return it immediately.
Early READ failure notification alone cannot return it. The next access
restores a settled vector to the target. [Managed clients](#managed-client-ownership)
use a sealed grant to recover the vector from the daemon.

Returning or dropping the original call seals the target. Even a handler
holding an old reference can no longer start a READ or CPU copy. By default,
if a direct READ still owns the vector, the call drops its recovery receiver
and reports the set unavailable. The QP retains the buffers until settlement.

With [`wait_for_write_buffers`](remote-memory.md#wait-for-write-destinations),
the call awaits recovery. After the grace period it requests closure of the
executing QP and waits without a further deadline. A weak connection reference
lets the QP be destroyed while recovery waits. A return guarantees local
availability only. It does not establish transfer success or completion of
remote DMA against borrowed sources.

[Lent write destinations](remote-memory.md#lend-write-destinations) use the
same target. A call replaces each buffer in its caller's `&mut` slots with an
empty buffer that owns no memory. Only recovered buffers can move back, so
the slots never alias memory a READ can write. A returning call always waits
for recovery. A dropped call can restore the slots only without waiting.
Forgetting a call while it holds the buffers leaves the slots empty.

## Large-payload source ownership

Large RDMA requests and responses use transport-owned serialized sources
and the built-in `RdmaService/offer` and `RdmaService/finish` RPCs. The sender
installs the immutable source in its transfer table in the same synchronous
step that accepts the offer into the send queue. Only failures before that
step permit retry. After acceptance, cancellation, expiry and connection
failure cannot return the source or trigger a retry.

A separate task supervises the offer acknowledgement. A missing or failed
acknowledgement or a stopped supervisor closes the connection and leaves
unconfirmed sources in the table. The task holds only a weak socket
reference, so it cannot delay provider QP destruction.

The receiving connection validates the advertised length, region bounds and
allocation budget before posting an owned READ plan. It calls `finish` only
after every READ has completed successfully, or after deciding to post none
for an unwanted request or response. The source accepts `finish` on the same
physical QP that carried the offer. It releases the corresponding source and
replies whether the message remains valid. Request validity checks the
original waiter's binding and deadline. An application request can be bound
to the session even though its offer and finish use a specific QP. The receiver
dispatches only after a positive reply and another request-deadline check.

The public RDMA send API reserves both methods for the transport. Their
handlers require a physical RDMA binding and share RPC framing, routing,
response correlation, discovery and the `max_inflight_requests` cap with
other methods. Transfer IDs are connection-scoped and never wrap. Replay
tracking lasts for the connection's lifetime. See
[admission and cleanup](rdma-capacity.md#large-payload-admission-and-cleanup)
for capacity requirements during nested calls.

Cancelling a receive task, abandoning a posted READ or failing confirmation
moves the connection to ERR. A cleanup timeout closes the connection.
The socket's `QpTransport` destroys the provider QP before dropping the
table or refunding credits for unpolled READs. Session removal alone
releases neither resource.

A successful offer response acknowledges only the start of a receive task.
A `finish` RPC is the peer's assertion that its READs have settled. It carries
no local CQ-issued completion token. Giving peers registration keys requires
trust in their adherence to this protocol.

<a id="application-read-source-limitation"></a>

## Application read-source validation and recovery

`ReadSource<'a>` borrows an immutable `&'a [Buffer]` and caches its logical
layout. The RPC checks both attachment counts before acquiring a connection
or publishing a source. Local copies and transfer preparation check layouts
before accessing bytes, even for empty batches. Only the original request
future can service a source operation while polled. The waiter stores a
control route with no source pointer a background CPU task can dereference.

`read_inline` accepts the original request ID and ordered source ranges.
The decoder limits the list to `MAX_COPY_OPS` entries. Before queueing work,
the handler checks each nonempty range against the source and the sum of the
lengths for overflow. For each piece the handler encodes the frame header,
reserves the full wire byte count and allocates payload space. It keeps the
buffer and its byte permit together.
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
planned byte arrives fails the read. Dropping the owning call seals its
target, revoking access even from an already routed frame. Bytes placed
before failure follow the usual error-buffer rules.

### Routes belong to the request's connection

The waiter stores the source route and write target when allocating the
request ID. Using either requires a matching ID and connection binding.
`Context::msg_meta()` gives handlers read-only access to the incoming
metadata, including the request ID.

- Streams use the exact TCP, WebSocket or HTTP/2 stream.
- RDMA application calls use a [logical session](rdma-connection.md#logical-sessions).
  Responses and reverse RPCs can use another member of the session. A new
  session to the same endpoint has a different binding.
- RDMA health probes, their source validation and large-payload controls
  use the exact physical QP.

The handler retains the ingress QP's remote registration domain and port
even after QP destruction. A sibling with the same domain and port can
reuse the keys and bandwidth reservation. Before a READ on a different
domain or port, the reader calls `RdmaService/read_regions` on the selected
QP. The peer checks the ID against that QP's session and obtains bandwidth
admission for the selected port. Exporting fresh keys requires polling the
original borrowing future. The ordered region lengths must match the original
list. This also applies to the reverse request behind
`remote_write`. Fresh keys provide no READ completion or validation evidence.

IDs are predictable. A failed route lookup gives `Timeout` for a missing
request, wrong connection or unary HTTP exchange. A method can reject
invalid metadata before lookup. For example, `read_into_target` returns
`MissingBufferInfo` if read regions are absent. An unmatched data frame is
consumed without writing and its acknowledgement, if requested, reports
`Timeout`. These checks do not authenticate the peer.

A network response, including a write acknowledgement, must match both
the message ID and connection binding to complete a waiter. Locally
generated unary HTTP responses complete their own unbound waiters.
Stream receive loops share a [deferral limit](../DESIGN.md#message-ownership-and-framing)
between write acknowledgements and rejections. Exceeding it closes the
connection.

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
completed READ batch needs its own subsequent probe.

Source operations reject expiry at the earlier of the original request's
deadline and the reverse RPC's deadline. Removing the waiter prevents
new route lookups. Already routed operations still require the original
future to be polled. A positive probe grants no remote DMA completion lease.

The waiter in each `State` allocates IDs from a checked `u64` sequence. It
skips all [blocks leased to local clients](rdma-manager.md#request-identity),
including unused IDs after disconnect. Exhaustion rejects new block leases,
and direct allocation panics before wraparound. Different states can issue
the same numeric ID, so connection binding and a fresh answer from the
borrowing future remain essential.

### Cancellation, forgetting and source reuse

The source borrow is **not a remote DMA completion lease**. Timeout,
cancellation or failure can end the original request before an already posted
remote READ finishes. Once no wrapper or future borrows the source, the caller
can mutate or release its buffers without waiting for that READ. The following
sequence illustrates the risk while the backing storage remains registered.

| Step | Source peer | Reader |
|---|---|---|
| 1 | Original request future borrows the immutable source. | Posts a READ. |
| 2 | Cancels the request and reuses the source storage after its borrow ends. | READ may still be in flight. |
| 3 | Original future can no longer service a probe. | READ completes, possibly with bytes from reused storage. |
| 4 | Probe cannot return a new positive answer. | Returns an error instead of a successful read result. |

Forgetting a future with safe `mem::forget` can also end the caller's borrow
without running its cleanup. A stale waiter or control route does not grant
source access. The forgotten future is no longer polled, so it cannot perform
an inline copy or produce a new positive validation answer. Probe requests may
instead wait until their deadlines, and forgotten resources can remain leaked.
An answer produced before forgetting remains valid only for the READ batch that
had already completed before that probe.

An unsuccessful probe, including a probe RPC error, can return completed
destinations in `RemoteIoError`. Its `recovered_buffers()`,
`take_recovered_buffers()` and `into_parts()` expose their bytes without clearing
them. **Treat recovered bytes as invalid transfer results.** The buffers
can be reused.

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

The SDK allocates and populates each application block before sharing it.
The daemon registers its data in the same device order as the RDMA pool.
Descriptors carry an arena ID, offset, logical length and grant generation
(zero for a borrowed read source). The daemon looks them up only in the
sending connection's arena table and derives keys for the selected path.
The descriptor alone supplies no CPU access to borrowed sources. The
[buffer pool](../ruapc-bufpool/README.md#managed-pools-on-linux) owns mapping,
sealing and atomic grant details.

Staging retires only as a complete idle pool. The SDK must account for
every byte on its public free lists. Under its arena table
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
- **Daemon RX storage.** Each SDK state maps [RX data](../ruapc-bufpool/README.md#manager-owned-replies)
  read-only. The daemon checks the waiter and connection before selecting
  that pool. An offered response can use an owned READ plan. Publishing it
  requires successful completion and positive `finish` confirmation. A SEND
  can copy its payload to an available allocation. On a miss the daemon can
  deliver via the ring and warm the pool in the background, returning the
  warmup buffer before releasing the maintenance lock.
  A mismatched waiter, connection or route, or an enqueue failure, revokes
  an unclaimed publication. The SDK checks the offset, generation and
  length and takes the publication **before** matching the ticket. This
  lets it release late replies. Only the last view can return an acquired
  allocation, even after disconnect. Idle deregistration requires all
  readers and DMA holds to release their allocations.
- **Borrowed sources.** The original call publishes the initial read ranges.
  A post-READ validation or a request to export keys on a replacement path
  needs a fresh round trip through the original borrowing future. Its mailbox
  has no source pointer. Dropping a call removes the mailbox route and
  forgetting the future leaves it unable to answer. A connection, waiter,
  descriptor or delayed answer to another probe cannot validate a new READ.
  The same source-reuse limitations described above apply across processes.
- **Destination vectors.** For a nonempty write space the client moves
  the whole vector into a grant. Sets totaling zero bytes stay in the SDK.
  One shared atomic word orders a daemon claim against the owner's seal.
  A claim imports only the exact ordered vector.
  The final imported buffer releases the claim, so a posted READ retains
  ownership until actual settlement. A later claim is possible only before
  sealing. Cancellation is safe even if its IPC notification is delayed.
- **Recovery.** A failed call may expose recovered memory without valid
  results. The client can request closure of a pending READ's path after
  grace expires. Recovery requires a sealed grant with no outstanding
  claim. Abandoning recovery preserves the hold. One SDK task per state
  checks sealed grants across lanes and both pools on one timer. It returns
  recovered vectors to waiting calls and releases abandoned ones, even after
  the link closes. If the task stops, a live waiter resumes checking the
  same sealed grant. An abandoned allocation may remain held indefinitely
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

The [CI tests](../.github/workflows/rust.yml) cover
registration rollback, overlap and overflow, partial posting, cancelled READs,
completion identity, exclusive write targets, large-payload framing and
confirmation and buffer recovery. Compile-fail rustdoc examples check that
safe callers cannot construct completion proofs or implement an unaudited
registrar.
