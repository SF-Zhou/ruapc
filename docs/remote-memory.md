# Remote memory

Clients attach immutable read sources and either owned or
[lent write destinations](#lend-write-destinations). Handlers use
`Context::remote_read` and `Context::remote_write` to copy bytes between those
attachments and their own buffers.

TCP, WebSocket and HTTP/2 use [data frames](#stream-transports-data-frames).
RDMA uses READ in both directions. For a write, the client reads from the
handler. Unary HTTP supports neither reverse RPCs nor data frames.

The [project example](../README.md#example) shows a complete service with
lent destinations. This guide covers whole-space helpers, owned destinations
and recovery. For local copies and planning, see the
[memory crate](../ruapc-memory/README.md).

## Spaces and copy operations

Each space concatenates its buffers' logical lengths. A
`CopyOp { src_offset, dst_offset, len }` uses byte offsets across the entire
space, so buffer boundaries can differ between source and destination.

Set each buffer's logical length with `Buffer::set_len` before use. Pool
allocations initially expose the full size class (`len() == capacity()`),
and reused bytes retain their contents.

| Operation | Source space | Destination space |
|---|---|---|
| `remote_read(ops, local)` | Client read attachments | Handler's `local` buffers |
| `remote_write(ops, &local)` | Handler's `local` buffers | Client write attachments |
| `remote_read_all()` | Entire client read space | Newly allocated handler buffers |
| `remote_write_all(&local)` | Entire `local` space | Beginning of client write space |

Both write methods borrow `&[Buffer]` and return `Result<WriteReceipt>`.
For one buffer, use `ctx.remote_write_all(std::slice::from_ref(&buffer)).await?`.
Handlers can share an immutable source concurrently. Coordinate separate
writes to the same destination.

- `ctx.remote_read_space()?` exposes each source region in order. An empty
  list gives `MissingBufferInfo`. Zero-length regions count toward the
  region limit. `remote_read_all()` allocates one buffer per nonempty region.
- `ctx.remote_write_len()?` returns the total writable bytes. Only this sum
  travels to the server in `MsgMeta.write_len`. The client keeps the layout.
  A zero total omits the field, and the length query and both write methods
  return `MissingBufferInfo`. Use `ctx.sent_nothing()` to reply without a
  transfer. The client still recovers the attached set as usual.

The read and write spaces each support up to 1024 buffers (`MAX_REGIONS`)
in the same call. RDMA carries the read descriptors in request metadata,
including when a large payload travels by READ. The inline frame carrying
those descriptors must fit the [negotiated `max_msg_size`](rdma-connection.md#parameter-negotiation-and-validation).
For example, a 16 KiB inline limit can rule out a full list of read
descriptors.

Each batch supports up to 1024 operations (`MAX_COPY_OPS`).
Transfers require a connected handler and the corresponding remote space.
They check for overflow, out-of-bounds ranges and overlapping destinations
before I/O. Source ranges may overlap.
Zero-length operations count toward the limit but ignore both offsets.
An empty or all-zero batch still validates the connection and spaces,
then returns without checking out destinations or doing I/O.

### Choosing a buffer pool

- **Streams** accept unregistered buffers, including those from
  `BufferPool::new(Vec::new())`. Read regions carry lengths with zero addresses
  and keys.
- **Direct RDMA** requires registration on the selected path's device. Use
  `ctx.state.buffer_pool` for registration on all of the context's NICs.
  Before the first READ is posted, the runtime can
  [switch paths and refresh keys](safe-boundaries.md#routes-belong-to-the-requests-connection).
- **[Managed RDMA](rdma-manager.md)** requires every source and every buffer
  in a nonempty write space to come from that context's `state.buffer_pool`.
  A callback's nonzero `remote_read` also requires every local destination
  to come from this pool, including buffers outside the selected ranges.
  The daemon registers the memory and handles the network transfer.

For either RDMA mode, even zero-length entries in a read attachment or a
nonzero write space need backing memory. Call `set_len(0)` on an allocated
buffer. `Buffer::empty` has no backing allocation.

By default, RDMA reserves SEND bandwidth for the advertised attachment
length once per source port, including across pre-acceptance retries.
With [peer read limits](rdma-capacity.md#nic-limits) enabled, the client
reserves bandwidth only for the ranges requested by each `remote_read`.
Each nonempty RDMA `remote_write` reserves a separate source slot per
source NIC and charges the sum of the copy lengths, including repeated
ranges, once per source port.

## Stream transports: data frames

A batch can span multiple frames. Each carries up to 1 MiB of raw bytes
and names a request pending on the receiving connection. The placement
field determines how the receiver applies those bytes.

- `remote_write` sends explicit destination ranges for the original call's
  attached write space. Adjacent destinations in operation order can share a
  range. Each frame holds at most 1024 ranges whose lengths add up to its raw
  byte count. The client's receive loop applies the bytes and answers the
  final frame on the same connection. A successful acknowledgement completes
  the write.
- `remote_read` keeps its destination buffers and validated copy plan with a
  local waiter. Its reverse call to `MemoryService/read_inline` sends the
  source ranges in operation order. The original borrowing future gathers
  the requested source bytes, and the client sends packed frames followed by
  the RPC response. As bytes arrive, the reader scatters them through the next
  destinations of its own plan, including across frame boundaries. Success
  requires both a successful RPC response and complete delivery.

An explicit frame sent to a packed target, or a packed frame sent to an
explicit target, fails the transfer. An out-of-bounds frame also causes the
target to refuse subsequent frames, so a write's final acknowledgement reports
an earlier refusal. Returning or dropping the owning call seals the target,
including for a frame already routed to it. The receive loop consumes bytes
for a gone or sealed request to preserve framing.

For each write frame, the handler copies the requested bytes from its
borrowed source into the frame. The send queue owns the copy, so queued
frames can outlive a cancelled write without retaining the source. On
receive, TCP can read directly into destination slices. WebSocket and
HTTP/2 copy from incoming chunks.

Every connection has an 8 MiB budget for data frames in preparation, in the
queue and being written. A producer reserves the encoded header and raw byte
count before allocating or gathering the payload, then takes a queue entry
when the frame is ready. Producers waiting for bytes keep their place and
leave the queue available for other messages. A frame releases its reservation
when the transport finishes with it or drops it.

A receive loop that cannot queue an acknowledgement immediately hands it to a
task and continues reading. These tasks share the
[per-connection deferral limit](../DESIGN.md#stream-admission-and-batching)
with request rejections. See [connection-bound routes](safe-boundaries.md#routes-belong-to-the-requests-connection).

The [stream frame metrics](metrics.md#runtime-metrics) measure frame and byte
counts, including frames whose bytes fail to reach a write space. They also
cover stream writes, which run without a reverse RPC.

## Copy a client's read space into its write space

The handler pairs a `WriteReceipt` with its response using `into_reply`.
The generated clients implement the same `BlobService` trait.

```rust
use ruapc::{BufferReply, Context, Result};

#[ruapc::service]
trait BlobService {
    async fn copy(&self, ctx: &Context, req: &()) -> Result<BufferReply<u64>>;
}

struct Blob;

impl BlobService for Blob {
    async fn copy(&self, ctx: &Context, _req: &()) -> Result<BufferReply<u64>> {
        let data = ctx.remote_read_all().await?;
        let total = data.iter().map(|buffer| buffer.len() as u64).sum();
        let receipt = ctx.remote_write_all(&data).await?;
        Ok(receipt.into_reply(total))
    }
}
```

Register `Blob` and create a client context as in the [quick start](../ruapc/README.md#quick-start).
Allocate both buffers from that context's pool.

```rust,ignore
let mut src = ctx.state.buffer_pool.allocate(4)?;
src.set_len(4);
src.copy_from_slice(b"Rua!");
let mut dst = ctx.state.buffer_pool.allocate(4)?;
dst.set_len(4);

let client = ruapc::Client::default();
let transfer = client
    .with_read_buffer(&src)
    .with_write_buffers(vec![dst]);
let reply: BufferReply<u64> = transfer.copy(&ctx, &()).await?;
let (total, destinations) = reply.into_parts();
assert_eq!(total, 4);
let ruapc::BufferAvailability::Available(buffers) = destinations else {
    panic!("copy completed but destinations are unavailable");
};
assert_eq!(&*buffers[0], b"Rua!");
drop(transfer);
src.copy_from_slice(b"next"); // The caller still owns the source.
```

Import `BlobService` at the call site. Both sides return
`ruapc::ResultBufferReply<T, E>`, an alias for
`std::result::Result<BufferReply<T>, E>`.
`BufferReply<T>` serializes as `T` inside the RPC result. The handler's
reply reports `NotAttached`. The client adds the local recovery state of
any owned destinations. Use `response()` and `destinations()` to inspect
the parts or `into_parts()` to take them.

A receipt records a completed write or an explicit decision to skip it
with `ctx.sent_nothing().into_reply(value)`. A receipt alone does not identify
which bytes were written or bind the write to a response value.

`with_read_buffer(&Buffer)` and `with_read_buffers(&[Buffer])` return a
`ClientWithBuffers` directly. The call checks both attachment counts before
connection acquisition. Exceeding a region limit returns `InvalidCopyOp`.
Owned write buffers remain recoverable through `take_write_buffers()`,
and lent buffers return to their slots.

## Timeouts

Remote transfers inherit the handler's absolute request deadline.
`MemoryService` calls and stream write acknowledgements also use the
default client's one-second response timeout, capped by the handler's
remaining time. Data frames must enter the send queue within that budget.

An independent [RDMA READ timeout](rdma-capacity.md#deadlines-and-settlement)
covers path selection, key refresh, bandwidth and work request admission,
[optional client credits](rdma-capacity.md#nic-limits) and completion.
Changing paths does not reset it. Both `RdmaService/read_regions` and
`RdmaService/acquire_read_credit` use the earlier READ or request deadline.
They use the default client timeout only if neither deadline exists.
After the READs complete, `remote_read` validates the source with a
separate reverse RPC.

Expiry can be reported after the deadline by a periodic sweep. It neither
cancels a running handler nor releases DMA buffers. Validated zero-byte
batches skip the deadline check.

## Ownership and recovery

| Resource | Lifetime and recovery |
|---|---|
| Read attachments | Borrowed and reusable. `read_buffers()` exposes the current list. A new attachment replaces it. The caller may mutate or release the buffers once the borrow ends. |
| Owned write attachments | The next call takes the set. A successful `BufferReply` carries its recovery state. After an error or plain result, use `take_write_buffers()`. An available set left in the wrapper attaches to its next call. |
| Lent write attachments | Each call takes the buffers and restores them before returning. See [lending](#lend-write-destinations) for cancellation. |
| Handler read destinations | `remote_read` takes ownership and returns the buffers on success. On failure, use `RemoteIoError::recovered_buffers()` or `take_recovered_buffers()`. Converting to `Error` with `?` drops any returned buffers. |
| Handler write sources | Both write methods borrow the buffers. The handler retains ownership on success and failure. See [RDMA source reuse](safe-boundaries.md#remote_write-and-transport-payloads). |

Returning or dropping a call seals its write target against further writes.
`BufferAvailability` reports local recovery of an owned set.

- `NotAttached` means no owned set is present, including after it was taken.
- `Available(Vec<Buffer>)` returns the whole set, including an explicitly
  attached empty vector.
- `Unavailable` means the set cannot be recovered through this result.
  Dropping a call after it took the set, or returning while a READ or
  [daemon claim](safe-boundaries.md#managed-client-ownership) still owns it,
  can leave this state. The pool may already have recycled the buffers.

**After an error, reuse recovered buffers only as storage.** Their contents
are not a valid transfer result.

### Wait for write destinations

Use `wait_for_write_buffers(grace)` to guarantee recovery of an owned set
when the call returns. Initialize `src` and `dst` as in the
[`copy` example](#copy-a-clients-read-space-into-its-write-space).
The destination needs at least `src.len()` writable bytes.

```rust,ignore
let transfer = client
    .with_read_buffer(&src)
    .with_write_buffers(vec![dst])
    .wait_for_write_buffers(std::time::Duration::from_millis(100));
match transfer.copy(&ctx, &()).await {
    Ok(reply) => {
        let (response, destinations) = reply.into_parts();
        let buffers = destinations.into_available().expect("attached destinations returned");
        // Use the response and completed destination buffers.
    }
    Err(error) => {
        let buffers = transfer.take_write_buffers().into_available()
            .expect("attached destinations returned even on error");
        // Reuse the buffers. Discard their contents.
    }
}
```

The grace period starts after the RPC ends, regardless of its result.
If destinations are still held when grace expires, the client requests
closure of the executing QP and keeps waiting **without a time limit**.
Zero grace requests immediate closure. Closure fails physical control
requests on that QP. Session calls can continue on surviving paths.
Posted work still requires completion or successful provider QP destruction.

Recovery may outlast the RPC deadline. It preserves the original result,
return path and source-validation deadline. Dropping or forgetting the
future forfeits the guarantee. Lent sets always wait on return, so this
option only sets their grace period.

### Lend write destinations

`with_write_buffer_mut(&mut Buffer)` and `with_write_buffers_mut(&mut [Buffer])`
lend buffers from caller-owned slots. Initialize `src` and `dst` as in the
[`copy` example](#copy-a-clients-read-space-into-its-write-space).

```rust,ignore
let reply = client
    .with_read_buffer(&src)
    .with_write_buffer_mut(&mut dst)
    .copy(&ctx, &())
    .await?;
assert_eq!(*reply.response(), 4);
assert_eq!(&*dst, b"Rua!"); // The original buffer, back in its slot.
```

On its first poll the call moves the buffers out of their slots, leaving
empty buffers behind. Restored slots attach to the wrapper's next call.
Concurrent calls on that wrapper carry no write attachment while the slots
are in use. The slots are the only return path. `BufferReply::destinations()`
and `take_write_buffers()` report `NotAttached`.

| How the call ends | Slots afterwards |
|---|---|
| Returns, with any result | Original buffers in order, with their lengths preserved. The call waits for recovery without a time limit. |
| Dropped, including cancellation by `select!` or a timeout wrapper | Original buffers if recovery is immediate and the call has not begun waiting for it. Otherwise, empty buffers. |
| Forgotten with `mem::forget` while holding the buffers | Empty buffers. |

Dropping or forgetting a call before its first poll leaves the slots untouched.

The default [grace period](#wait-for-write-destinations) is `Client::timeout`.
A READ or daemon claim can delay recovery. Stream transfers need no such
wait, so dropping a call restores the slots. Forgetting a call while it
holds the buffers leaks them.

Slots that were not restored hold empty buffers, whose `capacity()` is 0, and
are not attached to later calls on that wrapper. Slots never expose memory
that a READ can still write.

### Read-source validation

RDMA `remote_read` validates the source request after READ completion. The
original borrowing future must be polled to answer the probe or service an
inline read. A forgotten future cannot authorize a new source operation.
RDMA `remote_write` waits for the client's reply after READ completion.
In either direction, source reuse after failure does not prove remote DMA
has stopped.
The [safety contract](safe-boundaries.md#application-read-source-validation-and-recovery)
explains successful-result validation, its assumptions and the failed-read
boundary.

For runnable workloads and data verification, see the [demo guide](../ruapc-demo/README.md#remote-readwrite).
