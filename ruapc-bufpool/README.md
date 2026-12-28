# ruapc-bufpool

A reusable buffer pool with buddy allocation, small-buffer slabs and optional
device registration. Part of [RuaPC](https://github.com/SF-Zhou/ruapc), usable without RDMA.

## Allocation

The ordinary pool grows in 64 MiB blocks. [Managed pools](#managed-pools-on-linux)
can use smaller blocks. Both round requests up to these classes.

| Layer | Buffer capacities |
| --- | --- |
| Slabs, carved from 1 MiB buddy leaves | 16 KiB, 64 KiB, 256 KiB |
| Four-way buddy tree | 1 MiB, 4 MiB, 16 MiB, 64 MiB |

`BufferPool::allocation_capacity(size)` reports the size class without
reserving memory. `allocate(size)` fails when capacity is unavailable.
`async_allocate(size)` can wait for returned buffers without an async
runtime. Both reject zero and sizes over 64 MiB. Growth and registration
can block the calling thread in either API.

For speculative work, `try_allocate_spare(size)` takes an existing chunk
or free buddy block. `try_allocate_resident(size)` can also refill a thread
cache or start a slab from an installed block. It backs off when it observes
pending waiters. Both return `None` on a miss and skip pool growth and
device registration.

`BufferPool` returns buffers with `len() == capacity()`. Use `set_len`
to select the logical length. `extend_from_slice` appends at that length.
Dropping a buffer returns its allocation to the pool.
**Reused bytes retain their contents.**

`BufferPoolBuilder` defaults to a 256 MiB budget. Ordinary pools can use
only whole 64 MiB blocks. Below 64 MiB, `allocate` returns `OutOfMemory`
and `async_allocate` can wait indefinitely.

The builder also controls lazy merging, empty-slab caching, per-thread
caches and starvation protection. Thread caches are enabled by default
and reclaimed under pressure. The pool normally serves smaller requests
first. Waiters for 4 MiB or more can reserve a subtree after the starvation
timeout (50 ms by default).

Ordinary blocks use the process global allocator with 2 MiB alignment on
64-bit targets and 4 KiB otherwise.

`AlignedMemory::new` and ordinary pools with default settings use
`allocate_zeroed`. This preserves lazy allocation where the allocator
supports it. Allocator and system transparent huge page (THP) policies
still apply.

On 64-bit Linux, call `.transparent_huge_pages(true)` on `BufferPoolBuilder`
or set `SocketPoolConfig::buffer_pool_thp` to `true` in RuaPC to request THP.
The pool issues `MADV_HUGEPAGE` before zeroing each new block. This touches
all 64 MiB even with jemalloc and no device registration, whether or not
the kernel grants the request.

For RDMA deployments, measure pool growth, registration time and tail
latency under representative memory pressure before enabling THP. With
fragmented memory and Linux
[`defrag=madvise`](https://docs.kernel.org/admin-guide/mm/transhuge.html),
the first write can block on memory compaction. For short RPC deadlines,
warm the pool before serving requests or leave the hint disabled.

## Usage

```rust
use ruapc_bufpool::BufferPoolBuilder;

fn main() -> std::io::Result<()> {
    let pool = BufferPoolBuilder::new(Vec::new())
        .max_memory(256 * 1024 * 1024)
        .build();

    let mut buffer = pool.allocate(1024)?; // 16 KiB capacity
    buffer.set_len(0);
    buffer.extend_from_slice(b"Rua!")?;
    assert_eq!(&*buffer, b"Rua!");
    Ok(()) // buffer returns to the pool
}
```

## Registration and ownership

`BufferPool` and its builder accept `Vec<Arc<dyn MemoryRegistrar>>`. Every new
block is registered in vector order, which defines the pool-local indices used
by `Buffer::memory_key` and `Buffer::remote_buffer_info`. Use an empty vector for
stream transports and other CPU-only uses. Always use the registrar's position
in the buffer's own pool. The same index can mean another device elsewhere.

Custom `MemoryRegistrar` implementations must uphold the
[registration and byte-access contracts](https://github.com/SF-Zhou/ruapc/blob/main/docs/safe-boundaries.md#registration-and-byte-access).
Partial failure drops completed registrations and restores the growth budget.
Registrations are destroyed before backing memory, and the pool retains its
registrars until all blocks have been released.

## Managed pools on Linux

Managed pools use the same local buddy allocator, slab classes and caches.
Each client needs a dedicated blocking Unix stream to one `ArenaServer`
for growth and staging retirement. Both peers must be trusted and keep
the control sockets private.

| Pool | Allocates backing memory | Registers data | Capacity |
|---|---|---|---|
| Application buffers | Client | Server | Client's `max_memory` |
| Serialized request staging | Server | Server | Client's `staging_memory` and shared server `ArenaBudget` |
| [Serialized replies](#manager-owned-replies) | Server | Server | Per-reader limit and a separate shared `ArenaBudget` |

Use `BufferPool::managed(stream, max_memory)` for application buffers alone.
Create one `ArenaServer::new(registrars)` per session and run
`ArenaServer::serve` on a blocking thread. `ArenaServer::with_usage` can
share an `ArenaUsage` counter across sessions. It counts each registered
application block once across devices, including blocks held by outstanding
claims.

`BufferPool::managed_with_staging(stream, max_memory, staging_memory)`
returns the application and staging pools in that order. Run
`ArenaServer::serve_with_staging` with a shared staging budget. Set
`staging_memory` to zero to disable staging. The pools share a growth
lock and a server arena table. Each has its own roots, queues and caches.
If the shared staging budget refuses growth, both `allocate` and
`async_allocate` return `OutOfMemory`. For up to 50 ms the client rejects
growth requests with the same or larger minimum root size locally.
Smaller roots, local reuse and application allocations remain available.

Each peer controls THP hints for its own mappings, off by default.
On 64-bit Linux, pass `managed::ArenaOptions { transparent_huge_pages: true }`
to `BufferPool::managed_with_options`,
`BufferPool::managed_preallocated_with_options` or `ArenaServer::with_options`.
RuaPC also passes the local setting to the RX and IPC ring constructors.
The hint covers complete 2 MiB data ranges, skipping standalone 1 MiB
arenas and grant slots. It adds no zeroing pass. A failed hint does not
prevent mapping. See [managed THP settings](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-manager.md#transparent-huge-pages).

### Growth and retirement

`BufferPool::managed_preallocated_with_staging` eagerly installs the entire
application pool before returning. Give it a positive multiple of 1 MiB.
It chooses the largest fitting roots first, without allocating temporary
buffers. Failure drops both pools and closes the growth stream. Staging
still grows on demand.

On-demand growth starts at 4 MiB. Once the pool has 16 MiB of backing, the
preferred growth size is 16 MiB. At 64 MiB it becomes 64 MiB. A larger
request raises the minimum immediately. The client limit and, for staging,
the server budget can reduce the size to the largest fitting buddy root
of 1, 4, 16 or 64 MiB. Growth is serialized per client and rechecks local
availability before registering another block. For speculative allocations,
`try_allocate_managed_spare` checks the calling thread's cache and existing
slabs or free buddy nodes. It never refills a slab or requests a new arena.

While installed, roots cannot merge with each other. Leave space for the
largest contiguous buffer needed later. For example, a 64 MiB budget with
one 4 MiB root cannot fit a later 64 MiB request, even if all buffers have
been returned. Both allocation APIs report an error if no root can ever
satisfy the request within the budget.

`BufferPool::release_idle_staging` is a blocking operation on the staging
pool only. It drains the registered thread caches and empty slabs. With
growth serialized, the pool can detach its whole allocator only when all
bytes are on public buddy free lists and no waiter or reservation remains.
This excludes live buffers and slab or handoff tokens in transit. A racing
allocation either keeps its block or misses and waits for the exchange.

The server checks the byte count and exclusive ownership of all staging
arenas under the table write lock. Exporting a staging key through
`ArenaServer::regions` disables idle staging retirement for that session
because raw exports have no claim to track. The server drops the registrations
and returns their budget before confirming success. The next staging growth
uses fresh arena identities. An explicit refusal reinstalls the original
allocator. An ambiguous reply discards it and closes the growth stream for
both pools. Existing application mappings remain valid.

### Shared mappings and grants

For application growth the client creates and maps a size-sealed memfd.
It applies `MADV_DONTFORK` and tries `MADV_POPULATE_WRITE` on the data
and grant slots. If the kernel returns `EINVAL` or `ENOSYS` for the latter,
as on Linux 5.4, the client reserves the entire file with `fallocate`
before touching one byte per system page, including any partial last page.
Other errors propagate to the caller. The client sends the descriptor
via `SCM_RIGHTS` only after population succeeds.

Arena and RX mappings require alignment even with THP disabled. The pool
passes an address hint to Linux and retries only if the returned address
is misaligned. After 64 such attempts it returns `AddrNotAvailable`.
A process-wide lock covers address selection and mapping on each attempt.
IPC rings use ordinary page alignment unless THP is requested and the
aligned mapping succeeds.

The server checks the seals, file size and allocated block
count, maps the file, seals it against future writable mappings and checks
for empty grant slots. It registers the data in device order before
returning an arena ID. The client installs the root only after receiving
this ID and verifying the final seals. An explicit rejection leaves the
stream usable. Ambiguous I/O closes the growth stream.

For staging the server creates, maps and registers the block, then sends
its descriptor to the client for mapping and final sealing. In both
directions the two writable mappings can have different virtual addresses.
`Buffer::managed_region()` returns an arena ID, offset, logical length and
a zero grant ID. Only the server translates these into addresses and keys.
Imported buffers use the registrar order supplied to `ArenaServer`.

After the session ends and growth stops, call `ArenaServer::retire` on a
blocking thread to detach the table if other tasks still hold the server.
Outstanding claims retain the registrations, providers and mappings of
their own vectors. Unrelated blocks can be released immediately.

The grant area at the end of each file is outside the data budget and all
registrations. It uses 2 KiB per MiB of data, one atomic record per possible
16 KiB allocation start. `WriteGrant::new` takes a vector from one client
pool and publishes its membership and nonzero grant generation. The
manager's `ArenaServer::claim` checks the exact ordered vector. Claiming
and sealing race on one atomic word in the first member's record. While
claimed, each manager-side buffer holds the vector's mappings and registrations.
Keep the buffer until all operations using its key have settled. Copying a
key or `RemoteBufferInfo` does not extend the claim.
Dropping the last such buffer releases the claim, allowing a later claim
until sealing. `WriteGrant::try_recover` seals and returns the original
vector once no claim remains. On cancellation, retain the grant and retry
recovery. Dropping it while a claim remains leaks the allocations to
prevent premature reuse. See [safety boundaries](https://github.com/SF-Zhou/ruapc/blob/main/docs/safe-boundaries.md)
for DMA completion and read-source validation.

### Manager-owned replies

For serialized responses, `managed::rx::Pool::offer` and
`managed::rx::Reader::accept` establish a separate sparse memfd per SDK connection.
The SDK maps the data read-only and retains write access to the atomic
metadata at the end. The handshake prevents resizing and new writable
mappings. The distinct file size prevents accepting it as a client
allocation arena.

The daemon allocates and registers 1, 4, 16 or 64 MiB roots on demand in
the configured device order. `Pool::try_allocate` uses existing roots.
`Pool::allocate` may register a new root on the calling thread. Both return
a normal `Buffer` with its length set to the requested size. The allocator
is private to this SDK and its buffers cannot become client write grants.
Each reader has its own registration limit and shares a daemon
`ArenaBudget`. The sparse file reserves the smallest supported power-of-two
data range covering twice the reader's limit, starting at 128 MiB. This
accommodates 2 MiB alignment for 1 MiB roots. On 64-bit Linux the largest
data range is 16 GiB. On 32-bit Linux it is 128 MiB. Registration covers
only installed roots. A 32-byte slot per 16 KiB of virtual data occupies
the trailing sidecar.

After a successful owned READ and transfer confirmation, the daemon calls
`Pool::publish` for one buffer or `Pool::publish_group` for an ordered
vector of up to 1024 buffers. Each member records the same generation,
its ordinal, the group count and its logical length. A release store to
the first slot publishes the entire group. Commit the resulting
`Publication` when the delivery queue accepts its descriptor. Dropping it
earlier revokes an unclaimed group.

The reader validates every advertised slot, length and ordinal, then
atomically acquires the head of the group once. It takes the publication
before looking up the waiting RPC, so cancellation releases a late reply.
Each returned `Bytes` view holds the group. The last view or slice releases
all its allocations together, even after the link has closed.

The daemon reclaims released buffers on allocation misses and during
`Pool::release_idle`. Idle retirement requires all allocations back,
including outstanding DMA and reader holds. It deregisters the roots
and returns the registration budget. The size-sealed mapping survives
retirement, and previously touched pages can remain resident until both
peers release their mappings.

On disconnect, stop allocating and drop the daemon's `Pool` handles.
Outstanding DMA buffers keep their registrations alive. An SDK view
retains its mapping until the last reader drops it.

### IPC rings

`managed::ring::offer_lanes(socket, lanes)` and `accept_lanes(socket)`
establish 1 to 16 bidirectional lanes in one blocking Unix socket handshake.
All lanes share one size-sealed memfd, separate from the registered pools.
The client derives the lane count from the exact file length and seals the
file against future writable mappings. `offer` and `accept` support one lane.

Each lane uses two byte rings and 512 bytes of cursor storage. To size one
ring, round the lane count down to a power of two and divide 1 MiB by that
number. For example, 12 lanes use 128 KiB per ring. The sealed file stays
below 4 MiB at every supported count. A local writer sends to the peer
reader at the same index. Each ring tracks its own ordering, free space and
wakeups. Keep related frames on one lane when their order matters.

`Writer::batch()` acquires a snapshot of available space. Append complete
frames with `try_write` or stream a known FIFO prefix with `write`.
`publish` makes the staged bytes visible in one cursor update and returns
the reader wakeup flag. Dropping a batch before publishing discards it.

## Implementation

| Module | Responsibility |
| --- | --- |
| [`pool.rs`](src/pool.rs), [`pool/builder.rs`](src/pool/builder.rs) | Public API, allocation transitions and configuration |
| [`pool/allocator.rs`](src/pool/allocator.rs), [`waiters.rs`](src/pool/allocator/waiters.rs) | Budget, merging, direct handoff and starvation reservations |
| [`registration.rs`](src/registration.rs) | Audited memory registrar and owned registration handles |
| [`pool/managed.rs`](src/pool/managed.rs), [`managed.rs`](src/managed.rs) | Client growth, server registration and retirement |
| [`mapping.rs`](src/managed/mapping.rs), [`ipc.rs`](src/managed/ipc.rs), [`grant.rs`](src/managed/grant.rs) | Linux shared mappings, descriptor exchange and grants |
| [`rx.rs`](src/managed/rx.rs), [`ring.rs`](src/managed/ring.rs) | Manager-owned replies and shared byte rings |
| [`completion.rs`](src/completion.rs) | Safe runtime-independent single-value notification shared with RDMA |
| [`pool/small.rs`](src/pool/small.rs), [`slab.rs`](src/slab.rs), [`thread_cache.rs`](src/thread_cache.rs) | Slab classes, chunk ownership, thread caches and reclamation |
| [`buddy.rs`](src/buddy.rs), [`aligned.rs`](src/aligned.rs) | Backing regions, allocation metadata and owned memory |

Release cache locks before acquiring slab or buddy locks. Slab locks may
precede the buddy mutex. Never take them in reverse order. `BuddyState`
keeps mutable tree metadata and intrusive nodes behind `UnsafeCell`, accessed
only under the buddy mutex. Registrations stay immutable. The allocator
never borrows an entire published block mutably. Self-referencing nodes are
initialized after the block has aliasable ownership so moves cannot
invalidate their links.

Public buffers retain the pool. Internal slab backing tokens omit that
reference to avoid a cycle. Growth failure restores the reserved budget.
Cancellation releases reserved capacity or hands it to another waiter.
Capacity assignment and waiter registration share the allocator mutex.
Assigned buffers remain reserved for delivery. Channel delivery, cancelled
sender destruction and wakers run after unlocking to avoid recursive locking.

Pools skip slab and thread-cache reclamation until the first slab
installation. A monotonic hint published before installation orders the
first sweep against waiter registration so a race cannot strand capacity.

<a id="tests-and-benchmarks"></a>

## Build and validation

Building and testing this crate requires no RDMA library or device.

```bash
cargo test -p ruapc-bufpool
cargo doc -p ruapc-bufpool --no-deps
cargo bench -p ruapc-bufpool --bench lazy_merge
cargo bench -p ruapc-bufpool --bench contention
cargo bench -p ruapc-bufpool --bench initialization
cargo bench -p ruapc-bufpool --bench handoff
cargo bench -p ruapc-bufpool --bench async_handoff
```

See [allocator benchmark controls](https://github.com/SF-Zhou/ruapc/blob/main/docs/benchmark.md#allocator-harnesses)
for case selection, CPU placement and measurement boundaries.
