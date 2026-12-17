# ruapc-bufpool

A reusable buffer pool with buddy allocation, small-buffer slabs and optional
device registration. Part of [RuaPC](../README.md), usable without RDMA.

## Allocation

The ordinary pool grows in 64 MiB blocks. [Managed pools](#managed-pools-on-linux)
can use smaller blocks. Both round requests up to these classes.

| Layer | Buffer capacities |
| --- | --- |
| Slabs, carved from 1 MiB buddy leaves | 16 KiB, 64 KiB, 256 KiB |
| Four-way buddy tree | 1 MiB, 4 MiB, 16 MiB, 64 MiB |

`allocate(size)` returns an error when capacity is unavailable;
`async_allocate(size)` waits for capacity to return. Both reject zero and sizes
above 64 MiB. Growth and device registration run outside allocator locks but
still execute on the calling thread, including in the async API.
Allocation futures are runtime independent; Tokio is used only by tests.
`BufferPool::allocation_capacity(size)` reports the size class without
allocating or reserving capacity.

`BufferPoolBuilder` controls the memory budget (256 MiB by default), lazy merging,
empty-slab caching, thread caches and starvation protection. Choose a budget in
64 MiB multiples: a remainder cannot back another block. Per-thread caches are
enabled by default and reclaimed under memory pressure. Large async waiters can
reserve a subtree after the starvation timeout; otherwise waiters are served
smallest-request-first.

Buffers initially have `len() == capacity()`. Use `set_len` to select the logical
data length; `extend_from_slice` appends at that length. Dropping a buffer returns
its allocation to the pool. Reused bytes retain their contents. The default
pool uses the process global allocator to zero-initialize new blocks, with 2 MiB alignment on
64-bit targets and 4 KiB otherwise.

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
stream transports and other CPU-only uses. Indices do not identify devices
across pools; a transport must use the position of its registrar in that pool.

Custom `MemoryRegistrar` implementations must uphold the
[registration and byte-access contracts](../docs/safe-boundaries.md#registration-and-byte-access).
Partial failure drops completed registrations and restores the growth budget.
Registrations are destroyed before backing memory, and the pool retains its
registrars until all blocks have been released.

## Managed pools on Linux

`BufferPool::managed(stream, max_memory)` suballocates shared blocks with the
same local buddy allocator, slab classes and caches. Each client has one
dedicated blocking Unix stream to an `ArenaServer` for growth and staging
retirement. Run `ArenaServer::serve` on a separate blocking thread. The optional
`ArenaBudget` caps aggregate registered data across clients in addition to
each client's own limit.

`BufferPool::managed_with_staging(stream, max_memory, staging_memory)`
returns an application pool and a staging pool for serialized requests.
The two pools maintain independent allocation limits, roots, queues and
caches. They share a lock for growth exchanges and one arena table on
the server. Run `ArenaServer::serve_with_staging` with a dedicated shared
`ArenaBudget` for staging. A refused staging growth request suppresses
further requests of that size or larger for 50 ms on budget exhaustion.
Smaller growth, local reuse and application allocations remain available.

Growth starts at 4 MiB. Once the pool has 16 MiB of backing, the preferred
growth size is 16 MiB. At 64 MiB it becomes 64 MiB. A larger request raises
the minimum immediately. Either budget can reduce the chosen size to the
largest fitting buddy root of 1, 4, 16 or 64 MiB. Each new root is charged
once at its actual size, independent of the number of devices. Growth is
serialized per client and rechecks local availability before registering
another block. For speculative allocations, `try_allocate_managed_spare`
checks the calling thread's cache and existing slabs or free buddy nodes.
It never refills a slab or requests a new arena.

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
`ArenaServer::regions` disables retirement for that session because raw
exports have no claim to track. The server drops the registrations and
returns their budget before confirming success. An explicit refusal
reinstalls the original allocator. An ambiguous reply discards it and
closes the growth stream for both pools. Existing application mappings
remain valid. A later successful allocation uses fresh arena identities.

For each data block the server creates a size-sealed memfd, maps it,
registers the data in device order and passes the descriptor via
`SCM_RIGHTS`. The client maps the same file and seals it against future
writable mappings (Linux 5.1 or newer). The two virtual addresses may
differ. Client `Buffer::managed_region` values contain an arena identity,
offset and logical length. Only the server translates them into addresses
and keys. Both peers must be trusted and keep the control sockets private.
The mappings remain writable on both sides.

The grant area at the end of each file is outside the data budget and all
registrations. It uses 2 KiB per MiB of data, one atomic record per possible
16 KiB allocation start. `WriteGrant::new` moves an entire client vector
out of circulation and publishes its membership and generation. The
manager's `ArenaServer::claim` checks the exact ordered vector. Claiming
and sealing race on one atomic word in the first member's record. While
claimed, each manager-side buffer holds the vector's mappings and registrations.
Keep the buffer until all operations using its key have settled. Copying a
key or `RemoteBufferInfo` does not extend the claim.
Dropping the last such buffer releases the claim, allowing a later claim
until sealing. `WriteGrant::try_recover` seals and returns the original
vector once no claim remains. On cancellation, retain the grant and retry
recovery. Dropping it while a claim remains leaks the allocations to
prevent premature reuse. See [safety boundaries](../docs/safe-boundaries.md)
for DMA completion and read-source validation.

### Manager-owned replies

For serialized responses, `managed::rx::Pool::offer` and
`managed::rx::Reader::accept` establish a separate sparse memfd for each SDK.
The SDK maps the data read-only and retains write access to the atomic
metadata at the end. The handshake seals the file against resizing and
future writes. Its distinct file size prevents accepting it as a client
allocation arena. As with all managed mappings, both peers must cooperate.

The daemon allocates and registers 1, 4, 16 or 64 MiB roots on demand in
the configured device order. `Pool::try_allocate` uses existing roots.
`Pool::allocate` may register a new root on the calling thread. Both return
a normal `Buffer` with its length set to the requested size. The allocator
is private to this SDK and its buffers cannot become client write grants.
Registration capacity is bounded by the per-SDK limit, 64 MiB and a shared
`ArenaBudget`. The file reserves 128 MiB of virtual data space to allow
2 MiB alignment even with 1 MiB roots. Registration covers only installed
roots. The metadata uses an additional 256 KiB.

After a copy or a successful owned READ and transfer confirmation,
`Pool::publish` consumes the buffer. The resulting `Publication` carries
a generation, offset and length. Commit it when the delivery queue accepts
the descriptor. Dropping it earlier revokes an unclaimed publication.
The SDK calls `Reader::take` *before* looking up the waiting RPC and drops
the result if the caller has gone away. Only the exact published descriptor
can claim the range once. The last `Bytes` clone or slice releases it
atomically, even after the link has closed.

The daemon reclaims released buffers on allocation misses and during
`Pool::release_idle`. Idle retirement requires all allocations back,
including outstanding DMA and reader holds. It deregisters the roots
and returns the registration budget. The size-sealed mapping survives
retirement, and previously touched pages can remain resident until both
peers release their mappings. Disconnection ends allocation from that
pool. Any outstanding DMA buffer keeps its registrations alive, and an
SDK view retains its own mapping until the last reader drops it.

### IPC rings

`managed::ring::offer_lanes(socket, lanes)` and `accept_lanes(socket)`
establish 1 to 16 bidirectional lanes in one blocking Unix socket handshake.
All lanes share one size-sealed memfd, separate from the registered pools.
The client derives the lane count from the exact file length and seals the
file against future writable mappings. `offer` and `accept` support one lane.

Each lane uses two byte rings and 512 bytes of cursor storage. To size one
ring, round the lane count down to a power of two and divide 1 MiB by that
number. For example, 12 lanes use 128 KiB per ring. The sealed file stays below 4 MiB
at every supported count. Only touched pages consume memory. A local writer
sends to the peer reader at the same index. Each ring tracks its own ordering,
free space and wakeups. Keep related frames on the same lane when their order
matters.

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
| [`managed.rs`](src/managed.rs), [`ipc.rs`](src/managed/ipc.rs), [`grant.rs`](src/managed/grant.rs), [`rx.rs`](src/managed/rx.rs), [`ring.rs`](src/managed/ring.rs) | Linux shared blocks, descriptor exchange, grants, manager-owned replies and shared byte rings |
| [`completion.rs`](src/completion.rs) | Safe runtime-independent single-value notification shared with RDMA |
| [`pool/small.rs`](src/pool/small.rs), [`slab.rs`](src/slab.rs), [`thread_cache.rs`](src/thread_cache.rs) | Slab classes, chunk ownership, thread caches and reclamation |
| [`buddy.rs`](src/buddy.rs), [`aligned.rs`](src/aligned.rs) | Backing regions, allocation metadata and owned memory |

Cache locks are released before acquiring slab or buddy locks. Slab locks may
precede the buddy mutex; the reverse order is forbidden. `BuddyState` keeps
mutable tree metadata and intrusive nodes behind `UnsafeCell`, accessed only
under the buddy mutex. Registrations stay immutable; the allocator never borrows
an entire published block mutably. Self-referencing nodes are initialized after
the block has aliasable ownership so moves cannot invalidate their links.

Public buffers retain the pool; internal slab backing tokens do not, avoiding
a pool/slab/buffer ownership cycle. Chunk ownership moves across cache
boundaries. Growth failure restores reserved budget; cancelling a waiter hands
reserved capacity to another waiter or releases it to the allocator.
Capacity assignment and waiter registration share the allocator mutex.
Channel delivery, cancelled sender destruction and wakers run after unlocking;
a cancelled delivery can therefore return its buffer without recursively
locking the allocator. Assigned buffers remain reserved for their waiters
while delivery runs outside the lock.

Pools that have never installed a slab skip slab and thread-cache reclaim
sweeps. A monotonic hint is published before the first installation; once a
slab has been used, the normal sweeps remain enabled. Its sequentially
consistent ordering with waiter demand prevents a first installation racing
with waiter registration from stranding capacity. The budget check constructs
an out-of-memory error only when returning failure to a synchronous caller.

<a id="tests-and-benchmarks"></a>

## Build and validation

This crate needs no RDMA libraries or device, including for its tests:

```bash
cargo test -p ruapc-bufpool
cargo doc -p ruapc-bufpool --no-deps
cargo bench -p ruapc-bufpool --bench lazy_merge
cargo bench -p ruapc-bufpool --bench contention
cargo bench -p ruapc-bufpool --bench initialization
cargo bench -p ruapc-bufpool --bench async_handoff
```

See [allocator benchmark controls](../docs/benchmark.md#allocator-harnesses)
for case selection, CPU placement and measurement boundaries, and
[workspace validation](../CONTRIBUTING.md) for contribution checks.
