# RuaPC memory spaces

`ruapc-memory` validates and plans copies across buffer lists, gathers and
scatters bytes on the CPU, and caches layouts for owned buffers and borrowed
sources. It depends on `ruapc-bufpool`, Serde and Schemars. It needs no RPC
runtime, async executor or verbs library.

RPC applications use the types re-exported by `ruapc` and its `Context` methods.
The [remote-memory guide](https://github.com/SF-Zhou/ruapc/blob/main/docs/remote-memory.md)
covers attaching buffers and executing remote transfers.

## Validate a batch and check its spaces

`CopyOp` uses byte offsets into two logical spaces, each formed by
concatenating buffer lengths. `CopyBatch::new` borrows up to
`MAX_COPY_OPS` operations. It checks arithmetic overflow and rejects
overlapping destinations. Sources may overlap. Zero-length operations
count toward the limit but ignore both offsets.

A batch can be reused with different layouts. `check_source`,
`check_destination` and `check_bounds` compare the cached maximum range
ends against actual space lengths. `byte_count()` sums the copy lengths,
which can differ from either space's length.

`SpaceLayout::from_lens` checks total length overflow and the `MAX_REGIONS`
limit at construction. `from_buffers` is infallible. The buffers own disjoint
allocations, so their lengths fit the address space. Copies, planning and
public slice traversal check the region limit before access, including for
empty batches. Use `check_region_limit()` to check it explicitly.

`CopyBatch::plan_chunks` checks both layouts and returns chunks contiguous
within one source segment. Each chunk has at most `max_sge` destination
slices. This limit must be positive even for an empty batch. Planning
allocates metadata and performs no I/O.

```rust
use ruapc_memory::{CopyBatch, CopyOp, SpaceLayout};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let source = SpaceLayout::from_lens([4, 4])?;
    let destination = SpaceLayout::from_lens([3, 5])?;
    let operations = [CopyOp::new(2, 1, 6)];
    let batch = CopyBatch::new(&operations)?;
    batch.check_bounds(source.total(), destination.total())?;
    let chunks = batch.plan_chunks(&source, &destination, 2)?;
    assert_eq!(batch.byte_count(), 6);
    assert_eq!(chunks.iter().map(|chunk| chunk.len).sum::<u64>(), 6);
    assert!(chunks.iter().all(|chunk| chunk.dst.len() <= 2));
    Ok(())
}
```

`SpaceLayout::for_each_slice` checks the whole range before invoking its
callback. `RemoteSpace` borrows advertised regions and validates their count,
address arithmetic and total length. This grants no access to the remote
memory and provides no evidence of request validity or DMA completion.

## Gather and scatter CPU bytes

`CopyBatch::gather` checks source bounds and packs bytes in operation order,
ignoring destination offsets. `scatter` ignores source offsets and writes
packed bytes in the same order, leaving destination gaps unchanged. Before
the first write it checks destination bounds and requires exactly
`byte_count()` packed bytes, including zero for an empty batch.

`BufferSet::new` takes ownership and caches the layout for repeated copies.
Like `from_buffers`, it defers region checks until use. `buffers()` gives
immutable access. `into_buffers()` consumes the set and returns the original
buffers in order, even after a failed copy.

```rust
use ruapc_bufpool::BufferPool;
use ruapc_memory::{BufferSet, CopyBatch, CopyOp};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = BufferPool::new(Vec::new());
    let mut source = pool.allocate(4)?;
    source.set_len(4);
    source.copy_from_slice(b"Rua!");
    let mut destination = pool.allocate(4)?;
    destination.set_len(4);
    destination.fill(0);
    let source = BufferSet::new(vec![source]);
    let mut destination = BufferSet::new(vec![destination]);

    let operations = [CopyOp::new(1, 0, 3)];
    let batch = CopyBatch::new(&operations)?;
    let packed = source.gather(&batch)?;
    assert_eq!(packed, b"ua!");
    destination.scatter(&batch, &packed)?;
    assert_eq!(&destination.buffers()[0][..], b"ua!\0");
    Ok(())
}
```

## Immutable sources and runtime integration

`ReadSource::new(&[Buffer])` borrows the slice and caches its layout.
`ReadSource::from(&BufferSet)` copies the existing layout. Both constructors
are infallible. The borrow prevents mutation while the source is used.
`gather` checks the region limit and source bounds, and `for_each_slice`
provides the buffer slices for a checked range.

For stream transfers, `CopyBatch::split` divides writes into frame-sized
pieces. `RangeCursor` consumes ordered ranges for packed reads. Its
`new` constructor takes a vector and reuses its allocation. `from_slice`
checks and copies borrowed ranges, storing a single nonempty range inline.
`CopyBatch::destination_cursor` lets the reader scatter the returned bytes
through its local plan. `BufferSet::write_at` and `slices_mut` provide
checked destination access without changing buffer lengths.

`ruapc` converts `MemoryError` to RPC errors and handles attachments,
deadlines and transfer execution. `ruapc-rdma` retains posted buffers
and validates completion evidence. See the
[safety boundaries](https://github.com/SF-Zhou/ruapc/blob/main/docs/safe-boundaries.md)
for ownership, recovery and source validation.

## Tests and benchmarks

```bash
cargo test -p ruapc-memory
```

Tests cover structural and actual-space checks, overflow, overlap, planning,
packed copies, immutable layouts and operation-failure recovery without RDMA
libraries or a device. See
[Contributing](https://github.com/SF-Zhou/ruapc/blob/main/CONTRIBUTING.md) for
workspace checks and transport tests.

The [planning benchmark](https://github.com/SF-Zhou/ruapc/blob/main/docs/benchmark.md#memory-spaces)
measures validation and chunk planning. The
[CPU-copy benchmark](https://github.com/SF-Zhou/ruapc/blob/main/docs/benchmark.md#cpu-copies)
compares raw buffer slices and cached layouts, with reused batches or validation
inside each measured iteration.
