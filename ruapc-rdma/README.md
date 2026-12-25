# ruapc-rdma

libibverbs bindings with RAII resources and buffer-owning work requests.
Part of [RuaPC](https://github.com/SF-Zhou/ruapc), usable independently for low-level verbs operations.
RPC bootstrap, path selection, flow control and poll threads live in `ruapc`.
For that layer, see [RDMA connection setup](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-connection.md).

## Requirements and discovery

Build on Linux with a C compiler, `pkg-config`, libclang and the libibverbs
development package (`libibverbs-dev` on Debian/Ubuntu). An RDMA NIC or Soft-RoCE
device is needed to run device operations and hardware tests, not to build.
Memory registration also needs sufficient locked-memory allowance.
For software tests, see [Soft-RoCE setup](#soft-roce).

```rust,no_run
fn main() -> Result<(), Box<dyn std::error::Error>> {
    for device in ruapc_rdma::ActiveDevice::available()? {
        let info = device.info();
        println!("{}: guid={} ports={}", info.name, info.guid, info.ports.len());
        for port in &info.ports {
            for flag in port.port_attr.port_cap_flags {
                println!("  port {}: {}", port.port_num, flag.name());
            }
        }
    }
    Ok(())
}
```

Inspect devices with the bundled `ibv_devinfo` implementation:

```bash
cargo build -p ruapc-rdma
cargo run -p ruapc-rdma --features bin --bin ibv_devinfo -- -v
```

Device snapshots support Serde and JSON Schema. Capability masks use
`enumflags2::BitFlags`. GID types include IB, RoCE v1, RoCE v2 and
`GidType::Other` for unrecognized values.

### GID query backends

The default backend works without `ibv_query_gid_ex`. It uses the kernel's
`QUERY_GID_ENTRY` ioctl for `Context::query_gid_entry`, `query_gid` and
`query_gid_type`. The first method returns the GID and its type together.
Device snapshots try one device-wide `QUERY_GID_TABLE` ioctl. If that query
fails or is unavailable, they query each index separately. Snapshots skip
failed entries and apply `Gid::usable` filtering.

Driver discovery uses RDMA netlink and checks the character-device identity
against the opened uverbs file descriptor. If discovery fails or an ioctl
returns `ENOTTY` or `EPROTONOSUPPORT`, per-index queries use `ibv_query_gid`
and read Ethernet GID types from sysfs. InfiniBand needs no type file.
Other per-index ioctl errors, including empty entries, propagate directly.
Each context caches driver IDs and unsupported-method results and retries
transient discovery failures after one second. The CLI's optional
`board_id` comes from sysfs.

Enable the optional `ibv-query-gid-ex` feature to use libibverbs' public
`ibv_query_gid_ex` and `ibv_query_gid_table` APIs directly:

```bash
cargo build -p ruapc-rdma --features ibv-query-gid-ex
```

When using the core crate, enable `rdma-ibv-query-gid-ex` there; `ruapc`
forwards it to this crate's `ibv-query-gid-ex` feature and also enables its
`rdma` feature:

```bash
cargo build -p ruapc --features rdma-ibv-query-gid-ex
```

This feature is disabled by default and requires libibverbs headers and a
runtime library from rdma-core v32 or later. Both APIs were introduced in
[rdma-core v32](https://github.com/linux-rdma/rdma-core/blob/v32.0/libibverbs/verbs.h#L2225-L2250).
Per-index queries use `ibv_query_gid_ex`; snapshots use `ibv_query_gid_table`
and fall back to per-index queries if the table query fails. This backend
does not compile in the crate's ioctl, driver discovery or sysfs fallback;
any fallback inside libibverbs is controlled by the installed library.
The public `Context` query methods remain the same in both modes.

## Resources and completions

```text
Context
  ├─ ProtectionDomain
  │    ├─ MemoryRegion → retains backing memory
  │    └─ QueuePair    → retains its completion queue and work requests
  ├─ CompChannel
  └─ CompletionQueue  → retains an optional completion channel
```

Ownership through `Arc` keeps parent resources alive until their children are
dropped. A `QueuePair` posts SEND, RECV and READ work to one completion queue
and accepts completions only from that CQ and QPN. `QueuePair::send` and
`recv` take ownership of pool buffers, and `prepare_reads` takes ownership of
READ destinations. The crate also supports gather-list sends and selective
signaling; a signaled completion can reclaim preceding unsignaled SENDs.

Use `CompletionQueue::poll_batch` with reusable `CompletionBatch` storage.
Route each `Completion` by `qp_num()` and pass it to `QueuePair::complete`
with a `CompletionCursor` dedicated to that QP. The non-cloneable token is
checked against the originating CQ, hardware QPN and QP sequence floor.
Raw metadata from `CompletionQueue::poll` cannot authorize buffer recovery.

`CompletionQueue::capacity()` reports the provider's completion entry
count. Applications must bound outstanding completions. SEND and RECV
slot exhaustion rejects a new submission. A colliding READ entry spills
into a fallback map, counted by `QueuePair::read_slot_spills`. See
[completion identity and posting](https://github.com/SF-Zhou/ruapc/blob/main/docs/wrid.md) and
[RuaPC's CQ budget](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-capacity.md).

## READ lifetime

Both preparation methods take ownership of the destination vector, validate
indices, bounds and overlap, and resolve local addresses and keys. Validation
errors return the vector. On success, pass the non-cloneable `ReadPosting`
cursor to the same QP's `post_read` or `post_reads`. A chain can be partly
accepted even on error. Drop the cursor to account for its unposted suffix.

| Preparation method | Completion and buffer recovery |
|---|---|
| `prepare_reads` | `ReadCompletion` yields `Result<Vec<Buffer>, ReadFailure>`. Before any post, `ReadPosting::cancel` can return the vector directly. |
| `prepare_recoverable_reads` | `ReadStatus` yields `Result<(), ReadFailure>`. `ReadRecovery` independently returns the full vector after settlement, including on failure or cancellation before posting. |

These futures support `try_recv` and require no Tokio runtime.
`ReadPosting::handle` provides a weak `ReadHandle` for observation and
early failure notification. It cannot settle work. Applications own
[deadline and connection-failure policy](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-capacity.md#read-admission-and-failure).

Timeout or connection failure can notify a receiver before DMA has stopped.
Posted destinations remain owned until all posted READs complete or the provider
successfully destroys the QP. Dropping or forgetting a future cannot release
them early; forgetting an owner can retain resources indefinitely. Destruction
also releases remaining unsignaled SENDs. Failure to destroy a QP aborts the
process before memory still accessible to DMA can be released.

Recovered bytes after failure are readable but invalid as transfer results.
Remote addresses and keys provide no source-side completion lease. RuaPC
validates `remote_read` results after READ completion. Source reuse after
failure can precede remote DMA completion. See
[application read validation and recovery](https://github.com/SF-Zhou/ruapc/blob/main/docs/safe-boundaries.md#application-read-source-validation-and-recovery)
for the proof and `remote_write`'s separate reverse-RPC completion path.

## Registration and FFI

`ActiveDevice` implements [`ruapc_bufpool::MemoryRegistrar`](src/buffer_registration.rs)
and registers buffers for local writes and remote reads. `QueuePair::connect`
enables only READ for remote one-sided access. `MemoryRegion` retains memory
and its protection domain, while queue operations enforce DMA lifetimes.
Pass shared active devices directly to `BufferPoolBuilder::new`; a QP's
`device_index` is the position of its device in that pool's registrar vector.
The index is local to the pool and carries no cross-pool identity check.
Registration itself grants no independent byte access; see the
[registration contract](https://github.com/SF-Zhou/ruapc/blob/main/docs/safe-boundaries.md#registration-and-byte-access).

`build.rs` compiles the C shim against the installed `<infiniband/verbs.h>` and
generates bindings with bindgen. Every libibverbs entry point used by the crate
goes through a `ruapc_ibv_*` C wrapper so header macros and static inline
functions are applied. This avoids accidentally binding only a legacy exported
symbol. GID backend selection happens at the Rust module and C build boundaries,
so callers share one query interface. The default direct GID query keeps its
newer UAPI method IDs and response layout private, allowing builds with old
kernel headers. Its translation unit is separate from `verbs.h` to avoid
vendor/distro header conflicts.

| Module | Responsibility |
| --- | --- |
| [`ffi/c/verbs.h`](src/ffi/c/verbs.h), [`ffi/c/verbs.c`](src/ffi/c/verbs.c), [`build.rs`](build.rs) | C wrappers, build detection and binding generation |
| [`context/gid.rs`](src/verbs/context/gid.rs), [`context/gid/`](src/verbs/context/gid/) | Shared GID query API and compile-time backend selection |
| [`ffi/c/gid/compat.c`](src/ffi/c/gid/compat.c), [`ioctl.c`](src/ffi/c/gid/ioctl.c), [`driver.c`](src/ffi/c/gid/driver.c) | Default GID ioctl and RDMA netlink driver discovery |
| [`ffi/c/gid/native.c`](src/ffi/c/gid/native.c) | Optional libibverbs GID query wrappers |
| [`src/ffi/`](src/ffi/), [`src/types/`](src/types/) | Bindings, extensions, device snapshots and identifiers |
| [`src/verbs/`](src/verbs/) | Resource wrappers, posting and completion ownership |
| [`ibv_devinfo.rs`](src/bin/ibv_devinfo.rs) | Device inspection CLI |

## Tests

```bash
cargo test -p ruapc-rdma
cargo test -p ruapc-rdma --features ibv-query-gid-ex
bash ruapc-rdma/tests/test_queries.sh
bash ruapc-rdma/tests/test_queries.sh --native
```

The C query tests in [`tests/gid/`](tests/gid/) check ioctl encoding and
netlink parsing without RDMA hardware; they still compile against the
installed libibverbs headers.
`--native` additionally checks the libibverbs GID wrappers, including flags,
entry sizes and error returns, and needs the newer headers. Set
`CC=clang CFLAGS='-fsanitize=address,undefined'` to also run them with sanitizers.

Run both Rust commands to exercise the default and libibverbs GID backends.
`--all-features` selects only the latter.

Standalone ownership benchmarks live in `benches/` and use the optional
`bench-internals` feature. See the [benchmark guide](https://github.com/SF-Zhou/ruapc/blob/main/docs/benchmark.md#rdma-ownership-harnesses)
for commands, measurement boundaries and the allocator's cross-thread handoff
benchmark. These measurements require build dependencies but no RDMA device.

### Soft-RoCE

Soft-RoCE tests require a Linux kernel with `rdma_rxe` support. Replace
`eth0` with an active Ethernet interface that has an IPv4 or IPv6 address.
Preconnect tests require a RoCE v2 GID and exclude loopback, unspecified
and IPv6 link-local addresses.

```bash
sudo modprobe rdma_rxe
sudo rdma link add rxe_0 type rxe netdev eth0
sudo prlimit --pid $$ -l=unlimited
RUAPC_PREFER_RXE=1 cargo test -p ruapc-rdma -p ruapc --features ruapc/rdma
```

`RUAPC_PREFER_RXE=1` restricts device selection in tests to names beginning
with `rxe`. Omit it to test physical hardware.
