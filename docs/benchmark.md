# Benchmarks

Use the [demo client and server](../ruapc-demo/README.md#load-testing) for
two-host measurements. The [published results](benchmark-results.md) include
echo latency, RPC rates and verified remote-memory throughput. The
[paired manager benchmark](../ruapc-demo/README.md#comparing-direct-and-managed-rdma)
compares direct and shared RDMA in separate processes on one Linux host.
Use the [two-host recovery test](../ruapc-demo/README.md#two-host-rdma-recovery)
to verify mixed workloads across injected RDMA failures.
The Cargo harnesses below isolate RPC and component costs.

<a id="allocator"></a>

## Process allocator

The `ruapc` and `ruapc-demo` packages each enable `jemalloc` by default.
The `ruapc` CLI, `ruapcd` and the [demo client and server](#demo-measurements)
use [`tikv-jemallocator`](https://crates.io/crates/tikv-jemallocator).
The libraries leave allocator selection to the application.

`--no-default-features` disables both jemalloc and metrics. The
[two-host release benchmark](benchmark-results.md#reproduce-the-measurements)
uses `--no-default-features --features rdma,jemalloc` to keep jemalloc
enabled in the server, client and `ruapcd` while disabling metrics.
Cargo benchmark harnesses always use jemalloc, even with
`--no-default-features`.

With the default jemalloc features, runtime options use
`_RJEM_MALLOC_CONF`, for example `_RJEM_MALLOC_CONF=narenas:1`.
Background thread support is compiled in and disabled at run time.
Keep allocator settings fixed across builds and record any overrides.

<a id="how-to-run"></a>
<a id="remote-memory-and-allocation"></a>

## RPC harnesses

Run the harnesses from the workspace root.

```bash
cargo bench -p ruapc --bench echo
cargo bench -p ruapc --bench remote_memory
```

Both harnesses run a `ListenMode::UNIFIED` server and client in one process.
By default they measure TCP, WebSocket and HTTP with MessagePack payloads. Add
`--features rdma` to either command to include RDMA. This requires the
[libibverbs build prerequisites](../ruapc-rdma/README.md#requirements-and-discovery), a usable
device and sufficient locked-memory allowance.

Pass `--no-default-features` to compile out RPC instrumentation in either
mode. Both harnesses print the enabled core features before timing. Keep
that output and any recorder settings with the results.

| Harness | Workload | Defaults |
|---|---|---|
| [`echo`](../ruapc/benches/echo.rs), serial | One request at a time, 16 B and 4 KiB payloads | 1,000 warmups and 5,000 measured requests per size |
| `echo`, concurrent | 16 B payload, 64 or 1,024 tasks | 256,000 requests per case, split evenly across tasks |
| [`remote_memory`](../ruapc/benches/remote_memory.rs) | Serial 64 KiB and 1 MiB reads/writes with full-pattern verification, including fragmented stream writes | 8 warmups; 512 measured requests for 64 KiB, 128 for 1 MiB |

Echo also runs concurrent RDMA cases with a two-address endpoint on the same
server. The group has its own session, separate from the single-address case.
Echo uses a 1 GiB pool per side and Tokio's default worker count. Remote
memory uses 512 MiB per side and four workers.

The remote-memory client loop runs in `Runtime::block_on` on the calling
thread. Borrowed read sources are serviced by that loop's request future, so
the measurement includes waking the calling thread for inline copies and RDMA
validation. Running the loop in a spawned worker task changes these scheduling
costs. Record it as a separate workload.

The harnesses read these controls before timing.

| Environment variable | Effect |
|---|---|
| `RUAPC_BENCH_TRANSPORT` | Select `TCP`, `WS`, `HTTP` or `RDMA`. Unset measures all compiled transports. Selecting one stream transport disables local RDMA initialization. |
| `RUAPC_BENCH_RDMA_DEVICE` | Set both peers' `rdma.path.device_filter` to one local device. Unset uses automatic selection. |
| `RUAPC_BENCH_SERIAL_ITERS` | Positive measured count for every serial case; does not change concurrent echo cases. |
| `RUAPC_BENCH_WARMUP_ITERS` | Warmup count for serial cases; echo permits zero, remote memory requires a positive count. |

Requesting `RDMA` or setting `RUAPC_BENCH_RDMA_DEVICE` without the
`rdma` feature fails before any workload runs.

```bash
RUAPC_BENCH_TRANSPORT=HTTP RUAPC_BENCH_WARMUP_ITERS=5000 \
  RUAPC_BENCH_SERIAL_ITERS=100000 cargo bench -p ruapc --bench echo
RUAPC_BENCH_WARMUP_ITERS=1000 RUAPC_BENCH_SERIAL_ITERS=5000 \
  cargo bench -p ruapc --bench remote_memory
```

Echo skips any transport whose probe fails. Remote memory skips failed RDMA
probes and aborts on TCP/WS/HTTP probe failure. Check the output for skipped
cases even after a successful exit.

Echo passes responses to `black_box` without comparing contents. Concurrent
timing includes task creation. `kops/s` uses total completed calls, while
`us/op` divides elapsed time by requests **per task**. Use the demo for
[latency percentiles](#demo-measurements).

Remote-memory timing includes full-pattern verification and per-call
`remote_read_all` destination allocation. It excludes setup, initial
registration and warmup. Sources and write destinations are reused.
The `remote_read_all` and `remote_write_all` cases each use one source,
one destination and one full-span operation. To measure fragmentation,
compare the single-buffer stream write with `remote_write/32` at the same
size. The latter copies 32 equal-sized source buffers into one destination
using 32 consecutive operations. Both stream cases copy borrowed bytes
into [owned data frames](remote-memory.md#stream-transports-data-frames).

## Wire codecs

```bash
cargo bench -p ruapc-wire --bench codec
```

This harness calls the wire crate's public APIs without RDMA libraries or a
device. The [RPC harnesses](#rpc-harnesses) exercise the runtime's owned
`Message` and `Payload` adapters.

| Cases | Workload and timed operations |
|---|---|
| `encode/{msgpack,json}/{16,4096}B` | Metadata and string payload serialized into a complete stream frame; includes final allocation, growth and destruction |
| `decode/{msgpack,json}/{16,4096}B` | Pre-encoded body cloned, metadata parsed and string payload decoded; includes owned allocations and destruction, excludes stream-header parsing |
| `metadata/{build,get}/<fixture>` | Build and drop a fresh `AppMetadata` from prepared keys and values, or borrow the value of `trace-id` from a prepared map. |
| `metadata/{request-encode,request-decode}/<fixture>` | Write a length-prefixed request header with `MsgMeta::serialize_to`, or parse it with `parse_body_with` using a shared method handle. |
| `metadata/{submit-encode,submit-decode}/<fixture>` | On Linux, write a binary IPC `Descriptor::Submit` or parse it with `ipc::parse_frame`. |
| `regions/{encode,decode}/{0+0B,1+4096B,16+65536B}` | Encode or decode a 16 B MessagePack string with the indicated read region count and total write length. Decoding includes read region allocation and destruction. |
| `chunks/{whole,header_split,body_split}/4096B` | A fresh decoder per operation. Whole frames reuse the input. A split header buffers only the header and reuses the body. A split body requires copying the body for assembly. |
| `frame/decode/4_frames` | Four aggregated ordinary frames delivered to a `black_box` callback; excludes metadata parsing, verbs and RPC dispatch |

The `metadata/` cases cover `empty` (a lookup miss), `trace-id` (one 16 B
value), `4x16B` and `16x16B` (including the trace ID), and `1x4096B`
(one 4096 B value). Header codecs reuse buffers, omit payloads and include
destruction of decoded values. They exclude route lookup and IPC ring I/O.

Fixtures and correctness checks are outside timing. Results report amortized
wall time in `ns/op`.
The harness also prints inline sizes for `MsgMeta`, `read_regions`, `write_len` and
`RemoteBufferInfo`. These sizes exclude heap allocations, including container
headers stored alongside nonempty region arrays.

| Environment variable | Effect |
|---|---|
| `RUAPC_CODEC_BENCH_ITERS` | Positive operation count per case; default 100000 |
| `RUAPC_CODEC_BENCH_WARMUP` | Warmup operations per case; default 1000, zero allowed |
| `RUAPC_CODEC_BENCH_FILTER` | Case-name substring. Unset runs all 48 cases on Linux or 38 elsewhere. |

For example, use `RUAPC_CODEC_BENCH_FILTER=chunks` to isolate stream decoding.
Use `RUAPC_CODEC_BENCH_FILTER=regions` to compare region metadata workloads.
Use `RUAPC_CODEC_BENCH_FILTER=metadata/` to isolate application metadata.
Repeat the process for each sample and keep the same feature configuration when
comparing versions.

### Large MessagePack strings

The `decode_large_string` example decodes 65 MiB of UTF-8 data with the
system allocator. The `single` fixture is one 65 MiB string. The `many`
fixture is an array of 65 distinct 1 MiB strings. To compare peak resident
memory on Linux, build once and run each sample in a fresh process under
GNU time.

```bash
cargo build --release -p ruapc-wire --example decode_large_string
for sample in 1 2 3; do
  for fields in single many; do
    for mode in contiguous segmented; do
      /usr/bin/time -f "$sample $fields $mode peak RSS %M KiB" \
        target/release/examples/decode_large_string "$mode" "$fields"
    done
  done
done
```

Both input modes use one encoded allocation. The segmented decoder sees
4 MiB slices of it. Each process times only decoding, then checks the order
and every byte of the owned strings against the live input. Peak RSS covers
the entire process, including decoder scratch, decoded output and allocator
overhead.

## Memory spaces

```bash
cargo bench -p ruapc-memory --bench planning
```

Each timed batch creates a `CopyBatch`, calls `plan_chunks` and destroys the
plan. Construction checks operation structure. Planning checks source and
destination bounds against the supplied layouts. Neither memory harness
requires the RPC runtime, RDMA libraries or a device.

Each fixture describes 1 MiB of logical memory without allocating payload
buffers. The 12 cases combine 1, 64 or 1024 operations with 1/1 or 4/64
source/destination regions and a scatter limit of 1 or 16. Operations cover
the destination once in a permuted order. The 4/64 layout uses unequal
destination segments to exercise boundary crossings.

Fixture and layout construction and checks of planned slices are untimed.
Warmup precedes each repeat. Both memory harnesses report elapsed nanoseconds,
iteration count and `ns_per_batch` (elapsed time divided by whole batches).

| Environment variable | Effect |
|---|---|
| `RUAPC_MEMORY_BENCH_ITERS` | Positive measured batch count per repeat; default 10000 |
| `RUAPC_MEMORY_BENCH_WARMUP` | Warmup batches before each repeat; default 500, zero allowed |
| `RUAPC_MEMORY_BENCH_REPEATS` | Positive sample count per case; default 5 |
| `RUAPC_MEMORY_BENCH_FILTER` | Case-name substring; unset runs all 12 cases |

For example, `RUAPC_MEMORY_BENCH_FILTER=ops=1024` selects the largest batches.

### CPU copies

```bash
cargo bench -p ruapc-memory --bench copy
```

This harness copies actual bytes through the public gather/scatter helpers.
Its 108 cases combine 64 KiB and 1 MiB copied payloads, 1/64/1024 operations,
1/1 or 4/64 source/destination regions, and nine paths.

| Path | Timed work |
|---|---|
| `gather/prepared` | Gather with a reused batch, including layout construction and packed-output allocation/destruction |
| `gather/validate_copy` | Construct a batch, then run the same raw gather path |
| `scatter/prepared` | Scatter with a reused batch, including layout construction, into existing destinations |
| `scatter/validate_copy` | Construct a batch, then run the same raw scatter path |
| `gather/cached_prepared`, `scatter/cached_prepared` | Reuse both the batch and a `BufferSet` with its cached layout |
| `gather/cached_validate_copy`, `scatter/cached_validate_copy` | Construct a batch and copy through a reused `BufferSet` |
| `receiver/validate_copy` | Construct a batch, acquire one uncontended mutex, and scatter into a reused `BufferSet` |

Raw paths build the local layout on each copy. Cached paths and the receiver
prepare it before timing. Gather checks source bounds and includes allocation
and destruction of packed output. Scatter checks destination bounds and packed
length. The receiver models only a CPU copy into an available target. Use the
RPC harnesses for lookup, admission, dispatch and DMA ownership costs.

Each operation leaves 8 bytes untouched on either side and writes in a
permuted destination order. Reported payload size excludes these gaps.
The harness allocates buffers from one unregistered 64 MiB pool and checks
the byte pattern, including untouched destination gaps, before and after
timing. It reuses scatter destinations without clearing them between batches.

| Environment variable | Effect |
|---|---|
| `RUAPC_COPY_BENCH_ITERS` | Positive measured batch count per repeat; default 1000 |
| `RUAPC_COPY_BENCH_WARMUP` | Warmup batches before each repeat; default 100, zero allowed |
| `RUAPC_COPY_BENCH_REPEATS` | Positive sample count per case; default 5 |
| `RUAPC_COPY_BENCH_FILTER` | Case-name substring; unset runs all 108 cases |

For example, `RUAPC_COPY_BENCH_FILTER=receiver` selects the receiver model.
When adapting older code, preserve its error types. Changes to `Result`
layout can affect successful paths too.

## RDMA ownership harnesses

```bash
cargo bench -p ruapc-rdma --features bench-internals --bench buffer_stash
cargo bench -p ruapc-rdma --features bench-internals --bench read_bookkeeping
```

These harnesses require the libibverbs build prerequisites but no RDMA device.
The `bench-internals` feature exposes a hidden `bench_support` module for
measurements. It cannot access a QP's retained buffers or issue CQ completion
proofs.

| Harness | Workload | Timed operations |
|---|---|---|
| [`buffer_stash`](../ruapc-rdma/benches/buffer_stash.rs) | Actual `WrSlots`, depth 64; single buffer and prebuilt gather lists of 1/4/16 buffers | Insert/take roundtrip, empty/mismatched take, occupied-slot collision |
| `buffer_stash`, churn | Sequence strides 1/8/32; retire the oldest WR every two attempts, with at most 64 live entries | Attempt cost, observed collision rate, peak live entries and their buffer capacity bytes |
| `buffer_stash`, sweep | Actual `CompletionCursor`; dense widths 1/8/32, sparse width 32 and a 4096-sequence gap | Staging inserts, cursor traversal, takes and recycling; denominator is SQ sequences visited, including empty IDs |
| `buffer_stash`, producer/consumer | Two threads, two batches of 32 buffers; slot transfer and a handoff-only control | Ownership roundtrip including two channel messages per batch and scheduling |
| [`read_bookkeeping`](../ruapc-rdma/benches/read_bookkeeping.rs) | WR group sizes 1/8/32; prepare also varies 1/4/32 scatter segments | Separately measures plan validation, batch creation, ledger insert/remove and final completion notification |

Slot cases reuse buffers and gather containers. The collision case checks
that an occupied slot returns ownership to the caller. Churn uses a synthetic
schedule and reports peak capacity only for buffers in slots. Sweep timing
includes staging and recycling.

READ case names specify per-batch or per-WR accounting.

- Preparation uses a constant lkey and excludes input-plan construction
  and output destruction. Batch creation includes `Arc` and oneshot allocations.
- Serial and threaded ledger cases share one long-lived batch across WRs.
  They include slot access, reference counting, acceptance and nonfinal
  completion. The threaded case allows 64 WRs in flight and includes
  publication, backpressure and contention on the shared batch.
- `ledger/lifecycle` times creation through final notification for a short
  batch with recycled buffers. `ledger/spill` forces a collision in a
  two-slot table. For actual collision counts, use
  `QueuePair::read_slot_spills`.
- Final-completion cases measure accounting and oneshot extraction on
  prebuilt batches with an unpolled receiver or counting waker.

Results report wall time divided by operations. Timing excludes thread
startup, affinity, warmup, the core deadline registry, SQ posting mutex,
provider calls and CQ polling. Handoff controls show harness overhead.
Measure whole RPCs separately to account for contention and scheduling.

| Environment variable | Effect |
|---|---|
| `RUAPC_RDMA_BENCH_ITERS` | Positive measured operation/batch count, default 100000; sweep rounds up to its width. |
| `RUAPC_RDMA_BENCH_WARMUP` | Positive warmup count, default 1000. |
| `RUAPC_RDMA_BENCH_REPEATS` | Positive sample count per case, default 3. |
| `RUAPC_RDMA_BENCH_FILTER` | Case-name substring; unset runs all cases. |
| `RUAPC_RDMA_BENCH_CPU_BASE=N` | On Linux, pin the main thread to CPU N and the completion thread to N+1. |

This example binds memory to the chosen cores' NUMA node and measures only
the READ ledger.

```bash
RUAPC_RDMA_BENCH_CPU_BASE=96 RUAPC_RDMA_BENCH_FILTER=read/ledger \
  numactl --membind=1 cargo bench -p ruapc-rdma --features bench-internals \
  --bench read_bookkeeping
```

## Allocator harnesses

```bash
cargo bench -p ruapc-bufpool --bench lazy_merge
cargo bench -p ruapc-bufpool --bench contention
cargo bench -p ruapc-bufpool --bench initialization
cargo bench -p ruapc-bufpool --bench handoff
cargo bench -p ruapc-bufpool --bench async_handoff
```

These harnesses need no RDMA libraries or device.

- [`async_handoff`](../ruapc-bufpool/benches/async_handoff.rs) fills a 64 MiB pool
  with one buffer, polls an asynchronous allocation to Pending, then either
  hands the released buffer to that waiter or cancels the waiter before freeing
  and synchronously reacquiring it. A waker counts notifications without
  an executor or payload access. Pool creation, initial allocation, warmup
  and final destruction are untimed. `RUAPC_BENCH_ITERS`
  (100000), `RUAPC_BENCH_WARMUP` (1000) and `RUAPC_BENCH_REPEATS` (5) accept
  positive counts. `RUAPC_BENCH_SLAB_HISTORY=1` allocates and frees a 64 KiB chunk
  before the initial whole-pool allocation, which reclaims its cached slab.
  This untimed preparation defaults to off (0). `ns/op` covers the entire
  waiter registration and delivery or cancellation cycle.
- [`lazy_merge`](../ruapc-bufpool/benches/lazy_merge.rs) compares eager and default
  lazy merging under churn, bursts, mixed sizes and demand for larger blocks.
- [`contention`](../ruapc-bufpool/benches/contention.rs) churns 64 KiB slab buffers
  and 1 MiB buddy buffers across 1, 2, 4, 8 and 16 threads. Each worker performs
  one million allocate/free pairs after warmup. `M ops/s` counts allocation and
  free separately. `ns per alloc+free` divides wall time by pairs per thread.
- [`initialization`](../ruapc-bufpool/benches/initialization.rs) compares
  uninitialized and zeroed `Global` allocations with `AlignedMemory::new`.
  A fourth case adds a first full write to the `AlignedMemory` allocation.
  All cases allocate 64 MiB through
  jemalloc, aligned to 2 MiB on 64-bit targets and 4 KiB elsewhere.
  The harness uses the default allocation path without explicit
  [THP hints](../ruapc-bufpool/README.md#allocation), reuse or registration.
- [`handoff`](../ruapc-bufpool/benches/handoff.rs) compares same-thread
  allocation/free, producer allocation with consumer-thread free, and a
  preallocated-buffer handoff control. Cases use 16 KiB/64 KiB/1 MiB buffers,
  groups of 1/4/16 buffers, and thread caches enabled/disabled. Each case uses a
  fresh 512 MiB pool, 128 warmup batches and 2000 measured batches. Two reusable
  batches bound in-flight memory. Each bounded-channel message carries eight
  groups. Container capacity is reused. Timing waits for all measured batches
  to return and excludes thread startup, affinity, initial allocation, warmup
  and final destruction. There is no payload copying or device registration.
  `ns/buffer` reports amortized wall time.

Specify [size units](configuration.md) when setting `RUAPC_BENCH_SIZE`.
Contention accepts `RUAPC_BENCH_SIZE` (`64KiB` or `1MiB`) and
`RUAPC_BENCH_THREADS` (1, 2, 4, 8 or 16) to select a case in a fresh process.
On Linux, `RUAPC_BENCH_CPU_BASE=N` pins worker `i` to CPU `N+i` and the coordinator
to `N+16`. For example, base 96 uses coordinator CPU 112. Choose available
physical cores and bind memory to their NUMA node. A process-wide CPU mask still
permits workers to migrate between cores. Keep pool lifecycle and allocation
history equivalent across runs.

Handoff accepts `RUAPC_BENCH_ITERS` (positive batch count), `RUAPC_BENCH_SIZE`
(`16KiB`, `64KiB` or `1MiB`), `RUAPC_BENCH_GATHER` (1, 4 or 16),
`RUAPC_BENCH_THREAD_CACHE` (0 or 1), and `RUAPC_BENCH_MODE` (`same_thread`,
`cross_thread` or `reuse`). Unset selectors run all combinations. Its
`RUAPC_BENCH_CPU_BASE=N` pins the producer to N and consumer to N+1, unlike
contention's coordinator convention. The `reuse` mode moves preallocated
buffers through the same channels to isolate synchronization overhead.

```bash
RUAPC_BENCH_ITERS=20000 RUAPC_BENCH_SIZE=64KiB \
  RUAPC_BENCH_GATHER=16 RUAPC_BENCH_THREAD_CACHE=1 \
  RUAPC_BENCH_CPU_BASE=96 numactl --membind=1 \
  cargo bench -p ruapc-bufpool --bench handoff
```

## Demo measurements

The [demo client](../ruapc-demo/README.md#load-testing) reports latency
percentiles for successful calls in `--bench` mode. Workers prepare payloads,
buffers and histograms before timing. Connections open on demand, so with
`--warmup 0s` the first calls include connection setup. The demo includes
warmup in `--duration`, so `--duration 7s --warmup 2s` leaves five seconds
to issue measured calls.

Read/write latency includes per-call server allocation, CRC calculation
and client verification. Writes also include pattern generation. MiB/s
counts successful logical payload bytes. The demo builds read attachments
on every call. The `remote_memory` harness reuses the read wrapper, its
cached layout and server write sources.

For stream writes, compare server CPU time per MiB alongside throughput and
tail latency. Divide the server process's user and system CPU time by the
successful payload MiB over the same interval, excluding warmup. This includes
pattern generation and CRC calculation as well as copying into owned frames.

Concurrent echo and the default demo load use a closed loop. Each worker waits
for a response before sending another request. For an independent arrival
schedule, see the demo's [`--offered-rps` mode](../ruapc-demo/README.md#load-testing).
Use equivalent payloads, encoding, concurrency and runtime settings when
comparing workloads.

### Echo middleware

Build the optional `middleware-bench` feature into both demo binaries.
The client selects a statically composed chain once before launching the
workers. This comparison is separate from the [release measurements](benchmark-results.md).

```bash
cargo build --release -p ruapc-demo --bins --no-default-features \
  --features jemalloc,middleware-bench
```

Start `target/release/server 0.0.0.0:8000` on the server host. On the
client host, replace the example address with the server address and use
the same client binary for all five cases.

```bash
endpoint=tcp://192.0.2.10:8000
run_echo() {
  target/release/client "$endpoint" --bench --use-msgpack --rpc echo \
    --payload-size 16B --coroutines 256 --duration 7s --warmup 2s \
    --echo-middleware "$1"
}
for mode in plain one two extensions; do run_echo "$mode"; done
```

| Mode | Client work per call | Server flag |
|---|---|---|
| `plain` | No middleware | None |
| `one` | Check the method and payload format in one layer | None |
| `two` | Run the same check in two consecutive layers | None |
| `extensions` | Insert and read a local 16-byte value in one layer | None |
| `metadata` | Insert a 16-byte `trace-id` into the outgoing fields | `--verify-echo-metadata` |

For the last case, restart the server with `--verify-echo-metadata` and
run `run_echo metadata` in the same client shell. The server checks the
exact value on every Echo request. All five modes open a connection before
warmup by sending the same probe without the field. The metadata case
requires the verifier's specific rejection. The other modes require a
matching Echo reply. Only the metadata case includes the cost of sending
the field and checking it on the server.
The 16-byte Echo payload stays the same in every case.

For direct RDMA or [managed RDMA](../ruapc-demo/README.md#running-a-client-through-ruapcd),
add `rdma` to the demo build features and use the corresponding endpoint
and transport options on both hosts. Keep CPU placement, worker counts
and transport settings fixed across modes. Rotate the order across rounds
and compare successful calls per second and latency percentiles.

## CPU and NUMA placement

For RDMA, select the same device in both versions and bind CPU and memory to
its NUMA node. Automatic selection across multiple NICs or cross-node DMA can
produce differences unrelated to the code. Inspect the topology first.

```bash
cat /sys/class/infiniband/mlx5_0/device/numa_node
lscpu -e=CPU,NODE,CORE

# Example only: mlx5_0 is on node 0, with distinct physical cores at CPU IDs 0-7.
RUAPC_BENCH_TRANSPORT=RDMA RUAPC_BENCH_RDMA_DEVICE=mlx5_0 \
  numactl --physcpubind=0-7 --membind=0 cargo bench -p ruapc --features rdma --bench echo
RUAPC_BENCH_TRANSPORT=RDMA RUAPC_BENCH_RDMA_DEVICE=mlx5_0 \
  numactl --physcpubind=0-7 --membind=0 cargo bench -p ruapc --features rdma --bench remote_memory
```

## Comparing results

Use identical benchmark sources and dependency locks. Build both versions
before sampling, then run them sequentially in alternating order on the same
CPU cores, NUMA node and RDMA device. Retain every sample and report skipped
cases.

For crate extraction, keep feature sets identical and exercise the new public
API from another crate. If a microbenchmark regresses, profile the hot path.
Linking can change the instruction alignment of otherwise identical library
code. A diagnostic executable containing both implementations can help separate
that effect from the new crate boundary. Retain the separate-binary results and
verify the final change with end-to-end RPC measurements as well.

Record the source revision, toolchain, build profile, dependency lock, hardware,
thread placement, workload settings and raw output outside `docs/`. Report
variation across repeated runs with any comparison. The
[two-host results](benchmark-results.md) summarize one hardware configuration
at a specific revision. Use Git history for earlier reports.
