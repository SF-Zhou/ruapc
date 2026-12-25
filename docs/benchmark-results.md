# Two-host benchmark results

On 2026-12-25 we measured RuaPC [`7e34f5d`](https://github.com/SF-Zhou/ruapc/commit/7e34f5de9032e7742fe1d2c3c3baeb93f42c2d06)
on two physical hosts over 200 Gb/s Ethernet. We disabled `metrics` in the
server, client and `ruapcd`.

With direct RDMA, a 16 B echo took **21.4 µs at p50** with one call at a
time. At 256 concurrent calls the client completed **2.85 million RPC/s**
directly and **2.56 million RPC/s** through `ruapcd`. Both modes transferred
about **190 Gb/s** of verified payload in the 1 MiB read and write tests.

Each row summarizes **three runs** of the [demo client](../ruapc-demo/README.md#load-testing).
We report the median of each rate and latency percentile separately.
Ranges span the three runs. Each coroutine waits for a reply before its next call.

## 16 B echo

The server returns the same 16-byte string. The client checks each reply.
One coroutine measures round-trip latency with one outstanding call. At 256
coroutines the rate counts completed RPCs across the whole client process.

| Coroutines | Transport | RPC/s | Range (RPC/s) | p50 (µs) | p99 (µs) | p99 range (µs) |
|---:|---|---:|---:|---:|---:|---:|
| 1 | TCP | 31,651 | 31,309–31,856 | 31.4 | 34.7 | 34.5–34.9 |
| 1 | WebSocket | 21,319 | 21,137–21,656 | 46.8 | 54.9 | 54.2–55.4 |
| 1 | HTTP/2 | 25,550 | 13,823–25,624 | 38.9 | 42.6 | 42.2–110.0 |
| 1 | Direct RDMA | 46,571 | 46,310–47,931 | 21.4 | 30.0 | 29.1–30.1 |
| 1 | RDMA via `ruapcd` | 43,091 | 42,812–43,421 | 22.6 | 31.5 | 31.3–31.7 |
| 256 | TCP | 453,220 | 430,509–462,783 | 527.9 | 971.3 | 955.9–1,028.1 |
| 256 | WebSocket | 427,413 | 413,505–435,462 | 566.8 | 1,049.6 | 1,024.0–1,082.4 |
| 256 | HTTP/2 | 365,105 | 364,177–371,599 | 653.3 | 1,239.0 | 1,233.9–1,247.2 |
| 256 | Direct RDMA | 2,849,164 | 2,843,660–2,862,913 | 87.1 | 159.1 | 158.7–159.1 |
| 256 | RDMA via `ruapcd` | 2,559,322 | 2,539,534–2,575,830 | 98.3 | 159.6 | 159.1–161.8 |

Serial HTTP/2 had the widest latency spread. Its p50 was 38.9, 76.3
and 38.8 µs in run order. All three runs are included.

## 1 MiB remote memory

Each of 16 coroutines reuses a 1 MiB client buffer. **Read** moves data from
client to server. The server computes CRC32C and the client checks it against
a precomputed value. **Write** moves data from server to client. The server
generates a new pattern and both ends compute CRC32C. Timing includes server
allocation, data generation for writes and all per-call checks.

| Operation | Transport | MiB/s | Range (MiB/s) | p50 (µs) | p99 (µs) | p99 range (µs) |
|---|---|---:|---:|---:|---:|---:|
| Read | TCP | 4,068.6 | 3,960.3–4,245.7 | 3,926.0 | 4,427.8 | 4,247.6–4,550.7 |
| Read | WebSocket | 2,570.4 | 2,440.6–2,608.4 | 6,144.0 | 10,502.1 | 10,182.7–10,666.0 |
| Read | HTTP/2 | 1,808.8 | 1,759.3–1,885.9 | 8,839.2 | 10,084.4 | 9,814.0–10,428.4 |
| Read | Direct RDMA | 22,646.7 | 22,646.4–22,646.7 | 700.9 | 896.5 | 837.6–903.2 |
| Read | RDMA via `ruapcd` | 22,646.7 | 22,646.5–22,646.8 | 700.9 | 902.7 | 869.9–909.8 |
| Write | TCP | 3,908.9 | 3,775.1–4,174.3 | 4,083.7 | 4,628.5 | 4,350.0–4,825.1 |
| Write | WebSocket | 2,863.4 | 2,750.8–2,869.0 | 5,578.8 | 6,197.2 | 5,972.0–7,319.6 |
| Write | HTTP/2 | 1,839.5 | 1,718.1–2,054.5 | 8,634.4 | 10,903.6 | 9,682.9–11,632.6 |
| Write | Direct RDMA | 22,646.6 | 22,646.6–22,646.8 | 698.9 | 981.5 | 976.4–982.5 |
| Write | RDMA via `ruapcd` | 22,646.7 | 22,646.7–22,646.8 | 699.4 | 984.1 | 977.9–986.1 |

MiB/s counts the application payload once per successful call. Both RDMA
operations use READ at the receiving end. The [default port limit](rdma-capacity.md#nic-limits)
admits 95% of 200 Gb/s, about 22,650 MiB/s. Both RDMA modes approached
that limit in each direction. The test did not measure uncapped throughput.

## Measurement checks

Each sample used two seconds of warmup and five seconds of measurement.
The [measured duration](benchmark.md#demo-measurements) also includes the
time to finish outstanding calls.

All 60 clients passed warmup and verified **103,881,218 measured calls
with zero failures**. We matched all 96 queue pairs (QPs) to server
activations by `attempt_id`, four per RDMA sample.

When a direct client or `ruapcd` exits, its QPs become invalid. A subsequent
server send can exhaust its retries. The server logged one expected
`IBV_WC_RETRY_EXC_ERR` per QP and one flow stall warning. Matching QP numbers
showed that all 97 warnings occurred 14–18 seconds after the corresponding
client reported its results.

## Test setup

| Component | Per host |
|---|---|
| CPU | 2 × Intel Xeon Gold 5520+, 28 cores per socket, 56 physical cores and 112 hardware threads total |
| Memory | 1 TiB RAM, two NUMA nodes |
| Network | One 200 Gb/s ConnectX-7 port used for testing, Ethernet MTU 4200, RoCE v2 MTU 4096 |
| OS | Ubuntu 22.04.3 LTS, Linux 5.15.0-79-generic, x86_64 |

| Benchmark setting | Configuration |
|---|---|
| Placement | CPUs 0–27 on each host, one hardware thread on each of 28 physical cores, memory bound to the NIC's NUMA node 0 |
| Build | Rust 1.100.1, release profile, system allocator, `--no-default-features --features rdma` |
| Server, stream clients and direct RDMA client | 22 Tokio workers each. The unified server stayed up throughout the run. |
| Managed client | One application on CPUs 20–27 with 8 Tokio workers. [`ruapcd`](rdma-manager.md#tuning-small-rpcs) on CPUs 0–19 with 16 Tokio workers, 8 data workers and 12 IPC lanes. |

All cases used MessagePack and one server IP. Each process set
`buffer_pool_memory` to 1 GiB. The daemon applies
[separate budgets](rdma-manager.md#capacity) for transport, staging and replies.
Each stream client used one connection. HTTP/2 used the
[typed bidirectional stream](../ruapc-demo/README.md#http-and-openapi).
Both RDMA modes used TCP bootstrap and four queue pairs on one NIC,
with four CQ pollers, 16 dispatch tasks and eight posted receives per queue pair.
The managed rows measure one application sharing the client CPU budget
with the daemon. Sharing among multiple applications is outside this test.

## Reproduce the measurements

Use a fresh worktree at the measured revision to avoid carrying over an
ignored `Cargo.lock` from another version. Install the
[RDMA prerequisites](../ruapc-rdma/README.md#requirements-and-discovery)
and build once from the workspace root. If you have the original `Cargo.lock`,
copy it there first. A fresh resolution can change dependencies.
The lockfile SHA-256 for this build was
`eeefa6258d65c85b2596c8db740b808ff481fdffba5cc023d86a5844604f9d7f`.

```bash
test -f Cargo.lock || cargo generate-lockfile
cargo build --locked --release -p ruapc -p ruapc-demo \
  --no-default-features --features rdma --bins
sha256sum Cargo.lock
for bin in server client ruapcd; do
  "target/release/$bin" --build-features
done
```

Both hosts need Bash, `numactl` and enough locked memory for RDMA. Copy
`target/release/server` to the server host. Copy `client` and `ruapcd` from
the same build plus [`ruapcd-throughput.json`](../ruapc-demo/ruapcd-throughput.json)
to the client host.

In both shells, replace `addr` with the server's listening address and
`nic` with the local RDMA device. Choose
[CPU and memory bindings](benchmark.md#cpu-and-numa-placement) for that
NIC and check that the IP route uses the same port.

```bash
addr=192.0.2.1:8000
nic=mlx5_0
rdma=(--rdma-devices "$nic" --conns-per-peer 4 --poll-threads 4
      --dispatch-workers 16 --recv-queue-len 8 --poll-spin-us 50)
```

Start the server in the directory containing the binary.

```bash
RUST_LOG=info,ruapc::rdma::rdma_socket_pool::accept=debug \
  numactl -C 0-27 -m 0 ./server "$addr" --listen-mode unified \
  --worker-threads 22 --pool-mem-mb 1024 "${rdma[@]}" >server.log 2>&1
```

Once the server is listening, run the script below on the client host
from the directory containing the binaries and JSON file. It starts a new
client for each sample and a new daemon for every managed sample. It
reverses transport order in round two and writes logs to a private
directory. Wait 20 seconds for [delayed warnings](#measurement-checks),
then stop the server with Ctrl-C.

<details>
<summary>Client script for all 60 samples (about seven minutes)</summary>

```bash
set -euo pipefail
export RUST_LOG=info
out=$(mktemp -d)
echo "Logs in $out"
sed "s/mlx5_0/$nic/" ruapcd-throughput.json >"$out/daemon.json"

sample() (
  local mode=$1 rpc=$2 count=$3
  local log="$out/$round-$rpc-$count-$mode"
  local scheme=$mode cpus=0-27 workers=22
  local route=() size=(--buffer-size 1048576)
  if [[ $rpc == echo ]]; then size=(--payload-size 16); fi
  case $mode in
    direct)
      scheme=tcp+rdma
      route=("${rdma[@]}") ;;
    managed)
      scheme=tcp+rdma
      cpus=20-27
      workers=8
      TOKIO_WORKER_THREADS=16 numactl -C 0-19 -m 0 ./ruapcd \
        --sock "$log.sock" --config "$out/daemon.json" >"$log.daemon" 2>&1 &
      local pid=$!
      trap 'kill -TERM "$pid"; wait "$pid"' EXIT
      for _ in {1..200}; do
        if [[ -S $log.sock ]]; then break; fi
        sleep 0.02
      done
      [[ -S $log.sock ]]
      route=(--rdma-manager-sock "$log.sock") ;;
  esac
  numactl -C "$cpus" -m 0 ./client "$scheme://$addr" "${route[@]}" \
    --worker-threads "$workers" --pool-mem-mb 1024 --bench --use-msgpack \
    --secs 7 --warmup-secs 2 --rpc "$rpc" --coroutines "$count" "${size[@]}" \
    >"$log.client" 2>&1
  grep -E 'requests: [1-9][0-9]* ok, 0 fails,' "$log.client"
)

for round in 1 2 3; do
  modes=(tcp ws http direct managed)
  if [[ $round == 2 ]]; then modes=(managed direct http ws tcp); fi
  for workload in echo-1 echo-256 read-16 write-16; do
    for mode in "${modes[@]}"; do
      sample "$mode" "${workload%-*}" "${workload#*-}"
    done
  done
done
```

</details>

## Refresh this report

- Before each release, run all 60 samples on the candidate revision.
  Record the build features, lockfile hash and placement. Keep the workloads,
  warmup, concurrency and transport order consistent across releases.
- Keep raw logs and build inputs in a private directory outside version control.
  Publish hardware specifications and refer to machines by role. Omit hostnames,
  internal addresses, device identifiers and local paths from the report.
- Check client exit codes, including warmup failures. Match the four RDMA
  connections in each direct client or daemon log to `RDMA accepted connection activated`
  in the server log by `attempt_id`. Match warnings by connection ID and
  QP number to distinguish peer exit from failures during a sample.
  Report failures and skipped cases.
- For each row take the median of the three `req/s` or `MiB/s` readings,
  and the median of each percentile separately. Update the revision,
  configuration, tables and [website summary](../site/index.html) together.
  Use [paired comparisons](benchmark.md#comparing-results) to evaluate a change.
