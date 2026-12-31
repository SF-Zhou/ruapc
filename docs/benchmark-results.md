# Two-host benchmark results

On 2026-12-29 (UTC) we measured RuaPC 0.2.0-alpha.12 at
[`bbb34a1`](https://github.com/SF-Zhou/ruapc/commit/bbb34a1a4d17bce43c6ed90d2e2e6b285a57dd67)
on two physical hosts over 200 Gb/s Ethernet. The server, client and
`ruapcd` used [jemalloc](benchmark.md#allocator) with `metrics` disabled.

With one call at a time, a 16 B echo took **16.4 µs at p50** over direct
RDMA and **18.9 µs** through `ruapcd`.
At 256 concurrent calls, the client completed **3.13 million RPC/s**
directly and **2.69 million RPC/s** through `ruapcd`. Both modes delivered
about **190 Gb/s** in the verified 1 MiB read and write tests, close to
the default port limit.

Each row summarizes **three runs** of the [demo client](../ruapc-demo/README.md#load-testing).
We take the median of each rate and latency percentile separately. Ranges
show the minimum and maximum across runs. Each coroutine waits for a reply
before its next call.

## 16 B echo

The server returns the same 16-byte string. The client checks each reply.
One coroutine measures round-trip latency with one outstanding call. At 256
coroutines the rate counts completed RPCs across the whole client process.

| Coroutines | Transport | RPC/s | Range (RPC/s) | p50 (µs) | p99 (µs) | p99 range (µs) |
|---:|---|---:|---:|---:|---:|---:|
| 1 | TCP | 31,673 | 31,408–32,583 | 31.4 | 34.9 | 33.7–35.0 |
| 1 | WebSocket | 21,621 | 21,425–21,680 | 46.1 | 54.4 | 54.2–54.6 |
| 1 | HTTP/2 | 26,111 | 22,903–26,260 | 38.0 | 42.2 | 41.9–108.2 |
| 1 | Direct RDMA | 56,810 | 56,683–57,105 | 16.4 | 27.4 | 26.6–27.5 |
| 1 | RDMA via `ruapcd` | 49,783 | 49,114–51,015 | 18.9 | 30.5 | 29.6–32.1 |
| 256 | TCP | 820,112 | 788,003–823,269 | 282.4 | 588.3 | 581.1–604.7 |
| 256 | WebSocket | 599,910 | 587,426–600,148 | 390.7 | 825.3 | 809.0–826.4 |
| 256 | HTTP/2 | 412,967 | 406,047–413,128 | 576.0 | 1,094.7 | 1,093.6–1,106.9 |
| 256 | Direct RDMA | 3,128,200 | 3,119,569–3,134,295 | 79.4 | 143.6 | 143.6–143.9 |
| 256 | RDMA via `ruapcd` | 2,686,531 | 2,685,708–2,713,824 | 93.7 | 151.3 | 149.9–151.9 |

With one outstanding call, HTTP/2 p99 reached 108.2 µs in the third run.
That run also had the lowest HTTP/2 rate at this concurrency. All three
runs passed reply verification.

## 1 MiB remote memory

Each of 16 coroutines reuses a 1 MiB client buffer. Timing includes server
allocation, write pattern generation and per-call checks.

- **Read** moves data from client to server. The client compares the CRC32C
  returned by the server with a precomputed value.
- **Write** moves a new pattern from server to client. The client checks
  the length of its [owned destination buffer](remote-memory.md#ownership-and-recovery)
  and compares its CRC32C with the server's.

| Operation | Transport | MiB/s | Range (MiB/s) | p50 (µs) | p99 (µs) | p99 range (µs) |
|---|---|---:|---:|---:|---:|---:|
| Read | TCP | 4,235.3 | 4,042.6–4,302.6 | 3,774.5 | 4,268.0 | 4,184.1–4,444.2 |
| Read | WebSocket | 2,616.7 | 2,615.7–2,635.3 | 6,033.4 | 9,986.0 | 9,969.7–10,313.7 |
| Read | HTTP/2 | 1,732.3 | 1,723.1–1,774.6 | 9,207.8 | 10,395.6 | 10,133.5–10,485.8 |
| Read | Direct RDMA | 22,646.5 | 22,646.4–22,646.6 | 698.9 | 935.4 | 910.3–945.2 |
| Read | RDMA via `ruapcd` | 22,646.3 | 22,646.1–22,646.5 | 700.4 | 914.4 | 905.2–932.9 |
| Write | TCP | 3,978.6 | 3,727.0–4,231.8 | 4,010.0 | 4,714.5 | 4,276.2–4,804.6 |
| Write | WebSocket | 2,718.9 | 2,629.6–2,902.2 | 5,787.6 | 6,524.9 | 6,086.7–7,450.6 |
| Write | HTTP/2 | 2,141.5 | 2,116.4–2,175.1 | 7,483.4 | 8,601.6 | 8,585.2–8,749.1 |
| Write | Direct RDMA | 22,646.7 | 22,646.4–22,646.9 | 698.9 | 989.7 | 980.0–1,006.6 |
| Write | RDMA via `ruapcd` | 22,646.5 | 22,646.3–22,646.9 | 699.4 | 995.8 | 993.3–1,001.0 |

MiB/s counts the application payload once per successful call. Both RDMA
operations use READ at the receiving end. The [default port limit](rdma-capacity.md#nic-limits)
caps sustained payload throughput in each direction at 95% of link speed,
about 22,650 MiB/s here. We did not measure uncapped throughput.

## Measurement checks

Before sampling, we ran each binary with `--build-features` and
`_RJEM_MALLOC_CONF=stats_print:true` on its test host. All three printed
jemalloc statistics. We left `_RJEM_MALLOC_CONF` unset during the runs.

After two seconds of warmup, each client issued measured calls for five
seconds. The [measured duration](../ruapc-demo/README.md#load-testing)
includes time to finish outstanding calls.

All 60 clients passed warmup and verified **119,000,942 measured calls
with zero failures**. We matched all 96 queue pairs (QPs) to server
activations by `attempt_id`, four per RDMA sample.

When a direct client or `ruapcd` exits, its QPs become invalid. A subsequent
server send can exhaust its retries. The server logged one expected
`IBV_WC_RETRY_EXC_ERR` per QP, 15.7–17.9 seconds after the corresponding
client reported its results. There were no other warnings or errors.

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
| Build | Rust 1.101.0, release profile, `--no-default-features --features rdma,jemalloc` |
| Allocator | jemalloc 5.4.0 via `tikv-jemallocator` 0.8.0, default runtime settings |
| Server, stream clients and direct RDMA client | 22 Tokio workers each. The unified server stayed up throughout the run. |
| Managed client | One application on CPUs 20–27 with 8 Tokio workers. [`ruapcd`](rdma-manager.md#tuning-small-rpcs) on CPUs 0–19 with 16 Tokio workers, 8 data workers and 12 IPC lanes. |

All cases used MessagePack and one server IP. Each process set
`buffer_pool_memory` to 1 GiB. The daemon applies
[separate budgets](rdma-manager.md#capacity) for transport, staging and replies.
Each stream client used one connection. HTTP/2 used the
[typed bidirectional stream](../ruapc-demo/README.md#http-and-openapi).
Both RDMA modes used TCP bootstrap, four CQ pollers, 16 dispatch tasks
and eight posted receives per QP. With one eligible server NIC, the direct
client's [minimum of four QPs per peer](rdma-connection.md#connection-targets)
matched the daemon's target of four per remote NIC. In managed runs, one
application shared the client CPU budget with the daemon.

## Reproduce the measurements

Use a fresh worktree at the measured revision to avoid carrying over an
ignored `Cargo.lock` from another version. Install the
[RDMA prerequisites](../ruapc-rdma/README.md#requirements-and-discovery)
and build once from the workspace root. If you have the original `Cargo.lock`,
copy it there first. A fresh resolution can change dependencies.
The lockfile SHA-256 for this build was
`6a4c80349d1d83dca856249f10dce8b85121499be7ab3569a352ac671fe304aa`.

```bash
set -euo pipefail
test -f Cargo.lock || cargo generate-lockfile
cargo build --locked --release -p ruapc -p ruapc-demo \
  --no-default-features --features rdma,jemalloc --bins
sha256sum Cargo.lock
for bin in server client ruapcd; do
  features=$("target/release/$bin" --build-features)
  printf '%s\n' "$bin" "$features"
  package=ruapc-demo
  if [[ $bin == ruapcd ]]; then package=ruapc; fi
  grep -Fxq "$package/jemalloc" <<<"$features"
  grep -Fxq "$package/rdma" <<<"$features"
  [[ $features != */metrics* ]]
done
```

The check uses each binary's own package features because the demo
binaries select their allocator independently of the linked `ruapc` library.

Both hosts need Bash, `numactl` and enough locked memory for RDMA. Copy
`target/release/server` to the server host. Copy `client` and `ruapcd` from
the same build plus [`ruapcd-throughput.json`](https://github.com/SF-Zhou/ruapc/blob/bbb34a1a4d17bce43c6ed90d2e2e6b285a57dd67/ruapc-demo/ruapcd-throughput.json)
from the measured revision to the client host.

The commands below retain the measured revision's numeric arguments.
For a current build, use the [current daemon configuration](../ruapc-demo/ruapcd-throughput.json)
and specify [explicit units](configuration.md) with `--pool-mem 1GiB`,
`--poll-spin 50us`, `--duration 7s --warmup 2s` and either
`--payload-size 16B` or `--buffer-size 1MiB`.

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
out=$(mktemp -d)
echo "Logs in $out"
RUST_LOG=info,ruapc::rdma::rdma_socket_pool::accept=debug \
  numactl -C 0-27 -m 0 ./server "$addr" --listen-mode unified \
  --worker-threads 22 --pool-mem-mb 1024 "${rdma[@]}" >"$out/server.log" 2>&1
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
      route=(--ruapcd "$log.sock") ;;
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

- Before each release, verify jemalloc is enabled and metrics are disabled
  in all three binaries. Run all 60 samples on the candidate revision.
  Record the build features, lockfile hash and placement. Keep the workloads,
  warmup, concurrency and transport order consistent across releases.
- Keep raw logs and build inputs in a private directory outside version control.
  Publish hardware specifications and refer to machines by role. Omit hostnames,
  internal addresses, device identifiers and local paths from the report.
- Check client exit codes, including warmup failures. Match each direct
  client or daemon's four connections to server preparations and activations
  by `attempt_id`. Check that each client's `remote_qp` matches the server's
  `local_qp`. Attribute completion warnings by `conn_id` and `local_qp`,
  and flow stalls by QP number and time. Compare timestamps with the end
  of each sample. Report failures and skipped cases.
- For each row take the median of the three `req/s` or `MiB/s` readings,
  and the median of each percentile separately. Update the revision,
  configuration, tables and [website summary](../site/index.html) together.
  Use [paired comparisons](benchmark.md#comparing-results) to evaluate a change.
