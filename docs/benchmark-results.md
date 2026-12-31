# Two-host benchmark results

On 2026-12-31 (UTC) we tested the RuaPC 0.2.0-alpha.13 release candidate at
[`ab060ce`](https://github.com/SF-Zhou/ruapc/commit/ab060ce358c6c4e086b847b898b1c332ddac505e)
on two physical hosts over 200 Gb/s Ethernet. The server, client and
`ruapcd` used [jemalloc](benchmark.md#allocator) with `metrics` disabled.

With one call at a time, a 16 B echo took **16.3 µs at p50** over direct
RDMA and **18.9 µs** through `ruapcd`.
At 256 concurrent calls, the client completed **3.15 million RPC/s**
directly and **2.82 million RPC/s** through `ruapcd`. Both modes delivered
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
| 1 | TCP | 31,720 | 12,953–31,868 | 31.3 | 34.9 | 34.4–103.3 |
| 1 | WebSocket | 21,438 | 21,346–21,651 | 46.5 | 54.9 | 54.2–54.9 |
| 1 | HTTP/2 | 25,703 | 25,551–25,782 | 38.7 | 42.2 | 42.0–42.5 |
| 1 | Direct RDMA | 57,158 | 56,189–57,267 | 16.3 | 27.1 | 26.5–29.3 |
| 1 | RDMA via `ruapcd` | 49,659 | 49,175–50,037 | 18.9 | 30.0 | 30.0–32.4 |
| 256 | TCP | 843,480 | 825,855–875,582 | 276.2 | 570.9 | 550.4–592.9 |
| 256 | WebSocket | 648,907 | 642,893–649,705 | 348.9 | 761.3 | 758.3–768.0 |
| 256 | HTTP/2 | 435,947 | 432,221–443,664 | 538.1 | 1,046.0 | 1,046.0–1,046.5 |
| 256 | Direct RDMA | 3,146,818 | 3,099,902–3,177,047 | 79.0 | 140.8 | 139.8–143.6 |
| 256 | RDMA via `ruapcd` | 2,819,971 | 2,812,685–2,830,496 | 89.0 | 147.2 | 146.2–147.6 |

Single-call TCP latency varied across runs. Its p50 was 98.6 µs in the
first run, 31.2 µs in the second and 31.3 µs in the third. All three runs
passed reply verification and are included in the table.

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
| Read | TCP | 4,077.2 | 4,008.4–4,131.0 | 3,921.9 | 4,472.8 | 4,431.9–4,579.3 |
| Read | WebSocket | 2,537.3 | 2,381.3–2,609.3 | 6,189.1 | 10,330.1 | 10,190.8–11,100.2 |
| Read | HTTP/2 | 1,778.9 | 1,691.0–1,785.8 | 8,945.7 | 10,281.0 | 10,149.9–10,879.0 |
| Read | Direct RDMA | 22,646.4 | 22,646.0–22,646.7 | 699.4 | 917.0 | 902.1–939.0 |
| Read | RDMA via `ruapcd` | 22,646.3 | 22,643.4–22,646.6 | 700.4 | 913.4 | 904.7–923.6 |
| Write | TCP | 3,903.1 | 3,797.9–4,193.8 | 4,098.0 | 4,608.0 | 4,390.9–4,739.1 |
| Write | WebSocket | 2,816.5 | 2,692.1–2,844.1 | 5,644.3 | 6,430.7 | 6,025.2–7,036.9 |
| Write | HTTP/2 | 2,109.5 | 2,048.1–2,136.9 | 7,598.1 | 8,765.4 | 8,691.7–9,044.0 |
| Write | Direct RDMA | 22,646.8 | 22,646.4–22,647.1 | 698.9 | 999.4 | 965.6–999.9 |
| Write | RDMA via `ruapcd` | 22,647.1 | 22,646.6–22,647.1 | 699.9 | 984.6 | 965.6–1,013.8 |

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

All 60 clients passed warmup and verified **122,768,470 measured calls
with zero failures**. We matched all 96 queue pairs (QPs) to server
activations by `attempt_id`, four per RDMA sample.

When a direct client or `ruapcd` exits, its QPs become invalid. A subsequent
server send can exhaust its retries. The server logged one expected
`IBV_WC_RETRY_EXC_ERR` per QP, 16.9–17.8 seconds after the corresponding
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
and eight posted receives per QP. Each sample used one [QoS session](rdma-connection.md#request-level-rdma-qos)
with the default service level and traffic class (both zero). With one
eligible server NIC, the direct client's [minimum of four QPs per session](rdma-connection.md#connection-targets)
matched the daemon's target of four per remote NIC. In managed runs, one
application shared the client CPU budget with the daemon.

We kept the default [per-NIC limits](rdma-capacity.md#nic-limits) of 32
outstanding READ work requests and 32 concurrent `remote_write` calls.
Peer read credits were disabled (`max_inflight_peer_reads = 0`).

## Reproduce the measurements

Use a fresh worktree at the measured revision to avoid carrying over an
ignored `Cargo.lock` from another version. Install the
[RDMA prerequisites](../ruapc-rdma/README.md#requirements-and-discovery)
and build once from the workspace root. If you have the original `Cargo.lock`,
copy it there first. A fresh resolution can change dependencies.
The lockfile SHA-256 for this build was
`996c5e22aac053eb58c14f8e1b541f3d9ffd15642bbfd4fde39835ff96df309f`.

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
the same build plus [`ruapcd-throughput.json`](https://github.com/SF-Zhou/ruapc/blob/ab060ce358c6c4e086b847b898b1c332ddac505e/ruapc-demo/ruapcd-throughput.json)
from the measured revision to the client host.

Use [explicit units](configuration.md) for durations and sizes in both the
CLI and the daemon configuration.

In both shells, replace `addr` with the server's listening address and
`nic` with the local RDMA device. Choose
[CPU and memory bindings](benchmark.md#cpu-and-numa-placement) for that
NIC and check that the IP route uses the same port.

```bash
addr=192.0.2.1:8000
nic=mlx5_0
rdma=(--rdma-devices "$nic" --conns-per-peer 4 --poll-threads 4
      --dispatch-workers 16 --recv-queue-len 8 --poll-spin 50us)
```

Start the server in the directory containing the binary.

```bash
out=$(mktemp -d)
echo "Logs in $out"
RUST_LOG=info,ruapc::rdma::rdma_socket_pool::accept=debug \
  numactl -C 0-27 -m 0 ./server "$addr" --listen-mode unified \
  --worker-threads 22 --pool-mem 1GiB "${rdma[@]}" >"$out/server.log" 2>&1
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
  local route=() size=(--buffer-size 1MiB)
  if [[ $rpc == echo ]]; then size=(--payload-size 16B); fi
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
    --worker-threads "$workers" --pool-mem 1GiB --bench --use-msgpack \
    --duration 7s --warmup 2s --rpc "$rpc" --coroutines "$count" "${size[@]}" \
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
