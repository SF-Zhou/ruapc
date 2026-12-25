# Two-host benchmark results

On 2026-12-25 (UTC) we measured RuaPC 0.2.0-alpha.11 at
[`f8ac4c8`](https://github.com/SF-Zhou/ruapc/commit/f8ac4c8588ea3ddf46ef5b03148fe14e2c3e9013)
on two physical hosts over 200 Gb/s Ethernet. We disabled `metrics` in the
server, client and `ruapcd`.

With one call at a time, a 16 B echo over direct RDMA took **19.9 µs at p50**.
At 256 concurrent calls, the client completed **2.83 million RPC/s**
directly and **2.54 million RPC/s** through `ruapcd`. Both modes delivered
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
| 1 | TCP | 32,301 | 31,987–32,313 | 30.8 | 34.1 | 33.7–34.4 |
| 1 | WebSocket | 21,503 | 21,415–21,579 | 46.4 | 54.5 | 54.2–54.6 |
| 1 | HTTP/2 | 25,496 | 25,276–25,841 | 38.9 | 42.9 | 41.8–44.0 |
| 1 | Direct RDMA | 47,781 | 46,242–48,471 | 19.9 | 29.2 | 28.8–30.2 |
| 1 | RDMA via `ruapcd` | 42,411 | 42,371–42,603 | 23.7 | 31.9 | 31.9–31.9 |
| 256 | TCP | 457,518 | 436,554–461,036 | 523.0 | 972.3 | 960.0–1,017.9 |
| 256 | WebSocket | 418,832 | 416,449–426,681 | 572.9 | 1,060.9 | 1,050.6–1,080.3 |
| 256 | HTTP/2 | 362,585 | 361,958–366,498 | 663.0 | 1,254.4 | 1,224.7–1,254.4 |
| 256 | Direct RDMA | 2,831,270 | 2,824,244–2,832,669 | 87.6 | 160.6 | 160.5–160.9 |
| 256 | RDMA via `ruapcd` | 2,544,837 | 2,544,391–2,555,923 | 98.7 | 161.3 | 160.5–162.0 |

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
| Read | TCP | 4,134.6 | 4,010.3–4,161.6 | 3,868.7 | 4,345.9 | 4,313.1–4,464.6 |
| Read | WebSocket | 2,488.4 | 2,440.6–2,585.0 | 6,352.9 | 10,723.3 | 10,305.5–10,838.0 |
| Read | HTTP/2 | 1,790.5 | 1,764.9–1,830.3 | 8,921.1 | 10,149.9 | 9,928.7–10,395.6 |
| Read | Direct RDMA | 22,643.1 | 22,642.8–22,646.4 | 699.4 | 915.5 | 846.8–979.5 |
| Read | RDMA via `ruapcd` | 22,646.6 | 22,646.4–22,647.2 | 700.4 | 905.7 | 898.0–921.6 |
| Write | TCP | 3,892.0 | 3,833.9–4,082.6 | 4,108.3 | 4,616.2 | 4,509.7–4,706.3 |
| Write | WebSocket | 2,776.2 | 2,751.8–2,796.0 | 5,705.7 | 6,266.9 | 6,250.5–7,278.6 |
| Write | HTTP/2 | 1,923.6 | 1,849.3–1,949.4 | 8,286.2 | 10,321.9 | 10,125.3–10,625.0 |
| Write | Direct RDMA | 22,646.3 | 22,646.3–22,646.6 | 699.4 | 985.1 | 973.8–986.1 |
| Write | RDMA via `ruapcd` | 22,646.7 | 22,646.5–22,646.8 | 699.9 | 984.6 | 974.3–1,018.9 |

MiB/s counts the application payload once per successful call. Both RDMA
operations use READ at the receiving end. The [default port limit](rdma-capacity.md#nic-limits)
caps sustained payload throughput in each direction at 95% of link speed,
about 22,650 MiB/s here. We did not measure uncapped throughput.

## Measurement checks

After two seconds of warmup, each client issued measured calls for five
seconds. The [measured duration](../ruapc-demo/README.md#load-testing)
includes time to finish outstanding calls.

All 60 clients passed warmup and verified **103,376,731 measured calls
with zero failures**. We matched all 96 queue pairs (QPs) to server
activations by `attempt_id`, four per RDMA sample.

When a direct client or `ruapcd` exits, its QPs become invalid. A subsequent
server send can exhaust its retries. The server logged one expected
`IBV_WC_RETRY_EXC_ERR` per QP, 13–18 seconds after the corresponding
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
| Build | Rust 1.100.1, release profile, system allocator, `--no-default-features --features rdma` |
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
`c956eed61737c7739b146286c2329cc984cb53666edce3d4deec9ad83b7d226b`.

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
