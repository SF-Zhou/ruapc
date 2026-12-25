# Two-host benchmark results

On 2026-12-20 we measured RuaPC [`b8ff2be`](https://github.com/SF-Zhou/ruapc/commit/b8ff2be809b1bf75c655d1db603deb95e19bd82f)
with one client and one server on separate machines over 200 Gb/s Ethernet.

With direct RDMA, a 16 B echo took **21.6 µs at p50** with one call at a
time. At 256 concurrent calls the client completed **2.68 million RPC/s**
directly and **2.33 million RPC/s** through `ruapcd`. Both modes transferred
about **190 Gb/s** of verified payload in the 1 MiB read and write tests.

Each row summarizes **three runs** of the [demo client](../ruapc-demo/README.md#load-testing).
Rates and latency percentiles are medians of the three per-run values.
Ranges show the minimum and maximum across runs. Each coroutine waits for
its reply before making another call, so latency depends on concurrency.

## 16 B echo

The server returns the same 16-byte string. The client checks each reply.
One coroutine measures round-trip latency with one outstanding call. At 256
coroutines the rate counts completed RPCs across the whole client process.

| Coroutines | Transport | RPC/s | Range (RPC/s) | p50 (µs) | p99 (µs) | p99 range (µs) |
|---:|---|---:|---:|---:|---:|---:|
| 1 | TCP | 31,710 | 30,568–31,818 | 31.4 | 34.5 | 34.2–64.8 |
| 1 | WebSocket | 21,164 | 20,757–21,274 | 46.9 | 55.4 | 55.1–56.3 |
| 1 | HTTP/2 | 25,001 | 13,638–25,196 | 39.8 | 43.2 | 43.1–112.0 |
| 1 | Direct RDMA | 46,375 | 46,200–48,903 | 21.6 | 30.0 | 28.4–30.3 |
| 1 | RDMA via `ruapcd` | 43,111 | 42,086–43,380 | 22.5 | 31.4 | 31.1–32.4 |
| 256 | TCP | 436,874 | 423,687–441,810 | 551.9 | 1,008.1 | 998.4–1,042.9 |
| 256 | WebSocket | 413,610 | 403,277–415,210 | 582.1 | 1,088.5 | 1,067.0–1,102.8 |
| 256 | HTTP/2 | 360,425 | 360,250–366,403 | 662.5 | 1,230.8 | 1,226.8–1,270.8 |
| 256 | Direct RDMA | 2,680,970 | 2,650,151–2,683,377 | 92.3 | 172.8 | 171.4–173.6 |
| 256 | RDMA via `ruapcd` | 2,330,839 | 2,323,120–2,371,636 | 107.2 | 181.9 | 177.7–182.3 |

Serial HTTP/2 showed the widest spread in latency. Its p50 was 39.5,
39.8 and 104.6 µs in successive runs. The table includes all three.

## 1 MiB remote memory

Each of 16 coroutines reuses a 1 MiB client buffer. **Read** moves data from
client to server. The server computes CRC32C and the client checks it against
a precomputed value. **Write** moves data from server to client. The server
generates a new pattern and both ends compute CRC32C. Timing includes server
allocation, data generation for writes and all per-call checks.

| Operation | Transport | MiB/s | Range (MiB/s) | p50 (µs) | p99 (µs) | p99 range (µs) |
|---|---|---:|---:|---:|---:|---:|
| Read | TCP | 4,090.5 | 3,971.4–4,163.4 | 3,909.6 | 4,386.8 | 4,337.7–4,505.6 |
| Read | WebSocket | 2,502.2 | 2,488.1–2,579.7 | 6,307.8 | 10,502.1 | 10,297.3–10,706.9 |
| Read | HTTP/2 | 1,817.9 | 1,746.7–1,857.0 | 8,773.6 | 10,002.4 | 9,846.8–10,371.1 |
| Read | Direct RDMA | 22,647.0 | 22,646.2–22,647.3 | 702.0 | 857.6 | 837.1–927.2 |
| Read | RDMA via `ruapcd` | 22,646.5 | 22,646.5–22,647.3 | 700.4 | 942.1 | 928.3–952.8 |
| Write | TCP | 3,970.9 | 3,745.3–4,091.8 | 4,020.2 | 4,493.3 | 4,366.3–4,751.4 |
| Write | WebSocket | 2,863.3 | 2,708.6–2,869.9 | 5,541.9 | 7,041.0 | 6,459.4–7,184.4 |
| Write | HTTP/2 | 1,940.2 | 1,792.3–1,964.0 | 8,233.0 | 9,969.7 | 9,740.3–10,952.7 |
| Write | Direct RDMA | 22,646.8 | 22,646.6–22,647.0 | 698.9 | 993.3 | 988.2–993.8 |
| Write | RDMA via `ruapcd` | 22,646.6 | 22,644.0–22,646.8 | 698.9 | 991.2 | 986.6–993.8 |

MiB/s counts the application payload once per successful call. Both RDMA
operations use READ at the receiving end. The [default port limit](rdma-capacity.md#nic-limits)
admits 95% of 200 Gb/s, about 22,650 MiB/s. Both RDMA modes approached
that limit in each direction. The test did not measure uncapped throughput.

## Measurement checks

Each sample used two seconds of warmup and five seconds of measurement.
The [measured duration](benchmark.md#demo-measurements) also includes the
time to finish outstanding calls.

All 60 clients exited successfully and reported **97,399,225 measured
calls with zero RPC failures**.

The server logged a send retry warning (`IBV_WC_RETRY_EXC_ERR`) for each
of 96 queue pairs (QPs), four per RDMA sample. This is expected when the
server checks a QP after the direct client or `ruapcd` exits. The server
also logged one flow stall warning. Matching QP numbers showed all warnings
occurred 13–18 seconds after the corresponding client reported results,
sometimes during later samples.

## Test setup

The server and client ran on two physical hosts with the same configuration.

| Component | Per host |
|---|---|
| CPU | 2 × Intel Xeon Gold 5520+, 28 cores per socket, 56 physical cores and 112 hardware threads total |
| Memory | 1 TiB RAM, two NUMA nodes |
| Network | One 200 Gb/s ConnectX-7 port used for testing, Ethernet MTU 4200, RoCE v2 MTU 4096 |
| OS | Ubuntu 22.04.3 LTS, Linux 5.15.0-79-generic, x86_64 |

| Benchmark setting | Configuration |
|---|---|
| Placement | CPUs 0–27 on each host, one hardware thread on each of 28 physical cores, memory bound to the NIC's NUMA node 0 |
| Build | Rust 1.100.1, release profile, system allocator, default features including metrics plus `rdma`, no metrics recorder |
| Server, stream clients and direct RDMA client | 22 Tokio workers each. The unified server stayed up throughout the run. |
| Managed client | One application on CPUs 20–27 with 8 Tokio workers. [`ruapcd`](rdma-manager.md#tuning-small-rpcs) on CPUs 0–19 with 16 Tokio workers, 8 data workers and 12 IPC lanes. |

All cases used MessagePack, one server IP and a 1 GiB pool limit per process.
Each stream client used one connection. HTTP/2 used the
[typed bidirectional stream](../ruapc-demo/README.md#http-and-openapi).
Both RDMA modes used TCP bootstrap and four queue pairs on one NIC,
with four CQ pollers, 16 dispatch tasks and eight posted receives per queue pair.
The managed rows measure one application sharing the client CPU budget
with the daemon. Sharing among multiple applications is outside this test.

## Reproduce the measurements

Check out the revision above and build once from the workspace root with the
[RDMA prerequisites](../ruapc-rdma/README.md#requirements-and-discovery).
Copy `target/release/server` to the server host and `client`, `ruapcd` and
[`ruapcd-throughput.json`](../ruapc-demo/ruapcd-throughput.json) to the client host.
Both hosts need Bash, `numactl` and enough locked memory for RDMA.
The workspace ignores `Cargo.lock`. A fresh resolution can change dependencies.
The lockfile SHA-256 for this build was
`09e700f6eed2f10d357770c2cfc0a61be1ae72abe71f925206dfdd9be3b24c4b`.

```bash
test -f Cargo.lock || cargo generate-lockfile
cargo build --locked --release -p ruapc -p ruapc-demo --features rdma --bins
sha256sum Cargo.lock
```

The address, port and device name below are examples. In both Bash shells,
set `addr` to the server's listening address and `nic` to the local RDMA device. Choose
[CPU and memory bindings](benchmark.md#cpu-and-numa-placement) for your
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

- Keep raw logs and build inputs in a private directory outside version control.
  Publish hardware specifications and refer to machines by role. Omit hostnames,
  internal addresses, device identifiers and local paths from the report.
- Check client exit codes, including warmup failures. Match the four RDMA
  connections in each direct client or daemon log to `RDMA accepted connection activated`
  in the server log by `attempt_id`. Report failures and skipped cases.
- For each row take the median of the three `req/s` or `MiB/s` readings,
  and the median of each percentile separately. Update the revision,
  configuration and tables together. Follow the [comparison guide](benchmark.md#comparing-results)
  when testing a change.
