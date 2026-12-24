# RuaPC examples

This unpublished crate demonstrates service registration, typed calls and
echo/read/write workloads. Run the commands below from the workspace root.
TCP, WebSocket and HTTP need neither RDMA libraries nor a device in the default
build.

| Binary | Purpose |
|---|---|
| `server` | Hosts `EchoService`, `GreetService` and `MemBenchService`. |
| `client` | Makes individual calls or runs fixed-concurrency echo/read/write workloads. |

Both binaries enable `metrics` by default. Set the [collector environment
variables](../docs/metrics.md#collector-export) in each process you want to
monitor. A one-shot client flushes its metrics before returning.

## Quick start

Start a server, then run the client in a second terminal:

```bash
cargo run -p ruapc-demo --release --bin server -- 127.0.0.1:8000
```

```bash
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 --value Alice
```

The default client calls both `echo` and `greet`. The default server uses
`--listen-mode unified`, so the same port also accepts WebSocket and HTTP:

```bash
cargo run -p ruapc-demo --release --bin client -- ws://127.0.0.1:8000
cargo run -p ruapc-demo --release --bin client -- http://127.0.0.1:8000
```

The client takes one endpoint: one scheme and one or more equivalent server
addresses, for example `tcp://127.0.0.1:8000` or
`tcp://[::1]:8000,[::1]:8001`. TCP, WS, HTTP and RDMA all support groups;
RDMA uses `tcp+rdma://`, `ws+rdma://` or `http+rdma://`:

```bash
# Replace both addresses with addresses served by the same server State.
cargo run -p ruapc-demo --release --bin client -- 'tcp://192.0.2.10:8000,192.0.2.11:8000'
```

Addresses are sorted and deduplicated. A group has one endpoint scheme,
including the RDMA bootstrap transport; separate endpoint arguments or mixed
schemes inside a group are rejected. See
[endpoint identity and address fallback](../docs/endpoints.md) for the same-server
contract, independent overlapping groups and canonical string format.

Use `--listen-mode tcp`, `ws` or `http` on the server to select one protocol, or
combine them with `|`, for example `--listen-mode 'tcp|http'`. Names are
case-insensitive; quote combinations to protect `|` from the shell.
`unified` is the alias for `tcp|http|ws`. See
[listener modes](../docs/endpoints.md#listener-modes) for HTTP and WebSocket
exposure rules.
The server stops and joins its background tasks on Ctrl-C. RPC, setup and
workload failures make the client exit with a nonzero status.

The demo client uses JSON by default. Add `--use-msgpack` to select MessagePack
payloads on any typed transport; no server change is needed. This is a demo CLI
default: the library's `Client::default()` uses MessagePack.

## HTTP and OpenAPI

An ordinary HTTP caller can invoke registered methods with JSON when the server
enables `http`, either alone or in a combination (`unified` is the demo default):

```bash
curl -s -H 'content-type: application/json' -H 'X-RuaPC-Timeout-Ms: 1500' \
  -d '"hello HTTP"' \
  http://127.0.0.1:8000/EchoService/echo
# {"Ok":"hello HTTP"}

curl -s http://127.0.0.1:8000/openapi.json
```

Open `http://127.0.0.1:8000/rapidoc` for interactive documentation or fetch
`http://127.0.0.1:8000/openapi.json` for the schema of every registered method,
including built-ins. `Request(String)` serializes as a JSON string, which is why
the echo request body is `"hello HTTP"`.

The optional `X-RuaPC-Timeout-Ms` header sets the server's
[unary HTTP response timeout](../docs/builtin-services.md#unary-http-response-timeout).

With an RDMA-enabled server and an initialized RDMA pool, discover its devices
through the same HTTP listener:

```bash
curl -s -H 'content-type: application/json' -d 'null' \
  http://127.0.0.1:8000/RdmaService/discover
```

The `()` request body is JSON `null`. Other built-ins can require live request
attachments or an RDMA connection; their presence in OpenAPI does not remove
those prerequisites. See the [built-in method catalog](../docs/builtin-services.md).

To mount HTTP endpoints below a prefix, set the same base path on both peers:

```bash
# Server terminal:
cargo run -p ruapc-demo --release --bin server -- 127.0.0.1:8000 --http-base-path /api/v1
# Client terminal:
cargo run -p ruapc-demo --release --bin client -- http://127.0.0.1:8000 --http-base-path /api/v1
```

The routes then include `/api/v1/EchoService/echo`,
`/api/v1/openapi.json` and `/api/v1/rapidoc`.
Pass the prefix separately from the `http://address[,address...]` endpoint.
This group form is a RuaPC endpoint string; ordinary HTTP callers still use
a single-address URL.
RuaPC's typed HTTP client connects to the HTTP/2 bidirectional stream at
`/api/v1/_rpc`, which supports reverse RPC and remote memory. Ordinary HTTP
POST calls do not support reverse RPC.

## Remote read/write

With the same server running, select `--rpc read` or `--rpc write`:

```bash
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 --rpc read --buffer-size 1048576
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 --rpc write --buffer-size 1048576
```

`read` attaches an immutable client source, asks the server to read it and checks
the returned CRC32C. `write` supplies client destinations, asks the server to fill
them and checks their CRC32C against the response. `--rpc write-lent` also checks
the CRC32C and verifies that `with_write_buffer_mut` returns the original address
and length to the caller. `--buffer-size` accepts 0 through 67108864 bytes
(64 MiB), inclusive. All three workloads work with TCP, WebSocket, typed HTTP
and RDMA.

[`client.rs`](src/bin/client.rs) shows how to allocate buffers, set their logical
lengths and reuse them across calls; see the [remote-memory API guide](../docs/remote-memory.md)
for attachments and logical copy spaces. Read attachments borrow immutable sources.
`BufferReply` reports destination availability explicitly; destinations are
unavailable only while an RDMA READ still owns them when the call ends.
The borrowing request future validates successful reads after READ completion,
but source reuse does
not wait for remote DMA. Readable destinations from a failed transfer are not
valid results. See [read validation and recovery](../docs/safe-boundaries.md#application-read-source-validation-and-recovery)
for the borrowing-future/request-ID conditions and the separate `remote_write`
completion path.

## Load testing

`--stress` reports periodic request rates and failure counts. `--bench` additionally
records successful-call latency and reports mean, min, max and percentiles.
The modes are mutually exclusive and use the same workload implementation.

```bash
# Fixed-concurrency load with no warmup
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --stress --coroutines 128 --secs 10

# Serial echo latency with a 16-byte payload
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --bench --coroutines 1 --payload-size 16 --secs 10 --warmup-secs 2

# Target 20,000 requests per second with up to 32 simultaneous calls
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --bench --offered-rps 20000 --coroutines 32 --payload-size 16 --secs 10 --warmup-secs 2

# Verified 1 MiB writes into client buffers
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --bench --rpc write --buffer-size 1048576 --coroutines 32 --secs 10 --warmup-secs 2
```

`--secs` includes warmup. The benchmark examples request 2 seconds of warmup
and 8 seconds of measurement. In bench mode it must exceed `--warmup-secs`.
Stress mode has no warmup. By default each coroutine issues its next call as
soon as its current one completes. Requests enter warmup or measurement by
their start time. In-flight
calls can finish after `--secs` and still contribute to the result. The final
`measured` duration includes this tail and excludes warmup. Throughput divides
successful measured calls by that duration.
Warmup calls are excluded from reported counts and latency, but any failed
call, including one during warmup, makes the final exit status nonzero.

With `--bench --offered-rps N`, one process schedules N arrivals per second
on a fixed timeline and distributes them round-robin across its coroutines.
Warmup and latency use the **scheduled arrival**. A late coroutine takes
only its latest due arrival and skips any earlier missed turns. The client
stops issuing at the end of the window. The `arrivals` line reports the
scheduled count, unissued arrivals and P99 delay before dispatch. Unissued
arrivals never called the service and contribute no latency sample. Check
them alongside throughput and latency under overload. Pacing yields to
Tokio near each deadline and costs CPU. Compare paced runs at the same
rate and concurrency.

Echo uses `--value` for individual calls and stress, and a generated string of
`--payload-size` bytes for bench. Read/write use `--buffer-size` per coroutine.
Load workers verify echo contents or CRC32C on every call; the default one-shot
echo/greet command only prints responses. Read/write MiB/s counts successful
logical payload bytes. See the [measurement guide](../docs/benchmark.md#demo-measurements)
for timing boundaries and the [two-host results](../docs/benchmark-results.md)
for measured latency and throughput across all four transports and `ruapcd`.

## Configuration and RDMA

The binaries' `--help` output is the reference for option defaults:

```bash
cargo run -p ruapc-demo --bin server -- --help
cargo run -p ruapc-demo --bin client -- --help
```

Server and client share `--worker-threads` (0 selects Tokio's CPU-based
default) and `--pool-mem-mb` (0 selects the library buffer-pool limit).
`RUST_LOG` controls tracing, with `info` as the fallback. The examples use
the system allocator. Size the pool for all workers' attachments plus transport
and server transfer buffers, accounting for the pool's
[size classes and backing blocks](../ruapc-bufpool/README.md#allocation).
Workload preparation fails if its buffers cannot be allocated.

On 64-bit Linux, pass `--pool-thp` to the client or server to request
transparent huge pages in that process. The option defaults to off.
For managed clients it also covers the client's
[shared mappings](../docs/rdma-manager.md#transparent-huge-pages).
To enable hints in `ruapcd`, set `"buffer_pool_thp": true` in its JSON configuration.

Direct RDMA connections require the `rdma` Cargo feature, a C compiler, `pkg-config`,
libclang and the libibverbs development package. At runtime it needs an active RDMA
device and sufficient locked-memory allowance. See
[CONTRIBUTING.md](../CONTRIBUTING.md#rdma-tests) for Soft-RoCE setup.

```bash
# In both terminals, increase the locked-memory limit if needed:
sudo prlimit --pid $$ -l=unlimited

# Server terminal; replace mlx5_0 with an available local device:
cargo run -p ruapc-demo --release --features rdma --bin server -- \
  0.0.0.0:8000 --listen-mode unified --rdma-devices mlx5_0

# Client terminal; use the server's bootstrap IP and a local device name:
cargo run -p ruapc-demo --release --features rdma --bin client -- \
  tcp+rdma://127.0.0.1:8000 --rdma-devices mlx5_0
```

With the feature enabled, `server` initializes RDMA by default. Its listener
mode must include the bootstrap transport named by the client endpoint: `tcp`,
`ws` or `http`; `unified` includes all three. Add `--no-rdma` to run that build
without opening RDMA devices, including with a dedicated HTTP or WebSocket
listener:

```bash
cargo run -p ruapc-demo --features rdma --bin server -- --no-rdma --listen-mode http
```

`--no-rdma` is available only in RDMA-enabled server builds. Use
`--features rdma` on `ruapc-demo` for direct RDMA. If another workspace
member enables `ruapc/rdma` alone, the demo still starts without opening
devices. The client enables direct RDMA only for a `<bootstrap>+rdma://`
endpoint. A Linux client without the feature can use these endpoints
through `ruapcd`.

The direct client targets one connection per eligible server NIC by default.
With two eligible server NICs, `--conns-per-remote-nic 2` targets four
connections in one session. The client distributes them across its available
NICs. `--conns-per-peer` sets a separate minimum for the total. For example,
adding `--conns-per-peer 5` raises that target to five. Set
`--conns-per-remote-nic 0` to use only the total.

For two independent networks, use `--rdma-subnets` on the client to require
both ends of each path to belong to the same connectivity domain. Separate
domains with semicolons and CIDRs within one domain with commas. Replace the
example addresses and local device names on each host. Omit `--rdma-devices`
for automatic local device selection.

```bash
# Server
cargo run -p ruapc-demo --release --features rdma --bin server -- \
  192.0.2.10:8000 --rdma-devices mlx5_0,mlx5_1

# Client
cargo run -p ruapc-demo --release --features rdma --bin client -- \
  tcp+rdma://192.0.2.10:8000 --rdma-devices mlx5_0,mlx5_1 \
  --rdma-subnets '192.0.2.0/24;198.51.100.0/24' --conns-per-remote-nic 2 \
  --bench --coroutines 8 --secs 5 --warmup-secs 1
```

Feature-enabled builds also expose `--poll-threads`, `--poll-spin-us`,
`--dispatch-workers`, `--recv-queue-len` and `--traffic-class`.
Inspect `--help` with `--features rdma` for their defaults.
See [RDMA connection setup](../docs/rdma-connection.md) for path selection and
configuration details.

### Running a client through ruapcd

Keep the RDMA server running. On Linux, start one local manager before the
client processes and keep it running until they exit. Select the device on
the manager. Use a private directory shared only with trusted clients.
See [the manager guide](../docs/rdma-manager.md) for container setup, memory
ownership and process lifetime.

```bash
mkdir -p -m 700 "$HOME"/.ruapc-demo
printf '%s\n' '{"rdma":{"path":{"device_filter":["mlx5_0"]}}}' >"$HOME"/.ruapc-demo/daemon.json
cargo run --release -p ruapc --features rdma --bin ruapcd -- \
  --sock "$HOME"/.ruapc-demo/control.sock --config "$HOME"/.ruapc-demo/daemon.json
```

In another terminal, pass the socket path as `--rdma-manager-sock`. This sets
`SocketPoolConfig::rdma_manager_sock`. The client uses the same endpoint, typed
calls and buffers allocated through `ctx.state.buffer_pool` as the direct example.
The client can use the default build without libibverbs.
The demo passes this option directly to the pool. A plain TCP, WebSocket
or HTTP endpoint still uses its normal transport with this pool.

```bash
cargo run --release -p ruapc-demo --bin client -- tcp+rdma://127.0.0.1:8000 \
  --rdma-manager-sock "$HOME"/.ruapc-demo/control.sock --rpc write-lent --buffer-size 1048576
```

Add `--pool-mem-mb 10240 --pool-preallocate` to allocate and register a
10 GiB application pool during client setup. Check the
[application memory requirements](../docs/rdma-manager.md#application-memory)
before launching the client. Without `--pool-preallocate` the pool grows
on demand.

### Comparing direct and managed RDMA

For small echo calls, start with the [four-QP example](ruapcd-throughput.json).
For mixed workloads, try the [eight-QP example](ruapcd-mixed.json).
Set the device filter to match your host. The manager sets
`rdma.peers.connections_per_remote_nic` for all its SDKs. These examples
assume one eligible remote NIC.

Run [bench_rdma.py](bench_rdma.py) from the workspace root on one Linux RDMA
host with Python 3, `numactl` and access to the child processes' `/proc` files.
Choose a fresh output directory and consecutive logical CPUs on the device's
NUMA node starting at `--cpu-base`. The script assigns `--cores-per-process`
CPUs (default 4) each to the server, manager and up to four client processes,
in that order. A single-client case therefore needs 12 CPUs at the defaults,
and a four-client case needs 24. The manager's CPUs stay unused in direct runs.

```bash
cargo build --release -p ruapc -p ruapc-demo --features rdma --bins
python3 ruapc-demo/bench_rdma.py --device mlx5_0 --numa-node 0 --cpu-base 0 \
  --output target/managed-bench/run1 --rounds 3 --warmup 1 --seconds 2
```

Each trial starts fresh processes with MessagePack payloads and the same
release client binary. The script alternates the order of direct and managed
runs each round. `--seconds` specifies the measurement window after warmup.
The manager uses a 1 GiB pool setting for its own storage. Each client
sizes its application pool independently (default 256 MiB).

Before the first trial, the script saves each participating binary's SHA-256
and enabled Cargo features in `manifest.json`. Run `client --build-features`,
`server --build-features` or `ruapcd --build-features` to inspect them directly.
The demo reports `ruapc-demo/` and `ruapc/` features separately because Cargo
can enable extra features in the linked library. The manifest records `null`
for older binaries that reject this option and `[]` for a build with no features.

Use repeated `--case` arguments for a subset. For example, compare 16-byte
echo calls at 256 and 2048 coroutines in one process, then 256 coroutines
in each of four processes.

```bash
python3 ruapc-demo/bench_rdma.py --device mlx5_0 --numa-node 0 --cpu-base 0 \
  --output target/managed-bench/run2 --cores-per-process 4 --worker-threads 3 \
  --conns-per-remote-nic 4 --manager-lanes 2 --poll-threads 2 --dispatch-workers 32 \
  --recv-queue-len 16 --case echo16-c256 --case echo16-c2048 --case echo16-p4-c256
```

- `--conns-per-remote-nic` and `--conns-per-peer` set the same targets for
  direct clients and for the shared manager. This script selects one NIC
  on each side. With four clients, the example targets 16 QPs in direct
  mode and 4 in managed mode.
- `--manager-lanes` sets the top-level `rdma_manager_lanes` field in
  `daemon.json`. Choose 1–16 submission/completion ring pairs between each
  client and the manager. Omitting the option or passing 0 lets `ruapcd` choose.
- `--manager-workers` sets `rdma_manager_workers`. Choose 1–64 data workers
  shared by all clients or 0 for [automatic placement](../docs/rdma-manager.md#data-workers).
  Use `--daemon-workers` to set the number of Tokio threads independently.
- `--offered-rps` schedules the same arrival rate **per client process**.
  The script checks the arrival counts against the verified calls in each
  process. Its CSV and summary include total `offered`, total `unissued`
  and the largest process P99 dispatch delay in `delay_p99_us`.
- `--worker-threads` selects Tokio workers per process (default 3).
  Use `--sdk-workers` and `--daemon-workers` to tune the managed client and
  daemon independently. For a larger host see the [small RPC configuration](../docs/rdma-manager.md#tuning-small-rpcs).
  The server, direct clients and manager share the same settings for
  `--poll-threads` (up to 1 CQ poll thread per device by default),
  `--poll-spin-us` (50 µs), `--dispatch-workers` (32 tasks) and
  `--recv-queue-len` (8 posted receives per connection, range 2–64).

`echo16-p4` runs four clients with eight coroutines each. `mixed-p4` runs echo,
read, write and write-lent in separate processes with four coroutines each.

The summary shows median throughput, its range and median latency percentiles
across rounds. For simultaneous processes, each trial sums the individual
rates and takes the largest per-process value for each percentile. Client
measurement windows start independently. Consult the individual logs for the
per-method rates and latency distributions. CRC32C verification and server
write-pattern generation contribute to measured time.

`results.csv` also records server-side RDMA connection activations and sums
client resource usage including the manager. `Pss` and `VmPin` are Linux
proportional resident memory and pinned memory snapshots in KiB.
`cpu_cores` estimates user plus kernel CPU time per elapsed second in the
middle half of the measurement window. Each trial saves commands, logs and
per-process resources, listing the manager first when present. A failed
request, missing RDMA activation or unexpected client-side ownership of a
verbs device fails the run.

### Checking managed client recovery

To check recovery over a longer run, use [soak_manager.py](benchmarks/soak_manager.py)
with the default metrics feature and a fresh output directory. Reserve seven
CPU groups on the selected NUMA node (28 consecutive CPUs at the defaults).
The following example runs for a day. Choose an interval that leaves time
for process startup and cleanup.

```bash
python3 -B ruapc-demo/benchmarks/soak_manager.py --device mlx5_0 --numa-node 0 \
  --cpu-base 0 --seconds 86400 --interval 30 --output target/managed-bench/soak1
```

Four SDKs run echo, read, write and write-lent. Each wave starts a fifth
SDK, waits for active transfers and sends that child `SIGKILL`. The runner
checks the surviving SDKs for progress and successful calls, tracks daemon
file descriptors and checks for idle arena and READ credit recovery at exit.
Inspect `samples.jsonl` for snapshots, process CPU time and total CPU time
used in the server and daemon CPU sets. `summary.json` includes completed and
skipped waves. The runner skips missed start times to avoid bursts.

## Source layout and validation

| Source | Responsibility |
|---|---|
| [`src/lib.rs`](src/lib.rs) | Shared service contracts, request types, CRC and pattern helpers. |
| [`src/app.rs`](src/app.rs) | Tracing, Tokio runtime and shared pool/RDMA CLI configuration. |
| [`src/test_support.rs`](src/test_support.rs) | Integration-test process fixtures, enabled by the internal `test-support` feature. |
| [`src/bin/server.rs`](src/bin/server.rs) | Private service implementation, registration, listener setup and shutdown. |
| [`src/bin/client.rs`](src/bin/client.rs) | CLI validation, individual calls, echo/read/write buffer reuse and verification, and load reporting. |
| [`tests/`](tests/) | Server process lifecycle, stream RPC contracts, CLI failures and workload verification. |

For local checks without enabling RDMA:

```bash
cargo fmt --all -- --check
cargo clippy -p ruapc-demo --all-targets -- -D warnings
cargo test -p ruapc-demo
```

With the RDMA build prerequisites installed, also check the feature-enabled
build. The integration tests use stream transports and start the server with
`--no-rdma`, so these checks do not need an RDMA device:

```bash
cargo test -p ruapc-demo --all-features
cargo clippy -p ruapc-demo --all-targets --all-features -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc -p ruapc-demo --all-features --no-deps
```

Exercise the client/server commands above with TCP, WebSocket and HTTP.
Use the RDMA commands on a configured device to validate that transport.
Use the [workspace validation commands](../CONTRIBUTING.md) for all-feature
tests and documentation checks.
