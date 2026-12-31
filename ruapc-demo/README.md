# RuaPC examples

This unpublished crate demonstrates service registration, typed calls and
echo/read/write workloads. Run the commands below from the workspace root.
The [default build](../ruapc/README.md#quick-start) needs a C compiler, `sh` and `make`.
TCP, WebSocket and HTTP need neither RDMA libraries nor a device.

| Binary | Purpose |
|---|---|
| `server` | Hosts `EchoService`, `GreetService` and `MemBenchService`. |
| `client` | Makes individual calls or runs verified workloads at fixed concurrency or a scheduled arrival rate. |

Both binaries enable [`jemalloc`](../docs/benchmark.md#allocator) and
`metrics` by default. Set the [collector environment
variables](../docs/metrics.md#collector-export) in each process you want to
monitor. With export enabled, even a one-shot client waits up to two seconds
to send its final batch.

## Quick start

Start the server in one terminal and run the client in another.

```bash
cargo run -p ruapc-demo --release --bin server -- 127.0.0.1:8000
```

```bash
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 --value Alice
```

The default client calls both `echo` and `greet`. The server defaults to
`--listen-mode unified`, so the same port also accepts WebSocket and HTTP.

```bash
cargo run -p ruapc-demo --release --bin client -- ws://127.0.0.1:8000
cargo run -p ruapc-demo --release --bin client -- http://127.0.0.1:8000
```

The client takes one [endpoint](../docs/endpoints.md) with a single scheme
and one or more addresses served by the same server `State`. All transports
support address groups.

```bash
# Replace both addresses with the server's actual addresses.
cargo run -p ruapc-demo --release --bin client -- 'tcp://192.0.2.10:8000,192.0.2.11:8000'
```

To restrict [listener protocols](../docs/endpoints.md#listener-modes), set
`--listen-mode` to `tcp`, `ws`, `http` or a quoted combination such as
`'tcp|http'`. Names are case-insensitive.
The server stops and joins its background tasks on Ctrl-C. RPC, setup and
workload failures make the client exit with a nonzero status.

The demo client defaults to JSON. Pass `--use-msgpack` to use the library's
default MessagePack encoding on any typed transport. The server accepts both.

In all client modes, `--max-retries N` limits [retries](../docs/endpoints.md#acquisition-and-retries)
for transient failures before transport acceptance (default 2). Use
`--max-retries 0` to observe failures on the first attempt. The pool can
still try equivalent addresses within that attempt.

The built-in [schema service](../docs/builtin-services.md#schema-discovery)
exposes the complete OpenAPI document to RPC peers, even with
`--listen-mode tcp`. Use `ruapc::fetch_openapi` from a Rust client or try
the [`ruapc` CLI](../docs/cli.md) against the same server.

```bash
cargo run -p ruapc -- tcp://127.0.0.1:8000
cargo run -p ruapc -- tcp://127.0.0.1:8000/EchoService/echo
cargo run -p ruapc -- tcp://127.0.0.1:8000/EchoService/echo call --text hello
```

## HTTP and OpenAPI

When the listener includes `http`, ordinary HTTP callers can invoke registered
methods with JSON.

```bash
curl -s -H 'content-type: application/json' -H 'X-RuaPC-Timeout-Ms: 1500' \
  -d '"hello HTTP"' \
  http://127.0.0.1:8000/EchoService/echo
# {"Ok":"hello HTTP"}

curl -s http://127.0.0.1:8000/openapi.json
```

Open `http://127.0.0.1:8000/rapidoc` for interactive documentation.
`/openapi.json` lists every registered method, including built-ins.
The echo body is a JSON string because `Request(String)` is a newtype.

The optional `X-RuaPC-Timeout-Ms` header sets the server's
[unary HTTP response timeout](../docs/builtin-services.md#unary-http-response-timeout).

With an RDMA-enabled server and an initialized RDMA pool, use the same HTTP
listener to discover devices.

```bash
curl -s -H 'content-type: application/json' -d 'null' \
  http://127.0.0.1:8000/RdmaService/discover
```

The `()` request body is JSON `null`. Some [built-ins](../docs/builtin-services.md)
require live request attachments or an RDMA connection.

To mount HTTP endpoints below a prefix, set the same base path on both peers.

```bash
# Server terminal:
cargo run -p ruapc-demo --release --bin server -- 127.0.0.1:8000 --http-base-path /api/v1
# Client terminal:
cargo run -p ruapc-demo --release --bin client -- http://127.0.0.1:8000 --http-base-path /api/v1
```

The prefix applies to `/api/v1/EchoService/echo`, `/api/v1/openapi.json`
and `/api/v1/rapidoc`. The typed client uses the bidirectional HTTP/2 stream
at `/api/v1/_rpc` for RPCs, including reverse calls and remote memory.
Ordinary HTTP POSTs use a single-address URL and cannot carry reverse calls.

## Remote read/write

With the same server running, select `--rpc read` or `--rpc write`.

```bash
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 --rpc read --buffer-size 1MiB
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 --rpc write --buffer-size 1MiB
```

`read` attaches an immutable client source, asks the server to read it and checks
the returned CRC32C. `write` supplies client destinations, asks the server to fill
them and checks their CRC32C against the response. `--rpc write-lent` also checks
the CRC32C and verifies that `with_write_buffer_mut` returns the original address
and length to the caller. `--buffer-size` accepts 0 B through 64 MiB, inclusive.
At zero bytes, the client still allocates a buffer and
sets its length to zero. The write handler replies with `ctx.sent_nothing()`.
All three workloads work with TCP, WebSocket, typed HTTP and RDMA.

[`client.rs`](src/bin/client.rs) shows [buffer attachment and reuse](../docs/remote-memory.md).
[`server.rs`](src/bin/server.rs) borrows the write source for
`remote_write_all(&source)` and builds the reply from the returned receipt.
Both directions use RDMA READ. After completion, `remote_read` validates
the source through the borrowing future. `remote_write` waits for the
client's `read_into_target` reply. After failure, source reuse can precede
remote completion and recovered bytes are invalid as transfer results. See
[read validation and recovery](../docs/safe-boundaries.md#application-read-source-validation-and-recovery).

## Load testing

Choose one load mode. `--stress` reports periodic QPS including failures
and a separate failure count. `--bench` reports latency for successful calls
in microseconds (mean, min, max and percentiles).
The optional [Echo middleware comparison](../docs/benchmark.md#echo-middleware)
covers zero, one and two client layers, request metadata and local extensions.

```bash
# Fixed-concurrency load with no warmup
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --stress --coroutines 128 --duration 10s

# Serial echo latency with a 16-byte payload
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --bench --coroutines 1 --payload-size 16B --duration 10s --warmup 2s

# Alternate sizes within each worker, including payloads on both sides of 32 bytes
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --bench --use-msgpack --coroutines 256 --payload-size 16B,32B,64B,128B --duration 10s --warmup 2s

# Target 20,000 requests per second with up to 32 simultaneous calls
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --bench --offered-rps 20000 --coroutines 32 --payload-size 16B --duration 10s --warmup 2s

# Verified 1 MiB writes into client buffers
cargo run -p ruapc-demo --release --bin client -- tcp://127.0.0.1:8000 \
  --bench --rpc write --buffer-size 1MiB --coroutines 32 --duration 10s --warmup 2s
```

In bench mode `--duration` includes warmup and must exceed `--warmup`.
Both take whole seconds. Pass `--warmup 0s` to measure from the first call.
These examples allow 2 seconds of warmup and 8 seconds to issue measured
calls. Stress mode has no warmup. Both modes set `Client::timeout` to
5 seconds. One-shot calls use the 1-second default.

By default each coroutine starts a call as soon as the previous one finishes.
The start time determines whether a call counts. Both modes divide successful
calls by `measured` seconds for the final `req/s`. This duration excludes
warmup and includes time to finish outstanding calls. Any failure, even
during warmup, causes a nonzero exit.

With `--bench --offered-rps N`, one process schedules N arrivals per second
on a fixed timeline and distributes them round-robin across its coroutines.
Warmup and latency use the **scheduled arrival**. A late coroutine takes
only its latest due arrival and skips any earlier missed turns. The client
stops issuing at the end of the window. The `arrivals` line reports the
scheduled count, unissued arrivals and P99 delay before dispatch. Dispatch
delay includes calls that fail. Unissued arrivals contribute to neither
histogram. Check their count alongside throughput and latency under overload.
Pacing yields to Tokio near each deadline and costs CPU. Compare paced runs
at the same rate and concurrency.

Echo uses `--value` for individual calls and stress. In bench mode,
`--payload-size` takes a size or a comma-separated list such as
`16B,4KiB,1MiB`. Include a unit on every entry. Each worker
prepares its strings before warmup and cycles through the list, starting at
its worker index modulo the list length. Repeat a size to give it more
turns. The reported throughput and percentiles cover the whole mix.
Read/write use `--buffer-size` per coroutine.
Load workers verify echo contents or CRC32C on every call. The default one-shot
echo/greet command only prints responses. Read/write MiB/s counts successful
logical payload bytes. See the [measurement guide](../docs/benchmark.md#demo-measurements)
for timing boundaries and the [two-host results](../docs/benchmark-results.md)
for measured latency and throughput across all four transports and `ruapcd`.

## Configuration and RDMA

Run `--help` to inspect option defaults.

```bash
cargo run -p ruapc-demo --bin server -- --help
cargo run -p ruapc-demo --bin client -- --help
```

Server and client share `--worker-threads` (0 uses Tokio's default) and
`--pool-mem` (e.g. `--pool-mem 1GiB`). Pass `0B` to use the library default
of 256 MiB. All sizes and durations require explicit units.
`RUST_LOG` controls tracing, with `info` as the fallback.
Size the pool for all workers' attachments plus transport
and server transfer buffers, accounting for the pool's
[size classes and backing blocks](../ruapc-bufpool/README.md#allocation).
Workload preparation fails if its buffers cannot be allocated.

On 64-bit Linux, pass `--pool-thp` to the client or server to request
transparent huge pages in that process. The option defaults to off.
For managed clients it also covers the client's
[shared mappings](../docs/rdma-manager.md#transparent-huge-pages).
To enable hints in `ruapcd`, set `"buffer_pool_thp": true` in its JSON configuration.

Direct RDMA requires the `rdma` feature, the
[build prerequisites](../ruapc-rdma/README.md#requirements-and-discovery),
an active RDMA device and sufficient locked memory.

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

With the feature enabled, `server` initializes RDMA by default. For
`tcp+rdma://`, `ws+rdma://` or `http+rdma://`, the listener must include
the corresponding bootstrap protocol. `unified` includes all three. Add
`--no-rdma` to run that build without opening RDMA devices.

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
  --bench --coroutines 8 --duration 5s --warmup 1s
```

Feature-enabled builds also expose `--poll-threads`, `--poll-spin`,
`--dispatch-workers`, `--dispatch-spin` and `--recv-queue-len`.
For example, `--poll-spin 50us --dispatch-spin 1ms` sets the two busy-poll
windows independently. Both take whole microseconds.

Add `--service-level 3` to the client command to select SL 3 on native
InfiniBand (range 0–15), or `--traffic-class 104` to set the RoCE GRH traffic
class (range 0–255). Both flags default to zero and work with direct RDMA
and `--ruapcd`. The acceptor uses the initiator's selection.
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

In another terminal, pass `--ruapcd` to the default Linux client.
It needs no libibverbs. This sets `SocketPoolConfig::rdma_manager_sock` and
uses the managed buffer pool even for plain TCP, WebSocket and HTTP calls,
which still use their local sockets. For `http+rdma://` with a prefix, set
`http_base_path` in the daemon's JSON to match the server.

```bash
cargo run --release -p ruapc-demo --bin client -- tcp+rdma://127.0.0.1:8000 \
  --ruapcd "$HOME"/.ruapc-demo/control.sock --rpc write-lent --buffer-size 1MiB
```

Add `--pool-mem 10GiB --pool-preallocate` to allocate and register a
10 GiB application pool during client setup. Check the
[application memory requirements](../docs/rdma-manager.md#application-memory)
before launching the client. Without `--pool-preallocate` the pool grows
on demand.

### Two-host RDMA recovery

Run the [recovery example](examples/recovery) on dedicated Linux RDMA
hosts on a trusted network. The [controller](benchmarks/recovery.py) needs
Python 3.10+ on a POSIX host with noninteractive SSH access to each machine.
Each remote host needs GNU `timeout`. Only workload and normal connection
traffic use RuaPC. The controller carries fault commands and replies over SSH.

```bash
cargo build --locked --release -p ruapc-demo --no-default-features --features rdma --example recovery
cargo build --locked --release -p ruapc --no-default-features --features rdma --bin ruapcd
```

Place `target/release/examples/recovery` on both hosts and
`target/release/ruapcd` on the client in the same absolute directory
(`$bin_dir`). Set the host names, one RDMA device per host and a server IP
reachable from the client. Port zero lets the server choose the bootstrap port.
Keep the resulting JSON Lines and host details private.

```bash
umask 077
out=$(mktemp -d)
python3 ruapc-demo/benchmarks/recovery.py \
  --server "$server_host" --client "$client_host" --address "$server_ip:0" \
  --server-device "$server_nic" --client-device "$client_nic" --bin-dir "$bin_dir" \
  --workers 48 --cycles 5 > "$out/recovery.jsonl"
```

By default the controller runs direct RDMA and then a private `ruapcd`.
Select one with `--mode direct` or `--mode managed`. The timeout is five minutes
per mode. Pass `--timeout 10m` for a longer run. Each mode keeps one client
across all cycles and sets `Client::max_retries = 0`. Workers (4–256, default 8)
cycle through a 16-byte echo, a typed echo, `remote_read` and `remote_write`
with a lent destination. The last three use `--bytes` (1 byte to 4 MiB,
default 1 MiB). Small typed bodies may fit inline. Each worker must succeed
before injection, after acknowledgement and again after coverage returns.

For a failure during the very first connection, use the separate
[two-NIC RTR test](#cold-start-with-one-failing-server-nic).
The default cycle runs `--faults one,all,restart,pause` in order. To include
CQ pressure, pass `--faults one,capacity,all,restart,pause`. Use
`--faults capacity --cycles 5 --isolation` to repeat only that fault with
a healthy peer. None of the faults changes the physical link.

| Fault | Server action | Expected recovery on both sides |
|---|---|---|
| `one` | Silently retire one active inbound QP. | Same session, three original QP numbers and one replacement. |
| `capacity` | Reserve all spare CQ credits, retire one inbound path and retain its QP until release. | Every worker completes a new call on the original survivors while refill is blocked. Only the lost path is replaced. |
| `all` | Retire all four inbound QPs in the selected session. | New session with four active QPs. |
| `restart` | Stop and recreate the server in the same process at the same address, preserving the audit. | New session and release of the old server state. |
| `pause` | Suspend only the example server process for 350 ms. | Same session and QP numbers, with no suspect paths left. |

Times use the client's monotonic clock from sending the command (`fault_ms`).
`ack_ms` includes the control round trip. `suspect_ms` records the first
client sample with any suspect path, if observed. `detection_ms` is the first
sampled change in active membership or an increased stall count during a pause.
Light traffic may leave the [stall clocks](../docs/rdma-connection.md#fast-stall-detection)
unarmed, in which case pause detection can be `null`. `first_success_ms` is
the first verified completion of a call started after acknowledgement.
`coverage_ms` records the expected healthy client paths, also requiring all
workers to resume for a pause. Samples compare session IDs and QP numbers
locally on each host. Immediate reuse of a QP number can obscure a replacement.

`reclaimed_ms` includes draining workers and observing both ends idle.
Connections, registered QPs and reserved CQ credits must return to baseline.
Direct clients and both servers also check the bytes reserved for receive
rings (`ring_bytes`) against their own baseline.
READ WR usage, source slots (`peer_reads_in_use` and `remote_writes_in_use`),
outstanding waiters, pending accept leases and retired server states must
clear. The daemon reports SDK admission slots in place of internal
waiters and leases. Unavailable counters are `null`. These observations bound
reclamation time and do not establish individual DMA completion.

Check the exit status and the final `"audit":"passed"` for each mode.
Per-workload latency percentiles include verified successes during warmup
and final checks. The audit also counts one initial bootstrap echo.
Transport errors during injection are counted by kind. Every successful
call must enter its handler exactly once. Failed calls may enter at most
once (`failed_after_entry` counts those that did). During a pause only
`ConnectionClosed` before handler entry is permitted, since changing paths
during admission can require a retry. Duplicate entries, corrupt data and
unrestored lent destinations fail the run.

Every worker alternates empty metadata with a binary `trace-id` derived
from the worker and sequence numbers. The healthy echo has a separate
worker ID. Each handler checks the exact fields against the request body
before accessing any attachment. A missing, stale or extra field fails
the audit even if the reply is lost. The final `metadata.empty` and
`metadata.traced` counts sum to `issued - failed + failed_after_entry`
on the primary and to `issued` on the healthy peer.

#### Source credit recovery

Add `--source-credits` to the mixed workload to exercise both
[source limits](../docs/rdma-capacity.md#nic-limits). The direct client or
private `ruapcd` grants one peer read per NIC. The server allows one
outgoing remote write per NIC. Use at least eight workers to give each
direction two or more callers. For example, append
`--source-credits --faults one,capacity,all,restart,pause --isolation`
to the two-host command above. Run cold-start RTR tests separately.

Each fault record reports the peak observed `peer_reads` on the client
and `remote_writes` on the primary server in two windows. Both must reach
one in `source_credits.before` before injection and again in
`source_credits.after_coverage` after both peers recover their paths and
all workers resume. The samples are independent and do not establish
simultaneous occupancy at the instant of failure. Each worker must then
complete a fresh call. The final `resources` snapshot must show both
counters back at zero, including on the optional healthy echo peer.

#### Cold start with one failing server NIC

Use one client NIC and two distinct server NICs. Both server NICs need
an active, advertised port compatible with the client NIC. Use the healthy
network for the TCP bootstrap address and select the other server NIC
with `--rtr-fail-device`.

```bash
python3 ruapc-demo/benchmarks/recovery.py \
  --server "$server_host" --client "$client_host" --address "$server_ip:0" \
  --server-device "$server_nic" --rtr-fail-device "$second_server_nic" \
  --client-device "$client_nic" --bin-dir "$bin_dir" \
  --workers 8 --cycles 3 > "$out/rtr.jsonl"
```

The test server advertises the failing NIC first. Each incoming prepare on
that device allocates a QP, reserves CQ credits and performs the real
RESET → INIT transition. The test then injects `IBModifyQueuePairFail`
in place of INIT → RTR (ready to receive). This exercises the acceptor
error path without changing port state or sending data on the failing NIC.
It does not measure a provider timeout or physical link loss.

Each cycle starts fresh server and client processes, including a fresh
daemon in managed mode, for each of two cases. The controller resets
`--timeout` (default `5m`) for each case. It leaves the client's
five-second connection timeout unchanged. Run this separately from
`--faults` and `--isolation`.

| `rtr` | Required behavior |
|---|---|
| `serial` | With one connection slot, the first RPC must try the rejected NIC and reach the healthy NIC during the same acquisition. |
| `parallel` | With a slot for each NIC, traffic must progress on the healthy path while another attempt to join the session on the failing NIC is rejected. |

Each record reports `first_rpc_ms` from the initial echo through its
verified reply, including cold acquisition. Both cases require at least
one rejection during open (`traffic.before.remote.rtr.opens`). Parallel
also requires `joins` to increase during traffic. All four workloads run
for at least one second with zero RPC retries and zero tolerated errors.
Both ends must retain their original session and sole active QP on the
healthy server NIC. A background fill can stay pending while the second
NIC is unavailable. After traffic drains, `traffic.resources` must show
just one connection's CQ reservations and no outstanding setup leases.

#### Blocking RTR during cold start

Add `--rtr-block` (1ms to 4s) to hold one or two failing opens after INIT.
This setting takes whole milliseconds.
Each hold occupies a setup thread on the failing server NIC, retaining
the QP and CQ credits until the injected error returns. Additional attempts
on that NIC can wait for setup capacity. A real provider may also hold
internal locks or block indefinitely.

```bash
python3 ruapc-demo/benchmarks/recovery.py \
  --server "$server_host" --client "$client_host" --address "$server_ip:0" \
  --server-device "$server_nic" --rtr-fail-device "$second_server_nic" \
  --client-device "$client_nic" --bin-dir "$bin_dir" \
  --rtr-block 1500ms --rtr-block-count 2 \
  --server-workers 8 --server-dispatch-workers 8 \
  --cycles 3 > "$out/rtr-block.jsonl"
```

This mode uses 16-byte echoes with zero RPC retries. Omit `--workers` and
`--bytes`. Each client has its own pool and, in managed mode, its own
daemon. The `primary` opens serially or in parallel as above. The other
clients open in parallel after the server confirms entry over stdio.

| `--rtr-block-count` | Required ordering |
|---|---|
| `1` (default) | The independent `observer` starts after the primary blocks. |
| `2` | A `secondary` client starts after the first hold. The `observer` starts only after both setup threads on the failing device are simultaneously blocked. |

`first_rpc_ms` includes acquisition. For every parallel cold RPC, the
controller requires a verified reply followed by a server sample showing
the holds still active (`completed_while_blocked`). The observer must see
the requested count at both `blocked_at_start` and `blocked_after_reply`.

The serial primary starts with one connection slot. After 250 ms of
waiting for the failing server NIC it can try the other server NIC on
the same client device. For `--rtr-block` of 500 ms or more, the controller
also requires the serial primary's verified reply before the first hold
ends (`primary.require_before_release`). The extra 250 ms allows time for
setup, the echo and a control round trip. Shorter holds still require a
successful serial reply, which may arrive after release. The controller
uses the requested duration for this rule and samples actual server state
to check ordering. The first hold duration appears in `block_ms` and all
durations in `blocks_ms`. If the controller misses the interval, use a
longer delay.

Each client sends a new echo after release. The audit requires all later
calls to succeed, a separate active server session per client and one
healthy path per client. The controller fails if any cold call fails or
if a required reply lacks evidence of completion before release.

Vary `--server-workers` for the Tokio runtime and `--server-dispatch-workers`
for RDMA receive dispatch. Both default to 8 here, independently of
`rdma.connection.setup_threads_per_device` (default 2). Repeat trials
and include a delay above the one-second
[activation budget](../docs/rdma-connection.md#establishment-and-activation).

#### CQ pressure

The opt-in `capacity` fault uses a dedicated primary server with one
device and one CQ shard. A test-only reservation fills the remaining
[software CQ budget](../docs/rdma-capacity.md). Holding the failed QP
keeps its own credits charged. The poller continues to drain completions.
The server counts actual admissions denied by that CQ, so keep unrelated
traffic off the test server.

The `capacity` object records the first observed denial (`first_rejection_ms`)
and the three original active paths on each side (`local`, `remote`).
Only calls started after observing a denial count toward `workers_ok`.
The client waits for all workers and at least two denials before requesting
release. It checks the cumulative `rejections` against a conservative upper
bound of one initial attempt plus one per 100 ms since injection, based on
the [minimum backoff](../docs/rdma-connection.md#acquisition-repair-and-backoff).
`release_ms` records the acknowledgement of dropping the hold. Credits
still follow [normal retirement](../docs/rdma-capacity.md#retirement-and-credit-reuse).
The same three paths must survive refill and the idle check on both ends.

#### Peer isolation

Add `--isolation` to the two-host command to start a second server on the
same host and IP with a separate process and bootstrap port. Only the
primary server receives faults. To separate server-side resources as well,
install the same `recovery` binary on a third host and run

```bash
python3 ruapc-demo/benchmarks/recovery.py \
  --server "$server_host" --client "$client_host" --address "$server_ip:0" \
  --server-device "$server_nic" --client-device "$client_nic" --bin-dir "$bin_dir" \
  --isolation --healthy-server "$healthy_host" --healthy-address "$healthy_ip:0" \
  --healthy-device "$healthy_nic" --cycles 3 > "$out/isolation.jsonl"
```

One client uses two distinct endpoints with four QPs each on the same
local NIC. Both share one direct `State` or one SDK on the same private
`ruapcd`. The primary keeps its mixed workload. One additional worker
sends sequential 16-byte echoes to the healthy peer without retries.
Both servers audit execution independently. Every healthy call must
succeed exactly once, including warmup and the final check. The final
`healthy` object reports that peer's audit and call count separately.

Each fault record includes two windows for the healthy worker.
`isolation.baseline` starts after warmup with both workloads running and
lasts at least 500 ms. `isolation.recovery` starts at the fault command and
ends when the primary has restored coverage and every primary worker has
resumed. At least one healthy echo must start after acknowledgement and
finish before that window closes. Each window reports completions,
duration, RPC/s and p50, p99 and p99.9 latency by completion time. The
longest gap between verified completions (`max_gap_us`) includes the full
gap across either boundary. A gap over 100 ms fails this test. Compare the
two windows with care since the primary can generate less traffic during
recovery.

The client checks `local.healthy` against the original session and QP
numbers on every recovery sample. The controller checks the second server
(`healthy_remote`) before injection and during reclamation. Compare
identities only within the same process. After both workloads stop, shared
client resources must return to the eight-QP baseline and each server to
its own four-QP baseline.

### Comparing direct and managed RDMA

For small echo calls, start with the [four-QP example](ruapcd-throughput.json).
For mixed workloads, try the [eight-QP example](ruapcd-mixed.json).
Set the device filter to match your host. The manager sets
`rdma.peers.connections_per_remote_nic` for all its SDKs. These examples
assume one eligible remote NIC.

Run [bench_rdma.py](bench_rdma.py) from the root of a Git checkout on one
Linux RDMA host. The script needs Python 3, `numactl`, `git`, `rustc`, `lscpu`,
`Cargo.lock` and read access to `/sys/class/infiniband/<device>/ports/1/rate`
and the child processes' `/proc` files.

Choose a fresh output directory and consecutive logical CPUs on the device's
NUMA node starting at `--cpu-base`. The script assigns `--cores-per-process`
CPUs (default 4) each to the server, manager and up to four client processes,
in that order. A single-client case therefore needs 12 CPUs at the defaults,
and a four-client case needs 24. The manager's CPUs stay unused in direct runs.

```bash
cargo build --release -p ruapc -p ruapc-demo --features rdma --bins
python3 ruapc-demo/bench_rdma.py --device mlx5_0 --numa-node 0 --cpu-base 0 \
  --output target/managed-bench/run1 --rounds 3 --warmup 1s --duration 2s
```

Each trial starts fresh processes with MessagePack payloads and the same
release client binary. The script alternates the order of direct and managed
runs each round. The script's `--duration`
specifies the measurement window after warmup. It adds the warmup time
when setting the demo client's total duration.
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
  process. Each CSV row sums `offered` and `unissued` across processes and
  takes the largest per-process `delay_p99_us`. The summary reports the
  median of each value across rounds.
- `--worker-threads` selects Tokio workers per process (default 3).
  Use `--sdk-workers` and `--daemon-workers` to tune the managed client and
  daemon independently. For a larger host see the [small RPC configuration](../docs/rdma-manager.md#tuning-small-rpcs).
- The script applies the same RDMA settings to the server, direct clients
  and `ruapcd`. Defaults are one CQ poll thread per device (`--poll-threads`),
  32 dispatch tasks (`--dispatch-workers`) and eight posted receives per
  connection (`--recv-queue-len`, range 2–64).
  `--poll-spin` sets how long CQ threads busy-poll after a completion.
  `--dispatch-spin` sets how long dispatch tasks check for more work
  after a batch. They yield to Tokio between short bursts of checks.
  Both windows default to 50 µs. Set either to `0us` to disable it.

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
`cpu_cores` estimates user plus kernel CPU time per elapsed second. After
launching the last client, the script waits for the configured warmup plus
a quarter of the measurement duration, then samples CPU time for half
that duration. Each trial saves commands, logs and per-process resources,
listing the manager first when present. A failed request, zero RDMA
activations or unexpected client-side ownership of a verbs device fails
the run.

### Checking managed client recovery

Use [soak_manager.py](benchmarks/soak_manager.py) with the
[release build above](#comparing-direct-and-managed-rdma). It needs
the `ruapc` CLI and a `ruapcd` built with the default `metrics` feature.
Choose a fresh output directory and reserve seven CPU groups on the same
NUMA node (28 consecutive CPUs at the defaults). This example runs for a
day. Allow time for process startup and cleanup between waves.

```bash
python3 -B ruapc-demo/benchmarks/soak_manager.py --device mlx5_0 --numa-node 0 \
  --cpu-base 0 --duration 24h --interval 30s --output target/managed-bench/soak1
```

Four SDKs run echo, read, write and write-lent. Each wave starts a fifth
SDK running write-lent. Once it has application memory and at least 16
admissions, the runner sends that child `SIGKILL`. The runner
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

Run local checks without RDMA from the workspace root.

```bash
cargo fmt --all -- --check
cargo clippy -p ruapc-demo --all-targets -- -D warnings
cargo test -p ruapc-demo
```

With the RDMA build prerequisites installed, also check the feature-enabled
build. The integration tests use stream transports and start the server with
`--no-rdma`, so these checks need no RDMA device.

```bash
cargo test -p ruapc-demo --all-features
cargo clippy -p ruapc-demo --all-targets --all-features -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc -p ruapc-demo --all-features --no-deps
```

Exercise the client/server commands above with TCP, WebSocket and HTTP.
Use the RDMA commands on a configured device to validate that transport.
