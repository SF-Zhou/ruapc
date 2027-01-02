# Sharing a client RDMA pool on Linux

Use one `ruapcd` for a group of **mutually trusted** applications on one
Linux host. Connect only to trusted RDMA peers. They can also query
[daemon diagnostics](#read-only-diagnostics). Only the client side needs
a daemon.

```text
client A ── shared rings + data arenas ──┐
                                         ruapcd ── RDMA sessions ── server
client B ── shared rings + data arenas ──┘
```

## Virtual queues

Each SDK `State` submits calls and receives replies through shared rings.
Applications use the usual typed methods and buffer attachments. The daemon
owns the client-side verbs handles and translates shared offsets to registered
addresses on the selected device.

| Stage | Scope | Evidence and effect |
|---|---|---|
| Publish a descriptor | SDK lane | A cursor update makes bytes visible. Draining those bytes only releases ring space. |
| Schedule a request | Daemon | The [admission budgets](#capacity) bound retained work and let competing processes share device capacity. |
| Select a path | Session for the endpoint and QoS pair | [Traffic classes](rdma-connection.md#managed-traffic-classes) can separate ordinary RPCs, reads and writes within that session. |
| Accept a SEND | Transport | Posting or queue acceptance ends the retry window. One SEND may carry several RPCs. |
| Complete a logical call | Daemon and SDK | A matching response or failure resolves one request slot. Replies may arrive out of order. |
| Return a shared buffer | Allocating pool | A sealed grant must have no live claim. The last SDK view returns its RX buffer or block group. Posted memory stays held through [DMA settlement](safe-boundaries.md#managed-client-ownership). |

Two calls can share a gathered SEND while retaining independent IDs,
deadlines and cancellation. SEND completion releases the transport's
claims. A reply can arrive earlier and use the ring while the request
grant is still busy. Cancelling either call cannot release the other's memory.

## Start and configure

Build the server and daemon with `--features rdma` and the
[RDMA prerequisites](../ruapc-rdma/README.md#requirements-and-discovery). The Linux SDK
needs only the ordinary `ruapc` dependency, with no device or libibverbs.
Upgrade the SDK and daemon together. The daemon checks the local protocol
(`RUAIPC22`) before passing file descriptors or allocating shared buffers.
The daemon advertises [managed callback routing](rdma-connection.md#logical-sessions)
when it opens or joins an RDMA session.

```bash
cargo build --release -p ruapc --features rdma --bin ruapcd --bin ruapc
install -d -m 0700 /run/ruapc
printf '%s\n' '{"buffer_pool_memory":"1GiB","rdma":{"path":{"device_filter":["mlx5_0"]}}}' > /run/ruapc/config.json
target/release/ruapcd --sock /run/ruapc/manager.sock --config /run/ruapc/config.json
```

Choose a directory writable by the service user and a device on this host.
The optional JSON file is a `SocketPoolConfig`. Specify
[time and size units](configuration.md). Include `"rdma":{}` for
default RDMA settings when supplying a file. Omitting the file selects
`SocketPoolConfig::default()`. An empty device set or a recursive manager
configuration fails startup. `TOKIO_WORKER_THREADS` selects the daemon's
runtime worker count. Tune this separately from CQ polling.
To send metrics to a collector, set the [collector environment variables](metrics.md#collector-export)
before starting the daemon. Export works independently of
[read-only diagnostics](#read-only-diagnostics).

```rust
use ruapc::{Context, Result, SocketPoolConfig};

fn client_context() -> Result<Context> {
    let config = SocketPoolConfig {
        rdma_manager_sock: Some("/run/ruapc/manager.sock".into()),
        ..Default::default()
    };
    Ok(Context::create(&config)?
        .with_endpoint("tcp+rdma://192.0.2.1:8000".parse()?))
}
```

Call this inside a Tokio runtime. Reuse the context, derive other endpoints
with `with_endpoint`, or use `Context::create_with_router` for callbacks.
Keep using the same generated methods, `Client` settings and buffer wrappers.
Allocate all read sources and every buffer in a nonempty write space from
**that context's** `state.buffer_pool`. Another state has its own arena
namespace even if both states use the same socket. The SDK rejects buffers
from an unrelated pool before granting access to the daemon.

Write destinations with a total length of zero stay in the SDK and need no
grant. For a nonempty write space the daemon uses the full local grant to
place READs and advertises only the
[total length](remote-memory.md#spaces-and-copy-operations) to the peer.

A managed state connects once at creation and uses the shared allocator
for all transports. It skips local device discovery and ignores its own
`rdma` settings even in a verbs-enabled build. The daemon handles
`tcp+rdma`, `ws+rdma` and `http+rdma`. For HTTP bootstrap, set
`http_base_path` on the daemon to match the server. Plain TCP, WebSocket
and HTTP use the SDK's sockets and settings. Leave `rdma_manager_sock`
unset on servers and direct clients.

Set [RDMA QoS](rdma-connection.md#request-level-rdma-qos) on the SDK
using the top-level `default_rdma_qos` field, a client setting or a request
override. The SDK sends the resulting service level and traffic class with
each outbound call. SDKs sharing a daemon can reuse a session when their
complete endpoints and QoS pairs match. Configure the shared
[connection budget and idle timeout](rdma-connection.md#connection-targets)
on the daemon.

### Application memory

All trusted containers can share one daemon socket. Each SDK state allocates
its own application pool. The daemon registers each state's data on every
configured device and keeps its arena table separate. Size the pool in the
**client** configuration. This example registers 10 GiB of application
buffers before `Context::create` returns.

```json
{
  "rdma_manager_sock": "/run/ruapc/manager.sock",
  "buffer_pool_memory": "10GiB",
  "buffer_pool_preallocate": true
}
```

By default the managed application pool grows on demand. Preallocation
requires a positive multiple of 1 MiB and installs the largest fitting
[arena sizes](../ruapc-bufpool/README.md#managed-pools-on-linux) first.
The example registers 160 blocks of 64 MiB per device. Reusing these
blocks requires no registration exchange. Setup blocks the calling thread.
The five-second socket timeout applies to individual I/O operations during
setup. If allocation or registration fails, creation returns an error and
the session closes, releasing any earlier blocks. Staging and reply storage
remain lazy. This option applies only to managed clients.

Place the process in its intended cgroup and set any NUMA policy before
allocating. The SDK populates each new memfd, including its grant area,
before sending it to the daemon. This places the initial
[cgroup v2 memory charge](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory-ownership)
in the application. Size the container limit for **all** its SDK states,
the process itself, page tables, IPC and grant metadata. The 10 GiB example
adds 20 MiB of grant metadata alone. Memory pressure can cause an allocation
failure or an OOM kill. To verify placement, compare `memory.current` and
the `shmem` field of `memory.stat` in each leaf cgroup before and after
creation. Both processes map the same pages, so summing RSS double counts
shared memory.

Allow for daemon page tables, registration resources and its own
[pool budgets](#capacity). Size the daemon's
[locked memory allowance](https://docs.kernel.org/infiniband/user_verbs.html)
for concurrent registrations across **all** clients and devices. Pinning
the same data on two devices can charge `RLIMIT_MEMLOCK` twice. The
top-level `application_bytes` field in the [diagnostic snapshot](#read-only-diagnostics)
counts each registered data block once, including blocks still held after
disconnect. It measures capacity independently of the cgroup charge and pin count.

### Transparent huge pages

On 64-bit Linux, `buffer_pool_thp` defaults to `false` in both the SDK and
`ruapcd`. Set `"buffer_pool_thp": true` in each process that should request
transparent huge pages (THP) for its
[shared mappings](../ruapc-bufpool/README.md#managed-pools-on-linux).
The daemon setting also applies to its
[transport pool](../ruapc-bufpool/README.md#allocation).
The SDK still populates application arenas before registration, and the
daemon still registers RX buffers on demand.

Linux decides whether to use THP. Check the
[memfd policy](https://docs.kernel.org/admin-guide/mm/transhuge.html)
in `/sys/kernel/mm/transparent_hugepage/shmem_enabled`. The `advise`
policy allows huge pages on request. With `never`, new shared mappings
use ordinary pages even if the kernel accepts `MADV_HUGEPAGE`.
RuaPC leaves the host policy unchanged.

### SDK connection limits

Two daemon settings bound setup work before any RPC can be submitted.

| Setting | Default | Scope |
|---|---:|---|
| `rdma_manager_max_clients` | 256 | SDK states, including handshakes and connections still releasing their lanes and arena thread |
| `rdma_manager_max_handshakes` | 32 | Concurrent handshakes and local diagnostic queries |

Both limits must be positive. Each state counts separately even when
several states share one process scheduling account. After identifying an
SDK connection, the daemon acquires a client slot and finishes the handshake
on the thread that will serve the state's arena requests. The daemon
does not queue work waiting for a free connection slot.

Allow one descriptor per lane, two for arena growth, one for an optional
pidfd and one for an enabled watchdog per connected state, plus temporary
descriptors during setup.
When `/proc/self/fd` is accessible the daemon checks the current soft
`RLIMIT_NOFILE` against open descriptors and pending handshake demand.
It aims to leave at least 16 descriptors for accepting connections, diagnostic
queries, arena growth and path repair. This is a capacity estimate. Other
threads may open descriptors concurrently and the limit may change.

A full listen queue or an explicit admission refusal returns
`ErrorKind::Overloaded` from `Context::create`. Retry creation with backoff.
If the kernel cannot accept a socket at all, a new client may instead
time out during setup. The daemon retries temporary resource failures
after 100 ms while established connections continue running. Operations
that need new resources may still fail. Never replay an accepted RPC on
the basis of an overload error alone.

### Read-only diagnostics

`ruapcd` exposes `RuapcdService/snapshot` by default. Processes
with access to the control socket and connected RDMA peers can inspect all
clients' process IDs, endpoints and resource usage. With the default
`metrics` feature, the snapshot also includes per-client admission counts
and daemon metrics. Keep the socket (mode `0600`) in a private directory.

The method accepts `()` and shares the daemon's router and handler capacity
with [reverse RPCs](#reverse-calls). Queries can fail under load. Each
local query uses standard RuaPC frames on a fresh control connection
without registering an SDK client or opening a QP.

On Linux, build [`ruapc admin`](cli.md#inspect-a-linux-daemon) without
libibverbs using `cargo build --release -p ruapc --bin ruapc`. Pass the
daemon's control socket with `--ruapcd` or set `RUAPC_RUAPCD` to reuse
it across commands. The default view is `stats`.

```bash
target/release/ruapc admin health --ruapcd /run/ruapc/manager.sock
export RUAPC_RUAPCD=/run/ruapc/manager.sock
target/release/ruapc admin clients --sample 1s
target/release/ruapc admin devices --sample 1s
target/release/ruapc admin connections
target/release/ruapc admin stats --json
```

In a Tokio runtime, use the same socket path with
`ruapc::managed::diagnostics::snapshot(&path).await?` for the full report.

- `health` exits unsuccessfully if the daemon fails to respond or the
  [watchdog](#worker-watchdog) lacks a recent successful worker probe.
  With the watchdog disabled it checks only the local RPC. Check remote
  reachability separately.
- `clients` identifies each SDK state by ID within the daemon instance.
  States in one process share an `ACCOUNT`. PIDs use the daemon's PID
  namespace and may be absent. Slots are weighted admission units.
  `APP_BYTES` and `STAGING_BYTES` show application and request arenas.
  `RX_BYTES` shows registered reply capacity. `ADMITTED` counts inline
  acceptances and requests forwarded to workers. `REJECTED` counts
  admission refusals. [These counts](metrics.md#linux-rdma-manager)
  can sum to fewer than the total SDK submissions.
- `devices` shows [per-NIC usage and limits](rdma-capacity.md#nic-limits)
  as `used/limit` for local READ work requests (`READ_WR`), outgoing
  writes (`REMOTE_WRITE`) and reads by peers (`PEER_READ`, `off` by
  default). It also reports the rate limit in bytes/s and sampled
  throughput in Gbit/s. `connections` lists paths, their requested QoS
  (`SL` and `TC`) and [current and cumulative QP stalls](rdma-connection.md#fast-stall-detection)
  (`STALLED` and `STALLS`).
- `metrics` shows [counters and wait summaries](metrics.md#linux-rdma-manager).
  A daemon built without `metrics` reports live resources but no metric
  series, admission counts, READ byte counts, rates or rate-limit events.
- In text output, `ACCOUNT` and `SESSION` labels such as `A1` and `S1`
  group rows within one table. To correlate groups across snapshots of
  the same daemon instance, use `account` and `session_id` from `--json`.
- `stats --json` returns the complete snapshot. Text `stats`, `clients` and
  `devices` support `--sample` for rates from two snapshots of the same
  daemon instance. Resource values may change during collection.

### Tuning small RPCs

The [throughput example](../ruapc-demo/ruapcd-throughput.json) targets a
single NIC and a busy application. It targets four QPs per session, four CQ
pollers per device, 16 dispatch tasks, eight receives per QP and twelve IPC
lanes per SDK. With 16 Tokio threads the daemon selects eight data workers.
Edit the device filter for the host. The per-NIC minimum in this example
assumes a single remote NIC. Review it before using several NICs.

For a client NUMA node with 28 physical cores, one starting point is to
give the daemon 20 cores and the application eight disjoint cores. Keep both
on the NIC's NUMA node. For example, with CPUs 0–27 on node 0, run the
following command from the workspace root after creating the private socket
directory.

```bash
TOKIO_WORKER_THREADS=16 numactl -C 0-19 -m 0 target/release/ruapcd \
  --sock /run/ruapc/manager.sock --config ruapc-demo/ruapcd-throughput.json
```

Run the application on CPUs 20–27 with eight Tokio workers. The application
still configures only `rdma_manager_sock`. Give the server its own cores and
CQ pollers. For the demo server and direct client use
`--worker-threads 22 --conns-per-remote-nic 4 --poll-threads 4 --dispatch-workers 16 --recv-queue-len 8 --poll-spin 50us`.
For a fair comparison give the direct client the combined client-side CPU
set. Include the daemon in CPU and memory measurements. Twelve lanes
map 3 MiB plus 6 KiB of shared ring storage per client. The two processes
map the same pages. Private slot tables and buffers consume additional memory.
The [two-host benchmarks](benchmark-results.md) use this CPU split to compare
one client process with and without `ruapcd` for both echo and remote memory.

If the SDK saturates its cores while the daemon has headroom, try moving two
cores to the application on the same NUMA node. In the example above, run
the daemon on CPUs 0–17 with 14 Tokio workers and four pollers, and the
application on CPUs 18–27 with ten workers. Compare throughput and p99 at
the same concurrency. Each [IPC lane](#data-flow-and-resource-sizing) has
an independent receive task, so busy lanes can use the extra workers.

For latency-sensitive traffic with spare cores, try
`--poll-spin 500us --dispatch-spin 500us` on the demo server and direct
client. For managed clients, set `rdma.polling.poll_spin` and
`rdma.polling.dispatch_spin` to `"500us"` in the daemon configuration.
Both windows default to 50 µs. Longer [CQ polling](qp-registry.md#bounded-drains-and-maintenance)
and [dispatch](qp-registry.md#receive-dispatch) windows can reduce wakeups
at the cost of more CPU time between bursts. Compare tail latency,
throughput and CPU use under your workload.

Before endpoint discovery the daemon sizes its lanes and workers for one
QoS session and one eligible remote NIC. It uses the larger of the
[per-NIC target and the session minimum](rdma-connection.md#connection-targets),
subject to the configured cap. Additional NICs or QoS pairs can increase
the number of paths at runtime without changing this startup estimate.

The daemon chooses the number of lanes per client. Set `rdma_manager_lanes`
to 1–16 to override it. With zero or an omitted field, one QP uses one lane.
For larger pools, the automatic count is the smallest of ten, three times
the QP target, and two thirds of the daemon's Tokio worker count rounded
down, with a minimum of one. Fewer lanes reduce mapping and scheduling costs
for many small clients. The daemon selects a healthy RDMA path for each
submission independently of its IPC lane. See the
[manager metrics](metrics.md#linux-rdma-manager) for submission and reply
group sizes, admission outcomes and drain times.

### Tuning mixed traffic

The [mixed traffic example](../ruapc-demo/ruapcd-mixed.json) targets eight
QPs per session on one NIC. It uses eight
pollers, 32 receive slots per QP and twelve IPC lanes. With 16 Tokio threads
the daemon selects twelve data workers. Change the device filter on each
host. For a multi-NIC host, review the per-NIC target before starting.

Use the same launch command as above with `ruapcd-mixed.json`. Give the
server the matching `--conns-per-remote-nic 8 --poll-threads 8 --recv-queue-len 32`.
Start with this profile when small RPCs compete with bulk reads and writes.
The [session routing policy](rdma-connection.md#managed-traffic-classes) lets a single active class
reuse all paths. The extra QPs and deeper RQs increase receive storage
even at low load. Check client and server pool capacity before increasing
connections to many endpoints.

### Data workers

Set `rdma_manager_workers` on the daemon to choose 1–64 data workers for
the entire process. With zero or an omitted field, the daemon uses the
smallest of twice the startup QP estimate, lanes per SDK and Tokio thread
count, with a minimum of one. The count stays fixed for the daemon's lifetime.
A data worker is a Tokio task. It can move between runtime threads.

When comparing one QoS pair with several, hold the number
of workers and lanes constant as well as the total number of active QPs.
For example, with 12 lanes and 16 Tokio threads, one session targeting
four QPs selects eight workers. Two sessions targeting two QPs each
select only four workers. Set `rdma_manager_workers` to 8 and
`rdma_manager_lanes` to 12 for both runs. Confirm path counts with
`ruapc admin connections` and check
[`ruapc.managed.submission.frames`](metrics.md#linux-rdma-manager).
Alternating QoS pairs on one lane can shorten the batches even when
the total number of QPs stays constant.

| Setting | Scope | Work |
|---|---|---|
| `rdma_manager_lanes` | Per SDK state | Independent ring pairs and wakeup sockets |
| `rdma_manager_workers` | Per daemon | Drive lane I/O, submissions and callbacks |
| `TOKIO_WORKER_THREADS` | Per runtime | Run data workers, network dispatch and control tasks |
| `rdma.polling.dispatch_workers` | RDMA dispatch | Decode network frames and deliver completions |
| `rdma.polling.poll_threads_per_device` | Per device | Poll hardware CQs |
| [`rdma.connection.setup_threads_per_device`](rdma-connection.md#establishment-and-activation) | Per device | Run synchronous connection setup on dedicated OS threads |

On Linux the standalone daemon applies the [NUMA placement
policy](qp-registry.md#numa-placement-on-linux) before starting Tokio.
It prefers the allowed CPUs on the selected NICs' nodes when there is
room for the CQ threads, the requested runtime workers (at least one)
and one or two spare CPUs. With known topology and spinning enabled,
automatic runtime sizing reserves one CPU per configured CQ thread plus
up to two more for other work, capped at half the available parallelism.
An explicit `TOKIO_WORKER_THREADS` wins. Setting
`rdma.polling.numa_affinity` to `false` disables both adjustments.
An embedded daemon leaves the application's runtime unchanged.

Each SDK's lanes run on successive workers in rotation. Lane zero also
rotates between SDKs to spread light traffic. For example, with twelve
lanes and four workers, a single worker drives lanes 0, 4 and 8 of the
first SDK and lanes 3, 7 and 11 of the next one. Any lane can submit on
any healthy QP selected for its endpoint and QoS pair.

A worker keeps a wake-driven ready queue. A parked reader retains its
socket and partial frame. Only a readiness notification, cancellation or
other wake makes it runnable again. Each active reader yields after at
most 128 frames or one read of up to 64 KiB. The worker charges polls
against Tokio's cooperative budget and yields after 32 inbox arrivals or
finished operations. Each SDK shares one control task for setup, shutdown
and periodic maintenance, plus a blocking arena thread. No per-lane
maintenance timer polls idle rings.

For the four-QP example, try `"rdma_manager_workers": 4` when one or
a few SDKs keep the link busy and CPU use matters. Start with automatic
sizing for many concurrent SDKs. Increase the worker count if competing
SDKs see long waits while runtime threads are available. Measure CPU,
mixed traffic and high percentiles together. A worker can have many
operations in flight. Their admission limits apply across all workers.

## Containers and process lifetime

- Bind-mount the same **directory** into both containers. Use the local path
  to the socket in each container. Give both processes the same effective
  host UID and restrict access to the directory. The socket mode is 0600.
  Keep the same Linux time namespace so monotonic deadlines agree.
- Unix descriptor passing supplies sealed memfds. Shared `/dev/shm`, matching
  virtual addresses and a shared IPC namespace are unnecessary. Allow Unix
  stream sockets, descriptor passing, memfd creation and seals, shared
  mappings and `madvise`. Only the daemon needs RDMA devices, access to
  the remote server and adequate locked memory for registration.
- Linux 5.4 supports both preallocation and on-demand growth. Allow
  `fallocate` in the SDK container on kernels without
  [`MADV_POPULATE_WRITE`](https://man7.org/linux/man-pages/man2/madvise.2.html)
  (introduced in Linux 5.14). The SDK automatically reserves the memfd
  and writes one byte per page before registration on these kernels.
  Both paths keep the [memory charge](#application-memory) in the SDK's
  cgroup. Neither path requires a kernel version setting.
- Start the daemon before the applications. Wait for readiness, then create
  contexts. A missing socket or failed handshake returns a creation error.
  Shut down all clients first. SIGINT and SIGTERM remove the daemon socket.
  The daemon refuses to overwrite an existing path. After a crash, the
  supervisor should remove a stale socket only after confirming the old
  instance is gone.
- Losing a data lane or an enabled watchdog stream while state is live
  terminates the client process with exit code 70. Restart the daemon and
  clients together. Losing only the growth stream prevents further growth
  of the application and staging pools. Existing application blocks remain
  usable.
  A remote RPC or RDMA connection failure remains an ordinary RPC error.
  The manager never replays an accepted request after an ambiguous failure.

On normal exit or `SIGKILL`, lane EOF closes that SDK's session.
The SDK also passes a pidfd for itself when `pidfd_open` is allowed.
The daemon checks it once per second so a child holding inherited sockets
cannot keep a dead parent's session open indefinitely. Without a pidfd,
inherited sockets can delay EOF. The SDK marks application mappings
`MADV_DONTFORK`. Never use inherited SDK state in a child process.

Release is asynchronous. Once growth stops and the session closes, the
daemon detaches its table and deregisters unused blocks. Each outstanding
grant claim keeps just the blocks in its vector until the last imported
buffer can be released under the [DMA rules](safe-boundaries.md#managed-client-ownership).
Other clients' mappings remain installed.

### Worker watchdog

`rdma_manager_watchdog` is a daemon setting. The default is `"30s"`.
Set it to `"0s"` to omit the watchdog task, heartbeat sockets and SDK
monitor threads. The daemon advertises the setting during the handshake.
Upgrade the daemon and SDK together.

The daemon probes all IPC data workers together. They have two thirds of
the timeout to acknowledge. After each successful round the daemon sends a
heartbeat on each SDK state's dedicated Unix stream and waits one third of
the timeout before probing again. A failed round stops the manager service
with an error. The standalone daemon can exit without joining
a stuck runtime thread. Each SDK monitors its stream on a dedicated
blocking thread, independent of its Tokio runtime. While the state is live,
a lost stream or a full timeout without a heartbeat triggers exit code 70.
Have the supervisor record this status. The SDK skips synchronous logging
on this path so a blocked logger cannot delay termination.
Allow for scheduler stalls when choosing a timeout.

An idle worker can answer immediately. Slow remote calls, pending DMA and
bandwidth waits do not have to finish for the probe to succeed. Heartbeats
carry no DMA completion authority. CQ and network progress have their own
[deadlines and settlement rules](rdma-capacity.md#deadlines-and-settlement).
A supervisor must restart the affected processes, including an unresponsive
daemon that cannot run its own timers.

## Data flow and resource sizing

The daemon passes an arena growth socket, a [reply mapping](#response-delivery)
and a size-sealed memfd for IPC rings over the initial Unix stream. Each
lane has a submission ring and a completion ring. Both carry control
operations and inline bytes without NIC registration or pool credit.
Each lane uses its own Unix stream for wakeups and EOF detection. Lane
zero reuses the original stream. Losing any lane closes the whole link.

A lightly loaded application reuses lane zero. For requests advertising
read regions, the SDK includes another lane in the submission rotation
for every four occupied admission slots. These requests also exchange
validation probes and confirmations on their lane. Other requests add
a lane for every eight occupied slots. The SDK keeps a separate round-robin
cursor for each active lane count so repeating read/write patterns cannot
skip lanes when the two request types use different counts.
This applies even on a single Tokio worker because the daemon can process
other lanes concurrently. The configured lane count caps this rotation.
The active set shrinks as pressure falls. The SDK
allocates each lane's private request slots on first use. A waiting slot holds
the task waker and the deadline for that reply.

Each lane has one SDK receive task on the existing Tokio runtime, up to
16 tasks per state. Tokio can schedule ready lanes independently. After
processing a bounded batch, a reader yields so the calls it woke can run.
Idle lanes stay armed for disconnects and late completions.
Responses, cancellation, probes and nested calls follow their parent lane.
All lanes of a state share application, request and reply storage.
Scheduling accounts are shared across states of one process. Each SDK
sends a process-wide 128-bit nonce at setup. The SDK regenerates it when
the process ID changes. It conveys no authority over buffers, routes or
calls. Use a fresh state after a fork. The manager trusts cooperating SDKs
to use the same nonce for the lifetime of one process.

For repeated calls to an RDMA endpoint, the SDK installs an immutable
template on first use. Its key includes the complete address group, method,
response timeout, retry count and payload codec. The first submission follows
the definition on the same FIFO. Each lane has 256 template positions. A
collision, more than 16 addresses, a method longer than 256 bytes or a reverse
call uses a full named MessagePack control. Both forms carry the request
size information, deadlines, QoS pair, optional memory descriptors and
[application metadata](middleware.md#metadata-and-extensions). Each
submission owns its fields. The template never caches their values.
The descriptor decoder checks the read, write and body region counts
independently against the [per-space limit](remote-memory.md#spaces-and-copy-operations)
before allocation. For a full control the daemon checks them after decoding,
before admission.

The [fixed descriptors](../ruapc-wire/src/ipc/descriptor.rs) use the
following header sizes, excluding inline payload. A reply's `ReplyHeader`
encodes the payload format and reply kind in one byte. Local failures
use the named `Control::Failed` message.

| Local operation | Header bytes | Contents |
|---|---:|---|
| Submit | 32 | Template index, service level, traffic class, ID, inline length and monotonic connection and parent deadlines |
| Shared request grant on Submit | +32 | Arena, offset, length and grant generation |
| Memory extension | +16 plus 32 per region | Region counts and charge in bytes, followed by read, write and body regions |
| Application metadata | +2 plus map size when present | After all regions, a big-endian byte count and the MessagePack map |
| READ validation | 32 | ID, token and monotonic deadline |
| Validation result | 16 | Token and result |
| Close pending READ | 16 | ID |
| Inline reply | 16 | ID, `ReplyHeader` and inline length |
| Reused request buffer | 32 | ID, `ReplyHeader`, grant generation and payload length |
| Single-block RX reply | 32 | ID, `ReplyHeader`, publication generation, slot and payload length |
| Grouped RX reply | 24 plus 8 per block | ID, `ReplyHeader`, publication generation, block count and ordered slot/length pairs |
| Cancel | 16 | ID |

Submit encodes the service level in the high four option bits, followed
by one byte each for the traffic class and template index. One template
can serve multiple QoS pairs. In a full MessagePack call, an omitted QoS
field means zero. [Callbacks](#reverse-calls) keep their original binding.

When a submission includes a shared grant and memory regions, the grant
sits between the send charge and the region lists. The optional metadata
map follows both. The fixed descriptor requires strictly increasing keys
and the shortest MessagePack headers. The daemon validates the complete
map before admission and can copy its bytes directly into each RPC frame.

A sender publishes the header and optional bytes together when space is
available. A full ring queues the frame locally. Subsequent frames, including
cancellation, stay behind it. Each reader copies up to 64 KiB into local
storage per turn, then returns that space to the producer. A turn decodes
at most 128 frames. A large frame can span several turns.

Both sides yield between batches and arm socket notifications when idle.
After more than 250 µs without a read, the next isolated read returns
straight to waiting. A second read within 250 µs opens a 40 µs polling
window. During that window an empty read can spin up to 24 times before
yielding. A multi-worker runtime allows up to 96 spins after a batch of one
complete frame. The first nonempty read ends the burst. Gaps up to 120 µs
keep reopening the window. For sustained gaps above
120 µs and up to 250 µs the reader polls after two of every eight reads
to check whether the traffic has picked up again.

### Request identity

Each IPC lane receives its own block of 2³² request IDs from the daemon's
waiter during the handshake. The first block can start at zero. The low
12 bits select one of 4096 SDK slots.
Successive uses of a slot advance by 4096. When any slot enters the last
sixteenth of the block, the SDK asynchronously requests another block.
A delayed submission can still use its original block. If all available
slots run out before renewal, a new call returns `Overloaded`.

The daemon checks block membership and increasing IDs within each slot
before admission. A reservation allocates no network waiter. The first waiter
uses the SDK's full ID after connection acquisition and any read-attachment
bandwidth admission.
If an attempt that already allocated a waiter fails before transport
acceptance, its retry gets a fresh network ID. The original ID still routes
the SDK completion. Daemon control calls and retries draw from the same
allocator outside the leased blocks. The SDK compares all 64 bits before
accepting a reply or probe. It releases the slot when the call returns or
is dropped, even if the reply arrived earlier. The slot stores the reply
and task waker directly. A completed slot rejects late probes and duplicate
replies.

The SDK bounds the exchange by `connect_timeout + timeout`, capped at the
parent deadline. It checks this deadline during encoding at block and staging
growth, under the queue lock when admitting a frame, and before delivering
a successful reply to the SDK caller. An admitted frame drains in full
even if the call expires. Waiting for another caller to install a template or
for ring credit uses the caller's absolute deadline. While waiting for a
reply, a lane checks approaching deadlines every 25 ms and wakes the same
task that would receive the reply. Once at most 75 ms remain, that task arms
a Tokio timer for the absolute deadline. The daemon separately enforces the
connection and response budgets.

Only the original task can service a borrowed read source.
The daemon forwards validation probes directly to the SDK while the
network attempt is live. The SDK routes each probe to the original
borrowing future, which checks both deadlines before replying. The lane
reader cannot confirm a borrow. See [source validation](safe-boundaries.md#application-read-source-validation-and-recovery).

The daemon keeps one starting ID per previous block, up to 65,536 entries
(512 KiB) per lane. At the limit it retires only blocks that all slots have
passed. If it cannot retire any block, or the global allocator cannot issue
another block, it rejects renewal and closes the link.

### Request submission

The SDK serializes each request once with the chosen codec. Below 4 KiB
it sends the bytes on the ring. At 4 KiB it tries to move the prefix into
an available shared buffer and write subsequent bytes there directly. A large serializer write
can go straight into shared storage. Incremental growth can copy previously
written bytes. The ring carries a descriptor with arena ID, offset, logical
length and grant generation.

The SDK and daemon derive the same reserved prefix from the encoded
application map length `m`, using zero for an absent map. They reserve
`max(256, 128 + m)` bytes before the payload. A small map fits the
256-byte reservation. The largest map needs 8,320 bytes of prefix space.
Retries use the same offset even when the message ID or deadline changes.

For allocation classes of 256 KiB and larger, a short tail can travel
on the ring. Its allowance is 4 KiB plus the prefix bytes beyond 256,
at most 12,160 bytes. This keeps the payload threshold for moving to the
next allocation class independent of the map size. For example, a 1 MiB
body can still use a 1 MiB slab with the remaining bytes on the ring.
Smaller classes may grow to fit the prefix and payload together.

When an encoded request exceeds 4 MiB, the SDK continues the same
serialization into 4 MiB shared staging blocks. It grants the complete
ordered vector and sends just the region descriptors on the ring. The daemon
claims that vector for the selected network path and exposes the registered
blocks for READ. Application read and write attachments remain independent.
An unaccepted attempt may claim the vector again; after acceptance the
transport retains its claim through the remote delivery receipt or QP destruction.
Cancelling the SDK call seals the grant against new claims.

SDK callback responses use the same delivery RPC. When the network path
accepts the response, the daemon acknowledges the SDK so it can seal the
grant. The daemon's claim keeps the blocks alive until the peer returns the
delivery receipt or the physical QP is destroyed. If staging is cold or busy,
requests and callback responses use the ring. Large bodies use a bounded
extended ring frame containing the raw blocks. After a cold miss, one blocking
worker per SDK state can warm a prefix or a group sized for the completed
body. This work takes no reference to the request. It shares the staging
budget and maintenance slot with idle retirement. Overlapping misses proceed
on the ring and a refused size briefly backs off. Dropping the SDK state
interrupts a stalled growth exchange. The serializer can switch to this fallback after writing a
prefix without re-encoding the value. Both sides can decode across block
boundaries without gathering the entire body into one allocation. The full
4 GiB body size requires a 64-bit SDK and daemon with sufficient staging
or ring body credit. If the SDK cannot reserve a ticket for a shared callback
reply, it immediately reports overload so the daemon can release the callback.

With a ready session, the daemon can group up to 16 adjacent requests
using the same template, QoS pair and storage mode. Each frame carries its own
application metadata, even within a group. Calls with memory extensions
go through a worker. Calls with a parent deadline go alone. Setting
`rdma.connection.msg_aggregation` to false disables grouping. No request
waits for a batch to fill.

- **Inline requests.** The daemon appends the frames directly into one
  registered buffer, up to 4 KiB or the negotiated SEND limit.
- **Shared requests.** The daemon claims each buffer separately and writes
  the frame header and metadata into the reserved prefix. A long method
  name or attachment list can still require a worker to copy the body.
  The daemon excludes unused prefix space from the SEND. A single submission can carry
  up to 64 KiB of request data if the frame fits the negotiated SEND limit.
  Multiple buffers can be
  [gathered into one SEND](rdma-capacity.md#pending-business-sends) up to
  both the QP's SGE limit and the smaller of 64 KiB and the receive buffer.
  Larger requests go through scheduling and can still use the shared
  buffer directly. Above the inline limit the daemon submits a delivery RPC
  with any trailing bytes in a separate registered region.

The daemon reserves each request ID and completion route before SEND or
queue acceptance. A full SEND queue or a
[stalled QP](rdma-connection.md#fast-stall-detection) can move an
unaccepted submission to a worker. It keeps the QoS pair, admission permit
and response deadline and can reuse an existing connection even after the
connection budget expires. A fresh submission needs time left in that budget.

If staging allocation fails, the SDK continues encoding into ordinary ring
storage. For a single staged frame, long metadata, a split payload that fits
an inline SEND or a tight large-message storage budget can require the daemon
to copy into its usual transport buffers. A delivery backed by a shared vector
reserves QP send bytes for the full capacity of every block, including the tail.
If that reservation fails the daemon returns `Overloaded`. Both sides charge
the complete payload against request admission.

Use attachments for bulk data. Their contents stay in shared arenas, with
the NIC accessing the daemon's registration directly. Synchronous arena
growth uses the dedicated blocking socket so it can progress even when
the application's Tokio worker is allocating the buffer.

### Response delivery

For ready template submissions without a memory extension, the lane reuses
the method metadata and reserves a completion slot bound to the full
message ID and session.
The daemon follows the direct client's SEND window and signaling rules.
This path creates no per-call forwarding task or response channel. Shared
requests install their grant identities before SEND. Inline requests
materialize the callback and large-reply state on first use, so even an
unexpected body delivery can still use a shared destination.

All daemon lanes share one table of 4096 buckets. Each has four inline
slots. A collision filling the bucket sends the call through the worker,
which can extend the same bucket under the original admission limit.
The worker inserts its memory routes before publishing the wire ID.
A suspended submission, a memory call and a directly posted SEND all check
the full ID and connection in this table. The table retains the route to the worker
until handoff or completion. The ordinary client map remains
available for the daemon's own protocol RPCs. A response, connection
failure or timeout racing a synchronous SEND is held until acceptance.
Acceptance delivers the winning result once. Rejection withdraws the slot
before processing any retry. A retry after slot publication uses a fresh
wire ID and preserves the SDK's original ID. Cancellation is serialized
with submission by the lane.

For other calls the lane registers cancellation before reading the next
descriptor. Its worker drives the forwarding future through connection
setup, bandwidth admission and SEND. A suspended call resumes on that same
worker. Once accepted, a call without live memory services can hand its
permit directly to its completion slot, including after a suspended send.
The worker serializes handoff with cancellation. If a retry used a new
network ID, a reply raced the handoff, or the call needs a read source or
write target, the worker continues driving the original future.

The daemon checks the response's ID and connection before forwarding.
A batched receive can contain responses for several applications. Each SDK
gets only its own payload and `ReplyHeader` with the original local ID.

During a CQ drain, the dispatch worker groups small inline completions by
destination lane. It publishes a ready FIFO prefix with one cursor update
and flushes before yielding. A batch holds at most 128 replies across 16
lanes. The daemon returns the request's admission credit before publishing
the reply, so an SDK that immediately submits its next request can reuse
the credit. The bounded batch and the local send backlog account for the
remaining delivery work. DMA holds follow their own settlement rules.
Full rings use the normal per-call backlog and error path.

The daemon chooses reply storage from the actual payload length. The SDK
decodes a shared response directly from a `Bytes` view. Deserializing owned
values can still allocate or copy data.

| Network delivery | How the response reaches the SDK |
|---|---|
| Ordinary SEND below 4 KiB | Inline ring payload |
| Ordinary SEND from 4 KiB to below 64 KiB | Reuse the request grant if the payload fits and a new exclusive claim succeeds. Otherwise use the ring. |
| Ordinary SEND from 64 KiB | Try grant reuse first, then copy the payload into an available RX buffer. A cold miss uses the ring and can start background registration. |
| Body delivery from 4 KiB through 4 MiB | READ into the SDK's RX pool after checking the inner metadata, waiter and connection. Publish the single allocation after READ completion and positive validation. |
| Body delivery above 4 MiB | Allocate an ordered group of shared RX destinations before READ. After positive validation, send one generation and the ordered slot/length descriptors in the ring. The SDK decodes directly across the mapped blocks. |

The network chooses inline SEND or the delivery RPC from the complete framed size and
negotiated limits. For a body delivery the daemon can register new RX storage on
a blocking worker within the request deadline. A complete group of available
RX buffers can start its READ while a different group waits for registration.
The daemon rechecks the owning reply or callback parent on its original
connection after acquiring the growth lock and between blocks. Cancellation
stops further growth and returns the partial group when the current
allocation finishes. No SDK round trip is needed.
If the shared pool misses or exhausts its registration quota while the
call is live, it returns any partial allocation and falls back to the
daemon's transport buffers and bounded ring delivery. A failed growth suppresses new registration
jobs for the same or larger capacity for 50 ms. Warm allocations still work.
An expired waiter requires only transfer cleanup.

The SDK takes each RX publication exactly once, even when the call was
cancelled in flight. An unread completion drops its view. The final view
returns the allocation through an atomic sidecar slot without a ring
message. See [ownership rules](safe-boundaries.md#managed-client-ownership)
for cancellation, publication races and DMA settlement.

### Capacity

| Resource | Scope |
|---|---|
| RDMA sessions, paths and connection establishment | One shared daemon state. Each [complete endpoint](endpoints.md) has a session per admitted QoS pair. Each call carries its SDK client's timeout and retry settings. |
| RDMA transfers | All clients share the daemon's [NIC limits](rdma-capacity.md#nic-limits) for local READs, outgoing writes and reads by peers, and its per-port bandwidth budgets. |
| CQ capacity and path selection | The daemon's [RDMA settings](rdma-capacity.md) across all clients |
| Application buffers | One [application pool](#application-memory) per SDK state sized by the client's `buffer_pool_memory`. The application's cgroup controls container memory. |
| Serialized request staging | Additional, lazy pool. Each SDK state caps staging at its `buffer_pool_memory`; all SDKs share a separate daemon staging budget capped by the daemon's `buffer_pool_memory`. Both caps have a ceiling of 4 GiB + 64 MiB on 64-bit hosts, leaving room for allocation rounding when serving a maximum body |
| Registered reply storage | Lazy RX pool per SDK state capped by the client's `buffer_pool_memory`, up to 4 GiB + 64 MiB on 64-bit Linux. All SDKs share a separate daemon RX registration budget sized by its `buffer_pool_memory`. |
| Transport and internal RDMA buffers | A separate daemon pool with the same `buffer_pool_memory` limit |
| Outstanding work | The SDK limits outgoing requests to 4096 slots per state. The daemon limits work including callbacks to 4096 slots per process and 4096 overall. Each request costs at least one slot. The first 64 MiB costs one slot per started 64 KiB. Each additional 4 MiB costs one slot, rounding up. |
| IPC rings | Under 4 MiB per client, including 512 bytes of cursor storage per lane. Private slot and template tables are additional |
| Local send backlog per direction, shared across lanes | Two maximum ordinary IPC frames (10 MiB + 16 bytes), with a minimum charge limiting this part of the queue to 8192 entries. Extended bodies have a separate 4 GiB budget shared across lanes. A separate 8 MiB control reserve admits up to 16384 small notifications |
| IPC frame | Up to 1 MiB of control and 4 MiB of ordinary inline body. An extended frame carries more than 4 MiB and up to 4 GiB of encoded body, subject to the [RDMA body limit](rdma-connection.md#parameter-negotiation-and-validation). |
| Extended receive bodies | Up to 4 GiB in flight per SDK state and 4 GiB across the daemon's clients. The receiver reserves capacity before retaining blocks and returns each block’s credit when its last view drops. If admission fails it drains the frame and returns an overload error for that operation. |

The manager groups all lanes and states of a process together. Processes
with no work hold no slots. One process can use all 4096 slots when alone.
When several processes are active and a request would leave fewer than
256 slots, accounts already using at least their equal share receive
`Overloaded`. The share uses a concurrent estimate of active accounts.
When an account below its share cannot fit one request, the daemon briefly
protects enough returning slots for that request. For up to 2 ms, accounts
at or above the rejection threshold must leave those slots available.
Another rejection cannot extend this turn. Successful admission for the
waiting account ends it early. The original failed submission returns
`Overloaded` and is never queued for replay. Callbacks, inherited-deadline
calls and transfers needed to finish existing work bypass the soft limits.
Hard limits always apply. Nothing preempts accepted work or guarantees
a minimum rate for a new arrival.

In addition, the daemon schedules bulk work across all SDKs using a pair
of software windows per local RDMA device. Scheduling starts on the selected
path before region export, port admission and waiter allocation. It uses the
attempt's response deadline. A closing or draining session path wakes
queued calls before waiter publication. A failed attempt returns its
reservation before retrying on another path. The winning attempt holds it
until local completion or cancellation. These units grant no hardware
credits and provide no evidence of DMA completion.

- Root calls with attachments, a nonzero byte charge or more than 64 KiB
  of serialized request data participate. Short RPCs, callbacks and requests
  carrying an inherited deadline skip this wait so they can make progress.
- The estimate adds the request size, the larger of the source size and
  send charge, and the destination size. It charges one unit per started
  64 KiB. The scheduler deducts the full estimate from each process's deficit
  so a 16 MiB transfer costs four times as much as a 4 MiB transfer.
  Occupancy is capped at 64 units per call to fit the smallest window.
  The larger direction selects the
  window, with ties going to SEND. A duplex call cannot hold one window
  while waiting for another.
- Waiting processes share a window by deficit round robin. All states of one
  process share a FIFO and receive 16 units per visit. An eligible head retains
  its turn until enough capacity returns. Cancellation removes queued work
  or returns an already assigned reservation.
- Each window starts at 256 units. At intervals of at least 1 ms with
  at least four submissions, the daemon checks device READ credit exhaustion
  for inbound work and bandwidth debt separately for each sampled port.
  A quarter of samples showing exhausted credits or a quarter showing debt
  **on every sampled port** reduces the window by a quarter, down to 64.
  With no exhausted credits and at least one debt-free port it grows by 16
  up to 1024. Otherwise it stays constant. A busy individual QP affects
  [path selection](rdma-connection.md) only. A gap of 100 ms resets
  the estimator. The daemon never revokes outstanding work to shrink a window.

Each direction shares a [ring budget](../ruapc-bufpool/README.md#ipc-rings)
across lanes. A single lane gets 1 MiB in each direction. With 12 lanes,
each ring has 128 KiB. With a request grant and no memory extension or
application metadata, 4096 submissions need 256 KiB of descriptor space.
Region lists and metadata can span additional drains. A busy lane can still fill its
own ring, especially with inline bytes. Larger frames span several reads.
IPC admission counts logical calls across connections, while a single RDMA
SEND can carry multiple RPC frames. Changing physical QP depth or negotiating
a smaller frame does not change local ring size.

A peer must keep draining both directions. SDK sends wait for local queue
credit. If the reply ring fills, the daemon takes local credit before copying
just the affected payload out of the receive buffer. Without credit it
reports `Overloaded` through the control reserve. The remote handler may
already have executed. The SDK never retries that response failure.
Cancellation and validation also use the control reserve. Exhausting it
breaks the link and triggers the same exit policy as a disconnect.

Account for the three independent daemon budgets, registration overhead,
CQ/QP resources, mapping metadata and queued RPC payloads. Application
and request pools use the SDK's dedicated growth socket. The RX pool
maps a size-sealed sparse file per SDK state. The file's virtual capacity
tracks the negotiated limit and accommodates root alignment. The daemon
registers only the roots it needs. `rx_bytes` measures their capacity.
Multi-block replies fill 4 MiB chunks with an allocation-sized tail.
Aggregate staging and RX budgets can prevent those pools from growing even
when an SDK has room.

The SDK checks for idle request staging every 30 seconds. The daemon
independently checks the RX pool on the same interval. After an interval
without use, a blocking worker can release all registrations and capacity
of that pool if every allocation has returned. Live views and outstanding
DMA keep the pool installed. The sparse RX mapping remains until disconnect
and the last view drops. Touched pages can stay resident after deregistration.
Application mappings stay installed for the life of the connection.
See [managed pools](../ruapc-bufpool/README.md#managed-pools-on-linux).

Sharing typically reduces QPs and pinned transport memory for many processes.
It adds local scheduling, serialization of control data, and extra validation
round trips for reads. Dedicated client arenas can offset the memory savings.
Measure verified throughput, tail latency, pinned memory, CPU time and live
QPs together with the [paired benchmark](../ruapc-demo/README.md#comparing-direct-and-managed-rdma).
The port limiter applies across clients. Equal-weight scheduling shares
estimated demand while clients queue. It cannot guarantee equal wire
throughput across routes or override the device's physical READ limits.

## Reverse calls

Every reverse request on a [managed session](rdma-connection.md#logical-sessions)
carries the original request's `msgid` in the reserved
[`ruapc-parent` entry](../DESIGN.md#message-ownership-and-framing).
The reverse request has its own `msgid`. Direct sessions, top-level calls
and responses omit the entry.

The daemon handles built-in memory and transport methods and
[diagnostics](#read-only-diagnostics) locally. For an SDK callback, it checks
the exact session, parent waiter and deadline. It removes the entry before
forwarding the callback to that waiter's SDK.

The callback and its nested operations use the earlier of the local parent
deadline and the callback deadline derived from the wire timeout.
A private callback token lets that client reply, run nested calls and issue
remote transfers on the original session. No extra session or service-name
registry is required. The normal router applies admission, deadlines and
panic handling. Once the daemon removes the parent waiter, it can no
longer route new callbacks for that request.

[Schema discovery](builtin-services.md#schema-discovery) follows the same
route as application callbacks. During a live RPC, `SchemaService/openapi`
returns the document of the SDK that issued the parent request. Clients
sharing a daemon can expose different callback methods. The daemon has no
local discovery handler, so a call without a matching parent cannot
retrieve a client's document.

When a reverse request's encoded body exceeds 4 MiB and its parent has a
live managed route, the daemon can READ directly into that SDK's shared RX
blocks. It checks the same parent, connection and SDK route again after
validation and before publishing the complete group. The ordinary callback
worker charges admission against the full body; the SDK claims the group
before matching the callback to the parent ticket.

The SDK checks the callback deadline before encoding its response and
before publishing it to the ring or admitting it to the local queue.
Waiting for queue credit uses the same deadline. Once accepted, the frame
drains in full even if the callback expires. If the SDK cannot encode the
response, it can return a small framework error on the callback token. Once
the SDK submits the response, the daemon handles any rejection before
network acceptance. A missing IPC acknowledgement never triggers a second
callback reply.

Inside an SDK callback, `remote_read` grants the daemon exclusive access to
the local destinations through `Control::Read`. The daemon acknowledges
success with an empty inline MessagePack application reply. Failures use
`Control::Failed`. For `remote_write`, the SDK
issues a nested `read_into_target` RPC through `Control::Call`, borrowing the
source from the callback's buffer pool. The server reads the requested
ranges into the callback's original write target.

Reverse calls enter the parent lane's worker after admission. The same
worker can process nested requests and confirmations while a callback
waits. A failure releases its normal admission before queuing an error
reply. Up to 4096 such best-effort error replies can be pending across the
daemon. Exhausting that reserve can leave the caller waiting for its
deadline. A stopped SDK releases its own waiters, subject to the usual
[DMA recovery rules](safe-boundaries.md#managed-client-ownership).

See [the safety contract](safe-boundaries.md#managed-client-ownership)
for source validation, exclusive destination grants and cancellation.
