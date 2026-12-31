# RDMA session roadmap

The client already [opens paths in parallel](rdma-connection.md#establishment-and-activation)
and serves requests on the first verified QP while filling the remaining
per-NIC targets. The proposals below must preserve that behavior.

| Priority | Goal | Evidence for moving forward |
|---|---|---|
| P0 | Stress [path ownership](#path-ownership) | Stale events cannot change a replacement or reopen a closed session. |
| P0 | Validate [recovery under load](#recovery-under-load) | Fault and soak tests separate service recovery from resource reclamation. |
| P1 | Use [measured path performance](#measured-path-performance) | Routing adapts to congestion without oscillation or excessive CPU cost. |
| P1 | Improve [fairness across sessions](#fairness-across-sessions) | Small RPCs and bulk transfers both make progress on shared devices. |
| P2 | Evaluate [adaptive connection counts](#adaptive-connection-counts) | Extra QPs earn their resource cost while preserving configured coverage. |
| P2 | Explore [opt-in RPC deduplication](#opt-in-rpc-deduplication) | Applications can determine the outcome of a repeated operation within explicit limits. |

Start with P0. Use its tests to evaluate P1 policy changes. Each P2 item
needs a separate design decision before implementation.

## Path ownership

The pool [publishes a session per endpoint and QoS pair](rdma-connection.md#acquisition-repair-and-backoff).
Keep the request path independent of placement locks and check these
boundaries when changing activation, replacement or shutdown.

| Scope | Responsibility to preserve |
|---|---|
| Peer | Share connection slots across QoS pairs for the [complete endpoint group](endpoints.md#identity-and-caller-obligations). |
| `PeerController` | Coordinate discovery, placement, shared attempts and retries across generations. |
| `RdmaSession` | Own membership, slots and routes for one generation and bind calls to it. |
| `RdmaSocket` | Gate submissions and handle controls on one physical path. |
| `QpTransport` | Retain the QP, transfer state and credits through settlement. |

The [controller tests](../ruapc/src/rdma/rdma_socket_pool/reconcile.rs)
cover first-path readiness, hard failure during a planned move and
reopening after the last member closes with a prepare still pending.
A delayed prepare reply cannot replace a newer generation even after
that generation loses its last path.
[Migration tests](../ruapc/src/rdma/rdma_socket_pool/mod.rs) cover keeping
the incumbent usable when its replacement fails.

[Join tests](../ruapc/src/rdma/rdma_socket_pool/accept.rs) hand off
authority between inbound members during a scan. A [drain test](../ruapc/src/rdma/rdma_socket/lifecycle.rs)
holds an admitted sender while failure detaches its path.

[Publication tests](../ruapc/src/rdma/rdma_socket_pool/handshake.rs)
hold a verified candidate across shutdown or a generation change. They
also fail a replacement while an admitted sender still holds the old
path and deliver a late retirement notice after slot reuse.
Keep placement decisions in
[`ruapc-rdma-policy`](../ruapc-rdma-policy/README.md).

## Recovery under load

The [two-host recovery test](../ruapc-demo/README.md#two-host-rdma-recovery)
exercises direct clients and `ruapcd` with mixed RPCs, zero client retries
and a per-call audit of execution, payloads and request metadata. It covers
single and full path loss, in-process server restarts and short process
pauses. The [two-NIC cold-start test](../ruapc-demo/README.md#cold-start-with-one-failing-server-nic)
checks serial fallback and parallel opening when an advertised server NIC
cannot enter RTR. The [blocking variant](../ruapc-demo/README.md#blocking-rtr-during-cold-start)
measures whether an independent client can connect while one server
worker is stuck at RTR. The optional [CQ pressure test](../ruapc-demo/README.md#cq-pressure)
requires progress on surviving paths through repeated admission failures
and refill after credits return. The
[peer isolation test](../ruapc-demo/README.md#peer-isolation) checks
that another peer on the same client keeps serving calls and retains
its paths through those faults. The [source credit test](../ruapc-demo/README.md#source-credit-recovery)
checks that both ends reuse their source slots after recovery and release
them when traffic stops. Physical link loss, receive-memory pressure
and resource exhaustion during planned migration still need separate experiments.

| Scenario | What to verify |
|---|---|
| Close one QP, then separately close all QPs | A survivor serves new calls in the same session. Losing the last member requires a fresh generation. |
| Lose a physical link or stall traffic while the port stays up | Measure detection separately for each failure mode and trace when requests leave the affected path. |
| Repeatedly lose and restore a link, or restart the server | Retries stay bounded, unrelated peers progress and old leases cannot affect new members. |
| Constrain CQ credits or receive memory during a move | Preserve healthy paths and resume filling after capacity returns. |
| Repeat failures during a long mixed workload | Check data integrity, handler execution counts, outstanding waiters, pending leases and retained resources after each cycle. |

Record fault onset, local detection, the first successful new RPC, restored
target coverage and final resource reclamation on a common timeline. Record
missing milestones and failed calls too. Closing a QP locally exercises
recovery after detection. Physical link tests must also measure detection time.

Preserve [unposted request recovery](rdma-connection.md#unposted-requests-on-a-failed-qp)
within the original deadline. Never replay a request whose execution is
ambiguous. Verify [DMA settlement](safe-boundaries.md#completion-and-destination-ownership)
and [CQ credit retirement](rdma-capacity.md#retirement-and-credit-reuse)
independently. A successful replacement does not authorize either release.

## Measured path performance

The [current ranking](rdma-connection.md#routing-within-a-session) accounts for queue
pressure, port rates, bandwidth reservations and transfer size. Evaluate
whether recent completion times and delivered bytes improve its estimates.
Start by recording predictions alongside observations without changing routes.
Separate transport delay from handler execution time.

Compare an exponentially weighted moving average with the current ranking.
Fall back to the existing estimate when samples are missing or stale. Vary
which NIC becomes ready first, introduce competing traffic and remove it
again. Check that traffic returns to a recovered path and that small load
changes do not cause repeated swings.

## Fairness across sessions

Run several peers through one local port. Start a bulk transfer in one
session, add latency-sensitive RPCs in another, then remove the bulk load.
Compare per-session progress and tail latency with isolated runs.

Evaluate shared device pressure alongside existing per-path estimates and
[READ admission limits](rdma-capacity.md#nic-limits). Keep ranking advisory.
Charge each transfer once at admission. Check for starvation and measure
aggregate throughput and CPU overhead as the peer count grows.

### Evaluation for both P1 experiments

Follow the [comparison method](benchmark.md#comparing-results).
Report P50, P99 and P99.9, failures, throughput, per-port bytes and CPU cost.
Include single-NIC, mixed-speed and managed runs. Set workload-specific
regression limits before comparing candidates. Adopt a policy only if it
improves tail latency or fairness within those limits.

## Adaptive connection counts

Evaluate an opt-in policy that adds QPs under sustained queue pressure and
drains excess QPs after demand falls. Respect the [configured targets and
cap](rdma-connection.md#connection-targets), the context's device set and
the capacity needed for overlapping preparation and drain. Compare against
fixed counts under steady, bursty and idle workloads. Track QP churn, receive
memory and CQ usage alongside latency and throughput.

## Opt-in RPC deduplication

Treat this as a separate RPC-layer proposal. Define an application operation
key, the scope and lifetime of stored outcomes, and behavior for concurrent
duplicates, expiry, server restart and partial side effects. Explain how
methods with borrowed buffers or remote writes would qualify.

Test a lost reply after a handler commits its effect. Establish which outcomes
can be recovered and when the caller must receive an unknown result. Preserve
the default [request retry rules](endpoints.md#acquisition-and-retries).
