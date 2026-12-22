# RDMA session roadmap

Keep requests moving on healthy paths while the client repairs failures and
adapts to changing load. This plan describes proposed work. The
[connection lifecycle](rdma-connection.md) defines current behavior.

Today, the client opens paths in parallel, serves requests on the first
verified QP and fills the remaining per-NIC targets in the background.
Preserve that distinction between **ready to serve** and **fully populated**
throughout the work below.

| Priority | Goal | Evidence for moving forward |
|---|---|---|
| P0 | Clarify [path ownership](#path-ownership) | Stale events cannot change a replacement or reopen a closed session. |
| P0 | Validate [recovery under load](#recovery-under-load) | Fault and soak tests separate service recovery from resource reclamation. |
| P1 | Use [measured path performance](#measured-path-performance) | Routing adapts to congestion without oscillation or excessive CPU cost. |
| P1 | Improve [fairness across sessions](#fairness-across-sessions) | Small RPCs and bulk transfers both make progress on shared devices. |
| P2 | Evaluate [adaptive connection counts](#adaptive-connection-counts) | Extra QPs earn their resource cost while preserving configured coverage. |
| P2 | Explore [opt-in RPC deduplication](#opt-in-rpc-deduplication) | Applications can determine the outcome of a repeated operation within explicit limits. |

Start with P0. Use its tests to evaluate P1 policy changes. Each P2 item
needs a separate design decision before implementation.

## Path ownership

The initiating pool already exposes an active path snapshot in `PeerState`
and a membership snapshot in `RdmaSession`. Trace how both change during
activation, replacement, failure and shutdown. Give each transition one
owner and derive the views needed by readers. Keep the healthy request path
independent of the controller's setup lock.

| Scope | Responsibility to preserve |
|---|---|
| Peer and `PeerController` | Track the [complete endpoint group](endpoints.md#identity-and-caller-obligations), desired placement, pending attempts and backoff across session generations. |
| `RdmaSession` | Admit and retire members within one generation, bind requests and route replies over surviving members. |
| Physical path (`RdmaSocket`) | Own the NIC pair, QP, physical controls and transfer state through settlement. |

**Start by writing a transition table and deterministic tests** before moving
state. Hold a prepare reply, close the last member, open a new session
and then release the old reply. Repeat with a delayed retirement notice after
a slot has been reused. Check the session, slot, attempt and connection
identities at the transitions where each applies.

The tests should also show that a failed migration leaves the incumbent usable,
a hard failure preempts a planned move and a waiter can use the first verified
path while another handshake is blocked. Keep placement decisions in
[`ruapc-rdma-policy`](../ruapc-rdma-policy/README.md).

## Recovery under load

Exercise direct clients and `ruapcd` with continuous small RPCs and concurrent
`remote_read` and `remote_write` calls. Start with `Client::max_retries = 0`
so a second client attempt cannot hide a failed request.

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

The [current ranking](rdma-connection.md#logical-sessions) accounts for queue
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
