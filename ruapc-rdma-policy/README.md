# ruapc-rdma-policy

Evaluate RDMA connection placement from an in-memory snapshot. This crate
uses the standard library and Serde. It needs no RPC runtime, async executor,
libibverbs or RDMA device.

## Choosing a path

Pass `choose_path` a slice of compatible NIC pairs for one session and two
random draws. It returns the selected index in the original slice, or
`None` if no candidate meets the required NIC and subnet constraints.
Reusing the inputs, including candidate order and draws, reproduces the
decision.

```rust
use std::collections::HashSet;
use ruapc_rdma_policy::{
    Candidate, Path, PathClass, PathPreference, RdmaSubnetPolicy, choose_path,
};

let candidate = |remote, load| Candidate {
    path: Path {
        local_index: 0,
        remote,
        same_connectivity_domain: true,
        class: PathClass::RoceV2,
    },
    blacklisted: false,
    session_local_count: 0,
    session_remote_count: 0,
    local_load: 0,
    remote_load: load,
};
let candidates = [candidate("nic0", 8), candidate("nic1", 2)];
let preference = PathPreference {
    remote_device: None,
    avoided_remote_nics: &HashSet::new(),
};

let selected = choose_path(&candidates, preference, RdmaSubnetPolicy::Prefer, [0, 0]);
assert_eq!(selected, Some(1));
```

## Comparing active paths

`route::RouteSample` ranks the load on an active QP. Use `rank()` for
ordinary selection and `ingress_rank()` for the QP that received a
request when choosing a reply path. Lower ranks win. A default rank
permits early exit. The runtime still checks the selected path at
submission. See [routing within a session](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-connection.md#routing-within-a-session).

## Planning concurrent connections

Use `assignment::plan_additions` to choose several paths in launch order.
Compute `coverage::connection_target` from all compatible remote NICs.
In RuaPC, [QoS sessions share the endpoint's connection slots](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-connection.md#connection-targets).
Cap the target at the slots available to this session and use the result
as `max` for additions and replacements. Exclude NICs in backoff
from the candidates, but include every active or reserved connection in
the session counts and
`AdditionPlan::existing_remotes`. Supply one remote name per connection,
including repeats. The `route_uses` callback counts those connections for
each exact port and GID pair.

The planner covers remote NICs before filling the total connection target.
For each remote it keeps the preferred usable routes. It can rearrange
unlaunched assignments along an augmenting path to minimize the sum of
squared local connection counts for the selected remote demands. Overall
NIC load breaks ties. Equivalent port/GID pairs share the resulting demand.

For example, suppose each remote needs one connection.

| Remote | Eligible local NICs | Planned local NIC |
|---|---|---|
| R0 | L1, L2 | L2 |
| R1 | L0, L1 | L0 |
| R2 | L0, L1 | L1 |

R0 is the only remote that can use L2. When assigning R2, the planner can
free L1 by moving R0 to L2. Even with `limit = 1`, it returns R0 on L2
first. The planning horizon is the larger of 64 additions and one round
across eligible remote NICs, subject to the active cap. The result contains
at most `limit` indices into the original candidate slice. Replan after
failures and as more slots become available.

## Moving active connections

At the target count, `coverage::next_connection_action` can return
`ReplaceCoverage` with the names of the target and donor NICs. The caller
chooses which connection to move. For optional migration, remove
unreachable and penalized pairs before calling `retain_preferred_paths_per_remote`.
Give `rebalance::choose_rebalance` all healthy stripes and the remaining
replacements in order. Its indices identify one stripe and one candidate.

If the example starts with R0 on L1 and both R1 and R2 on L0, no single
move improves balance. The first step moves R0 to L2, freeing L1 for the
next step. Verify each candidate before retiring its predecessor and
recompute after each move. When local balance cannot improve, the global
load threshold governs migration.

The caller owns discovery, scheduling, connection setup and retirement.
See the [connection lifecycle guide](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-connection.md)
for how RuaPC applies these decisions.

Run `cargo test -p ruapc-rdma-policy` from the workspace root.
