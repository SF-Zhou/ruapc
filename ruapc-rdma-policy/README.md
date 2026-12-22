# ruapc-rdma-policy

Evaluate RDMA connection placement from an in-memory snapshot. This crate
uses the standard library and Serde. It needs no RPC runtime, async executor,
libibverbs or RDMA device.

## Choosing a path

Supply compatible NIC pairs for one peer and two random draws. Reusing the
same inputs, including candidate order and draws, reproduces the decision.
The returned index refers to the original candidate slice.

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

## Maintaining a peer

- `coverage::eligible_remote_nics` lists compatible remote NICs, starting
  with those that have fewer local NIC choices. Pass one remote NIC name
  per healthy or reserved connection to `coverage::next_connection_action`.
  Release reservations as attempts finish.
- Within the preferred paths, `choose_path` favors the least-used remote and
  then local NIC in the session. Include active and reserved paths in both
  session counts. Overall device load breaks ties.
- For optional migration, remove unreachable and penalized pairs before
  calling `retain_preferred_paths_per_remote`. Give `rebalance::choose_rebalance`
  all healthy stripes and the remaining replacements in order. It can
  move the only connection to a remote NIC onto a different local NIC.
  Reducing session imbalance takes priority over overall load. Its two
  indices identify the stripe to withdraw and the replacement to establish.

The caller owns discovery, scheduling, connection setup and retirement.
See the [connection lifecycle guide](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-connection.md)
for how RuaPC applies these decisions.

Run `cargo test -p ruapc-rdma-policy` from the workspace root.
