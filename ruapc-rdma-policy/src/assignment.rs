//! Plan several additions together, keeping all live and in-flight QPs fixed.

use std::{
    collections::{HashMap, HashSet, VecDeque, hash_map::Entry},
    hash::Hash,
};

use crate::{
    Candidate, PathPreference, RdmaSubnetPolicy, choose_path,
    coverage::{ReconcileAction, eligible_remote_nics, next_connection_action},
    retain_preferred_paths_per_remote,
};

/// Goals and constraints for a single planning snapshot.
pub struct AdditionPlan<'a> {
    /// One remote name per active or already reserved connection, including
    /// any NICs currently unavailable for new connections.
    pub existing_remotes: &'a [String],
    /// Remote NICs to defer when choosing among equally covered devices.
    pub avoided_remote_nics: &'a HashSet<String>,
    /// Connectivity domain preference or requirement.
    pub subnet_policy: RdmaSubnetPolicy,
    /// Desired connections per compatible remote NIC.
    pub per_remote: usize,
    /// Minimum total connections for this peer.
    pub target: usize,
    /// Maximum active connections for this peer.
    pub max: usize,
    /// Number of connections the caller can start now.
    pub limit: usize,
}

/// Return original candidate indices in launch order. Exclude blocked NICs
/// from `candidates` and include fixed connections in their session counts.
/// `route_uses` gives the fixed count for one exact port/GID pair. `draws`
/// supplies random choices for additions above the per-NIC targets.
///
/// Optimize the sum of squared local counts for the selected remote demands.
/// Plan ahead for at least one round of remote coverage, returning only the
/// requested prefix. The horizon is the larger of 64 and the number of
/// eligible remote NICs, independent of potentially enormous configured goals.
pub fn plan_additions(
    candidates: &[Candidate<'_>],
    plan: AdditionPlan<'_>,
    mut draws: impl FnMut() -> [u64; 2],
    route_uses: impl Fn(usize) -> usize,
) -> Vec<usize> {
    if plan.limit == 0 || plan.existing_remotes.len() >= plan.max {
        return Vec::new();
    }
    // Apply soft penalties separately to each remote. A blacklisted route
    // remains an option only when that NIC has no other allowed path.
    let allowed = candidates
        .iter()
        .enumerate()
        .filter(|(_, c)| c.path.allowed(plan.subnet_policy));
    let healthy: HashSet<_> = allowed
        .clone()
        .filter(|(_, c)| !c.blacklisted)
        .map(|(_, c)| c.path.remote)
        .collect();
    let mut eligible: Vec<_> = allowed
        .filter(|(_, c)| !c.blacklisted || !healthy.contains(c.path.remote))
        .map(|(index, c)| (index, c.path))
        .collect();
    if eligible.is_empty() {
        return Vec::new();
    }
    let mut remotes = eligible_remote_nics(eligible.iter().map(|(_, p)| *p), plan.subnet_policy);
    remotes.sort_by_key(|name| plan.avoided_remote_nics.contains(name));
    retain_preferred_paths_per_remote(&mut eligible, plan.subnet_policy, |(_, p)| *p);
    let mut routes = Routes::new();
    for (index, path) in eligible {
        routes
            .entry(path.remote)
            .or_default()
            .push((path.local_index, index));
    }

    let mut names = plan.existing_remotes.to_owned();
    let mut projected = candidates.to_owned();
    let mut chosen = Vec::new();
    let blocked = HashSet::new();
    let horizon = remotes.len().max(64).min(plan.max - names.len());
    for _ in 0..horizon {
        let remote = match next_connection_action(
            &remotes,
            &names,
            &blocked,
            plan.per_remote,
            plan.target,
            plan.max,
        ) {
            Some(ReconcileAction::ConnectCoverage(remote)) => remote,
            Some(ReconcileAction::ConnectTarget) => {
                let preference = PathPreference {
                    remote_device: None,
                    avoided_remote_nics: plan.avoided_remote_nics,
                };
                let Some(index) = choose_path(&projected, preference, plan.subnet_policy, draws())
                else {
                    break;
                };
                projected[index].path.remote.to_owned()
            }
            _ => break,
        };
        let local = assign(&routes, &projected, &mut chosen, &remote);
        // Only the end of the augmenting path gains a local connection.
        for candidate in &mut projected {
            if candidate.path.local_index == local {
                candidate.session_local_count = candidate.session_local_count.saturating_add(1);
            }
            if candidate.path.remote == remote {
                candidate.session_remote_count = candidate.session_remote_count.saturating_add(1);
                candidate.remote_load = candidate.remote_load.saturating_add(1);
            }
        }
        names.push(remote);
    }

    // Keep all equally ranked GIDs independently selectable, including
    // when several requests use the same pair of NICs.
    if chosen.is_empty() {
        return chosen;
    }
    chosen.truncate(plan.limit);
    let mut uses: Vec<_> = (0..candidates.len()).map(route_uses).collect();
    for index in &mut chosen {
        let path = candidates[*index].path;
        *index = routes[path.remote]
            .iter()
            .filter(|(local, _)| *local == path.local_index)
            .map(|(_, index)| *index)
            .min_by_key(|&index| uses[index])
            .expect("the assigned path is eligible");
        uses[*index] = uses[*index].saturating_add(1);
    }
    chosen
}

// A new demand can go to any reachable local by rearranging the other
// unlaunched assignments. Adding to a NIC with n paths costs 2*n + 1 in
// squared load, so the least occupied reachable endpoint is optimal.
fn assign(
    routes: &Routes<'_, usize>,
    candidates: &[Candidate<'_>],
    chosen: &mut Vec<usize>,
    remote: &str,
) -> usize {
    let mut assigned = Assigned::new();
    for (slot, &index) in chosen.iter().enumerate() {
        let path = candidates[index].path;
        assigned
            .entry(path.local_index)
            .or_default()
            .push((slot, path.remote));
    }
    let reached = reachable(routes, &assigned, &[(chosen.len(), remote)]);
    let (&destination, mut step) = reached
        .iter()
        .min_by_key(|(local, step)| {
            let candidate = candidates[step.route];
            (
                candidate.session_local_count,
                candidate.local_load,
                step.depth,
                **local,
            )
        })
        .expect("each planned remote has at least one eligible local NIC");
    while let Some(previous) = step.previous {
        chosen[step.slot] = step.route;
        step = &reached[&previous];
    }
    chosen.push(step.route);
    destination
}

// Each remote has (local NIC, route index) choices. Each local has
// (slot index, remote NIC) assignments that could be moved elsewhere.
pub(crate) type Routes<'a, L> = HashMap<&'a str, Vec<(L, usize)>>;
pub(crate) type Assigned<'a, L> = HashMap<L, Vec<(usize, &'a str)>>;

pub(crate) struct Step<L> {
    previous: Option<L>,
    pub(crate) slot: usize,
    pub(crate) route: usize,
    pub(crate) depth: usize,
}

/// Find shortest alternating paths through the movable assignments. Keep
/// the first route to each local NIC so equal GIDs do not multiply the work.
pub(crate) fn reachable<'a, L: Copy + Eq + Hash>(
    routes: &Routes<'a, L>,
    assigned: &Assigned<'a, L>,
    roots: &[(usize, &'a str)],
) -> HashMap<L, Step<L>> {
    let mut reached = HashMap::new();
    let mut visited = HashSet::new();
    let mut queue: VecDeque<_> = roots.iter().map(|&slot| (slot, None, 1)).collect();
    while let Some(((slot, remote), previous, depth)) = queue.pop_front() {
        if !visited.insert(remote) {
            continue;
        }
        let Some(choices) = routes.get(remote) else {
            continue;
        };
        for &(local, route) in choices {
            if let Entry::Vacant(entry) = reached.entry(local) {
                entry.insert(Step {
                    previous,
                    slot,
                    route,
                    depth,
                });
                if let Some(slots) = assigned.get(&local) {
                    queue.extend(slots.iter().map(|&s| (s, Some(local), depth + 1)));
                }
            }
        }
    }
    reached
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        PathClass, path_candidate,
        rebalance::{ExistingStripe, Replacement, choose_rebalance},
    };

    const REMOTES: [&str; 3] = ["r0", "r1", "r2"];
    const LOCALS: [&str; 3] = ["l0", "l1", "l2"];

    fn topology(masks: [u8; 3]) -> Vec<Candidate<'static>> {
        let mut graph = Vec::new();
        for (remote, mask) in REMOTES.into_iter().zip(masks) {
            for local in 0..3 {
                if mask & (1 << local) != 0 {
                    let mut path = path_candidate(remote, true);
                    path.local_index = local;
                    graph.push(Candidate {
                        path,
                        blacklisted: false,
                        session_local_count: 0,
                        session_remote_count: 0,
                        local_load: 0,
                        remote_load: 0,
                    });
                }
            }
        }
        graph
    }

    fn goals(avoided: &HashSet<String>) -> AdditionPlan<'_> {
        AdditionPlan {
            existing_remotes: &[],
            avoided_remote_nics: avoided,
            subnet_policy: RdmaSubnetPolicy::Prefer,
            per_remote: 1,
            target: 1,
            max: 16,
            limit: 8,
        }
    }

    fn plan(candidates: &[Candidate<'_>], request: AdditionPlan<'_>) -> Vec<usize> {
        plan_additions(candidates, request, || [0, 0], |_| 0)
    }

    #[test]
    fn first_launch_accounts_for_other_remotes_even_with_a_one_path_window() {
        // The greedy choices l1, l0, l0 leave l2 empty. The last demand
        // can use l1 if the first connection goes to l2 instead.
        let graph = topology([0b110, 0b011, 0b011]);
        let avoided = HashSet::new();
        let paths = plan(&graph, goals(&avoided));
        assert_eq!(paths, [1, 2, 5]);
        let mut request = goals(&avoided);
        request.limit = 1;
        assert_eq!(plan(&graph, request), [1]);
    }

    #[test]
    fn per_remote_filters_and_exact_route_counts_preserve_gid_fallbacks() {
        let mut graph = topology([0b111, 0b011, 0b001]);
        graph[0].path.class = PathClass::RoceOther;
        graph[1].path.same_connectivity_domain = false;
        graph[3].blacklisted = true;
        graph[5].blacklisted = true;
        graph.push(graph[2]); // Second GID on r0-l2.
        let avoided = HashSet::from(["r1".to_owned()]);
        let mut request = goals(&avoided);
        request.per_remote = 2;
        let choices = plan_additions(&graph, request, || [0, 0], |index| usize::from(index == 2));
        // r1 uses its non-penalized NIC. r2 has only a penalized one.
        assert_eq!(choices, [6, 5, 4, 2, 5, 4]);
        graph[5].path.same_connectivity_domain = false;
        let mut request = goals(&avoided);
        request.subnet_policy = RdmaSubnetPolicy::Require;
        assert_eq!(plan(&graph, request), [2, 4]);
    }

    #[test]
    fn reserved_connections_consume_capacity_and_total_fills_respect_avoidance() {
        let mut graph = topology([1, 2, 4]);
        graph[0].session_local_count = 1;
        graph[0].session_remote_count = 1;
        let avoided = HashSet::from(["r1".to_owned()]);
        let existing = ["r0".to_owned()];
        let mut request = goals(&avoided);
        request.existing_remotes = &existing;
        request.max = 2;
        assert_eq!(plan(&graph, request), [2]);

        let mut request = goals(&avoided);
        request.existing_remotes = &existing;
        request.per_remote = 0;
        request.target = 5;
        let choices = plan(&graph, request);
        assert_eq!(choices.len(), 4);
        assert!(!choices.contains(&1));
        assert_eq!(choices[0], 2);
    }

    #[test]
    fn huge_targets_cannot_create_unbounded_slot_lists() {
        let graph = topology([1, 2, 4]);
        let avoided = HashSet::new();
        let mut request = goals(&avoided);
        request.max = u32::MAX as usize;
        request.per_remote = request.max;
        request.target = request.max;
        request.limit = request.max;
        assert_eq!(plan(&graph, request).len(), 64);
    }

    fn score(counts: [usize; 3]) -> usize {
        counts.iter().map(|n| n * n).sum()
    }

    fn optimum(slots: &[u8], counts: [usize; 3]) -> usize {
        let Some((&mask, rest)) = slots.split_first() else {
            return score(counts);
        };
        (0..3)
            .filter(|local| mask & (1 << local) != 0)
            .map(|local| {
                let mut next = counts;
                next[local] += 1;
                optimum(rest, next)
            })
            .min()
            .unwrap()
    }

    fn graphs() -> impl Iterator<Item = [u8; 3]> {
        (1..8).flat_map(|a| (1..8).flat_map(move |b| (1..8).map(move |c| [a, b, c])))
    }

    #[test]
    fn additions_match_brute_force_on_every_three_by_three_graph() {
        for masks in graphs() {
            let mut graph = topology(masks);
            for fixed in [[0, 0, 0], [2, 1, 0]] {
                for c in &mut graph {
                    c.session_local_count = fixed[c.path.local_index];
                    c.local_load = c.path.local_index as u64 * 100;
                }
                let existing = vec!["retired".into(); fixed.iter().sum()];
                for rounds in 1..=2 {
                    let avoided = HashSet::new();
                    let mut request = goals(&avoided);
                    request.per_remote = rounds;
                    request.existing_remotes = &existing;
                    let choices = plan(&graph, request);
                    let mut counts = fixed;
                    let mut coverage = HashMap::new();
                    for index in choices {
                        let path = graph[index].path;
                        counts[path.local_index] += 1;
                        *coverage.entry(path.remote).or_insert(0) += 1;
                    }
                    assert!(REMOTES.iter().all(|r| coverage[r] == rounds));
                    assert_eq!(
                        score(counts),
                        optimum(&masks.repeat(rounds), fixed),
                        "{masks:?} fixed {fixed:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn rebalancing_converges_from_every_assignment_on_three_by_three_graphs() {
        for masks in graphs() {
            let graph = topology(masks);
            let replacements: Vec<_> = graph
                .iter()
                .map(|c| Replacement {
                    local: LOCALS[c.path.local_index],
                    remote: c.path.remote,
                    local_load: 0,
                    remote_load: 1,
                })
                .collect();
            for state in 0..27 {
                let locals = [state % 3, state / 3 % 3, state / 9];
                if locals
                    .iter()
                    .zip(masks)
                    .any(|(l, mask)| mask & (1 << l) == 0)
                {
                    continue;
                }
                let mut stripes: Vec<_> = REMOTES
                    .iter()
                    .zip(locals)
                    .map(|(remote, l)| ExistingStripe {
                        local: LOCALS[l],
                        remote,
                        local_load: 1,
                        remote_load: 1,
                        remote_advertised: true,
                    })
                    .collect();
                let mut seen = HashSet::new();
                while let Some((i, j)) = choose_rebalance(&stripes, &replacements, 1, 2) {
                    assert!(
                        seen.insert(stripes.iter().map(|s| s.local).collect::<Vec<_>>()),
                        "cycle on {masks:?}"
                    );
                    assert_eq!(stripes[i].remote, replacements[j].remote);
                    stripes[i].local = replacements[j].local;
                }
                let counts = LOCALS.map(|l| stripes.iter().filter(|s| s.local == l).count());
                assert_eq!(
                    score(counts),
                    optimum(&masks, [0; 3]),
                    "{masks:?} from {locals:?}"
                );
            }
        }
    }
}
