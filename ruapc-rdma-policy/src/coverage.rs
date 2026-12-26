//! Select the next connection or replacement to meet per-NIC coverage targets.

use std::collections::{HashMap, HashSet};

use super::{Path, RdmaSubnetPolicy};

/// List compatible remote NICs with the least flexible first. Count distinct
/// local NICs on each remote's preferred paths. Ties retain first-seen order,
/// and only a required subnet can exclude a remote from coverage.
pub fn eligible_remote_nics<'a>(
    paths: impl IntoIterator<Item = Path<'a>>,
    subnet_policy: RdmaSubnetPolicy,
) -> Vec<String> {
    let mut choices = HashMap::new();
    let mut remotes = Vec::new();
    for path in paths.into_iter().filter(|p| p.allowed(subnet_policy)) {
        let rank = path.preference();
        let (best, locals) = choices.entry(path.remote).or_insert_with(|| {
            remotes.push(path.remote);
            (rank, HashSet::new())
        });
        if rank < *best {
            *best = rank;
            locals.clear();
        }
        if rank == *best {
            locals.insert(path.local_index);
        }
    }
    remotes.sort_by_key(|remote| choices[remote].1.len());
    remotes.into_iter().map(str::to_owned).collect()
}

/// Desired active count for a peer. Count all compatible remote NICs
/// before excluding temporarily blocked paths. Pass this as the limit for
/// both additions and coverage replacements in the same planning pass.
pub fn connection_target(
    remote_count: usize,
    min_per_remote: usize,
    target: usize,
    max: usize,
) -> usize {
    remote_count
        .saturating_mul(min_per_remote)
        .max(target)
        .min(max)
}

/// A single action for the peer's connection controller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileAction {
    /// Add a connection to the named NIC to increase its coverage.
    ConnectCoverage(String),
    /// At the connection cap, move a connection to improve coverage.
    ReplaceCoverage {
        /// NIC to connect to.
        remote: String,
        /// NIC from which to withdraw a connection after successful setup.
        victim: String,
    },
    /// Add a connection to meet the total target without pinning a NIC.
    ConnectTarget,
}

/// Choose one action from the current healthy snapshot. For a parallel fill,
/// include already assigned paths in the snapshot. Release each reservation
/// when the connection is committed or its attempt fails.
///
/// Supply the eligible NICs in preference order and one entry in
/// `healthy_remotes` per live connection, including repeats and retired NICs.
/// NICs in `blocked` cannot receive new connections this pass. Coverage up to
/// `min_per_remote` takes priority over the total `target`. The cap `max`
/// applies to both. An unmet target can still request a connection before
/// discovery has supplied any NICs. [`None`] means no action is due this pass.
pub fn next_connection_action(
    remote_names: &[String],
    healthy_remotes: &[String],
    blocked: &HashSet<String>,
    min_per_remote: usize,
    target: usize,
    max: usize,
) -> Option<ReconcileAction> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for remote in healthy_remotes {
        *counts.entry(remote).or_default() += 1;
    }
    // Cover missing NICs before filling others to their minimum.
    if let Some((remote, count)) = remote_names
        .iter()
        .filter(|remote| !blocked.contains(*remote))
        .map(|remote| (remote, counts.get(remote.as_str()).copied().unwrap_or(0)))
        .filter(|(_, count)| *count < min_per_remote)
        .min_by_key(|(_, count)| *count)
    {
        if healthy_remotes.len() < max {
            return Some(ReconcileAction::ConnectCoverage(remote.clone()));
        }

        // Recover slots from NICs that are no longer eligible first. If
        // the cap cannot cover every minimum, move only from a NIC with
        // at least two more connections. That improves coverage without
        // moving a sole connection or oscillating between equal counts.
        let eligible: HashSet<&str> = remote_names.iter().map(String::as_str).collect();
        let victim = healthy_remotes
            .iter()
            .map(String::as_str)
            .filter(|candidate| !eligible.contains(candidate))
            .max_by_key(|candidate| counts.get(candidate).copied().unwrap_or(0))
            .or_else(|| {
                remote_names
                    .iter()
                    .map(String::as_str)
                    .filter(|candidate| {
                        counts.get(candidate).copied().unwrap_or(0) >= count.saturating_add(2)
                    })
                    .max_by_key(|candidate| counts.get(candidate).copied().unwrap_or(0))
            });
        // No donor can improve the least-covered NIC, so none can
        // improve any of the more-covered remaining NICs either.
        return victim.map(|victim| ReconcileAction::ReplaceCoverage {
            remote: remote.clone(),
            victim: victim.to_owned(),
        });
    }
    if !blocked.is_empty() && remote_names.iter().all(|nic| blocked.contains(nic)) {
        return None;
    }
    (healthy_remotes.len() < target.min(max)).then_some(ReconcileAction::ConnectTarget)
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::super::{PathClass, path_candidate};

    #[test]
    fn connection_target_combines_coverage_and_total_floor_within_the_cap() {
        assert_eq!(connection_target(2, 0, 4, 8), 4);
        assert_eq!(connection_target(2, 1, 4, 8), 4);
        assert_eq!(connection_target(2, 3, 4, 8), 6);
        assert_eq!(connection_target(2, usize::MAX, 4, 8), 8);
    }

    #[test]
    fn an_undiscovered_peer_keeps_its_fill_target() {
        assert_eq!(
            next_connection_action(&[], &[], &HashSet::new(), 1, 1, 1),
            Some(ReconcileAction::ConnectTarget)
        );
        assert_eq!(
            next_connection_action(&[], &[], &HashSet::new(), 1, 1, 0),
            None
        );
    }

    #[test]
    fn coverage_keeps_remote_nics_with_less_preferred_paths() {
        let mut preferred = path_candidate("preferred", true);
        preferred.class = PathClass::InfiniBand;
        let mut fallback = path_candidate("fallback", false);
        fallback.class = PathClass::RoceOther;

        assert_eq!(
            eligible_remote_nics([preferred, fallback], RdmaSubnetPolicy::Prefer),
            ["preferred", "fallback"],
        );
    }

    #[test]
    fn coverage_requires_one_matching_local_path_and_preserves_order() {
        let candidates = [
            path_candidate("a", false),
            path_candidate("b", true),
            path_candidate("a", true),
            path_candidate("b", true),
            path_candidate("c", false),
        ];
        assert_eq!(
            eligible_remote_nics(candidates, RdmaSubnetPolicy::Require),
            ["b", "a"],
        );
        assert_eq!(
            eligible_remote_nics(candidates, RdmaSubnetPolicy::Prefer),
            ["a", "b", "c"],
        );
    }

    #[test]
    fn coverage_prioritizes_remotes_with_fewer_distinct_preferred_local_nics() {
        let route = |local_index, remote, same_domain| Path {
            local_index,
            ..path_candidate(remote, same_domain)
        };
        let paths = [
            route(0, "flexible", true),
            route(1, "flexible", true),
            route(0, "restricted", true),
            route(0, "restricted", true), // A second GID on the same NIC.
            route(1, "restricted", false),
            route(0, "single", false),
        ];
        let remotes = eligible_remote_nics(paths, RdmaSubnetPolicy::Prefer);
        assert_eq!(remotes, ["restricted", "single", "flexible"]);
        assert_eq!(
            next_connection_action(&remotes, &[], &HashSet::new(), 1, 1, 3),
            Some(ReconcileAction::ConnectCoverage("restricted".into())),
        );
        assert_eq!(
            eligible_remote_nics(paths, RdmaSubnetPolicy::Require),
            ["restricted", "flexible"],
        );
    }

    #[test]
    fn coverage_skips_remote_nics_without_matching_paths() {
        let candidates = [
            path_candidate("outside_domain", false),
            path_candidate("a", true),
            path_candidate("a", true),
            path_candidate("b", true),
        ];
        let remotes = eligible_remote_nics(candidates, RdmaSubnetPolicy::Require);
        assert_eq!(
            next_connection_action(&remotes, &[], &HashSet::new(), 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("a".into())),
        );
        assert_eq!(
            next_connection_action(&remotes, &["a".into()], &HashSet::new(), 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("b".into())),
        );
        assert!(
            eligible_remote_nics(candidates[..1].iter().copied(), RdmaSubnetPolicy::Require)
                .is_empty()
        );
        assert!(eligible_remote_nics([], RdmaSubnetPolicy::Prefer).is_empty());
        assert!(eligible_remote_nics([], RdmaSubnetPolicy::Require).is_empty());
    }

    #[test]
    fn reconcile_coverage_before_target() {
        let remotes = ["a".into(), "b".into()];
        assert_eq!(
            next_connection_action(&remotes, &["a".into()], &HashSet::new(), 1, 3, 4,),
            Some(ReconcileAction::ConnectCoverage("b".into())),
        );
        assert_eq!(
            next_connection_action(
                &remotes,
                &["a".into(), "b".into()],
                &HashSet::new(),
                1,
                3,
                4,
            ),
            Some(ReconcileAction::ConnectTarget),
        );
    }

    #[test]
    fn blocked_coverage_falls_back_to_target() {
        assert_eq!(
            next_connection_action(
                &["a".into(), "b".into()],
                &["a".into()],
                &HashSet::from(["b".into()]),
                1,
                2,
                4,
            ),
            Some(ReconcileAction::ConnectTarget)
        );
    }

    #[test]
    fn coverage_replaces_redundant_connections_at_the_cap() {
        assert_eq!(
            next_connection_action(
                &["a".into(), "b".into()],
                &["a".into(), "a".into()],
                &HashSet::new(),
                1,
                2,
                2,
            ),
            Some(ReconcileAction::ReplaceCoverage {
                remote: "b".into(),
                victim: "a".into(),
            }),
        );
    }

    #[test]
    fn coverage_replaces_ineligible_nics_before_eligible_redundancy() {
        assert_eq!(
            next_connection_action(
                &["a".into(), "b".into()],
                &["a".into(), "a".into(), "retired".into()],
                &HashSet::new(),
                1,
                3,
                3,
            ),
            Some(ReconcileAction::ReplaceCoverage {
                remote: "b".into(),
                victim: "retired".into(),
            }),
        );
    }

    #[test]
    fn insufficient_cap_preserves_sole_coverage_without_oscillation() {
        assert!(
            next_connection_action(
                &["a".into(), "b".into(), "c".into()],
                &["a".into(), "b".into()],
                &HashSet::new(),
                2,
                2,
                2,
            )
            .is_none(),
        );
    }

    #[test]
    fn replanning_failed_coverage_leaves_capacity_for_later_nics() {
        let remotes = ["a".into(), "b".into(), "c".into()];
        assert_eq!(
            next_connection_action(&remotes, &[], &HashSet::new(), 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("a".into())),
        );
        // A failed connection is blocked, but never enters the healthy snapshot.
        let blocked = HashSet::from(["a".into()]);
        assert_eq!(
            next_connection_action(&remotes, &[], &blocked, 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("b".into())),
        );
        assert_eq!(
            next_connection_action(&remotes, &["b".into()], &blocked, 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("c".into())),
        );
    }

    #[test]
    fn bounded_replanning_prioritizes_missing_nics() {
        let remotes: Vec<String> = (0..8).map(|index| format!("nic{index}")).collect();
        for (min, max, initial_count, initial_nic, expected_counts) in [
            (8, 16, 1, 0, vec![2; 8]),
            (8, 16, 16, 0, vec![2; 8]),
            (8, 16, 16, 7, vec![2; 8]),
            (16, 16, 16, 7, vec![2; 8]),
            (1, 16, 1, 0, vec![1; 8]),
            (1, 4, 1, 0, vec![1, 1, 1, 1, 0, 0, 0, 0]),
            (1, 4, 4, 0, vec![1, 1, 1, 1, 0, 0, 0, 0]),
            (8, 4, 1, 0, vec![1, 1, 1, 1, 0, 0, 0, 0]),
        ] {
            let mut healthy = vec![remotes[initial_nic].clone(); initial_count];
            // Match reconcile_peer: replan after every attempt,
            // with this bound shared by additions and replacements.
            for _ in 0..max + remotes.len() {
                let Some(action) =
                    next_connection_action(&remotes, &healthy, &HashSet::new(), min, 1, max)
                else {
                    break;
                };
                match action {
                    ReconcileAction::ConnectCoverage(remote) => healthy.push(remote),
                    ReconcileAction::ReplaceCoverage { remote, victim } => {
                        let index = healthy.iter().position(|nic| *nic == victim).unwrap();
                        healthy[index] = remote;
                    }
                    ReconcileAction::ConnectTarget => panic!("coverage already meets target"),
                }
                assert!(healthy.len() <= max);
            }
            let counts: Vec<usize> = remotes
                .iter()
                .map(|remote| healthy.iter().filter(|nic| *nic == remote).count())
                .collect();
            assert_eq!(
                counts, expected_counts,
                "min={min}, max={max}, initial={initial_count} on nic{initial_nic}"
            );
            assert!(
                next_connection_action(&remotes, &healthy, &HashSet::new(), min, 1, max).is_none(),
                "bounded pass did not finish: min={min}, max={max}, initial={initial_count} on nic{initial_nic}",
            );
        }
    }

    #[test]
    fn coverage_actions_are_bounded_and_converge_with_insufficient_capacity() {
        let remotes = ["a".to_owned(), "b".to_owned(), "c".to_owned()];
        for distribution in 0..256usize {
            let mut initial = Vec::new();
            for (index, name) in ["a", "b", "c", "retired"].into_iter().enumerate() {
                initial.extend(std::iter::repeat_n(
                    name.to_owned(),
                    (distribution >> (2 * index)) & 3,
                ));
            }
            for min in 1..=3 {
                for extra_capacity in 0..=2 {
                    for blocked in [HashSet::new(), HashSet::from(["b".to_owned()])] {
                        let max = initial.len() + extra_capacity;
                        let mut healthy = initial.clone();
                        for _ in 0..max + remotes.len() {
                            let Some(action) =
                                next_connection_action(&remotes, &healthy, &blocked, min, max, max)
                            else {
                                break;
                            };
                            match action {
                                ReconcileAction::ConnectCoverage(remote) => {
                                    assert!(!blocked.contains(&remote));
                                    healthy.push(remote);
                                }
                                ReconcileAction::ReplaceCoverage { remote, victim } => {
                                    assert!(!blocked.contains(&remote));
                                    if remotes.contains(&victim) {
                                        let count = |name: &str| {
                                            healthy.iter().filter(|nic| *nic == name).count()
                                        };
                                        assert!(count(&victim) >= count(&remote) + 2);
                                    }
                                    let index =
                                        healthy.iter().position(|nic| *nic == victim).unwrap();
                                    healthy[index] = remote;
                                }
                                ReconcileAction::ConnectTarget => healthy.push("a".into()),
                            }
                            assert!(healthy.len() <= max);
                        }
                        assert!(
                            next_connection_action(&remotes, &healthy, &blocked, min, max, max)
                                .is_none()
                        );
                        for remote in &remotes {
                            let count = healthy.iter().filter(|nic| *nic == remote).count();
                            if count < min && !blocked.contains(remote) {
                                assert_eq!(healthy.len(), max);
                                assert!(healthy.iter().all(|nic| remotes.contains(nic)));
                                for other in &remotes {
                                    assert!(
                                        healthy.iter().filter(|nic| *nic == other).count()
                                            <= count + 1
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
