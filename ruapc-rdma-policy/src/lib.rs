#![doc = include_str!("../README.md")]

pub mod assignment;
pub mod coverage;
pub mod rebalance;
pub mod route;

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

/// Policy for selecting paths based on configured RDMA subnets.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum RdmaSubnetPolicy {
    /// Favor a shared connectivity domain when one is available.
    #[default]
    Prefer,
    /// Exclude all paths outside a shared connectivity domain.
    Require,
}

/// Link classes in preference order, most preferred first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PathClass {
    /// Native InfiniBand.
    InfiniBand,
    /// RDMA over Converged Ethernet v2.
    RoceV2,
    /// Other compatible Ethernet paths.
    RoceOther,
}

/// Negotiated path attributes shared by placement, coverage and migration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Path<'a> {
    /// Stable local NIC index shared across its ports and GIDs.
    pub local_index: usize,
    /// Peer-local NIC name, shared across its ports and GIDs.
    pub remote: &'a str,
    /// Both addresses belong to one configured connectivity domain.
    pub same_connectivity_domain: bool,
    /// Link class of the negotiated pair.
    pub class: PathClass,
}

impl Path<'_> {
    fn allowed(self, policy: RdmaSubnetPolicy) -> bool {
        policy != RdmaSubnetPolicy::Require || self.same_connectivity_domain
    }

    fn preference(self) -> (bool, PathClass) {
        (!self.same_connectivity_domain, self.class)
    }
}

/// Snapshot of one usable NIC pair for [`choose_path`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Candidate<'a> {
    /// Attributes shared with the coverage and migration policies.
    pub path: Path<'a>,
    /// Temporarily penalize this pair after a connection failure.
    pub blacklisted: bool,
    /// Active and reserved paths in this session on the local NIC.
    pub session_local_count: usize,
    /// Active and reserved paths in this session on the remote NIC.
    pub session_remote_count: usize,
    /// Current number of connections on the local NIC.
    pub local_load: u64,
    /// Estimated connection count on the remote NIC. Use the same value
    /// for every path to that NIC. The first eligible path supplies its load.
    pub remote_load: u64,
}

/// Per-attempt constraints, applied before subnet and link preferences.
#[derive(Clone, Copy, Debug)]
pub struct PathPreference<'a> {
    /// Only consider paths to this NIC when set.
    pub remote_device: Option<&'a str>,
    /// Avoid these NICs when at least one alternative remains.
    pub avoided_remote_nics: &'a HashSet<String>,
}

/// Local devices that can take over a stalled connection attempt. Respect
/// any required remote and subnet. A penalized path or an avoided remote
/// alone is insufficient reason to abandon a potentially usable attempt.
/// The caller checks worker availability again at the time of failover.
pub fn alternate_local_devices(
    candidates: &[Candidate<'_>],
    current: usize,
    preference: PathPreference<'_>,
    subnet_policy: RdmaSubnetPolicy,
) -> Vec<usize> {
    let mut devices = Vec::new();
    for candidate in candidates {
        let path = candidate.path;
        if path.local_index != current
            && !candidate.blacklisted
            && path.allowed(subnet_policy)
            && preference.remote_device.map_or_else(
                || !preference.avoided_remote_nics.contains(path.remote),
                |required| required == path.remote,
            )
            && !devices.contains(&path.local_index)
        {
            devices.push(path.local_index);
        }
    }
    devices
}

/// Return the original slice index of the preferred path, or [`None`] if
/// the required NIC or subnet leaves no eligible candidate.
///
/// Enforce the required NIC and subnet before applying NIC avoidance and
/// pair penalties. Fall back at each soft filter if it eliminates every
/// choice. Within the preferred subnet and link class, minimize this
/// session's remote and then local counts, including in-flight reservations.
/// Use the caller's two random draws to compare two
/// distinct remaining remote NICs in first-seen order, favoring the first
/// draw on a load tie. For that remote, minimize local load, then local
/// device index, then input position.
pub fn choose_path(
    candidates: &[Candidate<'_>],
    preference: PathPreference<'_>,
    subnet_policy: RdmaSubnetPolicy,
    draws: [u64; 2],
) -> Option<usize> {
    let mut eligible: Vec<_> = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            candidate.path.allowed(subnet_policy)
                && preference
                    .remote_device
                    .is_none_or(|required| candidate.path.remote == required)
        })
        .collect();
    // A retry often avoids just the NIC of the previous attempt.
    let avoided = preference.avoided_remote_nics;
    if avoided.len() == 1 {
        let excluded = avoided.iter().next().unwrap();
        retain_if_any(&mut eligible, |(_, candidate)| {
            candidate.path.remote != excluded
        });
    } else if !avoided.is_empty() {
        retain_if_any(&mut eligible, |(_, candidate)| {
            !avoided.contains(candidate.path.remote)
        });
    }
    retain_if_any(&mut eligible, |(_, candidate)| !candidate.blacklisted);
    rank_paths(eligible, draws)
}

/// Select a second remote NIC while a single-slot open is still pending.
/// The same local NIC can reach both. Exclude the pending remote, avoided
/// NICs and penalized pairs unconditionally, then apply normal path ranking.
/// Return the original candidate index, or `None` to keep waiting.
pub fn choose_hedge(
    candidates: &[Candidate<'_>],
    pending_remote: &str,
    avoided: &HashSet<String>,
    subnet_policy: RdmaSubnetPolicy,
    draws: [u64; 2],
) -> Option<usize> {
    let eligible = candidates
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            c.path.remote != pending_remote
                && !c.blacklisted
                && !avoided.contains(c.path.remote)
                && c.path.allowed(subnet_policy)
        })
        .collect();
    rank_paths(eligible, draws)
}

fn rank_paths(mut eligible: Vec<(usize, &Candidate<'_>)>, draws: [u64; 2]) -> Option<usize> {
    // Session counts remain significant after every NIC has a path. Other
    // sessions can affect tie-breaking without concentrating this peer.
    let rank = |candidate: &Candidate<'_>| {
        (
            candidate.path.preference(),
            candidate.session_remote_count,
            candidate.session_local_count,
        )
    };
    let best = eligible
        .iter()
        .map(|(_, candidate)| rank(candidate))
        .min()?;
    eligible.retain(|(_, candidate)| rank(candidate) == best);

    // Give each remote NIC one entry, even when it has many local routes.
    // Keep the first route's load alongside its name to avoid hashing it again.
    let mut seen = HashSet::new();
    let mut remotes = Vec::new();
    for group in eligible.chunk_by(|(_, a), (_, b)| a.path.remote == b.path.remote) {
        let candidate = group[0].1;
        if seen.insert(candidate.path.remote) {
            remotes.push(candidate);
        }
    }
    let chosen = if remotes.len() == 1 {
        remotes[0]
    } else {
        let a = draws[0] as usize % remotes.len();
        let mut b = draws[1] as usize % (remotes.len() - 1);
        if b >= a {
            b += 1;
        }
        if remotes[b].remote_load < remotes[a].remote_load {
            remotes[b]
        } else {
            remotes[a]
        }
    };

    eligible
        .into_iter()
        .filter(|(_, candidate)| candidate.path.remote == chosen.path.remote)
        .min_by_key(|(_, candidate)| (candidate.local_load, candidate.path.local_index))
        .map(|(index, _)| index)
}

/// Retain each remote NIC's preferred subnet and then its best link class,
/// preserving input order. A better class on one NIC cannot hide the
/// replacement paths of another.
///
/// Callers can keep their own path handles and indices in the vector. The
/// projection may run more than once per entry. Exclude unreachable paths
/// before calling this function. For migration also exclude penalized pairs.
pub fn retain_preferred_paths_per_remote<'a, T>(
    eligible: &mut Vec<T>,
    subnet_policy: RdmaSubnetPolicy,
    path: impl Fn(&T) -> Path<'a>,
) {
    let mut best = HashMap::new();
    for route in eligible.iter().map(&path) {
        let rank = route.preference();
        let current = best.entry(route.remote).or_insert(rank);
        *current = rank.min(*current);
    }
    eligible.retain(|entry| {
        let route = path(entry);
        route.allowed(subnet_policy) && route.preference() == best[route.remote]
    });
}

fn retain_if_any<T>(items: &mut Vec<T>, predicate: impl Fn(&T) -> bool) {
    if items.iter().any(&predicate) {
        items.retain(predicate);
    }
}

#[cfg(test)]
fn path_candidate(remote: &str, same_connectivity_domain: bool) -> Path<'_> {
    Path {
        local_index: 0,
        remote,
        same_connectivity_domain,
        class: PathClass::RoceV2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hedge_requires_a_distinct_eligible_remote_even_on_the_same_local_device() {
        let mut paths = [
            candidate(0, "a", false),
            candidate(0, "a", false),
            candidate(0, "b", true),
            candidate(0, "c", false),
            candidate(1, "d", false),
            candidate(0, "e", false),
        ];
        paths[1].path.local_index = 1;
        paths[4].path.same_connectivity_domain = true;
        let avoided = HashSet::from(["c".to_owned()]);
        let pick =
            |paths: &[Candidate<'_>], policy| choose_hedge(paths, "a", &avoided, policy, [0, 1]);
        assert_eq!(pick(&paths[..4], RdmaSubnetPolicy::Prefer), None);
        assert_eq!(pick(&paths, RdmaSubnetPolicy::Prefer), Some(4));
        paths[4].blacklisted = true;
        assert_eq!(pick(&paths, RdmaSubnetPolicy::Require), None);
        assert_eq!(pick(&paths, RdmaSubnetPolicy::Prefer), Some(5));
    }

    #[test]
    fn setup_alternatives_respect_subnets_and_route_penalties() {
        let route = |index, remote, same, penalized| {
            let mut c = candidate(0, remote, penalized);
            c.path.local_index = index;
            c.path.same_connectivity_domain = same;
            c
        };
        let paths = [
            route(0, "a", true, false),
            route(1, "a", false, false),
            route(2, "a", true, true),
            route(3, "b", true, false),
            route(3, "b", true, false),
            route(4, "c", true, false),
        ];
        let avoided = HashSet::from(["c".to_owned()]);
        let alternatives = |remote_device, subnet| {
            let preference = PathPreference {
                remote_device,
                avoided_remote_nics: &avoided,
            };
            alternate_local_devices(&paths, 0, preference, subnet)
        };
        assert!(alternatives(Some("a"), RdmaSubnetPolicy::Require).is_empty());
        assert_eq!(alternatives(Some("a"), RdmaSubnetPolicy::Prefer), [1]);
        assert_eq!(alternatives(None, RdmaSubnetPolicy::Require), [3]);
    }

    #[test]
    fn soft_filters_fall_back_but_hard_constraint_does_not() {
        let avoided = HashSet::from(["a".to_owned(), "b".to_owned()]);
        let candidates = [candidate(0, "a", true), candidate(1, "b", true)];
        assert!(
            choose_path(
                &candidates,
                PathPreference {
                    remote_device: Some("missing"),
                    avoided_remote_nics: &avoided,
                },
                RdmaSubnetPolicy::Prefer,
                [0, 1],
            )
            .is_none()
        );
        assert!(
            choose_path(
                &candidates,
                PathPreference {
                    remote_device: None,
                    avoided_remote_nics: &avoided,
                },
                RdmaSubnetPolicy::Prefer,
                [0, 1],
            )
            .is_some()
        );
    }

    #[test]
    fn subnet_precedes_link_class() {
        let mut ib = candidate(0, "ib", false);
        ib.path.class = PathClass::InfiniBand;
        let mut roce = candidate(1, "roce", false);
        roce.path.same_connectivity_domain = true;
        assert_eq!(
            choose_path(
                &[ib, roce],
                PathPreference {
                    remote_device: None,
                    avoided_remote_nics: &HashSet::new(),
                },
                RdmaSubnetPolicy::Prefer,
                [0, 1],
            ),
            Some(1)
        );
    }

    #[test]
    fn diversify_both_ends_within_the_preferred_paths() {
        let mut existing = candidate(0, "r0", false);
        let mut remote_only = candidate(1, "r1", false);
        let mut both = candidate(2, "r1", false);
        existing.session_remote_count = 1;
        existing.session_local_count = 1;
        remote_only.session_local_count = 1;
        both.path.local_index = 1;
        both.local_load = 10;
        let pick = |candidates: &[Candidate<'_>]| {
            choose_path(
                candidates,
                PathPreference {
                    remote_device: None,
                    avoided_remote_nics: &HashSet::new(),
                },
                RdmaSubnetPolicy::Prefer,
                [0, 1],
            )
        };
        let mut candidates = [existing, remote_only, both];
        assert_eq!(pick(&candidates), Some(2));
        candidates[2].blacklisted = true;
        assert_eq!(pick(&candidates), Some(1));
        candidates[0].path.class = PathClass::InfiniBand;
        assert_eq!(pick(&candidates), Some(0));
    }

    #[test]
    fn balance_local_reservations_even_after_every_nic_is_covered() {
        for local_nics in 1..=4 {
            for remote_nics in 1..=4 {
                let mut counts = vec![0; local_nics];
                for round in 0..5 {
                    for remote in &["r0", "r1", "r2", "r3"][..remote_nics] {
                        let candidates: Vec<_> = counts
                            .iter()
                            .enumerate()
                            .map(|(index, &count)| {
                                let mut c = candidate(0, remote, false);
                                c.path.local_index = index;
                                c.session_local_count = count;
                                c.session_remote_count = round;
                                c.local_load = index as u64 * 100;
                                c
                            })
                            .collect();
                        let selected = choose_path(
                            &candidates,
                            PathPreference {
                                remote_device: Some(remote),
                                avoided_remote_nics: &HashSet::new(),
                            },
                            RdmaSubnetPolicy::Prefer,
                            [0, 0],
                        )
                        .unwrap();
                        counts[selected] += 1;
                        assert!(counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 1);
                    }
                }
            }
        }
    }

    #[test]
    fn migration_filters_preferences_separately_for_each_remote() {
        let mut native = path_candidate("a", true);
        native.class = PathClass::InfiniBand;
        let fallback = path_candidate("b", false);
        let mut paths = vec![path_candidate("a", true), fallback, native];
        retain_preferred_paths_per_remote(&mut paths, RdmaSubnetPolicy::Prefer, |p| *p);
        assert_eq!(paths, [fallback, native]);
        retain_preferred_paths_per_remote(&mut paths, RdmaSubnetPolicy::Require, |p| *p);
        assert_eq!(paths, [native]);
    }

    #[test]
    fn draws_compare_distinct_remotes_and_keep_original_candidate_indices() {
        let mut candidates = [
            candidate(0, "skipped", true),
            candidate(3, "a", false),
            candidate(3, "a", false),
            candidate(1, "b", false),
            candidate(0, "c", false),
        ];
        candidates[1].path.local_index = 2;
        candidates[2].path.local_index = 1;
        let preference = PathPreference {
            remote_device: None,
            avoided_remote_nics: &HashSet::new(),
        };
        let pick = |draws| choose_path(&candidates, preference, RdmaSubnetPolicy::Prefer, draws);
        // Draw a and b despite the duplicate local routes to a. The lighter
        // c is eligible but was not drawn.
        assert_eq!(pick([0, 0]), Some(3));
        assert_eq!(pick([0, 1]), Some(4));
        // A tie in local load is resolved by the local device index.
        assert_eq!(
            choose_path(
                &candidates,
                PathPreference {
                    remote_device: Some("a"),
                    ..preference
                },
                RdmaSubnetPolicy::Prefer,
                [0, 0],
            ),
            Some(2)
        );
    }

    #[test]
    fn retry_keeps_one_draw_per_nic_even_for_interleaved_routes() {
        let mut first = candidate(1, "a", false);
        first.local_load = 2;
        let mut candidates = [
            first,
            candidate(2, "b", false),
            candidate(1, "a", false),
            candidate(0, "avoid", false),
        ];
        let avoided_remote_nics = HashSet::from(["avoid".to_owned()]);
        let preference = PathPreference {
            remote_device: None,
            avoided_remote_nics: &avoided_remote_nics,
        };
        // The second route to a wins locally. A repeated a must not
        // occupy the second draw and hide b when its load drops.
        let pick = |paths: &[Candidate<'_>]| {
            choose_path(paths, preference, RdmaSubnetPolicy::Prefer, [0, 1])
        };
        assert_eq!(pick(&candidates), Some(2));
        candidates[1].remote_load = 0;
        assert_eq!(pick(&candidates), Some(1));
    }

    #[test]
    fn required_subnet_does_not_fall_back() {
        let candidates = [candidate(0, "a", false), candidate(1, "b", false)];
        assert!(
            choose_path(
                &candidates,
                PathPreference {
                    remote_device: None,
                    avoided_remote_nics: &HashSet::new(),
                },
                RdmaSubnetPolicy::Require,
                [0, 1],
            )
            .is_none()
        );
    }

    #[test]
    fn required_subnet_precedes_soft_penalties() {
        let mut matching = candidate(1, "a", true);
        matching.path.same_connectivity_domain = true;
        let avoided = HashSet::from(["a".to_owned()]);
        assert_eq!(
            choose_path(
                &[matching, candidate(0, "b", false)],
                PathPreference {
                    remote_device: None,
                    avoided_remote_nics: &avoided,
                },
                RdmaSubnetPolicy::Require,
                [0, 0],
            ),
            Some(0),
        );
    }

    fn candidate(remote_load: u64, remote: &str, blacklisted: bool) -> Candidate<'_> {
        Candidate {
            path: path_candidate(remote, false),
            blacklisted,
            session_local_count: 0,
            session_remote_count: 0,
            local_load: 0,
            remote_load,
        }
    }
}
