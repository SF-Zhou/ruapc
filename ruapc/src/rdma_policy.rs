//! RDMA path selection, connection coverage and load balancing.
//!
//! The pool supplies NIC identities, load snapshots and random draws. Decisions
//! here use only those inputs and return indices or the next coverage action.

pub(crate) mod coverage;
pub(crate) mod rebalance;

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

/// Policy for selecting paths based on configured RDMA subnets.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum RdmaSubnetPolicy {
    #[default]
    Prefer,
    Require,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PathClass {
    InfiniBand,
    RoceV2,
    RoceOther,
}

/// Negotiated path attributes shared by placement, coverage and migration.
#[derive(Clone, Copy)]
pub(crate) struct Path<'a> {
    pub(crate) remote: &'a str,
    pub(crate) same_connectivity_domain: bool,
    pub(crate) class: PathClass,
}

pub(crate) struct Candidate<'a> {
    pub(crate) path: Path<'a>,
    pub(crate) local_index: usize,
    pub(crate) blacklisted: bool,
    /// How many of this pair's NICs would be new to the peer's live stripes.
    pub(crate) new_nics: u8,
    pub(crate) local_load: u64,
    pub(crate) remote_load: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct PathPreference<'a> {
    pub(crate) remote_device: Option<&'a str>,
    pub(crate) avoided_remote_nics: &'a HashSet<String>,
}

/// Pick the index of the preferred path. Compare two distinct remote NICs
/// to avoid herding clients onto one NIC from a stale load snapshot, then
/// choose the least-loaded local NIC that can reach the selected remote.
pub(crate) fn choose_path(
    candidates: &[Candidate<'_>],
    preference: PathPreference<'_>,
    subnet_policy: RdmaSubnetPolicy,
    draws: [u64; 2],
) -> Option<usize> {
    let mut eligible: Vec<_> = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            preference
                .remote_device
                .is_none_or(|required| candidate.path.remote == required)
        })
        .collect();
    retain_if_any(&mut eligible, |(_, candidate)| {
        !preference
            .avoided_remote_nics
            .contains(candidate.path.remote)
    });
    retain_if_any(&mut eligible, |(_, candidate)| !candidate.blacklisted);
    prefer_paths(&mut eligible, subnet_policy, |(_, candidate)| {
        candidate.path
    });

    // Maximize diversity before comparing global load. Otherwise unrelated
    // traffic can concentrate all of a peer's stripes on one NIC.
    let most_new = eligible
        .iter()
        .map(|(_, candidate)| candidate.new_nics)
        .max()?;
    eligible.retain(|(_, candidate)| candidate.new_nics == most_new);

    let mut remote_loads = HashMap::<&str, u64>::new();
    let mut remotes = Vec::new();
    for (_, candidate) in &eligible {
        let remote = candidate.path.remote;
        if !remote_loads.contains_key(remote) {
            remotes.push(remote);
            remote_loads.insert(remote, candidate.remote_load);
        }
    }
    let chosen_remote = if remotes.len() == 1 {
        remotes[0]
    } else {
        let a = draws[0] as usize % remotes.len();
        let mut b = draws[1] as usize % (remotes.len() - 1);
        if b >= a {
            b += 1;
        }
        if remote_loads[remotes[b]] < remote_loads[remotes[a]] {
            remotes[b]
        } else {
            remotes[a]
        }
    };

    eligible
        .into_iter()
        .filter(|(_, candidate)| candidate.path.remote == chosen_remote)
        .min_by_key(|(_, candidate)| (candidate.local_load, candidate.local_index))
        .map(|(index, _)| index)
}

/// Apply the common subnet and link-class priorities after each caller's
/// reachability checks. Keep the original order for ties and random draws.
pub(crate) fn prefer_paths<'a, T>(
    eligible: &mut Vec<T>,
    subnet_policy: RdmaSubnetPolicy,
    path: impl Fn(&T) -> Path<'a>,
) {
    let matches = |entry: &T| path(entry).same_connectivity_domain;
    match subnet_policy {
        RdmaSubnetPolicy::Prefer => retain_if_any(eligible, matches),
        RdmaSubnetPolicy::Require => eligible.retain(matches),
    }
    if let Some(best_class) = eligible.iter().map(|entry| path(entry).class).min() {
        eligible.retain(|entry| path(entry).class == best_class);
    }
}

fn retain_if_any<T>(items: &mut Vec<T>, predicate: impl Fn(&T) -> bool) {
    if items.iter().any(&predicate) {
        items.retain(predicate);
    }
}

#[cfg(test)]
fn path_candidate(remote: &str, same_connectivity_domain: bool) -> Path<'_> {
    Path {
        remote,
        same_connectivity_domain,
        class: PathClass::RoceV2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let existing = candidate(0, "r0", false);
        let mut remote_only = candidate(1, "r1", false);
        let mut both = candidate(2, "r1", false);
        remote_only.new_nics = 1;
        both.new_nics = 2;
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
    fn draws_compare_distinct_remotes_and_keep_original_candidate_indices() {
        let mut candidates = [
            candidate(0, "skipped", true),
            candidate(3, "a", false),
            candidate(3, "a", false),
            candidate(1, "b", false),
            candidate(0, "c", false),
        ];
        candidates[1].local_index = 2;
        candidates[2].local_index = 1;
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

    fn candidate(remote_load: u64, remote: &str, blacklisted: bool) -> Candidate<'_> {
        Candidate {
            path: path_candidate(remote, false),
            local_index: 0,
            blacklisted,
            new_nics: 0,
            local_load: 0,
            remote_load,
        }
    }
}
