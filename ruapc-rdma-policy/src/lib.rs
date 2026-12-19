#![doc = include_str!("../README.md")]

pub mod coverage;
pub mod rebalance;

use std::collections::HashSet;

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
    /// Peer-local NIC name, shared across its ports and GIDs.
    pub remote: &'a str,
    /// Both addresses belong to one configured connectivity domain.
    pub same_connectivity_domain: bool,
    /// Link class of the negotiated pair.
    pub class: PathClass,
}

/// Snapshot of one usable NIC pair for [`choose_path`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Candidate<'a> {
    /// Attributes shared with the coverage and migration policies.
    pub path: Path<'a>,
    /// Stable local NIC order used to break ties in local load.
    pub local_index: usize,
    /// Temporarily penalize this pair after a connection failure.
    pub blacklisted: bool,
    /// Number of endpoints (0, 1 or 2) new to this peer's live connections.
    pub new_nics: u8,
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

/// Return the original slice index of the preferred path, or [`None`] if
/// the required NIC or subnet leaves no eligible candidate.
///
/// Apply NIC avoidance and pair penalties in order, falling back at each
/// step if it would eliminate every choice. After subnet and link filtering,
/// maximize NIC diversity. Use the caller's two random draws to compare two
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
            preference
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
    retain_preferred_paths(&mut eligible, subnet_policy, |(_, candidate)| {
        candidate.path
    });

    // Maximize diversity before comparing global load. Otherwise unrelated
    // traffic can concentrate all of a peer's stripes on one NIC.
    let most_new = eligible
        .iter()
        .map(|(_, candidate)| candidate.new_nics)
        .max()?;
    eligible.retain(|(_, candidate)| candidate.new_nics == most_new);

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
        .min_by_key(|(_, candidate)| (candidate.local_load, candidate.local_index))
        .map(|(index, _)| index)
}

/// Retain the preferred subnet and then the best link class, preserving order.
///
/// Callers can keep their own path handles and indices in the vector. The
/// projection may run more than once per entry. Exclude unreachable paths
/// before calling this function. For migration also exclude penalized pairs.
pub fn retain_preferred_paths<'a, T>(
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
