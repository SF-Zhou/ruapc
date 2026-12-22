//! Select a lower-load replacement while maintaining independent paths.

use std::{cmp::Reverse, collections::HashMap};

use crate::assignment::{Assigned, Routes, reachable};

/// One healthy connection in the peer's current set of stripes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExistingStripe<'a> {
    /// Local NIC name.
    pub local: &'a str,
    /// Peer-local NIC name.
    pub remote: &'a str,
    /// Connection count on the local NIC, including this stripe.
    pub local_load: u64,
    /// Advertised connection count on the remote NIC.
    pub remote_load: u64,
    /// Whether the peer still advertises this NIC.
    pub remote_advertised: bool,
}

/// One eligible NIC pair for a new connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replacement<'a> {
    /// Local NIC name.
    pub local: &'a str,
    /// Peer-local NIC name.
    pub remote: &'a str,
    /// Connection count on the local NIC before removing the victim.
    pub local_load: u64,
    /// Advertised connection count on the remote NIC before the move.
    pub remote_load: u64,
}

// Discount the departing QP on changed NICs. Unchanged NICs contribute
// equally before and after the move, even if their load samples raced.
fn load_gain(old: u64, new: u64) -> i128 {
    i128::from(old.saturating_sub(1)) - i128::from(new)
}

/// Return the indices of the stripe to withdraw and its replacement in
/// `stripes` and `candidates`, respectively. Supply all healthy stripes for
/// one peer and only candidates that passed reachability checks and
/// [path filtering](crate::retain_preferred_paths_per_remote).
///
/// Preserve remote coverage and minimize local imbalance within this session.
/// A local count difference of at least two justifies migration on its own.
/// If this requires several moves, return the last step of a shortest
/// improving chain and replan after it commits. Otherwise, moves that leave
/// session balance unchanged must reduce combined device load by at least
/// `threshold`. Ties prefer keeping the remote NIC, then the last victim
/// and first replacement in input order.
pub fn choose_rebalance(
    stripes: &[ExistingStripe<'_>],
    candidates: &[Replacement<'_>],
    min_remote_coverage: usize,
    threshold: u64,
) -> Option<(usize, usize)> {
    let mut local_counts = HashMap::new();
    let mut remote_counts = HashMap::new();
    for stripe in stripes {
        *local_counts.entry(stripe.local).or_insert(0usize) += 1;
        *remote_counts.entry(stripe.remote).or_insert(0usize) += 1;
    }
    let mut best = None;
    let mut best_rank = None;
    for (victim_index, victim) in stripes.iter().enumerate() {
        let source_count = local_counts[victim.local];
        let remote_count = remote_counts[victim.remote];
        for (index, candidate) in candidates.iter().enumerate() {
            let same_local = candidate.local == victim.local;
            let same_remote = candidate.remote == victim.remote;
            if same_local && same_remote {
                continue;
            }
            // Switching local devices while keeping the remote is safe
            // even when this is its only stripe.
            if !same_remote
                && victim.remote_advertised
                && (remote_count <= min_remote_coverage
                    || (remote_count == 1 && remote_counts.contains_key(candidate.remote)))
            {
                continue;
            }

            let mut gain = 0;
            let mut balance_gain = 0;
            if !same_local {
                let destination_count = local_counts.get(candidate.local).copied().unwrap_or(0);
                // Moving from n to m reduces the sum of squared counts by
                // 2*(n-m-1). Never increase it to chase unrelated traffic.
                if source_count <= destination_count {
                    continue;
                }
                balance_gain = source_count - destination_count - 1;
                gain += load_gain(victim.local_load, candidate.local_load);
            }
            if !same_remote {
                gain += load_gain(victim.remote_load, candidate.remote_load);
            }
            if balance_gain == 0 && gain < i128::from(threshold.max(1)) {
                continue;
            }

            let rank = (balance_gain, gain, same_remote, victim_index);
            if best_rank.is_none_or(|previous| rank > previous) {
                best = Some((victim_index, index));
                best_rank = Some(rank);
            }
        }
    }
    if best_rank.is_some_and(|rank| rank.0 > 0) {
        return best;
    }
    improving_chain(stripes, candidates, &local_counts).or(best)
}

// No direct move improves local balance. Look for a sequence of same-remote
// moves carrying one connection from a busy NIC to a less occupied one.
fn improving_chain(
    stripes: &[ExistingStripe<'_>],
    candidates: &[Replacement<'_>],
    counts: &HashMap<&str, usize>,
) -> Option<(usize, usize)> {
    let least = candidates
        .iter()
        .map(|c| counts.get(c.local).copied().unwrap_or(0))
        .min()?;
    if counts.values().all(|&count| count <= least + 1) {
        return None;
    }
    let mut routes = Routes::new();
    for (index, candidate) in candidates.iter().enumerate() {
        routes
            .entry(candidate.remote)
            .or_default()
            .push((candidate.local, index));
    }
    let mut assigned = Assigned::new();
    for (index, stripe) in stripes.iter().enumerate() {
        assigned
            .entry(stripe.local)
            .or_default()
            .push((index, stripe.remote));
    }
    let mut best = None;
    for slots in assigned.values().filter(|slots| slots.len() > least + 1) {
        for (local, step) in reachable(&routes, &assigned, slots) {
            if slots.len() <= counts.get(local).copied().unwrap_or(0) + 1 {
                continue;
            }
            // Along a shortest improving chain the counts are n, n-1, ...,
            // n-1, n-2. Moving the last edge first swaps two adjacent counts,
            // making a strictly shorter improving chain available next time.
            let rank = (step.depth, Reverse(step.slot), step.route);
            if best.is_none_or(|current| rank < current) {
                best = Some(rank);
            }
        }
    }
    best.map(|(_, Reverse(slot), route)| (slot, route))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebalance_preserves_coverage_and_threshold() {
        let stripes = [ExistingStripe {
            local: "l0",
            remote: "r0",
            local_load: 5,
            remote_load: 5,
            remote_advertised: true,
        }; 2];
        let candidates = [Replacement {
            local: "l0",
            remote: "r1",
            local_load: 0,
            remote_load: 0,
        }];
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 2), Some((1, 0)));
        assert_eq!(choose_rebalance(&stripes, &candidates, 2, 2), None);
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 20), None);
    }

    #[test]
    fn a_shared_pair_never_justifies_replacement() {
        let stripes = [ExistingStripe {
            local: "a",
            remote: "b",
            local_load: 3,
            remote_load: 3,
            remote_advertised: true,
        }];
        let candidates = [
            Replacement {
                local: "c",
                remote: "d",
                local_load: 1,
                remote_load: 2,
            },
            Replacement {
                local: "a",
                remote: "b",
                local_load: 2,
                remote_load: 2,
            },
        ];
        // A lower sample for the old pair cannot justify rebuilding it.
        assert_eq!(choose_rebalance(&stripes, &candidates, 0, 2), None);
        assert_eq!(choose_rebalance(&stripes, &candidates, 0, 1), Some((0, 0)));
    }

    #[test]
    fn sole_coverage_can_move_to_another_local_nic_and_stays_balanced() {
        let mut stripes = ["r0", "r1"].map(|remote| ExistingStripe {
            local: "l0",
            remote,
            local_load: 2,
            remote_load: 1,
            remote_advertised: true,
        });
        // Only r0 can use the recovered NIC, even with a much higher load
        // from other sessions. The second victim cannot make this move.
        let new = Replacement {
            local: "l1",
            remote: "r0",
            local_load: 200,
            remote_load: 1,
        };
        assert_eq!(choose_rebalance(&stripes, &[new], 1, 2), Some((0, 0)));
        stripes[0].local = "l1";
        stripes[0].local_load = 201;
        stripes[1].local_load = 1;
        let reverse = Replacement {
            local: "l0",
            local_load: 1,
            ..new
        };
        assert_eq!(choose_rebalance(&stripes, &[reverse], 1, 2), None);
    }

    #[test]
    fn local_balance_takes_priority_over_unrelated_load_and_then_stabilizes() {
        let stripe = ExistingStripe {
            local: "a",
            remote: "r",
            local_load: 3,
            remote_load: 4,
            remote_advertised: true,
        };
        let mut stripes = [stripe; 4];
        stripes[3].local = "b";
        stripes[3].local_load = 100;
        let to_b = Replacement {
            local: "b",
            remote: "r",
            local_load: 100,
            remote_load: 4,
        };
        let to_a = Replacement {
            local: "a",
            local_load: 3,
            ..to_b
        };
        assert_eq!(
            choose_rebalance(&stripes, &[to_a, to_b], 4, 2),
            Some((2, 1))
        );
        stripes[2].local = "b";
        assert_eq!(choose_rebalance(&stripes, &[to_a, to_b], 4, 2), None);
    }

    #[test]
    fn a_three_move_chain_starts_from_the_unused_nic() {
        let mut stripes =
            [("a", "r0"), ("a", "r1"), ("b", "r2"), ("c", "r3")].map(|(local, remote)| {
                ExistingStripe {
                    local,
                    remote,
                    local_load: 1,
                    remote_load: 1,
                    remote_advertised: true,
                }
            });
        let candidates =
            [("b", "r1"), ("c", "r2"), ("d", "r3")].map(|(local, remote)| Replacement {
                local,
                remote,
                local_load: 100,
                remote_load: 1,
            });
        for step in (0..3).rev() {
            let choice = choose_rebalance(&stripes, &candidates, 1, 2);
            assert_eq!(choice, Some((step + 1, step)));
            stripes[step + 1].local = candidates[step].local;
        }
        assert_eq!(stripes.map(|s| s.local), ["a", "b", "c", "d"]);
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 2), None);
    }

    #[test]
    fn balance_neutral_move_observes_threshold_on_changed_device_only() {
        let stripes = [ExistingStripe {
            local: "a",
            remote: "r",
            local_load: 4,
            remote_load: 100,
            remote_advertised: true,
        }];
        let candidates = [Replacement {
            local: "b",
            remote: "r",
            local_load: 1,
            remote_load: 0,
        }];
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 2), Some((0, 0)));
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 3), None);
    }

    #[test]
    fn scores_and_thresholds_retain_the_full_load_range() {
        let stripes = [ExistingStripe {
            local: "l0",
            remote: "retired",
            local_load: u64::MAX,
            remote_load: u64::MAX,
            remote_advertised: false,
        }];
        let mut replacement = Replacement {
            local: "l1",
            remote: "r1",
            local_load: u64::MAX,
            remote_load: u64::MAX,
        };
        assert_eq!(choose_rebalance(&stripes, &[replacement], 1, 1), None);

        // The victim scores 2 * (MAX - 1) after discounting its own stripe.
        replacement.remote_load = 0;
        assert_eq!(
            choose_rebalance(&stripes, &[replacement], 1, u64::MAX - 2),
            Some((0, 0))
        );
        assert_eq!(
            choose_rebalance(&stripes, &[replacement], 1, u64::MAX - 1),
            None
        );
    }

    #[test]
    fn indices_refer_to_the_input_slices_after_coverage_and_diversity_filters() {
        let stripe = ExistingStripe {
            local: "l0",
            remote: "r0",
            local_load: 20,
            remote_load: 1,
            remote_advertised: true,
        };
        let stripes = [
            stripe,
            ExistingStripe {
                local: "l1",
                remote: "retired",
                remote_advertised: false,
                ..stripe
            },
        ];
        let replacement = Replacement {
            local: "l2",
            remote: "r2",
            local_load: 0,
            remote_load: 0,
        };
        let candidates = [
            Replacement {
                local: "l0",
                ..replacement
            },
            replacement,
            replacement,
        ];
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 1), Some((1, 1)));
    }

    #[test]
    fn load_rebalance_cannot_consolidate_the_last_independent_path() {
        let stripes = ["a", "b"].map(|name| ExistingStripe {
            local: name,
            remote: name,
            local_load: if name == "a" { 10 } else { 1 },
            remote_load: 1,
            remote_advertised: true,
        });
        let mut replacement = Replacement {
            local: "b",
            remote: "c",
            local_load: 1,
            remote_load: 1,
        };
        let pick = |candidate: &Replacement<'_>| {
            choose_rebalance(&stripes, std::slice::from_ref(candidate), 0, 2)
        };
        assert_eq!(pick(&replacement), None);
        replacement.local = "c";
        replacement.remote = "b";
        assert_eq!(pick(&replacement), None);
        replacement.remote = "a";
        assert_eq!(pick(&replacement), Some((0, 0)));
    }
}
