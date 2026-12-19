//! Select a lower-load replacement while maintaining independent paths.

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

// Each input can span the full u64 range. Keep both the sum and the
// improvement threshold exact even when an unavailable NIC has a high load.
fn score(local: u64, remote: u64) -> u128 {
    u128::from(local) + u128::from(remote)
}

/// Return the indices of the stripe to withdraw and its replacement in
/// `stripes` and `candidates`, respectively. Supply all healthy stripes for
/// one peer and only candidates that passed reachability checks and
/// [path filtering](crate::retain_preferred_paths).
///
/// Pick the most loaded stripe whose removal preserves `min_remote_coverage`
/// on advertised NICs. Compare combined NIC loads after discounting that
/// stripe. The move must preserve NIC diversity and improve the score by at
/// least `threshold`. Ties favor the last victim and first replacement in
/// input order. Return [`None`] when no such move exists for that victim.
pub fn choose_rebalance(
    stripes: &[ExistingStripe<'_>],
    candidates: &[Replacement<'_>],
    min_remote_coverage: usize,
    threshold: u64,
) -> Option<(usize, usize)> {
    let (victim_index, victim, victim_score) = stripes
        .iter()
        .enumerate()
        .filter(|(_, stripe)| {
            !stripe.remote_advertised
                || stripes
                    .iter()
                    .filter(|other| other.remote == stripe.remote)
                    .nth(min_remote_coverage)
                    .is_some()
        })
        .map(|(index, stripe)| {
            let load = score(
                stripe.local_load.saturating_sub(1),
                stripe.remote_load.saturating_sub(1),
            );
            (index, stripe, load)
        })
        .max_by_key(|&(_, _, load)| load)?;
    // Only a move away from the last stripe on a NIC can reduce diversity.
    let last_local = !stripes
        .iter()
        .enumerate()
        .any(|(i, stripe)| i != victim_index && stripe.local == victim.local);
    let last_remote = victim.remote_advertised
        && !stripes
            .iter()
            .enumerate()
            .any(|(i, stripe)| i != victim_index && stripe.remote == victim.remote);

    let mut best = None;
    let mut limit = victim_score.checked_sub(u128::from(threshold))?;
    for (index, candidate) in candidates.iter().enumerate() {
        // Removing the victim can discount at most one connection per NIC.
        // Skip name comparisons for pairs that cannot beat the current choice.
        let load = score(candidate.local_load, candidate.remote_load);
        if load > limit + 2 {
            continue;
        }
        let same_local = candidate.local == victim.local;
        let same_remote = candidate.remote == victim.remote;
        let adjusted = load
            - u128::from(same_local && candidate.local_load != 0)
            - u128::from(same_remote && candidate.remote_load != 0);
        if adjusted > limit
            || (last_local && !same_local && stripes.iter().any(|s| s.local == candidate.local))
            || (last_remote && !same_remote && stripes.iter().any(|s| s.remote == candidate.remote))
        {
            continue;
        }
        best = Some((victim_index, index));
        // Require a strict improvement to retain the first candidate on ties.
        let Some(lower) = adjusted.checked_sub(1) else {
            break;
        };
        limit = lower;
    }
    best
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
    fn a_shared_pair_can_meet_the_threshold_after_both_discounts() {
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
        // The second candidate's raw score exceeds the allowed score by two.
        assert_eq!(choose_rebalance(&stripes, &candidates, 0, 2), Some((0, 1)));
        assert_eq!(choose_rebalance(&stripes, &candidates, 0, 3), None);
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
