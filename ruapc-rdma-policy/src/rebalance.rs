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
                    .count()
                    > min_remote_coverage
        })
        .map(|(index, stripe)| {
            let load = score(
                stripe.local_load.saturating_sub(1),
                stripe.remote_load.saturating_sub(1),
            );
            (index, stripe, load)
        })
        .max_by_key(|&(_, _, load)| load)?;
    // Do not undo the peer's NIC diversity on a periodic load migration.
    let siblings = || {
        stripes
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != victim_index)
            .map(|(_, stripe)| stripe)
    };
    let last_local = !siblings().any(|stripe| stripe.local == victim.local);
    let last_remote =
        victim.remote_advertised && !siblings().any(|stripe| stripe.remote == victim.remote);
    let (replacement_score, replacement_index) = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            !siblings().any(|stripe| {
                (last_local && stripe.local == candidate.local)
                    || (last_remote && stripe.remote == candidate.remote)
            })
        })
        .map(|(index, candidate)| {
            let local = candidate
                .local_load
                .saturating_sub(u64::from(candidate.local == victim.local));
            let remote = candidate
                .remote_load
                .saturating_sub(u64::from(candidate.remote == victim.remote));
            (score(local, remote), index)
        })
        .min_by_key(|(load, _)| *load)?;
    (replacement_score + u128::from(threshold) <= victim_score)
        .then_some((victim_index, replacement_index))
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
