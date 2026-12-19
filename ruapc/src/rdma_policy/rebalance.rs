//! Select a lower-load replacement while maintaining independent paths.

pub(crate) struct ExistingStripe<'a> {
    pub(crate) index: usize,
    pub(crate) local: &'a str,
    pub(crate) remote: &'a str,
    pub(crate) local_load: u64,
    pub(crate) remote_load: u64,
    pub(crate) remote_healthy: usize,
    pub(crate) remote_advertised: bool,
}

pub(crate) struct Replacement<'a> {
    pub(crate) index: usize,
    pub(crate) local: &'a str,
    pub(crate) remote: &'a str,
    pub(crate) local_load: u64,
    pub(crate) remote_load: u64,
}

pub(crate) fn choose_rebalance(
    stripes: &[ExistingStripe<'_>],
    candidates: &[Replacement<'_>],
    min_remote_coverage: usize,
    threshold: u64,
    execute_gate: bool,
) -> Option<(usize, usize)> {
    if !execute_gate {
        return None;
    }
    let victim = stripes
        .iter()
        .filter(|stripe| !stripe.remote_advertised || stripe.remote_healthy > min_remote_coverage)
        .max_by_key(|stripe| {
            stripe.local_load.saturating_sub(1) + stripe.remote_load.saturating_sub(1)
        })?;
    let victim_score = victim.local_load.saturating_sub(1) + victim.remote_load.saturating_sub(1);
    // Do not undo the peer's NIC diversity on a periodic load migration.
    let last_local = !stripes
        .iter()
        .any(|stripe| stripe.index != victim.index && stripe.local == victim.local);
    let last_remote = victim.remote_advertised && victim.remote_healthy == 1;
    let (replacement_score, replacement) = candidates
        .iter()
        .filter(|candidate| {
            !stripes.iter().any(|stripe| {
                stripe.index != victim.index
                    && ((last_local && stripe.local == candidate.local)
                        || (last_remote && stripe.remote == candidate.remote))
            })
        })
        .map(|candidate| {
            let local = candidate
                .local_load
                .saturating_sub(u64::from(candidate.local == victim.local));
            let remote = candidate
                .remote_load
                .saturating_sub(u64::from(candidate.remote == victim.remote));
            (local + remote, candidate)
        })
        .min_by_key(|(score, _)| *score)?;
    (replacement_score.saturating_add(threshold) <= victim_score)
        .then_some((victim.index, replacement.index))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebalance_preserves_coverage_and_threshold() {
        let stripes = [ExistingStripe {
            index: 7,
            local: "l0",
            remote: "r0",
            local_load: 5,
            remote_load: 5,
            remote_healthy: 2,
            remote_advertised: true,
        }];
        let candidates = [Replacement {
            index: 3,
            local: "l1",
            remote: "r1",
            local_load: 0,
            remote_load: 0,
        }];
        assert_eq!(
            choose_rebalance(&stripes, &candidates, 1, 2, true),
            Some((7, 3))
        );
        assert_eq!(choose_rebalance(&stripes, &candidates, 2, 2, true), None);
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 20, true), None);
    }

    #[test]
    fn load_rebalance_cannot_consolidate_the_last_independent_path() {
        let stripes = ["a", "b"].map(|name| ExistingStripe {
            index: usize::from(name == "b"),
            local: name,
            remote: name,
            local_load: if name == "a" { 10 } else { 1 },
            remote_load: 1,
            remote_healthy: 1,
            remote_advertised: true,
        });
        let mut replacement = Replacement {
            index: 3,
            local: "b",
            remote: "c",
            local_load: 1,
            remote_load: 1,
        };
        let pick = |candidate: &Replacement<'_>| {
            choose_rebalance(&stripes, std::slice::from_ref(candidate), 0, 2, true)
        };
        assert_eq!(pick(&replacement), None);
        replacement.local = "c";
        replacement.remote = "b";
        assert_eq!(pick(&replacement), None);
        replacement.remote = "a";
        assert_eq!(pick(&replacement), Some((0, 3)));
    }
}
