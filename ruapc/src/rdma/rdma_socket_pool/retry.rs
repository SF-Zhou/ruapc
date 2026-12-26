//! Only one foreground acquisition, fill or rebalance drives a peer at a
//! time. The pass guard gives that driver exclusive access to its timers.

use super::peer::FillState;
use foldhash::fast::RandomState;
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct RetryState {
    /// Retain the last group failure until success. Once due it allows
    /// a cold attempt even when every individual NIC is still blocked.
    pub(super) group: Option<RetryBackoff>,
    /// Local resource pressure only delays background work.
    pub(super) local: Option<RetryBackoff>,
    pub(super) remotes: HashMap<String, RetryBackoff, RandomState>,
}

impl RetryState {
    pub(super) fn group_retry_at(&self) -> Option<Instant> {
        self.group
            .map(|b| b.retry_at)
            .filter(|at| *at > Instant::now())
    }

    pub(super) fn background_retry_at(&self) -> Option<Instant> {
        self.group_retry_at().or_else(|| {
            self.local
                .map(|b| b.retry_at)
                .filter(|at| *at > Instant::now())
        })
    }

    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.group_retry_at().or_else(|| {
            let now = Instant::now();
            self.remotes
                .values()
                .map(|b| b.retry_at)
                .filter(|at| *at > now)
                .min()
        })
    }

    pub(super) fn group_failed(&mut self) {
        self.group = Some(RetryBackoff::next(self.group));
    }

    pub(super) fn group_succeeded(&mut self) {
        self.group = None;
        self.local = None;
    }

    pub(super) fn local_failed(&mut self) -> Instant {
        let next = RetryBackoff::next(self.local);
        self.local = Some(next);
        next.retry_at
    }

    pub(super) fn remote_failed(&mut self, remote: &str) {
        let next = RetryBackoff::next(self.remotes.get(remote).copied());
        self.remotes.insert(remote.to_owned(), next);
    }

    pub(super) fn remote_succeeded(&mut self, remote: &str) {
        self.remotes.remove(remote);
    }

    pub(super) fn remote_retry_at(&self, remote: &str, now: Instant) -> Option<Instant> {
        self.remotes
            .get(remote)
            .map(|b| b.retry_at)
            .filter(|at| *at > now)
    }

    pub(super) fn is_remote_ready(&self, remote: &str) -> bool {
        self.remote_retry_at(remote, Instant::now()).is_none()
    }

    /// Per-NIC backoff paces partial fills. After the last path fails, a
    /// delay from an earlier fill must not block every route. The controller
    /// already enforces group backoff when no connection can be established.
    pub(super) fn blocked_remotes(
        &self,
        remotes: &[String],
        healthy: usize,
        fill: FillState,
    ) -> HashSet<String> {
        let now = Instant::now();
        let mut blocked: HashSet<_> = remotes
            .iter()
            .filter(|name| self.remote_retry_at(name, now).is_some())
            .cloned()
            .collect();
        // Group and NIC timers have independent jitter. Once the group
        // delay has elapsed, a cold retry also needs a real route to try.
        let group_ready = self.group.is_some_and(|b| b.retry_at <= now);
        if healthy == 0
            && (fill == FillState::Recovering || group_ready)
            && blocked.len() == remotes.len()
            && let Some(first) = remotes
                .iter()
                .min_by_key(|name| self.remotes[*name].retry_at)
        {
            blocked.remove(first);
        }
        blocked
    }
}

#[derive(Clone, Copy)]
pub(super) struct RetryBackoff {
    pub(super) failures: u32,
    pub(super) retry_at: Instant,
}

impl RetryBackoff {
    pub(super) fn next(previous: Option<Self>) -> Self {
        let failures = previous.map_or(1, |b| b.failures.saturating_add(1));
        let base = backoff_delay(failures);
        let jitter = Duration::from_millis(
            super::pseudo_random(failures as usize) % (base.as_millis() as u64 / 2 + 1),
        );
        Self {
            failures,
            retry_at: Instant::now() + base + jitter,
        }
    }
}

pub(super) fn backoff_delay(failures: u32) -> Duration {
    let exponent = failures.saturating_sub(1).min(8);
    Duration::from_millis((100u64 << exponent).min(30_000))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_success_does_not_erase_a_remote_failure() {
        let mut retry = RetryState::default();
        retry.remote_failed("");
        retry.group_failed();
        retry.local_failed();
        retry.group_failed();
        assert_eq!(retry.group.unwrap().failures, 2);
        assert_eq!(retry.remotes[""].failures, 1);
        retry.group_succeeded();
        assert!(retry.group.is_none() && retry.local.is_none());
        assert_eq!(retry.remotes[""].failures, 1);
    }
}
