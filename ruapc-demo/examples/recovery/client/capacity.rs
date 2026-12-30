//! Require real failed refill attempts and new traffic on the original
//! survivors before allowing the server to release its CQ reservation.

use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use super::{Command, PRIMARY, Phase, Progress, Result, Snapshot, View, request};
use crate::observation::Membership;

#[derive(Default, serde::Serialize)]
pub(super) struct Check {
    rejections: usize,
    first_rejection_ms: Option<f64>,
    workers_ok: usize,
    release_ms: Option<f64>,
    local: Option<Membership>,
    remote: Option<Membership>,
}

impl Check {
    fn record_rejections(&mut self, count: usize, elapsed: Duration) -> Result<()> {
        // One missing path on one remote NIC. Even the shortest backoff
        // costs 100 ms. Starting at injection gives a conservative bound
        // that includes detection time and the control round trip.
        if count < self.rejections || count as u128 > 1 + elapsed.as_millis() / 100 {
            return Err(format!(
                "unexpected CQ rejection count after {elapsed:?}: {} -> {count}",
                self.rejections
            )
            .into());
        }
        self.rejections = count;
        Ok(())
    }

    fn ready(&self, workers: usize) -> bool {
        self.rejections >= 2 && self.workers_ok == workers
    }

    pub(super) fn observe(
        &mut self,
        before: &Snapshot,
        local: &Membership,
        phase: &Phase,
        workers: &[Arc<Progress>],
        start: Instant,
    ) -> Result<()> {
        if self.release_ms.is_some() {
            if !local.retains(self.local.as_ref().unwrap()) {
                return Err(format!("client lost a survivor during refill: {local:?}").into());
            }
            return Ok(());
        }
        if self.local.is_none() && !local.changed(&before.local.primary) {
            return Ok(());
        }
        let remote: View = request(PRIMARY, Command::Status)?;
        self.record_rejections(
            remote.cq_rejections.ok_or("missing CQ pressure")?,
            start.elapsed(),
        )?;
        if !before.local.primary.retains(local)
            || !before.remote.primary.retains(&remote.primary)
            || self.local.as_ref().is_some_and(|old| old.changed(local))
            || self
                .remote
                .as_ref()
                .is_some_and(|old| old.changed(&remote.primary))
        {
            return Err(format!(
                "expected three stable survivors under CQ pressure: {local:?}, {remote:?}"
            )
            .into());
        }
        self.local.get_or_insert_with(|| local.clone());
        self.remote.get_or_insert(remote.primary);
        let ms = || start.elapsed().as_micros() as f64 / 1000.;
        if self.rejections > 0 && self.first_rejection_ms.is_none() {
            self.first_rejection_ms = Some(ms());
            phase.cq_blocked.store(true, Ordering::Release);
        }
        self.workers_ok = workers
            .iter()
            .filter(|p| p.survived.load(Ordering::Acquire))
            .count();
        if self.ready(workers.len()) {
            let count = request(PRIMARY, Command::Release)?;
            phase.cq_blocked.store(false, Ordering::Release);
            self.release_ms = Some(ms());
            self.record_rejections(count, start.elapsed())?;
        }
        Ok(())
    }

    pub(super) fn finish(&self) -> Result<()> {
        if self.release_ms.is_none() {
            let _: usize = request(PRIMARY, Command::Release)?;
            return Err(format!("CQ pressure timed out: {}", serde_json::to_string(self)?).into());
        }
        Ok(())
    }

    pub(super) fn verify(&self, idle: &Snapshot) -> Result<()> {
        if !idle.local.primary.retains(self.local.as_ref().unwrap())
            || !idle.remote.primary.retains(self.remote.as_ref().unwrap())
        {
            return Err("refill replaced an original survivor".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn require_repeated_paced_refusals_and_progress_on_every_worker() {
        let mut check = Check::default();
        check.record_rejections(1, Duration::ZERO).unwrap();
        check.workers_ok = 4;
        assert!(!check.ready(4));
        assert!(
            check
                .record_rejections(2, Duration::from_millis(99))
                .is_err()
        );
        check
            .record_rejections(2, Duration::from_millis(100))
            .unwrap();
        assert!(!check.ready(5));
        assert!(check.ready(4));
        assert!(check.record_rejections(1, Duration::from_secs(1)).is_err());
    }
}
