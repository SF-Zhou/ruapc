//! A dedicated single-NIC run has no unrelated connections. Compare resource
//! counts against an idle, fully connected baseline on each side separately.

use ruapc::{
    State, bench_support,
    rdma::{RdmaPathReport, StripePhase},
};
use serde::{Deserialize, Serialize};

use super::{Fault, PATHS, Result};

#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct View {
    pub session: Option<u64>,
    qps: Vec<u32>,
    paths: usize,
    filling: bool,
    pub suspect: usize,
    stalls: u64,
    connections: usize,
    registered: usize,
    reserved: u64,
    reads: u64,
    // Managed snapshots expose SDK admission slots instead of the daemon's
    // internal waiter table. An unavailable counter must not look like zero.
    waiters: Option<usize>,
    leases: Option<usize>,
    slots: Option<usize>,
    pub retired: usize,
}

impl View {
    pub async fn local(state: &State) -> Result<Self> {
        let mut view = Self::from_report(state.rdma_path_report().await?);
        let (waiters, leases) = bench_support::outstanding(state);
        view.waiters = Some(waiters);
        view.leases = Some(leases);
        Ok(view)
    }

    #[cfg(target_os = "linux")]
    pub async fn managed(sock: &std::path::Path) -> Result<Self> {
        use ruapc::managed::admin::{MAX_REPORT, Snapshot};
        use tokio::{io::AsyncReadExt, net::UnixStream};

        let mut bytes = Vec::new();
        let socket = UnixStream::connect(sock.with_file_name("admin.sock")).await?;
        socket.take(MAX_REPORT + 1).read_to_end(&mut bytes).await?;
        if bytes.len() as u64 > MAX_REPORT {
            return Err("oversized daemon snapshot".into());
        }
        let snapshot: Snapshot = serde_json::from_slice(&bytes)?;
        let [sdk] = snapshot.clients.as_slice() else {
            return Err("expected exactly one SDK on the private daemon".into());
        };
        let mut view = Self::from_report(snapshot.rdma);
        view.slots = Some(sdk.slots);
        Ok(view)
    }

    fn from_report(report: RdmaPathReport) -> Self {
        let session = report.paths.first().map(|p| p.session_id);
        let mut qps: Vec<_> = report
            .paths
            .iter()
            .filter(|p| {
                p.phase == StripePhase::Active && p.healthy && Some(p.session_id) == session
            })
            .map(|p| p.qp_num)
            .collect();
        qps.sort_unstable();
        Self {
            session,
            qps,
            paths: report.paths.len(),
            suspect: report.paths.iter().filter(|p| p.suspect).count(),
            stalls: report.paths.iter().map(|p| p.stall_count).sum(),
            filling: !report.pending_fill_peers.is_empty() || !report.recovering_peers.is_empty(),
            connections: report.devices.iter().map(|d| d.connections).sum(),
            reads: report
                .devices
                .iter()
                .map(|d| u64::from(d.read_wrs_in_use))
                .sum(),
            registered: report
                .completion_queues
                .iter()
                .map(|cq| cq.registered_qps)
                .sum(),
            reserved: report
                .completion_queues
                .iter()
                .map(|cq| u64::from(cq.reserved))
                .sum(),
            ..Default::default()
        }
    }

    pub fn covered(&self) -> bool {
        self.session.is_some()
            && self.paths == PATHS
            && self.qps.len() == PATHS
            && self.suspect == 0
            && !self.filling
    }

    pub fn changed(&self, old: &Self) -> bool {
        self.session != old.session || self.qps != old.qps
    }

    pub fn detected(&self, old: &Self, fault: Fault) -> bool {
        if fault == Fault::Pause {
            self.stalls > old.stalls
        } else {
            self.changed(old)
        }
    }

    pub fn recovered(&self, old: &Self, fault: Fault) -> bool {
        if !self.covered() {
            return false;
        }
        match fault {
            Fault::Pause => !self.changed(old),
            Fault::One => {
                self.session == old.session
                    && self.qps.iter().filter(|n| old.qps.contains(n)).count() == PATHS - 1
            }
            Fault::All | Fault::Restart => self.session != old.session,
        }
    }

    pub fn settled(&self, baseline: Option<&Self>) -> bool {
        self.covered()
            && self.connections == PATHS
            && self.registered == PATHS
            && self.reserved > 0
            && baseline.is_none_or(|old| self.reserved == old.reserved)
            && self.reads == 0
            && matches!(
                (self.waiters, self.leases, self.slots),
                (Some(0), Some(0), None) | (None, None, Some(0))
            )
            && self.retired == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(session: u64) -> View {
        View {
            session: Some(session),
            qps: vec![1, 2, 3, 4],
            paths: PATHS,
            connections: PATHS,
            registered: PATHS,
            reserved: 128,
            slots: Some(0),
            ..View::default()
        }
    }

    #[test]
    fn require_the_expected_generation_and_survivors() {
        let old = view(1);
        let mut current = view(1);
        assert!(!current.recovered(&old, Fault::One));
        assert!(current.recovered(&old, Fault::Pause));
        current.suspect = 1;
        current.stalls = 1;
        assert!(current.detected(&old, Fault::Pause));
        assert!(!current.changed(&old));
        assert!(!current.recovered(&old, Fault::Pause));
        current.suspect = 0;
        current.qps[3] = 5;
        assert!(!current.recovered(&old, Fault::Pause));
        assert!(current.recovered(&old, Fault::One));
        assert!(!current.recovered(&old, Fault::All));
        current.qps[2] = 6;
        assert!(!current.recovered(&old, Fault::One));
        current.session = Some(2);
        assert!(current.recovered(&old, Fault::All));
        assert!(!current.recovered(&old, Fault::One));
    }

    #[test]
    fn service_can_recover_before_credits_and_memory() {
        let old = view(1);
        let mut current = view(2);
        current.reserved += 1;
        assert!(current.recovered(&old, Fault::Restart));
        assert!(!current.settled(Some(&old)));
        current.reserved -= 1;
        current.reads = 1;
        assert!(!current.settled(Some(&old)));
        current.reads = 0;
        assert!(current.settled(Some(&old)));
        current.slots = Some(1);
        assert!(!current.settled(Some(&old)));
        current.slots = None;
        assert!(!current.settled(Some(&old)));
        current.waiters = Some(0);
        current.leases = Some(1);
        assert!(!current.settled(Some(&old)));
    }
}
