//! Each peer has independent path membership. Device, CQ and admission
//! counters belong to the whole process and are checked after traffic stops.

use ruapc::{
    Endpoint, State, bench_support,
    rdma::{RdmaConnDirection, RdmaPathReport, StripePhase},
};
use serde::{Deserialize, Serialize};

use super::{Fault, PATHS, Result};

pub(super) struct Peers {
    pub primary: Endpoint,
    pub healthy: Option<Endpoint>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct RtrStatus {
    pub healthy: String,
    pub failed: String,
    pub setup_threads_per_device: u32,
    pub opens: usize,
    pub joins: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct Membership {
    pub session: Option<u64>,
    qps: Vec<u32>,
    paths: usize,
    filling: bool,
    pub suspect: usize,
    stalls: u64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct View {
    // Preserve the original single-peer report and control protocol.
    #[serde(flatten)]
    pub primary: Membership,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub healthy: Option<Membership>,
    // In the blocked RTR test the server sees several independent sessions.
    // Enumeration order does not identify which client opened each one.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    other_inbound: std::collections::BTreeMap<u64, Membership>,
    connections: usize,
    registered: usize,
    cq_connections: u64,
    reserved: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtr: Option<RtrStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    single_server_device: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cq_rejections: Option<usize>,
    reads: u64,
    peer_read_limit: u64,
    peer_reads_in_use: u64,
    remote_write_limit: u64,
    remote_writes_in_use: u64,
    // Managed snapshots expose SDK admission slots instead of the daemon's
    // internal waiter table. An unavailable counter must not look like zero.
    waiters: Option<usize>,
    leases: Option<usize>,
    ring_bytes: Option<usize>,
    slots: Option<usize>,
    pub retired: usize,
}

/// The two processes are sampled independently. A read and a write need
/// not be in flight at the same instant to prove that both limits were hit.
#[derive(Debug, Default, Serialize)]
pub(super) struct CreditPeaks {
    peer_reads: u64,
    remote_writes: u64,
}

impl CreditPeaks {
    pub fn observe(&mut self, client: &View, server: &View) -> Result<bool> {
        if client.peer_read_limit != 1 || server.remote_write_limit != 1 {
            return Err(format!(
                "expected one source credit per direction, got peer_read_limit={} remote_write_limit={}",
                client.peer_read_limit, server.remote_write_limit
            )
            .into());
        }
        self.peer_reads = self.peer_reads.max(client.peer_reads_in_use);
        self.remote_writes = self.remote_writes.max(server.remote_writes_in_use);
        Ok(self.peer_reads == 1 && self.remote_writes == 1)
    }
}

impl View {
    pub async fn local(state: &State, peers: Option<&Peers>) -> Result<Self> {
        let mut view = Self::from_report(state.rdma_path_report().await?, peers)?;
        let (waiters, leases) = bench_support::outstanding(state);
        view.waiters = Some(waiters);
        view.leases = Some(leases);
        view.ring_bytes = bench_support::receive_ring_bytes(state);
        Ok(view)
    }

    #[cfg(target_os = "linux")]
    pub async fn managed(sock: &std::path::Path, peers: &Peers) -> Result<Self> {
        let snapshot = ruapc::managed::diagnostics::snapshot(sock).await?;
        let [sdk] = snapshot.clients.as_slice() else {
            return Err("expected exactly one SDK on the private daemon".into());
        };
        let mut view = Self::from_report(snapshot.rdma, Some(peers))?;
        view.slots = Some(sdk.slots);
        Ok(view)
    }

    fn outbound(&mut self, peers: &Peers, peer: &Endpoint) -> Result<&mut Membership> {
        if peer == &peers.primary {
            return Ok(&mut self.primary);
        }
        if let Some(healthy) = &mut self.healthy
            && peers.healthy.as_ref() == Some(peer)
        {
            return Ok(healthy);
        }
        Err("unexpected outbound peer in recovery report".into())
    }

    fn from_report(report: RdmaPathReport, peers: Option<&Peers>) -> Result<Self> {
        let mut view = Self {
            healthy: peers
                .and_then(|p| p.healthy.as_ref())
                .map(|_| Membership::default()),
            registered: report
                .completion_queues
                .iter()
                .map(|cq| cq.registered_qps)
                .sum(),
            cq_connections: report
                .completion_queues
                .iter()
                .map(|cq| cq.connections)
                .sum(),
            single_server_device: match report.paths.as_slice() {
                [path] => Some(match path.direction {
                    RdmaConnDirection::Inbound => path.path.local.device.clone(),
                    RdmaConnDirection::Outbound => path.path.remote.device.clone(),
                }),
                _ => None,
            },
            reserved: report
                .completion_queues
                .iter()
                .map(|cq| u64::from(cq.reserved))
                .sum(),
            ..Default::default()
        };
        for device in report.devices {
            if device.peer_reads_in_use > device.peer_read_limit
                || device.remote_writes_in_use > device.remote_write_limit
            {
                return Err(format!("source credit limit exceeded: {device:?}").into());
            }
            view.connections += device.connections;
            view.reads += u64::from(device.read_wrs_in_use);
            view.peer_read_limit += u64::from(device.peer_read_limit);
            view.peer_reads_in_use += u64::from(device.peer_reads_in_use);
            view.remote_write_limit += u64::from(device.remote_write_limit);
            view.remote_writes_in_use += u64::from(device.remote_writes_in_use);
        }
        for path in report.paths {
            let membership = match (peers, path.direction, path.peer.as_ref()) {
                (None, RdmaConnDirection::Inbound, None) => {
                    if view.primary.session.is_some_and(|id| id != path.session_id) {
                        view.other_inbound.entry(path.session_id).or_default()
                    } else {
                        &mut view.primary
                    }
                }
                (Some(peers), RdmaConnDirection::Outbound, Some(peer)) => {
                    view.outbound(peers, peer)?
                }
                _ => return Err("unexpected path direction or peer in recovery report".into()),
            };
            membership.paths += 1;
            membership.suspect += usize::from(path.suspect);
            membership.stalls += path.stall_count;
            let session = *membership.session.get_or_insert(path.session_id);
            if path.phase == StripePhase::Active && path.healthy && path.session_id == session {
                membership.qps.push(path.qp_num);
            }
        }
        for peer in report
            .pending_fill_peers
            .iter()
            .chain(&report.recovering_peers)
        {
            let peers = peers.ok_or("unexpected outbound fill on recovery server")?;
            view.outbound(peers, peer)?.filling = true;
        }
        for membership in std::iter::once(&mut view.primary)
            .chain(view.healthy.as_mut())
            .chain(view.other_inbound.values_mut())
        {
            membership.qps.sort_unstable();
            membership.qps.dedup();
        }
        Ok(view)
    }

    pub fn settled(&self, baseline: Option<&Self>) -> bool {
        let paths = if self.healthy.is_some() {
            2 * PATHS
        } else {
            PATHS
        };
        self.primary.covered()
            && self.other_inbound.is_empty()
            && self.healthy.as_ref().is_none_or(Membership::covered)
            && self.resources_settled(paths, baseline)
    }

    // The unfillable second NIC can keep the peer in Filling. Count only
    // published paths here, and check transient setup resources at idle.
    pub fn single_path_on(&self, healthy: &str) -> bool {
        self.healthy.is_none()
            && self.other_inbound.is_empty()
            && self.single_server_device.as_deref() == Some(healthy)
            && self.primary.single_path()
    }

    pub fn inbound_sessions(&self, count: usize) -> bool {
        self.primary.single_path()
            && self.other_inbound.len() + 1 == count
            && self.other_inbound.iter().all(|(&id, other)| {
                other.single_path() && other.session == Some(id) && self.primary.session != Some(id)
            })
    }

    pub fn resources_settled(&self, paths: usize, baseline: Option<&Self>) -> bool {
        self.connections == paths
            && self.registered == paths
            && self.cq_connections == paths as u64
            && self.reserved > 0
            && baseline.is_none_or(|old| {
                self.reserved == old.reserved
                    && self.connections == old.connections
                    && self.ring_bytes == old.ring_bytes
                    && self.peer_read_limit == old.peer_read_limit
                    && self.remote_write_limit == old.remote_write_limit
            })
            && self.reads == 0
            && self.peer_reads_in_use == 0
            && self.remote_writes_in_use == 0
            && matches!(
                (self.waiters, self.leases, self.ring_bytes, self.slots),
                (Some(0), Some(0), Some(1..), None) | (None, None, None, Some(0))
            )
            && self.cq_rejections.is_none()
            && self.retired == 0
    }
}

impl Membership {
    fn single_path(&self) -> bool {
        self.session.is_some() && self.paths == 1 && self.qps.len() == 1
    }

    fn complete(&self) -> bool {
        self.session.is_some() && self.paths == PATHS && self.qps.len() == PATHS && !self.filling
    }

    pub fn covered(&self) -> bool {
        self.complete() && self.suspect == 0
    }

    // A suspect path can retain membership throughout a temporary stall.
    pub fn stable_since(&self, old: &Self) -> bool {
        self.complete() && !self.changed(old)
    }

    pub fn changed(&self, old: &Self) -> bool {
        self.session != old.session || self.qps != old.qps
    }

    // A failed QP can still be registered and a replacement can be pending.
    // Only active, healthy members may carry the surviving traffic.
    pub fn retains(&self, survivors: &Self) -> bool {
        self.session == survivors.session
            && survivors.qps.len() == PATHS - 1
            && survivors.qps.iter().all(|qp| self.qps.contains(qp))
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
            Fault::One | Fault::Capacity => {
                self.session == old.session
                    && self.qps.iter().filter(|n| old.qps.contains(n)).count() == PATHS - 1
            }
            Fault::All | Fault::Restart => self.session != old.session,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn view(session: u64) -> View {
        View {
            primary: Membership {
                session: Some(session),
                qps: vec![1, 2, 3, 4],
                paths: PATHS,
                ..Default::default()
            },
            connections: PATHS,
            registered: PATHS,
            cq_connections: PATHS as u64,
            reserved: 128,
            slots: Some(0),
            ..View::default()
        }
    }

    #[test]
    fn require_the_expected_generation_and_survivors() {
        let old = view(1).primary;
        let mut current = view(1).primary;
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
    fn rtr_requires_one_healthy_server_path_and_reclaimed_setup_credits() {
        let mut current = view(1);
        current.primary.paths = 1;
        current.primary.qps.truncate(1);
        current.primary.filling = true;
        current.single_server_device = Some("working".into());
        current.connections = 1;
        current.registered = 1;
        current.cq_connections = 1;
        assert!(current.single_path_on("working"));
        assert!(!current.single_path_on("rejected"));
        assert!(!current.settled(None));
        assert!(current.resources_settled(1, None));
        current.cq_connections += 1;
        assert!(!current.resources_settled(1, None));
        current.primary.qps.clear();
        assert!(!current.single_path_on("working"));
    }

    #[test]
    fn blocked_rtr_requires_distinct_active_inbound_sessions() {
        let mut server = view(1);
        server.primary.paths = 1;
        server.primary.qps.truncate(1);
        assert!(!server.inbound_sessions(2));
        server.other_inbound.insert(2, server.primary.clone());
        assert!(!server.inbound_sessions(2));
        for id in [2, 3] {
            let mut other = server.primary.clone();
            other.session = Some(id);
            other.qps = vec![id as u32];
            server.other_inbound.insert(id, other);
            assert!(server.inbound_sessions(id as usize));
        }
        assert!(!server.inbound_sessions(2));
        let wire = serde_json::to_vec(&server).unwrap();
        let mut server: View = serde_json::from_slice(&wire).unwrap();
        assert!(server.inbound_sessions(3));
        server.other_inbound.get_mut(&2).unwrap().qps.clear();
        assert!(!server.inbound_sessions(3));
    }

    #[test]
    fn capacity_requires_the_same_three_original_members_through_refill() {
        let old = view(1).primary;
        let mut survivors = old.clone();
        assert!(!old.retains(&survivors));
        survivors.qps.pop();
        survivors.filling = true;
        assert!(old.retains(&survivors));
        assert!(!survivors.recovered(&old, Fault::Capacity));
        let mut current = old.clone();
        current.qps[3] = 5;
        assert!(current.retains(&survivors));
        assert!(current.recovered(&old, Fault::Capacity));
        current.qps.swap(3, 2);
        current.qps[3] = 4;
        assert!(current.recovered(&old, Fault::Capacity));
        assert!(!current.retains(&survivors));
        survivors.session = Some(2);
        assert!(!old.retains(&survivors));
    }

    #[test]
    fn service_can_recover_before_credits_and_memory() {
        let old = view(1);
        let mut current = view(2);
        current.reserved += 1;
        assert!(current.primary.recovered(&old.primary, Fault::Restart));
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
        current.ring_bytes = Some(1024);
        assert!(!current.settled(None));
        current.leases = Some(0);
        assert!(current.settled(None));
        let direct = View {
            waiters: Some(0),
            leases: Some(0),
            ring_bytes: Some(2048),
            slots: None,
            ..view(1)
        };
        assert!(!current.settled(Some(&direct)));
        current.ring_bytes = direct.ring_bytes;
        assert!(current.settled(Some(&direct)));
        current.cq_rejections = Some(0);
        assert!(!current.settled(Some(&direct)));
    }

    #[test]
    fn source_credits_must_be_reclaimed_on_every_device() {
        let mut report: RdmaPathReport = serde_json::from_value(json!({
            "paths": [],
            "completion_queues": [{"device":"a", "shard":0, "capacity":512,
                "reserved":128, "connections":4, "registered_qps":4,
                "next_sequence_floor":1, "sequence_bits":32}],
            "devices": [
                {"device":"a", "connections":4, "peer_read_limit":1, "peer_reads_in_use":1},
                {"device":"b", "connections":0, "remote_write_limit":1, "remote_writes_in_use":1}
            ]
        }))
        .unwrap();
        let snapshot = |report: &RdmaPathReport| {
            let mut current = View::from_report(report.clone(), None).unwrap();
            current.slots = Some(0);
            serde_json::from_value::<View>(serde_json::to_value(current).unwrap()).unwrap()
        };
        let busy = snapshot(&report);
        assert_eq!((busy.peer_reads_in_use, busy.remote_writes_in_use), (1, 1));
        for (read, write) in [(0, 1), (1, 0), (0, 0)] {
            report.devices[0].peer_reads_in_use = read;
            report.devices[1].remote_writes_in_use = write;
            let current = snapshot(&report);
            assert_eq!(
                current.resources_settled(PATHS, None),
                read == 0 && write == 0
            );
        }
        let idle = snapshot(&report);
        assert!(idle.resources_settled(PATHS, Some(&idle)));
        report.devices[1].remote_write_limit = 32;
        assert!(!snapshot(&report).resources_settled(PATHS, Some(&idle)));
        // Spare capacity on another NIC cannot mask a local overrun.
        report.devices[1].peer_read_limit = 1;
        report.devices[0].peer_reads_in_use = 2;
        assert!(View::from_report(report, None).is_err());
    }

    #[test]
    fn credit_peaks_require_both_sources_in_each_window() {
        let mut client = view(1);
        let mut server = view(2);
        let mut before = CreditPeaks::default();
        assert!(before.observe(&client, &server).is_err());
        client.peer_read_limit = 1;
        server.remote_write_limit = 1;
        client.peer_reads_in_use = 1;
        assert!(!before.observe(&client, &server).unwrap());
        client.peer_reads_in_use = 0;
        server.remote_writes_in_use = 1;
        assert!(before.observe(&client, &server).unwrap());
        let mut after = CreditPeaks::default();
        assert!(!after.observe(&client, &server).unwrap());
        server.remote_writes_in_use = 0;
        client.peer_reads_in_use = 1;
        assert!(after.observe(&client, &server).unwrap());
        server.remote_write_limit = 32;
        assert!(after.observe(&client, &server).is_err());
    }

    #[test]
    fn separate_overlapping_peers_and_count_shared_resources_once() {
        let peers = Peers {
            primary: "tcp+rdma://127.0.0.1:1".parse().unwrap(),
            healthy: Some("tcp+rdma://127.0.0.1:1,127.0.0.1:2".parse().unwrap()),
        };
        let mut report: RdmaPathReport = serde_json::from_value(json!({
            "paths": [],
            "devices": [{"device":"dev", "connections":8}],
            "completion_queues": [{"device":"dev", "shard":0, "capacity":512,
                "reserved":256, "connections":8, "registered_qps":8,
                "next_sequence_floor":1, "sequence_bits":32}]
        }))
        .unwrap();
        let nic = json!({"device":"dev", "port_num":1, "gid_index":0});
        for qp in 1..=8 {
            let (peer, session) = if qp % 2 == 0 {
                (&peers.primary, 1)
            } else {
                (peers.healthy.as_ref().unwrap(), 2)
            };
            report.paths.push(
                serde_json::from_value(json!({
                    "peer":peer, "session_id":session, "qp_num":qp, "direction":"Outbound",
                    "healthy":true, "suspect":false,
                    "path":{"local":nic, "remote":nic, "same_connectivity_domain":true}
                }))
                .unwrap(),
            );
        }
        let mut baseline = View::from_report(report.clone(), Some(&peers)).unwrap();
        baseline.slots = Some(0);
        assert!(baseline.settled(None));
        assert_eq!(baseline.primary.qps, [2, 4, 6, 8]);
        let healthy = baseline.healthy.as_ref().unwrap();
        assert_eq!(healthy.qps, [1, 3, 5, 7]);
        report.paths.reverse();
        report.paths[0].suspect = true;
        report.recovering_peers.push(peers.primary.clone());
        let current = View::from_report(report.clone(), Some(&peers)).unwrap();
        assert!(current.primary.filling);
        assert_eq!(current.primary.suspect, 1);
        assert!(current.healthy.unwrap().stable_since(healthy));
        report.paths.retain(|p| p.peer != peers.healthy);
        let missing = View::from_report(report.clone(), Some(&peers)).unwrap();
        assert!(!missing.healthy.unwrap().stable_since(healthy));
        assert!(View::from_report(report.clone(), None).is_err());
        report.paths[0].peer = Some("tcp+rdma://127.0.0.1:2".parse().unwrap());
        assert!(View::from_report(report, Some(&peers)).is_err());

        let mut current: View =
            serde_json::from_value(serde_json::to_value(&baseline).unwrap()).unwrap();
        current.registered -= 1;
        assert!(!current.settled(Some(&baseline)));
        current.registered += 1;
        assert!(current.settled(Some(&baseline)));
        current.healthy.as_mut().unwrap().suspect = 1;
        assert!(!current.settled(Some(&baseline)));
    }

    #[test]
    fn stable_membership_tolerates_suspicion_but_rejects_churn() {
        let old = view(1).primary;
        let mut current = view(1).primary;
        current.suspect = 1;
        assert!(current.stable_since(&old));
        current.filling = true;
        assert!(!current.stable_since(&old));
        current.filling = false;
        current.paths += 1;
        assert!(!current.stable_since(&old));
        current.paths -= 1;
        current.qps[3] = 99;
        assert!(!current.stable_since(&old));
        assert!(!view(2).primary.stable_since(&old));
    }
}
