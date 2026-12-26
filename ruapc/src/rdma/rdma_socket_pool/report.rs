//! Path/connection introspection: the RDMA path report.

use std::{
    sync::atomic::Ordering,
    sync::{Arc, Weak},
};

use super::{RdmaSocket, RdmaSocketPool};
use crate::Endpoint;
use crate::rdma::{RdmaPathEntry, RdmaPathReport, StripePhase};

impl RdmaSocketPool {
    /// Collect published outbound paths and live inbound paths. Device
    /// counts and READ budgets are sampled separately.
    pub(crate) async fn path_report(&self) -> RdmaPathReport {
        let devices = self
            .devices
            .iter()
            .enumerate()
            .map(|(index, device)| device.load(self.conn_counts[index].load(Ordering::Acquire)))
            .collect();

        let mut paths = Vec::new();
        let mut pending_fill_peers = Vec::new();
        let mut recovering_peers = Vec::new();
        for peer in self.peers.iter() {
            let peer = peer.value();
            // One lock: intents and stripes come from the same moment.
            let stripes = peer.lock_stripes();
            if stripes.fill_pending() {
                pending_fill_peers.push(peer.endpoint.clone());
            }
            if stripes.recovery_requested() {
                recovering_peers.push(peer.endpoint.clone());
            }
            for (phase, entries) in [
                (StripePhase::Active, stripes.active.as_slice()),
                (StripePhase::Draining, stripes.draining.as_slice()),
            ] {
                for stripe in entries {
                    paths.push(path_entry(
                        &stripe.socket,
                        Some(peer.endpoint.clone()),
                        Some(stripe.slot()),
                        phase,
                    ));
                }
            }
        }

        let inbound: Vec<Arc<RdmaSocket>> = self
            .inbound
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for socket in inbound {
            paths.push(path_entry(&socket, None, None, socket.phase()));
        }
        RdmaPathReport {
            devices,
            paths,
            pending_fill_peers,
            recovering_peers,
            completion_queues: self.pollers.report(),
        }
    }
}

fn path_entry(
    socket: &RdmaSocket,
    peer: Option<Endpoint>,
    slot: Option<usize>,
    phase: StripePhase,
) -> RdmaPathEntry {
    let (suspect, stalled, stall_count) = socket.state.path_health();
    RdmaPathEntry {
        session_id: socket.session.conn_id,
        peer,
        slot,
        direction: socket.direction,
        path: socket.path.clone(),
        qp_num: socket.queue_pair.qp_num(),
        healthy: socket.state.is_ok(),
        suspect,
        stalled,
        stall_count,
        phase,
    }
}
