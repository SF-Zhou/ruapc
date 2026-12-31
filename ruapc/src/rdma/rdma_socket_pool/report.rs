//! Path/connection introspection: the RDMA path report.

use std::sync::atomic::Ordering;

use super::{RdmaSocket, RdmaSocketPool};
use crate::Endpoint;
use crate::rdma::{RdmaPathEntry, RdmaPathReport, StripePhase};

impl RdmaSocketPool {
    #[cfg(feature = "test-support")]
    pub(crate) fn receive_ring_bytes(&self) -> usize {
        self.ring_bytes.load(Ordering::Acquire)
    }

    /// Collect active and draining outbound paths and live inbound paths.
    /// Sample device admission and CQ counters separately.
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
        for group in self.peers.iter() {
            for peer in &group.draining {
                if let Some(session) = peer.current_session() {
                    for socket in session.registered_paths() {
                        paths.push(path_entry(
                            &socket,
                            Some(peer.endpoint.clone()),
                            None,
                            StripePhase::Draining,
                        ));
                    }
                }
            }
            for peer in &group.live {
                let (stripes, fill) = peer.snapshot();
                if fill != super::peer::FillState::Idle {
                    pending_fill_peers.push(peer.endpoint.clone());
                }
                if fill == super::peer::FillState::Recovering {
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
                            Some(stripe.slot),
                            phase,
                        ));
                    }
                }
            }
        }
        for socket in self.inbound_paths() {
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
        qos: socket.session.qos,
        peer,
        slot,
        direction: socket.direction,
        path: socket.path.clone(),
        qp_num: socket.qp_num(),
        healthy: socket.state.is_ok(),
        suspect,
        stalled,
        stall_count,
        phase,
    }
}
