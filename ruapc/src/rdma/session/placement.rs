//! A session owns every path transition. A placement is a temporary view
//! for the outbound controller, never a second inventory of live QPs.

use super::{Arc, Generation, Ordering, RdmaSession, RdmaSocket};
use crate::rdma::{RdmaConnDirection, StripePhase, rdma_socket_pool::VerifiedSocket};

#[derive(Clone)]
pub(in crate::rdma) struct Stripe {
    pub(in crate::rdma) socket: Arc<RdmaSocket>,
    pub(in crate::rdma) slot: usize,
}

#[derive(Default)]
pub(in crate::rdma) struct Placement {
    pub(in crate::rdma) active: Vec<Stripe>,
    pub(in crate::rdma) draining: Option<Stripe>,
    pub(in crate::rdma) last_loss: Option<u64>,
}

pub(in crate::rdma) enum AdmissionError {
    Closed,
    Superseded,
}

impl RdmaSession {
    pub(in crate::rdma) fn last_loss(&self) -> Option<u64> {
        self.members.load().last_loss
    }

    /// Prepared siblings keep the session alive, but cannot introduce
    /// another outbound handshake until one has been published.
    pub(in crate::rdma) fn has_placement(&self) -> bool {
        self.members.load().all.iter().any(|m| m.slot.is_some())
    }

    /// A failed slot stays assigned until detach records its loss, but it
    /// cannot introduce a new handshake during that interval.
    pub(in crate::rdma) fn has_live_placement(&self) -> bool {
        self.members
            .load()
            .all
            .iter()
            .any(|m| m.slot.is_some() && m.state.is_ok())
    }

    pub(in crate::rdma) fn owns_active_slot(&self, id: u64) -> bool {
        let members = self.members.load();
        members.active.iter().any(|&index| {
            let m = &members.all[index];
            m.id == id && m.slot.is_some() && m.selectable()
        })
    }

    pub(in crate::rdma) fn placement(&self) -> Placement {
        let members = self.members.load();
        let mut view = Placement {
            last_loss: members.last_loss,
            ..Default::default()
        };
        // Classify by the published projection. During a handoff the
        // victim can still accept an old reader while its slot is reassigned.
        for (index, m) in members.all.iter().enumerate() {
            let Some(slot) = m.slot else { continue };
            let active = members.active.binary_search(&index).is_ok();
            if !active && view.draining.is_some() {
                continue;
            }
            if let Some(socket) = m.socket.upgrade() {
                let stripe = Stripe { socket, slot };
                if active {
                    view.active.push(stripe);
                } else {
                    view.draining = Some(stripe);
                }
            }
        }
        view
    }

    /// Commit an outbound path under the same lock as detach. Rollback
    /// stays armed on every early return. The caller owns slot allocation.
    pub(in crate::rdma) fn admit(
        &self,
        verified: VerifiedSocket,
        slot: usize,
        victim: Option<&Arc<RdmaSocket>>,
    ) -> Result<(), AdmissionError> {
        // Keep upgraded sockets until after the writer guard is released.
        // A final path drop can itself need to detach.
        let view;
        let new;
        let generation = self.generation.lock().unwrap();
        let socket = verified.socket();
        let current = self.members.load();
        let Some(index) = current.all.iter().position(|m| m.id == socket.conn_id) else {
            return Err(AdmissionError::Closed);
        };
        if *generation != Generation::Live
            || !socket.state.is_ok()
            || socket.phase() != StripePhase::Prepared
            || current.all[index].slot.is_some()
        {
            return Err(AdmissionError::Closed);
        }
        view = self.placement();
        if let Some(old) = victim
            && (view.draining.is_some()
                || !view
                    .active
                    .iter()
                    .any(|p| Arc::ptr_eq(&p.socket, old) && old.state.is_ok()))
        {
            return Err(AdmissionError::Superseded);
        }
        if view.active.iter().any(|p| {
            p.slot == slot
                && p.socket.path.remote.device == socket.path.remote.device
                && victim.is_none_or(|v| !Arc::ptr_eq(&p.socket, v))
        }) {
            return Err(AdmissionError::Superseded);
        }
        let mut next = (**current).clone();
        next.all[index].slot = Some(slot);
        new = verified.commit();
        new.state
            .phase
            .store(StripePhase::Active as u8, Ordering::Release);
        self.publish_transition(next, victim.map(Arc::as_ref));
        drop(generation);
        self.activated();
        Ok(())
    }

    /// Recheck the path after lease validation. A close may already have
    /// detached it while the activation handler waited for this lock.
    pub(in crate::rdma) fn activate(&self, path: &RdmaSocket) -> crate::Result<()> {
        let generation = self.generation.lock().unwrap();
        let current = self.members.load();
        if *generation != Generation::Live
            || !current.all.iter().any(|m| m.id == path.conn_id)
            || !path.state.is_ok()
            || path.phase() != StripePhase::Prepared
        {
            return Err(crate::ErrorKind::ConnectionClosed.into());
        }
        path.state
            .phase
            .store(StripePhase::Active as u8, Ordering::Release);
        path.release_sends();
        self.publish((**current).clone());
        drop(generation);
        self.activated();
        Ok(())
    }

    /// Serialize withdrawal with activation, replacement and detach. A
    /// failed active slot must still be recorded as a loss by detach.
    fn withdraw(&self, path: &RdmaSocket, inbound_probe: bool) -> bool {
        let _generation = self.generation.lock().unwrap();
        let current = self.members.load();
        let phase = path.phase();
        if !path.state.is_ok()
            || phase == StripePhase::Draining
            || (inbound_probe
                && (path.direction != RdmaConnDirection::Inbound || phase != StripePhase::Active))
            || !current.all.iter().any(|m| m.id == path.conn_id)
        {
            return false;
        }
        self.publish_transition((**current).clone(), Some(path));
        true
    }

    pub(in crate::rdma) fn drain(&self, path: &RdmaSocket) -> bool {
        let changed = self.withdraw(path, false);
        path.finish_withdrawal();
        changed
    }

    /// An inbound probe may finish after a peer's drain notice. Only a
    /// probe that claimed the active path may close it. Failure detaches it
    /// synchronously, so release the membership lock first.
    pub(in crate::rdma) fn fail_if_active(&self, path: &RdmaSocket) {
        if self.withdraw(path, true) {
            path.set_error();
        }
    }

    #[cfg(test)]
    pub(in crate::rdma) fn reset_activation(&self, path: &RdmaSocket) {
        let _generation = self.generation.lock().unwrap();
        let current = self.members.load();
        assert!(current.all.iter().any(|m| m.id == path.conn_id));
        path.state
            .phase
            .store(StripePhase::Prepared as u8, Ordering::Release);
        self.publish((**current).clone());
    }
}
