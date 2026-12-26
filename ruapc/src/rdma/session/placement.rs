//! A session owns every path transition. A placement is a temporary view
//! for the outbound controller, never a second inventory of live QPs.

use super::{Arc, Generation, RdmaSession, RdmaSocket};
use crate::rdma::{StripePhase, rdma_socket_pool::VerifiedSocket};

#[derive(Clone)]
pub(in crate::rdma) struct Stripe {
    pub(in crate::rdma) socket: Arc<RdmaSocket>,
    pub(in crate::rdma) slot: usize,
}

impl Stripe {
    pub(in crate::rdma) fn slot(&self) -> usize {
        self.slot
    }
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

    pub(in crate::rdma) fn owns_active_slot(&self, id: u64) -> bool {
        self.members
            .load()
            .all
            .iter()
            .any(|m| m.id == id && m.slot.is_some() && m.selectable())
    }

    pub(in crate::rdma) fn placement(&self) -> Placement {
        let members = self.members.load();
        let mut view = Placement {
            last_loss: members.last_loss,
            ..Default::default()
        };
        for m in &members.all {
            if let Some(slot) = m.slot
                && let Some(socket) = m.socket.upgrade()
            {
                let stripe = Stripe { socket, slot };
                if m.state.is_active() {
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
        let new = verified.commit();
        let activated = new.enable_submissions();
        debug_assert!(activated);
        if let Some(old) = victim {
            old.withdraw_submissions();
        }
        self.publish(next);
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
            || !path.enable_submissions()
        {
            return Err(crate::ErrorKind::ConnectionClosed.into());
        }
        path.release_sends();
        self.publish((**current).clone());
        drop(generation);
        self.activated();
        Ok(())
    }

    pub(in crate::rdma) fn drain(&self, path: &RdmaSocket) -> bool {
        let generation = self.generation.lock().unwrap();
        let changed = path.withdraw_submissions();
        if changed {
            self.publish((**self.members.load()).clone());
        }
        drop(generation);
        path.finish_withdrawal();
        changed
    }
}
