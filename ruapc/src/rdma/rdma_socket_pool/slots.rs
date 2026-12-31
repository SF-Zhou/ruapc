//! The controller owns a bounded set of attempts. A slot is local to one
//! remote NIC in one QoS session. Draining QPs no longer occupy their old slots.

use super::{RdmaPathInfo, Stripe, next_attempt_id};

#[derive(Default)]
pub(super) struct Reservations(Vec<Attempt>);

struct Attempt {
    id: u64,
    path: RdmaPathInfo,
    slot: usize,
}

impl Reservations {
    pub(super) fn paths(&self) -> impl Iterator<Item = &RdmaPathInfo> {
        self.0.iter().map(|a| &a.path)
    }

    pub(super) fn reserve(&mut self, active: &[Stripe], path: &RdmaPathInfo) -> u64 {
        let slot = self.vacant(active, &path.remote.device);
        let id = next_attempt_id();
        self.0.push(Attempt {
            id,
            slot,
            path: path.clone(),
        });
        id
    }

    /// Two concurrent attempts can use identical NICs, ports and GIDs.
    /// A completion consumes exactly its own reservation.
    pub(super) fn release(&mut self, id: u64) -> usize {
        let index = self
            .0
            .iter()
            .position(|a| a.id == id)
            .expect("controller owns every outstanding attempt");
        self.0.swap_remove(index).slot
    }

    /// Reuse holes without ever allocating based on a configured target.
    pub(super) fn vacant(&self, active: &[Stripe], remote: &str) -> usize {
        let mut used = vec![false; active.len() + self.0.len() + 1];
        let active = active
            .iter()
            .filter(|s| s.socket.path.remote.device == remote)
            .map(|s| s.slot);
        let pending = self
            .0
            .iter()
            .filter(|a| a.path.remote.device == remote)
            .map(|a| a.slot);
        for slot in active.chain(pending) {
            if let Some(entry) = used.get_mut(slot) {
                *entry = true;
            }
        }
        used.iter().position(|entry| !entry).unwrap()
    }
}
