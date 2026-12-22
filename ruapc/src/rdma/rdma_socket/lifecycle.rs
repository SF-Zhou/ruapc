//! Path activation, admission during a drain, and failure notification.

use std::{
    sync::{RwLockReadGuard, atomic::Ordering},
    time::Instant,
};

use ruapc_wire::RdmaBinding;

use super::RdmaSocket;
use crate::{Error, ErrorKind, Result, rdma::StripePhase};

impl RdmaSocket {
    /// Start an outbound connection after publication has disarmed rollback.
    pub(crate) fn activate_published(&self) {
        self.release_sends();
        self.request_activation();
        self.mark_active();
    }

    /// Allows the poll thread to post autonomous SENDs (standalone ACKs and
    /// keepalives) on this connection. Ordinary members release on publication
    /// or first receive. Staged members release during physical verification
    /// while their activation lease and session admission remain separate.
    pub(crate) fn release_sends(&self) {
        self.send_released.store(true, Ordering::Release);
    }

    pub(crate) fn sends_released(&self) -> bool {
        self.send_released.load(Ordering::Acquire)
    }

    pub(crate) fn request_activation(&self) {
        self.activation_requested.store(true, Ordering::Release);
        self.wake_poller();
    }

    /// Schedules poll-thread maintenance of this connection. Use after any
    /// change that produces no completion: pending sends, activation, errors.
    pub(crate) fn wake_poller(&self) {
        self.queue_pair.wake_poller(&self.maintenance_queued);
    }

    pub(crate) fn mark_active(&self) {
        if self
            .state
            .phase
            .compare_exchange(
                StripePhase::Prepared as u8,
                StripePhase::Active as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            self.session.activated();
        }
    }

    /// Retire from new session sends and probes. Existing work can still
    /// complete until the drain timer closes this physical connection.
    pub(crate) fn mark_draining(&self) -> bool {
        let old = self
            .state
            .phase
            .swap(StripePhase::Draining as u8, Ordering::AcqRel);
        self.session_send_closed.notify_waiters();
        // No new logical send can enter. Wait for senders that had already
        // entered their synchronous commit before acknowledging this drain.
        drop(self.session_submission.write().unwrap());
        old != StripePhase::Draining as u8
    }

    pub(super) fn begin_submission(
        &self,
        binding: RdmaBinding,
    ) -> Result<Option<RwLockReadGuard<'_, ()>>> {
        if binding == RdmaBinding::Path {
            return Ok(None);
        }
        if !self.is_active() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        let guard = self.session_submission.read().unwrap();
        self.check_route(binding)?;
        Ok(Some(guard))
    }

    /// Keep physical controls and the suffix of an accepted READ on their
    /// original QP. A soft stall alone must never disable the last route.
    pub(crate) fn should_reroute(&self, binding: RdmaBinding) -> bool {
        binding == RdmaBinding::Session
            && self.state.is_stalled()
            && self.session.has_healthy_sibling(self.conn_id)
    }

    /// Classify only local pre-acceptance errors. Hard closure and drain
    /// are irreversible. A live session member with an open queue could
    /// only have withdrawn admission for a stall, even if it has since
    /// recovered. Never infer this from a peer response.
    pub(crate) fn yielded_submission(&self, binding: RdmaBinding, error: &Error) -> bool {
        binding == RdmaBinding::Session
            && error.kind == ErrorKind::ConnectionClosed
            && self.is_active()
            && self.state.is_ok()
            && !self.pending_sender.is_closed()
    }

    pub(in crate::rdma) fn can_move_submission(&self, binding: RdmaBinding, error: &Error) -> bool {
        self.yielded_submission(binding, error)
            || (binding == RdmaBinding::Session && self.failed_path(error))
    }

    pub(super) fn failed_path(&self, error: &Error) -> bool {
        (!self.state.is_ok() || !self.is_active())
            && matches!(
                error.kind,
                ErrorKind::ConnectionClosed | ErrorKind::RdmaSendFailed
            )
    }

    pub(super) fn check_route(&self, binding: RdmaBinding) -> Result<()> {
        if !self.state.is_ok()
            || (binding == RdmaBinding::Session
                && (!self.is_active() || self.should_reroute(binding)))
        {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        Ok(())
    }

    pub(super) fn admission_error(
        &self,
        binding: RdmaBinding,
        deadline: Option<Instant>,
        error: Error,
    ) -> Error {
        if binding == RdmaBinding::Session
            && matches!(
                error.kind,
                ErrorKind::Overloaded | ErrorKind::RdmaRateLimited | ErrorKind::Timeout
            )
            && deadline.is_none_or(|at| at > Instant::now())
            && let Err(unavailable) = self.check_route(RdmaBinding::Session)
        {
            return unavailable;
        }
        error
    }

    pub(in crate::rdma) fn wake_session_waiters(&self) {
        self.session_send_closed.notify_waiters();
    }

    /// Recovery probes must stay on the stalled QP until it leaves service.
    pub(crate) async fn wait_for_drain(&self) {
        self.wait_for_withdrawal(false).await;
    }

    async fn wait_for_withdrawal(&self, movable: bool) {
        loop {
            // A short stall may clear or lose its only alternative
            // between the notification and this task being polled.
            let closed = self.session_send_closed.notified();
            if !self.is_active()
                || !self.state.is_ok()
                || (movable && self.should_reroute(RdmaBinding::Session))
            {
                return;
            }
            closed.await;
        }
    }

    pub(crate) async fn send_closed(&self, binding: RdmaBinding) {
        if binding == RdmaBinding::Session {
            self.wait_for_withdrawal(true).await;
        } else {
            self.read_credits.closed().await;
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        self.state.is_active()
    }

    /// A probe issued before a peer's drain notice can finish afterwards.
    /// Claim the active member before closing it on a probe timeout.
    pub(in crate::rdma) fn fail_if_active(&self) {
        if self
            .state
            .phase
            .compare_exchange(
                StripePhase::Active as u8,
                StripePhase::Draining as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            self.set_error();
        }
    }

    pub(in crate::rdma) fn phase(&self) -> StripePhase {
        match self.state.phase.load(Ordering::Acquire) {
            n if n == StripePhase::Active as u8 => StripePhase::Active,
            n if n == StripePhase::Draining as u8 => StripePhase::Draining,
            _ => StripePhase::Prepared,
        }
    }

    #[cfg(test)]
    pub(in crate::rdma) fn reset_activation(&self) {
        self.state
            .phase
            .store(StripePhase::Prepared as u8, Ordering::Release);
    }

    /// Runs on every maintenance pass; the plain load keeps the common
    /// no-request case free of a locked read-modify-write.
    pub(crate) fn take_activation_request(&self) -> bool {
        self.activation_requested.load(Ordering::Acquire)
            && self.activation_requested.swap(false, Ordering::AcqRel)
    }

    pub(crate) fn set_accept_lease(&self, connection_id: u64) {
        debug_assert_ne!(connection_id, 0);
        self.accept_lease_id.store(connection_id, Ordering::Release);
    }

    pub(crate) fn mark_path_verified(&self) {
        if !self.state.path_verified.load(Ordering::Relaxed) {
            self.state.path_verified.store(true, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) fn reset_path_verified(&self) {
        self.state.path_verified.store(false, Ordering::Release);
    }

    /// Whether traffic has completed successfully on this NIC pair.
    pub(crate) fn is_path_verified(&self) -> bool {
        self.state.path_verified.load(Ordering::Acquire)
    }

    pub(crate) fn accept_lease_id(&self) -> Option<u64> {
        let id = self.accept_lease_id.load(Ordering::Acquire);
        (id != 0).then_some(id)
    }

    pub(crate) fn activate_accepted(&self) {
        self.release_sends();
        self.mark_active();
        self.accept_lease_id.store(0, Ordering::Release);
    }

    pub(in crate::rdma) fn set_stalled(&self, stalled: bool) {
        if self.state.set_stalled(stalled) {
            if stalled {
                self.wake_session_waiters();
            } else {
                self.session.activated();
            }
        }
    }

    pub fn set_error(&self) {
        self.close_path(true);
    }

    pub(crate) fn retire_from_peer(&self) {
        self.close_path(false);
    }

    fn close_path(&self, notify_peer: bool) {
        if !self.state.set_error() {
            return;
        }
        let notify_peer = notify_peer && self.sends_released();
        if notify_peer {
            self.session.begin_retirement();
        }
        self.session_send_closed.notify_waiters();
        self.read_credits.close();
        // Notify callers even if the provider never produces flush CQEs.
        // Failure notification preserves posted buffers and READ permits.
        self.fail_read_batches();
        self.large.close();
        self.session.detach(self.conn_id);
        if let Some(failed) = self.failure.lock().unwrap().take() {
            let _ = failed.send(notify_peer);
        }
        // The poll thread moves the QP to ERR, serialized with receive
        // reposting. A receive posted after the provider's ERR flush can
        // otherwise remain outstanding indefinitely (notably on RXE).
        self.wake_poller();
    }
}
