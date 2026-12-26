//! Path activation, admission during a drain, and failure notification.

use std::sync::{RwLockReadGuard, atomic::Ordering};

use ruapc_wire::RdmaBinding;

use super::RdmaSocket;
use crate::{
    Result,
    rdma::StripePhase,
    sockets::{SubmitError, SubmitResult},
};

impl RdmaSocket {
    pub(crate) fn release_sends(&self) {
        self.send_released.store(true, Ordering::Release);
    }

    pub(crate) fn sends_released(&self) -> bool {
        self.send_released.load(Ordering::Acquire)
    }

    /// Wait outside the membership lock. A synchronous poster may need to
    /// detach this path before releasing its submission guard.
    pub(in crate::rdma) fn finish_withdrawal(&self) {
        self.session_send_closed.notify_waiters();
        drop(self.session_submission.write().unwrap());
    }

    #[cfg(test)]
    pub(in crate::rdma) fn mark_active(&self) {
        self.session.activate(self).unwrap();
    }

    pub(crate) fn mark_draining(&self) -> bool {
        self.session.drain(self)
    }

    pub(super) fn begin_submission(
        &self,
        binding: RdmaBinding,
    ) -> SubmitResult<Option<RwLockReadGuard<'_, ()>>> {
        if binding == RdmaBinding::Path {
            return Ok(None);
        }
        if !self.is_active() {
            return Err(SubmitError::closed());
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

    pub(super) fn check_route(&self, binding: RdmaBinding) -> SubmitResult<()> {
        if !self.state.is_ok() || (binding == RdmaBinding::Session && !self.is_active()) {
            return Err(SubmitError::closed());
        }
        if self.should_reroute(binding) {
            return Err(SubmitError::Yielded);
        }
        Ok(())
    }

    pub(in crate::rdma) fn wake_session_waiters(&self) {
        self.session_send_closed.notify_waiters();
    }

    /// Recovery probes must stay on the stalled QP until it leaves service.
    pub(crate) async fn wait_for_drain(&self) {
        self.wait_for_withdrawal(false).await;
    }

    async fn wait_for_withdrawal(&self, movable: bool) -> SubmitError {
        loop {
            // A short stall may clear or lose its only alternative
            // between the notification and this task being polled.
            let closed = self.session_send_closed.notified();
            if !self.is_active() || !self.state.is_ok() {
                return SubmitError::closed();
            }
            if movable && self.should_reroute(RdmaBinding::Session) {
                return SubmitError::Yielded;
            }
            closed.await;
        }
    }

    pub(crate) async fn send_closed(&self, binding: RdmaBinding) -> SubmitError {
        if binding == RdmaBinding::Session {
            self.wait_for_withdrawal(true).await
        } else {
            self.read_credits().closed().await;
            SubmitError::closed()
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        self.state.is_active()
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
        self.session.reset_activation(self);
    }

    pub(crate) fn set_accept_lease(&self, connection_id: u64) {
        debug_assert_ne!(connection_id, 0);
        self.accept_lease_id.store(connection_id, Ordering::Release);
    }

    pub(crate) fn accept_lease_id(&self) -> Option<u64> {
        let id = self.accept_lease_id.load(Ordering::Acquire);
        (id != 0).then_some(id)
    }

    pub(in crate::rdma) fn activate_accepted(&self) -> Result<()> {
        self.session.activate(self)?;
        self.accept_lease_id.store(0, Ordering::Release);
        Ok(())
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
        self.transport.close();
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

#[cfg(test)]
impl RdmaSocket {
    /// Hold a sender inside admission until the old route is withdrawn.
    /// Its failure must be able to detach before withdrawal can return.
    pub(in crate::rdma) fn fail_during_withdrawal(
        &self,
        withdraw: impl FnOnce() -> bool + Send,
        before_failure: impl FnOnce() + Send,
    ) {
        use std::{
            sync::{Arc, mpsc},
            task::{Context, Wake, Waker},
            time::Duration,
        };

        struct Withdrawn(mpsc::Sender<()>);
        impl Wake for Withdrawn {
            fn wake(self: Arc<Self>) {
                let _ = self.0.send(());
            }
        }

        let wait = Duration::from_secs(5);
        std::thread::scope(|scope| {
            // Pause at the same guard held across the final check and SEND.
            let admission = self
                .begin_submission(RdmaBinding::Session)
                .unwrap()
                .unwrap();
            let (withdrawn, notice) = mpsc::channel();
            let waker = Waker::from(Arc::new(Withdrawn(withdrawn)));
            let mut closed = std::pin::pin!(self.wait_for_drain());
            assert!(
                closed
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            let drain = scope.spawn(withdraw);
            notice
                .recv_timeout(wait)
                .expect("withdraw before waiting for posters");

            // A failed post can detach while still holding admission. Keep
            // the guard here so a lock-order regression fails with a timeout
            // and can release the worker before the scope joins it.
            let (done, detached) = mpsc::channel();
            scope.spawn(move || {
                let rejected = self.begin_submission(RdmaBinding::Session).is_err();
                assert!(self.begin_submission(RdmaBinding::Path).unwrap().is_none());
                before_failure();
                self.set_error();
                let _ = done.send(rejected);
            });
            let result = detached.recv_timeout(wait);
            assert!(!drain.is_finished());
            drop(admission);
            assert!(result.expect("detach must not wait on a draining sender"));
            assert!(drain.join().unwrap());
        });
    }
}

#[cfg(test)]
mod tests {
    use crate::rdma::test_utils::RdmaConnection;

    #[tokio::test]
    async fn drain_waits_for_an_admitted_sender_without_blocking_failure_detach() {
        let connection = RdmaConnection::establish().await;
        let path = &connection.socket;
        path.fail_during_withdrawal(
            || path.mark_draining(),
            || assert!(path.session.select().is_none()),
        );
        assert!(path.session.is_closed());
        assert_eq!(path.session.last_loss(), None);
        connection.shutdown().await;
    }
}
