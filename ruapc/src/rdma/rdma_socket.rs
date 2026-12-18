//! Connection state and the RDMA socket send path.

mod encode;
mod large;
mod read;

use std::sync::{
    Arc, Mutex, RwLock, RwLockReadGuard,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use ruapc_rdma::ibv_send_flags;
use ruapc_wire::RdmaBinding;
#[cfg(test)]
use serde::Serialize;
use tokio::sync::{Notify, mpsc::Sender, oneshot};

use super::{
    RdmaBandwidthLimiter, RdmaConnDirection, RdmaPathInfo, RdmaSession, RdmaState, SendPermit,
    SendReservations, StripePhase,
};
use crate::{
    Buffer, BufferPool, Context, Error, State,
    core::{ContextEndpoint, RdmaIngress},
    error::{ErrorKind, Result},
    msg::MsgMeta,
    rdma::{
        poller::{PollerWaker, ReservedQueuePair},
        rdma_service::is_payload_method,
    },
    sockets::{SendRequest, reserve_send},
    task::next_conn_id,
};

pub(crate) struct RdmaSocketConfig {
    pub(crate) remote_domain: u64,
    pub(crate) accepted_id: Option<u64>,
    pub(crate) failure: Option<oneshot::Sender<bool>>,
    pub(crate) session: Arc<RdmaSession>,
    pub(crate) max_msg_size: usize,
    pub(crate) max_large_msg_size: usize,
    pub(crate) max_inflight_large_bytes: usize,
    pub(crate) send_window: u32,
    pub(crate) path: RdmaPathInfo,
    pub(crate) read_timeout: Option<Duration>,
    pub(crate) read_permits: Arc<tokio::sync::Semaphore>,
    pub(crate) bandwidth_limiter: Arc<RdmaBandwidthLimiter>,
    pub(crate) sq_read_cap: u32,
    pub(crate) progress: super::poller::Activity,
}

pub(crate) use read::ReadCredits;

#[derive(Debug)]
pub struct RdmaSocket {
    /// The QP owns posted memory through completion and successful destruction.
    pub(crate) queue_pair: ReservedQueuePair,
    // The provider QP must be destroyed before unconfirmed remote READ
    // sources are released. Never move this field ahead of queue_pair.
    large: large::LargeTransfers,
    /// Field order ensures unpolled READ permits return only after QP destruction.
    pub(crate) read_credits: ReadCredits,
    pending_reads: read::PendingReads,
    pub(crate) rdmabuf_pool: Arc<BufferPool>,
    pub(crate) state: RdmaState,
    pub(super) progress: super::poller::Activity,
    /// Window-blocked framed sends, flushed by the poll thread once
    /// credits free up.
    pub(crate) pending_sender: Sender<Buffer>,
    /// Wakes the device poll thread (pending sends, error teardown).
    poller_waker: PollerWaker,
    /// Set while this connection is queued for poll-thread maintenance.
    pub(crate) maintenance_queued: AtomicBool,
    /// Negotiated maximum serialized message size (= the peer's receive
    /// buffer size).
    pub(crate) max_msg_size: usize,
    max_large_msg_size: usize,
    /// Peer registration domain negotiated during bootstrap, scoped to the session.
    pub(crate) remote_domain: u64,
    /// The (local NIC, remote NIC) pair this connection runs on.
    pub(crate) path: RdmaPathInfo,
    /// Process-wide unique connection id (see [`crate::task::next_conn_id`]).
    pub(crate) conn_id: u64,
    /// The acceptor's process-unique path ID, agreed by both sides.
    pub(crate) accepted_id: u64,
    /// Only the initiator owns this member's placement and migration policy.
    pub(super) direction: RdmaConnDirection,
    /// Wake the lifecycle task on failure, even on a non-Tokio poll thread.
    failure: Mutex<Option<oneshot::Sender<bool>>>,
    pub(crate) session: Arc<RdmaSession>,
    pub(crate) ingress: Arc<RdmaIngress>,
    /// Initiator asks the poll thread to send one accounted immediate-only
    /// SEND after publication.
    activation_requested: AtomicBool,
    /// Publication or activation makes this member selectable. A coordinated
    /// drain is permanent even when it races the acceptor's first receive.
    phase: AtomicU8,
    /// A drain acknowledges exclusion of new logical sends. Readers hold
    /// this guard only across the synchronous transport acceptance point.
    session_submission: RwLock<()>,
    session_send_closed: Notify,
    /// Gates autonomous ACKs and keepalives. Ordinary initiators release at
    /// publication, staged initiators release for physical verification, and
    /// acceptors release after a receive authorized by their lease.
    send_released: AtomicBool,
    /// Server-side accept lease notified by the first successful receive.
    accept_lease_id: AtomicU64,
    /// Set by the poll thread on the first successful SEND or receive
    /// completion. RTS programs only local state, so a connection that fails
    /// before this point usually ran on an unreachable NIC pair.
    path_verified: AtomicBool,
    /// Shared bandwidth shaper for the local RDMA port.
    pub(crate) bandwidth_limiter: Arc<RdmaBandwidthLimiter>,
    /// Software budget for READ admission and completion. `None` disables
    /// this budget, but not request deadlines. Completion expiry uses the
    /// poll thread's sweep; only contended admission creates a timer.
    read_timeout: Option<Duration>,
}

impl RdmaSocket {
    pub(crate) fn new(
        queue_pair: ReservedQueuePair,
        rdmabuf_pool: Arc<BufferPool>,
        pending_sender: Sender<Buffer>,
        poller_waker: PollerWaker,
        config: RdmaSocketConfig,
    ) -> Arc<Self> {
        let conn_id = next_conn_id();
        Arc::new_cyclic(|path| Self {
            queue_pair,
            large: large::LargeTransfers::new(config.max_inflight_large_bytes),
            read_credits: ReadCredits::new(config.read_permits, config.sq_read_cap),
            pending_reads: read::PendingReads::default(),
            rdmabuf_pool,
            state: RdmaState::new(config.send_window.max(1)),
            progress: config.progress,
            pending_sender,
            poller_waker,
            maintenance_queued: AtomicBool::new(false),
            max_msg_size: config.max_msg_size,
            max_large_msg_size: config.max_large_msg_size,
            ingress: Arc::new(RdmaIngress {
                path: path.clone(),
                session: config.session.clone(),
                remote_domain: config.remote_domain,
                remote_port: config.path.remote.port_num,
            }),
            path: config.path,
            remote_domain: config.remote_domain,
            conn_id,
            accepted_id: config.accepted_id.unwrap_or(conn_id),
            direction: if config.accepted_id.is_some() {
                RdmaConnDirection::Outbound
            } else {
                RdmaConnDirection::Inbound
            },
            failure: Mutex::new(config.failure),
            session: config.session,
            activation_requested: AtomicBool::new(false),
            phase: AtomicU8::new(StripePhase::Prepared as u8),
            session_submission: RwLock::new(()),
            session_send_closed: Notify::new(),
            send_released: AtomicBool::new(false),
            accept_lease_id: AtomicU64::new(0),
            path_verified: AtomicBool::new(false),
            bandwidth_limiter: config.bandwidth_limiter,
            read_timeout: config.read_timeout,
        })
    }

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
        self.poller_waker
            .wake_conn(self.queue_pair.qp_num(), &self.maintenance_queued);
    }

    pub(crate) fn mark_active(&self) {
        if self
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
            .phase
            .swap(StripePhase::Draining as u8, Ordering::AcqRel);
        self.session_send_closed.notify_waiters();
        // No new logical send can enter. Wait for senders that had already
        // entered their synchronous commit before acknowledging this drain.
        drop(self.session_submission.write().unwrap());
        old != StripePhase::Draining as u8
    }

    fn begin_submission(&self, binding: RdmaBinding) -> Result<Option<RwLockReadGuard<'_, ()>>> {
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

    pub(super) fn can_move_submission(&self, binding: RdmaBinding, error: &Error) -> bool {
        self.yielded_submission(binding, error)
            || (binding == RdmaBinding::Session && self.failed_path(error))
    }

    fn failed_path(&self, error: &Error) -> bool {
        (!self.state.is_ok() || !self.is_active())
            && matches!(
                error.kind,
                ErrorKind::ConnectionClosed | ErrorKind::RdmaSendFailed
            )
    }

    fn check_route(&self, binding: RdmaBinding) -> Result<()> {
        if !self.state.is_ok()
            || (binding == RdmaBinding::Session
                && (!self.is_active() || self.should_reroute(binding)))
        {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        Ok(())
    }

    fn admission_error(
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

    pub(super) fn wake_session_waiters(&self) {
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
        self.phase.load(Ordering::Acquire) == StripePhase::Active as u8
    }

    /// A probe issued before a peer's drain notice can finish afterwards.
    /// Claim the active member before closing it on a probe timeout.
    pub(super) fn fail_if_active(&self) {
        if self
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

    pub(super) fn phase(&self) -> StripePhase {
        match self.phase.load(Ordering::Acquire) {
            n if n == StripePhase::Active as u8 => StripePhase::Active,
            n if n == StripePhase::Draining as u8 => StripePhase::Draining,
            _ => StripePhase::Prepared,
        }
    }

    #[cfg(test)]
    pub(super) fn reset_activation(&self) {
        self.phase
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
        if !self.path_verified.load(Ordering::Relaxed) {
            self.path_verified.store(true, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) fn reset_path_verified(&self) {
        self.path_verified.store(false, Ordering::Release);
    }

    /// Whether traffic has completed successfully on this NIC pair.
    pub(crate) fn is_path_verified(&self) -> bool {
        self.path_verified.load(Ordering::Acquire)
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

    pub(super) fn set_stalled(&self, stalled: bool) {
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
        self.session_send_closed.notify_waiters();
        self.read_credits.close();
        // Notify callers even if the provider never produces flush CQEs.
        // Failure notification preserves posted buffers and READ permits.
        self.fail_read_batches();
        self.large.close();
        self.session.detach(self.conn_id);
        if let Some(failed) = self.failure.lock().unwrap().take() {
            let _ = failed.send(notify_peer && self.sends_released());
        }
        // The poll thread moves the QP to ERR, serialized with receive
        // reposting. A receive posted after the provider's ERR flush can
        // otherwise remain outstanding indefinitely (notably on RXE).
        self.wake_poller();
    }

    /// Reserves SEND bandwidth before advertising local read buffers to the
    /// peer, which is expected to read the complete logical space.
    pub(crate) async fn reserve_send_bandwidth(
        &self,
        bytes: u64,
        request_deadline: Option<Instant>,
        binding: RdmaBinding,
        reservations: &mut SendReservations,
    ) -> Result<()> {
        if bytes == 0 {
            return self
                .bandwidth_limiter
                .reserve_send(bytes, request_deadline)
                .await;
        }
        // A probe stays on one QP after acceptance. Before acceptance its
        // caller can retry on a sibling sharing the same port reservation.
        self.check_route(binding)?;
        let ready = reservations
            .reserve(&self.bandwidth_limiter, bytes, request_deadline)
            .map_err(|error| self.admission_error(binding, request_deadline, error))?;
        if ready > Instant::now() {
            tokio::select! {
                biased;
                () = self.send_closed(binding) => {
                    return Err(ErrorKind::ConnectionClosed.into());
                }
                () = tokio::time::sleep_until(ready.into()) => {}
            }
        }
        if request_deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(())
    }
}

impl Drop for RdmaSocket {
    fn drop(&mut self) {
        if self.state.is_ok() {
            self.session.detach(self.conn_id);
        }
        // No posting or completion can still execute through this socket.
        // Snapshot only: refunding here would release admission before the QP
        // is destroyed. Fields then drop in order: QP, large transfers, credits.
        self.read_credits
            .record_unpolled(self.queue_pair.pending_read_count());
    }
}

impl RdmaSocket {
    /// Compare verified siblings on the same port. They already share
    /// link pacing and device READ credits. Demote busy QPs first, then
    /// prefer free READ SQ space, a shorter SEND queue and a lighter window.
    #[cfg(target_os = "linux")]
    pub(super) fn managed_qp_rank(&self, inbound: bool) -> (u8, usize, u64, u64) {
        let read_full = inbound && self.read_credits.sq_exhausted();
        let queued = self.pending_sender.max_capacity() - self.pending_sender.capacity();
        let window = self.state.window_pressure();
        let busy = read_full || queued != 0 || window >= (7 << 29);
        (
            u8::from(busy),
            usize::from(read_full),
            queued as u64,
            window,
        )
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn port_backlogged(&self, inbound: bool) -> bool {
        self.bandwidth_limiter.backlogged(inbound)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn device_read_pressure(&self) -> bool {
        self.read_credits.device_exhausted()
    }

    /// Lower is better. Prefer paths verified by traffic, demote a timed-out
    /// probe even before its close threshold, then compare local backpressure.
    /// This is advisory: ranking never reserves a queue entry or a credit.
    pub(crate) fn route_rank(&self) -> (u8, usize, u64, u64) {
        let health = if self.state.is_suspect() {
            2
        } else {
            u8::from(!self.is_path_verified())
        };
        let queued = self.pending_sender.max_capacity() - self.pending_sender.capacity();
        (
            health,
            queued,
            self.bandwidth_limiter.send_debt_us(),
            self.state.window_pressure(),
        )
    }

    /// Physical control RPCs, including their responses and nested probes,
    /// must stay on this QP even when it belongs to a multipath session.
    pub(crate) fn control_context(
        self: &Arc<Self>,
        state: Arc<State>,
        deadline: Option<Instant>,
    ) -> Context {
        Context {
            endpoint: ContextEndpoint::RdmaControl(self.clone()),
            msg_meta: Default::default(),
            deadline,
            state,
            drop_guard: None,
        }
    }

    /// Ordinary RPCs follow the session. The public probe wire method selects
    /// a physical path at acquisition and verifies that same path end to end.
    pub(crate) fn application_binding(method: &str) -> RdmaBinding {
        if method == "RdmaService/probe" {
            RdmaBinding::Path
        } else {
            RdmaBinding::Session
        }
    }

    /// Only protocol operations bound to this QP can use its physical waiter
    /// namespace. Source validation follows the request that advertised it.
    pub(crate) fn validate_request_binding(method: &str, binding: RdmaBinding) -> Result<()> {
        let allowed = match method {
            "MemoryService/validate_read_source" => true,
            "RdmaService/activate_path"
            | "RdmaService/retire_path"
            | "RdmaService/read_regions"
            | "RdmaService/probe"
            | "RdmaService/offer"
            | "RdmaService/finish" => binding == RdmaBinding::Path,
            _ => binding == RdmaBinding::Session,
        };
        if allowed {
            Ok(())
        } else {
            Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("invalid RDMA binding for {method}"),
            ))
        }
    }

    pub(crate) fn validate_received_binding(&self, meta: &MsgMeta) -> Result<()> {
        let binding = meta.rdma_binding();
        // Staged acceptors exchange only inline physical controls. An offer
        // can contain a session message and be dispatched after activation.
        if self.accept_lease_id().is_some()
            && (binding == RdmaBinding::Session
                || (meta.is_req() && meta.method == "RdmaService/offer"))
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "session RPC or large payload on an unactivated RDMA path".into(),
            ));
        }
        if meta.is_req() {
            Self::validate_request_binding(&meta.method, binding)?;
        }
        Ok(())
    }

    pub(crate) fn rpc_id(&self, binding: RdmaBinding) -> u64 {
        match binding {
            RdmaBinding::Session => self.session.conn_id,
            RdmaBinding::Path => self.conn_id,
        }
    }

    #[cfg(test)]
    pub(crate) async fn send<P: Serialize>(
        self: &Arc<Self>,
        meta: &mut MsgMeta,
        payload: &P,
        state: &Arc<State>,
    ) -> Result<()> {
        self.send_on_path(
            RdmaBinding::Path,
            meta,
            payload,
            state,
            None,
            &mut SendReservations::default(),
        )
        .await
    }

    pub(crate) async fn send_on_path(
        self: &Arc<Self>,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        payload: impl ruapc_wire::EncodePayload + Copy,
        state: &Arc<State>,
        response_deadline: Option<Instant>,
        reservations: &mut SendReservations,
    ) -> Result<()> {
        self.send_encoded(
            binding,
            meta,
            |meta| self.serialize_msg(binding, meta, payload),
            state,
            response_deadline,
            reservations,
        )
        .await
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn send_forwarded(
        self: &Arc<Self>,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        forward: &crate::managed::Forward,
        state: &Arc<State>,
        reservations: &mut SendReservations,
    ) -> Result<()> {
        self.send_encoded(
            binding,
            meta,
            |meta| match forward.claim_payload()? {
                Some(buffer) => self.frame_shared(binding, meta, buffer, &forward.payload),
                None => {
                    self.serialize_msg(binding, meta, ruapc_wire::EncodedPayload(&forward.payload))
                }
            },
            state,
            None,
            reservations,
        )
        .await
    }

    async fn send_encoded(
        self: &Arc<Self>,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        encode: impl FnOnce(&mut MsgMeta) -> Result<encode::Encoded>,
        state: &Arc<State>,
        response_deadline: Option<Instant>,
        reservations: &mut SendReservations,
    ) -> Result<()> {
        // Only the transport can promise that its READs have settled. Public
        // raw calls must not fabricate offer/finish requests on a live QP.
        if meta.is_req() && is_payload_method(&meta.method) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA payload RPCs may only be sent by the transport".into(),
            ));
        }
        let request = SendRequest::bind(meta, &state.waiter, self.rpc_id(binding));
        self.check_route(binding)?;
        let request = request?;
        let encoded = encode(meta)?;
        self.check_route(binding)?;
        let deadline = request.deadline().or(response_deadline);
        if encoded.len() > self.max_msg_size {
            request.check()?;
            // Keep the rendezvous state out of every inline send's future.
            return Box::pin(self.send_large(
                meta,
                encoded,
                &request,
                state,
                deadline,
                reservations,
            ))
            .await
            .map_err(|error| self.admission_error(binding, deadline, error));
        }
        self.send_buffer(meta, encoded, &request, deadline).await
    }
}

impl RdmaSocket {
    /// Continue the same inline submission after taking it out of a failed
    /// QP's software queue. Only the metadata changes. Never call the user's
    /// serializer or claim a managed request a second time.
    pub(super) async fn resume_unposted(
        &self,
        meta: &mut MsgMeta,
        payload: &[u8],
        request: &SendRequest<'_>,
    ) -> Result<()> {
        self.check_route(RdmaBinding::Session)?;
        request.refresh(meta)?;
        let encoded = self.serialize_msg(
            RdmaBinding::Session,
            meta,
            ruapc_wire::EncodedPayload(payload),
        )?;
        if encoded.len() > self.max_msg_size {
            return Err(ErrorKind::SerializeFailed.into());
        }
        self.send_buffer(meta, encoded, request, request.deadline())
            .await
    }

    /// On error no bytes have been accepted. After success all subsequent
    /// failures belong to the connection/waiter, never the retryable send path.
    async fn send_buffer(
        &self,
        meta: &mut MsgMeta,
        mut encoded: encode::Encoded,
        request: &SendRequest<'_>,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let binding = encoded.binding;
        {
            let _submission = self.begin_submission(binding)?;
            // Do not consume a send-window credit for an expired request.
            request.check()?;
            let Some(buffer) = self.try_post(encoded.buffer)? else {
                return Ok(());
            };
            encoded.buffer = buffer;
        }
        // Window exhausted: hand the framed message to the poll
        // thread, which flushes (and opportunistically aggregates)
        // pending sends as credits free up.
        let slot =
            reserve_send(&self.pending_sender, deadline, || self.send_closed(binding)).await?;
        if !self.state.is_ok() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        let old_timeout = meta.timeout_ms;
        request.refresh(meta)?;
        if meta.timeout_ms != old_timeout {
            encoded.refresh_timeout(meta)?;
        }
        let _submission = self.begin_submission(binding)?;
        request.check()?;
        self.enqueue(slot, encoded.buffer)
    }

    // Direct and managed traffic must consume exactly the same window
    // credits and use the same selective signaling and failure rules.
    // Hold the submission gate across the last deadline check and post.
    fn try_post(&self, buffer: Buffer) -> Result<Option<Buffer>> {
        match self.state.try_acquire() {
            SendPermit::Granted { window_tail } => {
                // The last credit can post first. Recheck fullness in SQ
                // order so that whichever WR actually closes the window
                // produces a CQE. Imported buffers must also settle on idle.
                let forced = window_tail || buffer.is_imported();
                let posted = self.queue_pair.send_with_signal_if(
                    buffer,
                    ibv_send_flags::IBV_SEND_SIGNALED,
                    || forced || self.progress.signal_first() || self.state.window_full(),
                );
                // The window credit cannot be refunded: a rejected WR never
                // completes or gets acknowledged, so the window would shrink
                // permanently. Fail the connection like the poller's posts do;
                // the request was not accepted and remains retryable.
                let (sequence, tracked) = posted.map_err(|e| {
                    self.set_error();
                    Error::new(ErrorKind::RdmaSendFailed, e.to_string())
                })?;
                if tracked {
                    self.progress.sent(self, sequence);
                }
                return Ok(None);
            }
            SendPermit::Error => return Err(ErrorKind::ConnectionClosed.into()),
            SendPermit::Full => {}
        }
        Ok(Some(buffer))
    }

    fn enqueue(&self, slot: tokio::sync::mpsc::Permit<'_, Buffer>, buffer: Buffer) -> Result<()> {
        if !self.state.is_ok() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        slot.send(buffer);
        // The poll thread may be sleeping; enqueueing a pending send
        // produces no completion event, so wake it explicitly.
        self.wake_poller();
        Ok(())
    }

    /// Each frame already has a completion slot bound to this session.
    /// A full queue is a pre-acceptance miss for the entire buffer.
    #[cfg(target_os = "linux")]
    pub(crate) fn try_submit_frames(
        &self,
        meta: &MsgMeta,
        buffer: Buffer,
        deadline: Instant,
    ) -> Result<bool> {
        let _submission = self.begin_framed_send(meta, buffer.len())?;
        if !Self::timeout_matches(meta, deadline) {
            return Ok(false);
        }
        if let Some(buffer) = self.try_post(buffer)? {
            use tokio::sync::mpsc::error::TrySendError;
            match self.pending_sender.try_reserve() {
                Ok(slot) if Self::timeout_matches(meta, deadline) => self.enqueue(slot, buffer)?,
                Ok(_) => return Ok(false),
                Err(TrySendError::Full(())) => return Ok(false),
                Err(TrySendError::Closed(())) => return Err(ErrorKind::ConnectionClosed.into()),
            }
        }
        Ok(true)
    }

    /// Gather independently claimed frames under a single window credit.
    /// If the window is full, reserve a queue slot for *every* frame before
    /// publishing any of them. The poller can regroup queued frames.
    #[cfg(target_os = "linux")]
    pub(crate) fn try_submit_gather(
        &self,
        meta: &MsgMeta,
        frames: Box<[Buffer]>,
        deadline: Instant,
    ) -> Result<bool> {
        if !(2..=self.queue_pair.gather_limit()).contains(&frames.len()) {
            return Err(ErrorKind::InvalidArgument.into());
        }
        let _submission = self.begin_framed_send(meta, frames.iter().map(Buffer::len).sum())?;
        if !Self::timeout_matches(meta, deadline) {
            return Ok(false);
        }
        match self.state.try_acquire() {
            SendPermit::Error => return Err(ErrorKind::ConnectionClosed.into()),
            SendPermit::Granted { .. } => {
                // Always signaled. The QP holds every imported buffer until
                // completion, even if the application cancels the entire group.
                let sequence = self.queue_pair.send_gather(frames, None).map_err(|e| {
                    self.set_error();
                    Error::new(ErrorKind::RdmaSendFailed, e.to_string())
                })?;
                self.progress.sent(self, sequence);
            }
            SendPermit::Full => {
                use tokio::sync::mpsc::error::TrySendError;
                let slots = match self.pending_sender.try_reserve_many(frames.len()) {
                    Ok(slots) => slots,
                    Err(TrySendError::Full(())) => return Ok(false),
                    Err(TrySendError::Closed(())) => return Err(ErrorKind::ConnectionClosed.into()),
                };
                if !self.state.is_ok() {
                    return Err(ErrorKind::ConnectionClosed.into());
                }
                if !Self::timeout_matches(meta, deadline) {
                    return Ok(false);
                }
                // From the first publication on, acceptance is final for
                // the whole group. No fallible step may restart a suffix.
                for (slot, frame) in slots.zip(frames.into_vec()) {
                    slot.send(frame);
                }
                self.wake_poller();
            }
        }
        Ok(true)
    }

    #[cfg(target_os = "linux")]
    fn begin_framed_send(
        &self,
        meta: &MsgMeta,
        len: usize,
    ) -> Result<Option<RwLockReadGuard<'_, ()>>> {
        let binding = RdmaBinding::Session;
        if is_payload_method(&meta.method)
            || Self::application_binding(&meta.method) != binding
            || len > self.max_msg_size
        {
            return Err(ErrorKind::InvalidArgument.into());
        }
        self.begin_submission(binding)
    }

    // All frames share one budget. Re-encode with the remaining time if
    // the original metadata became stale before transport acceptance.
    #[cfg(target_os = "linux")]
    fn timeout_matches(meta: &MsgMeta, deadline: Instant) -> bool {
        crate::client::wire_timeout_ms(deadline.saturating_duration_since(Instant::now()))
            == meta.timeout_ms
            && meta.timeout_ms != 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Semaphore;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn pending_send_demotes_only_the_qp() {
        let connection = crate::rdma::test_utils::RdmaConnection::establish().await;
        let path = &connection.socket;
        let held = path.pending_sender.try_reserve().unwrap();
        assert_eq!(path.managed_qp_rank(false).0, 1);
        assert_eq!(path.managed_qp_rank(true).0, 1);
        assert!(!path.port_backlogged(false));
        assert!(!path.device_read_pressure());
        drop(held);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn queue_reservation_wakes_on_connection_close_without_closing_shared_nic() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 1);
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        sender.try_send(1).unwrap();
        let acquiring = reserve_send(&sender, None, || credits.closed());
        tokio::pin!(acquiring);
        assert!(futures_util::poll!(&mut acquiring).is_pending());

        credits.close();
        assert_eq!(
            acquiring.await.unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(receiver.try_recv().unwrap(), 1);
        assert!(receiver.try_recv().is_err());
        assert!(!device.is_closed());
        assert_eq!(device.available_permits(), 2);
    }

    #[tokio::test]
    async fn queue_reservation_observes_connection_closed_before_first_poll() {
        let credits = ReadCredits::new(Arc::new(Semaphore::new(2)), 1);
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        sender.try_send(1).unwrap();
        let acquiring = reserve_send(&sender, None, || credits.closed());
        credits.close();

        assert_eq!(
            acquiring.await.unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(receiver.try_recv().unwrap(), 1);
        assert!(receiver.try_recv().is_err());
    }
}
