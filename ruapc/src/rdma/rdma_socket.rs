//! Physical RDMA connection, path ranking and RPC bindings.

mod encode;
mod large;
mod lifecycle;
mod read;
mod send;

use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicBool, AtomicU8, AtomicU64},
};
use std::time::{Duration, Instant};

use ruapc_wire::RdmaBinding;
use tokio::sync::{Notify, mpsc::Sender, oneshot};

use super::{
    RdmaBandwidthLimiter, RdmaConnDirection, RdmaPathInfo, RdmaSession, RdmaState, StripePhase,
};
use crate::{
    Buffer, BufferPool, Context, Error, State,
    core::{ContextEndpoint, RdmaIngress},
    error::{ErrorKind, Result},
    msg::MsgMeta,
    rdma::poller::{PollerWaker, ReservedQueuePair},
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
}

#[cfg(test)]
mod tests {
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
}
