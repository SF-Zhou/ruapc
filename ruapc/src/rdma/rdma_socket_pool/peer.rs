//! State shared by one complete bootstrap address group: stripes and metadata.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use foldhash::fast::RandomState;
use ruapc_rdma_policy::coverage::next_connection_action;

use crate::{Context, Endpoint, ErrorKind, Socket, State, rdma::RdmaSession};

use super::connect::{CachedPeerAdvertisement, PathFailure, PathResult};
use super::controller::PeerController;
use super::handshake::VerifiedSocket;
use super::reconcile::RetryBackoff;
use super::{PathKey, RdmaSocket, RdmaSocketPool, Stripe};
use crate::rdma::{
    RdmaPeerPoolConfig,
    session::{AdmissionError, Placement},
};

#[derive(Default, Clone, Copy, PartialEq, Eq)]
pub(super) enum FillState {
    #[default]
    Idle,
    /// An incomplete fill alone does not prevent idle eviction.
    Filling,
    /// Losing an active path keeps the peer desired until its targets recover.
    Recovering,
}

#[derive(Default)]
struct Intent {
    fill: FillState,
    /// Connection IDs are process-unique, so losses can coalesce across
    /// controller sleeps without a queue of detached paths.
    observed: Option<u64>,
}

impl Intent {
    fn pending(&self, loss: Option<u64>) -> FillState {
        if loss.is_some() && loss != self.observed {
            FillState::Recovering
        } else {
            self.fill
        }
    }

    fn observe(&mut self, loss: Option<u64>) {
        self.fill = self.pending(loss);
        self.observed = loss;
    }

    fn request_fill(&mut self) {
        if self.fill == FillState::Idle {
            self.fill = FillState::Filling;
        }
    }
}

/// Millisecond-granularity last-use time, written on every request. The
/// atomic avoids a mutex per request, and storing only when the millisecond
/// changes keeps concurrent requesters from bouncing its cache line.
pub(super) struct LastUsed {
    epoch: Instant,
    /// Signed milliseconds from `epoch`; `NEVER` before the first use.
    millis: AtomicI64,
}

impl LastUsed {
    const NEVER: i64 = i64::MIN;

    fn new() -> Self {
        Self {
            epoch: Instant::now(),
            millis: AtomicI64::new(Self::NEVER),
        }
    }

    pub(super) fn set(&self, at: Instant) {
        let millis = match at.checked_duration_since(self.epoch) {
            Some(after) => i64::try_from(after.as_millis()).unwrap_or(i64::MAX),
            // Round away from `epoch` so the recorded time never exceeds `at`.
            None => -i64::try_from(self.epoch.duration_since(at).as_micros().div_ceil(1000))
                .unwrap_or(i64::MAX),
        };
        if self.millis.load(Ordering::Relaxed) != millis {
            self.millis.store(millis, Ordering::Relaxed);
        }
    }

    pub(super) fn get(&self) -> Option<Instant> {
        let millis = self.millis.load(Ordering::Relaxed);
        if millis == Self::NEVER {
            return None;
        }
        let offset = Duration::from_millis(millis.unsigned_abs());
        if millis >= 0 {
            self.epoch.checked_add(offset)
        } else {
            self.epoch.checked_sub(offset)
        }
    }
}

#[derive(Default)]
pub(super) struct PeerMeta {
    pub(super) device_cache: Option<CachedPeerAdvertisement>,
    pub(super) backoff: HashMap<String, RetryBackoff, RandomState>,
    /// Pace background fills under local resource pressure. Foreground
    /// acquisition may retry immediately if capacity has become available.
    pub(super) local_retry: Option<RetryBackoff>,
    pub(super) blacklist: HashMap<PathKey, Instant, RandomState>,
}

pub(crate) struct PeerState {
    pub(super) endpoint: Endpoint,
    /// Bootstrap endpoint over the stream transport selected by `endpoint`.
    pub(super) bootstrap_endpoint: Endpoint,
    pub(super) connect: tokio::sync::Mutex<()>,
    /// Serializes changes of generation with placement and repair decisions.
    intent: Mutex<Intent>,
    /// Requests follow the published generation. Only the session indexes routes.
    session: ArcSwapOption<RdmaSession>,
    /// Equal-load rotation is independent across endpoint groups.
    next_stripe: AtomicUsize,
    pub(super) meta: Mutex<PeerMeta>,
    pub(super) last_used: LastUsed,
    pub(super) controller: OnceLock<PeerController>,
    pub(super) retry_wakeup: Arc<tokio::sync::Notify>,
    /// Wake every acquisition as soon as a member becomes selectable.
    pub(super) published: tokio::sync::Notify,
}

impl PeerState {
    pub(super) fn new(endpoint: Endpoint) -> Self {
        let bootstrap_endpoint = endpoint
            .bootstrap_endpoint()
            .expect("RDMA peer endpoint declares a bootstrap transport");
        Self {
            endpoint,
            bootstrap_endpoint,
            connect: tokio::sync::Mutex::new(()),
            intent: Mutex::default(),
            session: ArcSwapOption::empty(),
            next_stripe: AtomicUsize::new(0),
            meta: Mutex::new(PeerMeta::default()),
            last_used: LastUsed::new(),
            controller: OnceLock::new(),
            retry_wakeup: Arc::default(),
            published: Default::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn lock_intent(&self) -> impl Drop + '_ {
        self.intent.lock().unwrap()
    }

    pub(super) fn placement(&self) -> Placement {
        self.session
            .load()
            .as_ref()
            .map_or_else(Default::default, |s| s.placement())
    }

    /// Read repair intent and membership at the same loss boundary.
    pub(super) fn snapshot(&self) -> (Placement, FillState) {
        let intent = self.intent.lock().unwrap();
        let view = self.placement();
        let fill = intent.pending(view.last_loss);
        (view, fill)
    }

    /// A drain still anchors the current generation, an unpublished candidate does not.
    pub(super) fn live_session(&self) -> Option<Arc<RdmaSession>> {
        self.session.load_full().filter(|s| s.has_placement())
    }

    pub(super) fn admit_established(
        &self,
        verified: VerifiedSocket,
        slot: usize,
    ) -> PathResult<()> {
        let socket = verified.socket();
        let conn_id = socket.conn_id;
        let session = socket.session.clone();
        let mut intent = self.intent.lock().unwrap();
        let current = self.session.load();
        if current
            .as_ref()
            .is_some_and(|s| !Arc::ptr_eq(s, &session) && s.has_placement())
        {
            return Err(PathFailure::Stop(ErrorKind::ConnectionClosed.into()));
        }
        session
            .admit(verified, slot, None)
            .map_err(|reason| match reason {
                AdmissionError::Closed => PathFailure::TryNext(ErrorKind::ConnectionClosed.into()),
                AdmissionError::Superseded => PathFailure::Stop(ErrorKind::ConnectionClosed.into()),
            })?;
        if !current.as_ref().is_some_and(|s| Arc::ptr_eq(s, &session)) {
            // Carry an outstanding loss across a generation change. An old
            // watcher can wake us later, but can never revive its generation.
            intent.observe(current.as_ref().and_then(|s| s.last_loss()));
            self.session.store(Some(session));
        }
        drop(intent);
        self.published.notify_waiters();
        tracing::debug!(peer = %self.endpoint, conn_id, "RDMA stripe verified and published");
        Ok(())
    }

    pub(super) fn replace(
        &self,
        victim: &Arc<RdmaSocket>,
        verified: VerifiedSocket,
    ) -> PathResult<bool> {
        let socket = verified.socket();
        let conn_id = socket.conn_id;
        let intent = self.intent.lock().unwrap();
        let Some(session) = self
            .live_session()
            .filter(|s| Arc::ptr_eq(s, &socket.session))
        else {
            return Ok(false);
        };
        let view = session.placement();
        let Some(old) = view.active.iter().find(|s| Arc::ptr_eq(&s.socket, victim)) else {
            tracing::debug!(peer = %self.endpoint, conn_id, previous_conn_id = victim.conn_id,
                "RDMA replacement discarded; previous stripe is no longer active");
            return Ok(false);
        };
        let slot = if victim.path.remote.device == socket.path.remote.device {
            old.slot
        } else {
            super::slots::Reservations::default().vacant(&view.active, &socket.path.remote.device)
        };
        match session.admit(verified, slot, Some(victim)) {
            Ok(()) => {}
            Err(AdmissionError::Closed) => {
                return Err(PathFailure::Stop(ErrorKind::ConnectionClosed.into()));
            }
            Err(AdmissionError::Superseded) => return Ok(false),
        }
        drop(intent);
        self.published.notify_waiters();
        victim.finish_withdrawal();
        tracing::debug!(peer = %self.endpoint, conn_id, previous_conn_id = victim.conn_id, "RDMA replacement verified and published");
        Ok(true)
    }

    pub(super) fn pick_stripe(&self, avoided_remote_nics: &HashSet<String>) -> Option<Socket> {
        self.pick_stripe_for_read(avoided_remote_nics, 0)
    }

    pub(super) fn pick_stripe_for_read(
        &self,
        avoided_remote_nics: &HashSet<String>,
        read_charge: u64,
    ) -> Option<Socket> {
        let generation = self.session.load();
        let session = generation.as_ref()?;
        let path = if avoided_remote_nics.is_empty() {
            session.select_for_read(read_charge, &self.next_stripe)
        } else {
            session.select_where(read_charge, &self.next_stripe, |s| {
                !avoided_remote_nics.contains(&s.path.remote.device)
            })
        }?;
        // A sibling may have activated during selection. Prefer a healthy
        // path even on a demoted NIC before admission spends another retry.
        if path.state.is_stalled()
            && let Some(healthy) =
                session.select_where(read_charge, &self.next_stripe, |s| !s.state.is_suspect())
        {
            return Some(healthy.into());
        }
        Some(path.into())
    }

    pub(super) fn touch(&self, now: Instant) {
        self.last_used.set(now);
    }

    pub(super) fn contains_active(&self, socket: &Arc<RdmaSocket>) -> bool {
        self.session
            .load()
            .as_ref()
            .is_some_and(|s| Arc::ptr_eq(s, &socket.session) && s.owns_active_slot(socket.conn_id))
    }

    /// Compare and close under the same lock as replacement. The session
    /// records a lost slot before the asynchronous failure watcher runs.
    pub(super) fn close_if_active(&self, socket: &Arc<RdmaSocket>) -> bool {
        let _intent = self.intent.lock().unwrap();
        if !self.contains_active(socket) {
            return false;
        }
        socket.set_error();
        true
    }

    /// Temporarily penalizes a NIC pair towards this peer.
    pub(super) fn blacklist(&self, path: &super::RdmaPathInfo) {
        self.meta.lock().unwrap().blacklist.insert(
            RdmaSocketPool::path_key(path),
            Instant::now() + RdmaSocketPool::PATH_BLACKLIST_TTL,
        );
    }

    fn last_loss(&self) -> Option<u64> {
        self.session.load().as_ref().and_then(|s| s.last_loss())
    }

    pub(super) fn observe_losses(&self) {
        self.intent.lock().unwrap().observe(self.last_loss());
    }

    pub(super) fn lost_path(&self) -> bool {
        let intent = self.intent.lock().unwrap();
        self.last_loss()
            .is_some_and(|id| Some(id) != intent.observed)
    }

    pub(super) fn healthy_count(&self) -> usize {
        self.placement()
            .active
            .iter()
            .filter(|s| s.socket.state.is_ok())
            .count()
    }

    pub(super) fn drain_blocks_replacement(&self, cap: usize) -> bool {
        let view = self.placement();
        view.draining.is_some()
            && view
                .active
                .iter()
                .filter(|s| s.socket.state.is_ok())
                .count()
                >= cap
    }

    pub(super) fn fill_state(&self) -> FillState {
        self.intent.lock().unwrap().pending(self.last_loss())
    }

    pub(super) fn needs_connections(&self) -> bool {
        self.fill_state() != FillState::Idle
    }

    pub(super) fn is_desired(&self, now: Instant, idle_ttl: Duration) -> bool {
        let (view, fill) = self.snapshot();
        !view.active.is_empty()
            || view.draining.is_some()
            || fill == FillState::Recovering
            || self
                .last_used
                .get()
                .is_some_and(|last_used| now.saturating_duration_since(last_used) < idle_ttl)
    }

    pub(super) fn finish_recovery(&self, remote_names: &[String], config: &RdmaPeerPoolConfig) {
        let mut intent = self.intent.lock().unwrap();
        let view = self.placement();
        intent.observe(view.last_loss);
        let healthy_remotes: Vec<String> = view
            .active
            .iter()
            .filter(|stripe| stripe.socket.state.is_ok())
            .map(|stripe| stripe.socket.path.remote.device.clone())
            .collect();
        if next_connection_action(
            remote_names,
            &healthy_remotes,
            &HashSet::new(),
            config.connections_per_remote_nic as usize,
            config.connections_per_peer as usize,
            config.preconnect_max_per_peer as usize,
        )
        .is_some()
        {
            intent.request_fill();
        } else {
            intent.fill = FillState::Idle;
        }
    }

    pub(super) fn request_fill(&self) {
        self.intent.lock().unwrap().request_fill();
    }

    /// Control RPCs use the same complete address group over the bootstrap
    /// transport selected when this peer was created. Entry-point failure can
    /// select another listener without changing this peer's QPs.
    pub(super) fn bootstrap_context(&self, state: &Arc<State>) -> Context {
        Context::create_with_state_and_endpoint(state, self.bootstrap_endpoint.clone())
    }

    pub(super) fn active_snapshot(&self) -> Vec<Stripe> {
        self.placement().active
    }

    pub(super) fn all_sockets(&self) -> Vec<Arc<super::RdmaSocket>> {
        let stripes = self.placement();
        stripes
            .active
            .iter()
            .chain(&stripes.draining)
            .map(|stripe| stripe.socket.clone())
            .collect()
    }
}

impl std::fmt::Debug for PeerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerState")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::super::{handshake::HandshakeBatch, next_attempt_id};
    use super::*;
    use crate::{
        Router, Server, Transport,
        rdma::test_utils::{RdmaConnection, small_rdma_config},
    };

    fn peer() -> Arc<PeerState> {
        Arc::new(PeerState::new(
            Endpoint::rdma(
                Transport::TCP,
                [
                    "127.0.0.1:41001".parse().unwrap(),
                    "127.0.0.1:41002".parse().unwrap(),
                ],
            )
            .unwrap(),
        ))
    }

    async fn add_stripe(peer: &Arc<PeerState>, state: &Arc<State>, slot: usize) -> Arc<RdmaSocket> {
        let pool = state.socket_pool.rdma_pool().unwrap();
        let plan = pool.prepare_connect_plan(peer, state).await.unwrap();
        let batch = HandshakeBatch::new(peer).unwrap();
        let verified = pool
            .connect_addition(peer, state, &batch, &plan.candidates[0], next_attempt_id())
            .await
            .unwrap();
        let socket = verified.socket().clone();
        peer.admit_established(verified, slot).unwrap();
        socket
    }

    #[tokio::test]
    async fn idle_stripes_rotate_and_skip_backlogged_or_draining_paths() {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.connections_per_peer = 2;
        rdma.connection.send_signal_interval = 1;
        let server = Server::create(Router::default(), &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [address]).unwrap();
        let context = Context::create(&config).unwrap();
        let pool = context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let connect = peer.connect.lock().await;
        let a = add_stripe(&peer, &context.state, 0).await;
        let b = add_stripe(&peer, &context.state, 1).await;
        // Activation consumes DATA credits. Both paths must be idle before
        // checking equal-load rotation.
        tokio::time::timeout(Duration::from_secs(5), async {
            while a.state.window_pressure() != 0 || b.state.window_pressure() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("activation sends must settle");
        let avoided = HashSet::new();
        let pick = || {
            pool.try_acquire(&endpoint, &avoided)
                .unwrap()
                .conn_id()
                .unwrap()
        };
        let select = || a.session.select().unwrap().conn_id;
        let assert_selected = |expected| {
            for _ in 0..2 {
                assert_eq!(pick(), expected);
                assert_eq!(select(), expected);
            }
        };

        let slot = a.pending_sender.try_reserve().unwrap();
        assert_selected(b.conn_id);
        drop(slot);

        assert_eq!(a.route_rank(&mut None, 0), b.route_rank(&mut None, 0));
        let pool_order = [pick(), pick()];
        let session_order = [select(), select()];
        for order in [pool_order, session_order] {
            assert!(order == [a.conn_id, b.conn_id] || order == [b.conn_id, a.conn_id]);
        }
        for _ in 0..3 {
            assert_eq!([pick(), pick()], pool_order);
            assert_eq!([select(), select()], session_order);
        }
        assert!(
            pool.try_acquire(&endpoint, &HashSet::from([a.path.remote.device.clone()]))
                .is_none()
        );
        // A reader can still hold the snapshot from before the drain.
        b.mark_draining();
        assert!(b.state.is_ok());
        assert_selected(a.conn_id);
        b.set_error();
        assert_selected(a.conn_id);

        drop((a, b));
        drop(connect);
        drop(peer);
        context.state.socket_pool.stop();
        server.stop();
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(context.state.socket_pool.join(), server.join());
        })
        .await
        .expect("stop both endpoints");
    }

    #[tokio::test]
    async fn idle_peer_stays_in_recovery_until_active_paths_meet_the_target() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let connect = peer.connect.lock().await;

        let idle_ttl = RdmaSocketPool::DESIRED_PEER_IDLE_TTL;
        peer.touch(Instant::now() - idle_ttl - Duration::from_secs(1));
        peer.request_fill();
        connection.socket.set_error();
        peer.observe_losses();
        assert!(!peer.close_if_active(&connection.socket));
        assert!(matches!(peer.fill_state(), FillState::Recovering));
        assert!(peer.is_desired(Instant::now(), idle_ttl));

        // Neither another fill nor an incomplete pass can downgrade recovery.
        peer.observe_losses();
        peer.request_fill();
        peer.finish_recovery(&[], &pool.config.peers);
        assert!(peer.needs_connections());
        assert!(peer.is_desired(Instant::now(), idle_ttl));

        add_stripe(&peer, state, 0).await;
        assert!(matches!(peer.fill_state(), FillState::Recovering));
        peer.finish_recovery(&[], &pool.config.peers);
        assert!(!peer.needs_connections());
        assert!(!matches!(peer.fill_state(), FillState::Recovering));
        drop(connect);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn a_live_draining_member_keeps_an_idle_peer_desired() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let connect = peer.connect.lock().await;
        let idle_ttl = RdmaSocketPool::DESIRED_PEER_IDLE_TTL;
        peer.touch(Instant::now() - idle_ttl - Duration::from_secs(1));
        {
            connection.socket.mark_draining();
            peer.request_fill();
        }
        assert!(peer.is_desired(Instant::now(), idle_ttl));
        assert!(!matches!(peer.fill_state(), FillState::Recovering));
        let published = peer.published.notified();
        drop(connect);
        pool.schedule_reconcile(&peer, state);
        tokio::time::timeout(Duration::from_secs(5), published)
            .await
            .expect("a draining peer needs a new selectable path");
        let connect = peer.connect.lock().await;
        assert_eq!(peer.healthy_count(), 1);
        assert!(Arc::ptr_eq(
            &peer.active_snapshot()[0].socket.session,
            &connection.socket.session
        ));
        connection.socket.set_error();
        peer.observe_losses();
        assert!(peer.placement().draining.is_none());
        assert!(!peer.needs_connections());
        drop(connect);
        connection.shutdown().await;
    }

    #[test]
    fn below_target_pass_retries_without_pinning_an_idle_peer() {
        let peer = peer();
        let now = Instant::now();
        let idle_ttl = Duration::from_secs(60);
        peer.touch(now - idle_ttl);
        assert!(!peer.needs_connections());
        // A reconciliation pass that ends below the total target must leave
        // the fill pending, so probes or maintenance retry it.
        let config = RdmaPeerPoolConfig {
            connections_per_peer: 2,
            connections_per_remote_nic: 0,
            ..Default::default()
        };
        peer.finish_recovery(&[], &config);
        assert!(peer.needs_connections());
        // An unreachable target must not keep an idle peer alive forever.
        assert!(!peer.is_desired(now, idle_ttl));
        peer.request_fill();
        assert!(peer.needs_connections());
        assert!(!peer.is_desired(now, idle_ttl));
    }
}
