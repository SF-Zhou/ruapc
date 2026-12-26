//! State shared by one complete bootstrap address group: stripes and metadata.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use arc_swap::ArcSwap;
use foldhash::fast::RandomState;
use ruapc_rdma_policy::coverage::next_connection_action;

use crate::{Context, Endpoint, Socket, State, rdma::RdmaSession};

use super::connect::CachedPeerAdvertisement;
use super::controller::PeerController;
use super::reconcile::RetryBackoff;
use super::{PathKey, RdmaSocket, RdmaSocketPool, Stripe};
use crate::rdma::{RdmaPeerPoolConfig, session::best_route};

#[derive(Default, PartialEq, Eq)]
enum FillState {
    #[default]
    Idle,
    /// An incomplete fill alone does not prevent idle eviction.
    Filling,
    /// Losing an active path keeps the peer desired until its targets recover.
    Recovering,
}

/// Connection stripes of one peer, guarded by a *synchronous* mutex that
/// only writers and bookkeeping take: critical sections must stay short and
/// must never await. Requests read the lock-free [`PeerState::active_view`]
/// snapshot, which [`StripesGuard`] republishes after every mutable access.
/// The endpoint controller publishes membership changes. Failure detection
/// closes the physical socket immediately and wakes the controller to prune it.
#[derive(Default)]
pub(super) struct PeerStripes {
    pub(super) active: Vec<Stripe>,
    /// A planned replacement waits for the previous drain to finish.
    pub(super) draining: Option<Stripe>,
    fill: FillState,
}

impl PeerStripes {
    /// A fill is in progress or awaiting retry.
    pub(super) fn fill_pending(&self) -> bool {
        self.fill != FillState::Idle
    }

    pub(super) fn recovery_requested(&self) -> bool {
        self.fill == FillState::Recovering
    }

    fn request_fill(&mut self) {
        if self.fill == FillState::Idle {
            self.fill = FillState::Filling;
        }
    }
}

/// Exclusive access to a peer's stripes. Mutable access republishes the
/// request-path snapshot before the mutex is released, so a published
/// snapshot never lags a completed mutation.
pub(super) struct StripesGuard<'a> {
    view: &'a ArcSwap<Vec<Stripe>>,
    inner: MutexGuard<'a, PeerStripes>,
    dirty: bool,
}

impl std::ops::Deref for StripesGuard<'_> {
    type Target = PeerStripes;
    fn deref(&self) -> &PeerStripes {
        &self.inner
    }
}

impl std::ops::DerefMut for StripesGuard<'_> {
    fn deref_mut(&mut self) -> &mut PeerStripes {
        self.dirty = true;
        &mut self.inner
    }
}

impl Drop for StripesGuard<'_> {
    fn drop(&mut self) {
        if self.dirty {
            self.view.store(Arc::new(self.inner.active.clone()));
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
    stripes: Mutex<PeerStripes>,
    /// Lock-free copy of `stripes.active` for the request path.
    active_view: ArcSwap<Vec<Stripe>>,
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
            stripes: Mutex::new(PeerStripes::default()),
            active_view: ArcSwap::from_pointee(Vec::new()),
            next_stripe: AtomicUsize::new(0),
            meta: Mutex::new(PeerMeta::default()),
            last_used: LastUsed::new(),
            controller: OnceLock::new(),
            retry_wakeup: Arc::default(),
            published: Default::default(),
        }
    }

    pub(super) fn lock_stripes(&self) -> StripesGuard<'_> {
        StripesGuard {
            view: &self.active_view,
            inner: self.stripes.lock().unwrap(),
            dirty: false,
        }
    }

    /// Lock-free snapshot of the selectable stripes.
    pub(super) fn active_view(&self) -> arc_swap::Guard<Arc<Vec<Stripe>>> {
        self.active_view.load()
    }

    /// Draining paths still belong to this generation until they close.
    pub(super) fn live_session(&self) -> Option<Arc<RdmaSession>> {
        let stripes = self.lock_stripes();
        stripes
            .active
            .iter()
            .chain(&stripes.draining)
            .find(|stripe| stripe.socket.state.is_ok())
            .map(|stripe| stripe.socket.session.clone())
    }

    /// Read lock-free snapshots. A racing closure is checked again during send.
    pub(super) fn pick_stripe(
        &self,
        stripes: &[Stripe],
        avoided_remote_nics: &HashSet<String>,
    ) -> Option<Socket> {
        self.pick_stripe_for_read(stripes, avoided_remote_nics, 0)
    }

    pub(super) fn pick_stripe_for_read(
        &self,
        stripes: &[Stripe],
        avoided_remote_nics: &HashSet<String>,
        read_charge: u64,
    ) -> Option<Socket> {
        let allowed =
            |socket: &RdmaSocket| !avoided_remote_nics.contains(&socket.path.remote.device);
        let usable =
            |socket: &RdmaSocket| socket.state.is_ok() && socket.is_active() && allowed(socket);
        let selected = match stripes {
            [] => return None,
            [stripe] => usable(&stripe.socket).then_some(&stripe.socket),
            _ => {
                let start = self.next_stripe.fetch_add(1, Ordering::Relaxed) % stripes.len();
                let (head, tail) = stripes.split_at(start);
                let paths = tail
                    .iter()
                    .chain(head)
                    .map(|stripe| &stripe.socket)
                    .filter(|socket| usable(socket));
                best_route(paths, |socket, now| socket.route_rank(now, read_charge))
            }
        };
        // Activation makes a new member usable and wakes stalled senders
        // before the writer publishes active_view. Recheck the same session
        // if this snapshot would send them back to a stalled or retired QP.
        if let Some(socket) = selected
            && !socket.state.is_stalled()
        {
            return Some(socket.into());
        }
        let session = &stripes[0].socket.session;
        let path = session.select_where(read_charge, allowed)?;
        // A failed SEND demotes a NIC for this retry. If that leaves only
        // a stalled QP, admission would reject it while a healthy sibling
        // exists. Use that sibling before spending another attempt.
        if !avoided_remote_nics.is_empty()
            && path.state.is_stalled()
            && let Some(healthy) = session.select_where(read_charge, |s| !s.state.is_suspect())
        {
            return Some(healthy.into());
        }
        Some(path.into())
    }

    pub(super) fn touch(&self, now: Instant) {
        self.last_used.set(now);
    }

    pub(super) fn contains_active(&self, socket: &Arc<RdmaSocket>) -> bool {
        self.lock_stripes()
            .active
            .iter()
            .any(|stripe| Arc::ptr_eq(&stripe.socket, socket))
    }

    /// Compare and close under the same lock used for replacement. Probes
    /// cannot retire a path that has moved to draining. The controller will
    /// remove the failed member and recompute placement when it wakes.
    pub(super) fn close_if_active(&self, socket: &Arc<RdmaSocket>) -> bool {
        let stripes = self.lock_stripes();
        if !stripes
            .active
            .iter()
            .any(|stripe| Arc::ptr_eq(&stripe.socket, socket))
        {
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

    /// Only activated paths enter rotation. Losing one requires recovery,
    /// while closing a draining path completes a planned retirement.
    pub(super) fn prune_dead(&self) {
        let mut stripes = self.lock_stripes();
        let before = stripes.active.len();
        stripes.active.retain(|stripe| stripe.socket.state.is_ok());
        if stripes.active.len() != before {
            stripes.fill = FillState::Recovering;
        }
        stripes
            .draining
            .take_if(|stripe| !stripe.socket.state.is_ok());
    }

    pub(super) fn healthy_count(&self) -> usize {
        self.lock_stripes()
            .active
            .iter()
            .filter(|stripe| stripe.socket.state.is_ok())
            .count()
    }

    /// At the active cap, coverage can only improve through a replacement.
    /// One draining QP per peer bounds retained resources if its ACK is lost.
    pub(super) fn drain_blocks_replacement(&self, cap: usize) -> bool {
        let stripes = self.lock_stripes();
        stripes.draining.is_some()
            && stripes
                .active
                .iter()
                .filter(|s| s.socket.state.is_ok())
                .count()
                >= cap
    }

    pub(super) fn needs_connections(&self) -> bool {
        self.lock_stripes().fill_pending()
    }

    pub(super) fn is_desired(&self, now: Instant, idle_ttl: Duration) -> bool {
        let stripes = self.lock_stripes();
        !stripes.active.is_empty()
            || stripes.draining.is_some()
            || stripes.recovery_requested()
            || self
                .last_used
                .get()
                .is_some_and(|last_used| now.saturating_duration_since(last_used) < idle_ttl)
    }

    /// Clear recovery only when the published paths meet all placement targets.
    pub(super) fn finish_recovery(&self, remote_names: &[String], config: &RdmaPeerPoolConfig) {
        let mut stripes = self.lock_stripes();
        let healthy_remotes: Vec<String> = stripes
            .active
            .iter()
            .filter(|stripe| stripe.socket.state.is_ok())
            .map(|stripe| stripe.socket.path.remote.device.clone())
            .collect();
        let pending = next_connection_action(
            remote_names,
            &healthy_remotes,
            &HashSet::new(),
            config.connections_per_remote_nic as usize,
            config.connections_per_peer as usize,
            config.preconnect_max_per_peer as usize,
        )
        .is_some();
        if pending {
            stripes.request_fill();
        } else {
            stripes.fill = FillState::Idle;
        }
    }

    pub(super) fn request_fill(&self) {
        self.lock_stripes().request_fill();
    }

    /// Control RPCs use the same complete address group over the bootstrap
    /// transport selected when this peer was created. Entry-point failure can
    /// select another listener without changing this peer's QPs.
    pub(super) fn bootstrap_context(&self, state: &Arc<State>) -> Context {
        Context::create_with_state_and_endpoint(state, self.bootstrap_endpoint.clone())
    }

    pub(super) fn active_snapshot(&self) -> Vec<Stripe> {
        self.active_view().to_vec()
    }

    pub(super) fn all_sockets(&self) -> Vec<Arc<super::RdmaSocket>> {
        let stripes = self.lock_stripes();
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
        pool.admit_established(peer, verified, slot).unwrap();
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
        peer.prune_dead();
        assert!(!peer.close_if_active(&connection.socket));
        assert!(peer.lock_stripes().recovery_requested());
        assert!(peer.is_desired(Instant::now(), idle_ttl));

        // Neither another fill nor an incomplete pass can downgrade recovery.
        peer.prune_dead();
        peer.request_fill();
        peer.finish_recovery(&[], &pool.config.peers);
        assert!(peer.needs_connections());
        assert!(peer.is_desired(Instant::now(), idle_ttl));

        add_stripe(&peer, state, 0).await;
        assert!(peer.lock_stripes().recovery_requested());
        peer.finish_recovery(&[], &pool.config.peers);
        assert!(!peer.needs_connections());
        assert!(!peer.lock_stripes().recovery_requested());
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
            let mut stripes = peer.lock_stripes();
            let incumbent = stripes.active.pop().unwrap();
            incumbent.socket.mark_draining();
            stripes.draining = Some(incumbent);
            stripes.request_fill();
        }
        assert!(peer.is_desired(Instant::now(), idle_ttl));
        assert!(!peer.lock_stripes().recovery_requested());
        let published = peer.published.notified();
        drop(connect);
        pool.schedule_reconcile(&peer, state);
        tokio::time::timeout(Duration::from_secs(5), published)
            .await
            .expect("a draining peer needs a new selectable path");
        let connect = peer.connect.lock().await;
        assert_eq!(peer.healthy_count(), 1);
        assert!(Arc::ptr_eq(
            &peer.active_view()[0].socket.session,
            &connection.socket.session
        ));
        connection.socket.set_error();
        peer.prune_dead();
        assert!(peer.lock_stripes().draining.is_none());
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
