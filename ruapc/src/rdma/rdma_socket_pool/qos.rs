//! The peer map serializes admission and eviction for one address group.
//! RPCs use their selected QoS session independently of the other groups.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use super::{PeerState, RdmaSocketPool, peer::LastUsed};
use crate::{Endpoint, ErrorKind, RdmaQos, Result, State};

/// The pool owns the only permanent reference to the clock. Additional
/// references belong to live calls, including individual members of a SEND.
pub(in crate::rdma) struct Activity {
    retired: Mutex<bool>,
    pub(super) last_used: Arc<LastUsed>,
}

impl Activity {
    pub(super) fn new() -> Self {
        Self {
            retired: Mutex::new(false),
            last_used: Arc::new(LastUsed::new()),
        }
    }

    /// The caller holds a peer map guard or the reverse-call gate.
    pub(super) fn indexed_use(&self) -> SessionUse {
        SessionUse(Some(self.last_used.clone()))
    }

    /// A callback can arrive on a previously selected path. Only this
    /// entry point needs to synchronize separately with retirement.
    pub(in crate::rdma) fn try_use(&self) -> Option<SessionUse> {
        let retired = self.retired.lock().unwrap();
        (!*retired).then(|| self.indexed_use())
    }

    pub(super) fn retired(&self) -> bool {
        *self.retired.lock().unwrap()
    }

    pub(super) fn idle(&self) -> bool {
        Arc::strong_count(&self.last_used) == 1
    }

    /// The map writer excludes fresh lookups. With the callback gate held
    /// too, the count cannot increase from one. Cloning a batch member
    /// already requires a live use. Recheck the time after the last release.
    fn retire(&self, now: Instant, ttl: Duration) -> bool {
        let Ok(mut retired) = self.retired.try_lock() else {
            return false;
        };
        if *retired || !self.idle() {
            return false;
        }
        // Pair the count observation with the last guard's Arc release.
        std::sync::atomic::fence(Ordering::Acquire);
        if self
            .last_used
            .get()
            .is_some_and(|time| now.saturating_duration_since(time) < ttl)
        {
            return false;
        }
        *retired = true;
        true
    }
}

/// Travels from admission to waiter completion, including managed handoff.
/// Owns no socket, registered memory or reference to application buffers.
#[derive(Clone, Default)]
pub(crate) struct SessionUse(Option<Arc<LastUsed>>);

impl SessionUse {
    /// Reuse the response deadline check's clock sample. A cancellation or
    /// early error without a response still records its own time on drop.
    pub(crate) fn finish_at(&mut self, now: Instant) {
        if let Some(clock) = self.0.take() {
            clock.set(now);
        }
    }
}

impl Drop for SessionUse {
    fn drop(&mut self) {
        if let Some(clock) = &self.0 {
            clock.set(Instant::now());
        }
    }
}

/// Shared logical slots include in-progress openings and recovery. Replacing
/// a path reuses its slot. CQ and memory admission charge physical QPs separately.
pub(super) struct Slots {
    free: Arc<Mutex<usize>>,
    assigned: AtomicUsize,
}

impl Slots {
    fn reserve(free: &Arc<Mutex<usize>>) -> Option<Self> {
        let mut remaining = free.lock().unwrap();
        *remaining = remaining.checked_sub(1)?;
        Some(Self {
            free: free.clone(),
            assigned: AtomicUsize::new(1),
        })
    }

    /// The controller holds the pass lock. The full target covers pending
    /// handshakes and retries. A smaller topology can return unused slots
    /// while paths still active on the old topology keep theirs.
    pub(super) fn target(&self, desired: usize, active: usize) -> usize {
        let mut free = self.free.lock().unwrap();
        let available = self.assigned.load(Ordering::Relaxed) + *free;
        let reserved = desired.max(active).min(available);
        *free = available - reserved;
        self.assigned.store(reserved, Ordering::Relaxed);
        desired.min(reserved)
    }

    fn release(&self, transfer: bool) {
        let slots = self.assigned.swap(0, Ordering::Relaxed);
        *self.free.lock().unwrap() += slots - usize::from(transfer);
    }

    #[cfg(test)]
    pub(super) fn isolated() -> Self {
        Self::reserve(&Arc::new(Mutex::new(u32::MAX as usize))).unwrap()
    }
}

pub(super) struct PeerGroup {
    // Sorted by (service_level, traffic_class) for lookup on every call.
    pub(super) live: Vec<Arc<PeerState>>,
    advertisement: super::connect::AdvertisementCache,
    // Retired sessions stay visible to reports until their paths close.
    pub(super) draining: Vec<Arc<PeerState>>,
    free: Arc<Mutex<usize>>,
}

impl PeerGroup {
    fn new(max: u32) -> Self {
        Self {
            live: Vec::new(),
            advertisement: Default::default(),
            draining: Vec::new(),
            free: Arc::new(Mutex::new(max as usize)),
        }
    }

    fn search(&self, qos: RdmaQos) -> std::result::Result<usize, usize> {
        if self.live.first().is_some_and(|peer| peer.qos == qos) {
            return Ok(0);
        }
        let key = |q: RdmaQos| (q.service_level, q.traffic_class);
        self.live
            .binary_search_by_key(&key(qos), |peer| key(peer.qos))
    }

    pub(super) fn find(&self, qos: RdmaQos) -> Option<&Arc<PeerState>> {
        self.search(qos).ok().map(|i| &self.live[i])
    }

    fn prune(&mut self) {
        self.draining
            .retain(|peer| peer.current_session().is_some_and(|s| s.has_placement()));
    }

    /// Called under the endpoint's map write guard. Never await a controller
    /// pass or notify a socket while holding the map guard.
    fn retire(
        &mut self,
        index: usize,
        now: Instant,
        ttl: Duration,
        transfer: bool,
    ) -> Option<Arc<PeerState>> {
        let peer = self.live[index].clone();
        let pass = peer.controller.pass.try_lock().ok()?;
        if !peer.activity.retire(now, ttl) {
            return None;
        }
        peer.slots.release(transfer);
        self.live.remove(index);
        if peer.current_session().is_some_and(|s| s.has_placement()) {
            self.draining.push(peer.clone());
        }
        drop(pass);
        Some(peer)
    }

    fn admit(
        &mut self,
        endpoint: &Endpoint,
        qos: RdmaQos,
    ) -> Result<(Arc<PeerState>, Option<Arc<PeerState>>)> {
        let mut index = match self.search(qos) {
            Ok(i) => return Ok((self.live[i].clone(), None)),
            Err(i) => i,
        };
        let (slots, victim) = if let Some(slots) = Slots::reserve(&self.free) {
            (slots, None)
        } else {
            let mut idle: Vec<_> = self
                .live
                .iter()
                .enumerate()
                .filter(|(_, peer)| peer.activity.idle())
                .map(|(i, peer)| (peer.activity.last_used.get(), i))
                .collect();
            idle.sort_unstable();
            let (removed, victim) = idle
                .into_iter()
                .find_map(|(_, i)| {
                    self.retire(i, Instant::now(), Duration::ZERO, true)
                        .map(|peer| (i, peer))
                })
                .ok_or(ErrorKind::Overloaded)?;
            index -= usize::from(removed < index);
            // Transfer one slot directly so a concurrent fill cannot steal it.
            (
                Slots {
                    free: self.free.clone(),
                    assigned: AtomicUsize::new(1),
                },
                Some(victim),
            )
        };
        let peer = Arc::new(PeerState::for_qos(
            endpoint.clone(),
            qos,
            slots,
            self.advertisement.clone(),
        ));
        self.live.insert(index, peer.clone());
        Ok((peer, victim))
    }
}

impl RdmaSocketPool {
    pub(super) fn peer_snapshot(&self) -> Vec<Arc<PeerState>> {
        self.peers
            .iter()
            .flat_map(|group| group.live.clone())
            .collect()
    }

    pub(super) fn acquire_peer(
        &self,
        endpoint: &Endpoint,
        qos: RdmaQos,
        state: &Arc<State>,
    ) -> Result<(Arc<PeerState>, SessionUse)> {
        qos.validate()?;
        self.ensure_maintenance_task(state);
        let config = &self.config.peers;
        let mut group = self
            .peers
            .entry(endpoint.clone())
            .or_insert_with(|| PeerGroup::new(config.preconnect_max_per_peer));
        let (peer, victim) = group.admit(endpoint, qos)?;
        let activity = peer.activity.indexed_use();
        drop(group);
        if let Some(victim) = victim {
            self.drain_idle(&victim, state);
        }
        Ok((peer, activity))
    }

    fn drain_idle(&self, peer: &Arc<PeerState>, state: &Arc<State>) {
        // Snapshot before withdrawing any paths. Normal placement only
        // projects a single simultaneous replacement drain.
        for stripe in peer.active_snapshot() {
            if stripe.socket.mark_draining() {
                self.drain_then_close(peer, state, stripe.socket);
            }
        }
    }

    /// The last path's detach can be the final event for this endpoint.
    /// Neither maintenance nor another admission is guaranteed to run.
    pub(super) fn forget_drained(&self, peer: &Arc<PeerState>) {
        if peer.current_session().is_some_and(|s| s.has_placement()) {
            return;
        }
        self.peers.remove_if_mut(&peer.endpoint, |_, group| {
            group.draining.retain(|p| !Arc::ptr_eq(p, peer));
            group.live.is_empty() && group.draining.is_empty()
        });
    }

    pub(super) fn reap_idle(&self, state: &Arc<State>, now: Instant) {
        let ttl = Duration::from_millis(self.config.peers.qos_idle_timeout_ms);
        let mut victims = Vec::new();
        self.peers.retain(|_, group| {
            group.prune();
            for index in (0..group.live.len()).rev() {
                let peer = &group.live[index];
                if !peer.activity.idle() {
                    continue;
                }
                let idle = peer
                    .activity
                    .last_used
                    .get()
                    .map(|t| now.saturating_duration_since(t));
                let min_idle = if !ttl.is_zero() && idle.is_some_and(|age| age >= ttl) {
                    ttl
                } else if idle.is_none_or(|age| age >= Self::DESIRED_PEER_IDLE_TTL)
                    && !peer.is_desired(now, Self::DESIRED_PEER_IDLE_TTL)
                {
                    Self::DESIRED_PEER_IDLE_TTL
                } else {
                    continue;
                };
                if let Some(victim) = group.retire(index, now, min_idle, false) {
                    victims.push(victim);
                }
            }
            !group.live.is_empty() || !group.draining.is_empty()
        });
        for peer in victims {
            self.drain_idle(&peer, state);
        }
    }

    #[cfg(test)]
    pub(super) fn peer(&self, endpoint: &Endpoint) -> Arc<PeerState> {
        let config = &self.config.peers;
        self.peers
            .entry(endpoint.clone())
            .or_insert_with(|| PeerGroup::new(config.preconnect_max_per_peer))
            .admit(endpoint, RdmaQos::default())
            .unwrap()
            .0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Client, Context, Error, RawCall, Router, Server, Transport,
        rdma::test_utils::small_rdma_config,
    };

    fn pair(traffic_class: u8) -> RdmaQos {
        RdmaQos {
            service_level: 1,
            traffic_class,
        }
    }

    #[test]
    fn completing_a_failed_call_returns_its_session_before_notifying_the_caller() {
        let activity = Activity::new();
        let mut guard = activity.indexed_use();
        let binding = crate::task::waiter::Binding::new(Instant::now());
        let failed: Result<()> = Err(ErrorKind::ConnectionClosed.into());
        let error = binding.finish_response(failed, &mut guard).unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(activity.idle());
        assert!(activity.last_used.get().is_some());
    }

    #[test]
    fn retirement_waits_for_the_last_batch_member_and_reverse_call() {
        let activity = Activity::new();
        let first = activity.indexed_use();
        let last = first.clone();
        let callback = activity.try_use().unwrap();
        let before = Instant::now();
        drop(first);
        assert!(!activity.retire(before, Duration::ZERO));
        drop(callback);
        assert!(!activity.retire(before, Duration::ZERO));
        drop(last);
        // A sweep that started before the final completion must recheck
        // the clock even when it now sees an idle session.
        let ttl = Duration::from_secs(5);
        assert!(!activity.retire(before, ttl));
        assert!(activity.retire(Instant::now() + ttl, ttl));
        assert!(activity.try_use().is_none());
    }

    #[test]
    fn admission_transfers_only_idle_slots_at_the_shared_connection_limit() {
        let endpoint = "tcp+rdma://127.0.0.1:8000".parse().unwrap();
        for (slots, next) in [(4, pair(0)), (3, pair(24))] {
            let mut group = PeerGroup::new(slots);
            let (a, _) = group.admit(&endpoint, pair(8)).unwrap();
            let (b, _) = group.admit(&endpoint, pair(16)).unwrap();
            assert!(Arc::ptr_eq(&a.advertisement, &b.advertisement));
            assert_eq!(a.slots.target(2, 0), 2);
            assert_eq!(b.slots.target(2, 0), slots as usize - 2);
            let a_guard = a.activity.try_use().unwrap();
            let b_guard = b.activity.try_use().unwrap();
            assert!(
                matches!(group.admit(&endpoint, next), Err(e) if e.kind == ErrorKind::Overloaded)
            );
            drop((a_guard, b_guard));
            a.touch(Instant::now() - Duration::from_secs(5));
            let (c, victim) = group.admit(&endpoint, next).unwrap();
            assert!(Arc::ptr_eq(&a, &victim.unwrap()));
            assert!(a.activity.try_use().is_none());
            assert_eq!(c.slots.target(4, 0), 2);
            assert!(Arc::ptr_eq(&b, group.find(pair(16)).unwrap()));
            assert!(Arc::ptr_eq(&c, group.find(next).unwrap()));
        }
    }

    #[tokio::test]
    async fn concurrent_qos_sessions_use_all_slots_and_can_expire_together() {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.preconnect_max_per_peer = 12;
        rdma.maintenance.drain_timeout_ms = 100;
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let acquire = |tc| {
            let options = crate::sockets::AcquireOptions {
                rdma_qos: Some(pair(tc)),
                deadline: Some(Instant::now() + Duration::from_secs(10)),
                ..Default::default()
            };
            state
                .socket_pool
                .acquire_with_options(&endpoint, options, state)
        };
        let calls = futures_util::future::try_join_all((0..12).rev().map(acquire))
            .await
            .unwrap();
        assert!(matches!(acquire(12).await, Err(e) if e.kind == ErrorKind::Overloaded));
        let group = pool.peers.get(&endpoint).unwrap();
        for tc in 0..12 {
            assert_eq!(group.find(pair(tc)).unwrap().healthy_count(), 1);
        }
        drop(group);
        drop(calls);
        for peer in pool.peer_snapshot() {
            drop(peer.controller.pass.lock().await);
        }
        let ttl = Duration::from_millis(pool.config.peers.qos_idle_timeout_ms);
        pool.reap_idle(state, Instant::now() + ttl);
        assert!(pool.peer_snapshot().is_empty());
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn last_detach_forgets_the_drained_generation_without_a_sweep() {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.preconnect_max_per_peer = 1;
        rdma.peers.qos_idle_timeout_ms = 0;
        rdma.maintenance.interval_ms = 0;
        rdma.maintenance.drain_timeout_ms = 100;
        rdma.probe.interval_ms = 0;
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let selected = state
            .socket_pool
            .acquire_with_options(&endpoint, crate::sockets::AcquireOptions::default(), state)
            .await
            .unwrap();
        let old = pool.existing_peer(&endpoint).unwrap();
        drop(old.controller.pass.lock().await);
        drop(selected);

        // Switch back before the original QP finishes draining. Its last
        // detach must leave the replacement for the very same pair alone.
        drop(pool.acquire_peer(&endpoint, pair(16), state).unwrap());
        let (replacement, _guard) = pool
            .acquire_peer(&endpoint, RdmaQos::default(), state)
            .unwrap();
        assert!(!Arc::ptr_eq(&replacement, &old));
        assert_eq!(pool.peers.get(&endpoint).unwrap().draining.len(), 1);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !pool.peers.get(&endpoint).unwrap().draining.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(old.all_sockets().is_empty());
        assert!(Arc::ptr_eq(
            &pool.existing_peer(&endpoint).unwrap(),
            &replacement
        ));
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn expiry_drains_all_paths_with_probes_on_and_maintenance_off() {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.connections_per_peer = 2;
        rdma.peers.qos_idle_timeout_ms = 80;
        rdma.maintenance.interval_ms = 0;
        rdma.maintenance.drain_timeout_ms = 50;
        rdma.probe.interval_ms = 10;
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let selected = state
            .socket_pool
            .acquire_with_options(&endpoint, crate::sockets::AcquireOptions::default(), state)
            .await
            .unwrap();
        let peer = pool.existing_peer(&endpoint).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while peer.healthy_count() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(selected);
            while !pool.peers.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(peer.activity.retired());
        assert!(peer.all_sockets().is_empty());
        assert!(!peer.needs_connections());
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn idle_retirement_spares_busy_calls_and_fences_old_sessions() {
        let mut config = small_rdma_config();
        config.default_rdma_qos = pair(16);
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.preconnect_max_per_peer = 2;
        rdma.maintenance.drain_timeout_ms = 100;
        let mut router = Router::default();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        router.add_method::<(), Result<()>>(
            "Test/hold".to_owned(),
            Box::new(move |ctx, _| {
                tx.send(ctx).unwrap();
                Ok(())
            }),
        );
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config)
            .unwrap()
            .with_endpoint(endpoint.clone());
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let call = |qos| {
            let ctx = ctx.clone();
            tokio::spawn(async move {
                Client {
                    rdma_qos: qos,
                    timeout: Duration::from_secs(10),
                    ..Default::default()
                }
                .ruapc_raw_call::<_, (), Error>(&ctx, &(), None, "Test/hold")
                .await
            })
        };
        let next = async |rx: &mut tokio::sync::mpsc::UnboundedReceiver<Context>| {
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap()
        };
        let busy = call(None);
        let mut held = next(&mut rx).await;
        assert_eq!(held.rdma_session().unwrap().qos, pair(16));
        let plain = RdmaQos::default();
        let short = call(Some(plain));
        let mut first = next(&mut rx).await;
        let session = first.rdma_session().unwrap().clone();
        assert_eq!(session.qos, plain);
        first.send_rsp::<(), Error>(Ok(())).await;
        short.await.unwrap().unwrap();
        let idle = pool.existing_peer(&endpoint).unwrap();
        drop(idle.controller.pass.lock().await);
        let expires_at = idle.activity.last_used.get().unwrap() + Duration::from_secs(60 * 60);
        pool.reap_idle(state, expires_at - Duration::from_millis(1));
        assert!(!idle.activity.retired());
        assert_eq!(pool.peer_snapshot().len(), 2);
        pool.reap_idle(state, expires_at);
        assert!(idle.activity.retired());
        assert!(!idle.needs_connections());
        assert_eq!(pool.peer_snapshot().len(), 1);
        let replacement = call(Some(plain));
        let mut second = next(&mut rx).await;
        let second_id = second.rdma_session().unwrap().conn_id;
        assert_ne!(second_id, session.conn_id);
        second.send_rsp::<(), Error>(Ok(())).await;
        replacement.await.unwrap().unwrap();

        // Losing the entire replacement must not borrow the healthy pair.
        let peer = pool.existing_peer(&endpoint).unwrap();
        peer.active_snapshot()[0].socket.set_error();
        let recovered = call(Some(plain));
        let mut third = next(&mut rx).await;
        assert_ne!(third.rdma_session().unwrap().conn_id, second_id);
        assert_eq!(third.rdma_session().unwrap().qos, plain);
        third.send_rsp::<(), Error>(Ok(())).await;
        recovered.await.unwrap().unwrap();
        held.send_rsp::<(), Error>(Ok(())).await;
        busy.await.unwrap().unwrap();
        assert_eq!(pool.peer_snapshot().len(), 2);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }
}
