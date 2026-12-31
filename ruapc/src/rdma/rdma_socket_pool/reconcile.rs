//! Shared reconciliation for first-use coverage, periodic upkeep and recovery.

use std::{collections::HashSet, sync::Arc, time::Instant};

use futures_util::stream::{FuturesUnordered, StreamExt};
use ruapc_rdma_policy::{
    PathPreference,
    coverage::{ReconcileAction, next_connection_action},
};

use super::connect::{ConnectPlan, PathFailure, PathResult};
use super::controller::NextPass;
use super::handshake::HandshakeBatch;
use super::placement::PathCandidate;
use super::slots::Reservations;
use super::{PeerState, RdmaSocketPool, Stripe};
use crate::{Error, ErrorKind, State};

use super::retry::{RetryBackoff, RetryState};

/// A rejected opening can be retried once. Other prepares in that batch
/// can publish before the controller chooses `OpenBatch` or `Join`.
enum FillPhase {
    Adding,
    WaitingForSiblings,
    Retrying,
    Stopped,
}

/// Reopen a remote at most once per fill while other handshakes are
/// outstanding. A second failed round belongs to the next controller pass.
#[derive(Default)]
struct RemoteRetries {
    // Preserve every eligible local route, including those temporarily
    // suppressed by a remote overload. Clone only when a NIC is deferred.
    original: Option<ConnectPlan>,
    waiting: HashSet<String>,
    exhausted: HashSet<String>,
    resumed: HashSet<String>,
}

impl RemoteRetries {
    fn new(plan: &mut ConnectPlan, blocked: HashSet<String>) -> Self {
        let original = (!blocked.is_empty()).then(|| plan.clone());
        plan.candidates
            .retain(|pair| !blocked.contains(&pair.path.remote.device));
        Self {
            original,
            waiting: blocked,
            ..Self::default()
        }
    }

    fn failed(
        &mut self,
        pool: &RdmaSocketPool,
        timers: &mut RetryState,
        plan: &mut ConnectPlan,
        candidate: &PathCandidate,
        failure: &PathFailure,
    ) {
        // A full local device also constrains a future remote retry.
        // It never penalizes an advertised remote NIC.
        if failure.is_local() {
            if let Some(original) = &mut self.original {
                original.discard_failed(candidate, failure);
            }
            plan.discard_failed(candidate, failure);
            return;
        }

        self.original.get_or_insert_with(|| plan.clone());
        let remote = &candidate.path.remote.device;
        if !plan.discard_failed(candidate, failure) {
            plan.candidates
                .retain(|pair| pair.path.remote.device != *remote);
        }
        // Many attempts on one NIC can report the same failure. Start the
        // timer at the first exhaustion, without extending it for siblings.
        if !pool.eligible_remote_nics(&plan.candidates).contains(remote)
            && self.exhausted.insert(remote.clone())
        {
            timers.remote_failed(remote);
            if !self.resumed.contains(remote) {
                self.waiting.insert(remote.clone());
            }
        }
    }

    fn resume_ready(&mut self, timers: &RetryState, plan: &mut ConnectPlan) -> NextPass {
        if self.waiting.is_empty() {
            return NextPass::Idle;
        }
        let now = Instant::now();
        let mut next = None;
        let original = self
            .original
            .as_mut()
            .expect("waiting NICs have a placement snapshot");
        self.waiting.retain(|remote| {
            if let Some(retry_at) = timers.remote_retry_at(remote, now) {
                next = Some(next.map_or(retry_at, |at: Instant| at.min(retry_at)));
                return true;
            }
            self.exhausted.remove(remote);
            self.resumed.insert(remote.clone());
            plan.candidates.extend(
                original
                    .candidates
                    .extract_if(.., |pair| pair.path.remote.device == *remote),
            );
            false
        });
        next.map_or(NextPass::Idle, NextPass::At)
    }
}

impl PeerState {
    /// Speculative replacement yields to hard failure, including loss of
    /// a different path. Keep polling the same attempt on unrelated wakes.
    /// Dropping it runs the bootstrap rollback guard.
    pub(super) async fn until_path_failure<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        tokio::pin!(work);
        loop {
            let wake = self.controller.retry_wakeup.notified();
            if self.lost_path() {
                self.controller.retry_wakeup.notify_one();
                return None;
            }
            tokio::select! {
                biased;
                () = wake => {}
                result = &mut work => return Some(result),
            }
        }
    }
}

pub(super) struct PlacementPass<'a> {
    pool: &'a RdmaSocketPool,
    peer: &'a Arc<PeerState>,
    state: &'a Arc<State>,
    timers: &'a mut RetryState,
}

impl RdmaSocketPool {
    pub(super) fn placement_pass<'a>(
        &'a self,
        peer: &'a Arc<PeerState>,
        state: &'a Arc<State>,
        timers: &'a mut RetryState,
    ) -> PlacementPass<'a> {
        PlacementPass {
            pool: self,
            peer,
            state,
            timers,
        }
    }

    /// Each successful handshake wakes foreground acquisitions even while
    /// the controller is driving the rest of the pass.
    pub(super) async fn reconcile_step(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
    ) -> NextPass {
        let mut timers = peer.controller.pass.lock().await;
        if peer.activity.retired() {
            return NextPass::Idle;
        }
        peer.observe_losses();
        if peer.needs_connections() && !peer.is_desired(Instant::now(), Self::DESIRED_PEER_IDLE_TTL)
        {
            return NextPass::Idle;
        }
        if let Some(at) = timers.background_retry_at() {
            return NextPass::At(at);
        }

        // Discovery can take a network round trip. Return to the mailbox
        // before starting a subsequent connection, using the refreshed cache.
        let placement = match self.discover_for_placement(peer, state).await {
            Ok(true) => return NextPass::Now,
            Ok(false) => {
                self.placement_pass(peer, state, &mut timers)
                    .advance_placement()
                    .await
            }
            Err(err) => Err(PathFailure::Stop(err)),
        };
        match placement {
            Ok(progress) => {
                timers.group_succeeded();
                if !peer.needs_connections() {
                    return NextPass::Idle;
                }
                if progress {
                    return NextPass::Now;
                }
                // An incomplete step without progress is blocked by a NIC's
                // backoff or by a planned drain waiting for acknowledgement.
                if let Some(at) = timers.retry_at() {
                    return NextPass::At(at);
                }
                // Additions can run during a drain. With no progress or timer,
                // the next replacement waits for the drain's explicit wakeup.
                if peer.placement().draining.is_some() {
                    return NextPass::Idle;
                }
                // The incumbent or generation changed during a handshake.
                // Re-evaluate without spinning or penalizing the target NIC.
                NextPass::At(RetryBackoff::next(None).retry_at)
            }
            Err(failure) => {
                peer.request_fill();
                tracing::debug!(peer = %peer.endpoint, ?failure, "replenishing RDMA paths failed");
                if failure.is_local() {
                    return NextPass::At(timers.local_failed());
                }
                timers.group_failed();
                timers.retry_at().map_or(NextPass::Now, NextPass::At)
            }
        }
    }
}

impl PlacementPass<'_> {
    pub(super) async fn connect_peer(
        mut self,
        avoided_remote_nics: &HashSet<String>,
    ) -> crate::Result<crate::Socket> {
        let Self {
            pool, peer, state, ..
        } = self;
        if peer.activity.retired() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        pool.ensure_maintenance_task(state);
        pool.ensure_probe_task(state);
        peer.observe_losses();
        if let Some(socket) = peer.pick_stripe(avoided_remote_nics) {
            return Ok(socket);
        }

        // The controller continues driving the remaining handshakes after
        // publication wakes the waiters. Only a miss needs the final outcome.
        let result = match pool.prepare_connect_plan(peer, state).await {
            Ok(plan) => self.place_paths(plan, avoided_remote_nics).await,
            Err(err) => Err(PathFailure::Stop(err)),
        };
        match &result {
            Ok(_) => self.timers.group_succeeded(),
            Err(failure) if !failure.is_local() => {
                self.timers.group_failed();
            }
            Err(_) => {}
        }
        if let Some(socket) = peer
            .pick_stripe(avoided_remote_nics)
            .or_else(|| peer.pick_stripe(&HashSet::new()))
        {
            return Ok(socket);
        }
        match result {
            Err(failure) => Err(failure.into_error()),
            Ok(_) => Err(ErrorKind::ConnectionClosed.into()),
        }
    }

    async fn advance_placement(self) -> PathResult<bool> {
        let plan = self
            .pool
            .prepare_connect_plan(self.peer, self.state)
            .await
            .map_err(PathFailure::Stop)?;
        self.apply_placement(plan).await
    }

    async fn apply_placement(mut self, plan: ConnectPlan) -> PathResult<bool> {
        self.place_paths(plan, &HashSet::new()).await
    }

    /// Drive a rolling window of additions or a single staged replacement.
    /// Only verified publications enter the request snapshot.
    async fn place_paths(
        &mut self,
        mut plan: ConnectPlan,
        avoided: &HashSet<String>,
    ) -> PathResult<bool> {
        let peer = self.peer;
        let pool = self.pool;
        let config = &pool.config.peers;
        let remotes = self.pool.eligible_remote_nics(&plan.candidates);
        if remotes.is_empty() {
            return Err(PathFailure::Stop(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "no compatible RDMA path to {} matches subnet policy",
                    peer.endpoint
                ),
            )));
        }
        let (mut view, fill) = peer.snapshot();
        view.active.retain(|s| s.socket.state.is_ok());
        let blocked = self
            .timers
            .blocked_remotes(&remotes, view.active.len(), fill);
        // Keep the same target through backoff and parallel handshakes.
        // A returning NIC may need to displace a fallback connection.
        let cap = peer
            .slots
            .target(config.active_target(remotes.len()), view.active.len());
        if view.active.len() >= cap && view.draining.is_none() {
            let work = self.restore_coverage(&mut plan, &view.active, &remotes, blocked, cap);
            let result = peer.until_path_failure(work).await.unwrap_or(Ok(false));
            peer.finish_recovery(&remotes, config);
            return result;
        }
        drop(view);
        self.fill_slots(plan, &remotes, blocked, avoided, cap).await
    }

    async fn fill_slots(
        &mut self,
        mut plan: ConnectPlan,
        remotes: &[String],
        blocked: HashSet<String>,
        avoided: &HashSet<String>,
        cap: usize,
    ) -> PathResult<bool> {
        let Self {
            pool,
            peer,
            state,
            ref mut timers,
        } = *self;
        const PARALLELISM: usize = 8;
        const HEDGE_DELAY: std::time::Duration = std::time::Duration::from_millis(250);
        let mut hedge = NextPass::Idle;
        let mut activation = None;
        let mut pending = FuturesUnordered::new();
        let mut reserved = Reservations::default();
        let mut batch: Option<Arc<HandshakeBatch>> = None;
        let mut published = HashSet::new();
        let mut retries = RemoteRetries::new(&mut plan, blocked);
        let mut last_failure = None;
        let mut phase = FillPhase::Adding;
        loop {
            if batch.as_ref().is_some_and(|b| b.is_closed()) {
                // Drop every reservation and rollback guard from a closed
                // generation before launching the next batch.
                pending.clear();
                hedge = NextPass::Idle;
                published.clear();
                reserved = Reservations::default();
                batch = None;
            }
            if matches!(phase, FillPhase::WaitingForSiblings)
                && (pending.is_empty() || peer.live_session().is_some())
            {
                // A published sibling already bound this batch to a token.
                // Keep it while any sibling is pending, even if the last
                // published path disappears before the next addition.
                if pending.is_empty() {
                    batch = None;
                }
                phase = FillPhase::Retrying;
            }
            let mut retry = NextPass::Idle;
            if matches!(phase, FillPhase::Adding | FillPhase::Retrying)
                && pending.len() < PARALLELISM
            {
                retry = retries.resume_ready(timers, &mut plan);
                let existing = peer.active_snapshot();
                let projected: Vec<_> = existing
                    .iter()
                    .filter(|s| s.socket.state.is_ok())
                    .map(|s| s.socket.path.clone())
                    .chain(reserved.paths().cloned())
                    .collect();
                let mut additions = pool.plan_additions(
                    peer,
                    &plan,
                    &projected,
                    avoided,
                    cap,
                    PARALLELISM - pending.len(),
                );
                if matches!(hedge, NextPass::Now) {
                    hedge = NextPass::Idle;
                    // Only the original attempt is pending. Its reservation
                    // stays in place until either contender is published.
                    additions.extend(pool.plan_hedge(peer, &plan, &projected, avoided));
                }
                for candidate in additions {
                    let batch = match &batch {
                        Some(current) => current.clone(),
                        None => {
                            peer.request_fill();
                            let mut opening = HandshakeBatch::new(peer)?;
                            if cap == 1
                                && remotes.len() > 1
                                && opening.enable_hedge(&mut activation)
                            {
                                // Only one contender can publish. Give each its own
                                // opening batch so a failed activation cannot close
                                // the other attempt's generation on either host.
                                if pending.is_empty() {
                                    hedge = NextPass::At(Instant::now() + HEDGE_DELAY);
                                }
                                Arc::new(opening)
                            } else {
                                batch.insert(Arc::new(opening)).clone()
                            }
                        }
                    };
                    let id = reserved.reserve(&existing, &candidate.path);
                    let resumed = retries.resumed.contains(&candidate.path.remote.device);
                    pending.push(async move {
                        let result = pool
                            .connect_addition(peer, state, &batch, &candidate, id)
                            .await;
                        (id, candidate, resumed, result)
                    });
                }
            }
            let completed = tokio::select! {
                biased;
                () = peer.controller.retry_wakeup.notified() => {
                    peer.observe_losses();
                    continue;
                }
                // An empty stream ends the pass immediately. Timers only
                // overlap live attempts, never delay a foreground failure.
                result = pending.next() => result,
                () = hedge.due() => {
                    hedge = NextPass::Now;
                    continue;
                }
                () = retry.due(), if !pending.is_empty() => continue,
            };
            let Some((id, candidate, resumed, result)) = completed else {
                break;
            };
            hedge = NextPass::Idle;
            let slot = reserved.release(id);
            let remote = &candidate.path.remote.device;
            let Err(failure) = result.and_then(|path| peer.admit_established(path, slot)) else {
                published.insert(remote.clone());
                if cap == 1 {
                    // Never poll the losing activation after admission.
                    // Prepared QPs roll back and late leases are cancelled.
                    pending.clear();
                    break;
                }
                continue;
            };
            // A rejected generation invalidates the entire batch, including
            // outstanding siblings. Reopen once without penalizing the NIC.
            if matches!(failure, PathFailure::SessionGone(_)) {
                if matches!(phase, FillPhase::Adding | FillPhase::WaitingForSiblings) {
                    phase = FillPhase::Retrying;
                    continue;
                }
                last_failure = Some(failure);
                break;
            }
            // An old sibling may finish after the timer fired. Its failure
            // cannot discard a newly reopened route or charge the new round.
            if !resumed && retries.resumed.contains(remote) && !failure.is_local() {
                continue;
            }
            // A rejected opening does not rule out this route. Let a sibling
            // supply a live token before retrying, or reopen once if all fail.
            if matches!(phase, FillPhase::Adding | FillPhase::WaitingForSiblings)
                && matches!(&failure, PathFailure::Stop(err) if err.kind == ErrorKind::ConnectionClosed)
                && peer.live_session().is_none()
            {
                phase = FillPhase::WaitingForSiblings;
                continue;
            }
            if pending.is_empty() {
                batch = None;
            }
            tracing::debug!(peer = %peer.endpoint, remote, ?failure, "RDMA addition failed");
            retries.failed(pool, timers, &mut plan, &candidate, &failure);
            if matches!(failure, PathFailure::Local(_)) {
                phase = FillPhase::Stopped;
            }
            last_failure = Some(failure);
        }
        peer.finish_recovery(remotes, &pool.config.peers);
        if !peer.needs_connections() {
            for remote in &retries.exhausted {
                timers.remote_succeeded(remote);
            }
        }
        for remote in published.difference(&retries.exhausted) {
            timers.remote_succeeded(remote);
        }
        if let Some(failure) = last_failure
            && (peer.healthy_count() == 0 || (published.is_empty() && failure.is_local()))
        {
            return Err(failure);
        }
        Ok(!published.is_empty())
    }

    /// Stage at most one successful move. A full device or an exhausted
    /// route must not keep a different missing NIC waiting behind it.
    async fn restore_coverage(
        &mut self,
        plan: &mut ConnectPlan,
        active: &[Stripe],
        remotes: &[String],
        mut blocked: HashSet<String>,
        cap: usize,
    ) -> PathResult<bool> {
        let config = &self.pool.config.peers;
        let names: Vec<_> = active
            .iter()
            .map(|s| s.socket.path.remote.device.clone())
            .collect();
        let mut full = None;
        while let Some(ReconcileAction::ReplaceCoverage { remote, victim }) = next_connection_action(
            remotes,
            &names,
            &blocked,
            config.connections_per_remote_nic as usize,
            config.connections_per_peer as usize,
            cap,
        ) {
            match self.replace_coverage(plan, active, &remote, &victim).await {
                Ok(changed) => {
                    if changed {
                        self.timers.remote_succeeded(&remote);
                    }
                    return Ok(changed);
                }
                Err(PathFailure::SessionGone(_)) => return Ok(false),
                Err(err @ PathFailure::Local(_)) => return Err(err),
                Err(err @ (PathFailure::DeviceFull(_) | PathFailure::DeviceBusy(_))) => {
                    full = Some(err)
                }
                Err(failure) => {
                    self.timers.remote_failed(&remote);
                    tracing::debug!(peer = %self.peer.endpoint, remote, ?failure, "RDMA coverage replacement failed");
                    if matches!(failure, PathFailure::Stop(_)) {
                        return Ok(false);
                    }
                }
            }
            // Failover already pruned the routes it ruled out. A full local
            // CQ may have eliminated other targets too. Keep those NICs in
            // the donor calculation without charging them a remote failure.
            let available = self.pool.eligible_remote_nics(&plan.candidates);
            blocked.insert(remote);
            blocked.extend(
                remotes
                    .iter()
                    .filter(|nic| !available.contains(nic))
                    .cloned(),
            );
        }
        full.map_or(Ok(false), Err)
    }

    async fn replace_coverage(
        &self,
        plan: &mut ConnectPlan,
        existing: &[Stripe],
        remote: &str,
        donor: &str,
    ) -> PathResult<bool> {
        let Self {
            pool, peer, state, ..
        } = *self;
        let victim = &existing
            .iter()
            .find(|s| s.socket.path.remote.device == donor)
            .expect("placement selected an existing path")
            .socket;
        let avoided = HashSet::new();
        let preference = PathPreference {
            remote_device: Some(remote),
            avoided_remote_nics: &avoided,
        };
        let projected: Vec<_> = existing
            .iter()
            .filter(|s| s.socket.conn_id != victim.conn_id)
            .map(|s| s.socket.path.clone())
            .collect();
        pool.with_path_failover(peer, plan, preference, &projected, |candidate| async move {
            let prepared = pool.connect_stripe(peer, state, &candidate).await?;
            // A fallback may use another local NIC on this donor.
            let victim = existing
                .iter()
                .find(|s| {
                    s.socket.path.remote.device == donor
                        && s.socket.path.local.device == candidate.path.local.device
                })
                .map_or(victim, |s| &s.socket);
            pool.admit_replacing(peer, state, victim, prepared).await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    //! Drive real bootstrap handshakes with controlled completion order.

    use std::{
        collections::HashSet,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use tokio::{sync::mpsc, time::timeout};

    use super::super::retry::{RetryBackoff, backoff_delay};
    use super::{NextPass, PathFailure};
    use crate::rdma::RdmaConnDirection;
    use crate::rdma::test_utils::small_rdma_config;
    use crate::{
        Context, Endpoint, Error, ErrorKind, Payload, Result, Router, Server, Socket, State,
        Transport,
    };

    #[test]
    fn reconnect_backoff_is_bounded() {
        assert_eq!(backoff_delay(1), Duration::from_millis(100));
        assert_eq!(backoff_delay(4), Duration::from_millis(800));
        assert!(backoff_delay(100) <= Duration::from_secs(30));
    }

    #[tokio::test]
    async fn local_capacity_failure_paces_only_background_work() {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.connections_per_remote_nic = 1;
        rdma.peers.connections_per_peer = 2;
        // An RXE or mlx5 CQ with 16 requested entries can hold one 16-CQE
        // reservation even when rounded up to 31.
        rdma.polling.device_cq_len = 16;
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let first = pool
            .placement_pass(&peer, state, &mut guard)
            .connect_peer(&HashSet::new())
            .await
            .unwrap();
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let mut pair = plan.candidates[0].clone();
        pair.path.remote.device = "uncovered".into();
        plan.candidates = vec![pair];
        let err = pool
            .placement_pass(&peer, state, &mut guard)
            .apply_placement(plan)
            .await
            .unwrap_err();
        assert!(matches!(err, PathFailure::DeviceFull(_)));
        let err = err.into_error();
        assert_eq!(err.kind, ErrorKind::Overloaded);
        drop(guard);
        assert!(matches!(
            pool.reconcile_step(&peer, state).await,
            NextPass::At(_)
        ));
        assert!(peer.needs_connections());
        {
            let timers = peer.controller.pass.lock().await;
            assert!(timers.group.is_none());
            assert!(timers.local.is_some());
            assert!(timers.remotes.is_empty());
            assert!(peer.controller.blacklist.lock().unwrap().is_empty());
        }
        assert_eq!(
            first.conn_id(),
            pool.try_acquire(&endpoint, &HashSet::new())
                .unwrap()
                .conn_id()
        );
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn discarded_coverage_replacement_keeps_the_target_backoff() {
        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_remote_nic = 1;
        peers.preconnect_max_per_peer = 1;
        let (router, mut pending) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let avoided = HashSet::new();
        let (first, ()) = tokio::join!(
            pool.placement_pass(&peer, state, &mut guard)
                .connect_peer(&avoided),
            async {
                next_prepare(&mut pending).await.release();
            }
        );
        let first = first.unwrap();
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        for candidate in &mut plan.candidates {
            candidate.path.remote.device = "new-target".into();
        }
        guard.remotes.insert(
            "new-target".into(),
            RetryBackoff {
                failures: 3,
                retry_at: Instant::now(),
            },
        );
        let (result, ()) = tokio::join!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan),
            async {
                let prepare = next_prepare(&mut pending).await;
                // The victim left rotation, but its live drain keeps the
                // generation open until the replacement reaches publication.
                let victim = peer.active_snapshot().pop().unwrap();
                assert_eq!(Some(victim.socket.conn_id), first.conn_id());
                victim.socket.mark_draining();
                prepare.release();
            }
        );
        assert!(!result.unwrap());
        assert!(peer.needs_connections());
        assert_eq!(guard.remotes["new-target"].failures, 3);
        assert!(peer.active_snapshot().is_empty());
        assert!(peer.pick_stripe(&avoided).is_none());
        assert_eq!(
            Some(peer.placement().draining.as_ref().unwrap().socket.conn_id),
            first.conn_id()
        );
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn returning_remote_recovers_coverage_without_growing_the_peer() {
        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_peer = 4;
        peers.connections_per_remote_nic = 2;
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;

        // Two placement labels share the same physical route on single-NIC CI.
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let mut second = plan.candidates[0].clone();
        second.path.remote.device = "second".into();
        plan.candidates.push(second);
        guard.remotes.insert(
            "second".into(),
            RetryBackoff {
                failures: 1,
                retry_at: Instant::now() + Duration::from_secs(60),
            },
        );
        let step = async |timers: &mut super::RetryState, on_second, progress| {
            let changed = pool
                .placement_pass(&peer, state, timers)
                .apply_placement(plan.clone())
                .await
                .unwrap();
            assert_eq!(changed, progress);
            let live = peer.active_snapshot();
            assert_eq!(live.len(), 4);
            assert_eq!(
                live.iter()
                    .filter(|s| s.socket.path.remote.device == "second")
                    .count(),
                on_second
            );
            assert_eq!(peer.needs_connections(), on_second < 2);
        };

        // Fill the total floor on the only available NIC. Once the second
        // returns, replace one at a time even with the default unlimited cap.
        step(&mut guard, 0, true).await;
        guard.remote_succeeded("second");
        step(&mut guard, 1, true).await;
        step(&mut guard, 1, false).await;
        peer.placement().draining.unwrap().socket.set_error();
        step(&mut guard, 2, true).await;
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn coverage_replacement_skips_a_full_local_cq() {
        check_replacement_fallback(false).await;
    }

    #[tokio::test]
    async fn coverage_replacement_skips_an_overloaded_remote() {
        check_replacement_fallback(true).await;
    }

    async fn check_replacement_fallback(remote_overload: bool) {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.connections_per_peer = 3;
        rdma.peers.connections_per_remote_nic = 1;
        let router = if remote_overload {
            // Reject the first replacement after all three initial prepares.
            failing_prepare_router(3, ErrorKind::Overloaded)
        } else {
            rdma.polling.device_cq_len = 64;
            Router::default()
        };
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        pool.placement_pass(&peer, state, &mut guard)
            .apply_placement(plan.clone())
            .await
            .unwrap();
        assert_eq!(peer.healthy_count(), 3);

        // Both missing NICs share the real route. Only the first must fail.
        let mut busy = plan.candidates[0].clone();
        let mut spare = busy.clone();
        busy.path.remote.device = "busy".into();
        spare.path.remote.device = "spare".into();
        if !remote_overload {
            // Four ordinary QPs fit in 64 entries. This one needs over 127.
            busy.config.recv_queue_len = 64;
            busy.config.qp.max_recv_wr = 64;
        }
        plan.candidates.extend([busy, spare.clone()]);
        assert!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan)
                .await
                .unwrap()
        );
        let live = peer.active_snapshot();
        assert_eq!(live.len(), 3);
        assert!(live.iter().any(|s| s.socket.path == spare.path));
        assert_eq!(guard.remotes.contains_key("busy"), remote_overload);
        assert!(peer.needs_connections());
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn coverage_replacement_preserves_local_diversity_at_capacity() {
        check_coverage_replacement(false).await;
    }

    #[tokio::test]
    async fn coverage_replacement_tries_another_pair_after_a_failed_probe() {
        check_coverage_replacement(true).await;
    }

    async fn check_coverage_replacement(fail_first: bool) {
        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_remote_nic = 1;
        peers.preconnect_max_per_peer = 2;
        let mut router = Router::default();
        let probes = Arc::new(AtomicUsize::new(0));
        let calls = probes.clone();
        router.wrap_method("RdmaService/probe", move |original| {
            Box::new(move |mut ctx, payload| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 && fail_first {
                    tokio::spawn(async move { ctx.send_err_rsp(ErrorKind::Timeout.into()).await });
                    return Ok(());
                }
                original(ctx, payload)
            })
        });
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;

        // Keep real QPs and bootstrap addresses on one device for RXE CI.
        // Only the path labels used to score coverage model two NICs per end.
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let x_a = plan.candidates[0].clone();
        let mut y_a = x_a.clone();
        y_a.path.local.device = "local-y".into();
        let batch = super::HandshakeBatch::new(&peer).unwrap();
        for (slot, pair) in [&x_a, &y_a].into_iter().enumerate() {
            let path = pool
                .connect_addition(&peer, state, &batch, pair, super::super::next_attempt_id())
                .await
                .unwrap();
            peer.admit_established(path, slot).unwrap();
        }
        let mut x_b = x_a.clone();
        x_b.path.remote.device = "remote-b".into();
        let mut y_b = y_a.clone();
        y_b.path.remote.device = "remote-b".into();
        // Y-B wins a tie, but retiring X-A leaves only Y in use.
        plan.candidates = vec![x_a.clone(), y_b.clone(), x_b.clone()];
        assert!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan)
                .await
                .unwrap()
        );
        let live = peer.active_snapshot();
        assert_eq!(live.len(), 2);
        assert_eq!(probes.load(Ordering::SeqCst), 1 + usize::from(fail_first));
        assert_eq!(pool.is_blacklisted(&peer, &x_b), fail_first);
        assert!(!pool.is_blacklisted(&peer, &y_b));
        assert!(guard.is_remote_ready("remote-b"));
        let expected = if fail_first { &y_b } else { &x_b };
        assert!(live.iter().any(|s| s.socket.path == expected.path));
        let retained = if fail_first { &x_a } else { &y_a };
        assert!(live.iter().any(|s| s.socket.path == retained.path));
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        timeout(Duration::from_secs(5), async {
            tokio::join!(state.socket_pool.join(), server.join());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn waiting_for_retry_releases_state_and_stops_with_the_pool() {
        let context = Context::create(&small_rdma_config()).unwrap();
        let pool = context.state.socket_pool.rdma_pool().unwrap();
        let endpoint =
            Endpoint::rdma(Transport::TCP, ["127.0.0.1:41001".parse().unwrap()]).unwrap();
        let peer = pool.peer(&endpoint);
        peer.touch(Instant::now());
        peer.request_fill();
        peer.controller.pass.lock().await.group = Some(RetryBackoff {
            failures: 1,
            retry_at: Instant::now() + Duration::from_secs(60),
        });
        let original = Arc::strong_count(&context.state);
        pool.schedule_reconcile(&peer, &context.state);
        tokio::task::yield_now().await;
        assert!(peer.controller.started());
        assert_eq!(Arc::strong_count(&context.state), original);
        assert!(peer.controller.pass.try_lock().is_ok());
        context.state.socket_pool.stop();
        timeout(Duration::from_secs(5), context.state.socket_pool.join())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn foreground_backoff_is_group_local_and_preserves_healthy_fallbacks() {
        let config = small_rdma_config();
        let discoveries = Arc::new(AtomicUsize::new(0));
        let count = discoveries.clone();
        let mut router = Router::default();
        router.wrap_method("RdmaService/discover", move |original| {
            Box::new(move |mut ctx, payload| {
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    return original(ctx, payload);
                }
                tokio::spawn(async move { ctx.send_err_rsp(ErrorKind::Overloaded.into()).await });
                Ok(())
            })
        });
        let server = Server::create(router, &config).unwrap();
        let first = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let second = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let waiting_group = Endpoint::rdma(Transport::TCP, [first]).unwrap();
        let ready_group = Endpoint::rdma(Transport::TCP, [second]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let hold = async |peer: &super::PeerState| {
            peer.controller.pass.lock().await.group = Some(RetryBackoff {
                failures: 1,
                retry_at: Instant::now() + Duration::from_secs(60),
            });
        };
        hold(&pool.peer(&waiting_group)).await;
        let empty = HashSet::new();
        let mut long_wait =
            Box::pin(pool.acquire_with_options(&waiting_group, &empty, None, &ctx.state));
        assert!(futures_util::poll!(&mut long_wait).is_pending());
        let short = pool
            .acquire_with_options(
                &waiting_group,
                &empty,
                Some(Instant::now() + Duration::from_millis(30)),
                &ctx.state,
            )
            .await;
        assert_eq!(short.unwrap_err().kind, ErrorKind::Timeout);

        let socket = timeout(
            Duration::from_secs(5),
            pool.acquire_with_options(&ready_group, &empty, None, &ctx.state),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(pool.try_acquire(&waiting_group, &empty).is_none());
        let ready = pool.peer(&ready_group);
        pool.invalidate_advertisement_cache(&ready);
        let avoid = HashSet::from([socket.rdma_remote_device().unwrap().to_owned()]);
        // A failed attempt to discover an alternative still records backoff
        // when the existing QP can satisfy the caller as a fallback.
        let fallback = pool
            .acquire_with_options(&ready_group, &avoid, None, &ctx.state)
            .await
            .unwrap();
        assert_eq!(fallback.conn_id(), socket.conn_id());
        assert!(ready.controller.pass.lock().await.group.is_some());
        hold(&ready).await;
        let fallback = pool
            .acquire_with_options(
                &ready_group,
                &avoid,
                Some(Instant::now() + Duration::from_secs(1)),
                &ctx.state,
            )
            .await
            .unwrap();
        assert_eq!(fallback.conn_id(), socket.conn_id());

        assert_eq!(discoveries.load(Ordering::SeqCst), 2);

        ctx.state.socket_pool.stop();
        assert_eq!(
            timeout(Duration::from_secs(1), &mut long_wait)
                .await
                .unwrap()
                .unwrap_err()
                .kind,
            ErrorKind::ConnectionClosed
        );
        server.stop();
        timeout(Duration::from_secs(5), async {
            tokio::join!(ctx.state.socket_pool.join(), server.join());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn failed_activation_backs_off_and_repairs_an_idle_peer_without_periodic_tasks() {
        let mut config = small_rdma_config();
        config.rdma.as_mut().unwrap().peers.connections_per_peer = 1;
        let (mut router, mut prepares) = gated_router();
        let activations = AtomicUsize::new(0);
        router.wrap_method("RdmaService/activate_path", move |original| {
            Box::new(move |mut ctx, payload| {
                // The first repair reaches the peer but cannot activate.
                // Overload ends this pass even on a NIC with multiple GIDs.
                if activations.fetch_add(1, Ordering::SeqCst) == 1 {
                    tokio::spawn(
                        async move { ctx.send_err_rsp(ErrorKind::Overloaded.into()).await },
                    );
                    return Ok(());
                }
                original(ctx, payload)
            })
        });
        let server = Server::create(router, &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [address]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let avoided = HashSet::new();
        let (first, ()) = tokio::join!(
            pool.acquire_with_options(&endpoint, &avoided, None, state),
            async { next_prepare(&mut prepares).await.release() }
        );
        let Socket::RDMA(first) = first.unwrap() else {
            unreachable!()
        };
        {
            let _guard = peer.controller.pass.lock().await;
            peer.touch(Instant::now() - super::RdmaSocketPool::DESIRED_PEER_IDLE_TTL);
            first.set_error();
        }
        let repair = next_prepare(&mut prepares).await;
        // Queue behind the current pass before releasing the prepare.
        // FIFO admission lets us inspect the timer before success clears it.
        let inspect = peer.controller.pass.lock();
        tokio::pin!(inspect);
        assert!(futures_util::poll!(&mut inspect).is_pending());
        let start = Instant::now();
        repair.release();
        let group = timeout(Duration::from_secs(5), inspect)
            .await
            .unwrap()
            .group
            .unwrap();
        assert_eq!(group.failures, 1);
        assert!(group.retry_at >= start + backoff_delay(1));
        let retry = next_prepare(&mut prepares).await;
        assert!(retry.received_at >= group.retry_at);
        assert!(peer.controller.blacklist.lock().unwrap().is_empty());
        assert!(peer.active_snapshot().is_empty());
        assert!(pool.try_acquire(&endpoint, &avoided).is_none());
        let report = state.rdma_path_report().await.unwrap();
        assert_eq!(report.pending_fill_peers, std::slice::from_ref(&endpoint));
        assert_eq!(report.recovering_peers, std::slice::from_ref(&endpoint));
        retry.release();
        timeout(Duration::from_secs(10), async {
            while peer.needs_connections() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the next activation should restore the target");
        let replacement = pool.try_acquire(&endpoint, &avoided).unwrap();
        assert_ne!(replacement.conn_id(), Some(first.conn_id));
        assert!(!matches!(
            peer.fill_state(),
            crate::rdma::rdma_socket_pool::peer::FillState::Recovering
        ));
        drop((first, replacement));
        state.socket_pool.stop();
        server.stop();
        timeout(Duration::from_secs(5), async {
            tokio::join!(state.socket_pool.join(), server.join());
        })
        .await
        .expect("stop both endpoints");
    }

    type Handler = Arc<dyn Fn(Context, Payload) -> Result<()> + Send + Sync>;

    /// Fails the `fail_call`-th `prepare_connection` request with a peer error
    /// and forwards every other call, so a background fill can fail once and
    /// then succeed when a later trigger retries it.
    fn failing_prepare_router(fail_call: usize, kind: ErrorKind) -> Router {
        let mut router = Router::default();
        let calls = Arc::new(AtomicUsize::new(0));
        router.wrap_method("RdmaService/prepare_connection", move |original| {
            let handler: Handler = Arc::from(original);
            let calls = calls.clone();
            Box::new(move |mut context, payload| {
                if calls.fetch_add(1, Ordering::SeqCst) == fail_call {
                    let error = kind.clone();
                    tokio::spawn(async move {
                        context.send_err_rsp(error.into()).await;
                    });
                    return Ok(());
                }
                handler(context, payload)
            })
        });
        router
    }

    async fn healthy_qps(state: &State, direction: RdmaConnDirection) -> usize {
        state
            .rdma_path_report()
            .await
            .unwrap()
            .paths
            .iter()
            .filter(|path| path.direction == direction && path.healthy)
            .count()
    }

    async fn wait_for_stripes(client: &Context, server: &Server, count: usize) {
        timeout(Duration::from_secs(10), async {
            loop {
                let outbound = healthy_qps(&client.state, RdmaConnDirection::Outbound).await;
                let inbound = healthy_qps(server.state(), RdmaConnDirection::Inbound).await;
                if outbound == count && inbound == count {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("background reconciliation did not restore the target stripe count");
    }

    struct PendingPrepare {
        received_at: Instant,
        handler: Handler,
        context: Context,
        payload: Payload,
    }

    impl PendingPrepare {
        fn request(&self) -> crate::rdma::PrepareConnectionRequest {
            self.payload.deserialize(self.context.msg_meta()).unwrap()
        }

        fn release(self) {
            (self.handler)(self.context, self.payload).unwrap();
        }
    }

    /// Keeping requests in a channel delays only prepare RPC dispatch. Closing
    /// the receiver drops every held context; there are no detached gate tasks.
    fn gated_router() -> (Router, mpsc::UnboundedReceiver<PendingPrepare>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut router = Router::default();
        router.wrap_method("RdmaService/prepare_connection", move |original| {
            let handler: Handler = Arc::from(original);
            Box::new(move |context, payload| {
                sender
                    .send(PendingPrepare {
                        received_at: Instant::now(),
                        handler: handler.clone(),
                        context,
                        payload,
                    })
                    .map_err(|_| Error::kind(ErrorKind::ConnectionClosed))
            })
        });
        (router, receiver)
    }

    async fn next_prepare(
        receiver: &mut mpsc::UnboundedReceiver<PendingPrepare>,
    ) -> PendingPrepare {
        timeout(Duration::from_secs(10), receiver.recv())
            .await
            .expect("background reconciliation did not attempt the next connection")
            .expect("prepare handler was dropped before reconciliation completed")
    }

    #[tokio::test]
    async fn a_late_prepare_reply_cannot_replace_a_generation_already_published_and_lost() {
        use crate::rdma::RdmaService as _;

        let config = small_rdma_config();
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let guard = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let open = || async {
            let batch = super::HandshakeBatch::new(&peer).unwrap();
            let id = super::super::next_attempt_id();
            pool.connect_addition(&peer, state, &batch, &plan.candidates[0], id)
                .await
                .unwrap()
        };

        // Start with no published session, then with a closed generation.
        for first_open in [true, false] {
            assert_eq!(peer.current_session().is_none(), first_open);
            let mut late = Box::pin(open());
            let mut held = tokio::select! {
                prepare = next_prepare(&mut prepares) => prepare,
                _ = &mut late => panic!("prepare completed before its reply"),
            };
            // Issue the real lease now. Delay only the response that binds
            // the initiating batch to the acceptor's session.
            let request = held.request();
            let reply = ().prepare_connection(&held.context, &request).await.unwrap();
            let token = reply.session_token;
            assert!(acceptor.accept_leases.contains_key(&request.attempt_id));

            let (winner, ()) = tokio::join!(open(), async {
                next_prepare(&mut prepares).await.release();
            });
            let live = winner.socket().clone();
            assert_ne!(live.session.token, token);
            peer.admit_established(winner, 0).unwrap();
            live.set_error();
            assert!(live.session.is_closed());

            held.context.send_rsp(Ok::<_, Error>(reply)).await;
            let stale = late.await;
            let path = stale.socket().clone();
            assert_eq!(path.session.token, token);
            assert!(matches!(
                peer.admit_established(stale, 0),
                Err(PathFailure::Stop(_))
            ));
            assert!(!path.state.is_ok() && path.session.is_closed());
            assert!(Arc::ptr_eq(&peer.current_session().unwrap(), &live.session));
            assert!(peer.lost_path());
            timeout(Duration::from_secs(5), async {
                while acceptor.inbound_session(token).is_some() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("rollback must retire the stale QP on the acceptor");
            assert!(acceptor.accept_leases.is_empty());
        }
        drop(guard);
        next_prepare(&mut prepares).await.release();
        wait_for_stripes(&ctx, &server, 1).await;
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    const ALIAS_NIC: &str = "other-rdma-nic";

    async fn single_slot_with_two_remotes(
        alias_index: usize,
        configure: impl FnOnce(&mut Router),
    ) -> (
        Server,
        Context,
        crate::Client,
        mpsc::UnboundedReceiver<PendingPrepare>,
    ) {
        use crate::core::ContextEndpoint;

        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_remote_nic = 1;
        peers.preconnect_max_per_peer = 1;
        let (mut router, prepares) = gated_router();
        configure(&mut router);
        // Single-NIC CI: advertise a second compatible device over TCP.
        // The application RPC over RDMA still returns the real device list.
        router.wrap_method("RdmaService/discover", |original| {
            Box::new(move |mut ctx, payload| {
                if matches!(ctx.endpoint, ContextEndpoint::RdmaSession(_)) {
                    return original(ctx, payload);
                }
                let mut info = ctx.state.socket_pool.rdma_peer_advertisement()?;
                let mut alias = info.devices[0].clone();
                alias.name = ALIAS_NIC.into();
                info.devices.insert(alias_index, alias);
                tokio::spawn(async move { ctx.send_rsp(Ok::<_, Error>(info)).await });
                Ok(())
            })
        });
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap().with_endpoint(endpoint);
        let client = crate::Client {
            max_retries: 0,
            ..crate::Client::default()
        };
        (server, ctx, client, prepares)
    }

    #[tokio::test]
    async fn cold_open_falls_back_after_remote_rtr_failure_without_rpc_retries() {
        use crate::rdma::RdmaService as _;

        let (server, ctx, client, mut prepares) = single_slot_with_two_remotes(0, |_| {}).await;
        // An immediate failure should advance to the other remote within
        // this acquisition, without waiting for a speculative attempt.
        let (reply, good) = tokio::join!(client.discover(&ctx, &()), async {
            let mut rejected = false;
            loop {
                let mut held = next_prepare(&mut prepares).await;
                let request = held.request();
                if request.target.device_name != ALIAS_NIC {
                    assert!(rejected);
                    held.release();
                    break request.target.device_name;
                }
                let error = ErrorKind::RdmaError(ruapc_rdma::ErrorKind::IBModifyQueuePairFail);
                held.context.send_err_rsp(error.into()).await;
                rejected = true;
            }
        });
        for info in [reply.unwrap(), client.discover(&ctx, &()).await.unwrap()] {
            assert_eq!(info.devices.len(), 1);
            assert_eq!(info.devices[0].name, good);
        }
        wait_for_stripes(&ctx, &server, 1).await;
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn single_slot_skips_a_stalled_remote_prepare_and_cancels_its_late_lease() {
        use crate::rdma::RdmaService as _;

        let (server, ctx, mut client, mut prepares) = single_slot_with_two_remotes(0, |_| {}).await;
        client.connect_timeout = Duration::from_secs(2);
        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        let good = acceptor.devices[0].info().name.clone();
        let mut rpc = Box::pin(client.discover(&ctx, &()));
        let started = Instant::now();
        assert!(futures_util::poll!(&mut rpc).is_pending());
        let mut first = next_prepare(&mut prepares).await;
        let mut stalled = first.request();
        assert_eq!(stalled.target.device_name, ALIAS_NIC);
        // Issue a real lease for the alias, withholding only the TCP response.
        stalled.target.device_name = good.clone();
        let late = ().prepare_connection(&first.context, &stalled).await.unwrap();

        // A short-lived caller joins the same acquisition and can time out
        // without cancelling it or extending the longer caller's budget.
        let short = crate::Client {
            connect_timeout: Duration::from_millis(50),
            max_retries: 0,
            ..Default::default()
        };
        let error = short.discover(&ctx, &()).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        let second = timeout(Duration::from_secs(3), next_prepare(&mut prepares))
            .await
            .expect("waiting for the first prepare would consume the entire 5s bootstrap budget");
        assert!(second.received_at >= started + Duration::from_millis(200));
        let winner = second.request();
        assert_ne!(stalled.session, winner.session);
        assert_ne!(stalled.attempt_id, winner.attempt_id);
        assert_eq!(winner.target.device_name, good);
        second.release();
        timeout(Duration::from_secs(5), rpc)
            .await
            .expect("the first RPC waited for the stalled remote")
            .unwrap();
        assert!(acceptor.accept_leases.contains_key(&stalled.attempt_id));
        first.context.send_rsp(Ok::<_, Error>(late)).await;
        timeout(Duration::from_secs(5), async {
            while acceptor.accept_leases.contains_key(&stalled.attempt_id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a late prepare must be cancelled before its 30s lease expires");
        wait_for_stripes(&ctx, &server, 1).await;
        client.discover(&ctx, &()).await.unwrap();
        let report = ctx.state.rdma_path_report().await.unwrap();
        assert_eq!(report.paths.len(), 1);
        assert_eq!(report.paths[0].path.remote.device, good);
        assert_eq!(report.paths[0].qp_num, winner.endpoint.qp_num);
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn single_slot_keeps_the_slow_prepare_when_the_alternative_fails_first() {
        use crate::rdma::RdmaService as _;

        let (server, ctx, client, mut prepares) = single_slot_with_two_remotes(1, |_| {}).await;
        let mut rpc = Box::pin(client.discover(&ctx, &()));
        assert!(futures_util::poll!(&mut rpc).is_pending());
        let first = next_prepare(&mut prepares).await;
        let original = first.request();
        assert_ne!(original.target.device_name, ALIAS_NIC);
        let mut second = timeout(Duration::from_secs(3), next_prepare(&mut prepares))
            .await
            .expect("the slow prepare never got a second route");
        assert_eq!(second.request().target.device_name, ALIAS_NIC);
        assert_eq!(ctx.state.waiter.pending_count(), 2);
        second
            .context
            .send_err_rsp(ErrorKind::Overloaded.into())
            .await;
        // Wait for the backup error to reach the client before replying on
        // the original route. Only the first prepare should remain.
        timeout(Duration::from_secs(3), async {
            while ctx.state.waiter.pending_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the failed backup did not leave a single outstanding prepare");
        first.release();
        timeout(Duration::from_secs(5), rpc)
            .await
            .expect("a backup failure discarded the original prepare")
            .unwrap();
        wait_for_stripes(&ctx, &server, 1).await;
        let report = ctx.state.rdma_path_report().await.unwrap();
        assert_eq!(report.paths.len(), 1);
        assert_eq!(
            report.paths[0].path.remote.device,
            original.target.device_name
        );
        assert_eq!(report.paths[0].qp_num, original.endpoint.qp_num);
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn single_slot_keeps_the_original_lease_when_backup_activation_fails() {
        use crate::rdma::RdmaService as _;

        let activations = Arc::new(AtomicUsize::new(0));
        let (server, ctx, mut client, mut prepares) = single_slot_with_two_remotes(1, |router| {
            let calls = activations.clone();
            router.wrap_method("RdmaService/activate_path", move |original| {
                Box::new(move |mut ctx, payload| {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        tokio::spawn(async move {
                            ctx.send_err_rsp(ErrorKind::Overloaded.into()).await
                        });
                        return Ok(());
                    }
                    original(ctx, payload)
                })
            });
        })
        .await;
        client.connect_timeout = Duration::from_secs(4);
        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        let mut rpc = Box::pin(client.discover(&ctx, &()));
        assert!(futures_util::poll!(&mut rpc).is_pending());

        // The first path already has a valid server lease. Delay only its
        // reply until the backup has failed activation and detached.
        let mut first = next_prepare(&mut prepares).await;
        let a = first.request();
        assert_ne!(a.target.device_name, ALIAS_NIC);
        let late = ().prepare_connection(&first.context, &a).await.unwrap();
        let mut second = next_prepare(&mut prepares).await;
        let mut b = second.request();
        assert_eq!(b.target.device_name, ALIAS_NIC);
        b.target.device_name.clone_from(&a.target.device_name);
        let backup = ().prepare_connection(&second.context, &b).await.unwrap();
        assert_ne!(backup.session_token, late.session_token);
        second.context.send_rsp(Ok::<_, Error>(backup)).await;

        // The initiator has attached only the backup. Wait for its failed
        // activation and rollback before letting the original attempt bind.
        timeout(Duration::from_secs(3), async {
            while acceptor.accept_leases.contains_key(&b.attempt_id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("failed backup activation did not roll back its lease");
        assert_eq!(activations.load(Ordering::SeqCst), 1);
        assert!(acceptor.accept_leases.contains_key(&a.attempt_id));
        first.context.send_rsp(Ok::<_, Error>(late)).await;
        tokio::select! {
            result = rpc => { result.unwrap(); }
            _ = prepares.recv() => panic!("discarded the original prepare and started a third"),
        }
        assert_eq!(activations.load(Ordering::SeqCst), 2);
        assert!(acceptor.accept_leases.is_empty());
        wait_for_stripes(&ctx, &server, 1).await;
        let report = ctx.state.rdma_path_report().await.unwrap();
        assert_eq!(report.paths[0].qp_num, a.endpoint.qp_num);
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn single_slot_simultaneous_prepares_publish_only_one_path() {
        use crate::rdma::RdmaService as _;

        let (server, ctx, client, mut prepares) = single_slot_with_two_remotes(0, |_| {}).await;
        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        let initiator = ctx.state.socket_pool.rdma_pool().unwrap();
        let mut rpc = Box::pin(client.discover(&ctx, &()));
        assert!(futures_util::poll!(&mut rpc).is_pending());
        let mut first = next_prepare(&mut prepares).await;
        let mut second = next_prepare(&mut prepares).await;
        let mut a = first.request();
        let b = second.request();
        assert_ne!(a.target.device_name, b.target.device_name);
        a.target.device_name.clone_from(&b.target.device_name);
        let a = ().prepare_connection(&first.context, &a).await.unwrap();
        let b = ().prepare_connection(&second.context, &b).await.unwrap();
        assert_ne!(a.session_token, b.session_token);
        assert_eq!(acceptor.accept_leases.len(), 2);
        tokio::join!(
            first.context.send_rsp(Ok::<_, Error>(a)),
            second.context.send_rsp(Ok::<_, Error>(b)),
        );
        rpc.await.unwrap();
        timeout(Duration::from_secs(5), async {
            while !acceptor.accept_leases.is_empty()
                || acceptor.pollers.report()[0].connections != 1
                || initiator.pollers.report()[0].connections != 1
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a losing QP or its reservation was retained");
        wait_for_stripes(&ctx, &server, 1).await;
        client.discover(&ctx, &()).await.unwrap();
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn single_slot_fast_prepare_never_dials_the_other_remote() {
        use crate::rdma::RdmaService as _;

        let (server, ctx, client, mut prepares) = single_slot_with_two_remotes(1, |_| {}).await;
        let (reply, ()) = tokio::join!(client.discover(&ctx, &()), async {
            let first = next_prepare(&mut prepares).await;
            assert_ne!(first.request().target.device_name, ALIAS_NIC);
            first.release();
        });
        reply.unwrap();
        // Allow a stray 250ms failover timer to fire after the fast response.
        assert!(
            timeout(Duration::from_millis(400), prepares.recv())
                .await
                .is_err()
        );
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_open_serves_on_a_sibling_while_local_rtr_is_blocked() {
        use super::super::setup::ConnectGate;
        use crate::Client;
        use crate::rdma::RdmaService as _;

        let mut config = small_rdma_config();
        config
            .rdma
            .as_mut()
            .unwrap()
            .peers
            .connections_per_remote_nic = 2;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config)
            .unwrap()
            .with_endpoint(endpoint.clone());
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let client = Client {
            max_retries: 0,
            ..Client::default()
        };
        let mut rpc = Box::pin(client.discover(&ctx, &()));
        assert!(futures_util::poll!(&mut rpc).is_pending());

        // Both attempts are in the same cold batch. Allow the second reply
        // only once the first local QP has actually reached INIT.
        let first = next_prepare(&mut prepares).await;
        let second = next_prepare(&mut prepares).await;
        let stalled = first.request();
        let sibling = second.request();
        let (blocked, release) = ConnectGate::arm(pool, stalled.endpoint.qp_num);
        first.release();
        timeout(Duration::from_secs(5), blocked)
            .await
            .expect("the first local QP never reached RTR")
            .unwrap();
        second.release();
        timeout(Duration::from_secs(5), rpc)
            .await
            .expect("the sibling waited for the blocked local RTR")
            .unwrap();
        assert_eq!(peer.healthy_count(), 1);
        assert_eq!(
            peer.active_snapshot()[0].socket.qp_num(),
            sibling.endpoint.qp_num
        );

        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        assert!(acceptor.accept_leases.contains_key(&stalled.attempt_id));
        release
            .send(())
            .expect("the RTR gate timed out before the RPC");
        timeout(Duration::from_secs(5), async {
            while acceptor.accept_leases.contains_key(&stalled.attempt_id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("failed local RTR did not cancel its remote lease");
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_open_serves_on_the_first_verified_qp_even_when_the_first_prepare_is_last() {
        use crate::Client;
        use crate::rdma::{RdmaService as _, StripePhase};
        let mut config = small_rdma_config();
        config
            .rdma
            .as_mut()
            .unwrap()
            .peers
            .connections_per_remote_nic = 3;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config)
            .unwrap()
            .with_endpoint(endpoint.clone());
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let client = Client {
            max_retries: 0,
            ..Client::default()
        };
        // Issue an actual session RPC. All three prepares must arrive while
        // none of them has returned a server token to the initiator.
        let mut rpc = Box::pin(client.discover(&ctx, &()));
        assert!(futures_util::poll!(&mut rpc).is_pending());
        let first = next_prepare(&mut prepares).await;
        let second = next_prepare(&mut prepares).await;
        let third = next_prepare(&mut prepares).await;
        assert!(peer.active_snapshot().is_empty());
        second.release();
        timeout(Duration::from_secs(2), rpc)
            .await
            .expect("RPC waited for the other prepares")
            .unwrap();
        let session = peer.live_session().unwrap();
        assert_eq!(peer.healthy_count(), 1);
        third.release();
        wait_for_stripes(&ctx, &server, 2).await;
        first.release();
        wait_for_stripes(&ctx, &server, 3).await;
        assert!(
            peer.active_snapshot()
                .iter()
                .all(|s| Arc::ptr_eq(&session, &s.socket.session) && s.socket.is_active())
        );
        let report = server.state().rdma_path_report().await.unwrap();
        assert!(report.paths.iter().all(|path| {
            path.session_id == report.paths[0].session_id && path.phase == StripePhase::Active
        }));
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn retry_restores_all_remote_routes_except_full_local_devices() {
        let config = small_rdma_config();
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut plan = pool.prepare_connect_plan(&peer, &ctx.state).await.unwrap();
        let first = plan.candidates[0].clone();
        let remote = first.path.remote.device.clone();
        plan.candidates = (0..3)
            .map(|index| {
                let mut pair = first.clone();
                pair.local_device_index = index;
                pair.path.local.device = format!("local-{index}");
                pair
            })
            .collect();
        let mut timers = super::RetryState::default();
        let mut retries = super::RemoteRetries::new(&mut plan, HashSet::new());
        let local = plan.candidates[1].clone();
        retries.failed(
            pool,
            &mut timers,
            &mut plan,
            &first,
            &PathFailure::PrepareOverloaded(ErrorKind::Overloaded.into()),
        );
        assert!(plan.candidates.is_empty());
        retries.failed(
            pool,
            &mut timers,
            &mut plan,
            &local,
            &PathFailure::DeviceFull(ErrorKind::Overloaded.into()),
        );
        timers.remotes.get_mut(&remote).unwrap().retry_at = Instant::now();
        retries.resume_ready(&timers, &mut plan);
        let devices: Vec<_> = plan
            .candidates
            .iter()
            .map(|c| c.local_device_index)
            .collect();
        assert_eq!(devices, [0, 2]);
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn a_newly_exhausted_remote_recovers_before_an_unrelated_prepare_finishes() {
        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_remote_nic = 1;
        peers.preconnect_max_per_peer = 2;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let (peer, _activity) = pool
            .acquire_peer(&endpoint, Default::default(), state)
            .unwrap();
        let other_qos = crate::RdmaQos {
            service_level: 1,
            traffic_class: 0,
        };
        let other = || pool.acquire_peer(&endpoint, other_qos, state);
        let mut guard = peer.controller.pass.lock().await;
        // Both labels use real QPs on the fixture's one physical pair.
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let first = plan.candidates[0].clone();
        let mut second = first.clone();
        second.path.remote.device = "second".into();
        plan.candidates = vec![first, second];

        let (result, ()) = tokio::join!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan.clone()),
            async {
                let held = next_prepare(&mut prepares).await;
                let mut rejected = next_prepare(&mut prepares).await;
                let start = Instant::now();
                rejected
                    .context
                    .send_err_rsp(ErrorKind::Overloaded.into())
                    .await;
                let retry = timeout(Duration::from_secs(2), next_prepare(&mut prepares))
                    .await
                    .expect("retry waited for the held prepare");
                assert!(retry.received_at >= start + backoff_delay(1));
                // One retry and one unpublished sibling occupy both slots.
                assert!(matches!(other(), Err(e) if e.kind == ErrorKind::Overloaded));
                retry.release();
                timeout(Duration::from_secs(2), wait_for_stripes(&ctx, &server, 1))
                    .await
                    .unwrap();
                held.release();
            }
        );
        assert!(result.unwrap());
        let active = peer.active_snapshot();
        assert_eq!(peer.healthy_count(), 2);
        assert_ne!(
            active[0].socket.path.remote.device,
            active[1].socket.path.remote.device
        );
        assert!(guard.remotes.is_empty());
        assert!(prepares.try_recv().is_err());

        // Discovery lost a NIC, but its published QP still owns its slot.
        plan.candidates.truncate(1);
        pool.placement_pass(&peer, state, &mut guard)
            .apply_placement(plan.clone())
            .await
            .unwrap();
        assert!(matches!(other(), Err(e) if e.kind == ErrorKind::Overloaded));
        let lost = active
            .iter()
            .find(|s| s.socket.path.remote.device == "second")
            .unwrap();
        lost.socket.set_error();
        peer.observe_losses();
        pool.placement_pass(&peer, state, &mut guard)
            .apply_placement(plan)
            .await
            .unwrap();
        assert_eq!(peer.healthy_count(), 1);
        assert!(!peer.needs_connections());
        assert!(other().is_ok());
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn a_slow_sibling_cannot_extend_the_fill_with_repeated_failures() {
        let mut config = small_rdma_config();
        config
            .rdma
            .as_mut()
            .unwrap()
            .peers
            .connections_per_remote_nic = 3;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let remote = plan.candidates[0].path.remote.device.clone();
        let reject = |mut prepare: PendingPrepare| async move {
            prepare
                .context
                .send_err_rsp(ErrorKind::Overloaded.into())
                .await;
        };
        let (result, ()) = tokio::join!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan),
            async {
                let held = next_prepare(&mut prepares).await;
                let start = Instant::now();
                for _ in 0..2 {
                    reject(next_prepare(&mut prepares).await).await;
                }
                let retry = next_prepare(&mut prepares).await;
                let sibling = next_prepare(&mut prepares).await;
                assert!(retry.received_at >= start + backoff_delay(1));
                reject(retry).await;
                reject(sibling).await;
                // The next timer expires in 200–300ms. The next controller
                // pass owns it even if the original sibling is still pending.
                assert!(
                    timeout(Duration::from_millis(400), prepares.recv())
                        .await
                        .is_err()
                );
                held.release();
            }
        );
        assert!(result.unwrap());
        assert_eq!(peer.healthy_count(), 1);
        assert_eq!(guard.remotes[&remote].failures, 2);
        assert!(peer.needs_connections());
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn a_free_handshake_slot_can_fill_the_entire_target_while_seven_are_blocked() {
        let mut config = small_rdma_config();
        config.rdma.as_mut().unwrap().peers.connections_per_peer = 10;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let avoid = HashSet::new();
        let mut acquire = Box::pin(pool.acquire_with_options(&endpoint, &avoid, None, &ctx.state));
        assert!(futures_util::poll!(&mut acquire).is_pending());
        let mut held = Vec::new();
        for _ in 0..8 {
            held.push(next_prepare(&mut prepares).await);
        }
        assert!(
            timeout(Duration::from_millis(25), prepares.recv())
                .await
                .is_err()
        );
        held.pop().unwrap().release();
        let Socket::RDMA(first) = acquire.await.unwrap() else {
            unreachable!()
        };
        let avoided = HashSet::from([first.path.remote.device.clone()]);
        let fallback = pool
            .acquire_with_options(
                &endpoint,
                &avoided,
                Some(Instant::now() + Duration::from_secs(1)),
                &ctx.state,
            )
            .await
            .unwrap();
        assert_eq!(fallback.conn_id(), Some(first.conn_id));
        for _ in 8..10 {
            timeout(Duration::from_secs(2), next_prepare(&mut prepares))
                .await
                .expect("a completed handshake did not free its window slot")
                .release();
        }
        wait_for_stripes(&ctx, &server, 3).await;
        let ordinal = peer
            .active_snapshot()
            .iter()
            .find(|s| s.socket.conn_id == first.conn_id)
            .unwrap()
            .slot;
        first.set_error();
        timeout(Duration::from_secs(2), next_prepare(&mut prepares))
            .await
            .expect("repair waited for an unrelated prepare")
            .release();
        for prepare in held.into_iter().rev() {
            prepare.release();
        }
        timeout(Duration::from_secs(3), async {
            while peer.healthy_count() != 10 || peer.needs_connections() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let entries = ctx.state.rdma_path_report().await.unwrap().paths;
        assert_eq!(entries.len(), 10);
        assert_eq!(
            entries
                .iter()
                .filter_map(|p| p.slot)
                .collect::<HashSet<_>>(),
            (0..10).collect()
        );
        assert!(peer.active_snapshot().iter().all(|s| Arc::ptr_eq(
            &s.socket.session,
            &first.session
        ) && (s.slot != ordinal
            || s.socket.conn_id != first.conn_id)));
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn a_hard_failure_preempts_an_unanswered_coverage_replacement() {
        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_remote_nic = 1;
        peers.preconnect_max_per_peer = 1;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let avoided = HashSet::new();
        let (first, ()) = tokio::join!(
            pool.placement_pass(&peer, &ctx.state, &mut guard)
                .connect_peer(&avoided),
            async {
                next_prepare(&mut prepares).await.release();
            }
        );
        let Socket::RDMA(first) = first.unwrap() else {
            unreachable!()
        };
        let mut plan = pool.prepare_connect_plan(&peer, &ctx.state).await.unwrap();
        for candidate in &mut plan.candidates {
            candidate.path.remote.device = "new-target".into();
        }
        let mut work = Box::pin(
            pool.placement_pass(&peer, &ctx.state, &mut guard)
                .apply_placement(plan),
        );
        let held = tokio::select! {
            prepare = next_prepare(&mut prepares) => prepare,
            _ = &mut work => panic!("expected a staged replacement"),
        };
        first.set_error();
        assert!(
            !timeout(Duration::from_secs(2), work)
                .await
                .expect("failure did not preempt the staged replacement")
                .unwrap()
        );
        assert!(guard.remotes.is_empty());
        assert!(peer.placement().draining.is_none());
        drop(guard);
        next_prepare(&mut prepares).await.release();
        wait_for_stripes(&ctx, &server, 1).await;
        assert_ne!(peer.live_session().unwrap().token, first.session.token);
        drop(held);
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn losing_the_only_member_restarts_a_blocked_batch_without_waiting_for_its_deadline() {
        let mut config = small_rdma_config();
        config
            .rdma
            .as_mut()
            .unwrap()
            .peers
            .connections_per_remote_nic = 2;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let avoid = HashSet::new();
        let mut acquire = Box::pin(pool.acquire_with_options(&endpoint, &avoid, None, &ctx.state));
        assert!(futures_util::poll!(&mut acquire).is_pending());
        let first = next_prepare(&mut prepares).await;
        let stale = next_prepare(&mut prepares).await;
        first.release();
        let Socket::RDMA(path) = acquire.await.unwrap() else {
            unreachable!()
        };
        assert!(peer.needs_connections());
        path.set_error();
        let first_repair = timeout(Duration::from_secs(2), next_prepare(&mut prepares))
            .await
            .expect("repair waited for the stale prepare to time out");
        let second_repair = next_prepare(&mut prepares).await;
        drop(stale);
        second_repair.release();
        first_repair.release();
        timeout(Duration::from_secs(3), async {
            while peer.healthy_count() != 2 || peer.needs_connections() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let session = peer.live_session().unwrap();
        assert_ne!(session.token, path.session.token);
        assert!(
            peer.active_snapshot()
                .iter()
                .all(|s| Arc::ptr_eq(&s.socket.session, &session))
        );
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn one_rejected_prepare_does_not_cancel_an_unanswered_sibling() {
        let mut config = small_rdma_config();
        config.rdma.as_mut().unwrap().peers.connections_per_peer = 2;
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let avoided = HashSet::new();
        let mut acquire =
            Box::pin(pool.acquire_with_options(&endpoint, &avoided, None, &ctx.state));
        assert!(futures_util::poll!(&mut acquire).is_pending());
        let mut rejected = next_prepare(&mut prepares).await;
        let sibling = next_prepare(&mut prepares).await;
        rejected
            .context
            .send_err_rsp(ErrorKind::ConnectionClosed.into())
            .await;
        sibling.release();
        // Only that original sibling can satisfy the caller. No retry has
        // been allowed through the prepare gate yet.
        timeout(Duration::from_secs(2), acquire)
            .await
            .unwrap()
            .unwrap();
        next_prepare(&mut prepares).await.release();
        wait_for_stripes(&ctx, &server, 2).await;
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn a_join_to_a_retired_session_reopens_and_fills_in_one_pass() {
        check_failed_join(true).await;
    }

    #[tokio::test]
    async fn a_generic_connection_closed_during_join_preserves_the_session() {
        check_failed_join(false).await;
    }

    async fn check_failed_join(retire_session: bool) {
        let mut config = small_rdma_config();
        config.rdma.as_mut().unwrap().peers.connections_per_peer = 2;
        let router = if retire_session {
            Router::default()
        } else {
            failing_prepare_router(1, ErrorKind::ConnectionClosed)
        };
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;

        // Publish one path so filling the second slot must join its session.
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let batch = super::HandshakeBatch::new(&peer).unwrap();
        let id = super::super::next_attempt_id();
        let first = pool
            .connect_addition(&peer, state, &batch, &plan.candidates[0], id)
            .await
            .unwrap();
        let old = first.socket().clone();
        peer.admit_established(first, 0).unwrap();
        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        if retire_session {
            // No surviving sibling can report the loss. The idle initiator
            // has no outstanding work to produce a failed completion.
            acceptor.inbound_paths().next().unwrap().set_error();
            assert!(acceptor.inbound_session(old.session.token).is_none());
        }
        assert!(peer.contains_active(&old));
        let progress = pool
            .placement_pass(&peer, state, &mut guard)
            .apply_placement(plan)
            .await
            .unwrap();
        if retire_session {
            assert!(old.session.is_closed());
            assert!(guard.remotes.is_empty());
            assert!(progress);
            assert_eq!(peer.healthy_count(), 2);
            assert!(!peer.needs_connections());
            assert_ne!(peer.live_session().unwrap().token, old.session.token);
            assert_eq!(acceptor.inbound_paths().count(), 2);
        } else {
            assert!(peer.contains_active(&old));
            assert!(old.state.is_ok());
            assert!(acceptor.inbound_session(old.session.token).is_some());
        }
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn a_rejected_generation_does_not_penalize_the_replacement_nic() {
        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_remote_nic = 1;
        peers.preconnect_max_per_peer = 1;
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        pool.placement_pass(&peer, state, &mut guard)
            .apply_placement(plan.clone())
            .await
            .unwrap();
        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        acceptor.inbound_paths().next().unwrap().retire_from_peer();

        // A change in the advertised NICs calls for replacement at the cap.
        for pair in &mut plan.candidates {
            pair.path.remote.device = "replacement".into();
        }
        assert!(
            !pool
                .placement_pass(&peer, state, &mut guard)
                .apply_placement(plan)
                .await
                .unwrap()
        );
        assert!(guard.remotes.is_empty());
        assert!(peer.live_session().is_none() && peer.needs_connections());
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn a_rejected_opening_batch_gets_only_one_fresh_generation_per_pass() {
        let config = small_rdma_config();
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let avoided = HashSet::new();
        let reject = |mut prepare: PendingPrepare| async move {
            prepare
                .context
                .send_err_rsp(ErrorKind::ConnectionClosed.into())
                .await;
        };
        // No session has been published. A prepare rejection can mean the
        // server's last lease expired while another route was being tried.
        let (result, ()) = tokio::join!(
            pool.placement_pass(&peer, state, &mut guard)
                .connect_peer(&avoided),
            async {
                reject(next_prepare(&mut prepares).await).await;
                reject(next_prepare(&mut prepares).await).await;
            }
        );
        assert_eq!(result.unwrap_err().kind, ErrorKind::ConnectionClosed);
        assert!(prepares.try_recv().is_err());
        assert!(guard.group_retry_at().is_some());
        // Simulate a fresh pass after both the group and NIC delays.
        assert!(!guard.remotes.is_empty());
        *guard = Default::default();
        let (result, ()) = tokio::join!(
            pool.placement_pass(&peer, state, &mut guard)
                .connect_peer(&avoided),
            async {
                reject(next_prepare(&mut prepares).await).await;
                next_prepare(&mut prepares).await.release();
            }
        );
        assert!(result.is_ok());
        assert_eq!(peer.healthy_count(), 1);
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn the_last_path_can_recover_during_backoff_for_an_extra_connection() {
        let connection = crate::rdma::test_utils::RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let mut guard = peer.controller.pass.lock().await;
        let remote = &connection.socket.path.remote.device;
        guard.remotes.insert(
            remote.clone(),
            RetryBackoff {
                failures: 8,
                retry_at: Instant::now() + Duration::from_secs(30),
            },
        );
        let names = std::slice::from_ref(remote);
        assert!(
            guard
                .blocked_remotes(names, peer.healthy_count(), peer.fill_state())
                .contains(remote)
        );
        connection.socket.set_error();
        peer.observe_losses();
        assert!(
            guard
                .blocked_remotes(names, peer.healthy_count(), peer.fill_state())
                .is_empty()
        );
        let replacement = timeout(
            Duration::from_secs(3),
            pool.placement_pass(&peer, state, &mut guard)
                .connect_peer(&HashSet::new()),
        )
        .await
        .expect("backoff blocked recovery")
        .unwrap();
        assert_ne!(replacement.conn_id(), Some(connection.socket.conn_id));
        assert!(guard.is_remote_ready(remote));
        drop(replacement);
        drop(guard);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn a_single_local_nic_can_cover_two_remote_nics_and_isolate_their_backoff() {
        let mut config = small_rdma_config();
        config
            .rdma
            .as_mut()
            .unwrap()
            .peers
            .connections_per_remote_nic = 1;
        let mut router = Router::default();
        let calls = Arc::new(AtomicUsize::new(0));
        router.wrap_method("RdmaService/activate_path", move |original| {
            Box::new(move |mut ctx, payload| {
                if calls.fetch_add(1, Ordering::SeqCst) == 2 {
                    tokio::spawn(async move { ctx.send_err_rsp(ErrorKind::Timeout.into()).await });
                    return Ok(());
                }
                original(ctx, payload)
            })
        });
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;

        // Keep both real QPs on the available RXE/physical pair. Only the
        // remote labels provided to the placement policy differ.
        let plan = || async {
            let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
            let original = plan.candidates[0].clone();
            let mut second = original.clone();
            second.path.remote.device = "second".into();
            plan.candidates = vec![original, second];
            plan
        };
        assert!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan().await)
                .await
                .unwrap()
        );
        let live = peer.active_snapshot();
        assert_eq!(live.len(), 2);
        assert_eq!(live[0].socket.path.local, live[1].socket.path.local);
        assert_ne!(live[0].socket.path.remote, live[1].socket.path.remote);
        let failed = live
            .iter()
            .find(|s| s.socket.path.remote.device == "second")
            .unwrap();
        failed.socket.set_error();
        peer.observe_losses();
        assert!(peer.controller.blacklist.lock().unwrap().is_empty());
        let start = Instant::now();
        assert!(
            !pool
                .placement_pass(&peer, state, &mut guard)
                .apply_placement(plan().await)
                .await
                .unwrap()
        );
        assert!(peer.needs_connections());
        // A timeout during activation penalizes the attempted pair, even
        // though the QP delivered a response carrying that error.
        {
            let blacklist = peer.controller.blacklist.lock().unwrap();
            assert!(guard.group.is_none());
            assert_eq!(guard.remotes["second"].failures, 1);
            assert!(guard.remotes["second"].retry_at >= start + backoff_delay(1));
            let key = super::RdmaSocketPool::path_key(&failed.socket.path);
            assert!(blacklist.contains_key(&key));
        }
        assert_eq!(peer.healthy_count(), 1);
        guard.remote_succeeded("second");
        assert!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan().await)
                .await
                .unwrap()
        );
        assert_eq!(peer.healthy_count(), 2);
        assert!(!peer.needs_connections());
        assert!(peer.active_snapshot().iter().all(|s| {
            Arc::ptr_eq(&s.socket.session, &failed.socket.session)
                && s.socket.conn_id != failed.socket.conn_id
        }));
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn cancelled_or_expired_waiters_leave_the_shared_handshake_running() {
        let config = small_rdma_config();
        let (router, mut prepares) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let avoided = HashSet::new();

        let mut first = Box::pin(pool.acquire_with_options(&endpoint, &avoided, None, &ctx.state));
        assert!(futures_util::poll!(&mut first).is_pending());
        let prepare = next_prepare(&mut prepares).await;
        drop(first);
        let expired = pool
            .acquire_with_options(
                &endpoint,
                &avoided,
                Some(Instant::now() + Duration::from_millis(20)),
                &ctx.state,
            )
            .await;
        assert_eq!(expired.unwrap_err().kind, ErrorKind::Timeout);
        // No waiter owns the transaction at this point. Its remote lease and
        // local QP must still be committed even if no further traffic arrives.
        prepare.release();
        wait_for_stripes(&ctx, &server, 1).await;
        let Socket::RDMA(path) = pool.try_acquire(&endpoint, &avoided).unwrap() else {
            unreachable!()
        };
        assert!(path.is_active());

        // Cancel a foreground acquisition racing the loss of the last QP.
        path.set_error();
        let mut racing = Box::pin(pool.acquire_with_options(&endpoint, &avoided, None, &ctx.state));
        assert!(futures_util::poll!(&mut racing).is_pending());
        drop(racing);
        next_prepare(&mut prepares).await.release();
        // This fault is local. The old remote QP can remain healthy until
        // its own provider detects the loss of the last peer path.
        timeout(Duration::from_secs(5), async {
            while healthy_qps(&ctx.state, RdmaConnDirection::Outbound).await != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("controller did not restore the cancelled acquisition");
        assert_ne!(
            pool.try_acquire(&endpoint, &avoided).unwrap().conn_id(),
            Some(path.conn_id)
        );
        assert!(prepares.try_recv().is_err());
        ctx.state.socket_pool.stop();
        server.stop();
        timeout(Duration::from_secs(5), async {
            tokio::join!(ctx.state.socket_pool.join(), server.join());
        })
        .await
        .unwrap();
    }

    async fn assert_reconcile_yields_to_foreground(periodic: bool) {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.connections_per_peer = 1;
        rdma.peers.connections_per_remote_nic = 4;
        rdma.peers.preconnect_max_per_peer = 4;
        assert_eq!(rdma.maintenance.interval_ms, 0);
        assert_eq!(rdma.probe.interval_ms, 0);

        let (router, mut requests) = gated_router();
        let server = Server::create(router, &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [address]).unwrap();
        let context = Context::create(&config).unwrap();
        let pool = context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        if periodic {
            pool.schedule_maintenance(&peer, &context.state, false);
        } else {
            pool.schedule_reconcile(&peer, &context.state);
        }

        let first = next_prepare(&mut requests).await;
        assert!(peer.active_snapshot().is_empty());

        // Poll the actual acquire path while the first background handshake holds
        // the lock. This queues the foreground waiter before the next action.
        let avoided = HashSet::new();
        let mut foreground = std::pin::pin!(pool.acquire_with_options(
            &endpoint,
            &avoided,
            Some(std::time::Instant::now() + Duration::from_secs(5)),
            &context.state,
        ));
        assert!(futures_util::poll!(foreground.as_mut()).is_pending());
        first.release();

        // The controller keeps the writer lock. Publication alone must wake
        // this foreground acquisition before the remaining prepares finish.
        let socket = timeout(Duration::from_secs(2), foreground.as_mut())
            .await
            .expect("foreground acquisition waited for the entire reconciliation pass")
            .unwrap();
        assert!(matches!(socket, Socket::RDMA(_)));
        assert_eq!(peer.active_snapshot().len(), 1);

        for _ in 1..4 {
            next_prepare(&mut requests).await.release();
        }
        timeout(Duration::from_secs(10), async {
            loop {
                let stripes = peer.active_snapshot();
                if stripes.len() == 4 && stripes.iter().all(|stripe| stripe.socket.state.is_ok()) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("yielding reconciliation did not finish coverage with maintenance disabled");
        drop(requests);
        context.state.socket_pool.stop();
        server.stop();
        timeout(Duration::from_secs(5), async {
            tokio::join!(context.state.socket_pool.join(), server.join());
        })
        .await
        .expect("reconciliation left shutdown waiting for a held prepare request");
        assert_eq!(context.state.waiter.pending_count(), 0);
        assert_eq!(server.state().waiter.pending_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scheduled_reconcile_yields_to_foreground_and_finishes_without_maintenance() {
        assert_reconcile_yields_to_foreground(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn periodic_reconcile_yields_to_foreground_between_connections() {
        assert_reconcile_yields_to_foreground(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_background_fill_recovers_without_probes_or_maintenance() {
        assert_failed_fill_recovers(0).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_background_fill_recovers_with_health_probes() {
        assert_failed_fill_recovers(50).await;
    }

    async fn assert_failed_fill_recovers(probe_interval_ms: u64) {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.connections_per_peer = 2;
        rdma.peers.preconnect_max_per_peer = 2;
        rdma.probe.interval_ms = probe_interval_ms;
        rdma.probe.timeout_ms = 2_000;
        rdma.probe.max_consecutive_timeouts = 3;
        assert_eq!(rdma.maintenance.interval_ms, 0);
        assert_eq!(rdma.peers.connections_per_remote_nic, 0);

        // The second prepare request (the first background fill) fails; every
        // later request is served normally.
        let server =
            Server::create(failing_prepare_router(1, ErrorKind::Overloaded), &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [address]).unwrap();
        let context = Context::create(&config)
            .unwrap()
            .with_endpoint(endpoint.clone());
        let pool = context.state.socket_pool.rdma_pool().unwrap();

        // A sibling prepare fails without revoking the successful one.
        let socket = timeout(
            Duration::from_secs(10),
            pool.acquire_with_options(&endpoint, &HashSet::new(), None, &context.state),
        )
        .await
        .expect("first acquisition timed out")
        .unwrap();
        assert!(matches!(socket, Socket::RDMA(_)));
        let peer = pool.peer(&endpoint);
        assert_eq!(peer.active_snapshot().len(), 1);

        // No additional foreground acquisition should be necessary.
        wait_for_stripes(&context, &server, 2).await;
        assert_eq!(peer.active_snapshot().len(), 2);
        assert!(!peer.needs_connections());

        drop(socket);
        context.state.socket_pool.stop();
        server.stop();
        timeout(Duration::from_secs(5), async {
            tokio::join!(context.state.socket_pool.join(), server.join());
        })
        .await
        .expect("recovery test left shutdown waiting");
        assert_eq!(context.state.waiter.pending_count(), 0);
        assert_eq!(server.state().waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn coverage_tries_a_smaller_reservation_on_the_same_device() {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.polling.device_cq_len = 16;
        rdma.peers.connections_per_remote_nic = 1;
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let small = plan.candidates[0].clone();
        let mut large = small.clone();
        // The first remote needs 40 CQEs, more than even a CQ rounded up to
        // 31 entries. The second remote can use the same local CQ with 16.
        large.path.remote.device = "large".into();
        large.config.recv_queue_len = 16;
        large.config.qp.max_send_wr = 16;
        plan.candidates = vec![large, small.clone()];
        assert!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan)
                .await
                .unwrap()
        );
        let live = peer.active_snapshot();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].socket.path, small.path);
        assert!(peer.needs_connections());
        assert!(guard.remotes.is_empty());
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn target_fill_skips_blocked_remotes_and_waits_when_all_are_blocked() {
        let config = small_rdma_config();
        let server = Server::create(Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let context = Context::create(&config).unwrap();
        let state = &context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&endpoint);
        let mut guard = peer.controller.pass.lock().await;
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let mut blocked = plan.candidates[0].clone();
        blocked.path.same_connectivity_domain = true;
        let retry_at = Instant::now() + Duration::from_secs(60);
        guard.remotes.insert(
            blocked.path.remote.device.clone(),
            RetryBackoff {
                failures: 1,
                retry_at,
            },
        );
        plan.candidates = vec![blocked.clone()];
        assert!(
            !pool
                .placement_pass(&peer, state, &mut guard)
                .apply_placement(plan)
                .await
                .unwrap()
        );
        assert!(peer.active_snapshot().is_empty());
        assert_eq!(guard.retry_at(), Some(retry_at));

        // A group timer may expire ahead of the independently jittered
        // NIC delay. The controller must launch a real retry in that case.
        guard.group = Some(RetryBackoff {
            failures: 1,
            retry_at: Instant::now(),
        });
        assert!(
            guard
                .blocked_remotes(
                    std::slice::from_ref(&blocked.path.remote.device),
                    peer.healthy_count(),
                    peer.fill_state()
                )
                .is_empty()
        );

        // An unblocked remote must win even when it loses the subnet tie-break.
        let mut plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let mut available = blocked.clone();
        available.path.remote.device = "available".into();
        available.path.same_connectivity_domain = false;
        plan.candidates = vec![blocked, available.clone()];
        assert!(
            pool.placement_pass(&peer, state, &mut guard)
                .apply_placement(plan)
                .await
                .unwrap()
        );
        let live = peer.active_snapshot();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].socket.path, available.path);
        drop(guard);
        state.socket_pool.stop();
        server.stop();
        tokio::join!(state.socket_pool.join(), server.join());
    }
}
