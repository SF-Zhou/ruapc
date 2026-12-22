//! Acceptor bootstrap, activation leases and generation-scoped drain notices.

use std::{
    sync::atomic::Ordering,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use super::super::{
    ConnectionLease, PrepareConnectionRequest, PrepareConnectionResponse, RdmaConnectionLimits,
    RdmaNicInfo, RdmaPathInfo, RdmaPeerAdvertisement, RdmaSession, StripePhase,
};
use super::super::{endpoint::SessionRequest, rdma_service::DrainPathRequest};
use super::placement::gid_ip;
use super::{RdmaSocket, RdmaSocketPool};
use crate::{Error, ErrorKind, Result, State};

/// Parallel opens can race before registration of the first member. Once a
/// lease has been issued, further opens in this batch need a live anchor
/// just like joins. A handler retaining a closed session cannot revive it.
pub(super) struct OpenBatch {
    session: Weak<RdmaSession>,
    expires_at: Instant,
    issued: bool,
}

/// A prepared path keeps its lease until the explicit activation RPC.
pub(super) struct AcceptLease {
    socket: Weak<RdmaSocket>,
    accepted_connection_id: u64,
    expires_at: Instant,
}

impl AcceptLease {
    fn matches(&self, lease: &ConnectionLease) -> bool {
        self.accepted_connection_id == lease.accepted_connection_id
    }

    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at <= now
    }

    /// Closes the never-activated connection.
    fn expire(&self, attempt_id: u64) {
        if let Some(socket) = self.socket.upgrade() {
            tracing::warn!(
                attempt_id,
                conn_id = self.accepted_connection_id,
                local_qp = socket.queue_pair.qp_num(),
                path = ?socket.path,
                "RDMA accept lease expired before activation"
            );
            socket.set_error();
        }
    }
}

impl RdmaSocketPool {
    fn new_session(state: &Arc<State>, batch_id: [u64; 2]) -> Result<Arc<RdmaSession>> {
        let random = || {
            getrandom::u64().map_err(|err| {
                Error::new(
                    ErrorKind::ConnectionClosed,
                    format!("cannot allocate RDMA session token: {err}"),
                )
            })
        };
        loop {
            let token = [random()?, random()?];
            if token != [0; 2] && token != batch_id {
                return Ok(RdmaSession::new(token, Arc::downgrade(&state.waiter)));
            }
        }
    }

    /// A prepare can race the first member's data-plane activation: the
    /// initiator already has its token and may be preconnecting more QPs.
    /// Only sockets accepted by this pool can introduce another member.
    fn accept_session(
        &self,
        request: SessionRequest,
        state: &Arc<State>,
    ) -> Result<Arc<RdmaSession>> {
        match request {
            SessionRequest::OpenBatch(id) => {
                if id == [0; 2] {
                    return Err(Error::new(
                        ErrorKind::InvalidArgument,
                        "zero RDMA open batch ID".into(),
                    ));
                }
                // Even if every QP fails setup, reclaim the batch entry.
                self.ensure_accept_lease_sweeper(state);
                let entry = self.open_batches.entry(id);
                if let dashmap::mapref::entry::Entry::Occupied(batch) = &entry
                    && batch.get().expires_at > Instant::now()
                    && let Some(session) = batch.get().session.upgrade()
                {
                    if batch.get().issued {
                        self.join_session(&self.inbound.lock().unwrap(), session.token)?;
                    }
                    return Ok(session);
                }
                let session = Self::new_session(state, id)?;
                entry.insert(OpenBatch {
                    session: Arc::downgrade(&session),
                    expires_at: Instant::now() + self.accept_lease_duration(),
                    issued: false,
                });
                Ok(session)
            }
            SessionRequest::Join(token) => self.join_session(&self.inbound.lock().unwrap(), token),
        }
    }

    fn join_session(
        &self,
        inbound: &[Weak<RdmaSocket>],
        token: [u64; 2],
    ) -> Result<Arc<RdmaSession>> {
        inbound
            .iter()
            .filter_map(Weak::upgrade)
            .find(|socket| {
                if socket.session.token != token || !socket.state.is_ok() {
                    return false;
                }
                // Activation releases sends before removing the lease under the
                // same map lock. Draining an activated QP still permits a join.
                match socket.accept_lease_id() {
                    Some(id) => {
                        self.accept_leases.get(&id).is_some_and(|lease| {
                            lease.accepted_connection_id == socket.conn_id
                                && !lease.is_expired(Instant::now())
                        }) || socket.accept_lease_id().is_none() && socket.sends_released()
                    }
                    None => socket.sends_released(),
                }
            })
            .map(|socket| socket.session.clone())
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ConnectionClosed,
                    "unknown or closed RDMA session".into(),
                )
            })
    }

    pub(crate) fn rdma_peer_advertisement(&self) -> Result<RdmaPeerAdvertisement> {
        Ok(RdmaPeerAdvertisement::from_devices(
            &self.devices,
            &self.config,
            &self.conn_counts,
        ))
    }

    fn accept_lease_duration(&self) -> Duration {
        Duration::from_millis(self.config.peers.connect_lease_ms)
    }

    pub(crate) fn rdma_prepare_connection(
        &self,
        request: &PrepareConnectionRequest,
        state: &Arc<State>,
    ) -> Result<PrepareConnectionResponse> {
        let span = tracing::debug_span!(
            "rdma.accept.prepare",
            attempt_id = request.attempt_id,
            local_device = %request.target.device_name,
            local_port = request.target.port_num,
            local_gid_index = request.target.gid_index,
            remote_device = %request.source_device,
            remote_qp = request.endpoint.qp_num,
        );
        let _entered = span.enter();
        let started = Instant::now();
        self.prepare_accepted_connection(request, state).map_err(|err| {
            tracing::warn!(error = %err, elapsed_ms = started.elapsed().as_millis(), "RDMA accept preparation failed");
            Error::new(
                err.kind,
                format!(
                    "RDMA accept prepare attempt {} on {}:{}/{} from {} QP {}: {}",
                    request.attempt_id,
                    request.target.device_name,
                    request.target.port_num,
                    request.target.gid_index,
                    request.source_device,
                    request.endpoint.qp_num,
                    err.msg,
                ),
            )
        })
    }

    fn prepare_accepted_connection(
        &self,
        request: &PrepareConnectionRequest,
        state: &Arc<State>,
    ) -> Result<PrepareConnectionResponse> {
        if request.attempt_id == 0 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA bootstrap attempt id must be non-zero".into(),
            ));
        }
        request.endpoint.validate()?;
        request.limits.validate()?;
        let now = Instant::now();
        if let dashmap::mapref::entry::Entry::Occupied(entry) =
            self.accept_leases.entry(request.attempt_id)
        {
            if !entry.get().is_expired(now) && entry.get().socket.strong_count() > 0 {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!(
                        "duplicate RDMA bootstrap attempt id {} (accepted connection {})",
                        request.attempt_id,
                        entry.get().accepted_connection_id,
                    ),
                ));
            }
            let (_, expired) = entry.remove_entry();
            expired.expire(request.attempt_id);
        }

        let session = self.accept_session(request.session, state)?;
        let (device_index, device) = self.find_device_by_name(&request.target)?;
        let config = self
            .resolve_connection_config(device, request.limits, request.traffic_class)
            .map_err(|err| super::setup::at_stage("negotiate limits", err))?;
        let local = self.prepare_local_connection(device_index, &request.target, config)?;
        local.connect(self, &request.endpoint)?;
        let local_endpoint = local.endpoint;
        let limits = RdmaConnectionLimits::from(local.config);
        let path = RdmaPathInfo {
            local: RdmaNicInfo {
                device: request.target.device_name.clone(),
                port_num: local_endpoint.port_num,
                gid_index: local_endpoint.gid_index,
                ip: gid_ip(&local_endpoint.gid),
            },
            remote: RdmaNicInfo {
                device: request.source_device.clone(),
                port_num: request.endpoint.port_num,
                gid_index: request.endpoint.gid_index,
                ip: gid_ip(&request.endpoint.gid),
            },
            same_connectivity_domain: request.same_connectivity_domain,
        };
        let socket = local.register(
            self,
            state,
            path,
            request.endpoint.registration_domain,
            session,
            None,
        )?;
        let lease = ConnectionLease {
            attempt_id: request.attempt_id,
            accepted_connection_id: socket.conn_id,
        };
        self.issue_lease(request.session, request.attempt_id, &socket)
            .inspect_err(|_| socket.set_error())?;
        self.ensure_accept_lease_sweeper(state);
        self.ensure_maintenance_task(state);
        self.ensure_probe_task(state);
        tracing::debug!(
            conn_id = socket.conn_id,
            session_id = socket.session.conn_id,
            local_qp = socket.queue_pair.qp_num(),
            lease_ms = self.config.peers.connect_lease_ms,
            limits = ?limits,
            "RDMA connection prepared; awaiting data-plane activation"
        );
        Ok(PrepareConnectionResponse {
            session_token: socket.session.token,
            endpoint: local_endpoint,
            lease,
            limits,
        })
    }

    /// Lock order is batch, inbound, then lease. Setup runs outside these
    /// locks and can outlive a batch or its introducing member. Check again
    /// here so two uncommitted members cannot introduce one another.
    fn issue_lease(
        &self,
        request: SessionRequest,
        attempt_id: u64,
        socket: &Arc<RdmaSocket>,
    ) -> Result<()> {
        let mut opening = match request {
            SessionRequest::OpenBatch(id) => Some(
                self.open_batches
                    .get_mut(&id)
                    .ok_or(ErrorKind::ConnectionClosed)?,
            ),
            _ => None,
        };
        let mut inbound = self.inbound.lock().unwrap();
        if !socket.state.is_ok()
            || opening.as_ref().is_some_and(|batch| {
                batch.expires_at <= Instant::now()
                    || batch.session.as_ptr() != Arc::as_ptr(&socket.session)
            })
        {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        if opening.as_ref().is_none_or(|batch| batch.issued) {
            self.join_session(&inbound, socket.session.token)?;
        }
        let dashmap::mapref::entry::Entry::Vacant(entry) = self.accept_leases.entry(attempt_id)
        else {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("duplicate RDMA bootstrap attempt id {attempt_id}"),
            ));
        };
        entry.insert(AcceptLease {
            socket: Arc::downgrade(socket),
            accepted_connection_id: socket.conn_id,
            expires_at: Instant::now() + self.accept_lease_duration(),
        });
        socket.set_accept_lease(attempt_id);
        inbound.retain(|conn| conn.strong_count() > 0);
        inbound.push(Arc::downgrade(socket));
        if let Some(batch) = &mut opening {
            batch.issued = true;
        }
        Ok(())
    }

    pub(crate) fn rdma_cancel_connection(&self, requested: &ConnectionLease) {
        if let Some((_, lease)) = self
            .accept_leases
            .remove_if(&requested.attempt_id, |_, active| active.matches(requested))
        {
            tracing::debug!(
                attempt_id = requested.attempt_id,
                conn_id = requested.accepted_connection_id,
                "RDMA accepted connection cancelled"
            );
            if let Some(socket) = lease.socket.upgrade() {
                socket.set_error();
            }
        } else {
            tracing::trace!(
                attempt_id = requested.attempt_id,
                conn_id = requested.accepted_connection_id,
                "RDMA cancellation ignored: no matching connection lease"
            );
        }
    }

    /// Authorizes this receive against its live lease. A staged probe can
    /// release physical sends while retaining the lease. Only completed
    /// activation clears the socket's lease ID before removing the entry.
    pub(crate) fn rdma_receive_observed(&self, attempt_id: u64, socket: &Arc<RdmaSocket>) -> bool {
        let already_activated = || socket.accept_lease_id().is_none() && socket.sends_released();
        let dashmap::mapref::entry::Entry::Occupied(entry) = self.accept_leases.entry(attempt_id)
        else {
            return already_activated();
        };
        let lease = entry.get();
        if lease.socket.as_ptr() != Arc::as_ptr(socket) {
            return already_activated();
        }
        if lease.is_expired(Instant::now()) {
            entry.remove().expire(attempt_id);
            return false;
        }
        socket.release_sends();
        true
    }

    pub(crate) fn activate_candidate(&self, socket: &Arc<RdmaSocket>) -> Result<()> {
        let Some(id) = socket.accept_lease_id() else {
            return if socket.is_active() && socket.state.is_ok() {
                Ok(())
            } else {
                Err(ErrorKind::ConnectionClosed.into())
            };
        };
        let dashmap::mapref::entry::Entry::Occupied(entry) = self.accept_leases.entry(id) else {
            return Err(ErrorKind::ConnectionClosed.into());
        };
        let lease = entry.get();
        if !lease.socket.ptr_eq(&Arc::downgrade(socket)) {
            return Err(ErrorKind::InvalidArgument.into());
        }
        if lease.is_expired(Instant::now()) {
            entry.remove().expire(id);
            return Err(ErrorKind::ConnectionClosed.into());
        }
        if !socket.state.is_ok() || socket.phase() != StripePhase::Prepared {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        socket.activate_accepted();
        entry.remove();
        tracing::debug!(
            attempt_id = id,
            conn_id = socket.conn_id,
            "RDMA accepted connection activated after verification"
        );
        Ok(())
    }

    /// A bootstrap notice names an inbound path in exactly one generation.
    /// A late or duplicate notice cannot affect a replacement or extend its timer.
    pub(crate) fn drain_accepted(&self, notice: &DrainPathRequest) -> Result<()> {
        if notice.session_token == [0; 2] || notice.accepted_id == 0 {
            return Err(ErrorKind::InvalidArgument.into());
        }
        let socket = self
            .inbound
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .find(|s| {
                s.accepted_id == notice.accepted_id && s.session.token == notice.session_token
            });
        let Some(socket) = socket else { return Ok(()) };
        if !socket.state.is_ok() {
            return Ok(());
        }
        let grace = notice
            .grace_ms
            .min(self.config.maintenance.drain_timeout_ms);
        if let Some(id) = socket.accept_lease_id() {
            // Only a verified and activated path can enter a grace period.
            if grace != 0 {
                return Err(Error::new(
                    ErrorKind::NotConnected,
                    "RDMA graceful drain requires an activated path".into(),
                ));
            }
            // Zero-grace rollback can race activation. Remove the matching
            // lease under the same map lock used by both activation paths,
            // so a later receive cannot release sends on the retiring QP.
            self.accept_leases.remove_if(&id, |_, lease| {
                lease.socket.as_ptr() == Arc::as_ptr(&socket)
            });
        }
        if !socket.mark_draining() {
            return Ok(());
        }
        if grace == 0 {
            socket.retire_from_peer();
        } else {
            let until = tokio::time::Instant::now() + Duration::from_millis(grace);
            let path = Arc::downgrade(&socket);
            self.task_supervisor.handle().try_spawn(async move {
                tokio::time::sleep_until(until).await;
                if let Some(socket) = path.upgrade() {
                    socket.retire_from_peer();
                }
            });
        }
        Ok(())
    }

    fn sweep_accept_leases(&self, now: Instant) {
        self.open_batches
            .retain(|_, batch| batch.expires_at > now && batch.session.strong_count() > 0);
        self.accept_leases.retain(|attempt_id, lease| {
            if lease.socket.strong_count() == 0 {
                return false;
            }
            if !lease.is_expired(now) {
                return true;
            }
            lease.expire(*attempt_id);
            false
        });
    }

    fn ensure_accept_lease_sweeper(&self, state: &Arc<State>) {
        if self.lease_sweeper_started.swap(true, Ordering::Relaxed) {
            return;
        }
        let interval =
            Duration::from_millis((self.config.peers.connect_lease_ms / 4).clamp(100, 1_000));
        let weak_state = Arc::downgrade(state);
        if self
            .task_supervisor
            .handle()
            .try_spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(state) = weak_state.upgrade() else {
                        break;
                    };
                    let Some(pool) = state.socket_pool.rdma_pool() else {
                        break;
                    };
                    pool.sweep_accept_leases(Instant::now());
                }
            })
            .is_none()
        {
            self.lease_sweeper_started.store(false, Ordering::Relaxed);
            tracing::debug!("RDMA accept lease sweeper did not start: pool is stopping");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Context, SocketPoolConfig, rdma::test_utils::RdmaConnection};

    const LEASE_DURATION: Duration = Duration::from_secs(30);

    fn pending_lease(now: Instant) -> AcceptLease {
        AcceptLease {
            socket: Weak::new(),
            accepted_connection_id: 7,
            expires_at: now + LEASE_DURATION,
        }
    }

    fn make_pool() -> RdmaSocketPool {
        // Lease bookkeeping has no hardware dependency.
        let devices = Arc::from([]);
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build();
        RdmaSocketPool::new(
            devices,
            buffer_pool,
            super::super::super::RdmaSocketPoolConfig::default(),
        )
        .unwrap()
    }

    fn inbound_for(pool: &RdmaSocketPool, outbound: &RdmaSocket) -> Arc<RdmaSocket> {
        pool.inbound
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .find(|s| s.conn_id == outbound.accepted_id)
            .unwrap()
    }

    fn opening_for(pool: &RdmaSocketPool, session: &Arc<RdmaSession>) -> SessionRequest {
        let entry = pool
            .open_batches
            .iter()
            .find(|batch| batch.session.as_ptr() == Arc::as_ptr(session))
            .unwrap();
        SessionRequest::OpenBatch(*entry.key())
    }

    #[tokio::test]
    async fn open_issues_a_new_generation_and_join_requires_a_live_inbound_member() {
        let pool = make_pool();
        let ctx = Context::create(&SocketPoolConfig {
            rdma: None,
            ..Default::default()
        })
        .unwrap();
        let first = pool
            .accept_session(SessionRequest::OpenBatch([11, 22]), &ctx.state)
            .unwrap();
        let second = pool
            .accept_session(SessionRequest::OpenBatch([33, 44]), &ctx.state)
            .unwrap();
        assert_ne!(first.token, [0; 2]);
        assert_ne!(first.token, second.token);
        assert_ne!(first.conn_id, second.conn_id);
        for token in [[0; 2], first.token, second.token] {
            let err = pool
                .accept_session(SessionRequest::Join(token), &ctx.state)
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::ConnectionClosed);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parallel_opens_share_a_temporary_batch_but_cannot_authorize_joins() {
        let pool = Arc::new(make_pool());
        let ctx = Context::create(&SocketPoolConfig {
            rdma: None,
            ..Default::default()
        })
        .unwrap();
        let id = [111, 222];
        let request = SessionRequest::OpenBatch(id);
        let invalid = pool
            .accept_session(SessionRequest::OpenBatch([0; 2]), &ctx.state)
            .unwrap_err();
        assert_eq!(invalid.kind, ErrorKind::InvalidArgument);

        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut calls = Vec::new();
        for _ in 0..8 {
            let pool = pool.clone();
            let state = ctx.state.clone();
            let barrier = barrier.clone();
            calls.push(tokio::spawn(async move {
                barrier.wait().await;
                pool.accept_session(request, &state).unwrap()
            }));
        }
        let first = calls.pop().unwrap().await.unwrap();
        for call in calls {
            let other = call.await.unwrap();
            assert!(Arc::ptr_eq(&first, &other));
        }
        assert_ne!(first.token, [0; 2]);
        assert_ne!(first.token, id);
        for token in [id, first.token] {
            assert_eq!(
                pool.accept_session(SessionRequest::Join(token), &ctx.state)
                    .unwrap_err()
                    .kind,
                ErrorKind::ConnectionClosed
            );
        }

        let other = pool
            .accept_session(SessionRequest::OpenBatch([333, 444]), &ctx.state)
            .unwrap();
        assert_ne!(first.token, other.token);
        drop(other);
        pool.sweep_accept_leases(Instant::now());
        assert_eq!(pool.open_batches.len(), 1);
        pool.sweep_accept_leases(Instant::now() + pool.accept_lease_duration());
        assert!(pool.open_batches.is_empty());
        let fresh = pool.accept_session(request, &ctx.state).unwrap();
        assert_ne!(first.token, fresh.token);
        assert_ne!(first.conn_id, fresh.conn_id);
    }

    #[tokio::test]
    async fn first_batch_member_requires_a_physical_activation_round_trip() {
        use crate::rdma::{RdmaService as _, test_utils::small_rdma_config};
        use crate::{Endpoint, Router, Server, Socket, Transport};

        let config = small_rdma_config();
        let mut router = Router::default();
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        router.wrap_method("RdmaService/activate_path", move |_| {
            Box::new(move |ctx, _| {
                sent.send(ctx).unwrap();
                Ok(())
            })
        });
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let client = Context::create(&config).unwrap();
        let pool = client.state.socket_pool.rdma_pool().unwrap();
        let acceptor = server.state().socket_pool.rdma_pool().unwrap();
        let avoid = std::collections::HashSet::new();
        let mut acquire =
            Box::pin(pool.acquire_with_options(&endpoint, &avoid, None, &client.state));
        let mut activate = tokio::select! {
            result = &mut acquire => panic!("acquired before physical activation: {result:?}"),
            ctx = tokio::time::timeout(Duration::from_secs(5), received.recv()) => ctx.unwrap().unwrap(),
        };
        let path = activate.rdma_control_path().unwrap().clone();
        let id = path.accept_lease_id().unwrap();
        assert!(acceptor.accept_leases.contains_key(&id));
        assert!(path.sends_released());
        assert_eq!(path.phase(), StripePhase::Prepared);
        assert!(pool.try_acquire(&endpoint, &avoid).is_none());
        ().activate_path(&activate, &()).await.unwrap();
        assert!(path.is_active());
        assert!(!acceptor.accept_leases.contains_key(&id));
        assert!(futures_util::poll!(&mut acquire).is_pending());
        activate.send_rsp::<(), crate::Error>(Ok(())).await;
        let Socket::RDMA(outbound) = acquire.await.unwrap() else {
            panic!("expected an RDMA socket");
        };
        assert!(outbound.is_active() && outbound.is_path_verified());
        assert_eq!(outbound.session.token, path.session.token);
        drop((activate, path, outbound));
        client.state.socket_pool.stop();
        server.stop();
        tokio::join!(client.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn join_is_local_to_the_accepting_pool_and_expires_on_last_member_loss() {
        let connection = RdmaConnection::establish().await;
        let server = connection.server.state();
        let client = &connection.context.state;
        let acceptor = server.socket_pool.rdma_pool().unwrap();
        let initiator = client.socket_pool.rdma_pool().unwrap();
        let request = SessionRequest::Join(connection.socket.session.token);
        let session = acceptor.accept_session(request, server).unwrap();
        let batch = opening_for(acceptor, &session);
        assert!(Arc::ptr_eq(
            &session,
            &acceptor.accept_session(batch, server).unwrap()
        ));
        let inbound = acceptor.inbound.lock().unwrap()[0].upgrade().unwrap();
        assert!(Arc::ptr_eq(&inbound.session, &session));
        assert!(initiator.accept_session(request, client).is_err());
        assert_eq!(
            acceptor.path_report().await.paths[0].session_id,
            session.conn_id
        );
        assert_eq!(
            initiator.path_report().await.paths[0].session_id,
            connection.socket.session.conn_id
        );

        // The socket and session still have strong owners. Neither authorizes
        // a new prepare once the last physical member has failed.
        inbound.set_error();
        assert!(acceptor.accept_session(request, server).is_err());
        assert!(acceptor.accept_session(batch, server).is_err());
        drop(inbound);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn last_prepared_member_can_introduce_joins_only_until_its_deadline() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let initiator = state.socket_pool.rdma_pool().unwrap();
        let peer = initiator.peers.iter().next().unwrap().value().clone();
        let connect = peer.connect.lock().await;
        let plan = initiator.prepare_connect_plan(&peer, state).await.unwrap();
        let prepared = initiator
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let server = connection.server.state();
        let acceptor = server.socket_pool.rdma_pool().unwrap();
        let first = inbound_for(acceptor, &connection.socket);
        first.retire_from_peer();
        let join = SessionRequest::Join(prepared.socket.session.token);
        let batch = opening_for(acceptor, &first.session);
        assert!(acceptor.accept_session(join, server).is_ok());
        assert!(acceptor.accept_session(batch, server).is_ok());
        {
            let mut lease = acceptor
                .accept_leases
                .iter_mut()
                .find(|lease| lease.accepted_connection_id == prepared.socket.accepted_id)
                .unwrap();
            lease.expires_at = Instant::now();
        }
        let error = acceptor.accept_session(join, server).unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(acceptor.accept_session(batch, server).is_err());
        drop(prepared);
        drop(connect);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn cancellation_requires_the_matching_connection_identity() {
        let pool = make_pool();
        let attempt_id = 42;
        pool.accept_leases
            .insert(attempt_id, pending_lease(Instant::now()));
        pool.rdma_cancel_connection(&ConnectionLease {
            attempt_id,
            accepted_connection_id: 8,
        });
        assert!(pool.accept_leases.contains_key(&attempt_id));
        pool.rdma_cancel_connection(&ConnectionLease {
            attempt_id,
            accepted_connection_id: 7,
        });
        assert!(!pool.accept_leases.contains_key(&attempt_id));
    }

    #[tokio::test]
    async fn graceful_drain_waits_for_activation_but_zero_grace_revokes_the_lease() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let initiator = state.socket_pool.rdma_pool().unwrap();
        let peer = initiator.peers.iter().next().unwrap().value().clone();
        let connect = peer.connect.lock().await;
        let plan = initiator.prepare_connect_plan(&peer, state).await.unwrap();
        let prepare = || initiator.connect_stripe(&peer, state, &plan.candidates[0]);
        let acceptor = connection.server.state().socket_pool.rdma_pool().unwrap();

        // The notice arrives before the first receive on a prepared path.
        let prepared = prepare().await.unwrap();
        let path = inbound_for(acceptor, &prepared.socket);
        let id = path.accept_lease_id().unwrap();
        let notice = DrainPathRequest::for_path(&prepared.socket, 10_000);
        let err = acceptor.drain_accepted(&notice).unwrap_err();
        assert_eq!(err.kind, ErrorKind::NotConnected);
        assert_eq!(path.phase(), StripePhase::Prepared);
        assert!(!path.sends_released());
        assert!(acceptor.rdma_receive_observed(id, &path));
        assert!(!path.is_active());
        acceptor.activate_candidate(&path).unwrap();
        assert!(path.is_active());
        acceptor.drain_accepted(&notice).unwrap();
        assert_eq!(path.phase(), StripePhase::Draining);
        assert!(path.state.is_ok());

        // A staged path can already send physical controls when rollback
        // arrives. A queued receive must still fail lease authorization.
        let staged = prepare().await.unwrap();
        let candidate = inbound_for(acceptor, &staged.socket);
        let id = candidate.accept_lease_id().unwrap();
        assert!(acceptor.rdma_receive_observed(id, &candidate));
        let rollback = DrainPathRequest::for_path(&staged.socket, 0);
        acceptor.drain_accepted(&rollback).unwrap();
        assert!(!candidate.state.is_ok());
        assert!(!acceptor.accept_leases.contains_key(&id));
        assert!(!acceptor.rdma_receive_observed(id, &candidate));
        acceptor.drain_accepted(&rollback).unwrap();
        drop((candidate, staged, path, prepared, connect));
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn a_staged_receive_requires_a_live_lease_until_explicit_activation() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let initiator = state.socket_pool.rdma_pool().unwrap();
        let peer = initiator.peers.iter().next().unwrap().value().clone();
        let connect = peer.connect.lock().await;
        let plan = initiator.prepare_connect_plan(&peer, state).await.unwrap();
        let staged = initiator
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let acceptor = connection.server.state().socket_pool.rdma_pool().unwrap();
        let socket = inbound_for(acceptor, &staged.socket);
        let id = socket.accept_lease_id().unwrap();
        assert!(!acceptor.rdma_receive_observed(id.wrapping_add(1), &socket));
        assert!(acceptor.rdma_receive_observed(id, &socket));
        assert!(socket.sends_released() && !socket.is_active());
        let server = connection.server.state();
        let (msgid, response) = server.waiter.alloc(LEASE_DURATION);
        server.waiter.bind_connection(msgid, socket.session.conn_id);
        let reply = || crate::Message {
            meta: crate::MsgMeta {
                flags: crate::MsgFlags::IsRsp,
                msgid,
                ..Default::default()
            },
            ..Default::default()
        };
        let carrier = crate::Socket::RDMA(socket.clone());
        assert_eq!(
            server.handle_recv(&carrier, reply()).unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        assert!(
            server
                .waiter
                .pending_on_connection(msgid, socket.session.conn_id)
        );
        let mut offer = crate::Message {
            meta: crate::MsgMeta {
                flags: crate::MsgFlags::IsReq,
                method: "RdmaService/offer".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        offer.meta.set_rdma_binding(ruapc_wire::RdmaBinding::Path);
        assert_eq!(
            server.handle_recv(&carrier, offer).unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        // Cancellation removes the lease before closing its QP. A second CQE
        // in that interval cannot rely on the first receive's SEND permission.
        let (_, lease) = acceptor.accept_leases.remove(&id).unwrap();
        assert!(socket.state.is_ok());
        assert!(!acceptor.rdma_receive_observed(id, &socket));
        acceptor.accept_leases.insert(id, lease);
        acceptor.activate_candidate(&socket).unwrap();
        // The poller can have sampled the lease ID just before activation.
        assert!(acceptor.rdma_receive_observed(id, &socket));
        server.handle_recv(&carrier, reply()).unwrap();
        response.recv().await.unwrap();
        drop(carrier);
        drop(socket);
        drop(staged);
        drop(connect);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn leases_expire_at_their_deadline() {
        let now = Instant::now();
        let lease = pending_lease(now);
        assert!(!lease.is_expired(now));
        assert!(lease.is_expired(lease.expires_at));
    }
}
