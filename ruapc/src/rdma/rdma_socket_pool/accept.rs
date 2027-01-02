//! Acceptor bootstrap, activation leases and generation-scoped drain notices.

use std::{
    sync::atomic::Ordering,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use tracing::Instrument as _;

use super::super::{
    ConnectionLease, PrepareConnectionRequest, PrepareConnectionResponse, RdmaConnectionConfig,
    RdmaConnectionLimits, RdmaNicInfo, RdmaPathInfo, RdmaPeerAdvertisement, RdmaQpEndpoint,
    RdmaSession,
};
use super::super::{endpoint::SessionRequest, rdma_service::DrainPathRequest};
use super::placement::gid_ip;
use super::setup_workers::Registered;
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
                local_qp = socket.qp_num(),
                path = ?socket.path,
                "RDMA accept lease expired before activation"
            );
            socket.set_error();
        }
    }
}

impl RdmaSocket {
    // Registration precedes issuance. An inbound path has either its issued
    // lease ID or, after activation, a permanently released send gate.
    pub(in crate::rdma) fn was_issued(&self) -> bool {
        self.accept_lease_id().is_some() || self.sends_released()
    }
}

impl RdmaSocketPool {
    fn new_session(
        &self,
        state: &Arc<State>,
        batch_id: [u64; 2],
        qos: crate::RdmaQos,
        peer_managed: bool,
    ) -> Result<Arc<RdmaSession>> {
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
                return Ok(RdmaSession::with_index(
                    token,
                    Arc::downgrade(&state.waiter),
                    Arc::downgrade(&self.inbound),
                    qos,
                    peer_managed,
                    None,
                ));
            }
        }
    }

    /// A prepare can race the first member's data-plane activation: the
    /// initiator already has its token and may be preconnecting more QPs.
    /// Only sockets accepted by this pool can introduce another member.
    #[cfg(test)]
    fn accept_session(
        &self,
        request: SessionRequest,
        state: &Arc<State>,
    ) -> Result<Arc<RdmaSession>> {
        self.session_for_prepare(request, state, Default::default(), false)
    }

    fn session_for_prepare(
        &self,
        request: SessionRequest,
        state: &Arc<State>,
        qos: crate::RdmaQos,
        peer_managed: bool,
    ) -> Result<Arc<RdmaSession>> {
        let session = self.find_or_open_session(request, state, qos, peer_managed)?;
        if session.qos != qos {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA QoS does not match the existing session".into(),
            ));
        }
        if session.peer_managed != peer_managed {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA managed callback routing does not match the existing session".into(),
            ));
        }
        Ok(session)
    }

    fn find_or_open_session(
        &self,
        request: SessionRequest,
        state: &Arc<State>,
        qos: crate::RdmaQos,
        peer_managed: bool,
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
                        self.require_anchor(&session)?;
                    }
                    return Ok(session);
                }
                let session = self.new_session(state, id, qos, peer_managed)?;
                entry.insert(OpenBatch {
                    session: Arc::downgrade(&session),
                    expires_at: Instant::now() + self.accept_lease_duration(),
                    issued: false,
                });
                Ok(session)
            }
            SessionRequest::Join(token) => self.join_session(token),
        }
    }

    pub(in crate::rdma) fn inbound_session(&self, token: [u64; 2]) -> Option<Arc<RdmaSession>> {
        self.inbound.get(&token)?.upgrade()
    }

    pub(super) fn inbound_paths(&self) -> impl Iterator<Item = Arc<RdmaSocket>> {
        // Drop all index guards before inspecting sockets. Closing the last
        // socket can synchronously remove its session from the same shard.
        let sessions: Vec<_> = self.inbound.iter().filter_map(|s| s.upgrade()).collect();
        sessions
            .into_iter()
            .flat_map(|session| session.registered_paths())
            .filter(|socket| socket.was_issued())
    }

    #[cfg(feature = "test-support")]
    fn active_inbound(&self, session_id: u64) -> impl Iterator<Item = Arc<RdmaSocket>> {
        self.inbound_paths()
            .filter(move |p| p.session.conn_id == session_id && p.is_active() && p.state.is_ok())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn fail_inbound(&self, session_id: u64, all: bool) -> usize {
        // Freeze the victim set before detaching any path. Recovery can
        // publish replacements while the old QPs are still closing.
        let paths: Vec<_> = self
            .active_inbound(session_id)
            .take(if all { usize::MAX } else { 1 })
            .collect();
        for path in &paths {
            path.retire_from_peer();
        }
        paths.len()
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn fail_inbound_at_capacity(
        &self,
        session_id: u64,
    ) -> Result<(Vec<Arc<RdmaSocket>>, super::super::CqHold)> {
        if self.devices.len() != 1 || self.config.polling.poll_threads_per_device != 1 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "CQ pressure requires one RDMA device with one CQ shard".into(),
            ));
        }
        let paths: Vec<_> = self.active_inbound(session_id).collect();
        let path = paths.first().ok_or(ErrorKind::ConnectionClosed)?;
        let hold = self.pollers.hold_capacity(&paths)?;
        path.retire_from_peer();
        Ok((paths, hold))
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn pending_accept_leases(&self) -> usize {
        self.accept_leases.len()
    }

    fn can_introduce(&self, socket: &RdmaSocket) -> bool {
        if !socket.state.is_ok() {
            return false;
        }
        if let Some(id) = socket.accept_lease_id()
            && self.accept_leases.get(&id).is_some_and(|lease| {
                lease.accepted_connection_id == socket.conn_id && !lease.is_expired(Instant::now())
            })
        {
            return true;
        }
        // Activation can remove the lease while we look it up. It releases
        // sends before clearing the ID. A physical probe alone keeps the ID.
        socket.sends_released() && socket.accept_lease_id().is_none()
    }

    fn join_session(&self, token: [u64; 2]) -> Result<Arc<RdmaSession>> {
        // Only absence from the index proves that a previously issued
        // token is gone. An indexed session can be between join anchors.
        let session = self.inbound_session(token).ok_or_else(|| {
            Error::new(
                ErrorKind::RdmaSessionGone,
                "unknown RDMA session token".into(),
            )
        })?;
        if !session.has_join_anchor(|path| self.can_introduce(path)) {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        Ok(session)
    }

    fn require_anchor(&self, session: &Arc<RdmaSession>) -> Result<()> {
        if !self
            .join_session(session.token)
            .is_ok_and(|s| Arc::ptr_eq(&s, session))
        {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        Ok(())
    }

    pub(crate) fn rdma_peer_advertisement(&self) -> Result<RdmaPeerAdvertisement> {
        let advertisement =
            RdmaPeerAdvertisement::from_devices(&self.devices, &self.config, &self.conn_counts);
        #[cfg(feature = "test-support")]
        if let Some(fault) = self.inbound_rtr_fault.get() {
            // Resolve coverage ties in favor of the failing NIC without
            // changing the registry order or advertising an unusable port.
            let mut advertisement = advertisement;
            advertisement
                .devices
                .sort_by_key(|d| d.name != fault.device);
            return Ok(advertisement);
        }
        Ok(advertisement)
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn fail_inbound_rtr(&self, device: &str) -> Result<Arc<super::InboundRtrFault>> {
        let advertisement = self.rdma_peer_advertisement()?;
        if !advertisement.devices.iter().any(|d| d.name == device) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("RDMA device {device} has no advertised port"),
            ));
        }
        let fault = Arc::new(super::InboundRtrFault {
            device: device.into(),
            opens: Default::default(),
            joins: Default::default(),
            block: Default::default(),
            holds: Default::default(),
        });
        self.inbound_rtr_fault.set(fault.clone()).map_err(|_| {
            Error::new(
                ErrorKind::InvalidArgument,
                "inbound RTR fault already installed".into(),
            )
        })?;
        Ok(fault)
    }

    fn accept_lease_duration(&self) -> Duration {
        Duration::from_millis(self.config.peers.connect_lease_ms)
    }

    pub(crate) async fn rdma_prepare_connection(
        &self,
        request: &PrepareConnectionRequest,
        state: &Arc<State>,
        deadline: Option<Instant>,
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
        let started = Instant::now();
        let result = self
            .prepare_accepted_connection(request, state, deadline)
            .instrument(span.clone())
            .await;
        result.map_err(|err| {
            let _entered = span.enter();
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

    async fn prepare_accepted_connection(
        &self,
        request: &PrepareConnectionRequest,
        state: &Arc<State>,
        deadline: Option<Instant>,
    ) -> Result<PrepareConnectionResponse> {
        request.validate()?;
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

        let session =
            self.session_for_prepare(request.session, state, request.qos(), request.managed)?;
        let (device_index, device) = self.find_device_by_name(&request.target)?;
        let config = self
            .resolve_connection_config(
                device,
                request.limits,
                request.traffic_class,
                request.service_level,
            )
            .map_err(|err| super::setup::at_stage("negotiate limits", err))?;
        let deadline = deadline.unwrap_or_else(|| Instant::now() + self.bootstrap_client.timeout);
        let owned = request.clone();
        let (registered, local_endpoint, limits) = self
            .on_device(device_index, state, deadline, move |pool, state| {
                pool.setup_accepted_qp(&owned, state, device_index, config, session, deadline)
            })
            .await?;
        // Only the live RPC handler may grant a lease. A late worker reply
        // closes the staged socket instead of publishing an orphaned path.
        let socket = registered.take();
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
            local_qp = socket.qp_num(),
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

    fn setup_accepted_qp(
        &self,
        request: &PrepareConnectionRequest,
        state: &Arc<State>,
        device_index: usize,
        config: RdmaConnectionConfig,
        session: Arc<RdmaSession>,
        deadline: Instant,
    ) -> Result<(Registered, RdmaQpEndpoint, RdmaConnectionLimits)> {
        let local = self.prepare_local_connection(device_index, &request.target, config)?;
        #[cfg(feature = "test-support")]
        if let Some(fault) = self.inbound_rtr_fault.get()
            && fault.device == request.target.device_name
        {
            // Count only QPs which reached INIT. Drop the reserved QP through
            // normal teardown before any address resolution or lease issuance.
            local.init_for_rtr_fault(self, &request.endpoint)?;
            if let Some(&(count, duration)) = fault.block.get()
                && matches!(request.session, SessionRequest::OpenBatch(_))
            {
                let start = Instant::now();
                let index = {
                    let mut holds = fault.holds.lock().unwrap();
                    (holds.len() < count).then(|| {
                        holds.push((start, None));
                        holds.len() - 1
                    })
                };
                if let Some(index) = index {
                    // Retain this thread, QP and CQ credits, but no sampling lock.
                    std::thread::sleep(duration);
                    fault.holds.lock().unwrap()[index].1 = Some(start.elapsed());
                }
            }
            let counter = match request.session {
                SessionRequest::OpenBatch(_) => &fault.opens,
                SessionRequest::Join(_) => &fault.joins,
            };
            counter.fetch_add(1, Ordering::Relaxed);
            return Err(Error::new(
                ErrorKind::RdmaError(ruapc_rdma::ErrorKind::IBModifyQueuePairFail),
                "RDMA connect queue pair: INIT -> RTR: injected failure".into(),
            ));
        }
        local.connect(self, &request.endpoint)?;
        // A slow provider can return after the caller has given up. Avoid
        // allocating a receive ring or posting work for an expired prepare.
        if Instant::now() >= deadline {
            return Err(ErrorKind::Timeout.into());
        }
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
        let socket = local.register(self, state, path, &request.endpoint, session, None)?;
        Ok((Registered::new(socket), local_endpoint, limits))
    }

    /// Setup can outlive a batch or its introducing member. Recheck before
    /// issuance so two uncommitted members cannot introduce one another.
    /// Lock order is batch, lease, then index. Lookups release the index
    /// guard before checking the lease of a registered member.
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
            SessionRequest::Join(token) if token == socket.session.token => None,
            SessionRequest::Join(_) => return Err(ErrorKind::ConnectionClosed.into()),
        };
        if opening.as_ref().is_some_and(|batch| {
            batch.expires_at <= Instant::now()
                || batch.session.as_ptr() != Arc::as_ptr(&socket.session)
        }) {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        if opening.as_ref().is_none_or(|batch| batch.issued) {
            self.require_anchor(&socket.session)?;
        }
        let dashmap::mapref::entry::Entry::Vacant(entry) = self.accept_leases.entry(attempt_id)
        else {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("duplicate RDMA bootstrap attempt id {attempt_id}"),
            ));
        };
        // Serialize the first publication with last-member removal. If
        // detach ran first, the socket health check below must fail.
        let publication = if opening.as_ref().is_some_and(|batch| !batch.issued) {
            let dashmap::mapref::entry::Entry::Vacant(slot) =
                self.inbound.entry(socket.session.token)
            else {
                return Err(ErrorKind::ConnectionClosed.into());
            };
            Some(slot)
        } else {
            None
        };
        if !socket.state.is_ok() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        let _lease = entry.insert(AcceptLease {
            socket: Arc::downgrade(socket),
            accepted_connection_id: socket.conn_id,
            expires_at: Instant::now() + self.accept_lease_duration(),
        });
        socket.set_accept_lease(attempt_id);
        if let Some(slot) = publication {
            slot.insert(Arc::downgrade(&socket.session));
        }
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
        socket.activate_accepted()?;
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
            .inbound_session(notice.session_token)
            .and_then(|session| session.member(notice.accepted_id))
            .filter(|socket| socket.was_issued());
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
    use crate::rdma::StripePhase;
    use crate::{Context, SocketPoolConfig, rdma::test_utils::RdmaConnection};
    use crate::{MsgMeta, PayloadFormat, ReplyKind};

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
        pool.inbound_session(outbound.session.token)
            .unwrap()
            .member(outbound.accepted_id)
            .unwrap()
    }

    #[cfg(feature = "test-support")]
    #[tokio::test]
    async fn rtr_fault_counts_only_prepares_that_reach_init_and_preserves_the_anchor() {
        use crate::bench_support::fail_inbound_rtr;

        let connection = RdmaConnection::establish().await;
        let state = connection.server.state();
        let pool = state.socket_pool.rdma_pool().unwrap();
        let client = connection.context.state.socket_pool.rdma_pool().unwrap();
        let device = pool.devices[0].info().name.clone();
        assert!(fail_inbound_rtr(state, "missing").is_err());
        let fault = fail_inbound_rtr(state, &device).unwrap();
        assert!(fail_inbound_rtr(state, &device).is_err());
        let delay = Duration::from_millis(1);
        fault.block_opens(1, delay).unwrap();
        assert!(fault.block_opens(1, delay).is_err());
        let advertised = pool.rdma_peer_advertisement().unwrap();
        assert_eq!(advertised.devices[0].name, device);
        let pair = client
            .enumerate_path_candidates(&advertised, Default::default())
            .unwrap()
            .remove(0);
        let source = client
            .prepare_local_connection(pair.local_device_index, &pair.remote, pair.config)
            .unwrap();
        let before = pool.pollers.report()[0].reserved;
        let prepare = async |session| {
            let request = PrepareConnectionRequest {
                session,
                managed: false,
                attempt_id: super::super::next_attempt_id(),
                endpoint: source.endpoint,
                source_device: pair.path.local.device.clone(),
                same_connectivity_domain: pair.path.same_connectivity_domain,
                target: pair.remote.clone(),
                limits: pair.config.into(),
                traffic_class: pair.config.traffic_class,
                service_level: pair.config.service_level,
            };
            pool.rdma_prepare_connection(&request, state, None)
                .await
                .unwrap_err()
                .kind
        };
        assert_eq!(
            prepare(SessionRequest::OpenBatch([0; 2])).await,
            ErrorKind::InvalidArgument
        );
        assert_eq!((fault.opens(), fault.joins()), (0, 0));
        assert!(fault.blocked_opens().is_empty());
        let expected = ErrorKind::RdmaError(ruapc_rdma::ErrorKind::IBModifyQueuePairFail);
        assert_eq!(prepare(SessionRequest::OpenBatch([1, 2])).await, expected);
        assert_eq!((fault.opens(), fault.joins()), (1, 0));
        let blocked = fault.blocked_opens();
        assert!(matches!(blocked.as_slice(), [(elapsed, true)] if *elapsed >= delay));
        assert_eq!(prepare(SessionRequest::OpenBatch([3, 4])).await, expected);
        assert_eq!(fault.blocked_opens(), blocked);
        let join = SessionRequest::Join(connection.socket.session.token);
        assert_eq!(prepare(join).await, expected);
        assert_eq!((fault.opens(), fault.joins()), (2, 1));
        assert_eq!(fault.blocked_opens(), blocked);
        drop(fault);
        assert_eq!(prepare(join).await, expected);
        assert!(inbound_for(pool, &connection.socket).is_active());
        assert_eq!(pool.pending_accept_leases(), 0);
        tokio::time::timeout(Duration::from_secs(5), async {
            while pool.pollers.report()[0].reserved != before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(source);
        connection.shutdown().await;
    }

    #[cfg(feature = "test-support")]
    #[tokio::test]
    async fn cq_pressure_fails_only_the_target_session_and_counts_denied_setup() {
        use crate::bench_support::fail_inbound_at_capacity;

        let connection = RdmaConnection::establish().await;
        let server = connection.server.state();
        let pool = server.socket_pool.rdma_pool().unwrap();
        let session_id = inbound_for(pool, &connection.socket).session.conn_id;
        let local = pool.rdma_peer_advertisement().unwrap();
        let pair = pool
            .enumerate_path_candidates(&local, Default::default())
            .unwrap()
            .remove(0);
        let prepare =
            || pool.prepare_local_connection(pair.local_device_index, &pair.remote, pair.config);

        assert!(fail_inbound_at_capacity(server, connection.socket.session.conn_id).is_err());
        // A concurrent setup owns a reservation before joining the session.
        let setup = prepare().unwrap();
        assert!(fail_inbound_at_capacity(server, session_id).is_err());
        assert!(inbound_for(pool, &connection.socket).is_active());
        drop(setup);
        tokio::time::timeout(Duration::from_secs(5), async {
            while pool.pollers.report()[0].connections != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let pressure = fail_inbound_at_capacity(server, session_id).unwrap();
        assert!(pool.inbound_paths().next().is_none());
        assert_eq!(pressure.rejections(), 0);
        assert!(matches!(prepare(), Err(err) if err.kind == ErrorKind::Overloaded));
        assert_eq!(pressure.rejections(), 1);
        drop(pressure);
        tokio::time::timeout(Duration::from_secs(5), async {
            while pool.pollers.report()[0].reserved != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(prepare().unwrap());
        connection.shutdown().await;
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
            assert_eq!(err.kind, ErrorKind::RdmaSessionGone);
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
                ErrorKind::RdmaSessionGone
            );
        }

        let managed = SessionRequest::OpenBatch([333, 444]);
        let other = pool
            .session_for_prepare(managed, &ctx.state, Default::default(), true)
            .unwrap();
        assert!(other.peer_managed);
        let err = pool.accept_session(managed, &ctx.state).unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidArgument);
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
        pool.enable_managed_callbacks();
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
        assert!(outbound.is_active());
        assert_eq!(outbound.session.token, path.session.token);
        assert!(!outbound.session.peer_managed);
        assert!(path.session.peer_managed);
        let join = SessionRequest::Join(path.session.token);
        assert_eq!(
            acceptor
                .accept_session(join, server.state())
                .unwrap_err()
                .kind,
            ErrorKind::InvalidArgument
        );
        let joined = acceptor
            .session_for_prepare(join, server.state(), path.session.qos, true)
            .unwrap();
        assert!(Arc::ptr_eq(&path.session, &joined));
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
        assert!(!session.peer_managed);
        let batch = opening_for(acceptor, &session);
        for join in [request, batch] {
            let error = acceptor
                .session_for_prepare(join, server, session.qos, true)
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::InvalidArgument);
            for (service_level, traffic_class) in [(1, 0), (0, 8)] {
                let qos = crate::RdmaQos {
                    service_level,
                    traffic_class,
                };
                let error = acceptor
                    .session_for_prepare(join, server, qos, false)
                    .unwrap_err();
                assert_eq!(error.kind, ErrorKind::InvalidArgument);
            }
            assert!(Arc::ptr_eq(
                &session,
                &acceptor.accept_session(join, server).unwrap()
            ));
        }
        let inbound = inbound_for(acceptor, &connection.socket);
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
        assert!(!acceptor.inbound.contains_key(&session.token));
        assert_eq!(
            acceptor.accept_session(request, server).unwrap_err().kind,
            ErrorKind::RdmaSessionGone
        );
        assert!(acceptor.accept_session(batch, server).is_err());
        drop(inbound);
        connection.shutdown().await;
    }

    fn register_candidates(
        pool: &RdmaSocketPool,
        state: &Arc<State>,
        session: &Arc<RdmaSession>,
    ) -> (Arc<RdmaSocket>, Arc<RdmaSocket>) {
        // Pause two real inbound registrations at the boundary before
        // issue_lease. Both are on the poller but neither has a lease.
        let local = pool.rdma_peer_advertisement().unwrap();
        let pair = pool
            .enumerate_path_candidates(&local, Default::default())
            .unwrap()
            .remove(0);
        let prepare = || {
            pool.prepare_local_connection(pair.local_device_index, &pair.remote, pair.config)
                .unwrap()
        };
        let (a, b) = (prepare(), prepare());
        let (left, right) = (a.endpoint, b.endpoint);
        a.connect(pool, &right).unwrap();
        b.connect(pool, &left).unwrap();
        let a = a
            .register(
                pool,
                state,
                pair.path.clone(),
                &right,
                session.clone(),
                None,
            )
            .unwrap();
        let b = b
            .register(pool, state, pair.path, &left, session.clone(), None)
            .unwrap();
        (a, b)
    }

    #[tokio::test]
    async fn cancelled_setup_retires_late_registrations_and_restores_cq_capacity() {
        let connection = RdmaConnection::establish().await;
        let state = connection.server.state();
        let pool = state.socket_pool.rdma_pool().unwrap();
        let anchor = inbound_for(pool, &connection.socket);
        let session = anchor.session.clone();
        let reserved = || pool.pollers.report()[0].reserved;
        let before = reserved();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut setup = Box::pin(pool.on_device(0, state, deadline, move |pool, state| {
            let (a, b) = register_candidates(pool, state, &session);
            let staged = [Registered::new(a), Registered::new(b)];
            entered.send(()).unwrap();
            let _ = wait.recv_timeout(Duration::from_secs(10));
            Ok(staged)
        }));
        tokio::select! {
            result = ready => result.unwrap(),
            _ = &mut setup => panic!("setup finished before the registrations were held"),
        }
        // Cancel the receiver while the worker still owns both unissued QPs.
        drop(setup);
        assert_eq!(anchor.session.registered_paths().len(), 3);
        assert!(reserved() > before);
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while reserved() != before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("late registrations retained their CQ reservations");
        assert_eq!(anchor.session.registered_paths().len(), 1);
        assert!(anchor.state.is_ok() && anchor.is_active());
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn join_rechecks_a_replacement_registered_during_the_search() {
        let connection = RdmaConnection::establish().await;
        let state = connection.server.state();
        let pool = state.socket_pool.rdma_pool().unwrap();
        let first = inbound_for(pool, &connection.socket);
        let session = &first.session;
        let join = SessionRequest::Join(session.token);
        let mut replacement = None;
        let mut visited = Vec::new();
        assert!(session.has_join_anchor(|path| {
            visited.push(path.conn_id);
            if path.conn_id == first.conn_id {
                // The lookup saw only the original anchor. Transfer its role
                // to a leased sibling before checking the original's health.
                let (next, other) = register_candidates(pool, state, session);
                pool.issue_lease(join, super::super::next_attempt_id(), &next)
                    .unwrap();
                first.retire_from_peer();
                replacement = Some((next, other));
            }
            pool.can_introduce(path)
        }));
        let (next, other) = replacement.unwrap();
        assert_eq!(visited, [first.conn_id, next.conn_id]);
        assert!(Arc::ptr_eq(
            &pool.accept_session(join, state).unwrap(),
            session
        ));
        next.set_error();
        other.set_error();
        drop((first, next, other));
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn join_rechecks_issuance_without_a_membership_change() {
        let connection = RdmaConnection::establish().await;
        let state = connection.server.state();
        let pool = state.socket_pool.rdma_pool().unwrap();
        let first = inbound_for(pool, &connection.socket);
        let session = &first.session;
        let join = SessionRequest::Join(session.token);
        let (next, anchor) = register_candidates(pool, state, session);
        let id = super::super::next_attempt_id();
        pool.issue_lease(join, id, &anchor).unwrap();
        first.retire_from_peer();
        let mut visited = Vec::new();
        assert!(session.has_join_anchor(|path| {
            visited.push(path.conn_id);
            if path.conn_id == anchor.conn_id {
                // The first candidate in the snapshot had no lease. Issue
                // it before the old lease expires, without detaching either.
                pool.issue_lease(join, super::super::next_attempt_id(), &next)
                    .unwrap();
                pool.accept_leases.get_mut(&id).unwrap().expires_at = Instant::now();
            }
            pool.can_introduce(path)
        }));
        assert_eq!(visited, [anchor.conn_id, next.conn_id]);
        next.set_error();
        anchor.set_error();
        drop((first, next, anchor));
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn registered_paths_without_leases_cannot_introduce_one_another() {
        let connection = RdmaConnection::establish().await;
        let state = connection.server.state();
        let pool = state.socket_pool.rdma_pool().unwrap();
        let anchor = inbound_for(pool, &connection.socket);
        let session = &anchor.session;
        let batch = opening_for(pool, session);
        let join = SessionRequest::Join(session.token);

        let (a, b) = register_candidates(pool, state, session);
        assert_eq!(session.registered_paths().len(), 3);
        assert_eq!(pool.path_report().await.paths.len(), 1);
        pool.drain_accepted(&DrainPathRequest::for_path(&a, 0))
            .unwrap();
        assert!(a.state.is_ok());
        anchor.retire_from_peer();
        assert!(pool.path_report().await.paths.is_empty());
        for (request, socket) in [(join, &a), (batch, &b)] {
            assert_eq!(
                pool.accept_session(request, state).unwrap_err().kind,
                ErrorKind::ConnectionClosed
            );
            let id = super::super::next_attempt_id();
            assert_eq!(
                pool.issue_lease(request, id, socket).unwrap_err().kind,
                ErrorKind::ConnectionClosed
            );
            assert!(!pool.accept_leases.contains_key(&id));
        }
        a.set_error();
        b.set_error();
        assert!(!pool.inbound.contains_key(&session.token));
        drop((a, b, anchor));
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_unpublishes_sessions_even_if_a_handler_retains_the_socket() {
        let connection = RdmaConnection::establish().await;
        let pool = connection.server.state().socket_pool.rdma_pool().unwrap();
        let retained = inbound_for(pool, &connection.socket);
        let index = pool.inbound.clone();
        connection.shutdown().await;
        assert!(retained.session.is_closed());
        assert!(index.is_empty());
    }

    #[tokio::test]
    async fn late_detach_does_not_evict_a_replacement_generation() {
        let connection = RdmaConnection::establish().await;
        let pool = connection.server.state().socket_pool.rdma_pool().unwrap();
        let old = inbound_for(pool, &connection.socket);
        let token = old.session.token;
        // Model token reuse while the last detach still has a reference to
        // the old session. Only the indexed generation can remove itself.
        let replacement = RdmaSession::new(token, Weak::new());
        pool.inbound.insert(token, Arc::downgrade(&replacement));
        old.retire_from_peer();
        assert!(Arc::ptr_eq(
            &pool.inbound_session(token).unwrap(),
            &replacement
        ));
        pool.inbound.remove(&token);
        drop(old);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn last_prepared_member_can_introduce_joins_only_until_its_deadline() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let initiator = state.socket_pool.rdma_pool().unwrap();
        let peer = initiator.peer_snapshot().pop().unwrap();
        let connect = peer.controller.pass.lock().await;
        let plan = initiator.prepare_connect_plan(&peer, state).await.unwrap();
        let prepared = initiator
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let server = connection.server.state();
        let acceptor = server.socket_pool.rdma_pool().unwrap();
        let first = inbound_for(acceptor, &connection.socket);
        first.retire_from_peer();
        let join = SessionRequest::Join(prepared.socket().session.token);
        let batch = opening_for(acceptor, &first.session);
        assert!(acceptor.accept_session(join, server).is_ok());
        assert!(acceptor.accept_session(batch, server).is_ok());
        {
            let mut lease = acceptor
                .accept_leases
                .iter_mut()
                .find(|lease| lease.accepted_connection_id == prepared.socket().accepted_id)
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
    async fn a_detached_candidate_cannot_finish_activation() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let initiator = state.socket_pool.rdma_pool().unwrap();
        let peer = initiator.peer_snapshot().pop().unwrap();
        let connect = peer.controller.pass.lock().await;
        let plan = initiator.prepare_connect_plan(&peer, state).await.unwrap();
        let prepared = initiator
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let acceptor = connection.server.state().socket_pool.rdma_pool().unwrap();
        let path = inbound_for(acceptor, prepared.socket());
        let id = path.accept_lease_id().unwrap();
        assert!(acceptor.rdma_receive_observed(id, &path));
        // Race after checking the lease. Even a still-healthy physical
        // socket cannot rejoin by finishing an obsolete activation.
        path.session.detach(path.conn_id);
        assert!(path.state.is_ok());
        assert_eq!(
            acceptor.activate_candidate(&path).unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(path.phase(), StripePhase::Prepared);
        assert_eq!(path.accept_lease_id(), Some(id));
        assert_ne!(path.session.select().unwrap().conn_id, path.conn_id);
        path.set_error();
        drop((path, prepared, connect));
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
        let peer = initiator.peer_snapshot().pop().unwrap();
        let connect = peer.controller.pass.lock().await;
        let plan = initiator.prepare_connect_plan(&peer, state).await.unwrap();
        let prepare = || initiator.connect_stripe(&peer, state, &plan.candidates[0]);
        let acceptor = connection.server.state().socket_pool.rdma_pool().unwrap();

        // The notice arrives before the first receive on a prepared path.
        let prepared = prepare().await.unwrap();
        let path = inbound_for(acceptor, prepared.socket());
        let id = path.accept_lease_id().unwrap();
        let notice = DrainPathRequest::for_path(prepared.socket(), 10_000);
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
        let candidate = inbound_for(acceptor, staged.socket());
        let id = candidate.accept_lease_id().unwrap();
        assert!(acceptor.rdma_receive_observed(id, &candidate));
        let rollback = DrainPathRequest::for_path(staged.socket(), 0);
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
        let peer = initiator.peer_snapshot().pop().unwrap();
        let connect = peer.controller.pass.lock().await;
        let plan = initiator.prepare_connect_plan(&peer, state).await.unwrap();
        let staged = initiator
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let acceptor = connection.server.state().socket_pool.rdma_pool().unwrap();
        let socket = inbound_for(acceptor, staged.socket());
        let id = socket.accept_lease_id().unwrap();
        assert!(!acceptor.rdma_receive_observed(id.wrapping_add(1), &socket));
        assert!(acceptor.rdma_receive_observed(id, &socket));
        assert!(socket.sends_released() && !socket.is_active());
        let server = connection.server.state();
        let (msgid, response) = server.waiter.alloc(LEASE_DURATION);
        server.waiter.bind_connection(msgid, socket.session.conn_id);
        let reply = || crate::Message {
            meta: MsgMeta::response(msgid, PayloadFormat::Json, ReplyKind::Application),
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
        // Even a physical binding cannot start a transfer on a staged path.
        assert_eq!(
            socket.check_large_connection().unwrap_err().kind,
            ErrorKind::RdmaRecvFailed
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
