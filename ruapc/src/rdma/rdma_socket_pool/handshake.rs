//! One outbound connection attempt. The peer commits verified paths.
//! Local resource setup is shared with the acceptor in `setup`.

use std::{
    sync::{Arc, OnceLock},
    time::Instant,
};

use tokio::sync::{Mutex, oneshot, watch};
use tracing::Instrument as _;

use super::super::{
    ConnectionLease, DeviceSelection, PrepareConnectionRequest, PrepareConnectionResponse,
    RdmaConnectionLimits, RdmaService as _, RdmaSession, RdmaSocket,
};
use super::super::{endpoint::SessionRequest, rdma_service::DrainPathRequest};
use super::connect::{PathFailure, PathResult};
use super::placement::PathCandidate;
use super::setup::{LocalConnection, at_stage};
use super::setup_workers::Registered;
use super::{PeerState, RdmaSocketPool, next_attempt_id};
use crate::{Client, Context, Error, ErrorKind, State, TaskSupervisorHandle};

/// Owns rollback from the moment the peer returns a valid lease until the
/// socket is published. Dropping the handshake future or an unpublished stripe
/// closes the local QP and schedules peer cleanup with a fresh deadline.
struct BootstrapRollback {
    socket: Option<Arc<RdmaSocket>>,
    lease: Option<ConnectionLease>,
    supervisor: TaskSupervisorHandle,
    client: Client,
    context: Context,
}

struct PrepareReply {
    rollback: BootstrapRollback,
    request: PrepareConnectionRequest,
    response: PrepareConnectionResponse,
    local: Box<LocalConnection>,
}

impl BootstrapRollback {
    /// Keep ownership of the local QP and arm cancellation before handing a
    /// reply back to the controller. If a hedge won in the meantime, dropping
    /// the reply revokes only this attempt's lease, even on a malformed reply.
    async fn prepare(
        mut self,
        request: PrepareConnectionRequest,
        local: Box<LocalConnection>,
    ) -> crate::Result<PrepareReply> {
        let response = self
            .client
            .prepare_connection(&self.context, &request)
            .await?;
        if response.lease.attempt_id == request.attempt_id
            && response.lease.accepted_connection_id != 0
        {
            self.lease = Some(response.lease);
        }
        Ok(PrepareReply {
            rollback: self,
            request,
            response,
            local,
        })
    }

    fn disarm(mut self) {
        self.lease = None;
    }
}

impl Drop for BootstrapRollback {
    fn drop(&mut self) {
        let Some(lease) = self.lease.take() else {
            return;
        };
        // Once registered, activation can have retired the lease even if
        // the ACK was lost. A zero-grace drain covers either state.
        let staged = self.socket.as_ref().map(|socket| {
            socket.set_error();
            DrainPathRequest::for_path(socket, 0)
        });
        let client = self.client.clone();
        let context = self.context.clone();
        let span = tracing::debug_span!(
            "rdma_bootstrap_cancel",
            attempt_id = lease.attempt_id,
            accepted_conn_id = lease.accepted_connection_id,
        );
        if self
            .supervisor
            .try_spawn(
                async move {
                    tracing::debug!("rolling back unpublished RDMA connection");
                    let result = match staged {
                        Some(path) => client.drain_path(&context, &path).await,
                        None => client.cancel_connection(&context, &lease).await,
                    };
                    if let Err(err) = result {
                        tracing::debug!(%err, "RDMA peer cleanup RPC failed");
                    }
                }
                .instrument(span),
            )
            .is_none()
        {
            tracing::debug!(
                attempt_id = lease.attempt_id,
                "RDMA cleanup supervisor stopped"
            );
        }
    }
}

/// Registered locally. Only physical traffic is allowed during verification.
pub(super) struct PreparedSocket {
    expected_generation: Option<u64>,
    socket: Arc<RdmaSocket>,
    rollback: BootstrapRollback,
}

/// The peer acknowledged activation on this QP. Rollback stays armed until
/// the controller rechecks the candidate under the peer's publication lock.
pub(in crate::rdma) struct VerifiedSocket(PreparedSocket);

impl PreparedSocket {
    pub(super) fn socket(&self) -> &Arc<RdmaSocket> {
        &self.socket
    }

    pub(super) async fn activate(
        self,
        client: &Client,
        state: &Arc<State>,
        deadline: Instant,
    ) -> crate::Result<VerifiedSocket> {
        let control = self.socket.control_context(state.clone(), Some(deadline));
        Box::pin(client.activate_path(&control, &())).await?;
        Ok(VerifiedSocket(self))
    }
}

impl VerifiedSocket {
    pub(in crate::rdma) fn socket(&self) -> &Arc<RdmaSocket> {
        self.0.socket()
    }

    pub(super) fn expected_generation(&self) -> Option<u64> {
        self.0.expected_generation
    }

    pub(in crate::rdma) fn commit(self) -> Arc<RdmaSocket> {
        let PreparedSocket {
            socket, rollback, ..
        } = self.0;
        rollback.disarm();
        socket
    }
}

/// Every prepare in a cold batch carries the same open ID. The first valid
/// response binds the entire batch to one server token and one local session.
/// A late response cannot silently start a different generation.
pub(super) struct HandshakeBatch {
    /// Only the generation observed at launch may be replaced by this batch.
    /// Capture its identity before even the first prepare response arrives.
    expected_generation: Option<u64>,
    request: SessionRequest,
    session: OnceLock<Arc<RdmaSession>>,
    /// Single-slot contenders may prepare together but only one can make
    /// its QP eligible for server replies at a time.
    pub(super) activation: Option<Arc<Mutex<()>>>,
}

impl HandshakeBatch {
    pub(super) fn new(peer: &PeerState) -> PathResult<Self> {
        let current = peer.current_session();
        if let Some(session) = &current
            && session.has_live_placement()
        {
            return Ok(Self::join(session.clone()));
        }
        let expected_generation = current.map(|s| s.conn_id);
        let random = || {
            getrandom::u64().map_err(|err| {
                PathFailure::Local(Error::new(
                    ErrorKind::ConnectionClosed,
                    format!("cannot allocate RDMA batch ID: {err}"),
                ))
            })
        };
        let id = loop {
            let id = [random()?, random()?];
            if id != [0; 2] {
                break id;
            }
        };
        Ok(Self {
            expected_generation,
            request: SessionRequest::OpenBatch(id),
            session: OnceLock::new(),
            activation: None,
        })
    }

    pub(super) fn enable_hedge(&mut self, gate: &mut Option<Arc<Mutex<()>>>) -> bool {
        if matches!(self.request, SessionRequest::OpenBatch(_)) {
            self.activation = Some(gate.get_or_insert_with(Default::default).clone());
            return true;
        }
        false
    }

    fn join(session: Arc<RdmaSession>) -> Self {
        Self {
            expected_generation: Some(session.conn_id),
            request: SessionRequest::Join(session.token),
            session: OnceLock::from(session),
            activation: None,
        }
    }

    pub(super) fn is_closed(&self) -> bool {
        self.session
            .get()
            .is_some_and(|session| session.is_closed())
    }

    /// New attempts started after the first validated response join by
    /// token. They need no extension of the temporary opening batch.
    fn request(&self) -> SessionRequest {
        self.session
            .get()
            .map_or(self.request, |session| SessionRequest::Join(session.token))
    }

    /// Attribute the response to the exact batch and request sent. A late
    /// opening can return after a sibling has already bound the batch.
    fn reject_join(&self, request: SessionRequest) -> bool {
        if let SessionRequest::Join(token) = request
            && let Some(session) = self.session.get()
            && token == session.token
        {
            session.retire_from_peer();
            return true;
        }
        false
    }

    fn bind(
        &self,
        token: [u64; 2],
        state: &State,
        peer: &PeerState,
    ) -> PathResult<Arc<RdmaSession>> {
        let session = self.session.get_or_init(|| {
            RdmaSession::with_index(
                token,
                Arc::downgrade(&state.waiter),
                Default::default(),
                peer.qos,
                false,
                Some(peer.activity.clone()),
            )
        });
        if session.token != token {
            return Err(PathFailure::Stop(Error::new(
                ErrorKind::ConnectionClosed,
                "RDMA batch returned a different session token".into(),
            )));
        }
        Ok(session.clone())
    }
}

impl RdmaSocketPool {
    /// Overlap the first client-side allocation and MR registration with
    /// remote prepare. Keep the task independent of any one caller or QP.
    /// A cold pool grows in 64 MiB blocks. A 1 MiB buddy allocation avoids
    /// leaving a slab in the blocking thread's small-buffer cache.
    fn start_registration(&self) -> Option<watch::Receiver<()>> {
        let ready = self.first_registration.get_or_init(|| {
            // A budgeted block may still be growing elsewhere. In that case
            // skip this optimization and let ordinary allocation decide.
            if self.buffer_pool.allocated_memory() != 0 {
                return None;
            }
            let supervisor = self.task_supervisor.handle();
            let pool = Arc::downgrade(&self.buffer_pool);
            let (done, ready) = watch::channel(());
            tokio::task::spawn_blocking(move || {
                // Queued work cannot keep a stopping pool alive. Track the
                // actual registration once a blocking thread is available.
                let Some(guard) = supervisor.try_start_async_task() else { return };
                let Some(pool) = pool.upgrade() else { return };
                // Only the actual receive allocation can report a failure
                // for a particular QP. This operation reserves no ring space.
                if pool.allocated_memory() == 0 && let Err(err) = pool.allocate(1 << 20) {
                    tracing::debug!(%err, "RDMA initial registration deferred to receive setup");
                }
                drop(done);
                drop(guard);
            });
            Some(ready)
        }).as_ref()?;
        ready.has_changed().is_ok().then(|| ready.clone())
    }

    /// Prepare a single candidate on an existing session for migration.
    pub(super) async fn connect_stripe(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        candidate: &PathCandidate,
    ) -> PathResult<PreparedSocket> {
        let session = peer
            .live_session()
            .ok_or_else(|| PathFailure::Local(ErrorKind::ConnectionClosed.into()))?;
        let batch = HandshakeBatch::join(session);
        self.prepare_stripe(peer, state, candidate, &batch, next_attempt_id())
            .await
    }

    /// Publication remains the controller's responsibility. Each QP has its
    /// own attempt ID, resource reservations, prepare lease and rollback.
    pub(super) async fn prepare_stripe(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        candidate: &PathCandidate,
        batch: &HandshakeBatch,
        attempt_id: u64,
    ) -> PathResult<PreparedSocket> {
        let started = Instant::now();
        let span = tracing::info_span!(
            "rdma_connect",
            peer = %peer.endpoint,
            attempt_id,
            local_device = %candidate.path.local.device,
            local_port = candidate.path.local.port_num,
            local_gid_index = candidate.path.local.gid_index,
            remote_device = %candidate.path.remote.device,
            remote_port = candidate.path.remote.port_num,
            remote_gid_index = candidate.path.remote.gid_index,
            local_qp = tracing::field::Empty,
            remote_qp = tracing::field::Empty,
            conn_id = tracing::field::Empty,
            session_id = tracing::field::Empty,
        );
        async {
            tracing::debug!("RDMA connection attempt started");
            let result = self.establish_connection(peer, state, candidate, attempt_id, batch).await;
            match result {
                Ok(established) => {
                    tracing::info!(elapsed_ms = started.elapsed().as_millis() as u64, "RDMA connection established; awaiting publication");
                    Ok(established)
                }
                Err(failure) => Err(failure.map_error(|err| {
                    tracing::warn!(%err, error_kind = ?err.kind, elapsed_ms = started.elapsed().as_millis() as u64, "RDMA connection attempt failed");
                    Error::new(err.kind, format!(
                        "RDMA connection to {} (attempt {attempt_id}, {}:{}/gid{} -> {}:{}/gid{}): {}",
                        peer.endpoint, candidate.path.local.device, candidate.path.local.port_num,
                        candidate.path.local.gid_index, candidate.path.remote.device,
                        candidate.path.remote.port_num, candidate.path.remote.gid_index, err.msg,
                    ))
                })),
            }
        }.instrument(span).await
    }

    /// Only local work can trigger device failover. Give short bursts a
    /// chance to clear before abandoning an attempt and rolling back its lease.
    async fn outbound_setup<T: Send + 'static>(
        &self,
        candidate: &PathCandidate,
        state: &Arc<State>,
        deadline: Instant,
        work: impl FnOnce(&Self, &Arc<State>) -> crate::Result<T> + Send + 'static,
    ) -> PathResult<T> {
        let setup = self.on_device(candidate.local_device_index, state, deadline, work);
        self.with_setup_failover(&candidate.alternate_devices, setup)
            .await
    }

    async fn with_setup_failover<T>(
        &self,
        alternatives: &[usize],
        setup: impl Future<Output = crate::Result<T>>,
    ) -> PathResult<T> {
        const RECHECK: std::time::Duration = std::time::Duration::from_millis(250);
        tokio::pin!(setup);
        loop {
            tokio::select! {
                biased;
                result = &mut setup => return result.map_err(|err| match err.kind {
                    ErrorKind::Overloaded => PathFailure::DeviceFull(err),
                    _ => PathFailure::Local(err),
                }),
                () = tokio::time::sleep(RECHECK), if !alternatives.is_empty() => {
                    if alternatives.iter().any(|&i| self.setup_workers[i].available()) {
                        return Err(PathFailure::DeviceBusy(Error::new(
                            ErrorKind::Timeout,
                            "local RDMA setup stalled with another device available".into(),
                        )));
                    }
                }
            }
        }
    }

    async fn establish_connection(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        candidate: &PathCandidate,
        attempt_id: u64,
        batch: &HandshakeBatch,
    ) -> PathResult<PreparedSocket> {
        let index = candidate.local_device_index;
        let selection = DeviceSelection {
            device_name: candidate.path.local.device.clone(),
            port_num: candidate.path.local.port_num,
            gid_index: candidate.path.local.gid_index,
        };
        let config = candidate.config;
        // Snapshot the batch before yielding to the local device. Siblings
        // that start together must open together even if one QP takes longer.
        let session = batch.request();
        let local = self
            .outbound_setup(
                candidate,
                state,
                Instant::now() + self.bootstrap_client.connect_timeout,
                move |pool, _| pool.prepare_local_connection(index, &selection, config),
            )
            .await?;
        tracing::Span::current().record("local_qp", local.endpoint.qp_num);
        let request = PrepareConnectionRequest {
            session,
            managed: *self.managed.get_or_init(|| false),
            attempt_id,
            endpoint: local.endpoint,
            source_device: candidate.path.local.device.clone(),
            same_connectivity_domain: candidate.path.same_connectivity_domain,
            target: candidate.remote.clone(),
            limits: RdmaConnectionLimits::from(local.config),
            traffic_class: local.config.traffic_class,
            service_level: local.config.service_level,
        };
        let registration = self.start_registration();
        let prepared_at = Instant::now();
        let rollback = BootstrapRollback {
            socket: None,
            lease: None,
            supervisor: self.task_supervisor.handle(),
            client: self.bootstrap_client.clone(),
            context: peer.bootstrap_context(state),
        };
        let prepare = rollback.prepare(request, local);
        let reply = if batch.activation.is_some() {
            // Dropping a still-pending RPC would lose the lease ID. Only
            // hedgeable opens need the RPC to outlive their reservation.
            let (send, receive) = oneshot::channel();
            self.task_supervisor
                .handle()
                .try_spawn(
                    async move {
                        if !send.is_closed() {
                            let _ = send.send(prepare.await);
                        }
                    }
                    .in_current_span(),
                )
                .ok_or_else(|| PathFailure::Local(ErrorKind::ConnectionClosed.into()))?;
            receive
                .await
                .map_err(|_| PathFailure::Local(ErrorKind::ConnectionClosed.into()))?
        } else {
            prepare.await
        };
        let PrepareReply {
            mut rollback,
            request,
            response,
            local,
        } = reply.map_err(|err| {
            self.invalidate_advertisement_cache(peer);
            let err = at_stage("peer prepare RPC", err);
            match err.kind {
                ErrorKind::RdmaSessionGone if batch.reject_join(session) => {
                    PathFailure::SessionGone(err)
                }
                // The acceptor's CQ can be full on just this NIC.
                ErrorKind::Overloaded => PathFailure::PrepareOverloaded(err),
                // A provider can reject just this route on the acceptor.
                ErrorKind::RdmaError(ruapc_rdma::ErrorKind::IBModifyQueuePairFail) => {
                    PathFailure::TryNext(err)
                }
                _ => PathFailure::Stop(err),
            }
        })?;
        response.validate_for(&request).map_err(|err| {
            self.invalidate_advertisement_cache(peer);
            PathFailure::Stop(at_stage("validate prepare response", err))
        })?;
        debug_assert!(rollback.lease.is_some());
        tracing::Span::current().record("remote_qp", response.endpoint.qp_num);
        tracing::debug!(
            accepted_conn_id = response.lease.accepted_connection_id,
            "RDMA peer prepared"
        );
        let lease_budget = std::time::Duration::from_millis(self.config.peers.connect_lease_ms) / 2;
        let deadline = prepared_at + lease_budget;
        let endpoint = response.endpoint;
        let local = self
            .outbound_setup(candidate, state, deadline, move |pool, _| {
                // Only an actual provider failure implicates the NIC pair.
                Ok(local.connect(pool, &endpoint).map(|()| local))
            })
            .await?
            .map_err(|err| {
                self.blacklist_path(peer, &candidate.path);
                PathFailure::TryNext(err)
            })?;
        if let Some(mut ready) = registration {
            // The rollback guard already owns the lease. Cancelling this
            // wait cannot leak it or interrupt another attempt's warmup.
            if tokio::time::timeout(
                lease_budget.saturating_sub(prepared_at.elapsed()),
                ready.changed(),
            )
            .await
            .is_err()
            {
                return Err(PathFailure::Local(Error::new(
                    ErrorKind::Timeout,
                    "initial RDMA registration exceeded the prepare budget".into(),
                )));
            }
        }
        let session = batch.bind(response.session_token, state, peer)?;
        tracing::Span::current().record("session_id", session.conn_id);
        let path = candidate.path.clone();
        let peer = peer.clone();
        let accepted_id = response.lease.accepted_connection_id;
        let socket = self
            .outbound_setup(candidate, state, deadline, move |pool, state| {
                local
                    .register(
                        pool,
                        state,
                        path,
                        &endpoint,
                        session,
                        Some((&peer, accepted_id)),
                    )
                    .map(Registered::new)
            })
            .await?
            .take();
        rollback.socket = Some(socket.clone());
        tracing::Span::current().record("conn_id", socket.conn_id);
        // The acceptor closes the connection unless activation arrives within
        // its lease, which started no earlier than our prepare request. Keep
        // half the lease for publication and the activation round trip.
        if prepared_at.elapsed() > lease_budget {
            return Err(PathFailure::Stop(Error::new(
                ErrorKind::Timeout,
                format!(
                    "RDMA setup took {:?}, beyond half the {} ms accept lease",
                    prepared_at.elapsed(),
                    self.config.peers.connect_lease_ms
                ),
            )));
        }
        if !socket.state.is_ok() {
            return Err(PathFailure::TryNext(Error::new(
                ErrorKind::ConnectionClosed,
                "RDMA local connection closed before publication".into(),
            )));
        }
        Ok(PreparedSocket {
            expected_generation: batch.expected_generation,
            socket,
            rollback,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rdma::test_utils::RdmaConnection;

    #[tokio::test]
    async fn a_slow_setup_yields_only_when_an_alternative_has_a_free_worker() {
        use super::super::setup_workers::DeviceWorkers;
        use crate::BufferPool;
        use std::{future::pending, time::Duration};

        let mut pool = RdmaSocketPool::new(
            Arc::from([]),
            BufferPool::new(Vec::new()),
            Default::default(),
        )
        .unwrap();
        pool.setup_workers.push(DeviceWorkers::new(0, 1));
        let delayed = pool.with_setup_failover(&[0], pending::<crate::Result<()>>());
        let only = pool.with_setup_failover(&[], pending::<crate::Result<()>>());
        tokio::pin!(delayed, only);
        let slot = pool.setup_workers[0].reserve_for_test();
        tokio::select! {
            _ = &mut delayed => panic!("all alternatives were busy"),
            _ = &mut only => panic!("no other local device"),
            () = tokio::time::sleep(Duration::from_millis(300)) => {}
        }
        drop(slot);
        tokio::select! {
            result = &mut delayed => assert!(matches!(result, Err(PathFailure::DeviceBusy(_)))),
            _ = &mut only => panic!("no other local device"),
            () = tokio::time::sleep(Duration::from_secs(3)) => panic!("failed to switch devices"),
        }
        drop(pool.drop_guard());
        pool.join().await;
    }

    #[test]
    fn shutdown_does_not_wait_for_a_queued_registration() {
        use crate::BufferPool;
        use crate::rdma::RdmaSocketPoolConfig;
        use std::{sync::mpsc, time::Duration};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            // Hold the sole blocking worker until shutdown has completed.
            let (release, wait) = mpsc::channel::<()>();
            let (started, running) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = wait.recv();
            });
            running.await.unwrap();
            let buffers = BufferPool::new(Vec::new());
            let pool = RdmaSocketPool::new(
                Arc::from([]),
                buffers.clone(),
                RdmaSocketPoolConfig::default(),
            )
            .unwrap();
            let mut registration = pool.start_registration().unwrap();
            drop(pool.drop_guard());
            tokio::time::timeout(Duration::from_secs(2), pool.join())
                .await
                .unwrap();
            drop(release);
            worker.await.unwrap();
            assert!(registration.changed().await.is_err());
            assert_eq!(buffers.allocated_memory(), 0);
        });
    }

    #[tokio::test]
    async fn the_pool_shares_one_initial_registration_even_if_an_attempt_leaves() {
        use crate::BufferPool;
        use crate::rdma::RdmaSocketPoolConfig;
        let buffers = BufferPool::new(Vec::new());
        let pool = RdmaSocketPool::new(
            Arc::from([]),
            buffers.clone(),
            RdmaSocketPoolConfig::default(),
        )
        .unwrap();
        assert_eq!(buffers.allocated_memory(), 0);
        drop(pool.start_registration());
        let mut joins = Vec::new();
        for _ in 0..8 {
            if let Some(receiver) = pool.start_registration() {
                joins.push(receiver);
            }
        }
        for mut receiver in joins {
            assert!(receiver.changed().await.is_err());
        }
        assert!(pool.start_registration().is_none());
        assert_eq!(buffers.allocated_memory(), 64 << 20);
        // The registration task leaves the full block available for use.
        drop(buffers.allocate(64 << 20).unwrap());
        assert_eq!(buffers.allocated_memory(), 64 << 20);
        drop(pool.drop_guard());
        pool.join().await;
    }

    async fn verify_addition(peer: &Arc<PeerState>, state: &Arc<State>) -> VerifiedSocket {
        let pool = state.socket_pool.rdma_pool().unwrap();
        let plan = pool.prepare_connect_plan(peer, state).await.unwrap();
        let batch = HandshakeBatch::new(peer).unwrap();
        pool.connect_addition(peer, state, &batch, &plan.candidates[0], next_attempt_id())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn failure_between_activation_and_publication_rolls_back() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let guard = peer.controller.pass.lock().await;
        let verified = verify_addition(&peer, state).await;
        let failed = verified.socket().clone();
        assert!(failed.sends_released() && !failed.is_active());
        assert!(!peer.contains_active(&failed));
        failed.set_error();
        tokio::task::yield_now().await;
        assert!(matches!(
            peer.admit_established(verified, 1),
            Err(PathFailure::TryNext(_))
        ));
        assert!(!failed.is_active());
        let snapshot = peer.active_snapshot();
        assert_eq!(snapshot.len(), 1);
        assert!(Arc::ptr_eq(&snapshot[0].socket, &connection.socket));
        drop(guard);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_retires_a_verified_path_before_publication() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let guard = peer.controller.pass.lock().await;
        let verified = verify_addition(&peer, state).await;
        let path = verified.socket().clone();
        let acceptor = connection.server.state().socket_pool.rdma_pool().unwrap();
        let remote = acceptor.inbound_session(path.session.token).unwrap();
        assert!(remote.member(path.accepted_id).unwrap().is_active());
        assert!(!path.is_active() && path.state.is_ok());

        // Keep the verified candidate and its rollback guard alive across
        // shutdown. Neither may keep a session open or publish after join.
        connection.shutdown().await;
        assert!(remote.is_closed() && path.session.is_closed());
        assert!(matches!(
            peer.admit_established(verified, 1),
            Err(PathFailure::TryNext(_))
        ));
        assert!(peer.active_snapshot().is_empty());
        drop(guard);
    }

    #[tokio::test]
    async fn a_late_join_rejection_retires_only_the_generation_that_sent_it() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let guard = peer.controller.pass.lock().await;
        let batch = HandshakeBatch::new(&peer).unwrap();
        let join = batch.request();
        let old = verify_addition(&peer, state).await;
        let old_path = old.socket().clone();
        connection.socket.set_error();
        let replacement = verify_addition(&peer, state).await;
        let live = replacement.socket().clone();
        peer.admit_established(replacement, 0).unwrap();

        batch.reject_join(SessionRequest::OpenBatch([1, 2]));
        batch.reject_join(SessionRequest::Join(live.session.token));
        assert!(old_path.state.is_ok());
        batch.reject_join(join);
        assert!(batch.is_closed());
        assert!(!old_path.state.is_ok());
        assert!(peer.admit_established(old, 1).is_err());
        assert!(live.state.is_ok() && peer.contains_active(&live));

        drop(guard);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn delayed_additions_cannot_cross_generations_or_take_an_occupied_slot() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let guard = peer.controller.pass.lock().await;
        let verify = || verify_addition(&peer, state);

        // Hold a successful activation across the loss of the only published QP.
        let late = verify().await;
        let stale = verify().await;
        connection.socket.set_error();
        // Do not let the controller observe this loss until a replacement
        // generation is visible. The delayed observation cannot clear it.
        assert!(peer.placement().active.is_empty());
        assert!(peer.needs_connections());
        let current = verify().await;
        let live = current.socket().clone();
        assert!(!Arc::ptr_eq(&live.session, &late.socket().session));
        peer.admit_established(current, 0).unwrap();
        live.set_stalled(true);
        let pick = || peer.pick_stripe(&Default::default()).unwrap().conn_id();
        assert_eq!(pick(), Some(live.conn_id));
        peer.observe_losses();
        assert_eq!(pick(), Some(live.conn_id));
        live.set_stalled(false);

        // A vacant slot in the wrong generation and an occupied slot in
        // the right one both require rollback, even for a healthy candidate.
        for (candidate, slot) in [(late, 1), (verify().await, 0)] {
            let path = candidate.socket().clone();
            assert_eq!(Arc::ptr_eq(&path.session, &live.session), slot == 0);
            assert!(path.state.is_ok());
            assert!(matches!(
                peer.admit_established(candidate, slot),
                Err(PathFailure::Stop(_))
            ));
            assert!(!path.state.is_ok() && !path.is_active());
            assert_eq!(peer.active_snapshot().len(), 1);
            assert!(peer.contains_active(&live) && live.state.is_ok());
        }
        // Even if the replacement subsequently loses its last path, a
        // late verification from the first generation cannot reclaim it.
        live.set_error();
        assert!(peer.live_session().is_none());
        let old = stale.socket().clone();
        assert!(matches!(
            peer.admit_established(stale, 0),
            Err(PathFailure::Stop(_))
        ));
        assert!(!old.state.is_ok());
        assert!(peer.live_session().is_none());
        let next = verify().await;
        let fresh = next.socket().clone();
        peer.admit_established(next, 0).unwrap();
        assert!(peer.contains_active(&fresh));
        assert!(!Arc::ptr_eq(&fresh.session, &old.session));
        assert!(!Arc::ptr_eq(&fresh.session, &live.session));
        drop(guard);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn replacement_can_fail_while_the_previous_sender_still_holds_admission() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let pass = peer.controller.pass.lock().await;
        let verified = verify_addition(&peer, state).await;
        let new = verified.socket().clone();
        let old = &connection.socket;
        let stale = old.session.select().unwrap();
        old.fail_during_withdrawal(
            || peer.replace(old, verified).unwrap(),
            || {
                // Waiting for the old sender must hold neither the peer
                // intent nor the membership lock. Only a probe of the new
                // occupant can close the reused slot.
                assert!(Arc::ptr_eq(&old.session.select().unwrap(), &new));
                assert!(!peer.close_if_active(&stale));
                assert!(peer.close_if_active(&new));
                assert!(!old.session.is_closed());
            },
        );
        // The old sender failed last. Only the active slot was lost.
        assert!(old.session.is_closed());
        assert_eq!(old.session.last_loss(), Some(new.conn_id));
        assert!(peer.lost_path());
        drop(pass);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn a_second_replacement_cannot_overwrite_the_pending_drain() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let guard = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let prepare = || pool.connect_stripe(&peer, state, &plan.candidates[0]);
        let old = &connection.socket;
        let server = connection.server.state().socket_pool.rdma_pool().unwrap();
        let inbound = server
            .inbound_session(old.session.token)
            .unwrap()
            .member(old.accepted_id)
            .unwrap();
        assert_eq!(inbound.conn_id, old.accepted_id);
        let first = prepare().await.unwrap();
        let live = first.socket().clone();
        assert!(
            pool.admit_replacing(&peer, state, old, first)
                .await
                .unwrap()
        );
        let second = prepare().await.unwrap();
        let rejected = second.socket().clone();
        assert!(Arc::ptr_eq(&rejected.session, &live.session));
        assert!(
            !pool
                .admit_replacing(&peer, state, &live, second)
                .await
                .unwrap()
        );
        assert!(!rejected.state.is_ok());
        assert!(live.is_active() && peer.contains_active(&live));
        {
            let stripes = peer.placement();
            let draining = stripes.draining.as_ref().unwrap();
            assert!(Arc::ptr_eq(&draining.socket, old));
            assert_eq!(draining.slot, stripes.active[0].slot);
        }

        // A late retirement still names the old physical path, even though
        // its slot has been reused in the same logical session.
        let control = live.control_context(state.clone(), None);
        let retire = || {
            pool.bootstrap_client
                .retire_path(&control, &old.accepted_id)
        };
        retire().await.unwrap();
        assert!(inbound.session.member(old.accepted_id).is_none());
        retire().await.unwrap();
        let remote = inbound.session.member(live.accepted_id).unwrap();
        assert!(remote.state.is_ok() && remote.is_active());
        assert!(live.state.is_ok() && live.is_active());
        drop((control, guard));
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn repair_joins_the_generation_of_the_remaining_draining_member() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer_snapshot().pop().unwrap();
        let connect = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let new_path = || pool.connect_stripe(&peer, state, &plan.candidates[0]);
        let first_replacement = new_path().await.unwrap();
        let failed = first_replacement.socket().clone();
        assert!(
            pool.admit_replacing(&peer, state, &connection.socket, first_replacement)
                .await
                .unwrap()
        );
        failed.set_error();
        assert!(connection.socket.state.is_ok());
        assert!(!connection.socket.is_active());
        let repaired = new_path().await.unwrap();
        assert!(Arc::ptr_eq(
            &repaired.socket().session,
            &connection.socket.session
        ));
        drop(repaired);
        drop(connect);
        connection.shutdown().await;
    }
}
