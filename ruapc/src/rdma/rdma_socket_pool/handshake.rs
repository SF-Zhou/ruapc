//! One outbound connection attempt. Pool placement and publication live in
//! `connect`; local verbs/resource setup is shared with the acceptor in `setup`.

use std::{sync::Arc, time::Instant};

use tracing::Instrument as _;

use super::super::{
    ConnectionLease, DeviceSelection, PrepareConnectionRequest, RdmaConnectionLimits,
    RdmaService as _, RdmaSession, RdmaSocket,
};
use super::super::{endpoint::SessionRequest, rdma_service::DrainPathRequest};
use super::connect::{PathFailure, PathResult};
use super::placement::PathCandidate;
use super::setup::at_stage;
use super::{PeerState, RdmaSocketPool, next_attempt_id};
use crate::{Client, Context, Error, ErrorKind, State, TaskSupervisorHandle};

/// Owns rollback from the moment the peer returns a valid lease until the
/// socket is published. Dropping the handshake future or an unpublished stripe
/// closes the local QP and schedules peer cleanup with a fresh deadline.
pub(super) struct BootstrapRollback {
    socket: Option<Arc<RdmaSocket>>,
    lease: Option<ConnectionLease>,
    staged: Option<DrainPathRequest>,
    supervisor: TaskSupervisorHandle,
    client: Client,
    context: Context,
}

impl BootstrapRollback {
    fn new(
        pool: &RdmaSocketPool,
        peer: &PeerState,
        state: &Arc<State>,
        lease: ConnectionLease,
    ) -> Self {
        Self {
            socket: None,
            lease: Some(lease),
            staged: None,
            supervisor: pool.task_supervisor.handle(),
            client: pool.bootstrap_client.clone(),
            context: peer.bootstrap_context(state),
        }
    }

    pub(super) fn disarm(mut self) {
        self.lease = None;
    }
}

impl Drop for BootstrapRollback {
    fn drop(&mut self) {
        let Some(lease) = self.lease.take() else {
            return;
        };
        if let Some(socket) = &self.socket {
            socket.set_error();
        }
        let staged = self.staged.take();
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

pub(super) struct EstablishedSocket {
    pub(super) socket: Arc<RdmaSocket>,
    pub(super) rollback: BootstrapRollback,
}

impl RdmaSocketPool {
    /// Prepare -> exchange -> connect/register. Publication and the first
    /// data-plane activation, which retires the acceptor's lease, are the
    /// caller's responsibility.
    pub(super) async fn connect_stripe(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        candidate: &PathCandidate,
        replacement: bool,
    ) -> PathResult<EstablishedSocket> {
        let attempt_id = next_attempt_id();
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
            let result = self.establish_connection(peer, state, candidate, attempt_id, replacement).await;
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

    async fn establish_connection(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        candidate: &PathCandidate,
        attempt_id: u64,
        replacement: bool,
    ) -> PathResult<EstablishedSocket> {
        let local = self
            .prepare_local_connection(
                candidate.local_device_index,
                &DeviceSelection {
                    device_name: candidate.path.local.device.clone(),
                    port_num: candidate.path.local.port_num,
                    gid_index: candidate.path.local.gid_index,
                },
                candidate.config,
            )
            .map_err(|err| match err.kind {
                ErrorKind::Overloaded => PathFailure::DeviceFull(err),
                _ => PathFailure::Local(err),
            })?;
        tracing::Span::current().record("local_qp", local.endpoint.qp_num);
        // The peer's connect lock serializes handshakes. Take a fresh view
        // here because an earlier candidate or the last live path could
        // have failed since discovery. Never join via another address group.
        let session = peer.live_session();
        let membership = match (&session, replacement) {
            (Some(s), true) => SessionRequest::StageReplacement(s.token),
            (Some(s), false) => SessionRequest::Join(s.token),
            (None, true) => return Err(PathFailure::Local(ErrorKind::ConnectionClosed.into())),
            (None, false) => SessionRequest::Open,
        };
        let request = PrepareConnectionRequest {
            session: membership,
            attempt_id,
            endpoint: local.endpoint,
            source_device: candidate.path.local.device.clone(),
            same_connectivity_domain: candidate.path.same_connectivity_domain,
            target: candidate.remote.clone(),
            limits: RdmaConnectionLimits::from(local.config),
            traffic_class: local.config.traffic_class,
        };
        let ctx = peer.bootstrap_context(state);
        let prepared_at = Instant::now();
        let response = self
            .bootstrap_client
            .prepare_connection(&ctx, &request)
            .await
            .map_err(|err| {
                self.invalidate_advertisement_cache(peer);
                let err = at_stage("peer prepare RPC", err);
                match err.kind {
                    // The acceptor's CQ can be full on just this NIC.
                    ErrorKind::Overloaded => PathFailure::PrepareOverloaded(err),
                    // A provider can reject just this route on the acceptor.
                    ErrorKind::RdmaError(ruapc_rdma::ErrorKind::IBModifyQueuePairFail) => {
                        PathFailure::TryNext(err)
                    }
                    _ => PathFailure::Stop(err),
                }
            })?;
        // Only cancel a lease belonging to this attempt. A lost/malformed lease
        // response is reclaimed by the acceptor's finite preparation lease.
        let mut rollback = (response.lease.attempt_id == attempt_id
            && response.lease.accepted_connection_id != 0)
            .then(|| BootstrapRollback::new(self, peer, state, response.lease));
        response.validate_for(&request).map_err(|err| {
            self.invalidate_advertisement_cache(peer);
            PathFailure::Stop(at_stage("validate prepare response", err))
        })?;
        let mut rollback = rollback.take().expect("validated connection lease");
        tracing::Span::current().record("remote_qp", response.endpoint.qp_num);
        tracing::debug!(
            accepted_conn_id = response.lease.accepted_connection_id,
            "RDMA peer prepared"
        );
        local.connect(self, &response.endpoint).map_err(|err| {
            self.blacklist_path(peer, &candidate.path);
            PathFailure::TryNext(err)
        })?;
        let session = session.unwrap_or_else(|| {
            RdmaSession::new(response.session_token, Arc::downgrade(&state.waiter))
        });
        tracing::Span::current().record("session_id", session.conn_id);
        let socket = local
            .register(
                self,
                state,
                candidate.path.clone(),
                response.endpoint.registration_domain,
                session,
                Some((peer, response.lease.accepted_connection_id)),
            )
            .map_err(PathFailure::Local)?;
        if replacement {
            // An activation reply can be lost after the acceptor already
            // published the candidate. Its original prepare lease is then gone.
            rollback.staged = Some(DrainPathRequest::for_path(&socket, 0));
        }
        rollback.socket = Some(socket.clone());
        tracing::Span::current().record("conn_id", socket.conn_id);
        // The acceptor closes the connection unless activation arrives within
        // its lease, which started no earlier than our prepare request. Keep
        // half the lease for publication and the activation round trip.
        let lease_budget = std::time::Duration::from_millis(self.config.peers.connect_lease_ms) / 2;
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
        Ok(EstablishedSocket { socket, rollback })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rdma::test_utils::RdmaConnection;

    #[tokio::test]
    async fn failure_between_registration_and_publication_rolls_back() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let guard = peer.connect.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let established = pool
            .connect_stripe(&peer, state, &plan.candidates[0], false)
            .await
            .unwrap();
        let failed = established.socket.clone();
        failed.set_error();
        tokio::task::yield_now().await;
        assert!(matches!(
            pool.admit_established(&peer, established),
            Err(PathFailure::TryNext(_))
        ));
        assert!(!failed.sends_released());
        let snapshot = peer.active_snapshot();
        assert_eq!(snapshot.len(), 1);
        assert!(Arc::ptr_eq(&snapshot[0].socket, &connection.socket));
        drop(guard);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn repair_joins_the_generation_of_the_remaining_draining_member() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let connect = peer.connect.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let new_path = || pool.connect_stripe(&peer, state, &plan.candidates[0], true);
        let first_replacement = new_path().await.unwrap();
        let failed = first_replacement.socket.clone();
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
            &repaired.socket.session,
            &connection.socket.session
        ));
        drop(repaired);
        drop(connect);
        connection.shutdown().await;
    }
}
