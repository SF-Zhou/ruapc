//! Outbound pool orchestration: discovery, path failover, stripe publication.
//! The per-path bootstrap transaction lives in `handshake`.

use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

use ruapc_rdma_policy::PathPreference;

use super::super::{RdmaPeerAdvertisement, RdmaService as _, RdmaSocket};
use super::super::{probe_connection, rdma_service::RDMA_BOOTSTRAP_PROTOCOL_VERSION};
use super::handshake::{EstablishedSocket, HandshakeBatch};
use super::placement::PathCandidate;
use super::reconcile::PEER_BACKOFF_KEY;
use super::setup::at_stage;
use super::{PeerState, RdmaPathInfo, RdmaSocketPool, Stripe};
use crate::{Error, ErrorKind, Result, Socket, State};

impl RdmaSocketPool {
    const ADVERTISEMENT_CACHE_TTL: Duration = Duration::from_secs(30);

    pub(super) async fn connect_peer(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        avoided_remote_nics: &HashSet<String>,
    ) -> Result<Socket> {
        self.ensure_maintenance_task(state);
        self.ensure_probe_task(state);
        peer.prune_dead();
        if let Some(socket) = peer.pick_stripe(&peer.active_view(), avoided_remote_nics) {
            return Ok(socket);
        }

        // The controller continues driving the remaining handshakes after
        // publication wakes the waiters. Only a miss needs the final outcome.
        let result = match self.prepare_connect_plan(peer, state).await {
            Ok(plan) => {
                self.place_paths(peer, state, plan, avoided_remote_nics)
                    .await
            }
            Err(err) => Err(PathFailure::Stop(err)),
        };
        match &result {
            Ok(_) => self.clear_reconnect_failure(peer, PEER_BACKOFF_KEY),
            Err(failure) if !failure.is_local() => {
                self.record_reconnect_failure(peer, PEER_BACKOFF_KEY);
            }
            Err(_) => {}
        }
        let stripes = peer.active_view();
        if let Some(socket) = peer
            .pick_stripe(&stripes, avoided_remote_nics)
            .or_else(|| peer.pick_stripe(&stripes, &HashSet::new()))
        {
            return Ok(socket);
        }
        match result {
            Err(failure) => Err(failure.into_error()),
            Ok(_) => Err(ErrorKind::ConnectionClosed.into()),
        }
    }

    /// An activation reply is evidence of bidirectional data-plane delivery
    /// on this exact QP. Bound the wait independently of the slower RC retry
    /// timer so an unreachable pair can give way to another local route.
    pub(super) async fn connect_addition(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        batch: &HandshakeBatch,
        candidate: &PathCandidate,
        attempt_id: u64,
    ) -> PathResult<EstablishedSocket> {
        let established = self
            .prepare_stripe(peer, state, candidate, batch, attempt_id)
            .await?;
        let socket = &established.socket;
        socket.release_sends();
        let budget = self.bootstrap_client.timeout.min(Duration::from_secs(1));
        let control = socket.control_context(state.clone(), Some(Instant::now() + budget));
        Box::pin(self.bootstrap_client.activate_path(&control, &()))
            .await
            .map_err(|err| self.verification_failure(peer, socket, err))?;
        Ok(established)
    }

    fn verification_failure(
        &self,
        peer: &PeerState,
        socket: &RdmaSocket,
        err: Error,
    ) -> PathFailure {
        // Admission and allocation failures say nothing about the NIC pair.
        if matches!(
            err.kind,
            ErrorKind::ConnectionClosed
                | ErrorKind::RdmaSendFailed
                | ErrorKind::RdmaRecvFailed
                | ErrorKind::Timeout
                | ErrorKind::RdmaReadTimeout
        ) {
            self.blacklist_path(peer, &socket.path);
            PathFailure::TryNext(err)
        } else {
            PathFailure::Stop(err)
        }
    }

    /// Fetches the peer's device list and enumerates the compatible path
    /// candidates: everything a placement decision towards this peer needs.
    pub(super) async fn prepare_connect_plan(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
    ) -> Result<ConnectPlan> {
        let remote_info = self.fetch_peer_advertisement(peer, state).await?;
        let candidates = match self.enumerate_path_candidates(&remote_info) {
            Ok(candidates) => candidates,
            Err(err) => {
                self.invalidate_advertisement_cache(peer);
                return Err(at_stage(&format!("select paths to {}", peer.endpoint), err));
            }
        };
        tracing::debug!(peer = %peer.endpoint, remote_devices = remote_info.devices.len(), candidates = candidates.len(), "RDMA connection paths enumerated");
        Ok(ConnectPlan {
            remote_info,
            candidates,
        })
    }

    /// A placement attempt includes the staged path's physical probe when
    /// replacing a stripe. Discard failed pairs for this entire pass, even
    /// when the soft blacklist would otherwise allow them as a last resort.
    pub(super) async fn with_path_failover<T, F>(
        &self,
        peer: &PeerState,
        plan: &mut ConnectPlan,
        preference: PathPreference<'_>,
        existing: &[RdmaPathInfo],
        attempt: impl Fn(PathCandidate) -> F,
    ) -> PathResult<T>
    where
        F: Future<Output = PathResult<T>>,
    {
        let mut last_failure = None;
        let mut attempted = 0;
        let failure = loop {
            let candidate = match self.select_candidate(
                peer,
                &plan.candidates,
                preference,
                &plan.remote_info,
                existing,
            ) {
                Ok(candidate) => candidate,
                Err(err) => {
                    if let Some(failure) = last_failure {
                        break failure;
                    }
                    return Err(PathFailure::Stop(at_stage(
                        &format!("select path to {}", peer.endpoint),
                        err,
                    )));
                }
            };
            attempted += 1;
            // No further filtering is needed for the final pair. Transfer
            // its owned device names directly into the handshake future.
            if plan.candidates.len() == 1 {
                let only = plan.candidates.pop().unwrap();
                match attempt(only).await {
                    Ok(value) => return Ok(value),
                    Err(failure) => break failure,
                }
            }
            let failure = match attempt(candidate.clone()).await {
                Ok(value) => return Ok(value),
                Err(failure) => failure,
            };
            let candidate = candidate.clone();
            if !plan.discard_failed(&candidate, &failure) {
                return Err(failure);
            }
            tracing::debug!(
                peer = %peer.endpoint, ?failure, remaining_candidates = plan.candidates.len(),
                "RDMA connection attempt failed"
            );
            if plan.candidates.is_empty() {
                break failure;
            }
            last_failure = Some(failure);
        };
        Err(failure.map_error(|err| {
            at_stage(
                &format!(
                    "path failover exhausted {attempted} attempts to {}",
                    peer.endpoint
                ),
                err,
            )
        }))
    }

    /// Admits one established connection into request rotation.
    /// Commit rollback and make the socket routable before exposing the snapshot.
    pub(super) fn admit_established(
        &self,
        peer: &Arc<PeerState>,
        established: EstablishedSocket,
        slot: usize,
    ) -> PathResult<()> {
        let EstablishedSocket { socket, rollback } = established;
        let mut stripes = peer.lock_stripes();
        // The failure watcher checks membership under this lock. A failure
        // it already observed must leave the rollback guard armed.
        if !socket.state.is_ok() || !socket.is_path_verified() {
            return Err(PathFailure::TryNext(ErrorKind::ConnectionClosed.into()));
        }
        // A delayed completion cannot claim an occupied slot or join a
        // replacement generation. Session identity uses the local Arc.
        if stripes
            .active
            .iter()
            .chain(&stripes.draining)
            .any(|member| {
                member.socket.state.is_ok() && !Arc::ptr_eq(&member.socket.session, &socket.session)
            })
            || stripes.active.iter().any(|member| {
                member.slot == slot
                    && member.socket.path.remote.device == socket.path.remote.device
                    && member.socket.state.is_ok()
            })
        {
            return Err(PathFailure::Stop(ErrorKind::ConnectionClosed.into()));
        }
        let conn_id = socket.conn_id;
        rollback.disarm();
        socket.mark_active();
        stripes.active.push(Stripe { socket, slot });
        drop(stripes);
        peer.published.notify_waiters();
        tracing::debug!(peer = %peer.endpoint, conn_id, "RDMA stripe verified and published");
        Ok(())
    }

    /// Replaces `victim` only if it is still in rotation. The replacement is
    /// never visible unless its registration can be committed.
    pub(super) async fn admit_replacing(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        victim: &Arc<RdmaSocket>,
        established: EstablishedSocket,
    ) -> PathResult<bool> {
        let EstablishedSocket { socket, rollback } = established;
        // The last active member can fail between placement and handshake.
        // A new session cannot coordinate a drain in the previous generation.
        if !Arc::ptr_eq(&socket.session, &victim.session) {
            return Ok(false);
        }
        // Until this two-way exchange completes, both selection snapshots
        // continue to serve the incumbent. Only physical traffic uses B.
        socket.release_sends();
        let deadline = Instant::now() + self.bootstrap_client.timeout;
        probe_connection(&socket, state, self.bootstrap_client.timeout)
            .await
            .map_err(|err| self.verification_failure(peer, &socket, err))?;
        let control = socket.control_context(state.clone(), Some(deadline));
        Box::pin(self.bootstrap_client.activate_path(&control, &()))
            .await
            .map_err(PathFailure::Stop)?;
        // The failure watcher checks membership under this same lock. Either
        // we see an already failed candidate and keep the incumbent, or its
        // watcher observes a published member and schedules recovery.
        let mut stripes = peer.lock_stripes();
        if !socket.state.is_ok() {
            return Err(PathFailure::Stop(ErrorKind::ConnectionClosed.into()));
        }
        let Some(position) = stripes
            .active
            .iter()
            .position(|stripe| Arc::ptr_eq(&stripe.socket, victim))
        else {
            drop(stripes);
            tracing::debug!(
                peer = %peer.endpoint,
                conn_id = socket.conn_id,
                previous_conn_id = victim.conn_id,
                "RDMA replacement discarded; previous stripe is no longer active"
            );
            return Ok(false);
        };
        if !victim.state.is_ok() || !victim.is_active() {
            return Ok(false);
        }
        let slot = if victim.path.remote.device == socket.path.remote.device {
            stripes.active[position].slot
        } else {
            // Swaps run only when the controller has no concurrent additions.
            super::slots::Reservations::default()
                .vacant(&stripes.active, &socket.path.remote.device)
        };
        rollback.disarm();
        let victim = std::mem::replace(
            &mut stripes.active[position],
            Stripe {
                socket: socket.clone(),
                slot,
            },
        );
        stripes.draining.push(victim.clone());
        // Session selection reads phases independently of the peer snapshot.
        // Enable the verified member before excluding submissions on the old
        // one, then publish a snapshot whose new member is already routable.
        socket.mark_active();
        victim.socket.mark_draining();
        drop(stripes);
        peer.published.notify_waiters();
        tracing::debug!(peer = %peer.endpoint, conn_id = socket.conn_id, previous_conn_id = victim.socket.conn_id, "RDMA replacement verified and published");
        self.drain_then_close(peer, state, victim.socket);
        Ok(true)
    }

    pub(super) async fn discover_for_placement(
        &self,
        peer: &PeerState,
        state: &Arc<State>,
    ) -> Result<bool> {
        if Self::get_cached_advertisement(peer).is_some() {
            return Ok(false);
        }
        self.fetch_peer_advertisement(peer, state).await?;
        Ok(true)
    }

    async fn fetch_peer_advertisement(
        &self,
        peer: &PeerState,
        state: &Arc<State>,
    ) -> Result<Arc<RdmaPeerAdvertisement>> {
        if let Some(info) = Self::get_cached_advertisement(peer) {
            tracing::debug!(peer = %peer.endpoint, devices = info.devices.len(), "using cached RDMA advertisement");
            return Ok(info);
        }

        let ctx = peer.bootstrap_context(state);
        let info = self
            .bootstrap_client
            .discover(&ctx, &())
            .await
            .map_err(|err| at_stage(&format!("discover peer {}", peer.endpoint), err))?;
        if info.protocol_version != RDMA_BOOTSTRAP_PROTOCOL_VERSION {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA peer {} advertised unsupported bootstrap protocol version {} (expected {})",
                    peer.endpoint, info.protocol_version, RDMA_BOOTSTRAP_PROTOCOL_VERSION
                ),
            ));
        }
        let info = Arc::new(info);
        peer.meta.lock().unwrap().device_cache = Some(CachedPeerAdvertisement {
            info: info.clone(),
            cached_at: Instant::now(),
        });
        Ok(info)
    }

    fn get_cached_advertisement(peer: &PeerState) -> Option<Arc<RdmaPeerAdvertisement>> {
        let meta = peer.meta.lock().unwrap();
        let cached = meta.device_cache.as_ref()?;
        if cached.cached_at.elapsed() < Self::ADVERTISEMENT_CACHE_TTL {
            Some(cached.info.clone())
        } else {
            None
        }
    }

    /// A send retry can reuse a healthy sibling immediately when discovery
    /// confirms there is no other remote device to wait for.
    pub(super) fn all_remotes_avoided(peer: &PeerState, avoided: &HashSet<String>) -> bool {
        !avoided.is_empty()
            && Self::get_cached_advertisement(peer).is_some_and(|info| {
                info.devices
                    .iter()
                    .all(|device| avoided.contains(&device.name))
            })
    }

    pub(super) fn invalidate_advertisement_cache(&self, peer: &PeerState) {
        peer.meta.lock().unwrap().device_cache = None;
    }
}

pub(super) type PathResult<T> = std::result::Result<T, PathFailure>;

/// Classify errors at the failing stage. An Overloaded response from a
/// remote handler and a full local CQ require different recovery actions.
#[derive(Debug)]
pub(super) enum PathFailure {
    /// A different pair may work.
    TryNext(Error),
    /// Only a different local device or a smaller CQ reservation may work.
    DeviceFull(Error),
    /// Prepare was refused. Do not try more GIDs on the same remote NIC.
    PrepareOverloaded(Error),
    /// Local setup or registration failed. Do not penalize the peer.
    Local(Error),
    /// Stop this pass, including when activation may have succeeded.
    Stop(Error),
}

impl PathFailure {
    pub(super) fn is_local(&self) -> bool {
        matches!(self, Self::Local(_) | Self::DeviceFull(_))
    }

    pub(super) fn map_error(self, f: impl FnOnce(Error) -> Error) -> Self {
        match self {
            Self::TryNext(err) => Self::TryNext(f(err)),
            Self::DeviceFull(err) => Self::DeviceFull(f(err)),
            Self::PrepareOverloaded(err) => Self::PrepareOverloaded(f(err)),
            Self::Local(err) => Self::Local(f(err)),
            Self::Stop(err) => Self::Stop(f(err)),
        }
    }

    pub(super) fn into_error(self) -> Error {
        match self {
            Self::TryNext(err)
            | Self::DeviceFull(err)
            | Self::PrepareOverloaded(err)
            | Self::Local(err)
            | Self::Stop(err) => err,
        }
    }
}

/// Advertised devices and the compatible paths derived from them.
#[derive(Clone)]
pub(super) struct ConnectPlan {
    pub(super) remote_info: Arc<RdmaPeerAdvertisement>,
    pub(super) candidates: Vec<PathCandidate>,
}

impl ConnectPlan {
    /// Discard only routes ruled out by this failure. Returns false if the
    /// failure was independent of the selected route.
    pub(super) fn discard_failed(
        &mut self,
        candidate: &PathCandidate,
        failure: &PathFailure,
    ) -> bool {
        match failure {
            PathFailure::TryNext(_) => self.candidates.retain(|other| other.path != candidate.path),
            PathFailure::DeviceFull(_) => self.candidates.retain(|other| {
                other.local_device_index != candidate.local_device_index
                    || other
                        .config
                        .may_need_fewer_cq_entries_than(&candidate.config)
            }),
            PathFailure::PrepareOverloaded(_) => self
                .candidates
                .retain(|other| other.path.remote.device != candidate.path.remote.device),
            PathFailure::Local(_) | PathFailure::Stop(_) => return false,
        }
        true
    }
}

pub(super) struct CachedPeerAdvertisement {
    info: Arc<RdmaPeerAdvertisement>,
    cached_at: Instant,
}
