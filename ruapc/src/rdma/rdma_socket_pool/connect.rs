//! Outbound pool orchestration: discovery, path failover, stripe publication.
//! The per-path bootstrap transaction lives in `handshake`.

use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

use super::super::{RdmaPeerAdvertisement, RdmaService as _, RdmaSocket};
use super::super::{probe_connection, rdma_service::RDMA_BOOTSTRAP_PROTOCOL_VERSION};
use super::handshake::EstablishedSocket;
use super::placement::PathCandidate;
use super::reconcile::PEER_BACKOFF_KEY;
use super::setup::at_stage;
use super::{PeerState, RdmaSocketPool, Stripe};
use crate::rdma_policy::PathPreference;
use crate::{Error, ErrorKind, Result, Socket, State};

impl RdmaSocketPool {
    const ADVERTISEMENT_CACHE_TTL: Duration = Duration::from_secs(30);

    pub(super) async fn connect_peer(
        &self,
        peer: &Arc<PeerState>,
        state: &Arc<State>,
        avoided_remote_nics: &HashSet<String>,
    ) -> Result<Socket> {
        let endpoint = &peer.endpoint;
        self.ensure_maintenance_task(state);
        self.ensure_probe_task(state);
        // Preserve recovery intent before removing failed stripes, including
        // when this foreground reconnect fails and no new requests arrive.
        peer.prune_dead();
        // Re-check under the connect lock: another task may have connected.
        let existing = peer.active_snapshot();
        if let Some(socket) = peer.pick_stripe(&existing, avoided_remote_nics) {
            return Ok(socket);
        }

        let fallback = (!avoided_remote_nics.is_empty())
            .then(|| peer.pick_stripe(&existing, &HashSet::new()))
            .flatten();
        let failed = |_: &Error| self.record_reconnect_failure(peer, PEER_BACKOFF_KEY);
        let mut plan = match self
            .prepare_connect_plan(peer, state)
            .await
            .inspect_err(failed)
        {
            Ok(plan) => plan,
            Err(err) if fallback.is_some() => {
                tracing::debug!(peer = %endpoint, %err, "RDMA discovery failed; using existing stripe");
                return Ok(fallback.expect("checked above"));
            }
            Err(err) => return Err(err),
        };
        if !avoided_remote_nics.is_empty()
            && !plan
                .candidates
                .iter()
                .any(|candidate| !avoided_remote_nics.contains(&candidate.path.remote.device))
            && let Some(socket) = fallback
        {
            return Ok(socket);
        }
        let preference = PathPreference {
            remote_device: None,
            avoided_remote_nics,
        };

        let healthy = existing
            .iter()
            .filter(|stripe| stripe.socket.state.is_ok())
            .count();
        let max_connections = self.config.peers.preconnect_max_per_peer as usize;
        if healthy >= max_connections {
            return fallback.ok_or_else(|| {
                Error::new(
                    ErrorKind::Overloaded,
                    format!(
                        "RDMA peer {endpoint} reached preconnect_max_per_peer ({max_connections})"
                    ),
                )
            });
        }
        // Publish one path for this acquisition. The controller can answer its
        // waiters before starting another placement action.
        let result = self
            .with_path_failover(
                peer,
                &mut plan,
                preference,
                &existing,
                |candidate| async move {
                    let established = self.connect_stripe(peer, state, &candidate, false).await?;
                    self.admit_established(peer, established)
                },
            )
            .await;
        let stripe = match result {
            Ok(stripe) => stripe,
            Err(failure) => {
                if !failure.is_local() {
                    self.record_reconnect_failure(peer, PEER_BACKOFF_KEY);
                }
                let err = failure.into_error();
                let Some(fallback) = fallback else {
                    return Err(err);
                };
                tracing::debug!(peer = %endpoint, %err, "RDMA additional connection failed; using existing stripe");
                return Ok(fallback);
            }
        };
        self.clear_reconnect_failure(peer, PEER_BACKOFF_KEY);
        Ok(Socket::from(&stripe.socket))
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
        existing: &[Stripe],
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
            match &failure {
                PathFailure::TryNext(_) => {
                    let path = candidate.path.clone();
                    plan.candidates.retain(|other| other.path != path);
                }
                PathFailure::DeviceFull(_) => {
                    let index = candidate.local_device_index;
                    let rejected = candidate.config;
                    plan.candidates.retain(|other| {
                        other.local_device_index != index
                            || other.config.may_need_fewer_cq_entries_than(&rejected)
                    });
                }
                PathFailure::PrepareOverloaded(_) => {
                    let remote = candidate.path.remote.device.clone();
                    plan.candidates
                        .retain(|other| other.path.remote.device != remote);
                }
                PathFailure::Local(_) | PathFailure::Stop(_) => return Err(failure),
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
    ) -> PathResult<Stripe> {
        let EstablishedSocket { socket, rollback } = established;
        let mut stripes = peer.lock_stripes();
        // The failure watcher checks membership under this lock. A failure
        // it already observed must leave the rollback guard armed.
        if !socket.state.is_ok() {
            return Err(PathFailure::TryNext(ErrorKind::ConnectionClosed.into()));
        }
        let stripe = Stripe { socket };
        rollback.disarm();
        stripes.active.push(stripe.clone());
        stripe.socket.activate_published();
        drop(stripes);
        tracing::debug!(peer = %peer.endpoint, conn_id = stripe.socket.conn_id, "RDMA stripe published; activation requested");
        Ok(stripe)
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
        // A fresh Open cannot coordinate a drain in the previous generation.
        if !Arc::ptr_eq(&socket.session, &victim.session) {
            return Ok(false);
        }
        // Until this two-way exchange completes, both selection snapshots
        // continue to serve the incumbent. Only physical traffic uses B.
        socket.release_sends();
        let deadline = Instant::now() + self.bootstrap_client.timeout;
        if let Err(err) = probe_connection(&socket, state, self.bootstrap_client.timeout).await {
            // This QP was never published, so prune_dead cannot penalize it.
            // Admission and allocation failures say nothing about this pair.
            if matches!(
                err.kind,
                ErrorKind::ConnectionClosed
                    | ErrorKind::RdmaSendFailed
                    | ErrorKind::RdmaRecvFailed
                    | ErrorKind::Timeout
                    | ErrorKind::RdmaReadTimeout
            ) {
                self.blacklist_path(peer, &socket.path);
                return Err(PathFailure::TryNext(err));
            }
            return Err(PathFailure::Stop(err));
        }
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
        rollback.disarm();
        stripes.active.push(Stripe {
            socket: socket.clone(),
        });
        let victim = stripes.active.remove(position);
        stripes.draining.push(victim.clone());
        // Session selection reads phases independently of the peer snapshot.
        // Enable the verified member before excluding submissions on the old
        // one, then publish a snapshot whose new member is already routable.
        socket.activate_published();
        victim.socket.mark_draining();
        drop(stripes);
        tracing::debug!(peer = %peer.endpoint, conn_id = socket.conn_id, previous_conn_id = victim.socket.conn_id, "RDMA replacement published; activation requested");
        self.drain_then_close(peer, state, victim.socket);
        Ok(true)
    }

    pub(super) async fn discover_for_placement(
        &self,
        peer: &PeerState,
        state: &Arc<State>,
    ) -> Result<bool> {
        if self.get_cached_advertisement(peer).is_some() {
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
        if let Some(info) = self.get_cached_advertisement(peer) {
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

    fn get_cached_advertisement(&self, peer: &PeerState) -> Option<Arc<RdmaPeerAdvertisement>> {
        let meta = peer.meta.lock().unwrap();
        let cached = meta.device_cache.as_ref()?;
        if cached.cached_at.elapsed() < Self::ADVERTISEMENT_CACHE_TTL {
            Some(cached.info.clone())
        } else {
            None
        }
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
pub(super) struct ConnectPlan {
    pub(super) remote_info: Arc<RdmaPeerAdvertisement>,
    pub(super) candidates: Vec<PathCandidate>,
}

pub(super) struct CachedPeerAdvertisement {
    info: Arc<RdmaPeerAdvertisement>,
    cached_at: Instant,
}
