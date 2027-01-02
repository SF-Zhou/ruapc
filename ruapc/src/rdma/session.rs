//! A session owns RPC correlation, never a QP or its DMA resources.

mod pending;
mod placement;
pub(super) use placement::{AdmissionError, Placement, Stripe};

use std::{
    fmt,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Instant,
};

use arc_swap::ArcSwap;
use crossbeam_utils::CachePadded;
use ruapc_rdma_policy::route::RouteRank;
use ruapc_wire::RdmaBinding;
use tokio::sync::{Notify, mpsc::Sender};

use super::rdma_socket_pool::InboundSessions;
use super::{RdmaBandwidthLimiter, RdmaService, RdmaSocket, RdmaState, SendReservations};
use crate::{Buffer, Client, Error, ErrorKind, MsgMeta, Result, State, Waiter, task::next_conn_id};

/// Observe load without taking a strong reference to every socket or QP.
/// Only the selected socket can authorize an actual submission.
#[derive(Clone)]
struct Member {
    id: u64,
    /// Only committed outbound paths have a placement slot.
    slot: Option<usize>,
    #[cfg(target_os = "linux")]
    group: usize,
    socket: Weak<RdmaSocket>,
    state: Arc<RdmaState>,
    pending: Sender<Buffer>,
    limiter: Arc<RdmaBandwidthLimiter>,
}

impl Member {
    fn selectable(&self) -> bool {
        self.state.is_active() && self.state.is_ok()
    }

    fn live(&self) -> Option<Arc<RdmaSocket>> {
        self.socket
            .upgrade()
            .filter(|path| path.is_active() && path.state.is_ok())
    }
}

#[derive(Clone, Default)]
struct Members {
    /// The last active outbound loss and the remaining paths are published
    /// together. A peer can observe the loss even after the last QP is gone.
    last_loss: Option<u64>,
    all: Vec<Member>,
    /// Registration order, projected at membership changes only.
    active: Vec<usize>,
    #[cfg(target_os = "linux")]
    groups: Vec<PathGroup>,
}

// Indices refer to Members::all in this snapshot only. Class routing
// shares the physical membership and weak handles with ordinary RPCs.
#[cfg(target_os = "linux")]
#[derive(Clone)]
struct PathGroup {
    path: super::RdmaPathInfo,
    remote_domain: u64,
    activity: Arc<Activity>,
    indices: Vec<usize>,
}

#[cfg(target_os = "linux")]
impl PathGroup {
    fn matches(&self, path: &super::RdmaPathInfo, remote_domain: u64) -> bool {
        self.remote_domain == remote_domain
            && self.path.local == path.local
            && self.path.remote == path.remote
    }
}

impl Members {
    fn attach(
        &mut self,
        member: Member,
        #[cfg(target_os = "linux")] path: &super::RdmaPathInfo,
        #[cfg(target_os = "linux")] remote_domain: u64,
    ) {
        #[cfg(target_os = "linux")]
        let member = {
            let group = self
                .groups
                .iter()
                .position(|g| g.matches(path, remote_domain))
                .unwrap_or_else(|| {
                    self.groups.push(PathGroup {
                        path: path.clone(),
                        remote_domain,
                        activity: Arc::new(Activity::new()),
                        indices: Vec::new(),
                    });
                    self.groups.len() - 1
                });
            Member { group, ..member }
        };
        self.all.push(member);
    }

    fn remove(&mut self, index: usize) {
        #[cfg(target_os = "linux")]
        let group = self.all[index].group;
        self.all.remove(index);
        #[cfg(target_os = "linux")]
        if !self.all.iter().any(|m| m.group == group) {
            self.groups.remove(group);
            for m in &mut self.all {
                if m.group > group {
                    m.group -= 1;
                }
            }
        }
    }

    /// Prepared and draining members keep the generation alive, but consume
    /// neither a rotation ticket nor a position in a managed partition.
    fn project(&mut self, withdrawing: Option<u64>) {
        self.active.clear();
        #[cfg(target_os = "linux")]
        for group in &mut self.groups {
            group.indices.clear();
        }
        for (i, m) in self.all.iter().enumerate() {
            // An error can precede detach. Keep a committed outbound slot
            // assigned until detach publishes its loss. Readers recheck
            // health before choosing a route.
            if Some(m.id) != withdrawing
                && m.state.is_active()
                && (m.slot.is_some() || m.state.is_ok())
            {
                self.active.push(i);
                #[cfg(target_os = "linux")]
                self.groups[m.group].indices.push(i);
            }
        }
    }

    fn rotated(&self, cursor: &AtomicUsize) -> impl Iterator<Item = &Member> + Clone {
        let start = match self.active.len() {
            0 | 1 => 0,
            n => cursor.fetch_add(1, Ordering::Relaxed) % n,
        };
        let (head, tail) = self.active.split_at(start);
        tail.iter().chain(head).map(|&i| &self.all[i])
    }
}

/// Prefer the first minimum in the caller's rotated order. A verified,
/// idle path has the minimum (default) rank. Leave later weak members
/// untouched.
#[inline]
fn best_route<T, R: Ord + Default>(
    mut paths: impl Iterator<Item = T>,
    mut rank: impl FnMut(&T) -> R,
) -> Option<T> {
    let mut best = paths.next()?;
    let mut best_rank = rank(&best);
    while best_rank != R::default()
        && let Some(path) = paths.next()
    {
        let candidate = rank(&path);
        if candidate < best_rank {
            best = path;
            best_rank = candidate;
        }
    }
    Some(best)
}

/// Only managed requests are classified. A write target includes the
/// reverse RPC which initiates a READ on the client.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
pub(crate) enum ManagedTraffic {
    Request,
    ReadSource,
    WriteTarget,
}

#[cfg(target_os = "linux")]
struct Activity {
    epoch: Instant,
    last_ms: [std::sync::atomic::AtomicU64; 3],
    cursor: [AtomicUsize; 3],
}

#[cfg(target_os = "linux")]
impl Activity {
    fn new() -> Self {
        Self {
            epoch: Instant::now(),
            last_ms: Default::default(),
            cursor: Default::default(),
        }
    }

    /// Class information is advisory. Refresh each timestamp at most once
    /// per millisecond and forget idle classes after a few round trips.
    fn group(
        &self,
        traffic: ManagedTraffic,
        now: Instant,
        width: usize,
    ) -> Option<std::ops::Range<usize>> {
        const ACTIVE_MS: u64 = 4;
        let ms = now.saturating_duration_since(self.epoch).as_millis() as u64 + 1;
        let index = traffic as usize;
        let last = &self.last_ms[index];
        if last.load(Ordering::Relaxed) < ms {
            last.fetch_max(ms, Ordering::Relaxed);
        }
        let recent = |i: usize| {
            let at = self.last_ms[i].load(Ordering::Relaxed);
            at != 0 && ms.saturating_sub(at) < ACTIVE_MS
        };
        let mut rank = 0;
        let mut count = 1;
        for i in 0..self.last_ms.len() {
            if i != index && recent(i) {
                rank += usize::from(i < index);
                count += 1;
            }
        }
        // Split the current snapshot in registration order. With fewer
        // paths than traffic classes, keep ordinary load balancing.
        (count > 1 && width >= count).then(|| rank * width / count..(rank + 1) * width / count)
    }
}

#[derive(PartialEq, Eq)]
enum Generation {
    Opening,
    Live,
    Closed,
}

pub(crate) struct RdmaSession {
    pub(super) qos: crate::RdmaQos,
    /// The remote initiator requires a parent ID to route callbacks to an SDK.
    pub(crate) peer_managed: bool,
    activity: Option<Arc<super::rdma_socket_pool::Activity>>,
    /// Server-issued join token, never accepted from a data-plane frame.
    pub(crate) token: [u64; 2],
    /// Local identity, in the same namespace as physical connection IDs.
    pub(crate) conn_id: u64,
    /// Detaching a path only needs to fail its bound requests. The poller
    /// supplies the registered State if unposted requests need recovery.
    waiter: Weak<Waiter>,
    /// Only accepted sessions have a bootstrap index. Neither side owns the other.
    inbound: Weak<InboundSessions>,
    members: ArcSwap<Members>,
    /// Serializes membership changes. Closure is irreversible.
    generation: Mutex<Generation>,
    /// Skip balancing and READ load accounting when there is no choice.
    multiple: AtomicBool,
    /// Until the peer acknowledges retirement it may still send replies
    /// over a failed QP. Concurrent losses each require their own ACK.
    unconfirmed_retirements: AtomicUsize,
    // Route scans rotate this counter across workers. Keep its writes off
    // the cache lines read on every ingress (activity and connection ID).
    cursor: CachePadded<AtomicUsize>,
    changed: Notify,
    // Bound detached queue storage even across repeated replacement failures.
    recovery: std::sync::OnceLock<Arc<tokio::sync::Semaphore>>,
}

impl fmt::Debug for RdmaSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RdmaSession")
            .field("conn_id", &self.conn_id)
            .field("members", &self.members.load().all.len())
            .finish_non_exhaustive()
    }
}

impl RdmaSession {
    pub(crate) fn try_use(&self) -> Option<super::SessionUse> {
        match &self.activity {
            Some(a) => a.try_use(),
            None => Some(Default::default()),
        }
    }

    /// Only the initiator can evict this session. A reverse request may
    /// outlive the original waiter. Physical probes and their validation
    /// calls must never extend the idle timeout.
    pub(crate) fn callback_use(&self, meta: &MsgMeta) -> Result<Option<super::SessionUse>> {
        let Some(activity) = &self.activity else {
            return Ok(None);
        };
        if !meta.is_req()
            || meta.rdma_binding() != RdmaBinding::Session
            // Physical control RPCs are already excluded by their binding.
            // The remaining protocol methods share prefixes with user RPCs.
            || matches!(
                meta.method.as_str(),
                "RdmaService/discover"
                    | "RdmaService/prepare_connection"
                    | "RdmaService/cancel_connection"
                    | "RdmaService/drain_path"
                    | "RdmaService/check_path"
                    | "MemoryService/read_inline"
                    | "MemoryService/validate_read_source"
                    | crate::remote_memory::READ_INTO_TARGET
            )
        {
            return Ok(None);
        }
        activity
            .try_use()
            .map(Some)
            .ok_or_else(|| ErrorKind::ConnectionClosed.into())
    }

    #[cfg(test)]
    pub(crate) fn new(token: [u64; 2], waiter: Weak<Waiter>) -> Arc<Self> {
        Self::with_index(token, waiter, Weak::new(), Default::default(), false, None)
    }

    pub(super) fn with_index(
        token: [u64; 2],
        waiter: Weak<Waiter>,
        inbound: Weak<InboundSessions>,
        qos: crate::RdmaQos,
        peer_managed: bool,
        activity: Option<Arc<super::rdma_socket_pool::Activity>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            qos,
            peer_managed,
            activity,
            token,
            inbound,
            conn_id: next_conn_id(),
            waiter,
            members: ArcSwap::from_pointee(Members::default()),
            generation: Mutex::new(Generation::Opening),
            multiple: AtomicBool::new(false),
            unconfirmed_retirements: AtomicUsize::new(0),
            cursor: CachePadded::new(AtomicUsize::new(0)),
            changed: Notify::new(),
            recovery: Default::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn isolated() -> Arc<Self> {
        Self::new([0, 1], Weak::new())
    }

    #[cfg(test)]
    pub(super) fn available_recovery_permits(&self) -> Option<usize> {
        self.recovery.get().map(|slots| slots.available_permits())
    }

    pub(super) fn has_multiple_members(&self) -> bool {
        self.multiple.load(Ordering::Relaxed)
    }

    /// The last detach is final, even if a prepare RPC is still in flight.
    pub(super) fn is_closed(&self) -> bool {
        *self.generation.lock().unwrap() == Generation::Closed
    }

    /// The acceptor has lost this generation. Fence late preparations before
    /// retiring its members. Each close takes the generation lock on detach.
    pub(super) fn retire_from_peer(&self) {
        *self.generation.lock().unwrap() = Generation::Closed;
        for path in self.registered_paths() {
            path.retire_from_peer();
        }
    }

    /// Registration can only join the socket's own generation.
    pub(super) fn attach(socket: &Arc<RdmaSocket>) -> Result<()> {
        let session = &socket.session;
        let mut generation = session.generation.lock().unwrap();
        if *generation == Generation::Closed || !socket.state.is_ok() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        let current = session.members.load();
        if current.all.iter().any(|m| m.id == socket.conn_id) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA path already registered".into(),
            ));
        }
        let mut members = (**current).clone();
        members.attach(
            Member {
                id: socket.conn_id,
                slot: None,
                #[cfg(target_os = "linux")]
                group: 0,
                socket: Arc::downgrade(socket),
                state: socket.state.clone(),
                pending: socket.pending_sender.clone(),
                limiter: socket.bandwidth_limiter.clone(),
            },
            #[cfg(target_os = "linux")]
            &socket.path,
            #[cfg(target_os = "linux")]
            socket.remote_domain,
        );
        *generation = Generation::Live;
        session.publish(members);
        Ok(())
    }

    // Called under the membership lock. The atomic is a fast-path hint only.
    fn publish(&self, members: Members) {
        self.publish_transition(members, None);
    }

    /// Publish the replacement before closing admission on the victim.
    /// A reader of the previous snapshot can still submit until withdrawal,
    /// so a graceful drain waits for existing posters after unlocking.
    fn publish_transition(&self, mut members: Members, withdrawing: Option<&RdmaSocket>) {
        members.project(withdrawing.map(|path| path.conn_id));
        self.multiple
            .store(members.active.len() > 1, Ordering::Relaxed);
        self.members.store(Arc::new(members));
        if let Some(path) = withdrawing {
            path.state
                .phase
                .store(super::StripePhase::Draining as u8, Ordering::Release);
        }
    }

    /// Physical waiters stay path-local. Business calls keep their original
    /// logical binding until the last path is lost.
    pub(super) fn detach(&self, path_id: u64) {
        let mut generation = self.generation.lock().unwrap();
        let current = self.members.load();
        let Some(index) = current.all.iter().position(|m| m.id == path_id) else {
            return;
        };
        let mut members = (**current).clone();
        let removed = &members.all[index];
        if removed.slot.is_some() && removed.state.is_active() {
            members.last_loss = Some(path_id);
        }
        members.remove(index);
        let last = members.all.is_empty();
        if last {
            *generation = Generation::Closed;
        }
        self.publish(members);
        drop(generation);
        if last && let Some(inbound) = self.inbound.upgrade() {
            inbound.remove_if(&self.token, |_, registered| {
                std::ptr::eq(registered.as_ptr(), self)
            });
        }
        self.changed.notify_waiters();
        if let Some(waiter) = self.waiter.upgrade() {
            let err = Error::kind(ErrorKind::ConnectionClosed);
            waiter.fail_connection(path_id, &err);
            if last {
                waiter.fail_connection(self.conn_id, &err);
            }
        }
    }

    /// Keep the peer pool's complete endpoint, session and NIC choice.
    /// Only stripe *within* a matching path. None preserves the ordinary
    /// acquisition, including whenever a preferred member is unhealthy.
    #[cfg(target_os = "linux")]
    pub(crate) fn managed_path(
        &self,
        acquired: &RdmaSocket,
        traffic: ManagedTraffic,
    ) -> Option<Arc<RdmaSocket>> {
        if !self.has_multiple_members() || !std::ptr::eq(self, acquired.session.as_ref()) {
            return None;
        }
        let members = self.members.load();
        let pair = members
            .groups
            .iter()
            .find(|g| g.matches(&acquired.path, acquired.remote_domain))?;
        let range = pair
            .activity
            .group(traffic, Instant::now(), pair.indices.len())?;
        let group = &pair.indices[range];
        let start =
            pair.activity.cursor[traffic as usize].fetch_add(1, Ordering::Relaxed) % group.len();
        let (head, tail) = group.split_at(start);
        let inbound = matches!(traffic, ManagedTraffic::WriteTarget);
        let healthy = |p: &RdmaSocket| p.is_active() && p.state.is_ok() && !p.state.is_suspect();
        let paths = tail
            .iter()
            .chain(head)
            .filter_map(|&i| members.all[i].live())
            .filter(|p| !p.state.is_suspect())
            .map(|p| (p.managed_qp_rank(inbound), p));
        let (rank, preferred) = best_route(paths, |(rank, _)| *rank)?;
        // Defer to the pool's selection when it avoids a local queue. A
        // single busy QP must not throttle unrelated paths on this NIC.
        if rank.0 != 0
            && preferred.conn_id != acquired.conn_id
            && healthy(acquired)
            && acquired.managed_qp_rank(inbound).0 == 0
        {
            return None;
        }
        Some(preferred)
    }

    pub(crate) fn preferred_ingress(&self, origin: &Weak<RdmaSocket>) -> Option<Arc<RdmaSocket>> {
        origin.upgrade().filter(|path| {
            std::ptr::eq(self, path.session.as_ref())
                && path.is_active()
                && path.state.is_ok()
                && !path.state.is_suspect()
        })
    }

    /// A reverse write can still change its source NIC before exporting
    /// the keys. Only rescan a busy device, keeping the usual route ranking.
    pub(crate) fn remote_write_alternative(
        &self,
        selected: &RdmaSocket,
        bytes: u64,
        reservations: &SendReservations,
        deadline: Instant,
    ) -> Option<Arc<RdmaSocket>> {
        let has_slot = |path: &RdmaSocket| {
            path.bandwidth_limiter
                .source_slots
                .remote_writes
                .available_permits()
                != 0
        };
        if has_slot(selected) {
            return None;
        }
        self.select_where(bytes, &self.cursor, |path| {
            !path.state.is_suspect()
                && has_slot(path)
                && reservations.can_reserve_source(&path.bandwidth_limiter, bytes, deadline)
        })
    }

    /// A stall can interrupt admission only while a better route exists.
    /// This check leaves the round-robin cursor for the actual selection.
    pub(super) fn has_healthy_sibling(&self, path_id: u64) -> bool {
        self.members.load().all.iter().any(|m| {
            m.id != path_id
                && m.socket.upgrade().is_some_and(|path| {
                    path.is_active() && path.state.is_ok() && !path.state.is_suspect()
                })
        })
    }

    /// Rank the published load signals first. Upgrading every weak socket
    /// writes to each QP's reference count on every response.
    pub(crate) fn select(&self) -> Option<Arc<RdmaSocket>> {
        self.select_route(0, &self.cursor, None)
    }

    /// A reader can hold the old snapshot until after a handoff closed its
    /// last route. Retry a miss once on a newer projection. A successful
    /// selection still needs admission on the chosen path.
    #[inline]
    fn select_current(
        &self,
        select: impl Fn(&Members) -> Option<Arc<RdmaSocket>>,
    ) -> Option<Arc<RdmaSocket>> {
        let snapshot = self.members.load();
        select(&snapshot).or_else(|| {
            let current = self.members.load();
            if Arc::ptr_eq(&snapshot, &current) {
                return None;
            }
            select(&current)
        })
    }

    pub(super) fn select_route(
        &self,
        read_charge: u64,
        cursor: &AtomicUsize,
        ingress: Option<&Weak<RdmaSocket>>,
    ) -> Option<Arc<RdmaSocket>> {
        // Seed the rotated scan with the ingress, if any. Only a provably
        // minimal rank can win without taking a membership snapshot.
        let mut now = None;
        let mut hint = None;
        if let Some(path) = ingress.and_then(|origin| self.preferred_ingress(origin)) {
            let rank = path.route_load(&mut now, read_charge).ingress_rank();
            if rank == RouteRank::default() {
                return Some(path);
            }
            hint = Some((path.conn_id, rank));
        }
        self.select_current(|members| {
            if let &[only] = members.active.as_slice() {
                return members.all[only].live();
            }
            let paths = members.rotated(cursor);
            let usable = paths.clone().filter(|m| m.selectable());
            // Use one lazy clock sample for the entire scan, including the
            // ingress observation. Congested ties retain rotated order.
            let mut now = now;
            let chosen = best_route(usable, |m| {
                if let Some((id, rank)) = hint
                    && id == m.id
                {
                    return rank;
                }
                m.state
                    .route_load(&m.pending, &m.limiter, &mut now, read_charge)
                    .rank()
            })?;
            // A concurrent close or drain can invalidate the winner. Recheck
            // live sockets in the same order without rotating the cursor twice.
            chosen.live().or_else(|| {
                best_route(paths.filter_map(Member::live), |p| {
                    p.route_load(&mut now, read_charge).rank()
                })
            })
        })
    }

    pub(super) fn select_where(
        &self,
        read_charge: u64,
        cursor: &AtomicUsize,
        allowed: impl Fn(&RdmaSocket) -> bool,
    ) -> Option<Arc<RdmaSocket>> {
        self.select_current(|members| {
            if let &[only] = members.active.as_slice() {
                return members.all[only].live().filter(|p| allowed(p));
            }
            let paths = members
                .rotated(cursor)
                .filter_map(Member::live)
                .filter(|p| allowed(p));
            let mut now = None;
            best_route(paths, |p| p.route_load(&mut now, read_charge).rank())
        })
    }

    pub(crate) fn activated(&self) {
        self.changed.notify_waiters();
        // A stalled QP may have been the only usable member when it
        // initially woke its senders. Recheck them on activation or recovery.
        if self.has_multiple_members() {
            for member in &self.members.load().all {
                if let Some(path) = member.socket.upgrade()
                    && path.state.is_stalled()
                {
                    path.wake_session_waiters();
                }
            }
        }
    }

    /// Wait for a selectable path until the caller's deadline or the last
    /// member detaches. Without a deadline, fail immediately if none is ready.
    pub(crate) fn acquire(
        &self,
        deadline: Option<Instant>,
    ) -> impl Future<Output = Result<Arc<RdmaSocket>>> {
        self.acquire_route(deadline, 0, None)
    }

    pub(crate) fn acquire_for_read(
        &self,
        deadline: Option<Instant>,
        read_charge: u64,
    ) -> impl Future<Output = Result<Arc<RdmaSocket>>> {
        self.acquire_route(deadline, read_charge, None)
    }

    async fn acquire_route(
        &self,
        deadline: Option<Instant>,
        read_charge: u64,
        ingress: Option<&Weak<RdmaSocket>>,
    ) -> Result<Arc<RdmaSocket>> {
        if let Some(path) = self.select_route(read_charge, &self.cursor, ingress) {
            return Ok(path);
        }
        Box::pin(self.wait_for_activation(deadline, read_charge, ingress)).await
    }

    async fn wait_for_activation(
        &self,
        deadline: Option<Instant>,
        read_charge: u64,
        ingress: Option<&Weak<RdmaSocket>>,
    ) -> Result<Arc<RdmaSocket>> {
        let deadline = deadline.ok_or_else(|| Error::kind(ErrorKind::ConnectionClosed))?;
        loop {
            // Subscribe before checking again to avoid missing a concurrent
            // activation or the final detach.
            let changed = self.changed.notified();
            if let Some(path) = self.select_route(read_charge, &self.cursor, ingress) {
                return Ok(path);
            }
            if self.members.load().all.is_empty() {
                return Err(ErrorKind::ConnectionClosed.into());
            }
            tokio::time::timeout_at(deadline.into(), changed)
                .await
                .map_err(|_| Error::kind(ErrorKind::Timeout))?;
        }
    }

    /// Snapshot all registered paths, including candidates still awaiting a lease.
    pub(super) fn registered_paths(&self) -> Vec<Arc<RdmaSocket>> {
        self.members
            .load()
            .all
            .iter()
            .filter_map(|m| m.socket.upgrade())
            .collect()
    }

    /// Never hold the membership lock while checking a lease. A sibling
    /// can register or receive its first lease as the old anchor retires.
    pub(super) fn has_join_anchor(&self, mut eligible: impl FnMut(&RdmaSocket) -> bool) -> bool {
        let mut members = self.members.load();
        loop {
            let mut pending = Vec::new();
            for member in &members.all {
                let Some(path) = member.socket.upgrade() else {
                    continue;
                };
                if !path.was_issued() {
                    pending.push(&member.socket);
                } else if eligible(&path) {
                    return true;
                }
            }
            // Issuance does not republish membership. Recheck only the
            // candidates which could have gained a lease during this scan.
            let latest = self.members.load();
            if Arc::ptr_eq(&members, &latest)
                && !pending
                    .into_iter()
                    .any(|weak| weak.upgrade().is_some_and(|p| p.was_issued()))
            {
                return false;
            }
            members = latest;
        }
    }

    /// Identifies exactly one physical member, even after provider QPN reuse.
    pub(super) fn member(&self, accepted_id: u64) -> Option<Arc<RdmaSocket>> {
        self.members
            .load()
            .all
            .iter()
            .filter_map(|m| m.socket.upgrade())
            .find(|path| path.accepted_id == accepted_id)
    }

    pub(super) fn begin_retirement(&self) {
        self.unconfirmed_retirements.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn has_unconfirmed_retirement(&self) -> bool {
        self.unconfirmed_retirements.load(Ordering::Acquire) != 0
    }

    /// Best-effort notice over a surviving member. Neither side has to
    /// wait for the other side's hardware retry timer to elapse.
    pub(crate) async fn notify_retired(&self, accepted_id: u64, state: Arc<State>) -> bool {
        let Some(path) = self.select() else {
            return false;
        };
        let ctx = path.control_context(state, None);
        let client = Client {
            max_retries: 0,
            ..Client::default()
        };
        match client.retire_path(&ctx, &accepted_id).await {
            Ok(()) => {
                self.unconfirmed_retirements.fetch_sub(1, Ordering::Release);
                true
            }
            Err(err) => {
                // A lost ACK leaves the ingress preference in effect. This
                // hint never prevents the receiver using a healthy sibling.
                tracing::debug!(session_id=self.conn_id, accepted_id, %err, "RDMA path retirement notice failed");
                false
            }
        }
    }

    /// A failed submission can choose another member. Acceptance is final.
    pub(crate) fn respond(
        &self,
        origin: &Weak<RdmaSocket>,
        meta: &mut MsgMeta,
        payload: impl ruapc_wire::EncodePayload + Copy,
        state: &Arc<State>,
        deadline: Option<Instant>,
    ) -> impl Future<Output = Result<()>> {
        self.respond_with(origin, meta, state, deadline, move |path, meta| {
            path.serialize_msg(RdmaBinding::Session, meta, payload, deadline)
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn respond_shared(
        &self,
        origin: &Weak<RdmaSocket>,
        meta: &mut MsgMeta,
        state: &Arc<State>,
        deadline: Instant,
        claim: impl Fn() -> Result<Vec<Buffer>>,
    ) -> impl Future<Output = Result<()>> {
        self.respond_with(origin, meta, state, Some(deadline), move |path, meta| {
            path.frame_body_blocks(RdmaBinding::Session, meta, claim()?, Some(deadline))
        })
    }

    async fn respond_with(
        &self,
        origin: &Weak<RdmaSocket>,
        meta: &mut MsgMeta,
        state: &Arc<State>,
        deadline: Option<Instant>,
        encode: impl Fn(
            &RdmaSocket,
            &mut MsgMeta,
        ) -> crate::sockets::SubmitResult<super::rdma_socket::encode::Encoded>,
    ) -> Result<()> {
        let mut reservations = SendReservations::default();
        let prefer_ingress = meta.prefer_rdma_ingress();
        meta.set_prefer_rdma_ingress(false);
        loop {
            // Managed classes and an unconfirmed retirement can explicitly
            // request the ingress. Ordinary replies share request ranking.
            let path = if prefer_ingress && let Some(path) = self.preferred_ingress(origin) {
                path
            } else {
                self.acquire_route(deadline, 0, Some(origin)).await?
            };
            match path
                .send_encoded(
                    RdmaBinding::Session,
                    meta,
                    |meta, _| encode(&path, meta),
                    state,
                    deadline,
                    &mut reservations,
                )
                .await
            {
                Err(e) if e.can_move() => {
                    // A recovering path may rejoin selection. Preserve the
                    // original response budget across every route change.
                    if deadline.is_some_and(|d| d <= Instant::now()) {
                        return Err(ErrorKind::Timeout.into());
                    }
                }
                result => return result.map_err(crate::sockets::SubmitError::into_error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dead_member(id: u64) -> Member {
        Member {
            id,
            slot: None,
            #[cfg(target_os = "linux")]
            group: 0,
            socket: Weak::new(),
            state: Arc::new(RdmaState::new(4)),
            pending: tokio::sync::mpsc::channel(4).0,
            limiter: Arc::new(RdmaBandwidthLimiter::new(
                "test".into(),
                1,
                0,
                Default::default(),
                Default::default(),
            )),
        }
    }

    #[cfg(target_os = "linux")]
    fn test_path(device: &str) -> super::super::RdmaPathInfo {
        use super::super::{RdmaNicInfo, RdmaPathInfo};
        let nic = |name: &str| RdmaNicInfo {
            device: name.to_owned(),
            port_num: 1,
            gid_index: 0,
            ip: None,
        };
        RdmaPathInfo {
            local: nic(device),
            remote: nic("right"),
            same_connectivity_domain: true,
        }
    }

    #[test]
    fn only_selectable_members_take_turns() {
        use super::super::StripePhase::{Active, Draining, Prepared};
        let mut members = Members::default();
        for (i, phase) in [Active, Draining, Active, Prepared].into_iter().enumerate() {
            let m = dead_member(i as u64);
            m.state.phase.store(phase as u8, Ordering::Release);
            members.attach(
                m,
                #[cfg(target_os = "linux")]
                &test_path("left"),
                #[cfg(target_os = "linux")]
                7,
            );
        }
        members.project(None);
        assert_eq!(members.active, [0, 2]);
        #[cfg(target_os = "linux")]
        assert_eq!(members.groups[0].indices, [0, 2]);
        let cursor = AtomicUsize::new(0);
        let next = || {
            members
                .rotated(&cursor)
                .find(|m| m.selectable())
                .map(|m| m.id)
        };
        for _ in 0..3 {
            assert_eq!(next(), Some(0));
            assert_eq!(next(), Some(2));
        }
        assert_eq!(cursor.load(Ordering::Relaxed), 6);
        // A reader holding the previous snapshot still skips a racing close.
        members.all[0].state.set_error();
        assert_eq!(next(), Some(2));
        members.all[2].state.set_error();
        assert_eq!(next(), None);
        members.project(None);
        assert!(members.active.is_empty());
    }

    #[tokio::test]
    async fn stale_winner_retries_live_members_without_rotating_again() {
        let conn = crate::rdma::test_utils::RdmaConnection::establish().await;
        let session = &conn.socket.session;
        let snapshot = session.members.load_full();
        let [member] = snapshot.all.as_slice() else {
            panic!()
        };
        let rank = || {
            member
                .state
                .route_load(&member.pending, &member.limiter, &mut None, 0)
        };
        let held = conn.socket.pending_sender.try_reserve().unwrap();
        assert_eq!(rank().queued, 1);
        drop(held);
        assert_eq!(rank().queued, 0);

        // Model a reader that loaded membership before the best socket dropped.
        let id = next_conn_id();
        let stale = dead_member(id);
        stale
            .state
            .phase
            .store(super::super::StripePhase::Active as u8, Ordering::Release);
        let mut members = (*snapshot).clone();
        members.all.push(stale);
        session.publish(members);
        session.cursor.store(1, Ordering::Relaxed);
        assert!(Arc::ptr_eq(&session.select().unwrap(), &conn.socket));
        assert_eq!(session.cursor.load(Ordering::Relaxed), 2);
        session.detach(id);

        // Holding the old snapshot must not keep a physical connection alive.
        conn.shutdown().await;
        assert!(member.socket.upgrade().is_none());
    }

    #[tokio::test]
    async fn selection_retries_a_miss_only_after_the_projection_changes() {
        let conn = crate::rdma::test_utils::RdmaConnection::establish().await;
        let path = &conn.socket;
        let session = &path.session;
        path.reset_activation();
        assert!(session.members.load().active.is_empty());
        // The reader acquired an empty projection before activation.
        let selected = session
            .select_current(|members| {
                if members.active.is_empty() {
                    path.mark_active();
                    return None;
                }
                members.all[members.active[0]].live()
            })
            .unwrap();
        assert!(Arc::ptr_eq(&selected, path));
        drop(selected);
        let attempts = std::cell::Cell::new(0);
        assert!(
            session
                .select_where(0, &session.cursor, |_| {
                    attempts.set(attempts.get() + 1);
                    false
                })
                .is_none()
        );
        assert_eq!(attempts.get(), 1);
        conn.shutdown().await;
    }

    #[tokio::test]
    async fn registration_is_unique_and_the_last_detach_is_final() {
        let conn = crate::rdma::test_utils::RdmaConnection::establish().await;
        let path = &conn.socket;
        let session = &path.session;
        assert_eq!(
            RdmaSession::attach(path).unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        assert!(!session.has_multiple_members());
        let snapshot = session.members.load_full();
        assert_eq!(snapshot.all.len(), 1);
        session.detach(path.conn_id);
        session.detach(path.conn_id);
        assert!(session.is_closed() && session.select().is_none());
        // Isolate generation closure from the physical path's error bit.
        assert!(path.state.is_ok());
        assert_eq!(
            RdmaSession::attach(path).unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert!(session.members.load().all.is_empty());
        assert_eq!(snapshot.all[0].id, path.conn_id);
        conn.shutdown().await;
    }

    #[test]
    fn detach_fails_session_waiters_only_after_the_last_path() {
        use std::time::Duration;

        let waiter = Arc::new(Waiter::default());
        let session = RdmaSession::new([1, 2], Arc::downgrade(&waiter));
        let first = next_conn_id();
        let second = next_conn_id();
        let mut members = Members::default();
        for id in [first, second] {
            members.attach(
                dead_member(id),
                #[cfg(target_os = "linux")]
                &test_path("left"),
                #[cfg(target_os = "linux")]
                7,
            );
        }
        session.publish(members);

        let bind = |conn_id| {
            let (id, rx) = waiter.alloc(Duration::from_secs(30));
            waiter.bind_connection(id, conn_id);
            (id, rx)
        };
        let (a, _first_rx) = bind(first);
        let (b, _second_rx) = bind(second);
        let (call, _call_rx) = bind(session.conn_id);

        session.detach(first);
        assert!(!waiter.contains_message_id(a));
        assert!(waiter.contains_message_id(b));
        assert!(waiter.contains_message_id(call));

        session.detach(second);
        assert_eq!(waiter.pending_count(), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn class_partition_is_per_nic_pair_and_registration_domain() {
        use ManagedTraffic::*;
        let a = test_path("left");
        let b = test_path("other");
        let mut members = Members::default();
        for (id, path, domain) in [(1, &a, 7), (2, &a, 7), (3, &b, 7), (4, &b, 7), (5, &a, 8)] {
            let member = dead_member(id);
            member
                .state
                .phase
                .store(super::super::StripePhase::Active as u8, Ordering::Release);
            members.attach(member, path, domain);
        }
        members.project(None);
        let [first, second, foreign] = members.groups.as_slice() else {
            panic!()
        };
        let now = Instant::now();
        let group = |snapshot: &Members, g: &PathGroup, traffic| {
            let range = g.activity.group(traffic, now, g.indices.len())?;
            Some(snapshot.all[g.indices[range.start]].id)
        };
        assert_eq!(group(&members, first, Request), None);
        assert_eq!(group(&members, first, WriteTarget), Some(2));
        assert_eq!(group(&members, first, Request), Some(1));
        // No class activity leaks across NICs or registration domains.
        assert_eq!(group(&members, second, WriteTarget), None);
        assert_eq!(group(&members, second, Request), Some(3));
        assert_eq!(group(&members, second, WriteTarget), Some(4));
        assert_eq!(group(&members, foreign, WriteTarget), None);
        let mut updated = members.clone();
        updated.remove(1);
        updated.remove(3);
        updated.project(None);
        assert_eq!(updated.all.len(), 3);
        assert_eq!(updated.groups.len(), 2);
        assert_eq!(updated.groups[0].indices, [0]);
        assert_eq!(updated.groups[1].indices, [1, 2]);
        assert_eq!(second.indices, [2, 3]);
        assert_eq!(group(&updated, &updated.groups[0], Request), None);
        assert_eq!(group(&updated, &updated.groups[1], Request), Some(3));
        assert_eq!(group(&members, first, WriteTarget), Some(2));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn mixed_groups_are_disjoint_and_expire_independently() {
        use ManagedTraffic::*;
        use std::time::Duration;
        let state = Activity::new();
        let group =
            |kind, ms, width| state.group(kind, state.epoch + Duration::from_millis(ms), width);
        assert_eq!(group(Request, 0, 4), None);
        assert_eq!(group(Request, 1, 4), None);
        assert_eq!(group(WriteTarget, 1, 4), Some(2..4));
        assert_eq!(group(Request, 1, 4), Some(0..2));
        assert_eq!(group(ReadSource, 1, 4), Some(1..2));
        assert_eq!(group(WriteTarget, 1, 4), Some(2..4));
        assert_eq!(group(Request, 1, 4), Some(0..1));
        assert_eq!(group(Request, 2, 2), None);
        assert_eq!(group(Request, 5, 4), None);
        assert_eq!(group(ReadSource, 9, 4), None);
    }

    #[test]
    fn first_idle_path_stops_further_weak_upgrades() {
        let busy = Arc::new(1u64);
        let idle = Arc::new(0);
        let other = Arc::new(0);
        let members = [
            Weak::new(),
            Arc::downgrade(&busy),
            Arc::downgrade(&idle),
            Arc::downgrade(&other),
        ];
        let mut visited = 0;
        let paths = members.iter().filter_map(|member| {
            visited += 1;
            member.upgrade()
        });
        let chosen = best_route(paths, |load| (0, 0, 0, **load)).unwrap();
        assert!(Arc::ptr_eq(&chosen, &idle));
        assert_eq!(visited, 3);
    }

    #[test]
    fn busy_paths_keep_rank_priority_and_first_equal_in_rotated_order() {
        let ranks = [
            (1, 0, 0, 0),
            (0, 1, 0, 0),
            (0, 0, 3, 0),
            (0, 0, 2, 1),
            (0, 0, 2, 2),
            (0, 0, 2, 1),
        ];
        for start in 0..ranks.len() {
            let paths = (start..ranks.len()).chain(0..start);
            let expected = paths.clone().min_by_key(|&i| ranks[i]);
            assert_eq!(best_route(paths, |&i| ranks[i]), expected);
        }
        assert_eq!(best_route(std::iter::empty::<usize>(), |&i| ranks[i]), None);
    }
}
