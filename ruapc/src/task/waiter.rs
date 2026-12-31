#[cfg(feature = "rdma")]
use crate::rdma::SourceGuard;
use crossbeam_utils::CachePadded;
use foldhash::fast::RandomState;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

use crate::{
    Error, Message, Receiver, Result,
    remote_memory::{ReadSourceSender, WriteTarget},
};

#[cfg(all(feature = "rdma", target_os = "linux"))]
use crate::managed::{Attachments, Completion, Completions, Peer, Permit, Receipt, ReplyBatch};

/// Allocates a process-wide unique connection id.
///
/// Streams, RDMA sessions, physical QPs and registration domains share this namespace.
/// Closing a QP can fail its control requests without touching the
/// application waiters bound to the session.
pub(crate) fn next_conn_id() -> u64 {
    static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);
    NEXT_CONN_ID
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .expect("process connection identity space exhausted")
}

/// Memory routes and session use for one request, published with its waiter
/// entry and reachable only from the connection that carries the request.
#[derive(Default)]
pub(crate) struct MemoryRoutes {
    #[cfg(feature = "rdma")]
    pub(crate) activity: crate::rdma::SessionUse,
    /// Mailbox of the borrowing future. Carries no buffer references and
    /// cannot itself confirm that the read source is still valid.
    pub(crate) read_source: Option<ReadSourceSender>,
    /// Release source slots even when the borrowing future stops polling.
    #[cfg(feature = "rdma")]
    pub(crate) source_guard: Option<SourceGuard>,
    /// Write destinations shared with reverse-RPC writers. During a READ
    /// the QP owns the target's buffers.
    pub(crate) write_target: Option<Arc<WriteTarget>>,
}

/// Each wire ID binds once. Binding returns the deadline for send admission.
/// Local unary HTTP responses keep the binding unset.
pub(crate) struct Binding {
    conn_id: Option<NonZeroU64>,
    pub(crate) deadline: Instant,
}

impl Binding {
    pub(crate) fn new(deadline: Instant) -> Self {
        Self {
            conn_id: None,
            deadline,
        }
    }

    pub(crate) fn bind(&mut self, conn_id: u64) -> Option<Instant> {
        let conn_id = NonZeroU64::new(conn_id).expect("connection IDs start at one");
        (*self.conn_id.get_or_insert(conn_id) == conn_id).then_some(self.deadline)
    }

    // The sweep wakes idle calls. A matching response can win the table
    // entry before that sweep, including after RDMA source validation.
    pub(crate) fn finish_response<T>(
        &self,
        response: Result<T>,
        #[cfg(feature = "rdma")] activity: &mut crate::rdma::SessionUse,
    ) -> Result<T> {
        // Release the session before publishing even an error. The next
        // call can immediately need its slot for a different QoS pair.
        let now = Instant::now();
        #[cfg(feature = "rdma")]
        activity.finish_at(now);
        response.and_then(|value| {
            if now >= self.deadline {
                Err(crate::ErrorKind::Timeout.into())
            } else {
                Ok(value)
            }
        })
    }

    pub(crate) fn connection_id(&self) -> Option<u64> {
        self.conn_id.map(NonZeroU64::get)
    }

    pub(crate) fn matches(&self, conn: Option<u64>) -> bool {
        self.connection_id() == conn
    }
}

/// A connection failure only targets bound attempts. Expiry also covers
/// attempts that are still waiting for transport admission.
#[derive(Clone, Copy)]
pub(crate) enum FailureScope {
    Connection(u64),
    Expired(Instant),
}

impl FailureScope {
    pub(crate) fn matches(self, binding: &Binding) -> bool {
        match self {
            Self::Connection(id) => binding.matches(Some(id)),
            Self::Expired(now) => binding.deadline <= now,
        }
    }
}

pub(crate) struct Pending<T> {
    pub(crate) routes: MemoryRoutes,
    sender: oneshot::Sender<Result<T>>,
}

impl<T> Pending<T> {
    fn new(routes: MemoryRoutes) -> (Self, oneshot::Receiver<Result<T>>) {
        let (sender, rx) = oneshot::channel();
        (Self { routes, sender }, rx)
    }

    pub(crate) fn finish(self, result: Result<T>) {
        // Release memory holds before waking the receiver on every path.
        drop(self.routes);
        let _ = self.sender.send(result);
    }
}

struct WaiterEntry {
    binding: Binding,
    pending: Pending<Message>,
}

// Every allocated request ID must be usable as a nonzero reverse RPC parent.
pub(crate) const FIRST_MSGID: u64 = 1;

/// Response waiter for correlating RPC requests with responses.
///
/// Assigns message IDs and stores one completion route per pending request.
///
/// The entry stores the read-source mailbox and write target alongside
/// the response route. Reverse RPCs can look them up only while the request
/// is pending and bound to the matching connection.
pub struct Waiter {
    // Submissions advance this counter while completions read the map metadata.
    next_msgid: CachePadded<AtomicU64>,
    id_map: dashmap::DashMap<u64, WaiterEntry, RandomState>,
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) completions: std::sync::OnceLock<Completions>,
}

impl Default for Waiter {
    fn default() -> Self {
        Self {
            next_msgid: CachePadded::new(AtomicU64::new(FIRST_MSGID)),
            id_map: Default::default(),
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            completions: Default::default(),
        }
    }
}

/// RAII guard for automatic cleanup of waiter entries.
///
/// When a `WaiterCleaner` is dropped, it removes the associated message ID
/// from the waiter's map, preventing memory leaks for requests that don't
/// receive responses.
pub struct WaiterCleaner<'a> {
    waiter: WaiterOwner<'a>,
    msgid: u64,
}

enum WaiterOwner<'a> {
    Borrowed(&'a Waiter),
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    Managed(&'a Completions),
    Disarmed,
}

impl WaiterCleaner<'_> {
    /// The waiter entry was removed by its completion path already.
    pub(crate) fn disarm(mut self) {
        self.waiter = WaiterOwner::Disarmed;
    }
}

impl Drop for WaiterCleaner<'_> {
    fn drop(&mut self) {
        match &self.waiter {
            WaiterOwner::Borrowed(waiter) => waiter.remove(self.msgid),
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            WaiterOwner::Managed(table) => table.withdraw(self.msgid),
            WaiterOwner::Disarmed => {}
        }
    }
}

impl Waiter {
    /// Allocates a message ID and a receiver that removes its entry on drop.
    /// The deadline is `timeout` after allocation; the periodic sweep observes
    /// expiry at [`Self::SWEEP_INTERVAL`], subject to scheduler delay.
    pub(crate) fn alloc(&self, timeout: Duration) -> (u64, Receiver<'_>) {
        self.alloc_until(Instant::now() + timeout, MemoryRoutes::default())
    }

    /// Preserves a caller's existing absolute budget across admission work.
    /// The entry holds `routes` before its ID can reach a peer.
    pub(crate) fn alloc_until(
        &self,
        deadline: Instant,
        routes: MemoryRoutes,
    ) -> (u64, Receiver<'_>) {
        let msgid = self.next_id();
        let (pending, rx) = Pending::new(routes);
        self.id_map.insert(
            msgid,
            WaiterEntry {
                binding: Binding::new(deadline),
                pending,
            },
        );
        (
            msgid,
            Receiver::new(
                rx,
                WaiterCleaner {
                    waiter: WaiterOwner::Borrowed(self),
                    msgid,
                },
            ),
        )
    }

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn alloc_managed(
        &self,
        deadline: Instant,
        routes: MemoryRoutes,
        route: Arc<Attachments>,
    ) -> (u64, Receiver<'_, Completion>) {
        // The SDK's request ID is stable. Only the first network waiter
        // may use the leased ID on the wire.
        let msgid = route.first_id().unwrap_or_else(|| self.next_id());
        let table = self.completions.get_or_init(Default::default);
        let (pending, rx) = Pending::new(routes);
        table.attach(msgid, deadline, route, pending);
        let cleanup = WaiterCleaner {
            waiter: WaiterOwner::Managed(table),
            msgid,
        };
        (msgid, Receiver::new(rx, cleanup))
    }

    // A lease reserves identities, never waiter entries. In particular,
    // losing a link cannot put any of its unused identities back in circulation.
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn reserve_ids(&self) -> Result<u64> {
        use crate::managed::{ID_ALIGN, ID_COUNT};
        self.next_msgid
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| {
                id.checked_next_multiple_of(ID_ALIGN)?.checked_add(ID_COUNT)
            })
            .map(|id| id.next_multiple_of(ID_ALIGN))
            .map_err(|_| crate::ErrorKind::Overloaded.into())
    }

    fn reserve(&self, count: u64) -> Option<u64> {
        self.next_msgid
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                v.checked_add(count)
            })
            .ok()
    }

    fn next_id(&self) -> u64 {
        // Read-source validation relies on never reusing an earlier attempt.
        self.reserve(1)
            .expect("RPC request identity space exhausted")
    }

    /// Completes a request only on the connection that carries it. Local
    /// unary HTTP responses use `None` for their unbound waiter.
    pub fn post(&self, msgid: u64, conn_id: Option<u64>, result: Message) {
        self.post_response(
            msgid,
            conn_id,
            result,
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            None,
        );
    }

    /// Unary HTTP has no peer connection. A local codec failure must
    /// complete only its own unbound waiter, just like a successful reply.
    pub(crate) fn fail_unary(&self, msgid: u64, err: Error) {
        self.finish_response(msgid, None, Err(err));
    }

    pub(crate) fn post_response(
        &self,
        msgid: u64,
        conn_id: Option<u64>,
        result: Message,
        #[cfg(all(feature = "rdma", target_os = "linux"))] batch: Option<&mut ReplyBatch>,
    ) {
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        let result = if let (Some(slots), Some(conn)) = (self.completions.get(), conn_id) {
            match slots.post_inline(msgid, conn, batch, result) {
                None => return,
                Some(message) => message,
            }
        } else {
            result
        };
        self.finish_response(msgid, conn_id, Ok(result));
    }

    fn finish_response(&self, msgid: u64, conn_id: Option<u64>, result: Result<Message>) {
        if let Some((_, entry)) = self
            .id_map
            .remove_if(&msgid, |_, entry| entry.binding.matches(conn_id))
        {
            #[cfg(feature = "rdma")]
            let mut entry = entry;
            let result = entry.binding.finish_response(
                result,
                #[cfg(feature = "rdma")]
                &mut entry.pending.routes.activity,
            );
            entry.pending.finish(result);
        } else {
            self.warn_unmatched_response(msgid, conn_id);
        }
    }

    /// A live, possibly unbound response slot in either waiter table.
    pub(crate) fn response_binding(&self, msgid: u64) -> Option<Option<u64>> {
        let expected = self
            .id_map
            .get(&msgid)
            .map(|entry| entry.binding.connection_id());
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        let expected = expected.or_else(|| self.completions.get()?.response_binding(msgid));
        expected
    }

    #[cold]
    fn warn_unmatched_response(&self, msgid: u64, conn_id: Option<u64>) {
        match self.response_binding(msgid) {
            Some(expected_conn_id) if expected_conn_id != conn_id => tracing::warn!(
                msgid,
                ?conn_id,
                ?expected_conn_id,
                "response arrived on the wrong connection"
            ),
            None => tracing::warn!(msgid, ?conn_id, "response has no live waiter"),
            Some(_) => tracing::warn!(msgid, ?conn_id, "response did not match the current waiter"),
        }
    }

    /// A completed READ can only publish to the exact daemon route that
    /// supplied its destination. A losing receipt is dropped.
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn post_managed(
        &self,
        conn_id: u64,
        meta: crate::MsgMeta,
        route: &Arc<Attachments>,
        receipt: Result<Receipt>,
    ) {
        let id = meta.msgid;
        if !self
            .completions
            .get()
            .is_some_and(|slots| slots.post_shared(&meta, conn_id, route, receipt))
        {
            tracing::warn!(id, conn_id, "no matching managed waiter for receipt");
        }
    }

    /// Binds a pending request to the connection it is sent on.
    ///
    /// Called by the socket `send` implementations right before queueing a
    /// request. Once bound, a different connection cannot take over the
    /// same attempt. Missing entries are ignored. Send admission checks
    /// the deadline separately.
    pub fn bind_connection(&self, msgid: u64, conn_id: u64) {
        self.bind_connection_deadline(msgid, conn_id);
    }

    /// Bind and capture the admission budget under the same table lookup.
    pub(crate) fn bind_connection_deadline(&self, msgid: u64, conn_id: u64) -> Option<Instant> {
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        if let Some(deadline) = self
            .completions
            .get()
            .and_then(|slots| slots.bind(msgid, conn_id))
        {
            return Some(deadline);
        }
        self.id_map.get_mut(&msgid)?.binding.bind(conn_id)
    }

    /// Fails waiters bound to this connection eagerly on teardown.
    pub fn fail_connection(&self, conn_id: u64, err: &Error) {
        self.fail_matching(FailureScope::Connection(conn_id), err);
    }

    /// Fail one bound call after an unposted send or an explicit remote-body rejection.
    #[cfg(feature = "rdma")]
    pub(crate) fn fail_on_connection(&self, msgid: u64, conn_id: u64, error: Error) {
        #[cfg(target_os = "linux")]
        let error = if let Some(slots) = self.completions.get() {
            match slots.fail_on_connection(msgid, conn_id, error) {
                Ok(()) => return,
                Err(error) => error,
            }
        } else {
            error
        };
        if let Some((_, entry)) = self
            .id_map
            .remove_if(&msgid, |_, entry| entry.binding.matches(Some(conn_id)))
        {
            tracing::debug!(msgid, conn_id, reason = ?error.kind, "failed response waiter");
            entry.pending.finish(Err(error));
        }
    }

    // Complete outside the shard lock. A completion can wake a task or
    // return a descriptor to an IPC ring.
    fn fail_matching(&self, scope: FailureScope, err: &Error) {
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        if let Some(slots) = self.completions.get() {
            slots.fail(scope, err);
        }
        let ids: Vec<u64> = self
            .id_map
            .iter()
            .filter(|entry| scope.matches(&entry.binding))
            .map(|entry| *entry.key())
            .collect();
        for id in ids {
            if let Some((_, entry)) = self
                .id_map
                .remove_if(&id, |_, entry| scope.matches(&entry.binding))
            {
                tracing::debug!(msgid = id, conn_id = ?entry.binding.conn_id, reason = ?err.kind, "failed response waiter");
                entry.pending.finish(Err(err.clone()));
            }
        }
    }

    // Only after transport acceptance. A response that removed the entry
    // first still reaches the original receiver. No callback can be lost
    // between replacing the sender and disarming the receiver's cleanup.
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn handoff(&self, route: &Arc<Attachments>, slot: &mut Option<Permit>) -> bool {
        self.completions
            .get()
            .is_some_and(|slots| slots.handoff(route, slot))
    }

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn cancel_managed(&self, peer: &Peer, id: Option<u64>) {
        if let Some(slots) = self.completions.get() {
            slots.cancel(peer, id);
        }
    }

    /// Checks if a message ID is currently being waited on.
    pub fn contains_message_id(&self, msgid: u64) -> bool {
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        if self.completions.get().is_some_and(|s| s.contains(msgid)) {
            return true;
        }
        self.id_map.contains_key(&msgid)
    }

    /// Exact connection and deadline check for payload confirmation.
    #[cfg(feature = "rdma")]
    pub(crate) fn pending_on_connection(&self, msgid: u64, conn_id: u64) -> bool {
        self.deadline_on_connection(msgid, conn_id)
            .is_some_and(|deadline| deadline > Instant::now())
    }

    pub(crate) fn deadline_on_connection(&self, msgid: u64, conn_id: u64) -> Option<Instant> {
        self.on_connection(msgid, conn_id, |_, deadline| Some(deadline))
    }

    /// Clone only the selected route while holding the entry lock. A
    /// synchronous daemon submission has a deadline but no memory mailbox.
    fn on_connection<T>(
        &self,
        msgid: u64,
        conn_id: u64,
        lookup: impl Fn(Option<&MemoryRoutes>, Instant) -> Option<T>,
    ) -> Option<T> {
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        if let Some(value) = self
            .completions
            .get()
            .and_then(|slots| slots.lookup(msgid, conn_id, &lookup))
        {
            return value;
        }
        let entry = self.id_map.get(&msgid)?;
        if !entry.binding.matches(Some(conn_id)) {
            return None;
        }
        lookup(Some(&entry.pending.routes), entry.binding.deadline)
    }

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn managed_route(
        &self,
        msgid: u64,
        conn_id: u64,
    ) -> Option<(Arc<Attachments>, Instant)> {
        self.completions.get()?.route(msgid, conn_id)
    }

    /// Number of requests currently waiting for a response.
    pub fn pending_count(&self) -> usize {
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        if let Some(slots) = self.completions.get() {
            return self.id_map.len() + slots.len();
        }
        self.id_map.len()
    }

    /// Copies routing information only; the original future must handle every
    /// operation while its source borrow is still valid. `conn_id` identifies
    /// the connection that delivered the reverse RPC.
    pub(crate) fn read_source(
        &self,
        msgid: u64,
        conn_id: u64,
    ) -> Option<(ReadSourceSender, Instant)> {
        self.on_connection(msgid, conn_id, |routes, deadline| {
            Some((routes?.read_source.clone()?, deadline))
        })
    }

    /// Match the validation to the original attempt and release its exact
    /// batch in the same lookup. The caller must still probe the live borrow.
    pub(crate) fn validation_source(
        &self,
        msgid: u64,
        conn_id: u64,
        credit_id: Option<u64>,
    ) -> Option<(ReadSourceSender, Instant)> {
        self.on_connection(msgid, conn_id, |routes, deadline| {
            let routes = routes?;
            let source = routes.read_source.as_ref()?;
            #[cfg(feature = "rdma")]
            match (&routes.source_guard, credit_id) {
                (Some(SourceGuard::PeerReads(owner)), Some(id)) => owner.release(id).ok()?,
                (None, None) => {}
                _ => return None,
            }
            #[cfg(not(feature = "rdma"))]
            if credit_id.is_some() {
                return None;
            }
            Some((source.clone(), deadline))
        })
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn peer_read_grants(
        &self,
        msgid: u64,
        conn_id: u64,
    ) -> Option<(Arc<crate::rdma::PeerReadGrants>, Instant)> {
        self.on_connection(msgid, conn_id, |routes, deadline| {
            let SourceGuard::PeerReads(owner) = routes?.source_guard.as_ref()? else {
                return None;
            };
            Some((owner.handle(), deadline))
        })
    }

    /// Returns the pending request's shared write target only on its bound
    /// connection. A READ takes exclusive ownership of the destinations.
    pub(crate) fn write_target(&self, msgid: u64, conn_id: u64) -> Option<Arc<WriteTarget>> {
        self.on_connection(msgid, conn_id, |routes, _| routes?.write_target.clone())
    }

    fn remove(&self, msgid: u64) {
        if let Some((_, entry)) = self.id_map.remove(&msgid) {
            tracing::debug!(msgid, conn_id = ?entry.binding.conn_id, "caller dropped pending response waiter");
        }
    }

    /// Nominal expiry-sweep interval; scheduling can delay a sweep further.
    pub const SWEEP_INTERVAL: Duration = Duration::from_millis(50);

    /// Drops all entries whose deadline has passed; their waiting tasks wake
    /// with a timeout error. Called periodically by the sweeper task.
    pub fn expire(&self, now: Instant) {
        self.fail_matching(
            FailureScope::Expired(now),
            &Error::kind(crate::ErrorKind::Timeout),
        );
    }

    /// Spawns the periodic expiry sweeper for this waiter. The task exits
    /// once the waiter is dropped.
    pub fn spawn_sweeper(self: &std::sync::Arc<Self>) {
        let weak = std::sync::Arc::downgrade(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Self::SWEEP_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                let Some(waiter) = weak.upgrade() else {
                    break;
                };
                waiter.expire(Instant::now());
            }
        });
    }
}

impl std::fmt::Debug for Waiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Waiter").finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;
    use crate::remote_memory::serve_read_source;
    use ruapc_memory::{BufferSet, ReadSource};
    use std::pin::pin;
    use std::sync::Arc;

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    #[test]
    fn an_exhausted_lease_cannot_wrap_the_waiter_or_consume_direct_ids() {
        let waiter = Waiter::default();
        waiter
            .next_msgid
            .store(u64::MAX - crate::managed::ID_COUNT, Ordering::Relaxed);
        assert!(waiter.reserve_ids().is_err());
        assert_eq!(waiter.reserve(1), Some(u64::MAX - crate::managed::ID_COUNT));
        waiter.next_msgid.store(u64::MAX, Ordering::Relaxed);
        assert!(waiter.reserve_ids().is_err());
        assert_eq!(waiter.reserve(1), None);
    }

    fn writes(target: &Arc<WriteTarget>) -> MemoryRoutes {
        MemoryRoutes {
            write_target: Some(target.clone()),
            ..Default::default()
        }
    }

    fn later() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    #[tokio::test]
    async fn only_the_matching_winner_can_commit_a_reply() {
        let waiter = Waiter::default();
        let end = later();
        let (id, rx) = waiter.alloc_until(end, MemoryRoutes::default());
        assert_eq!(waiter.bind_connection_deadline(id, 42), Some(end));
        assert_eq!(waiter.bind_connection_deadline(id, 42), Some(end));
        assert_eq!(waiter.bind_connection_deadline(id, 41), None);
        waiter.post(id, Some(41), Message::default());
        waiter.post(id, None, Message::default());
        waiter.fail_unary(id, ErrorKind::SerdeJsonError.into());
        assert_eq!(waiter.pending_count(), 1);

        let mut winner = Message::default();
        winner.meta.method = "winner".into();
        waiter.post(id, Some(42), winner);
        waiter.post(id, Some(42), Message::default());
        waiter.expire(end);
        assert_eq!(rx.recv().await.unwrap().meta.method, "winner");
        assert_eq!(waiter.pending_count(), 0);

        let (id, rx) = waiter.alloc(Duration::from_secs(30));
        waiter.bind_connection(id, 42);
        drop(rx);
        waiter.post(id, Some(42), Message::default());
        assert_eq!(waiter.pending_count(), 0);
    }

    #[test]
    fn completion_releases_memory_holds_before_waking_the_receiver() {
        use std::{
            future::Future,
            sync::{Mutex, Weak},
            task::{Context, Poll, Wake, Waker},
        };

        struct ObserveHolds {
            target: Weak<WriteTarget>,
            at_wake: Mutex<Vec<usize>>,
        }

        impl Wake for ObserveHolds {
            fn wake(self: Arc<Self>) {
                // Observe synchronously inside oneshot's wake. Checking after
                // post/expire returns would miss a receiver running before the
                // waiter's last memory holds have been released.
                self.at_wake
                    .lock()
                    .unwrap()
                    .push(self.target.strong_count());
            }
        }

        #[derive(Clone, Copy, Debug)]
        enum Completion {
            Response,
            ConnectionFailure,
            Expiry,
        }

        let pool = ruapc_bufpool::BufferPool::new(Vec::new());
        for completion in [
            Completion::Response,
            Completion::ConnectionFailure,
            Completion::Expiry,
        ] {
            // This owner stands in for the caller's client wrapper.
            let target = WriteTarget::new(BufferSet::new(vec![pool.allocate(16).unwrap()]));
            let waiter = Waiter::default();
            let (msgid, receiver) =
                waiter.alloc_until(Instant::now() + Duration::from_secs(1), writes(&target));
            let conn_id = next_conn_id();
            waiter.bind_connection(msgid, conn_id);

            let observation = Arc::new(ObserveHolds {
                target: Arc::downgrade(&target),
                at_wake: Mutex::new(Vec::new()),
            });
            let waker = Waker::from(observation.clone());
            let mut context = Context::from_waker(&waker);
            let mut receiving = pin!(receiver.recv());
            assert!(receiving.as_mut().poll(&mut context).is_pending());

            match completion {
                Completion::Response => waiter.post(msgid, Some(conn_id), Message::default()),
                Completion::ConnectionFailure => {
                    waiter.fail_connection(conn_id, &Error::kind(ErrorKind::ConnectionClosed))
                }
                Completion::Expiry => waiter.expire(Instant::now() + Duration::from_secs(2)),
            }

            // Every path must release the waiter's hold before waking the caller.
            assert_eq!(
                *observation.at_wake.lock().unwrap(),
                [1],
                "{completion:?} woke before releasing its memory holds"
            );
            let Poll::Ready(result) = receiving.as_mut().poll(&mut context) else {
                panic!("{completion:?} woke the receiver without completing it");
            };
            match completion {
                Completion::Response => {
                    result.unwrap();
                }
                Completion::ConnectionFailure => {
                    assert_eq!(result.unwrap_err().kind, ErrorKind::ConnectionClosed);
                }
                Completion::Expiry => {
                    assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);
                }
            }
            assert_eq!(Arc::strong_count(&target), 1);
        }
    }

    #[tokio::test]
    async fn test_waiter() {
        let msg_waiter = Arc::new(Waiter::default());

        let (msgid, rx) = msg_waiter.alloc(std::time::Duration::from_secs(30));
        assert_eq!(msgid, 1);

        let handle = {
            let msg_waiter = Arc::clone(&msg_waiter);
            tokio::spawn(async move {
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                let mut msg = Message::default();
                msg.meta.method = "dummy".into();
                msg_waiter.post(msgid, None, msg);
            })
        };

        let msg = rx.recv().await.unwrap();
        assert_eq!(msg.meta.method, "dummy");
        handle.await.unwrap();

        let (msgid, rx) = msg_waiter.alloc(std::time::Duration::from_secs(30));
        drop(rx); // drop the receiver to trigger the cleaner's Drop
        assert!(msg_waiter.id_map.get(&msgid).is_none());
    }

    #[tokio::test]
    async fn test_waiter_post_nonexistent_msgid() {
        let waiter = Waiter::default();
        // Posting to a non-existent msgid should log a warning and not panic.
        waiter.post(42, None, Message::default());
    }

    #[tokio::test]
    async fn test_waiter_write_target_is_reachable_while_pending() {
        let pool = ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build();

        let waiter = Waiter::default();

        // The target is attached for as long as the request is pending.
        let mut buf = pool.allocate(1024 * 1024).unwrap();
        buf.set_len(5);
        let target = WriteTarget::new(BufferSet::new(vec![buf]));
        let (msgid, rx) = waiter.alloc_until(later(), writes(&target));
        let conn_id = next_conn_id();
        waiter.bind_connection(msgid, conn_id);

        // A handler-side clone writes into the target.
        let handler_clone = waiter
            .write_target(msgid, conn_id)
            .expect("target must be visible");
        handler_clone.copy_in(0, b"hello").unwrap();
        drop(handler_clone);

        // Posting the response removes the entry and its hold on the target.
        waiter.post(msgid, Some(conn_id), Message::default());
        rx.recv().await.unwrap();
        assert!(waiter.write_target(msgid, conn_id).is_none());
        assert_eq!(Arc::strong_count(&target), 1);
        let buffers = target.seal(None).await.unwrap();
        assert_eq!(&buffers[0][..], b"hello");
    }

    #[tokio::test]
    async fn test_waiter_write_target_after_timeout() {
        let pool = ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build();

        let waiter = Waiter::default();
        let mut buf = pool.allocate(1024 * 1024).unwrap();
        buf.set_len(1);
        let target = WriteTarget::new(BufferSet::new(vec![buf]));
        let (msgid, rx) = waiter.alloc_until(later(), writes(&target));
        let conn_id = next_conn_id();
        waiter.bind_connection(msgid, conn_id);
        assert!(waiter.write_target(msgid, conn_id).is_some());

        // Drop receiver (simulates timeout cleanup).
        drop(rx);

        // The target is gone together with the entry.
        assert!(waiter.write_target(msgid, conn_id).is_none());
    }

    #[test]
    fn memory_routes_are_reachable_only_from_the_requests_connection() {
        let pool = ruapc_bufpool::BufferPool::new(Vec::new());
        let buffers = [pool.allocate(4).unwrap()];
        let source = ReadSource::new(&buffers);
        let (route, _service) = serve_read_source(&source);
        let target = WriteTarget::new(BufferSet::new(vec![pool.allocate(4).unwrap()]));
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc_until(
            later(),
            MemoryRoutes {
                read_source: Some(route),
                write_target: Some(target),
                #[cfg(feature = "rdma")]
                source_guard: None,
                #[cfg(feature = "rdma")]
                activity: Default::default(),
            },
        );
        let (conn_id, other) = (next_conn_id(), next_conn_id());

        // Before the request is bound to a connection, no peer has its ID.
        assert!(waiter.read_source(msgid, conn_id).is_none());
        assert!(waiter.write_target(msgid, conn_id).is_none());

        waiter.bind_connection(msgid, conn_id);
        assert!(waiter.read_source(msgid, conn_id).is_some());
        assert!(waiter.write_target(msgid, conn_id).is_some());
        // Another connection of the same process cannot guess its way in.
        assert!(waiter.read_source(msgid, other).is_none());
        assert!(waiter.write_target(msgid, other).is_none());
    }

    #[tokio::test]
    async fn test_waiter_fail_connection() {
        let waiter = Waiter::default();
        let conn_id = super::next_conn_id();

        // Bound entry: fails eagerly with the given error.
        let (msgid_bound, rx_bound) = waiter.alloc(std::time::Duration::from_secs(30));
        waiter.bind_connection(msgid_bound, conn_id);

        // Unbound entry: must survive the connection failure.
        let (msgid_other, _rx_other) = waiter.alloc(std::time::Duration::from_secs(30));

        // Entry bound to a different connection: must also survive.
        let (msgid_diff, _rx_diff) = waiter.alloc(std::time::Duration::from_secs(30));
        waiter.bind_connection(msgid_diff, super::next_conn_id());

        let err = Error::new(ErrorKind::ConnectionClosed, "connection closed".into());
        waiter.fail_connection(conn_id, &err);

        let result = rx_bound.recv().await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::ConnectionClosed);
        assert!(!waiter.contains_message_id(msgid_bound));
        assert!(waiter.contains_message_id(msgid_other));
        assert!(waiter.contains_message_id(msgid_diff));
    }

    #[test]
    fn test_bind_connection_missing_entry_is_noop() {
        let waiter = Waiter::default();
        // Binding a non-existent msgid must not panic or create entries.
        waiter.bind_connection(12345, 1);
        assert!(!waiter.contains_message_id(12345));
    }

    #[test]
    fn test_waiter_debug_format() {
        let waiter = Waiter::default();
        let debug = format!("{waiter:?}");
        assert!(debug.contains("Waiter"));
    }
}
