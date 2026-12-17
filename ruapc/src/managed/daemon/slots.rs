//! One completion table for the daemon's RPCs. A worker can retain a
//! receiver while serving memory operations, or transfer the permit to
//! the dispatch worker once the transport accepts the submission.
use crate::task::{
    MemoryRoutes,
    waiter::{Binding, FailureScope, Pending},
};
use std::{
    hash::BuildHasher,
    sync::{Arc, Mutex},
    time::Instant,
};

use super::{Attachments, Peer, Permit, reply};
use crate::{Error, Message, Result, managed::protocol::MAX_CALLS};
use ruapc_bufpool::managed::Region;

// Keep synchronous reservations at stable indices. Only an asynchronous
// sender can overflow the inline array, and each extra slot still requires
// admission. A delayed reply can never acquire a new slot by index alone.
#[derive(Default)]
struct Slots {
    inline: [Option<Entry>; 4],
    overflow: Vec<Option<Entry>>,
}

impl Slots {
    fn iter(&self) -> impl Iterator<Item = &Option<Entry>> {
        self.inline.iter().chain(&self.overflow)
    }
    fn iter_mut(&mut self) -> impl Iterator<Item = &mut Option<Entry>> {
        self.inline.iter_mut().chain(&mut self.overflow)
    }

    fn insert(&mut self, entry: Entry) {
        if let Some(slot) = self.iter_mut().find(|s| s.is_none()) {
            *slot = Some(entry);
            return;
        }
        self.overflow.push(Some(entry));
    }
}

type Bucket = Mutex<Slots>;

pub(crate) struct Completions {
    buckets: Box<[Bucket]>,
    hash: foldhash::fast::RandomState,
}

impl Default for Completions {
    fn default() -> Self {
        Self {
            buckets: (0..MAX_CALLS).map(|_| Bucket::default()).collect(),
            hash: Default::default(),
        }
    }
}

/// A shared reply owns its publication until the winning SDK route sends
/// it. Dropping an unmatched or cancelled result releases that publication.
#[derive(Debug)]
pub(crate) enum Completion {
    Inline(Message),
    Shared {
        flags: crate::MsgFlags,
        receipt: reply::Receipt,
    },
}

enum Phase {
    // The request future owns cleanup and may still be posting.
    Waiting(Box<Pending<Completion>>),
    Submitting,
    // A response, disconnect or sweep beat the sender back from posting.
    // Delay publication until transport acceptance has been decided.
    Raced(Box<Result<Completion>>),
    Accepted(Permit),
}

struct Entry {
    // On retry this differs from route.id(), the original SDK ticket.
    wire_id: u64,
    binding: Binding,
    peer: Arc<Peer>,
    // Materialize only for reverse calls and large response offers.
    route: Option<Arc<Attachments>>,
    phase: Phase,
}

impl Attachments {
    fn submitted(peer: &Arc<Peer>, id: u64, request: Option<Region>) -> Arc<Self> {
        Arc::new(Self {
            first: false.into(),
            id,
            request,
            peer: peer.clone(),
            read: Vec::new(),
            write: Vec::new(),
            source_len: 0,
            writes: None,
        })
    }
}

impl Entry {
    fn matches(&self, wire_id: u64, conn: u64) -> bool {
        self.wire_id == wire_id
            && self.binding.matches(Some(conn))
            && !matches!(self.phase, Phase::Raced(_))
    }

    fn finish(self, result: Result<Completion>, batch: Option<&mut ReplyBatch>) {
        let permit = match self.phase {
            Phase::Waiting(pending) => return pending.finish(result),
            Phase::Accepted(permit) => permit,
            _ => unreachable!("completion without acceptance"),
        };
        // A pre-acceptance retry has another wire ID and keeps its worker.
        // Materializing a callback route does not preclude batching a short SEND.
        debug_assert!(self.route.as_ref().is_none_or(|r| r.id() == self.wire_id));
        match (batch, result) {
            (Some(batch), Ok(Completion::Inline(msg)))
                if msg.payload.len() < crate::managed::protocol::SHARE_AT =>
            {
                // Publish only after returning the slot so a replacement can use it.
                drop(permit);
                batch.push(self.peer, self.wire_id, msg);
            }
            (_, result) => {
                if let Some(route) = self.route {
                    route.complete(result, permit);
                } else {
                    drop(permit);
                    self.peer.respond(self.wire_id, result);
                }
            }
        }
    }
}

/// Held by the synchronous submitter. The lane cannot process Cancel or
/// disconnect until it returns. Dropping before commit withdraws the route.
#[must_use]
pub(super) struct Submission<'a> {
    bucket: &'a Bucket,
    index: usize,
    id: u64,
    committed: bool,
}

impl Submission<'_> {
    pub(super) fn commit(mut self, permit: Permit) {
        let completed = {
            let mut bucket = self.bucket.lock().unwrap();
            let slot = &mut bucket.inline[self.index];
            let entry = slot.as_mut().expect("submitting");
            debug_assert_eq!(entry.wire_id, self.id);
            self.committed = true;
            match std::mem::replace(&mut entry.phase, Phase::Accepted(permit)) {
                Phase::Submitting => None,
                Phase::Raced(result) => Some((slot.take().unwrap(), result)),
                Phase::Waiting(_) | Phase::Accepted(_) => unreachable!(),
            }
        };
        if let Some((entry, result)) = completed {
            entry.finish(*result, None);
        }
    }
}

impl Drop for Submission<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let entry = self.bucket.lock().unwrap().inline[self.index].take();
            debug_assert_eq!(entry.as_ref().map(|entry| entry.wire_id), Some(self.id));
        }
    }
}

impl Completions {
    fn bucket(&self, id: u64) -> &Bucket {
        &self.buckets[self.hash.hash_one(id) as usize % MAX_CALLS]
    }

    #[cfg(test)]
    pub(super) fn collisions(&self) -> impl Iterator<Item = u64> {
        (0..).filter(|&id| std::ptr::eq(self.bucket(id), self.bucket(0)))
    }

    pub(crate) fn attach(
        &self,
        wire_id: u64,
        deadline: Instant,
        route: Arc<Attachments>,
        pending: Pending<Completion>,
    ) {
        self.bucket(wire_id).lock().unwrap().insert(Entry {
            wire_id,
            binding: Binding::new(deadline),
            peer: route.peer.clone(),
            route: Some(route),
            phase: Phase::Waiting(Box::new(pending)),
        });
    }

    pub(crate) fn bind(&self, wire_id: u64, conn: u64) -> Option<Instant> {
        let mut bucket = self.bucket(wire_id).lock().unwrap();
        let entry = bucket
            .iter_mut()
            .flatten()
            .find(|e| e.wire_id == wire_id && matches!(e.phase, Phase::Waiting(_)))?;
        entry.binding.bind(conn)
    }

    pub(crate) fn lookup<T>(
        &self,
        wire_id: u64,
        conn: u64,
        lookup: impl FnOnce(Option<&MemoryRoutes>, Instant) -> T,
    ) -> Option<T> {
        let bucket = self.bucket(wire_id).lock().unwrap();
        let entry = bucket.iter().flatten().find(|e| e.matches(wire_id, conn))?;
        let routes = match &entry.phase {
            Phase::Waiting(pending) => Some(&pending.routes),
            _ => None,
        };
        Some(lookup(routes, entry.binding.deadline))
    }

    // Cancellation and failed send attempts revoke only the worker's own
    // receiver. An accepted slot belongs to network dispatch.
    pub(crate) fn withdraw(&self, id: u64) {
        let mut bucket = self.bucket(id).lock().unwrap();
        let old = bucket
            .iter_mut()
            .find(|s| {
                s.as_ref()
                    .is_some_and(|e| e.wire_id == id && matches!(e.phase, Phase::Waiting(_)))
            })
            .and_then(Option::take);
        drop(bucket);
        drop(old);
    }

    pub(crate) fn handoff(&self, route: &Arc<Attachments>, slot: &mut Option<Permit>) -> bool {
        let mut bucket = self.bucket(route.id()).lock().unwrap();
        let Some(entry) = bucket.iter_mut().flatten().find(|e| e.wire_id == route.id) else {
            return false;
        };
        let Phase::Waiting(service) = &entry.phase else {
            return false;
        };
        if entry.binding.matches(None)
            || service.routes.read_source.is_some()
            || service.routes.write_target.is_some()
            || !entry.route.as_ref().is_some_and(|r| Arc::ptr_eq(r, route))
        {
            return false;
        }
        let Some(permit) = slot.take() else {
            return false;
        };
        let old = std::mem::replace(&mut entry.phase, Phase::Accepted(permit));
        drop(bucket);
        drop(old);
        true
    }

    pub(super) fn prepare(
        &self,
        id: u64,
        conn: u64,
        deadline: Instant,
        peer: &Arc<Peer>,
    ) -> Option<Submission<'_>> {
        self.prepare_route(id, conn, deadline, peer, None)
    }

    /// Install the request grant before a fast SEND can produce a
    /// response, callback or large offer on another dispatch worker.
    pub(super) fn prepare_shared(
        &self,
        id: u64,
        conn: u64,
        deadline: Instant,
        peer: &Arc<Peer>,
        request: Region,
    ) -> Option<Submission<'_>> {
        let route = Attachments::submitted(peer, id, Some(request));
        self.prepare_route(id, conn, deadline, peer, Some(route))
    }

    fn prepare_route(
        &self,
        id: u64,
        conn: u64,
        deadline: Instant,
        peer: &Arc<Peer>,
        route: Option<Arc<Attachments>>,
    ) -> Option<Submission<'_>> {
        let bucket = self.bucket(id);
        let mut slots = bucket.lock().unwrap();
        let index = slots.inline.iter().position(Option::is_none)?;
        let mut binding = Binding::new(deadline);
        binding.bind(conn)?;
        slots.inline[index] = Some(Entry {
            wire_id: id,
            binding,
            peer: peer.clone(),
            route,
            phase: Phase::Submitting,
        });
        Some(Submission {
            bucket,
            index,
            id,
            committed: false,
        })
    }

    pub(crate) fn route(&self, id: u64, conn: u64) -> Option<(Arc<Attachments>, Instant)> {
        let mut bucket = self.bucket(id).lock().unwrap();
        let entry = bucket.iter_mut().flatten().find(|e| e.matches(id, conn))?;
        if entry.binding.deadline <= Instant::now() {
            return None;
        }
        let route = entry
            .route
            .get_or_insert_with(|| Attachments::submitted(&entry.peer, id, None));
        Some((route.clone(), entry.binding.deadline))
    }

    /// Responses to local control RPCs still belong to the direct waiter.
    /// On a miss return its original message without wrapping or cloning it.
    pub(crate) fn post_inline(
        &self,
        wire_id: u64,
        conn: u64,
        batch: Option<&mut ReplyBatch>,
        message: Message,
    ) -> Option<Message> {
        self.try_post(wire_id, conn, None, batch, message, |m| {
            Ok(Completion::Inline(m))
        })
        .err()
    }

    pub(crate) fn post_shared(
        &self,
        wire_id: u64,
        conn: u64,
        expected: &Arc<Attachments>,
        flags: crate::MsgFlags,
        receipt: Result<reply::Receipt>,
    ) -> bool {
        self.try_post(wire_id, conn, Some(expected), None, receipt, |receipt| {
            receipt.map(|receipt| Completion::Shared { flags, receipt })
        })
        .is_ok()
    }

    // Both an inline response and a completed READ contend for the same
    // entry. Verify the receipt owner before deciding the winner.
    fn try_post<T>(
        &self,
        wire_id: u64,
        conn: u64,
        expected: Option<&Arc<Attachments>>,
        batch: Option<&mut ReplyBatch>,
        result: T,
        into_completion: impl FnOnce(T) -> Result<Completion>,
    ) -> std::result::Result<(), T> {
        let mut bucket = self.bucket(wire_id).lock().unwrap();
        let Some(slot) = bucket.iter_mut().find(|s| {
            s.as_ref().is_some_and(|e| {
                e.matches(wire_id, conn)
                    && expected.is_none_or(|r| e.route.as_ref().is_some_and(|a| Arc::ptr_eq(r, a)))
            })
        }) else {
            return Err(result);
        };
        let entry = slot.as_mut().unwrap();
        if matches!(entry.phase, Phase::Submitting) {
            entry.phase = Phase::Raced(Box::new(into_completion(result)));
        } else {
            let entry = slot.take().unwrap();
            drop(bucket);
            entry.finish(into_completion(result), batch);
        }
        Ok(())
    }

    pub(crate) fn fail(&self, scope: FailureScope, err: &Error) {
        let mut failed = Vec::new();
        for bucket in &self.buckets {
            let mut bucket = bucket.lock().unwrap();
            for slot in bucket.iter_mut() {
                let Some(entry) = slot else { continue };
                if scope.matches(&entry.binding) {
                    match entry.phase {
                        Phase::Submitting => entry.phase = Phase::Raced(Box::new(Err(err.clone()))),
                        Phase::Raced(_) => {}
                        Phase::Waiting(_) | Phase::Accepted(_) => failed.push(slot.take().unwrap()),
                    }
                }
            }
            if !bucket.overflow.is_empty() {
                bucket.overflow.retain(Option::is_some);
                if bucket.overflow.is_empty() {
                    bucket.overflow = Vec::new();
                }
            }
        }
        for entry in failed {
            entry.finish(Err(err.clone()), None);
        }
    }

    pub(crate) fn cancel(&self, peer: &Peer, id: Option<u64>) {
        let owned = |entry: &Entry| {
            std::ptr::eq(entry.peer.as_ref(), peer) && matches!(entry.phase, Phase::Accepted(_))
        };
        // Returning a dispatch reservation may wake queued workers. Drop
        // outside the bucket lock, even when tearing down a whole lane.
        if let Some(id) = id {
            let mut bucket = self.bucket(id).lock().unwrap();
            let removed = bucket
                .iter_mut()
                .find(|s| s.as_ref().is_some_and(|e| e.wire_id == id && owned(e)))
                .and_then(Option::take);
            drop(bucket);
            drop(removed);
            return;
        }
        let mut removed = Vec::new();
        for bucket in &self.buckets {
            for slot in bucket.lock().unwrap().iter_mut() {
                if slot.as_ref().is_some_and(&owned) {
                    removed.push(slot.take().unwrap());
                }
            }
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.buckets
            .iter()
            .map(|b| b.lock().unwrap().iter().flatten().count())
            .sum()
    }

    pub(crate) fn contains(&self, id: u64) -> bool {
        self.bucket(id)
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .any(|e| e.wire_id == id)
    }
}

/// Scratch space owned by one dispatch worker. Hold at most one bounded
/// drain's worth of short replies, even if a NIC buffer has many frames.
/// A ready prefix is always published before yielding to the runtime.
#[derive(Default)]
pub(crate) struct ReplyBatch {
    groups: Vec<Group>,
    active: usize,
    count: usize,
}

#[derive(Default)]
struct Group {
    peer: Option<Arc<Peer>>,
    frames: Vec<(u64, crate::MsgFlags, crate::Payload)>,
}

impl ReplyBatch {
    fn push(&mut self, peer: Arc<Peer>, id: u64, msg: Message) {
        // The number of different lanes in one CQ drain is usually small.
        // Bound the search even with many clients on the same session.
        const MAX_GROUPS: usize = 16;
        let index = self.groups[..self.active]
            .iter()
            .position(|g| Arc::ptr_eq(g.peer.as_ref().unwrap(), &peer))
            .unwrap_or_else(|| {
                if self.active == MAX_GROUPS {
                    self.flush();
                }
                let index = self.active;
                if self.groups.len() == index {
                    self.groups.push(Group::default());
                }
                self.groups[index].peer = Some(peer);
                self.active += 1;
                index
            });
        self.groups[index]
            .frames
            .push((id, msg.meta.flags, msg.payload));
        self.count += 1;
        if self.count >= 128 {
            self.flush();
        }
    }

    pub(crate) fn flush(&mut self) {
        for group in &mut self.groups[..self.active] {
            let peer = group.peer.take().unwrap();
            #[cfg(feature = "metrics")]
            let count = group.frames.len();
            peer.tx.send_received_batch(&mut group.frames);
            #[cfg(feature = "metrics")]
            peer.metrics.completions(count);
        }
        self.active = 0;
        self.count = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{route, test_peer};
    use super::*;
    use crate::{ErrorKind, MsgFlags, MsgMeta, Waiter, managed::stream::test_sender};
    use std::time::Duration;

    fn response(msgid: u64) -> MsgMeta {
        MsgMeta {
            msgid,
            flags: MsgFlags::IsRsp | MsgFlags::UseMessagePack,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn only_the_current_attempt_can_deliver_a_shared_reply() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let end = Instant::now() + Duration::from_secs(30);
        let id = waiter.reserve_ids().unwrap();
        let owner = route(&peer, id);
        let alloc = || waiter.alloc_managed(end, MemoryRoutes::default(), owner.clone());
        let (first, initial) = alloc();
        assert_eq!(first, id);
        waiter.bind_connection(first, 1);
        drop(initial);

        let (wire, retry) = alloc();
        assert_ne!(wire, id);
        assert_eq!(waiter.bind_connection_deadline(wire, 2), Some(end));
        assert_eq!(waiter.bind_connection_deadline(wire, 1), None);
        let failure = || Err(Error::kind(ErrorKind::InvalidArgument));
        waiter.post_managed(1, response(first), &owner, failure());
        waiter.post_managed(1, response(wire), &owner, failure());
        waiter.post_managed(2, response(wire), &route(&peer, id), failure());
        assert_eq!(waiter.pending_count(), 1);
        let receipt = reply::Receipt::Reused {
            grant: 41,
            len: 8192,
        };
        waiter.post_managed(2, response(wire), &owner, Ok(receipt));
        waiter.post(wire, Some(2), Message::default());
        assert!(matches!(
            retry.recv().await.unwrap(),
            Completion::Shared {
                flags,
                receipt: reply::Receipt::Reused { grant: 41, len: 8192 },
            } if flags == response(wire).flags
        ));
        assert_eq!(waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn rollback_and_cancellation_return_unread_rx_publications() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let pool = &peer.replies.pool;
        let publish = || {
            let buffer = pool.allocate(8192).unwrap();
            Ok(reply::Receipt::Rx(pool.publish(buffer).unwrap()))
        };
        let waiter = Waiter::default();
        let end = Instant::now() + Duration::from_secs(30);
        let id = waiter.reserve_ids().unwrap();
        let table = waiter.completions.get_or_init(Completions::default);
        let ticket = table.prepare(id, 1, end, &peer).unwrap();
        let (owner, _) = waiter.managed_route(id, 1).unwrap();
        waiter.post_managed(1, response(id), &owner, publish());
        waiter.fail_connection(1, &ErrorKind::ConnectionClosed.into());
        assert!(!pool.release_idle());
        drop(ticket);
        assert!(pool.release_idle());

        let (wire, receiver) = waiter.alloc_managed(end, MemoryRoutes::default(), owner.clone());
        assert_ne!(wire, id);
        waiter.bind_connection(wire, 2);
        waiter.post_managed(2, response(wire), &route(&peer, id), publish());
        assert!(pool.release_idle());
        waiter.post_managed(2, response(wire), &owner, publish());
        assert!(!pool.release_idle());
        drop(receiver);
        assert!(pool.release_idle());
        assert_eq!(waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn a_failed_publication_cannot_complete_a_direct_control_request() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let end = Instant::now() + Duration::from_secs(30);
        let (direct, control) = waiter.alloc_until(end, MemoryRoutes::default());
        let owner = route(&peer, waiter.reserve_ids().unwrap());
        let (wire, worker) = waiter.alloc_managed(end, MemoryRoutes::default(), owner.clone());
        waiter.bind_connection(direct, 1);
        waiter.bind_connection(wire, 1);
        let fail = |id| {
            waiter.post_managed(
                1,
                response(id),
                &owner,
                Err(ErrorKind::InvalidArgument.into()),
            );
        };
        fail(direct);
        fail(wire);
        waiter.post(wire, Some(1), Message::default());
        assert_eq!(
            worker.recv().await.unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        assert_eq!(waiter.pending_count(), 1);
        waiter.post(direct, Some(1), Message::default());
        control.recv().await.unwrap();
        assert_eq!(waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn a_callback_lookup_keeps_a_short_send_batchable() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let id = waiter.reserve_ids().unwrap();
        let end = Instant::now() + Duration::from_secs(30);
        let table = waiter.completions.get_or_init(Completions::default);
        let ticket = table.prepare(id, 1, end, &peer).unwrap();
        ticket.commit(peer.slots.acquire(1).unwrap());
        assert!(waiter.managed_route(id, 1).is_some());
        let mut batch = ReplyBatch::default();
        waiter.post_response(id, Some(1), Message::default(), Some(&mut batch));
        assert_eq!(batch.count, 1);
        assert_eq!(peer.slots.available(), MAX_CALLS);
        assert_eq!(waiter.pending_count(), 0);
        batch.flush();
    }
}
