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
use crate::{
    Error, Message, MsgMeta, Payload, ReplyHeader, Result,
    managed::protocol::{MAX_CALLS, invalid},
    rdma::SessionUse,
};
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
    Inline {
        header: ReplyHeader,
        payload: Payload,
    },
    Shared {
        header: ReplyHeader,
        receipt: reply::Receipt,
    },
}

fn reply_header(meta: &MsgMeta) -> Result<ReplyHeader> {
    meta.reply_header()
        .ok_or_else(|| invalid("invalid reply direction"))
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
    activity: SessionUse,
    peer: Arc<Peer>,
    // Materialize only for reverse calls and large response deliveries.
    route: Option<Arc<Attachments>>,
    phase: Phase,
}

impl Entry {
    fn matches(&self, wire_id: u64, conn: u64) -> bool {
        self.wire_id == wire_id
            && self.binding.matches(Some(conn))
            && !matches!(self.phase, Phase::Raced(_))
    }

    fn finish(mut self, result: Result<Completion>, batch: Option<&mut ReplyBatch>) {
        let result = self.binding.finish_response(result, &mut self.activity);
        let permit = match self.phase {
            Phase::Waiting(pending) => return pending.finish(result),
            Phase::Accepted(permit) => permit,
            _ => unreachable!("completion without acceptance"),
        };
        // A pre-acceptance retry has another wire ID and keeps its worker.
        // Materializing a callback route does not preclude batching a short SEND.
        debug_assert!(self.route.as_ref().is_none_or(|r| r.id() == self.wire_id));
        match (batch, result) {
            (Some(batch), Ok(Completion::Inline { header, payload }))
                if payload.len() < crate::managed::protocol::SHARE_AT =>
            {
                // Publish only after returning the slot so a replacement can use it.
                drop(permit);
                batch.push(self.peer, self.wire_id, header, payload);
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
    pub(super) fn commit(mut self, permit: Permit, activity: SessionUse) {
        let completed = {
            let mut bucket = self.bucket.lock().unwrap();
            let slot = &mut bucket.inline[self.index];
            let entry = slot.as_mut().expect("submitting");
            debug_assert_eq!(entry.wire_id, self.id);
            entry.activity = activity;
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
        mut pending: Pending<Completion>,
    ) {
        // Handoff can discard the worker's pending receiver while a network
        // response is still outstanding. The entry survives that handoff.
        let activity = std::mem::take(&mut pending.routes.activity);
        self.bucket(wire_id).lock().unwrap().insert(Entry {
            wire_id,
            binding: Binding::new(deadline),
            activity,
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
        let id = route.id();
        let mut bucket = self.bucket(id).lock().unwrap();
        let Some(entry) = bucket.iter_mut().flatten().find(|e| e.wire_id == id) else {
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
    /// response, callback or body delivery on another dispatch worker.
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
            activity: SessionUse::default(),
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
            Ok(Completion::Inline {
                header: reply_header(&m.meta)?,
                payload: m.payload,
            })
        })
        .err()
    }

    pub(crate) fn post_shared(
        &self,
        meta: &MsgMeta,
        conn: u64,
        expected: &Arc<Attachments>,
        receipt: Result<reply::Receipt>,
    ) -> bool {
        self.try_post(meta.msgid, conn, Some(expected), None, receipt, |receipt| {
            Ok(Completion::Shared {
                receipt: receipt?,
                header: reply_header(meta)?,
            })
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

    /// A worker may still own the device reservation outside this table.
    /// Synchronous batches have no such charge, including shared frames.
    pub(crate) fn device_bound(&self, id: u64, conn: u64) -> bool {
        let bucket = self.bucket(id).lock().unwrap();
        bucket.iter().flatten().any(|entry| {
            entry.matches(id, conn)
                && match &entry.phase {
                    Phase::Waiting(_) => entry.route.as_ref().is_some_and(|route| route.scheduled),
                    Phase::Accepted(permit) => permit.dispatch.is_some(),
                    Phase::Submitting | Phase::Raced(_) => false,
                }
        })
    }

    pub(crate) fn fail_on_connection(&self, id: u64, conn: u64, error: Error) -> Result<()> {
        self.try_post(id, conn, None, None, error, Err)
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
                if slot.as_ref().is_some_and(owned) {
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

    // Diagnostic snapshot after dispatch failed. A raced slot has a result
    // already and cannot match another response while submission finishes.
    // A live slot can still be unbound before transport admission.
    pub(crate) fn response_binding(&self, id: u64) -> Option<Option<u64>> {
        self.bucket(id)
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .find(|e| e.wire_id == id && !matches!(e.phase, Phase::Raced(_)))
            .map(|e| e.binding.connection_id())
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
    frames: Vec<(u64, ReplyHeader, Payload)>,
}

impl ReplyBatch {
    fn push(&mut self, peer: Arc<Peer>, id: u64, header: ReplyHeader, payload: Payload) {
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
        self.groups[index].frames.push((id, header, payload));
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
    use super::super::{forward::route, tests::test_peer};
    use super::*;
    use crate::{
        ErrorKind, PayloadFormat, ReplyKind, Waiter,
        managed::{protocol::Control, stream::test_sender},
        sockets::SendRequest,
    };
    use ruapc_bufpool::managed::ring;
    use std::time::Duration;

    fn response(msgid: u64) -> MsgMeta {
        MsgMeta::response(msgid, PayloadFormat::MessagePack, ReplyKind::Application)
    }

    #[tokio::test]
    async fn unmatched_reply_preserves_the_live_managed_binding_until_the_first_valid_reply() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let id = waiter.reserve_ids().unwrap();
        let table = waiter.completions.get_or_init(Completions::default);
        let deadline = Instant::now() + Duration::from_secs(30);
        let _submission = table.prepare(id, 7, deadline, &peer).unwrap();
        let reply = || Message::new(response(id), Payload::empty());
        waiter.post(id, Some(8), reply());
        assert_eq!(waiter.response_binding(id), Some(Some(7)));
        assert!(waiter.pending_on_connection(id, 7));

        waiter.post(id, Some(7), reply());
        // The slot still exists until submit commits, but its first valid reply won.
        assert_eq!(waiter.response_binding(id), None);
        waiter.post(id, Some(8), reply());
        assert_eq!(waiter.response_binding(id), None);
    }

    #[tokio::test]
    async fn failed_recovery_completes_a_synchronous_submission_once_across_commit() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let end = Instant::now() + Duration::from_secs(30);
        let base = waiter.reserve_ids().unwrap();
        let table = waiter.completions.get_or_init(Completions::default);
        let mut buf = bytes::BytesMut::new();
        for (id, raced) in [(base, true), (base + 1, false)] {
            let permit = peer.slots.acquire(1).unwrap();
            let ticket = table.prepare(id, 7, end, &peer).unwrap();
            assert!(!table.device_bound(id, 7));
            let request = SendRequest::resume(&waiter, 7, id).unwrap();
            assert_eq!(request.deadline(), Some(end));
            assert!(SendRequest::resume(&waiter, 8, id).is_none());
            waiter.fail_on_connection(id, 8, ErrorKind::ConnectionClosed.into());
            request.check().unwrap();
            if raced {
                // Failure before commit retires the binding immediately,
                // but only the synchronous submitter can publish the result.
                waiter.fail_on_connection(id, 7, ErrorKind::Overloaded.into());
                assert!(SendRequest::resume(&waiter, 7, id).is_none());
                assert_eq!(request.check().unwrap_err().kind, ErrorKind::Timeout);
                assert_eq!(reader.read(&mut buf, ring::CAPACITY).unwrap().0, 0);
                assert_eq!(waiter.pending_count(), 1);
                assert_eq!(peer.slots.available(), MAX_CALLS - 1);
            }
            ticket.commit(permit, Default::default());
            if !raced {
                assert_eq!(peer.slots.available(), MAX_CALLS - 1);
                assert!(!table.device_bound(id, 7));
                request.check().unwrap();
                assert!(SendRequest::resume(&waiter, 7, id).is_some());
                waiter.fail_on_connection(id, 7, ErrorKind::Overloaded.into());
            }
            waiter.fail_on_connection(id, 7, ErrorKind::ConnectionClosed.into());
            waiter.post(id, Some(7), Message::default());
            assert!(SendRequest::resume(&waiter, 7, id).is_none());
            assert_eq!(request.check().unwrap_err().kind, ErrorKind::Timeout);
            assert_eq!(waiter.pending_count(), 0);
            assert_eq!(peer.slots.available(), MAX_CALLS);
            reader.read(&mut buf, ring::CAPACITY).unwrap();
            let (control, _) = ruapc_wire::ipc::decode_frame::<Control>(&mut buf)
                .unwrap()
                .unwrap();
            assert!(matches!(control, Control::Failed { id: actual, error }
                if actual == id && error.kind == ErrorKind::Overloaded));
            assert!(buf.is_empty());
        }

        let id = base + 2;
        let ticket = table.prepare(id, 7, end, &peer).unwrap();
        ticket.commit(peer.slots.acquire(1).unwrap(), Default::default());
        let request = SendRequest::resume(&waiter, 7, id).unwrap();
        waiter.cancel_managed(&peer, Some(id));
        assert_eq!(request.check().unwrap_err().kind, ErrorKind::Timeout);
        waiter.fail_on_connection(id, 7, ErrorKind::Overloaded.into());
        assert_eq!(reader.read(&mut buf, ring::CAPACITY).unwrap().0, 0);
        assert_eq!(peer.slots.available(), MAX_CALLS);
        assert_eq!(waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn failed_recovery_of_a_worker_retry_uses_the_bound_wire_id_and_receiver() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let end = Instant::now() + Duration::from_secs(30);
        let sdk_id = waiter.reserve_ids().unwrap();
        let owner = route(&peer, sdk_id);
        let mut permit = Some(peer.slots.acquire(1).unwrap());
        let alloc = || waiter.alloc_managed(end, MemoryRoutes::default(), owner.clone());
        let (first, initial) = alloc();
        waiter.bind_connection(first, 7);
        let stale = SendRequest::resume(&waiter, 7, first).unwrap();
        drop(initial);
        let (wire, retry) = alloc();
        assert_ne!(wire, sdk_id);
        assert!(SendRequest::resume(&waiter, 7, wire).is_none());
        waiter.bind_connection(wire, 7);
        let current = SendRequest::resume(&waiter, 7, wire).unwrap();
        let table = waiter.completions.get().unwrap();
        assert!(!table.device_bound(wire, 7));
        assert_eq!(current.deadline(), Some(end));
        assert_eq!(stale.check().unwrap_err().kind, ErrorKind::Timeout);
        waiter.fail_on_connection(sdk_id, 7, ErrorKind::Timeout.into());
        waiter.fail_on_connection(wire, 8, ErrorKind::Timeout.into());
        current.check().unwrap();
        waiter.fail_on_connection(wire, 7, ErrorKind::Overloaded.into());
        assert_eq!(retry.recv().await.unwrap_err().kind, ErrorKind::Overloaded);
        assert!(SendRequest::resume(&waiter, 7, wire).is_none());
        assert_eq!(waiter.pending_count(), 0);
        // A waiting worker retains admission and owns SDK publication.
        assert!(!waiter.handoff(&owner, &mut permit));
        assert_eq!(peer.slots.available(), MAX_CALLS - 1);
        drop(permit);
        assert_eq!(peer.slots.available(), MAX_CALLS);
        let mut buf = bytes::BytesMut::new();
        assert_eq!(reader.read(&mut buf, ring::CAPACITY).unwrap().0, 0);

        let mut scheduled = route(&peer, sdk_id + 1);
        Arc::get_mut(&mut scheduled).unwrap().scheduled = true;
        let (wire, rx) = waiter.alloc_managed(end, MemoryRoutes::default(), scheduled);
        waiter.bind_connection(wire, 7);
        assert!(table.device_bound(wire, 7));
        assert!(!table.device_bound(wire, 8));
        drop(rx);
        assert!(!table.device_bound(wire, 7));
        assert_eq!(waiter.pending_count(), 0);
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
                header,
                receipt: reply::Receipt::Reused { grant: 41, len: 8192 },
            } if Some(header) == response(wire).reply_header()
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
    async fn an_unswept_expired_reply_releases_its_publication_and_fails_its_waiter() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let pool = &peer.replies.pool;
        let waiter = Waiter::default();
        let owner = route(&peer, waiter.reserve_ids().unwrap());
        let (id, response_rx) =
            waiter.alloc_managed(Instant::now(), MemoryRoutes::default(), owner.clone());
        waiter.bind_connection(id, 1);
        let buffers = vec![pool.allocate(8192).unwrap(), pool.allocate(4096).unwrap()];
        let receipt = reply::Receipt::Rx(pool.publish_group(buffers).unwrap());
        waiter.post_managed(1, response(id), &owner, Ok(receipt));
        assert_eq!(
            response_rx.recv().await.unwrap_err().kind,
            ErrorKind::Timeout
        );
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
        ticket.commit(peer.slots.acquire(1).unwrap(), Default::default());
        assert!(waiter.managed_route(id, 1).is_some());
        let mut batch = ReplyBatch::default();
        waiter.post_response(
            id,
            Some(1),
            Message::new(response(id), Payload::empty()),
            Some(&mut batch),
        );
        assert_eq!(batch.count, 1);
        assert_eq!(peer.slots.available(), MAX_CALLS);
        assert_eq!(waiter.pending_count(), 0);
        batch.flush();
    }
}
