//! A ticket owns a slot from reservation until the calling future returns
//! or drops, even if the ring reader delivers its reply earlier. Tickets keep
//! their complete ID across lease renewals, including before publication.
use std::{
    mem,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};

use tokio::time::Instant;

use super::{Pending, reply::Response};
use crate::{
    ErrorKind, Result,
    managed::{
        ids::{ID_ALIGN, ID_COUNT, slot, validate_start},
        protocol::{MAX_CALLS, invalid},
    },
};

const BITS: usize = u64::BITS as usize;
const WORDS: usize = MAX_CALLS / BITS;
const _: () = assert!(WORDS * BITS == MAX_CALLS);

// The low bit of a slot-aligned base is available for single-flight
// renewal. A slow renewal leaves 1/16 of the range for new reservations.
const RENEWING: u64 = 1;
const RENEW_AT: u64 = ID_COUNT - ID_COUNT / 16;

struct Slot {
    // The active ID, or the next candidate after removal. Only a ticket
    // owner can raise this to the start of a newer lease before insert.
    id: AtomicU64,
    state: Mutex<State>,
}

// Only Waiting is addressable by the ring reader.
// A delivered reply belongs to the ticket even before its first poll.
#[derive(Default)]
enum State {
    #[default]
    Empty,
    Waiting(Pending, Option<Waker>, Option<Instant>),
    Ready(Result<Response>),
}

impl Slot {
    // A cancellation can withdraw only a live request. Only the ticket's
    // destructor can discard an unpublished reservation or an unread reply.
    fn retire(&self, id: u64, abandon: bool) -> State {
        let mut state = self.state.lock().unwrap();
        if self.id.load(Ordering::Relaxed) != id
            || (!abandon && !matches!(*state, State::Waiting(..)))
        {
            return State::Empty;
        }
        let old = mem::take(&mut *state);
        self.id.store(id + ID_ALIGN, Ordering::Release);
        old
    }
}

pub(super) struct Calls {
    lease: AtomicU64,
    cursor: AtomicUsize,
    free: [AtomicU64; WORDS],
    slots: LazyLock<Arc<[Slot]>>,
}

pub(super) struct Ticket<'a> {
    calls: &'a Calls,
    id: u64,
}

impl Calls {
    pub(super) fn new(start: u64) -> Result<Self> {
        validate_start(start)?;
        Ok(Self {
            lease: AtomicU64::new(start),
            cursor: AtomicUsize::new(0),
            free: [const { AtomicU64::new(u64::MAX) }; WORDS],
            // Inactive lanes need no slot storage. The first reservation
            // advances the index to this lane's lease just as on renewal.
            slots: LazyLock::new(|| {
                (0..MAX_CALLS)
                    .map(|index| Slot {
                        id: AtomicU64::new(index as u64),
                        state: Mutex::new(State::Empty),
                    })
                    .collect()
            }),
        })
    }

    pub(super) fn install(&self, start: u64) -> Result<()> {
        validate_start(start)?;
        let current = self.lease.load(Ordering::Acquire);
        if current & RENEWING == 0 || start < (current & !RENEWING) + ID_COUNT {
            return Err(invalid("unexpected request ID lease"));
        }
        self.lease
            .compare_exchange(current, start, Ordering::Release, Ordering::Relaxed)
            .map_err(|_| invalid("concurrent request ID renewal"))?;
        Ok(())
    }

    pub(super) fn reserve(&self, renew: impl FnOnce(u64)) -> Result<Ticket<'_>> {
        // The wrapping cursor is only a placement hint. A long-lived call
        // blocks a slot without burning IDs on each turn of the cursor.
        let hint = self.cursor.fetch_add(1, Ordering::Relaxed) % MAX_CALLS;
        let first = (hint / WORDS) as u32;
        for step in 0..WORDS {
            // Stripe consecutive reservations across different bitmap words.
            let word = (hint + step) % WORDS;
            let free = &self.free[word];
            let mut bits = free.load(Ordering::Relaxed);
            let mut skipped = 0u64;
            while bits != 0 {
                let bit = (bits.rotate_right(first).trailing_zeros() + first) % u64::BITS;
                let mask = 1u64 << bit;
                bits = free.fetch_and(!mask, Ordering::Acquire) & !skipped;
                if bits & mask == 0 {
                    continue;
                }
                let index = word + bit as usize * WORDS;
                let slot = &self.slots[index];
                let lease = self.lease.load(Ordering::Acquire);
                let start = lease & !RENEWING;
                let mut id = slot.id.load(Ordering::Relaxed);
                if id < start {
                    id = start + index as u64;
                    slot.id.store(id, Ordering::Relaxed);
                } else if id >= start + ID_COUNT {
                    // This slot ran out before the renewal arrived. Keep it
                    // available for the next lease and try the others once.
                    free.fetch_or(mask, Ordering::Release);
                    skipped |= mask;
                    bits &= !mask;
                    continue;
                }
                let ticket = Ticket { calls: self, id };
                if id - start >= RENEW_AT
                    && lease == start
                    && self
                        .lease
                        .compare_exchange(
                            start,
                            start | RENEWING,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                {
                    renew(start);
                }
                return Ok(ticket);
            }
        }
        Err(ErrorKind::Overloaded.into())
    }

    // Deadlines and replies wake the same task. Taking its current waker
    // under the slot lock makes a concurrent registration visible to one
    // of the sweeper or the registering task's own deadline check.
    pub(super) fn wake_before(&self, cutoff: Instant, mut note: impl FnMut(Instant)) {
        let Some(slots) = LazyLock::get(&self.slots) else {
            return;
        };
        for slot in slots.iter() {
            let due = {
                let mut state = slot.state.lock().unwrap();
                let State::Waiting(_, waker, alarm) = &mut *state else {
                    continue;
                };
                let Some(end) = *alarm else { continue };
                if end > cutoff {
                    note(end);
                    continue;
                }
                *alarm = None;
                waker.take()
            };
            if let Some(waker) = due {
                waker.wake();
            }
        }
    }

    pub(super) fn with_mut<T>(&self, id: u64, f: impl FnOnce(&mut Pending) -> T) -> Option<T> {
        let entry = &self.slots[slot(id)];
        let mut state = entry.state.lock().unwrap();
        if entry.id.load(Ordering::Relaxed) != id {
            return None;
        }
        let State::Waiting(pending, ..) = &mut *state else {
            return None;
        };
        Some(f(pending))
    }

    pub(super) fn contains_key(&self, id: &u64) -> bool {
        self.with_mut(*id, |_| ()).is_some()
    }

    pub(super) fn cancel(&self, id: u64) -> bool {
        matches!(self.slots[slot(id)].retire(id, false), State::Waiting(..))
    }

    pub(super) fn complete(&self, id: u64, result: Result<Response>) {
        let entry = &self.slots[slot(id)];
        let mut state = entry.state.lock().unwrap();
        if entry.id.load(Ordering::Relaxed) != id {
            return;
        }
        if !matches!(*state, State::Waiting(..)) {
            return;
        }
        let old = mem::replace(&mut *state, State::Ready(result));
        drop(state);
        // Both releasing pending resources and waking the receiver can
        // re-enter this table. The reply is already visible to the ticket.
        if let State::Waiting(_, Some(waker), _) = old {
            waker.wake();
        }
    }
}

impl Ticket<'_> {
    pub(super) fn id(&self) -> u64 {
        self.id
    }

    pub(super) fn is_retired(&self) -> bool {
        self.calls.slots[slot(self.id)].id.load(Ordering::Acquire) != self.id
    }

    pub(super) fn insert(&self, call: Pending) {
        let entry = &self.calls.slots[slot(self.id)];
        let mut state = entry.state.lock().unwrap();
        assert_eq!(entry.id.load(Ordering::Relaxed), self.id);
        assert!(matches!(*state, State::Empty));
        *state = State::Waiting(call, None, None);
    }

    pub(super) fn poll_response(
        &self,
        cx: &Context<'_>,
        alarm: Option<Instant>,
    ) -> Poll<Result<Response>> {
        let entry = &self.calls.slots[slot(self.id)];
        // Waker clone and drop can both run arbitrary code. Deliberately
        // declare the replacement before the guard so it is dropped last.
        let mut replacement = Some(cx.waker().clone());
        let mut state = entry.state.lock().unwrap();
        assert_eq!(entry.id.load(Ordering::Relaxed), self.id);
        match &mut *state {
            State::Waiting(_, waker, end) => {
                *end = alarm;
                mem::swap(waker, &mut replacement);
                Poll::Pending
            }
            State::Ready(_) => {
                let State::Ready(result) = mem::take(&mut *state) else {
                    unreachable!()
                };
                entry.id.store(self.id + ID_ALIGN, Ordering::Release);
                Poll::Ready(result)
            }
            State::Empty => unreachable!("response polled before insert"),
        }
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let index = slot(self.id);
        let entry = &self.calls.slots[index];
        // Collection or cancellation already advanced the ID under the slot
        // lock. Avoid retaking that lock for completed calls.
        let abandoned = if entry.id.load(Ordering::Acquire) == self.id {
            entry.retire(self.id, true)
        } else {
            State::Empty
        };
        self.calls.free[index % WORDS].fetch_or(1 << (index / WORDS), Ordering::Release);
        // Dropping an unread reply, a grant, or a waker may run other code.
        drop(abandoned);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PayloadFormat, ReplyHeader, ReplyKind};
    use bytes::Bytes;
    use std::{collections::HashSet, task::Wake, thread};

    fn pending() -> Pending {
        Pending { source: None }
    }

    fn reply() -> Response {
        Response::Inline(
            ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
            Bytes::from_static(b"ok").into(),
        )
    }

    struct Watch {
        calls: Arc<Calls>,
        id: u64,
        wakes: Arc<AtomicUsize>,
    }

    impl Wake for Watch {
        fn wake(self: Arc<Self>) {
            assert!(self.calls.slots[slot(self.id)].state.try_lock().is_ok());
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Drop for Watch {
        fn drop(&mut self) {
            assert!(self.calls.slots[slot(self.id)].state.try_lock().is_ok());
        }
    }

    fn arm(ticket: &Ticket<'_>, calls: &Arc<Calls>, wakes: &Arc<AtomicUsize>) {
        let waker = Waker::from(Arc::new(Watch {
            calls: calls.clone(),
            id: ticket.id(),
            wakes: wakes.clone(),
        }));
        assert!(
            ticket
                .poll_response(&Context::from_waker(&waker), None)
                .is_pending()
        );
    }

    #[test]
    fn only_the_latest_waker_is_notified_and_drops_are_outside_the_lock() {
        let calls = Arc::new(Calls::new(ID_ALIGN).unwrap());
        let ticket = calls.reserve(|_| unreachable!()).unwrap();
        ticket.insert(pending());
        let first = Arc::new(AtomicUsize::new(0));
        let last = Arc::new(AtomicUsize::new(0));
        arm(&ticket, &calls, &first);
        arm(&ticket, &calls, &last);
        assert_eq!(Arc::strong_count(&first), 1);
        assert_eq!(first.load(Ordering::Relaxed), 0);
        calls.complete(ticket.id(), Err(ErrorKind::Timeout.into()));
        calls.complete(ticket.id(), Ok(reply()));
        assert_eq!(last.load(Ordering::Relaxed), 1);
        assert_eq!(Arc::strong_count(&last), 1);
        assert!(matches!(
            ticket.poll_response(&Context::from_waker(Waker::noop()), None),
            Poll::Ready(Err(error)) if error.kind == ErrorKind::Timeout
        ));
    }

    #[test]
    fn cancellation_drops_the_waiter_and_late_replies_cannot_wake_it() {
        let calls = Arc::new(Calls::new(ID_ALIGN).unwrap());
        let wakes = Arc::new(AtomicUsize::new(0));
        for explicit in [true, false] {
            let ticket = calls.reserve(|_| unreachable!()).unwrap();
            let id = ticket.id();
            ticket.insert(pending());
            arm(&ticket, &calls, &wakes);
            if explicit {
                assert!(calls.cancel(id));
            }
            drop(ticket);
            calls.complete(id, Ok(reply()));
            assert_eq!(Arc::strong_count(&wakes), 1);
            assert_eq!(wakes.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn unread_completion_is_released_on_drop_and_forgotten_tickets_stay_reserved() {
        let calls = Calls::new(ID_ALIGN).unwrap();
        let ticket = calls.reserve(|_| unreachable!()).unwrap();
        let id = ticket.id();
        ticket.insert(pending());
        let owner: Arc<[u8]> = Arc::from(&b"data"[..]);
        let bytes = Bytes::from_owner(owner.clone());
        calls.complete(
            id,
            Ok(Response::Inline(
                ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                bytes.into(),
            )),
        );
        assert!(!calls.cancel(id));
        assert_eq!(Arc::strong_count(&owner), 2);
        drop(ticket);
        assert_eq!(Arc::strong_count(&owner), 1);

        calls.cursor.store(0, Ordering::Relaxed);
        let forgotten = calls.reserve(|_| unreachable!()).unwrap();
        assert_eq!(forgotten.id(), id + ID_ALIGN);
        let id = forgotten.id();
        forgotten.insert(pending());
        mem::forget(forgotten);
        calls.complete(id, Ok(reply()));
        assert!(!calls.contains_key(&id));
        calls.cursor.store(0, Ordering::Relaxed);
        let other = calls.reserve(|_| unreachable!()).unwrap();
        assert_ne!(slot(other.id()), slot(id));
    }

    #[test]
    fn cancelled_and_unread_rx_replies_return_their_storage() {
        let calls = Calls::new(ID_ALIGN).unwrap();
        for cancel in [true, false] {
            let ticket = calls.reserve(|_| unreachable!()).unwrap();
            ticket.insert(pending());
            let id = ticket.id();
            if cancel {
                calls.cancel(id);
            }
            let bytes: Arc<[u8]> = Arc::from(&b"body"[..]);
            calls.complete(
                id,
                Ok(Response::Rx(
                    ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                    Bytes::from_owner(bytes.clone()).into(),
                )),
            );
            assert_eq!(Arc::strong_count(&bytes), if cancel { 1 } else { 2 });
            drop(ticket);
            assert_eq!(Arc::strong_count(&bytes), 1);
        }
    }

    #[test]
    fn reply_does_not_free_ticket_and_old_ids_cannot_touch_new_calls() {
        let calls = Calls::new(ID_ALIGN).unwrap();
        let first = calls.reserve(|_| unreachable!()).unwrap();
        let id = first.id();
        let held = (1..MAX_CALLS)
            .map(|_| calls.reserve(|_| unreachable!()).unwrap())
            .collect::<Vec<_>>();
        assert!(calls.reserve(|_| unreachable!()).is_err());
        first.insert(pending());
        assert!(calls.contains_key(&id));
        calls.complete(id, Ok(reply()));
        assert!(!calls.contains_key(&id));
        assert!(!calls.cancel(id));
        calls.complete(id, Err(ErrorKind::Timeout.into()));
        assert!(matches!(
            first.poll_response(&Context::from_waker(Waker::noop()), None),
            Poll::Ready(Ok(Response::Inline(_, data))) if data.contiguous() == Some(b"ok".as_slice())
        ));
        assert!(calls.reserve(|_| unreachable!()).is_err());
        drop(first);

        let reused = calls.reserve(|_| unreachable!()).unwrap();
        assert_eq!(reused.id(), id + MAX_CALLS as u64);
        reused.insert(pending());
        calls.complete(id, Ok(reply()));
        assert!(!calls.cancel(id));
        assert!(calls.with_mut(id, |_| panic!("stale access")).is_none());
        assert!(!calls.cancel(id + ID_COUNT));
        assert!(!calls.cancel(id - 1));
        assert!(calls.contains_key(&reused.id()));
        drop(held);
    }

    #[test]
    fn cancellation_before_and_after_insert_advances_exactly_once() {
        let calls = Calls::new(ID_ALIGN).unwrap();
        let first = calls.reserve(|_| unreachable!()).unwrap();
        let id = first.id();
        calls.complete(id, Ok(reply()));
        assert!(!calls.cancel(id));
        drop(first);
        calls.cursor.store(0, Ordering::Relaxed);
        let next = calls.reserve(|_| unreachable!()).unwrap();
        assert_eq!(next.id(), id + MAX_CALLS as u64);
        next.insert(pending());
        let old = next.id();
        drop(next);
        assert!(!calls.contains_key(&old));
        calls.cursor.store(0, Ordering::Relaxed);
        let later = calls.reserve(|_| unreachable!()).unwrap();
        assert_eq!(later.id(), id + 2 * MAX_CALLS as u64);
        later.insert(pending());
        calls.complete(old, Ok(reply()));
        assert!(calls.cancel(later.id()));
        assert!(!calls.cancel(later.id()));
    }

    #[test]
    fn tickets_keep_their_ids_while_renewing_across_several_ranges() {
        assert!(Calls::new(0).is_err());
        assert!(Calls::new(1).is_err());
        assert!(Calls::new(u64::MAX - ID_COUNT + 1).is_err());
        let mut start = ID_ALIGN;
        let calls = Calls::new(start).unwrap();
        let pinned = calls.reserve(|_| unreachable!()).unwrap();
        let original = pinned.id();
        for _ in 0..3 {
            let next = start + ID_COUNT + ID_ALIGN;
            assert!(calls.install(next).is_err());
            // Advance one idle slot to the threshold without a billion calls.
            calls.cursor.store(1, Ordering::Relaxed);
            calls.slots[1]
                .id
                .store(start + RENEW_AT + 1, Ordering::Relaxed);
            let ticket = calls.reserve(|base| assert_eq!(base, start)).unwrap();
            assert_eq!(ticket.id(), start + RENEW_AT + 1);
            ticket.insert(pending());
            assert!(calls.install(next + 1).is_err());
            assert!(calls.install(start).is_err());
            calls.install(next).unwrap();
            assert!(calls.install(next).is_err());
            assert!(calls.cancel(ticket.id()));
            drop(ticket);
            calls.cursor.store(1, Ordering::Relaxed);
            let current = calls.reserve(|_| unreachable!()).unwrap();
            assert_eq!(current.id(), next + 1);
            start = next;
        }
        assert_eq!(pinned.id(), original);
        pinned.insert(pending());
        assert!(calls.cancel(original));
        drop(pinned);
        calls.cursor.store(0, Ordering::Relaxed);
        let latest = calls.reserve(|_| unreachable!()).unwrap();
        assert_eq!(latest.id(), start);
        latest.insert(pending());
        assert!(!calls.cancel(original));
        assert!(calls.cancel(latest.id()));
    }

    #[test]
    fn exhausted_slots_pause_until_the_next_lease_and_never_wrap() {
        let first = ID_ALIGN;
        let calls = Calls::new(first).unwrap();
        let use_last_stride = |start| {
            let base = start + ID_COUNT - ID_ALIGN;
            for (index, slot) in calls.slots.iter().enumerate() {
                slot.id.store(base + index as u64, Ordering::Relaxed);
            }
        };
        use_last_stride(first);
        let mut renewals = Vec::new();
        for _ in 0..MAX_CALLS {
            drop(calls.reserve(|start| renewals.push(start)).unwrap());
        }
        assert_eq!(renewals, [first]);
        assert!(calls.reserve(|_| unreachable!()).is_err());
        let last = u64::MAX - ID_COUNT - ID_ALIGN + 1;
        calls.install(last).unwrap();
        use_last_stride(last);
        for _ in 0..MAX_CALLS {
            let ticket = calls.reserve(|start| renewals.push(start)).unwrap();
            assert!((last..last + ID_COUNT).contains(&ticket.id()));
        }
        assert_eq!(renewals, [first, last]);
        assert!(calls.reserve(|_| unreachable!()).is_err());
    }

    #[test]
    fn cold_lane_slots_enter_the_right_lease_on_first_use() {
        for start in [ID_ALIGN, ID_COUNT * 10] {
            let calls = Calls::new(start).unwrap();
            assert!(LazyLock::get(&calls.slots).is_none());
            let tickets: Vec<_> = (0..MAX_CALLS)
                .map(|_| calls.reserve(|_| unreachable!()).unwrap())
                .collect();
            for (i, ticket) in tickets.iter().enumerate() {
                assert_eq!(ticket.id(), start + i as u64);
            }
        }
    }

    #[test]
    fn concurrent_reservations_issue_unique_ids() {
        let calls = Calls::new(ID_ALIGN).unwrap();
        for slot in calls.slots.iter() {
            slot.id.fetch_add(ID_ALIGN + RENEW_AT, Ordering::Relaxed);
        }
        let renewals = AtomicUsize::new(0);
        let ids = thread::scope(|scope| {
            let jobs = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        (0..1024)
                            .map(|_| {
                                let ticket = calls
                                    .reserve(|start| {
                                        assert_eq!(start, ID_ALIGN);
                                        renewals.fetch_add(1, Ordering::Relaxed);
                                        calls.install(start + ID_COUNT).unwrap();
                                    })
                                    .unwrap();
                                ticket.insert(pending());
                                assert!(calls.cancel(ticket.id()));
                                ticket.id()
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect::<Vec<_>>();
            jobs.into_iter()
                .flat_map(|job| job.join().unwrap())
                .collect::<HashSet<_>>()
        });
        assert_eq!(ids.len(), 8 * 1024);
        assert_eq!(renewals.load(Ordering::Relaxed), 1);
        assert!(ids.iter().any(|&id| id >= ID_ALIGN + ID_COUNT));
    }
}
