//! Keep short-lived calls with long deadlines off the runtime's shared timer
//! queue. A reply and the lane's deadline sweep wake the same ticket. Exact
//! timers bound short reply waits, template initialization and backpressure.

use std::{
    future::poll_fn,
    sync::atomic::{AtomicU64, Ordering},
    task::Poll,
    time::Duration,
};

use tokio::{
    sync::Notify,
    time::{Instant, MissedTickBehavior, timeout_at},
};

use super::{
    reply::Response,
    slots::{Calls, Ticket},
};
use crate::{ErrorKind, Result};

const TICK: Duration = Duration::from_millis(25);
const LEAD: Duration = Duration::from_millis(75);

pub(super) struct Deadlines {
    active: Notify,
    origin: Instant,
    next: AtomicU64,
}

impl Default for Deadlines {
    fn default() -> Self {
        Self {
            active: Notify::new(),
            origin: Instant::now(),
            next: AtomicU64::new(u64::MAX),
        }
    }
}

impl Deadlines {
    pub(super) async fn sweep(&self, calls: &Calls) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            // Keep the IPC reader alive for late replies and EOF, but
            // dormant lanes need no periodic alarm task wakeups.
            if self.next.load(Ordering::Relaxed) == u64::MAX {
                self.active.notified().await;
            }
            tick.tick().await;
            self.wake_before(calls, Instant::now() + LEAD);
        }
    }

    fn millis(&self, end: Instant) -> u64 {
        end.saturating_duration_since(self.origin).as_millis() as u64
    }

    fn note(&self, end: Instant) {
        let millis = self.millis(end);
        if millis < self.next.load(Ordering::Relaxed)
            && self.next.fetch_min(millis, Ordering::Relaxed) == u64::MAX
        {
            // A permit survives a race with the sweep arming its wait.
            self.active.notify_one();
        }
    }

    fn wake_before(&self, calls: &Calls, cutoff: Instant) {
        if self.next.load(Ordering::Relaxed) > self.millis(cutoff) {
            return;
        }
        // Clear the hint before taking any slot lock. A concurrent insertion
        // is either seen by this scan or updates the hint after its slot
        // was scanned. A cancelled alarm can only cause an extra scan.
        self.next.store(u64::MAX, Ordering::Relaxed);
        calls.wake_before(cutoff, |end| self.note(end));
    }

    // Only the matched reply is delivered to the caller. Recheck after
    // taking it, including when polling it and the timer are both ready.
    pub(super) async fn response(&self, ticket: &Ticket<'_>, end: Instant) -> Result<Response> {
        let ready = poll_fn(|cx| match ticket.poll_response(cx, Some(end)) {
            Poll::Ready(result) => Poll::Ready(Some(result)),
            Poll::Pending => {
                self.note(end);
                // Check after registration in case the sweep just passed.
                if end <= Instant::now() + LEAD {
                    Poll::Ready(None)
                } else {
                    Poll::Pending
                }
            }
        })
        .await;
        let reply = match ready {
            Some(reply) => reply?,
            None => timeout_at(end, poll_fn(|cx| ticket.poll_response(cx, None)))
                .await
                .map_err(|_| ErrorKind::Timeout)??,
        };
        if Instant::now() >= end {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::super::Pending;
    use super::*;
    use crate::{PayloadFormat, ReplyHeader, ReplyKind, managed::ids::ID_ALIGN};
    use bytes::Bytes;
    use std::{
        pin::pin,
        sync::{Arc, atomic::AtomicUsize},
        task::{Context, Wake, Waker},
    };

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn pending(calls: &Calls) -> Ticket<'_> {
        let ticket = calls.reserve(|_| unreachable!()).unwrap();
        ticket.insert(Pending { source: None });
        ticket
    }

    #[test]
    fn cancellation_and_repoll_keep_only_the_current_alarm() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        let end = Instant::now() + Duration::from_secs(20);
        let first = Arc::new(Count::default());
        let last = Arc::new(Count::default());
        {
            let ticket = pending(&calls);
            let mut call = pin!(deadlines.response(&ticket, end));
            for count in [&first, &last] {
                let waker = Waker::from(count.clone());
                assert!(
                    call.as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
            }
            deadlines.wake_before(&calls, end - Duration::from_nanos(1));
            assert_eq!(last.0.load(Ordering::Relaxed), 0);
            deadlines.wake_before(&calls, end);
            assert_eq!(first.0.load(Ordering::Relaxed), 0);
            assert_eq!(last.0.load(Ordering::Relaxed), 1);
            let waker = Waker::from(last.clone());
            assert!(
                call.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        deadlines.wake_before(&calls, end);
        assert_eq!(last.0.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn idle_sweep_is_parked_until_the_first_long_budget() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        let sweep = deadlines.sweep(&calls);
        tokio::pin!(sweep);
        assert!(futures_util::poll!(sweep.as_mut()).is_pending());
        assert_eq!(deadlines.next.load(Ordering::Relaxed), u64::MAX);
        for _ in 0..2 {
            let ticket = pending(&calls);
            let end = Instant::now() + LEAD + 2 * TICK;
            let result = tokio::select! {
                biased;
                () = &mut sweep => unreachable!(),
                result = deadlines.response(&ticket, end) => result,
                () = tokio::time::sleep(Duration::from_secs(3)) => panic!("missed deadline"),
            };
            assert_eq!(result.err().unwrap().kind, ErrorKind::Timeout);
            assert!(Instant::now() >= end);
        }
    }

    #[tokio::test]
    async fn ready_results_observe_expiry_even_before_the_alarm_is_polled() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        let owner: Arc<[u8]> = Arc::from(&b"data"[..]);
        for delay in [Duration::ZERO, 2 * LEAD] {
            let ticket = pending(&calls);
            let end = Instant::now() + delay;
            let mut call = pin!(deadlines.response(&ticket, end));
            if !delay.is_zero() {
                assert!(futures_util::poll!(&mut call).is_pending());
            }
            calls.complete(
                ticket.id(),
                Ok(Response::Inline(
                    ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                    Bytes::from_owner(owner.clone()).into(),
                )),
            );
            tokio::time::sleep_until(end).await;
            assert_eq!(call.await.err().unwrap().kind, ErrorKind::Timeout);
            assert_eq!(Arc::strong_count(&owner), 1);
        }
        let ticket = pending(&calls);
        calls.complete(ticket.id(), Err(ErrorKind::ConnectionClosed.into()));
        assert_eq!(
            deadlines
                .response(&ticket, Instant::now())
                .await
                .err()
                .unwrap()
                .kind,
            ErrorKind::ConnectionClosed
        );
    }

    #[tokio::test]
    async fn an_expired_or_short_budget_needs_no_sweeper() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        for delay in [Duration::ZERO, Duration::from_millis(15)] {
            let end = Instant::now() + delay;
            let ticket = pending(&calls);
            let call = deadlines.response(&ticket, end);
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), call)
                    .await
                    .unwrap()
                    .err()
                    .unwrap()
                    .kind,
                ErrorKind::Timeout
            );
            assert!(Instant::now() >= end);
        }
    }
}
