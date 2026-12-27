//! Keep short-lived calls with long deadlines off the runtime's shared timer
//! queue. The lane only wakes calls approaching their deadlines. An exact
//! timer still covers the last part of each wait, including blocked sends.

use std::{
    future::poll_fn,
    pin::pin,
    sync::{
        LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Poll, Waker},
    time::Duration,
};

use tokio::{
    sync::Notify,
    time::{Instant, MissedTickBehavior, timeout_at},
};

use crate::{
    ErrorKind, Result,
    managed::{ids::slot, protocol::MAX_CALLS},
};

const TICK: Duration = Duration::from_millis(25);
const LEAD: Duration = Duration::from_millis(75);

type Alarm = Mutex<Option<(Instant, Waker)>>;

pub(super) struct Deadlines {
    alarms: LazyLock<Box<[Alarm]>>,
    active: Notify,
    origin: Instant,
    next: AtomicU64,
}

impl Default for Deadlines {
    fn default() -> Self {
        Self {
            alarms: LazyLock::new(|| (0..MAX_CALLS).map(|_| Alarm::default()).collect()),
            active: Notify::new(),
            origin: Instant::now(),
            next: AtomicU64::new(u64::MAX),
        }
    }
}

struct Armed<'a>(&'a Alarm);

impl Drop for Armed<'_> {
    fn drop(&mut self) {
        let old = self.0.lock().unwrap().take();
        drop(old);
    }
}

impl Deadlines {
    pub(super) async fn sweep(&self) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            // Keep the IPC reader alive for late replies and EOF, but
            // dormant lanes need no periodic alarm task wakeups.
            if self.next.load(Ordering::Relaxed) == u64::MAX {
                self.active.notified().await;
            }
            tick.tick().await;
            self.wake_before(Instant::now() + LEAD);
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

    fn wake_before(&self, cutoff: Instant) {
        if self.next.load(Ordering::Relaxed) > self.millis(cutoff) {
            return;
        }
        // Clear the hint before taking any alarm lock. A concurrent insertion
        // is either seen by this scan or updates the hint after its slot
        // was scanned. A cancelled alarm can only cause an extra scan.
        self.next.store(u64::MAX, Ordering::Relaxed);
        for alarm in self.alarms.iter() {
            let due = {
                let mut entry = alarm.lock().unwrap();
                if let Some((end, _)) = &*entry
                    && *end > cutoff
                {
                    self.note(*end);
                    continue;
                }
                entry.take()
            };
            if let Some((_, waker)) = due {
                waker.wake();
            }
        }
    }

    // The ticket stays reserved for this entire wait. Only the calling task
    // polls the exchange or its borrowed read source, even on timeout.
    pub(super) async fn run<T>(
        &self,
        ticket: &super::slots::Ticket<'_>,
        end: Instant,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        // A ready reply can win the same poll as expiry on either alarm path.
        // Its storage drops here when the SDK can no longer deliver it in time.
        let mut work = pin!(async {
            let reply = work.await?;
            if Instant::now() >= end {
                return Err(ErrorKind::Timeout.into());
            }
            Ok(reply)
        });
        if end > Instant::now() + LEAD {
            let alarm = &self.alarms[slot(ticket.id())];
            let _armed = Armed(alarm);
            let ready = poll_fn(|cx| {
                if let Poll::Ready(value) = work.as_mut().poll(cx) {
                    return Poll::Ready(Some(value));
                }
                let waker = cx.waker().clone();
                let old = alarm.lock().unwrap().replace((end, waker));
                drop(old);
                self.note(end);
                // Check after registering in case a scan just passed us.
                if end <= Instant::now() + LEAD {
                    Poll::Ready(None)
                } else {
                    Poll::Pending
                }
            })
            .await;
            if let Some(value) = ready {
                return value;
            }
        }
        timeout_at(end, work)
            .await
            .map_err(|_| ErrorKind::Timeout)?
    }
}

#[cfg(test)]
mod tests {
    use super::super::slots::Calls;
    use super::*;
    use crate::managed::ids::ID_ALIGN;
    use std::{
        future::pending,
        sync::{Arc, atomic::AtomicUsize},
        task::{Context, Wake},
    };

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn cancellation_and_repoll_keep_only_the_current_alarm() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        let ticket = calls.reserve(|_| unreachable!()).unwrap();
        let end = Instant::now() + Duration::from_secs(20);
        let first = Arc::new(Count::default());
        let last = Arc::new(Count::default());
        {
            let mut call = pin!(deadlines.run::<()>(&ticket, end, pending()));
            for count in [&first, &last] {
                let waker = Waker::from(count.clone());
                assert!(
                    call.as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
            }
            deadlines.wake_before(end - Duration::from_nanos(1));
            assert_eq!(last.0.load(Ordering::Relaxed), 0);
            deadlines.wake_before(end);
            assert_eq!(first.0.load(Ordering::Relaxed), 0);
            assert_eq!(last.0.load(Ordering::Relaxed), 1);
            let waker = Waker::from(last.clone());
            assert!(
                call.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        deadlines.wake_before(end);
        assert_eq!(last.0.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn idle_sweep_is_parked_until_the_first_long_budget() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        let ticket = calls.reserve(|_| unreachable!()).unwrap();
        let short = Instant::now() + Duration::from_millis(15);
        deadlines
            .run(&ticket, short, async { Ok(()) })
            .await
            .unwrap();
        assert!(LazyLock::get(&deadlines.alarms).is_none());
        let sweep = deadlines.sweep();
        tokio::pin!(sweep);
        for _ in 0..2 {
            let end = Instant::now() + LEAD + 2 * TICK;
            let result = tokio::select! {
                biased;
                () = &mut sweep => unreachable!(),
                result = deadlines.run::<()>(&ticket, end, pending()) => result,
                () = tokio::time::sleep(Duration::from_secs(3)) => panic!("missed deadline"),
            };
            assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);
            assert!(Instant::now() >= end);
        }
    }

    #[tokio::test]
    async fn ready_results_observe_expiry_even_before_the_alarm_is_polled() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        let ticket = calls.reserve(|_| unreachable!()).unwrap();
        let owner = Arc::new(());
        for delay in [Duration::ZERO, 2 * LEAD] {
            let end = Instant::now() + delay;
            let (tx, rx) = tokio::sync::oneshot::channel();
            let mut call = pin!(deadlines.run(&ticket, end, async { rx.await.unwrap() }));
            if !delay.is_zero() {
                assert!(futures_util::poll!(&mut call).is_pending());
                assert!(LazyLock::get(&deadlines.alarms).is_some());
            }
            tx.send(Ok(owner.clone())).unwrap();
            tokio::time::sleep_until(end).await;
            assert_eq!(call.await.unwrap_err().kind, ErrorKind::Timeout);
            assert_eq!(Arc::strong_count(&owner), 1);
        }
        let err = deadlines
            .run::<()>(&ticket, Instant::now(), async {
                Err(ErrorKind::ConnectionClosed.into())
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::ConnectionClosed);
    }

    #[tokio::test]
    async fn blocked_work_expires_at_the_original_deadline() {
        let deadlines = Deadlines::default();
        let calls = Calls::new(ID_ALIGN).unwrap();
        let ticket = calls.reserve(|_| unreachable!()).unwrap();
        for delay in [Duration::ZERO, LEAD + 2 * TICK] {
            let end = Instant::now() + delay;
            let result = tokio::select! {
                result = deadlines.run::<()>(&ticket, end, pending()) => result,
                () = deadlines.sweep() => unreachable!(),
                () = tokio::time::sleep(Duration::from_secs(3)) => panic!("missed deadline"),
            };
            assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);
            assert!(Instant::now() >= end);
            assert!(
                deadlines.alarms[slot(ticket.id())]
                    .lock()
                    .unwrap()
                    .is_none()
            );
        }
    }
}
