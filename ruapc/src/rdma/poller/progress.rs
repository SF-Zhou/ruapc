//! Progress and liveness hints, independent of CQ ownership and hard deadlines.
//! The CQ thread samples QPs with outstanding work or ongoing recovery.
//! Tracking a completion needs neither a clock nor a lock.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use crate::rdma::{RdmaProbeConfig, RdmaSocket};

pub(super) const TICK: Duration = Duration::from_millis(1);

/// Zero disarms the watch, one arms it for READs, and higher values also
/// identify a DATA SEND that must produce a completion. SQ sequences have
/// 62 bits. Concurrent posters may publish them out of order.
#[derive(Default, Debug)]
pub(crate) struct Activity {
    expected: AtomicU64,
    read_posts: AtomicU64,
    // A hint for the bootstrap watcher only. Never progress or a strike.
    latest_request: AtomicU64,
    quiet_request: AtomicU64,
    timeout: Duration,
    verify: bool,
}

impl Activity {
    pub(crate) fn new(config: &RdmaProbeConfig) -> Self {
        Self {
            timeout: Duration::from_millis(config.stall_timeout_ms.into()),
            verify: config.interval_ms != 0,
            ..Self::default()
        }
    }

    pub(super) fn armed(&self) -> bool {
        self.expected.load(Ordering::Acquire) != 0
    }

    pub(crate) fn checks_membership(&self) -> bool {
        self.verify && !self.timeout.is_zero()
    }

    /// Concurrent posters can publish out of order. Sampling any one
    /// accepted request is enough to check for a lost generation.
    pub(crate) fn submitted_request(&self, id: u64) {
        if self.checks_membership() {
            // Zero means no hint. The local waiter never issues u64::MAX.
            self.latest_request.store(id + 1, Ordering::Relaxed);
        }
    }

    pub(crate) fn take_quiet_request(&self) -> Option<u64> {
        self.quiet_request.swap(0, Ordering::Relaxed).checked_sub(1)
    }

    /// Start a burst with a known completion. Other direct SENDs can
    /// continue using selective signaling.
    pub(crate) fn signal_first(&self) -> bool {
        !self.timeout.is_zero() && self.expected.load(Ordering::Relaxed) < 2
    }

    fn arm(&self, socket: &RdmaSocket, expected: u64) {
        if self.expected.fetch_max(expected, Ordering::AcqRel) == 0 {
            socket.wake_poller();
        }
    }

    pub(crate) fn sent(&self, socket: &RdmaSocket, sequence: u64) {
        if !self.timeout.is_zero() && socket.is_active() {
            self.arm(socket, sequence + 2);
        }
    }

    pub(crate) fn read(&self, socket: &RdmaSocket, count: usize) {
        if self.timeout.is_zero() {
            return;
        }
        // Include staged verification in the lifetime totals. Compare only
        // provider-accepted READs, never tentative ownership ledger entries.
        self.read_posts.fetch_add(count as u64, Ordering::Release);
        if socket.is_active() {
            self.arm(socket, 1);
        }
    }

    // A post racing retirement either wakes us after the swap or leaves
    // work for the repeat check. A completion may even precede arm().
    fn retire(&self, completed: u64, reads: u64) -> bool {
        let last = self.expected.swap(0, Ordering::AcqRel);
        if last > completed || self.read_posts.load(Ordering::Acquire) > reads {
            self.expected.fetch_max(last, Ordering::Release);
            return false;
        }
        true
    }
}

/// Track SQ completions and peer DATA acknowledgements on separate clocks.
#[derive(Default)]
enum Clock {
    #[default]
    Idle,
    Waiting {
        since: Instant,
        progress: u64,
    },
    Stalled(u64),
}

impl Clock {
    fn stalled(
        &mut self,
        now: Instant,
        pending: bool,
        progress: u64,
        timeout: Duration,
        allowance: impl FnOnce() -> Duration,
    ) -> bool {
        let since = match *self {
            // Only a CQE or DATA acknowledgement can clear its own stall.
            Self::Stalled(last) if last == progress => return true,
            _ if !pending => {
                *self = Self::Idle;
                return false;
            }
            Self::Waiting {
                since,
                progress: last,
            } if last == progress => since,
            _ => {
                *self = Self::Waiting {
                    since: now,
                    progress,
                };
                now
            }
        };
        let elapsed = now.saturating_duration_since(since);
        if elapsed < timeout || elapsed - timeout < allowance() {
            return false;
        }
        *self = Self::Stalled(progress);
        true
    }
}

#[derive(Default)]
enum StallState {
    #[default]
    Clear,
    Stalled,
    /// Neither clock is stalled. Require a stable interval and, when enabled,
    /// two successful challenges on this QP before restoring the route.
    Recovering(Instant),
}

#[derive(Default)]
pub(super) struct Monitor {
    pub(super) listed: bool,
    sampled_request: u64,
    // Completion can precede a post notification. Keep the high water
    // mark across idle periods, but never reuse it for a replacement QP.
    completed: u64,
    reads: u64,
    sq: Clock,
    ack: Clock,
    stall: StallState,
}

#[derive(Clone, Copy, Default)]
struct Sample {
    expected: u64,
    reading: bool,
    ack_blocked: bool,
    confirmed: u64,
}

#[derive(Debug, PartialEq)]
pub(super) enum Action {
    Idle,
    Watch,
    Avoid(Stall),
    Verify,
    Restore,
}

#[derive(Debug, PartialEq)]
pub(super) enum Stall {
    Send,
    Read,
    Ack,
}

impl Monitor {
    /// Two housekeeping passes saw the same tail. It may have no signaled
    /// WR left. Leave all waiter lookups and RPCs to the async watcher.
    pub(super) fn sample_request(&mut self, activity: &Activity) -> bool {
        let id = activity.latest_request.load(Ordering::Relaxed);
        let previous = std::mem::replace(&mut self.sampled_request, id);
        if id == 0
            || previous != id
            || activity
                .latest_request
                .compare_exchange(id, 0, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return false;
        }
        activity.quiet_request.store(id, Ordering::Relaxed);
        true
    }

    /// All successful CQEs from this RC send queue advance the same
    /// ordered frontier. An earlier READ can precede a signaled SEND by
    /// several link serialization times. RQ traffic never advances it.
    pub(super) fn completed(&mut self, sequence: u64, read: bool) {
        self.completed = sequence + 2;
        self.reads += u64::from(read);
    }

    fn observe(
        &mut self,
        now: Instant,
        sample: Sample,
        timeout: Duration,
        verified: bool,
        read_time: impl FnOnce() -> Duration,
    ) -> Action {
        let sending = sample.expected > self.completed.max(1);
        let sq = self.sq.stalled(
            now,
            sending || sample.reading,
            self.completed,
            timeout,
            || {
                if sample.reading {
                    read_time()
                } else {
                    Duration::ZERO
                }
            },
        );
        let ack = self
            .ack
            .stalled(now, sample.ack_blocked, sample.confirmed, timeout, || {
                Duration::ZERO
            });
        if sq || ack {
            if matches!(self.stall, StallState::Stalled) {
                return Action::Watch;
            }
            // A relapse invalidates verification even on the tick that
            // would otherwise restore the path.
            self.stall = StallState::Stalled;
            return Action::Avoid(if !sq {
                Stall::Ack
            } else if sample.reading {
                Stall::Read
            } else {
                Stall::Send
            });
        }
        match self.stall {
            StallState::Clear if !sending && !sample.reading && !sample.ack_blocked => Action::Idle,
            StallState::Stalled => {
                self.stall = StallState::Recovering(now);
                if verified {
                    Action::Watch
                } else {
                    Action::Verify
                }
            }
            StallState::Recovering(since)
                if verified && now.saturating_duration_since(since) >= timeout =>
            {
                self.stall = StallState::Clear;
                Action::Restore
            }
            _ => Action::Watch,
        }
    }

    /// Sample after draining completions for this turn.
    pub(super) fn tick(&mut self, now: Instant, socket: &RdmaSocket, ack: (bool, u64)) -> Action {
        let activity = &socket.progress;
        let expected = activity.expected.load(Ordering::Acquire);
        let reading = activity.read_posts.load(Ordering::Acquire) > self.reads;
        let sample = Sample {
            expected,
            reading,
            ack_blocked: ack.0,
            confirmed: ack.1,
        };
        let verified = !activity.verify || socket.state.recovery_confirmed();
        // Consult the current port speed and READ registry only on the slow path.
        // A smaller plan overlapping a large one retains its own allowance.
        let action = self.observe(now, sample, activity.timeout, verified, || {
            socket
                .bandwidth_limiter
                .link_time(socket.largest_in_flight_read())
        });
        if action == Action::Idle && !activity.retire(self.completed.max(1), self.reads) {
            return Action::Watch;
        }
        action
    }
}

impl super::PollLoop {
    pub(super) fn watch_if_armed(conn: &mut super::ConnState, watched: &mut Vec<(u32, u64)>) {
        if !conn.progress.listed && conn.socket.progress.armed() {
            conn.progress.listed = true;
            watched.push((conn.identity.qp_num(), conn.socket.conn_id));
        }
    }

    pub(super) fn check_progress(&mut self, now: Instant) {
        self.watched.retain(|&(qpn, id)| {
            let Some(conn) = self.conns.get_mut(&qpn) else {
                return false;
            };
            let socket = &conn.socket;
            if socket.conn_id != id {
                return false;
            }
            if !socket.state.is_ok() || !socket.is_active() {
                conn.progress.listed = false;
                return false;
            }
            let action = conn.progress.tick(now, socket, conn.flow.ack_progress());
            match action {
                Action::Idle => {
                    conn.progress.listed = false;
                    return false;
                }
                Action::Avoid(reason) => {
                    tracing::debug!(
                        conn_id = id,
                        local_qp = qpn,
                        ?reason,
                        "RDMA progress stalled, avoiding path"
                    );
                    socket.set_stalled(true);
                }
                Action::Verify => socket.state.begin_verification(),
                Action::Restore => {
                    tracing::debug!(conn_id = id, local_qp = qpn, "RDMA progress restored");
                    socket.set_stalled(false);
                }
                Action::Watch => {}
            }
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIMEOUT: Duration = Duration::from_millis(3);

    #[test]
    fn quiet_tail_is_sampled_once_without_arming_a_stall() {
        let mut monitor = Monitor::default();
        for config in [
            RdmaProbeConfig {
                interval_ms: 0,
                ..Default::default()
            },
            RdmaProbeConfig {
                stall_timeout_ms: 0,
                ..Default::default()
            },
            RdmaProbeConfig::default(),
        ] {
            let activity = Activity::new(&config);
            for id in 1..=2 {
                activity.submitted_request(id);
                assert!(!monitor.sample_request(&activity));
            }
            let enabled = config.interval_ms != 0 && config.stall_timeout_ms != 0;
            for id in [3, 0, u64::MAX - 1] {
                activity.submitted_request(id);
                assert!(!monitor.sample_request(&activity));
                assert_eq!(monitor.sample_request(&activity), enabled);
                assert_eq!(activity.take_quiet_request(), enabled.then_some(id));
                assert_eq!(activity.take_quiet_request(), None);
                assert!(!monitor.sample_request(&activity));
            }
            assert!(!activity.armed());
        }
    }

    #[test]
    fn idle_time_cancels_a_timer_but_cannot_clear_a_stall() {
        let now = Instant::now();
        let mut clock = Clock::default();
        assert!(!clock.stalled(now, true, 0, TIMEOUT, || unreachable!()));
        assert!(!clock.stalled(now + TIMEOUT, false, 0, TIMEOUT, || unreachable!()));
        let restart = now + 2 * TIMEOUT;
        assert!(!clock.stalled(restart, true, 0, TIMEOUT, || unreachable!()));
        assert!(clock.stalled(restart + TIMEOUT, true, 0, TIMEOUT, || Duration::ZERO));
        assert!(clock.stalled(restart + 2 * TIMEOUT, false, 0, TIMEOUT, || unreachable!()));
        assert!(!clock.stalled(restart + 3 * TIMEOUT, false, 1, TIMEOUT, || unreachable!()));
    }

    #[test]
    fn sq_and_peer_acks_require_independent_progress() {
        let now = Instant::now();
        for reason in [Stall::Send, Stall::Ack] {
            let mut monitor = Monitor::default();
            let mut sample = Sample {
                expected: 12,
                ack_blocked: true,
                ..Default::default()
            };
            monitor.observe(now, sample, TIMEOUT, false, || Duration::ZERO);
            sample.expected += 1;
            if reason == Stall::Ack {
                monitor.completed(2, true);
            } else {
                sample.confirmed += 1;
            }
            assert_eq!(
                monitor.observe(now + TIMEOUT, sample, TIMEOUT, false, || Duration::ZERO),
                Action::Avoid(reason)
            );
            assert_eq!(
                monitor.observe(now + TIMEOUT * 2, sample, TIMEOUT, true, || Duration::ZERO),
                Action::Watch
            );
        }
    }

    #[test]
    fn queued_send_tracks_each_preceding_read_completion() {
        let now = Instant::now();
        let mut m = Monitor::default();
        let sample = Sample {
            expected: 6,
            reading: true,
            ..Default::default()
        };
        let link_time = Duration::from_micros(2_685); // 64 MiB at 200 Gb/s.
        // Four 64 MiB READs, then a signaled DATA SEND.
        for ms in 0..=11 {
            if [3, 6, 9, 11].contains(&ms) {
                m.completed(m.reads, true);
            }
            assert_eq!(
                m.observe(
                    now + Duration::from_millis(ms),
                    sample,
                    TIMEOUT,
                    false,
                    || link_time
                ),
                Action::Watch
            );
        }
        m.completed(4, false);
        assert_eq!(
            m.observe(
                now + Duration::from_millis(12),
                Sample {
                    reading: false,
                    ..sample
                },
                TIMEOUT,
                false,
                || unreachable!()
            ),
            Action::Idle
        );
    }

    #[test]
    fn a_new_post_cannot_restore_a_stalled_queue() {
        let now = Instant::now();
        let mut m = Monitor::default();
        let mut sample = Sample {
            expected: 2,
            ..Default::default()
        };
        m.observe(now, sample, TIMEOUT, true, || unreachable!());
        assert_eq!(
            m.observe(now + TIMEOUT, sample, TIMEOUT, true, || unreachable!()),
            Action::Avoid(Stall::Send)
        );
        sample.reading = true;
        for n in 2..=5 {
            assert_eq!(
                m.observe(now + TIMEOUT * n, sample, TIMEOUT, true, || TIMEOUT * 10),
                Action::Watch
            );
        }
        m.completed(0, false);
        assert_eq!(
            m.observe(now + TIMEOUT * 6, sample, TIMEOUT, true, || TIMEOUT * 10),
            Action::Watch
        );
        assert_eq!(
            m.observe(now + TIMEOUT * 7, sample, TIMEOUT, true, || TIMEOUT * 10),
            Action::Restore
        );
    }

    #[test]
    fn no_idle_timer_for_a_completion_that_precedes_publication() {
        let mut monitor = Monitor::default();
        monitor.completed(42, false);
        let sample = Sample {
            expected: 44,
            ..Default::default()
        };
        assert_eq!(
            monitor.observe(Instant::now(), sample, TIMEOUT, false, || Duration::ZERO),
            Action::Idle
        );
        let activity = Activity::default();
        assert!(!activity.signal_first());
        activity.expected.store(45, Ordering::Release);
        assert!(!activity.retire(44, 0));
        assert!(activity.armed());
        activity.read_posts.store(2, Ordering::Release);
        assert!(!activity.retire(45, 1));
        assert!(activity.retire(45, 2));
        assert!(!activity.armed());
    }

    #[test]
    fn long_read_protects_both_directions_of_sq_progress() {
        let mut monitor = Monitor::default();
        let now = Instant::now();
        let sample = Sample {
            expected: 2,
            reading: true,
            ..Default::default()
        };
        assert_eq!(
            monitor.observe(now, sample, TIMEOUT, false, || 2 * TIMEOUT),
            Action::Watch
        );
        assert_eq!(
            monitor.observe(now + 2 * TIMEOUT, sample, TIMEOUT, false, || 2 * TIMEOUT),
            Action::Watch
        );
        assert_eq!(
            monitor.observe(now + 3 * TIMEOUT, sample, TIMEOUT, false, || 2 * TIMEOUT),
            Action::Avoid(Stall::Read)
        );
    }

    #[test]
    fn recovery_requires_stability_and_confirmation_of_the_current_epoch() {
        let mut monitor = Monitor::default();
        let now = Instant::now();
        let sample = Sample {
            expected: 2,
            ..Default::default()
        };
        monitor.observe(now, sample, TIMEOUT, false, || Duration::ZERO);
        assert_eq!(
            monitor.observe(now + TIMEOUT, sample, TIMEOUT, false, || Duration::ZERO),
            Action::Avoid(Stall::Send)
        );
        monitor.completed(0, false);
        assert_eq!(
            monitor.observe(now + 2 * TIMEOUT, sample, TIMEOUT, false, || Duration::ZERO),
            Action::Verify
        );
        assert_eq!(
            monitor.observe(now + 3 * TIMEOUT, sample, TIMEOUT, false, || Duration::ZERO),
            Action::Watch
        );
        assert_eq!(
            monitor.observe(now + 4 * TIMEOUT, sample, TIMEOUT, true, || Duration::ZERO),
            Action::Restore
        );
        assert_eq!(
            monitor.observe(now + 5 * TIMEOUT, sample, TIMEOUT, false, || Duration::ZERO),
            Action::Idle
        );
    }

    #[test]
    fn a_relapse_on_the_restore_tick_requires_fresh_verification() {
        let mut monitor = Monitor::default();
        let now = Instant::now();
        let mut observe = |elapsed, sample, verified| {
            monitor.observe(now + elapsed, sample, TIMEOUT, verified, || unreachable!())
        };
        let mut sample = Sample {
            ack_blocked: true,
            ..Default::default()
        };
        assert_eq!(observe(Duration::ZERO, sample, false), Action::Watch);
        assert_eq!(observe(TIMEOUT, sample, false), Action::Avoid(Stall::Ack));

        // One ACK made progress, but a full window is waiting again.
        sample.confirmed += 1;
        assert_eq!(observe(2 * TIMEOUT, sample, false), Action::Verify);
        assert_eq!(
            observe(3 * TIMEOUT, sample, true),
            Action::Avoid(Stall::Ack)
        );
        assert_eq!(observe(4 * TIMEOUT, sample, true), Action::Watch);

        sample.confirmed += 1;
        sample.ack_blocked = false;
        assert_eq!(observe(5 * TIMEOUT, sample, false), Action::Verify);
        assert_eq!(
            observe(5 * TIMEOUT + TIMEOUT / 2, sample, true),
            Action::Watch
        );
        assert_eq!(observe(6 * TIMEOUT, sample, true), Action::Restore);
    }
}
