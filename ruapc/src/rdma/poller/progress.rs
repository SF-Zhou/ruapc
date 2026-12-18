//! Soft routing evidence, independent of CQ ownership and hard deadlines.
//! Only QPs with accepted work need a timer. The CQ thread samples the
//! active set, so tracking a completion needs neither a clock nor a lock.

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
    read_bytes: AtomicU64,
    timeout: Duration,
    verify: bool,
    link_bps: Option<u64>,
}

impl Activity {
    pub(crate) fn new(config: &RdmaProbeConfig, link_bps: Option<u64>) -> Self {
        Self {
            timeout: Duration::from_millis(config.stall_timeout_ms.into()),
            verify: config.interval_ms != 0,
            link_bps,
            ..Self::default()
        }
    }

    pub(super) fn armed(&self) -> bool {
        self.expected.load(Ordering::Acquire) != 0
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

    pub(crate) fn read(&self, socket: &RdmaSocket, count: usize, bytes: u64) {
        if self.timeout.is_zero() {
            return;
        }
        // Include staged verification in the lifetime totals. Compare only
        // provider-accepted READs, never tentative ownership ledger entries.
        self.read_posts.fetch_add(count as u64, Ordering::Release);
        self.read_bytes.fetch_max(bytes, Ordering::Relaxed);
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

#[derive(Default)]
struct Clock {
    since: Option<Instant>,
    previous: u64,
}

impl Clock {
    fn elapsed(&mut self, now: Instant, pending: bool, progress: u64) -> Duration {
        if !pending || progress != self.previous {
            self.since = None;
        }
        self.previous = progress;
        if pending {
            now.saturating_duration_since(*self.since.get_or_insert(now))
        } else {
            Duration::ZERO
        }
    }
}

#[derive(Default)]
pub(super) struct Monitor {
    pub(super) listed: bool,
    // Completion can precede a post notification. Keep the high water
    // mark across idle periods, but never reuse it for a replacement QP.
    completed: u64,
    reads: u64,
    send: Clock,
    read: Clock,
    ack: Clock,
    max_read: u64,
    read_through: u64,
    avoiding: bool,
    recovering: Option<Instant>,
}

#[derive(Clone, Copy, Default)]
struct Sample {
    expected: u64,
    reading: bool,
    ack_blocked: bool,
    confirmed: u64,
    read_time: Duration,
}

#[derive(Debug, PartialEq)]
pub(super) enum Action {
    Idle,
    Watch,
    Avoid(Stall),
    Restore,
}

#[derive(Debug, PartialEq)]
pub(super) enum Stall {
    Send,
    Read,
    Ack,
}

impl Monitor {
    pub(super) fn sent(&mut self, sequence: u64) {
        self.completed = sequence + 2;
    }

    pub(super) fn read(&mut self) {
        self.reads += 1;
    }

    fn observe(
        &mut self,
        now: Instant,
        sample: Sample,
        timeout: Duration,
        verified: bool,
    ) -> Action {
        let sending = sample.expected > self.completed.max(1);
        let send = self.send.elapsed(now, sending, self.completed);
        let read = self.read.elapsed(now, sample.reading, self.reads);
        let ack = self.ack.elapsed(now, sample.ack_blocked, sample.confirmed);
        // SENDs behind a large READ share its SQ. ACK starvation is
        // measured only for DATA that already completed locally.
        let sq_timeout = timeout.saturating_add(sample.read_time);
        if send >= sq_timeout || read >= sq_timeout || ack >= timeout {
            self.recovering = None;
            if !self.avoiding {
                self.avoiding = true;
                return Action::Avoid(if read >= sq_timeout {
                    Stall::Read
                } else if send >= sq_timeout {
                    Stall::Send
                } else {
                    Stall::Ack
                });
            }
        } else if self.avoiding {
            // A single CQE isn't enough. Require a stable interval and,
            // when enabled, two successful challenges on this physical QP.
            let since = *self.recovering.get_or_insert(now);
            if verified && now.saturating_duration_since(since) >= timeout {
                self.avoiding = false;
                self.recovering = None;
                return Action::Restore;
            }
        } else if !sending && !sample.reading && !sample.ack_blocked {
            return Action::Idle;
        }
        Action::Watch
    }

    /// Sample after draining completions for this turn.
    pub(super) fn tick(&mut self, now: Instant, socket: &RdmaSocket, ack: (bool, u64)) -> Action {
        let activity = &socket.progress;
        let expected = activity.expected.load(Ordering::Acquire);
        let bytes = activity.read_bytes.swap(0, Ordering::Relaxed);
        let posted = activity.read_posts.load(Ordering::Acquire);
        let reading = posted > self.reads;
        // Drop an old burst's size allowance once its READs complete,
        // even on a QP with continuous smaller operations.
        if self.reads >= self.read_through || bytes >= self.max_read {
            self.max_read = bytes;
            self.read_through = posted;
        }
        // An accepted WR incurs no further admission wait. Use physical
        // serialization time, independent of the traffic shaping policy.
        let read_time = match activity.link_bps {
            Some(rate) if reading && rate != 0 && self.max_read != 0 => {
                Duration::from_micros(self.max_read.saturating_mul(8_000_000).div_ceil(rate))
            }
            _ => Duration::ZERO,
        };
        let sample = Sample {
            expected,
            reading,
            ack_blocked: ack.0,
            confirmed: ack.1,
            read_time,
        };
        let verified = !activity.verify || socket.state.recovery_confirmed();
        let action = self.observe(now, sample, activity.timeout, verified);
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
                    conn.probe_send(now);
                }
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
    fn independent_clocks_ignore_new_posts_and_unrelated_completions() {
        let now = Instant::now();
        for reason in [Stall::Send, Stall::Read, Stall::Ack] {
            let mut monitor = Monitor::default();
            let mut sample = Sample {
                expected: 12,
                reading: true,
                ack_blocked: true,
                ..Default::default()
            };
            assert_eq!(monitor.observe(now, sample, TIMEOUT, false), Action::Watch);
            sample.expected += 1;
            if reason != Stall::Send {
                monitor.sent(10);
            }
            if reason != Stall::Read {
                monitor.read();
            }
            if reason != Stall::Ack {
                sample.confirmed += 1;
            }
            assert_eq!(
                monitor.observe(now + TIMEOUT, sample, TIMEOUT, false),
                Action::Avoid(reason)
            );
            assert_eq!(
                monitor.observe(now + TIMEOUT * 2, sample, TIMEOUT, true),
                Action::Watch
            );
        }
    }

    #[test]
    fn no_idle_timer_for_a_completion_that_precedes_publication() {
        let mut monitor = Monitor::default();
        monitor.sent(42);
        let sample = Sample {
            expected: 44,
            ..Default::default()
        };
        assert_eq!(
            monitor.observe(Instant::now(), sample, TIMEOUT, false),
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
            read_time: 2 * TIMEOUT,
            ..Default::default()
        };
        assert_eq!(monitor.observe(now, sample, TIMEOUT, false), Action::Watch);
        assert_eq!(
            monitor.observe(now + 2 * TIMEOUT, sample, TIMEOUT, false),
            Action::Watch
        );
        assert_eq!(
            monitor.observe(now + 3 * TIMEOUT, sample, TIMEOUT, false),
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
        monitor.observe(now, sample, TIMEOUT, false);
        assert_eq!(
            monitor.observe(now + TIMEOUT, sample, TIMEOUT, false),
            Action::Avoid(Stall::Send)
        );
        monitor.sent(0);
        assert_eq!(
            monitor.observe(now + 2 * TIMEOUT, sample, TIMEOUT, true),
            Action::Watch
        );
        assert_eq!(
            monitor.observe(now + 3 * TIMEOUT, sample, TIMEOUT, false),
            Action::Watch
        );
        assert_eq!(
            monitor.observe(now + 4 * TIMEOUT, sample, TIMEOUT, true),
            Action::Restore
        );
        assert_eq!(
            monitor.observe(now + 5 * TIMEOUT, sample, TIMEOUT, false),
            Action::Idle
        );
    }
}
