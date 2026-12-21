use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};
use tokio::sync::{Mutex, Notify, mpsc::Sender};

use super::{RdmaBandwidthLimiter, StripePhase};
use crate::Buffer;

const ERROR: u64 = 1 << 63;

// Read both advisory flags in one load on the path selection hot path.
// The probe task owns the high bit. The poller owns the low 63 bits.
const PROBE_MISSED: u64 = 1 << 63;
const STALLED: u64 = 1;

/// Result of trying to acquire one send credit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendPermit {
    /// Credit acquired. `window_tail` is true when this acquisition
    /// consumed the last free credit: the posted work request must then be
    /// signaled, otherwise (with selective signaling) no completion sweeps
    /// the exhausted window and the connection stalls until an unrelated
    /// signaled WR (e.g. the 5s keepalive ACK) happens to do so.
    Granted { window_tail: bool },
    /// Send window exhausted; the message must queue as a pending send.
    Full,
    /// Connection is in the error state.
    Error,
}

/// Per-connection send window accounted in *work requests* (credits).
///
/// One credit corresponds to exactly one data WR — an aggregate send
/// carrying many messages still consumes a single credit — and, on the
/// peer, to one receive-ring buffer. This matches the resource the flow
/// control actually protects (the peer's posted receive WRs; running out
/// means RNR NAKs), so packing messages into fewer WRs directly frees
/// window capacity.
///
/// Credits are returned by the poll thread as
/// `min(data_completed, data_confirmed)`: the WR completed locally (its
/// buffer was reclaimed) *and* the peer acknowledged the matching receive
/// completion.
#[derive(Debug)]
pub struct RdmaState {
    /// Publication or activation makes this member selectable. A coordinated
    /// drain is permanent even when it races the acceptor's first receive.
    pub(super) phase: AtomicU8,
    /// Set by the poll thread on the first successful SEND or receive
    /// completion. RTS programs only local state, so a connection that fails
    /// before this point usually ran on an unreachable NIC pair.
    pub(super) path_verified: AtomicBool,

    /// Maximum number of in-flight data work requests.
    limit: u64,
    /// Credits acquired so far; the most significant bit is the error flag.
    submitted: AtomicU64,
    /// Credits returned so far (published by the poll thread).
    finished: AtomicU64,
    /// Periodic probe suspicion and stall epoch. Odd epochs are stalls.
    health: AtomicU64,
    /// Only challenge a stalled epoch after the blocked work made progress.
    verifying: AtomicU64,
    confirmed: AtomicU64,
    changed: Arc<Notify>,
    pub(super) probe: Mutex<()>,
}

impl RdmaState {
    /// Creates a new send window allowing `limit` in-flight data WRs.
    pub fn new(limit: u32) -> Self {
        Self {
            phase: AtomicU8::new(StripePhase::Prepared as u8),
            path_verified: AtomicBool::new(false),
            limit: u64::from(limit.max(1)),
            submitted: AtomicU64::new(0),
            finished: AtomicU64::new(0),
            health: AtomicU64::new(0),
            verifying: AtomicU64::new(0),
            confirmed: AtomicU64::new(0),
            changed: Arc::default(),
            probe: Mutex::default(),
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.phase.load(Ordering::Acquire) == StripePhase::Active as u8
    }

    /// Lower is better. Prefer paths verified by traffic, demote a timed-out
    /// probe even before its close threshold, then compare local backpressure.
    /// This is advisory: ranking never reserves a queue entry or a credit.
    pub(super) fn route_rank(
        &self,
        pending: &Sender<Buffer>,
        limiter: &RdmaBandwidthLimiter,
    ) -> (u8, usize, u64, u64) {
        let health = if self.is_suspect() {
            2
        } else {
            u8::from(!self.path_verified.load(Ordering::Acquire))
        };
        let queued = pending.max_capacity() - pending.capacity();
        (
            health,
            queued,
            limiter.send_debt_us(),
            self.window_pressure(),
        )
    }

    /// Tries to acquire one send credit against the published window.
    pub fn try_acquire(&self) -> SendPermit {
        self.try_acquire_at(self.finished.load(Ordering::Acquire))
    }

    /// Tries to acquire one send credit against a caller-provided
    /// `finished` value.
    ///
    /// The poll thread flushes pending sends against its *not yet
    /// published* finished count: freshly freed credits are handed to the
    /// backlog before [`update_send_finished`](Self::update_send_finished)
    /// makes them visible to direct senders, so pending traffic cannot be
    /// starved by new sends racing for the same credits.
    pub fn try_acquire_at(&self, finished: u64) -> SendPermit {
        let bound = finished.saturating_add(self.limit);
        let mut bits = self.submitted.load(Ordering::Relaxed);
        loop {
            if bits & ERROR != 0 {
                return SendPermit::Error;
            }
            if bits >= bound {
                return SendPermit::Full;
            }
            match self.submitted.compare_exchange_weak(
                bits,
                bits + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return SendPermit::Granted {
                        window_tail: bits + 1 >= bound,
                    };
                }
                Err(current) => bits = current,
            }
        }
    }

    /// Publishes the count of returned credits.
    /// This should only be called by the poll thread.
    pub fn update_send_finished(&self, finished: u64) {
        if self.finished.load(Ordering::Acquire) != finished {
            self.finished.store(finished, Ordering::Release);
        }
    }

    /// Recheck under the SQ posting lock. Credit reservation order can
    /// differ from hardware order. Unpublished returns only cause an extra
    /// completion, never a missed one.
    pub(super) fn window_full(&self) -> bool {
        let submitted = self.submitted.load(Ordering::Relaxed) & !ERROR;
        submitted.saturating_sub(self.finished.load(Ordering::Relaxed)) >= self.limit
    }

    /// Approximate used fraction in units of 2^-32, comparable across
    /// different negotiated windows. Poll-thread flushing can spend credits
    /// before publishing them, so cap the observation at a full window.
    pub(super) fn window_pressure(&self) -> u64 {
        let submitted = self.submitted.load(Ordering::Relaxed) & !ERROR;
        let finished = self.finished.load(Ordering::Relaxed);
        let used = submitted.saturating_sub(finished).min(self.limit);
        (used << 32) / self.limit
    }

    pub(super) fn set_suspect(&self, suspect: bool) {
        if suspect {
            self.health.fetch_or(PROBE_MISSED, Ordering::Release);
        } else {
            self.health.fetch_and(!PROBE_MISSED, Ordering::Release);
        }
    }

    pub(super) fn is_suspect(&self) -> bool {
        self.health.load(Ordering::Acquire) & (PROBE_MISSED | STALLED) != 0
    }

    pub(super) fn is_stalled(&self) -> bool {
        self.health.load(Ordering::Acquire) & STALLED != 0
    }

    pub(super) fn stall_epoch(&self) -> u64 {
        self.health.load(Ordering::Acquire) & !PROBE_MISSED
    }

    pub(super) fn path_health(&self) -> (bool, bool, u64) {
        let health = self.health.load(Ordering::Acquire);
        let epoch = health & !PROBE_MISSED;
        let stalled = epoch & STALLED != 0;
        (
            stalled || health & PROBE_MISSED != 0,
            stalled,
            epoch.div_ceil(2),
        )
    }

    pub(super) fn stall_changed(&self) -> &Arc<Notify> {
        &self.changed
    }

    // Single writer: the poller. Late probe replies cannot clear a later stall.
    pub(super) fn set_stalled(&self, stalled: bool) -> bool {
        let step = if self.is_stalled() != stalled {
            1
        } else if stalled && self.verification_epoch().is_some() {
            // Progress stopped during verification. Cancel the old checks
            // without even momentarily advertising a healthy route.
            2
        } else {
            return false;
        };
        self.health.fetch_add(step, Ordering::Release);
        self.changed.notify_waiters();
        true
    }

    pub(super) fn begin_verification(&self) {
        let epoch = self.stall_epoch();
        debug_assert_eq!(epoch & STALLED, STALLED);
        self.verifying.store(epoch, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub(super) fn verification_epoch(&self) -> Option<u64> {
        let epoch = self.stall_epoch();
        (epoch & STALLED != 0 && self.verifying.load(Ordering::Acquire) == epoch).then_some(epoch)
    }

    pub(super) fn confirm_recovery(&self, epoch: u64) {
        self.confirmed.fetch_max(epoch, Ordering::Release);
    }

    pub(super) fn recovery_confirmed(&self) -> bool {
        self.verification_epoch()
            .is_some_and(|epoch| self.confirmed.load(Ordering::Acquire) == epoch)
    }

    /// Sets the error state.
    ///
    /// # Returns
    /// * `true` if this call was the first to set the error state
    /// * `false` if the error state was already set
    pub fn set_error(&self) -> bool {
        let bits = self.submitted.fetch_or(ERROR, Ordering::AcqRel);
        bits & ERROR == 0
    }

    /// Checks whether the connection is in a normal (non-error) state.
    pub fn is_ok(&self) -> bool {
        self.submitted.load(Ordering::Acquire) & ERROR == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_credit_window() {
        let state = RdmaState::new(16);

        for i in 0..16 {
            match state.try_acquire() {
                SendPermit::Granted { window_tail } => {
                    assert_eq!(window_tail, i == 15, "tail flag at credit {i}");
                }
                other => panic!("expected credit {i} granted, got {other:?}"),
            }
        }
        assert_eq!(state.try_acquire(), SendPermit::Full);

        // Returning one credit frees exactly one acquisition.
        state.update_send_finished(1);
        assert_eq!(
            state.try_acquire(),
            SendPermit::Granted { window_tail: true }
        );
        assert_eq!(state.try_acquire(), SendPermit::Full);
        assert!(state.is_ok());
    }

    #[test]
    fn last_reserved_credit_can_be_the_first_posted() {
        let state = RdmaState::new(4);
        let tails = [(); 4].map(|()| {
            let SendPermit::Granted { window_tail } = state.try_acquire() else {
                panic!("the window has four credits");
            };
            window_tail
        });
        assert_eq!(tails, [false, false, false, true]);
        // Let the fourth sender win the SQ lock. Its CQE alone returns
        // no credits without a peer ACK. The actual tail must still signal.
        for i in [3, 0, 1, 2] {
            assert!(tails[i] || state.window_full());
        }
        state.update_send_finished(1);
        assert!(!state.window_full());
    }

    #[test]
    fn test_acquire_at_unpublished_bound() {
        let state = RdmaState::new(4);
        for _ in 0..4 {
            assert!(matches!(state.try_acquire(), SendPermit::Granted { .. }));
        }
        assert_eq!(state.try_acquire(), SendPermit::Full);

        // The poll thread can spend credits against a newer finished value
        // before publishing it; direct senders still see the window full.
        assert!(matches!(
            state.try_acquire_at(2),
            SendPermit::Granted { .. }
        ));
        assert_eq!(state.try_acquire(), SendPermit::Full);
        state.update_send_finished(2);
        // 5 acquired, bound is 2 + 4 = 6: one credit left.
        assert_eq!(
            state.try_acquire(),
            SendPermit::Granted { window_tail: true }
        );
        assert_eq!(state.try_acquire(), SendPermit::Full);
    }

    #[test]
    fn pressure_normalizes_across_window_sizes_and_caps_unpublished_progress() {
        let small = RdmaState::new(2);
        let large = RdmaState::new(4);
        assert_eq!(small.window_pressure(), 0);
        assert!(matches!(small.try_acquire(), SendPermit::Granted { .. }));
        assert!(matches!(large.try_acquire(), SendPermit::Granted { .. }));
        assert!(small.window_pressure() > large.window_pressure());
        assert!(matches!(large.try_acquire(), SendPermit::Granted { .. }));
        assert_eq!(small.window_pressure(), large.window_pressure());
        assert!(matches!(small.try_acquire(), SendPermit::Granted { .. }));
        let full = small.window_pressure();
        assert!(matches!(
            small.try_acquire_at(1),
            SendPermit::Granted { .. }
        ));
        assert_eq!(small.window_pressure(), full);
        small.update_send_finished(3);
        assert_eq!(small.window_pressure(), 0);
    }

    #[test]
    fn late_probe_cannot_confirm_a_new_stall_or_clear_a_periodic_strike() {
        let state = RdmaState::new(2);
        assert!(state.set_stalled(true));
        let previous = state.stall_epoch();
        assert!(!state.set_stalled(true));
        assert_eq!(state.verification_epoch(), None);
        state.begin_verification();
        assert_eq!(state.verification_epoch(), Some(previous));
        // A new stall before restoration invalidates any ongoing challenge.
        assert!(state.set_stalled(true));
        assert_eq!(state.path_health(), (true, true, 2));
        assert_eq!(state.verification_epoch(), None);
        state.begin_verification();
        state.confirm_recovery(previous);
        assert!(!state.recovery_confirmed());
        state.confirm_recovery(state.stall_epoch());
        assert!(state.recovery_confirmed());
        assert!(state.is_suspect());
        state.set_suspect(true);
        state.set_stalled(false);
        assert!(state.is_suspect());
        assert!(!state.recovery_confirmed());
        assert!(state.is_ok());
    }

    #[test]
    fn test_error_state() {
        let state = RdmaState::new(2);
        assert!(state.is_ok());
        assert!(state.set_error());
        assert!(!state.set_error());
        assert!(!state.is_ok());
        assert_eq!(state.try_acquire(), SendPermit::Error);
        assert_eq!(state.try_acquire_at(100), SendPermit::Error);
    }
}
