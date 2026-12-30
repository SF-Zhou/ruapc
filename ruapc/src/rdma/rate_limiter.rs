//! Per-port RDMA bandwidth shaping with lock-free GCRA reservations.

use std::{
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use tokio::sync::Semaphore;

use crate::{Error, ErrorKind, Result};

const NANOS_PER_SEC: u64 = 1_000_000_000;
// Link speed is reported in bits/s, so a byte rate can never reach this
// sentinel. Zero means the operator explicitly disabled shaping.
const RATE_UNAVAILABLE: u64 = u64::MAX;

/// Absorb small bursts without a timer or repeated yields on each admission.
/// The theoretical arrival time still accounts for every reserved byte.
pub(crate) const MIN_BURST: Duration = Duration::from_millis(1);

/// A continuously refilling token bucket represented by one atomic
/// theoretical-arrival timestamp (TAT).
#[derive(Debug)]
pub(crate) struct GcraRateLimiter {
    start: Instant,
    tat_nanos: AtomicU64,
    active_waiter: tokio::sync::Mutex<()>,
}

/// All ports and QPs of a NIC share these independent source limits.
/// An absent peer-read limit uses up-front bandwidth admission without an RPC.
#[derive(Clone, Debug)]
pub(crate) struct SourceSlots {
    pub(crate) remote_writes: Arc<Semaphore>,
    pub(crate) peer_reads: Option<Arc<Semaphore>>,
}

impl SourceSlots {
    pub(super) fn new(remote_writes: u32, peer_reads: u32) -> Self {
        Self {
            remote_writes: Arc::new(Semaphore::new(remote_writes as usize)),
            peer_reads: (peer_reads != 0).then(|| Arc::new(Semaphore::new(peer_reads as usize))),
        }
    }
}

/// Per-port bandwidth policy and independent SEND/RECV budgets.
#[derive(Debug)]
pub(crate) struct RdmaBandwidthLimiter {
    pub(crate) source_slots: SourceSlots,
    #[cfg(feature = "metrics")]
    pub(super) metrics: super::read_metrics::ReadMetrics,
    device: String,
    port_num: u8,
    bytes_per_sec: AtomicU64,
    burst: Duration,
    max_wait: Duration,
    send: GcraRateLimiter,
    recv: GcraRateLimiter,
    // Raw port speed, independent of the shaping ratio (even when disabled).
    // Zero means unavailable. Used for routing and the READ stall check.
    link_bps: AtomicU64,
}

#[derive(Clone, Debug)]
struct PortReservation {
    port: Arc<RdmaBandwidthLimiter>,
    bytes: u64,
    ready: Instant,
}

/// Per-port bandwidth grants for one transfer in one direction. Admission
/// spends bandwidth synchronously, so even an interrupted wait retains its
/// ready time. Only moving to a second port requires heap storage.
#[derive(Clone, Debug, Default)]
pub(crate) struct PortReservations<const SEND: bool> {
    first: Option<PortReservation>,
    others: thin_vec::ThinVec<PortReservation>,
}

pub(crate) type SendReservations = PortReservations<true>;
pub(crate) type RecvReservations = PortReservations<false>;

impl SendReservations {
    /// Skip a fallback port that would reject this write. A retry only
    /// spends bandwidth for bytes the port has not already admitted.
    pub(super) fn can_reserve_source(
        &self,
        port: &Arc<RdmaBandwidthLimiter>,
        bytes: u64,
        deadline: Instant,
    ) -> bool {
        let grant = self
            .first
            .iter()
            .chain(&self.others)
            .find(|g| Arc::ptr_eq(&g.port, port));
        let unpaid = match grant {
            Some(g) if g.ready >= deadline => return false,
            Some(g) => bytes.saturating_sub(g.bytes),
            None => bytes,
        };
        port.can_send_within(unpaid, deadline.saturating_duration_since(Instant::now()))
    }

    /// Both key refresh and per-batch admission use the reader's choice of
    /// limiting deadline for an early refusal, before wire timeout rounding.
    pub(crate) fn reserve_source(
        &mut self,
        port: &Arc<RdmaBandwidthLimiter>,
        bytes: u64,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<Instant> {
        self.reserve(port, bytes, Some(deadline)).map_err(|error| {
            if read_timeout_limited && error.kind == ErrorKind::Timeout && Instant::now() < deadline
            {
                Error::new(ErrorKind::RdmaReadTimeout, error.msg)
            } else {
                error
            }
        })
    }
}

impl<const SEND: bool> PortReservations<SEND> {
    pub(crate) fn reserve(
        &mut self,
        port: &Arc<RdmaBandwidthLimiter>,
        bytes: u64,
        deadline: Option<Instant>,
    ) -> Result<Instant> {
        let now = Instant::now();
        if deadline.is_some_and(|d| d <= now) {
            return Err(ErrorKind::Timeout.into());
        }
        let first = self.first.get_or_insert_with(|| PortReservation {
            port: port.clone(),
            bytes: 0,
            ready: now,
        });
        let grant = if Arc::ptr_eq(&first.port, port) {
            first
        } else if let Some(i) = self
            .others
            .iter()
            .position(|grant| Arc::ptr_eq(&grant.port, port))
        {
            &mut self.others[i]
        } else {
            self.others.push(PortReservation {
                port: port.clone(),
                bytes: 0,
                ready: now,
            });
            self.others.last_mut().unwrap()
        };
        if bytes > grant.bytes {
            // A user serializer may produce a larger payload on the retry.
            let (limiter, direction) = if SEND {
                (&port.send, "SEND")
            } else {
                (&port.recv, "RECV")
            };
            let delay = port.reserve_delay(limiter, direction, bytes - grant.bytes, deadline);
            #[cfg(feature = "metrics")]
            if let Err(error) = &delay
                && error.kind == ErrorKind::RdmaRateLimited
            {
                port.metrics.rate_limited.increment(1);
            }
            let delay = delay?;
            grant.ready = grant.ready.max(Instant::now() + delay);
            grant.bytes = bytes;
        }
        if deadline.is_some_and(|d| d <= grant.ready) {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(grant.ready)
    }
}

impl Default for GcraRateLimiter {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            tat_nanos: AtomicU64::new(0),
            active_waiter: tokio::sync::Mutex::new(()),
        }
    }
}

impl GcraRateLimiter {
    /// Use one lazy clock sample across both directions and every QP in
    /// this scan. Sampling separately would favor the last QP on a port.
    fn debt_ns(&self, now: &mut Option<Instant>) -> u64 {
        let tat = self.tat_nanos.load(Ordering::Relaxed);
        if tat == 0 {
            return 0;
        }
        let now = *now.get_or_insert_with(Instant::now);
        tat.saturating_sub(duration_nanos(now.saturating_duration_since(self.start)))
    }

    /// A Tokio timer can turn a few microseconds of debt into a full tick.
    /// Allow one short waiter per port and direction to yield until due.
    /// Keep each waiter's timer as a fallback even if the active request
    /// stops being polled. Acquiring the lock never grants bandwidth.
    async fn wait_until(&self, ready: Instant) {
        let remaining = ready.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return;
        }
        tokio::select! {
            biased;
            _guard = self.active_waiter.lock(), if remaining < Duration::from_millis(1) => {
                while Instant::now() < ready {
                    tokio::task::yield_now().await;
                }
            }
            () = tokio::time::sleep_until(ready.into()) => {}
        }
    }

    /// Atomically reserves `bytes` and returns the required delay. If that
    /// delay exceeds `max_wait`, no reservation is made.
    ///
    /// `rate` is measured in bytes per second. The burst tolerance is always
    /// at least this request's cost so one large request can make progress
    /// when the limiter is otherwise idle. A successful reservation is not
    /// rolled back if its caller is later cancelled.
    pub(crate) fn reserve_within(
        &self,
        bytes: u64,
        rate: u64,
        burst: Duration,
        max_wait: Duration,
    ) -> Option<Duration> {
        if bytes == 0 || rate == 0 {
            return Some(Duration::ZERO);
        }
        self.reserve_within_at(
            bytes,
            rate,
            duration_nanos(burst),
            duration_nanos(max_wait),
            duration_nanos(self.start.elapsed()),
        )
        .map(Duration::from_nanos)
    }

    fn reserve_within_at(
        &self,
        bytes: u64,
        rate: u64,
        burst_nanos: u64,
        max_wait_nanos: u64,
        now: u64,
    ) -> Option<u64> {
        let cost = cost_nanos(bytes, rate)?;
        let burst = burst_nanos.max(cost);

        loop {
            let tat = self.tat_nanos.load(Ordering::Relaxed);
            let new_tat = tat.max(now).checked_add(cost)?;
            if new_tat > now.saturating_add(burst).saturating_add(max_wait_nanos) {
                return None;
            }
            if self
                .tat_nanos
                .compare_exchange_weak(tat, new_tat, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return Some(new_tat.saturating_sub(burst).saturating_sub(now));
            }
            std::hint::spin_loop();
        }
    }
}

impl RdmaBandwidthLimiter {
    #[cfg(test)]
    pub(crate) fn new(
        device: String,
        port_num: u8,
        bytes_per_sec: u64,
        burst: Duration,
        max_wait: Duration,
    ) -> Self {
        Self::for_device(
            device,
            port_num,
            bytes_per_sec,
            burst,
            max_wait,
            SourceSlots::new(1, 1),
        )
    }

    pub(crate) fn for_device(
        device: String,
        port_num: u8,
        bytes_per_sec: u64,
        burst: Duration,
        max_wait: Duration,
        source_slots: SourceSlots,
    ) -> Self {
        Self {
            source_slots,
            #[cfg(feature = "metrics")]
            metrics: super::read_metrics::ReadMetrics::new(&device),
            device,
            port_num,
            bytes_per_sec: AtomicU64::new(bytes_per_sec),
            burst: burst.max(MIN_BURST),
            max_wait,
            send: GcraRateLimiter::default(),
            recv: GcraRateLimiter::default(),
            link_bps: AtomicU64::new(0),
        }
    }

    pub(super) fn set_link_bps(&self, bps: Option<u64>) {
        self.link_bps.store(bps.unwrap_or(0), Ordering::Release);
    }

    /// Serialization time of one WR at the latest physical link speed.
    pub(super) fn link_time(&self, bytes: u64) -> Duration {
        match self.link_bps.load(Ordering::Acquire) {
            0 => Duration::ZERO,
            bps => Duration::from_micros(bytes.saturating_mul(8_000_000).div_ceil(bps)),
        }
    }

    /// Keep outstanding reservations intact across link speed changes.
    pub(super) fn update_rate(&self, rate: Option<u64>) {
        self.bytes_per_sec
            .store(rate.unwrap_or(RATE_UNAVAILABLE), Ordering::Release);
    }

    pub(super) fn rate(&self) -> Option<u64> {
        let rate = self.bytes_per_sec.load(Ordering::Acquire);
        (rate != RATE_UNAVAILABLE).then_some(rate)
    }

    #[cfg(test)]
    pub(super) fn send_debt_us(&self) -> u64 {
        self.send.debt_ns(&mut None) / 1_000
    }

    /// The QP's active transfers and the port's reservations can describe
    /// the same work. Compare their larger serialization time, using the
    /// QP's own estimate to break ties on a shared port.
    pub(super) fn route_cost(
        &self,
        bytes: u64,
        remote_rate: u64,
        now: &mut Option<Instant>,
        read_charge: u64,
    ) -> (u64, u64) {
        let rate = self.bytes_per_sec.load(Ordering::Relaxed);
        if rate == RATE_UNAVAILABLE {
            return (u64::MAX, bytes);
        }
        let (qp_ns, extra_ns) = if bytes == 0 && read_charge == 0 {
            (0, 0)
        } else {
            let local = if rate == 0 {
                self.link_bps.load(Ordering::Relaxed) / 8
            } else {
                rate
            };
            // Zero denotes an unknown speed. With neither speed available,
            // compare occupied bytes among the unmeasured paths.
            let effective = match (local, remote_rate) {
                (0, 0) => return (u64::MAX - 1, bytes),
                (a, 0) | (0, a) => a,
                (a, b) => a.min(b),
            };
            // Ordinary byte budgets fit in u32. Use the wide path only for
            // unusually large concurrent READ plans.
            let estimate = |bytes: u64| match bytes.checked_mul(NANOS_PER_SEC) {
                Some(ns) => ns.div_ceil(effective),
                None => cost_nanos(bytes, effective).unwrap_or(u64::MAX),
            };
            // Compare the expected arrival time of the average byte of
            // the next attachment. This includes half its serialization
            // time on top of the current backlog. Admission still charges
            // the full transfer on the selected port.
            (estimate(bytes), estimate(read_charge).div_ceil(2))
        };
        let port_ns = self.send.debt_ns(now).max(self.recv.debt_ns(now));
        (port_ns.max(qp_ns).saturating_add(extra_ns), qp_ns)
    }

    /// Advisory only. Recovery probes and write routing can skip ports
    /// with excessive SEND debt. The actual reservation still owns admission.
    pub(super) fn can_send_within(&self, bytes: u64, budget: Duration) -> bool {
        if bytes == 0 {
            return true;
        }
        let Some(rate) = self.rate() else {
            return false;
        };
        if rate == 0 {
            return true;
        }
        let Some(cost) = cost_nanos(bytes, rate) else {
            return false;
        };
        // As in reserve_within_at, the burst covers at least this transfer.
        let slack = duration_nanos(self.burst).saturating_sub(cost);
        let latest = duration_nanos(self.send.start.elapsed())
            .saturating_add(slack)
            .saturating_add(duration_nanos(self.max_wait.min(budget)));
        self.send.tat_nanos.load(Ordering::Relaxed) <= latest
    }

    /// Only reservations beyond the configured burst count as congestion.
    #[cfg(target_os = "linux")]
    pub(super) fn backlogged(&self, inbound: bool) -> bool {
        let limiter = if inbound { &self.recv } else { &self.send };
        let tat = limiter.tat_nanos.load(Ordering::Relaxed);
        tat != 0
            && tat.saturating_sub(duration_nanos(limiter.start.elapsed()))
                > duration_nanos(self.burst)
    }

    pub(crate) async fn wait_send_until(&self, ready: Instant) {
        // A key refresh can cross a mailbox after the reservation is due.
        #[cfg(feature = "metrics")]
        let _timer = super::read_metrics::Wait::if_pending(&self.metrics.send_bandwidth, ready);
        self.send.wait_until(ready).await;
    }

    pub(super) async fn wait_recv_until(&self, ready: Instant) {
        self.recv.wait_until(ready).await;
    }

    #[cfg(test)]
    pub(crate) async fn reserve_send(
        &self,
        bytes: u64,
        request_deadline: Option<Instant>,
    ) -> Result<()> {
        self.reserve(&self.send, "SEND", bytes, request_deadline)
            .await
    }

    /// Charge the port now and return the delay before the reservation is usable.
    #[cfg(test)]
    pub(crate) fn reserve_send_delay(&self, bytes: u64, deadline: Instant) -> Result<Duration> {
        self.reserve_delay(&self.send, "SEND", bytes, Some(deadline))
    }

    #[cfg(test)]
    pub(crate) async fn reserve_recv(
        &self,
        bytes: u64,
        request_deadline: Option<Instant>,
    ) -> Result<()> {
        self.reserve(&self.recv, "RECV", bytes, request_deadline)
            .await
    }

    #[cfg(test)]
    async fn reserve(
        &self,
        limiter: &GcraRateLimiter,
        direction: &'static str,
        bytes: u64,
        request_deadline: Option<Instant>,
    ) -> Result<()> {
        let wait = self.reserve_delay(limiter, direction, bytes, request_deadline)?;
        if !wait.is_zero() {
            limiter.wait_until(Instant::now() + wait).await;
        }
        if request_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(Error::new(
                ErrorKind::Timeout,
                format!("request deadline expired while waiting for RDMA {direction} bandwidth"),
            ));
        }
        Ok(())
    }

    fn reserve_delay(
        &self,
        limiter: &GcraRateLimiter,
        direction: &'static str,
        bytes: u64,
        request_deadline: Option<Instant>,
    ) -> Result<Duration> {
        let request_remaining =
            request_deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        if request_remaining == Some(Duration::ZERO) {
            return Err(Error::new(
                ErrorKind::Timeout,
                format!("request deadline expired before RDMA {direction} bandwidth admission"),
            ));
        }
        let wait_limit = request_remaining
            .map(|remaining| remaining.min(self.max_wait))
            .unwrap_or(self.max_wait);
        if bytes == 0 {
            return Ok(Duration::ZERO);
        }
        let Some(rate) = self.rate() else {
            return Err(Error::new(
                ErrorKind::RdmaRateLimited,
                format!(
                    "RDMA {direction} bandwidth unavailable on {} port {}",
                    self.device, self.port_num
                ),
            ));
        };
        let Some(wait) = limiter.reserve_within(bytes, rate, self.burst, wait_limit) else {
            let deadline_limited =
                request_remaining.is_some_and(|remaining| remaining <= self.max_wait);
            return Err(Error::new(
                if deadline_limited {
                    ErrorKind::Timeout
                } else {
                    ErrorKind::RdmaRateLimited
                },
                format!(
                    "RDMA {direction} transfer of {bytes} bytes on {} port {} exceeds the bandwidth wait limit",
                    self.device, self.port_num
                ),
            ));
        };
        Ok(wait)
    }
}

fn duration_nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

fn cost_nanos(bytes: u64, rate: u64) -> Option<u64> {
    // Rounding down admits arbitrarily many short READs at modern link rates.
    let nanos = (u128::from(bytes) * u128::from(NANOS_PER_SEC)).div_ceil(u128::from(rate));
    u64::try_from(nanos).ok()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn bandwidth_waits_for_the_grant_even_when_the_active_waiter_stalls() {
        let limiter = GcraRateLimiter::default();
        for delay in [
            Duration::ZERO,
            Duration::from_micros(100),
            Duration::from_millis(3),
        ] {
            let ready = Instant::now() + delay;
            limiter.wait_until(ready).await;
            assert!(Instant::now() >= ready);
        }

        // An unpolled future may hold the slot indefinitely. A different
        // reservation must still make progress on its own timer.
        let _held = limiter.active_waiter.lock().await;
        let ready = Instant::now() + Duration::from_micros(400);
        tokio::time::timeout(Duration::from_secs(1), limiter.wait_until(ready))
            .await
            .expect("a stalled waiter blocked another request");
        assert!(Instant::now() >= ready);
    }

    #[test]
    fn write_routing_reuses_paid_bytes_without_charging_the_port() {
        let port = Arc::new(RdmaBandwidthLimiter::new(
            "nic".into(),
            1,
            1,
            Duration::ZERO,
            Duration::ZERO,
        ));
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut paid = SendReservations::default();
        assert!(paid.can_reserve_source(&port, 1024, deadline));
        paid.reserve(&port, 1024, Some(deadline)).unwrap();
        assert!(paid.can_reserve_source(&port, 1024, deadline));
        assert!(!paid.can_reserve_source(&port, 1025, deadline));
        assert!(!SendReservations::default().can_reserve_source(&port, 1024, deadline));
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn rate_limit_rejections_count_once_on_each_side() {
        use crate::test_utils::{DebugValue, TestRecorder};

        let recorder = TestRecorder::new();
        let port = metrics::with_local_recorder(&recorder, || {
            Arc::new(RdmaBandwidthLimiter::new(
                "nic".into(),
                1,
                1,
                Duration::ZERO,
                Duration::ZERO,
            ))
        });
        port.update_rate(None);
        let send = SendReservations::default().reserve(&port, 1, None);
        let recv = RecvReservations::default().reserve(&port, 1, None);
        for result in [send, recv] {
            assert_eq!(result.unwrap_err().kind, ErrorKind::RdmaRateLimited);
        }
        assert!(recorder.snapshot().iter().any(|(key, _, _, value)| {
            key.name() == "ruapc.rdma.read.rate_limited.total"
                && matches!(value, DebugValue::Counter(2))
        }));
    }

    #[test]
    fn a_reserialized_larger_payload_charges_only_the_additional_bytes() {
        let port = Arc::new(RdmaBandwidthLimiter::new(
            "nic".into(),
            1,
            100,
            Duration::from_secs(10),
            Duration::ZERO,
        ));
        let mut grants = SendReservations::default();
        grants.reserve(&port, 600, None).unwrap();
        let first = port.send.tat_nanos.load(Ordering::Relaxed);
        grants.reserve(&port, 550, None).unwrap();
        assert_eq!(port.send.tat_nanos.load(Ordering::Relaxed), first);
        grants.reserve(&port, 800, None).unwrap();
        assert_eq!(
            port.send.tat_nanos.load(Ordering::Relaxed) - first,
            2_000_000_000
        );
        assert_eq!(
            grants.reserve(&port, 1200, None).unwrap_err().kind,
            ErrorKind::RdmaRateLimited
        );
    }

    #[test]
    fn route_cost_uses_the_slower_port_and_tracks_local_rate_changes() {
        let port = RdmaBandwidthLimiter::new("nic".into(), 1, 0, Duration::ZERO, Duration::ZERO);
        let mut now = None;
        let mut cost = |remote| port.route_cost(1_000_000, remote, &mut now, 0);
        let slow = 25_000_000_000 / 8;
        assert_eq!(cost(slow), (320_000, 320_000));
        port.set_link_bps(Some(200_000_000_000));
        assert_eq!(cost(0), (40_000, 40_000));
        assert_eq!(cost(slow), (320_000, 320_000));
        port.update_rate(Some(10_000_000_000));
        assert_eq!(cost(0), (100_000, 100_000));
        assert_eq!(cost(1_000_000_000), (1_000_000, 1_000_000));
        port.update_rate(None);
        assert_eq!(cost(slow).0, u64::MAX);
        assert!(now.is_none());
    }

    #[test]
    fn route_cost_samples_both_directions_once_without_double_counting() {
        let port =
            RdmaBandwidthLimiter::new("nic".into(), 1, 1_000, Duration::ZERO, Duration::ZERO);
        let mut now = None;
        assert_eq!(port.route_cost(0, 0, &mut now, 0), (0, 0));
        assert!(now.is_none());
        for (limiter, bytes) in [(&port.send, 2_000), (&port.recv, 3_000)] {
            limiter.reserve_within_at(bytes, 1_000, 0, 0, 0).unwrap();
        }
        let first = port.route_cost(1_000, 0, &mut now, 0);
        assert!(now.is_some());
        assert_eq!(first, port.route_cost(1_000, 0, &mut now, 0));
        let mut start = Some(port.send.start.min(port.recv.start));
        assert_eq!(
            port.route_cost(1_000, 0, &mut start, 0),
            (3_000_000_000, 1_000_000_000)
        );
        assert_eq!(
            port.route_cost(4_000, 0, &mut start, 0),
            (4_000_000_000, 4_000_000_000)
        );
        assert_eq!(port.send.tat_nanos.load(Ordering::Relaxed), 2_000_000_000);
        assert_eq!(port.recv.tat_nanos.load(Ordering::Relaxed), 3_000_000_000);
    }

    #[test]
    fn routing_samples_send_reservations_without_consuming_capacity() {
        let limiter =
            RdmaBandwidthLimiter::new("nic".into(), 1, 1_000, Duration::ZERO, Duration::ZERO);
        assert_eq!(limiter.send_debt_us(), 0);
        assert_eq!(
            limiter
                .send
                .reserve_within(60_000, 1_000, Duration::ZERO, Duration::ZERO),
            Some(Duration::ZERO)
        );
        let tat = limiter.send.tat_nanos.load(Ordering::Relaxed);
        assert!(limiter.send_debt_us() > 0);
        #[cfg(target_os = "linux")]
        {
            assert!(limiter.backlogged(false));
            assert!(!limiter.backlogged(true));
            assert_eq!(limiter.recv.tat_nanos.load(Ordering::Relaxed), 0);
        }
        assert_eq!(limiter.send.tat_nanos.load(Ordering::Relaxed), tat);
    }

    #[test]
    fn recovery_estimate_respects_burst_and_both_wait_limits_without_spending() {
        let port = RdmaBandwidthLimiter::new(
            "nic".into(),
            1,
            1,
            Duration::from_secs(10),
            Duration::from_secs(3),
        );
        assert!(port.can_send_within(8, Duration::ZERO));
        assert_eq!(port.send.tat_nanos.load(Ordering::Relaxed), 0);
        port.send
            .reserve_within(8, 1, port.burst, Duration::ZERO)
            .unwrap();
        let tat = port.send.tat_nanos.load(Ordering::Relaxed);
        assert!(port.can_send_within(2, Duration::ZERO));
        assert!(!port.can_send_within(4, Duration::from_millis(50)));
        assert!(port.can_send_within(4, Duration::from_secs(3)));
        assert!(!port.can_send_within(8, Duration::from_secs(10)));
        assert_eq!(port.send.tat_nanos.load(Ordering::Relaxed), tat);
    }

    #[test]
    fn idle_request_is_immediately_admitted() {
        let limiter = GcraRateLimiter::default();
        assert_eq!(limiter.reserve_within_at(100, 100, 0, 0, 1_000), Some(0));
    }

    #[test]
    fn bounded_wait_rejection_does_not_charge() {
        let limiter = GcraRateLimiter::default();
        assert_eq!(limiter.reserve_within_at(100, 100, 0, 0, 1_000), Some(0));
        assert_eq!(
            limiter.reserve_within_at(100, 100, 0, 999_999_999, 1_000),
            None
        );
        assert_eq!(
            limiter.reserve_within_at(100, 100, 0, 1_000_000_000, 1_000),
            Some(1_000_000_000)
        );
    }

    #[test]
    fn burst_allows_multiple_requests_immediately() {
        let limiter = GcraRateLimiter::default();
        let burst = 3_000_000_000;
        for _ in 0..3 {
            assert_eq!(
                limiter.reserve_within_at(100, 100, burst, 0, 1_000),
                Some(0)
            );
        }
        assert_eq!(limiter.reserve_within_at(100, 100, burst, 0, 1_000), None);
    }

    #[test]
    fn concurrent_reservations_are_accounted_once() {
        let limiter = Arc::new(GcraRateLimiter::default());
        let admitted = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..16)
                .map(|_| {
                    let limiter = limiter.clone();
                    scope.spawn(move || {
                        limiter
                            .reserve_within_at(1, 1, 8 * NANOS_PER_SEC, 0, 1_000)
                            .is_some()
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .filter(|admitted| *admitted)
                .count()
        });
        assert_eq!(admitted, 8);
    }

    #[test]
    fn zero_rate_or_bytes_are_unlimited() {
        let limiter = GcraRateLimiter::default();
        assert_eq!(
            limiter.reserve_within(1, 0, Duration::ZERO, Duration::ZERO),
            Some(Duration::ZERO)
        );
        assert_eq!(
            limiter.reserve_within(0, 1, Duration::ZERO, Duration::ZERO),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn bandwidth_cost_never_rounds_down_or_overflows() {
        let rate = 23_750_000_000;
        assert_eq!(cost_nanos(1, rate), Some(1));
        assert_eq!(cost_nanos(23, rate), Some(1));
        assert_eq!(cost_nanos(24, rate), Some(2));
        let limiter = GcraRateLimiter::default();
        assert_eq!(limiter.reserve_within_at(u64::MAX, 1, 0, 0, 0), None);
        assert_eq!(limiter.reserve_within_at(1, 1, 0, 0, u64::MAX), None);
        assert_eq!(limiter.tat_nanos.load(Ordering::Relaxed), 0);
        let burst = duration_nanos(MIN_BURST);
        assert_eq!(
            limiter.reserve_within_at(23_750_000, rate, burst, 0, 0),
            Some(0)
        );
        assert_eq!(limiter.reserve_within_at(1, rate, burst, 0, 0), None);
        assert_eq!(limiter.reserve_within_at(1, rate, burst, 1, 0), Some(1));
    }

    #[test]
    fn rate_updates_preserve_reserved_link_time() {
        let port = RdmaBandwidthLimiter::new("nic".into(), 1, 100, Duration::ZERO, Duration::ZERO);
        let reserve = || port.reserve_delay(&port.recv, "RECV", 1000, None);
        assert_eq!(reserve().unwrap(), Duration::ZERO);
        let tat = port.recv.tat_nanos.load(Ordering::Relaxed);
        for rate in [None, Some(50), Some(200)] {
            port.update_rate(rate);
            assert_eq!(reserve().unwrap_err().kind, ErrorKind::RdmaRateLimited);
            assert_eq!(port.recv.tat_nanos.load(Ordering::Relaxed), tat);
        }
        port.reserve_delay(&port.send, "SEND", 1000, None).unwrap();
        assert!(port.send.tat_nanos.load(Ordering::Relaxed) >= 5 * NANOS_PER_SEC);
    }

    #[test]
    fn send_and_recv_budgets_are_independent() {
        let limiters =
            RdmaBandwidthLimiter::new("mlx5_0".into(), 1, 100, Duration::ZERO, Duration::ZERO);
        assert_eq!(
            limiters.send.reserve_within_at(100, 100, 0, 0, 1_000),
            Some(0)
        );
        assert_eq!(
            limiters.recv.reserve_within_at(100, 100, 0, 0, 1_000),
            Some(0)
        );
        assert_eq!(limiters.send.reserve_within_at(100, 100, 0, 0, 1_000), None);
        assert_eq!(limiters.recv.reserve_within_at(100, 100, 0, 0, 1_000), None);
    }

    #[tokio::test]
    async fn sub_timer_debt_is_absorbed_by_the_minimum_burst() {
        // 1 GB/s: each 100 KB transfer costs 100 us, far below timer resolution.
        let limiter = RdmaBandwidthLimiter::new(
            "mlx5_0".into(),
            1,
            1_000_000_000,
            Duration::ZERO,
            Duration::from_secs(1),
        );
        let start = Instant::now();
        for _ in 0..5 {
            limiter.reserve_send(100_000, None).await.unwrap();
        }
        assert!(start.elapsed() < Duration::from_millis(1));
    }

    #[tokio::test]
    async fn expired_deadline_rejects_without_charging_bandwidth() {
        let limiter = RdmaBandwidthLimiter::new(
            "mlx5_0".into(),
            1,
            100,
            Duration::ZERO,
            Duration::from_secs(1),
        );
        let deadline = Some(Instant::now());
        assert_eq!(
            limiter.reserve_send(100, deadline).await.unwrap_err().kind,
            ErrorKind::Timeout
        );
        assert_eq!(
            limiter.reserve_recv(100, deadline).await.unwrap_err().kind,
            ErrorKind::Timeout
        );
        assert_eq!(limiter.send.tat_nanos.load(Ordering::Relaxed), 0);
        assert_eq!(limiter.recv.tat_nanos.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn rejected_wait_uses_the_tighter_limit() {
        let limiter = RdmaBandwidthLimiter::new(
            "mlx5_0".into(),
            1,
            100,
            Duration::ZERO,
            Duration::from_secs(1),
        );
        // The first transfer fits the idle burst, then leaves three seconds
        // of bandwidth debt for the next transfer.
        limiter.reserve_send(300, None).await.unwrap();
        for (deadline, expected) in [
            (
                Some(Instant::now() + Duration::from_millis(100)),
                ErrorKind::Timeout,
            ),
            (
                Some(Instant::now() + Duration::from_secs(10)),
                ErrorKind::RdmaRateLimited,
            ),
            (None, ErrorKind::RdmaRateLimited),
        ] {
            assert_eq!(
                limiter.reserve_send(100, deadline).await.unwrap_err().kind,
                expected
            );
        }
    }
}
