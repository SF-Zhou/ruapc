//! Per-NIC software windows for managed bulk calls. A unit estimates 64 KiB
//! in flight. These reservations regulate RPC dispatch only. Bandwidth and
//! READ/SEND admission and all DMA holds remain with the physical transport.
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use ruapc_wire::RdmaBinding;
use tokio::sync::Notify;

use super::protocol::SLOT_BYTES;
use crate::{
    ErrorKind,
    rdma::RdmaSocket,
    sockets::{SubmitError, SubmitResult},
};

const QUANTUM: usize = 16;
const FLOOR: usize = 64;
const INITIAL: usize = 256;
const CEILING: usize = 1024;
const SAMPLE: Duration = Duration::from_millis(1);

#[derive(Default)]
pub(super) struct Device {
    send: Arc<Window>,
    receive: Arc<Window>,
}

impl Device {
    pub(super) async fn acquire(
        &self,
        path: &RdmaSocket,
        binding: RdmaBinding,
        account: u64,
        send: u64,
        receive: u64,
        by: Instant,
    ) -> SubmitResult<Box<Reservation>> {
        // A duplex call takes exactly one window. Holding one direction
        // while waiting for the other could block independent clients.
        let inbound = receive > send;
        let window = if inbound { &self.receive } else { &self.send };
        let cost = send
            .saturating_add(receive)
            .div_ceil(SLOT_BYTES as u64)
            .max(1);
        let cost = usize::try_from(cost).unwrap_or(usize::MAX);
        let pressure = Pressure {
            port: path.path.local.port_num,
            backlogged: path.port_backlogged(inbound),
            exhausted: inbound && path.device_read_pressure(),
        };
        let reservation = window.start(account, cost, pressure);
        reservation.wait(by, path.send_closed(binding)).await?;
        Ok(reservation)
    }
}

#[derive(Default)]
struct Window(Mutex<State>);

#[derive(Clone, Copy, Default)]
struct Pressure {
    port: u8,
    backlogged: bool,
    exhausted: bool,
}

#[derive(Default)]
struct Samples {
    total: usize,
    busy: usize,
}

impl Samples {
    fn record(&mut self, busy: bool) {
        self.total += 1;
        self.busy += usize::from(busy);
    }

    fn congested(&self) -> bool {
        self.busy * 4 >= self.total
    }
}

struct Feedback {
    since: Instant,
    device: Samples,
    ports: Vec<(u8, Samples)>,
    limit: usize,
}

impl Default for Feedback {
    fn default() -> Self {
        Self {
            since: Instant::now(),
            device: Samples::default(),
            ports: Vec::new(),
            limit: INITIAL,
        }
    }
}

impl Feedback {
    fn observe(&mut self, now: Instant, pressure: Pressure) {
        let elapsed = now.saturating_duration_since(self.since);
        if elapsed >= Duration::from_millis(100) {
            self.reset(now);
            self.limit = INITIAL;
        }
        self.device.record(pressure.exhausted);
        let port = match self.ports.iter_mut().find(|(p, _)| *p == pressure.port) {
            Some((_, samples)) => samples,
            None => {
                self.ports.push((pressure.port, Samples::default()));
                &mut self.ports.last_mut().unwrap().1
            }
        };
        port.record(pressure.backlogged);
        if self.device.total < 4 || now.saturating_duration_since(self.since) < SAMPLE {
            return;
        }
        // Each port already paces its own traffic. A hot port cannot vote
        // on behalf of a quieter peer with spare bandwidth, regardless of
        // sample count. Device READ credits are shared across all ports.
        if self.device.congested() || self.ports.iter().all(|(_, p)| p.congested()) {
            self.limit = (self.limit * 3 / 4).max(FLOOR);
        } else if self.device.busy == 0 && self.ports.iter().any(|(_, p)| p.busy == 0) {
            self.limit = (self.limit + QUANTUM).min(CEILING);
        }
        self.reset(now);
    }

    fn reset(&mut self, now: Instant) {
        self.since = now;
        self.device = Samples::default();
        self.ports.clear();
    }
}

#[derive(Default)]
struct State {
    feedback: Feedback,
    used: usize,
    flows: VecDeque<Flow>,
}

struct Flow {
    account: u64,
    deficit: usize,
    fifo: VecDeque<Arc<Ticket>>,
}

struct Ticket {
    cost: usize,
    ready: AtomicBool,
    signal: Notify,
}

impl State {
    fn enqueue(&mut self, account: u64, cost: usize) -> Option<Arc<Ticket>> {
        let units = cost.min(FLOOR);
        if self.flows.is_empty() && self.used + units <= self.feedback.limit {
            self.used += units;
            return None;
        }
        let ticket = Arc::new(Ticket {
            cost,
            ready: false.into(),
            signal: Notify::new(),
        });
        if let Some(flow) = self.flows.iter_mut().find(|f| f.account == account) {
            flow.fifo.push_back(ticket.clone());
        } else {
            self.flows.push_back(Flow {
                account,
                deficit: QUANTUM,
                fifo: VecDeque::from([ticket.clone()]),
            });
        }
        Some(ticket)
    }

    fn cancel(&mut self, account: u64, ticket: &Arc<Ticket>) {
        let index = self
            .flows
            .iter()
            .position(|f| f.account == account)
            .expect("queued account");
        let flow = &mut self.flows[index];
        let at = flow
            .fifo
            .iter()
            .position(|t| Arc::ptr_eq(t, ticket))
            .expect("queued ticket");
        flow.fifo.remove(at);
        if flow.fifo.is_empty() {
            self.flows.remove(index);
        } else if at == 0 {
            // A cancelled large head may already have earned many rounds
            // of credit. Its successors get at most one ordinary visit.
            flow.deficit = flow.deficit.min(QUANTUM);
        }
    }

    // Skip whole rounds with no eligible client. A large byte estimate
    // must not spin for a number of iterations proportional to its size.
    fn skip_empty_rounds(&mut self) {
        let missing = self
            .flows
            .iter()
            .map(|flow| flow.fifo.front().unwrap().cost.saturating_sub(flow.deficit))
            .min()
            .unwrap();
        let advance = missing / QUANTUM * QUANTUM;
        if advance != 0 {
            for flow in &mut self.flows {
                flow.deficit = flow.deficit.saturating_add(advance);
            }
        }
    }

    fn drain(&mut self) -> Vec<Arc<Ticket>> {
        let mut wake = Vec::new();
        let mut skipped = 0;
        while let Some(flow) = self.flows.front_mut() {
            if self.used >= self.feedback.limit {
                break;
            }
            let cost = flow.fifo.front().unwrap().cost;
            if cost > flow.deficit {
                flow.deficit = flow.deficit.saturating_add(QUANTUM);
                self.flows.rotate_left(1);
                skipped += 1;
                if skipped == self.flows.len() {
                    self.skip_empty_rounds();
                    skipped = 0;
                }
                continue;
            }
            skipped = 0;
            // The smallest window must always fit one large transfer.
            // Cap only occupancy, so 64 MiB costs sixteen times as much
            // as 4 MiB when clients compete for service.
            let units = cost.min(FLOOR);
            // Preserve an eligible large head's turn while enough credits
            // accumulate. Small arrivals cannot bypass it indefinitely.
            if self.used + units > self.feedback.limit {
                break;
            }
            self.used += units;
            flow.deficit -= cost;
            let ticket = flow.fifo.pop_front().unwrap();
            ticket.ready.store(true, Ordering::Release);
            wake.push(ticket);
            if flow.fifo.is_empty() {
                self.flows.pop_front();
            }
        }
        wake
    }
}

fn wake_all(wake: Vec<Arc<Ticket>>) {
    for ticket in wake {
        ticket.signal.notify_one();
    }
}
impl Window {
    fn start(self: &Arc<Self>, account: u64, cost: usize, pressure: Pressure) -> Box<Reservation> {
        debug_assert!(cost > 0);
        let mut state = self.0.lock().unwrap();
        state.feedback.observe(Instant::now(), pressure);
        let queued = state.enqueue(account, cost);
        let wake = state.drain();
        #[cfg(feature = "metrics")]
        let limit = state.feedback.limit;
        drop(state);
        wake_all(wake);
        Box::new(Reservation {
            window: self.clone(),
            account,
            units: cost.min(FLOOR),
            queued,
            #[cfg(feature = "metrics")]
            limit,
        })
    }
}

/// The worker owns a reservation even while it is queued. On acceptance it
/// moves with the hard admission permit and is returned by the sole winner.
pub(crate) struct Reservation {
    window: Arc<Window>,
    account: u64,
    units: usize,
    queued: Option<Arc<Ticket>>,
    #[cfg(feature = "metrics")]
    pub(super) limit: usize,
}

impl Reservation {
    async fn wait(
        &self,
        by: Instant,
        closed: impl Future<Output = SubmitError>,
    ) -> SubmitResult<()> {
        if let Some(ticket) = &self.queued
            && !ticket.ready.load(Ordering::Acquire)
        {
            // A queued attempt owns no waiter and cannot rely on waiter
            // failure to wake it. Let draining QPs release it for retry.
            // notify_one retains a grant that races this await.
            tokio::select! {
                biased;
                failure = closed => {
                    if Instant::now() < by {
                        return Err(failure);
                    }
                }
                () = ticket.signal.notified() => {}
                () = tokio::time::sleep_until(by.into()) => return Err(ErrorKind::Timeout.into()),
            }
        }
        if Instant::now() >= by {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = self.window.0.lock().unwrap();
        if let Some(ticket) = &self.queued
            && !ticket.ready.load(Ordering::Relaxed)
        {
            state.cancel(self.account, ticket);
        } else {
            state.used = state.used.checked_sub(self.units).expect("charged window");
        }
        let wake = state.drain();
        drop(state);
        wake_all(wake);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn full() -> (Arc<Window>, [Box<Reservation>; 4]) {
        let w = Arc::new(Window::default());
        w.0.lock().unwrap().feedback.since = Instant::now() + Duration::from_secs(60);
        let held = std::array::from_fn(|_| w.start(0, FLOOR, Pressure::default()));
        (w, held)
    }
    fn ready(r: &Reservation) -> bool {
        r.queued
            .as_ref()
            .is_none_or(|q| q.ready.load(Ordering::Acquire))
    }

    #[test]
    fn sustained_pressure_reduces_the_window_and_idle_resets_it() {
        let mut feedback = Feedback::default();
        let mut now = feedback.since;
        let mut tick = |f: &mut Feedback, p: bool| {
            now += SAMPLE;
            for _ in 0..4 {
                f.observe(
                    now,
                    Pressure {
                        exhausted: p,
                        ..Default::default()
                    },
                );
            }
        };
        tick(&mut feedback, true);
        assert_eq!(feedback.limit, INITIAL * 3 / 4);
        for _ in 0..20 {
            tick(&mut feedback, true);
        }
        assert_eq!(feedback.limit, FLOOR);
        tick(&mut feedback, false);
        assert_eq!(feedback.limit, FLOOR + QUANTUM);
        for _ in 0..80 {
            tick(&mut feedback, false);
        }
        assert_eq!(feedback.limit, CEILING);
        feedback.observe(now + Duration::from_secs(1), Pressure::default());
        assert_eq!(feedback.limit, INITIAL);
    }

    #[test]
    fn port_pressure_is_local_until_all_sampled_ports_are_congested() {
        let mut f = Feedback::default();
        let mut now = f.since;
        let mut sample = |f: &mut Feedback, second_busy: bool, exhausted: bool| {
            for _ in 0..15 {
                f.observe(
                    now,
                    Pressure {
                        port: 1,
                        backlogged: true,
                        exhausted,
                    },
                );
            }
            now += SAMPLE;
            f.observe(
                now,
                Pressure {
                    port: 2,
                    backlogged: second_busy,
                    exhausted,
                },
            );
        };
        sample(&mut f, false, false);
        assert_eq!(f.limit, INITIAL + QUANTUM);
        sample(&mut f, true, false);
        let constrained = (INITIAL + QUANTUM) * 3 / 4;
        assert_eq!(f.limit, constrained);
        // Shared READ exhaustion affects both ports even if a link is idle.
        sample(&mut f, false, true);
        assert_eq!(f.limit, constrained * 3 / 4);
        // If only one port has traffic next interval, its pressure counts.
        for _ in 0..4 {
            f.observe(
                now + SAMPLE,
                Pressure {
                    port: 1,
                    backlogged: true,
                    exhausted: false,
                },
            );
        }
        assert_eq!(f.limit, constrained * 3 / 4 * 3 / 4);
    }

    #[test]
    fn full_window_accounts_service_by_bytes_above_the_occupancy_cap() {
        let mut state = State::default();
        state.feedback.limit = FLOOR;
        state.used = FLOOR;
        // Saturate the queue with two equally weighted processes. Each 4 MiB or
        // 64 MiB transfer fits even at the minimum window of 64 units.
        for _ in 0..80 {
            assert!(state.enqueue(1, FLOOR).is_some());
            assert!(state.enqueue(2, FLOOR * 16).is_some());
        }
        for _ in 0..4 {
            let mut service = [0, 0];
            for _ in 0..17 {
                state.used = 0;
                let grants = state.drain();
                assert_eq!(grants.len(), 1);
                assert_eq!(state.used, FLOOR);
                let cost = grants[0].cost;
                service[usize::from(cost > FLOOR)] += cost;
            }
            assert_eq!(service, [16 * FLOOR; 2]);
        }
    }

    #[test]
    fn cancelling_a_large_head_does_not_bank_credit_for_successors() {
        let mut state = State::default();
        state.feedback.limit = FLOOR;
        state.used = FLOOR - 1;
        let giant = state.enqueue(1, usize::MAX).unwrap();
        assert!(state.drain().is_empty());
        for _ in 0..FLOOR {
            state.enqueue(1, 1).unwrap();
        }
        let peer = state.enqueue(2, 1).unwrap();
        state.cancel(1, &giant);
        state.used = FLOOR - QUANTUM - 1;
        let grants = state.drain();
        assert_eq!(grants.len(), QUANTUM + 1);
        assert!(Arc::ptr_eq(grants.last().unwrap(), &peer));
    }

    #[test]
    fn huge_cost_does_not_spin_or_block_a_smaller_peer() {
        let (w, [block, a1, a2, a3]) = full();
        let held = (a1, a2, a3);
        let giant = w.start(1, usize::MAX, Pressure::default());
        let small = w.start(2, 1, Pressure::default());
        drop(block);
        assert!(ready(&small));
        assert!(!ready(&giant));
        drop(small);
        assert!(ready(&giant));
        drop((giant, held));
        assert_eq!(w.0.lock().unwrap().used, 0);
    }

    #[test]
    fn flows_rotate_by_bytes_and_preserve_order_across_lanes() {
        let (w, [block, a1, a2, a3]) = full();
        let held = (a1, a2, a3);
        let a: Vec<_> = (0..5)
            .map(|_| w.start(1, QUANTUM, Pressure::default()))
            .collect();
        let b = w.start(2, QUANTUM, Pressure::default());
        let c = w.start(3, 2 * QUANTUM, Pressure::default());
        drop(block);
        assert!(ready(&a[0]) && ready(&a[1]) && ready(&b));
        assert!(!ready(&c) && !ready(&a[2]));
        assert_eq!(w.0.lock().unwrap().used, INITIAL - QUANTUM);
        drop(b);
        assert!(ready(&c));
        drop((held, a, c));
        let state = w.0.lock().unwrap();
        assert!(state.flows.is_empty());
        assert_eq!(state.used, 0);
    }

    #[tokio::test]
    async fn a_draining_path_wakes_queued_work_before_waiter_publication() {
        let connection = crate::rdma::test_utils::RdmaConnection::establish().await;
        let (window, held) = full();
        let device = Device {
            send: window.clone(),
            ..Default::default()
        };
        let end = Instant::now() + Duration::from_secs(30);
        {
            let mut queued = std::pin::pin!(device.acquire(
                &connection.socket,
                RdmaBinding::Session,
                1,
                1,
                0,
                end
            ));
            assert!(futures_util::poll!(&mut queued).is_pending());
            assert_eq!(window.0.lock().unwrap().flows.len(), 1);
            assert!(connection.socket.mark_draining());
            let result = tokio::time::timeout(Duration::from_secs(1), queued)
                .await
                .unwrap();
            assert_eq!(
                result.err().unwrap().into_error().kind,
                ErrorKind::ConnectionClosed
            );
        }
        assert!(window.0.lock().unwrap().flows.is_empty());
        drop(held);
        assert_eq!(window.0.lock().unwrap().used, 0);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn timeout_and_cancel_before_and_after_wake_return_capacity() {
        let (w, [block, a1, a2, a3]) = full();
        let held = (a1, a2, a3);
        let late = w.start(1, 1, Pressure::default());
        assert_eq!(
            late.wait(Instant::now(), std::future::pending())
                .await
                .unwrap_err()
                .into_error()
                .kind,
            ErrorKind::Timeout
        );
        drop(late);
        let canceled = w.start(1, FLOOR, Pressure::default());
        let first = w.start(2, FLOOR, Pressure::default());
        let next = w.start(2, FLOOR, Pressure::default());
        drop(canceled);
        drop(block);
        assert!(ready(&first));
        assert!(!ready(&next));
        drop(first);
        next.wait(
            Instant::now() + Duration::from_secs(1),
            std::future::pending(),
        )
        .await
        .unwrap();
        drop((held, next));
        assert_eq!(w.0.lock().unwrap().used, 0);
    }
}
