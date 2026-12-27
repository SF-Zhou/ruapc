//! RDMA completion polling, with one OS thread per CQ shard.
//!
//! Each RDMA device has configurable CQ shards, each with a dedicated OS
//! poll thread. Admission selects a shard by available completion credits:
//!
//! - **Busy phase**: after any completion, the thread keeps polling the CQ
//!   for a configurable spin window (`poll_spin_us`), eliminating the
//!   interrupt + epoll + task-wakeup latency of the event-driven path.
//! - **Idle phase**: once the spin window expires, the thread arms the CQ
//!   notification (`req_notify`), re-polls to close the race, and then
//!   sleeps in `poll(2)` on the completion channel fd and a wake pipe.
//! - The wake pipe is written by senders that enqueue pending (window
//!   blocked) sends, by `RdmaSocket::set_error`, and by connection
//!   registration/shutdown.
//!
//! # Completion routing
//!
//! Completions carry the provider's local QP number. A poll-thread-owned
//! registry maps that number to its connection, then checks the CQ-issued
//! identity's sequence floor before accounting credits. WRIDs have a fixed
//! 62-bit sequence independent of CQ capacity. QP identities remain leased
//! through destruction, including while registrations are in transit.
//!
//! # Zero-parse poll thread
//!
//! The poll thread never looks inside received bytes. Flow control is
//! accounted per *work completion* (one receive WC = one credit,
//! regardless of how many messages the buffer carries), so received
//! buffers accumulate into per-drain batches that are routed to a fixed
//! pool of long-lived dispatch worker tasks (`rdma.polling.dispatch_workers`),
//! each receiving through a Tokio mpsc queue; workers walk the shared `[RUA!][body_len][body]`
//! frames and parse them on tokio worker threads. Routing is sticky
//! (spill on pressure, see [`Dispatcher`]) and queue sends never wait.
//! When every worker is saturated, a one-shot task handles the batch.

mod budget;
mod conn;
mod dispatch;
mod flow;
mod progress;
pub(crate) use progress::Activity;
mod shards;
mod wake;

use std::{
    collections::{HashMap, hash_map::Entry},
    io::Read as _,
    os::unix::io::AsRawFd as _,
    os::unix::net::UnixStream,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use foldhash::fast::RandomState;
use ruapc_rdma::{CompChannel, Completion, CompletionBatch, CompletionQueue, poll_readable2};
use thin_vec::ThinVec;

use budget::{CqBudget, CqDrain, Demand};
use conn::ConnState;
use dispatch::{DispatchBatch, Dispatcher, MAX_DISPATCH_BATCH};
pub use shards::DevicePollers;
use wake::PollerWaker;

use super::RdmaSocket;
use crate::{Buffer, Error, ErrorKind, Result, State, task::TaskSupervisorGuard};

/// Only the poll thread may move a registered QP to ERR: receive posting and
/// the provider flush must not race. Initial receive publication uses the
/// inbox mutex; established receives are posted by this thread alone.
fn set_qp_error(socket: &RdmaSocket) {
    let mut attr = ruapc_rdma::ibv_qp_attr {
        qp_state: ruapc_rdma::ibv_qp_state::IBV_QPS_ERR,
        ..Default::default()
    };
    let mask = ruapc_rdma::ibv_qp_attr_mask::IBV_QP_STATE;
    if let Err(err) = socket.qp().modify(&mut attr, mask.0 as _) {
        tracing::warn!(conn_id = socket.conn_id, local_qp = socket.qp_num(), %err,
            "failed to move RDMA queue pair to ERR");
    }
}

/// Tracks the registered memory pinned by one connection's receive ring
/// (`recv_queue_len × max_msg_size`); the shared counter is decremented
/// when the connection is torn down.
pub struct RingReservation {
    total: Arc<std::sync::atomic::AtomicUsize>,
    bytes: usize,
}

impl RingReservation {
    /// Adds `bytes` to the shared ring total and returns the guard plus
    /// the new total.
    pub fn add(total: &Arc<std::sync::atomic::AtomicUsize>, bytes: usize) -> (Self, usize) {
        let previous = total.fetch_add(bytes, Ordering::AcqRel);
        (
            Self {
                total: total.clone(),
                bytes,
            },
            previous + bytes,
        )
    }
}

impl Drop for RingReservation {
    fn drop(&mut self) {
        self.total.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Everything the poll thread needs to manage one connection.
pub struct RegisterConn {
    pub socket: Arc<RdmaSocket>,
    pub state: Arc<State>,
    pub pending_receiver: tokio::sync::mpsc::Receiver<Buffer>,
    /// Dedicated SEND buffer for READ completion, disposition and clean refusal.
    pub terminal_buffer: Option<Buffer>,
    /// Number of receive work requests already posted by the registrar.
    pub recv_submitted: u64,
    /// Negotiated receive buffer size (`max_msg_size`).
    pub recv_buf_size: usize,
    /// Negotiated send window in data WRs (`recv_queue_len / 2`); the
    /// peer uses the same value, so the ACK cadence derives from it.
    pub send_window: u32,
    /// Whether to aggregate window-blocked sends (local send-side toggle;
    /// receivers walk the same frame loop either way).
    pub msg_aggregation: bool,
    /// Keeps `SocketPool::join` waiting until this connection is torn down.
    pub supervisor_guard: TaskSupervisorGuard,
    /// Buffer pool bytes pinned by this connection's receive ring.
    pub ring_reservation: RingReservation,
    /// Keeps the pool's per-device connection count accurate until the
    /// poll thread tears this connection down.
    pub conn_count_guard: super::ConnCountGuard,
}

/// Shared only by registrars and the poll thread. A queued connection
/// owns its QP, so QPs must not retain this inbox through their reservations.
#[derive(Default)]
struct RegistrationInbox {
    incoming: Mutex<ThinVec<RegisterConn>>,
    /// Fast-path hint written under the inbox lock and read by the poll thread.
    has_incoming: AtomicBool,
    /// Set under the inbox lock before the poller's final drain.
    shutdown: AtomicBool,
}

/// All a QP needs from its poller, including after the poll thread exits.
#[derive(Debug)]
struct PollerShared {
    budget: CqBudget,
    waker: PollerWaker,
}

/// CQ credits owned from before QP creation through destruction. Owners
/// must declare their QP field before this guard, so QP destruction precedes
/// retirement. A poll-to-empty after retirement authorizes credit reuse.
#[derive(Debug)]
pub(crate) struct ConnReservation {
    shared: Arc<PollerShared>,
    demand: Demand,
}

/// This wrapper preserves destruction order even on setup errors and when
/// moved between the handshake and the socket. Do not split its fields.
#[derive(Debug)]
pub(super) struct ReservedQueuePair {
    qp: ruapc_rdma::QueuePair,
    reservation: ConnReservation,
}

impl ReservedQueuePair {
    pub(super) fn verbs(&self) -> &ruapc_rdma::QueuePair {
        &self.qp
    }

    pub(super) fn belongs_to(&self, poller: &DevicePoller) -> bool {
        Arc::ptr_eq(&self.reservation.shared, &poller.shared)
            && Arc::ptr_eq(self.qp.cq(), &poller.cq)
    }

    pub(super) fn wake_poller(&self, queued: &AtomicBool) {
        self.reservation
            .shared
            .waker
            .wake_conn(self.qp.qp_num(), queued);
    }
}

impl ConnReservation {
    pub(super) fn bind(self, qp: ruapc_rdma::QueuePair) -> ReservedQueuePair {
        ReservedQueuePair {
            qp,
            reservation: self,
        }
    }
}

impl Drop for ConnReservation {
    fn drop(&mut self) {
        self.shared.budget.retire(self.demand);
        self.shared.waker.wake();
    }
}

/// Handle to a per-device poll thread.
///
/// Dropping the handle flags shutdown, wakes the thread and joins it
/// (unless the drop happens on the poll thread itself, which can occur
/// when the last `Arc<State>` is released during connection teardown).
pub struct DevicePoller {
    cq: Arc<CompletionQueue>,
    shared: Arc<PollerShared>,
    inbox: Arc<RegistrationInbox>,
    thread: Option<std::thread::JoinHandle<()>>,
    cq_capacity: u32,
}

/// Tunables for the poll thread, taken from `RdmaSocketPoolConfig`.
#[derive(Debug, Clone, Copy)]
pub struct PollerConfig {
    /// Shared CQ capacity (entries).
    pub cq_len: u32,
    /// Per-NIC READ limit, shared by all connections.
    pub read_limit: u32,
    /// Busy-poll window after the last completion, in microseconds.
    /// `0` disables spinning (pure event-driven mode).
    pub spin_us: u64,
    /// Number of dispatch worker tasks shared by all shards of the pool
    /// (consulted once, when the first shard starts).
    pub dispatch_workers: u32,
    /// Dispatch-worker queue spin before parking, in microseconds.
    pub dispatch_spin_us: u64,
}

impl DevicePoller {
    /// Creates the shared CQ and starts the poll thread for one device.
    ///
    /// Must be called from within a tokio runtime: the thread captures the
    /// current runtime handle to spawn request handlers.
    fn start(
        ctx: &Arc<ruapc_rdma::Context>,
        device_name: &str,
        config: PollerConfig,
        dispatcher: Dispatcher,
        #[cfg(target_os = "linux")] locality: Option<crate::rdma::numa::Locality>,
    ) -> Result<Self> {
        let comp_channel = CompChannel::create(ctx)
            .map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?;
        comp_channel
            .set_nonblock()
            .map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?;

        // Clamp the shared CQ length to the device's capability: e.g. the
        // rxe soft-RoCE driver caps max_cqe at 32767, well below the
        // default device_cq_len, and ibv_create_cq fails with EINVAL when
        // asked for more. The provider can round this request up; admission
        // uses the actual returned CQ capacity below.
        let max_cqe = ctx
            .query_device()
            .map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?
            .max_cqe;
        let cq_len = u32::try_from(max_cqe.max(1))
            .map_or(config.cq_len, |max_cqe| config.cq_len.min(max_cqe));
        if cq_len < config.cq_len {
            tracing::info!(
                "clamping shared CQ length {} -> {cq_len} for {device_name} (device max_cqe)",
                config.cq_len,
            );
        }
        let cq = CompletionQueue::create(ctx, cq_len as _, Some(&comp_channel))
            .map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?;

        let cq_capacity = cq.capacity();
        let (wake_tx, wake_rx) =
            UnixStream::pair().map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?;
        wake_tx
            .set_nonblocking(true)
            .map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?;
        wake_rx
            .set_nonblocking(true)
            .map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?;

        let shared = Arc::new(PollerShared {
            budget: CqBudget::new(cq_capacity, config.read_limit),
            waker: PollerWaker::new(wake_tx),
        });
        let inbox = Arc::new(RegistrationInbox::default());
        let handle = tokio::runtime::Handle::current();

        let thread = {
            let cq = cq.clone();
            let comp_channel = comp_channel.clone();
            let shared = shared.clone();
            let inbox = inbox.clone();
            std::thread::Builder::new()
                .name(format!("ruapc-rdma-poll-{device_name}"))
                .spawn(move || {
                    #[cfg(target_os = "linux")]
                    if let Some(locality) = locality {
                        locality.apply(1);
                    }
                    let _rt = handle.enter();
                    PollLoop {
                        cq,
                        comp_channel,
                        wake_rx,
                        shared,
                        inbox,
                        dispatcher,
                        spin: Duration::from_micros(config.spin_us),
                        conns: HashMap::default(),
                        dirty_qps: Vec::new(),
                        watched: Vec::new(),
                        drain: CqDrain::default(),
                        woken_qps: Vec::new(),
                        unack_cq_events: 0,
                    }
                    .run();
                })
                .map_err(|e| Error::new(ErrorKind::RdmaSendFailed, e.to_string()))?
        };

        Ok(Self {
            cq,
            shared,
            inbox,
            thread: Some(thread),
            cq_capacity,
        })
    }

    /// The shared completion queue for this device.
    pub fn cq(&self) -> &Arc<CompletionQueue> {
        &self.cq
    }

    /// Reserve before creating a QP, including connections still negotiating.
    fn reserve(&self, demand: Demand) -> Result<ConnReservation> {
        if self.inbox.shutdown.load(Ordering::Acquire) {
            return Err(Error::new(
                ErrorKind::ConnectionClosed,
                "RDMA poll thread is not running".into(),
            ));
        }
        if !self.shared.budget.reserve(demand) {
            return Err(Error::new(
                ErrorKind::Overloaded,
                format!(
                    "shared CQ capacity exhausted: {} of {} entries reserved; connection needs {demand:?}",
                    self.shared.budget.snapshot().0,
                    self.cq_capacity
                ),
            ));
        }
        Ok(ConnReservation {
            shared: self.shared.clone(),
            demand,
        })
    }

    /// Posts the initial receives and publishes their owner as one transaction.
    /// An early CQE's routing miss waits for this transaction before retrying.
    pub fn register(
        &self,
        conn: RegisterConn,
        post_receives: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        if !conn.socket.belongs_to(self) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "connection and reservation must belong to this RDMA poller's CQ".into(),
            ));
        }
        {
            let mut incoming = self.inbox.incoming.lock().unwrap();
            if self.inbox.shutdown.load(Ordering::Acquire) {
                return Err(Error::new(
                    ErrorKind::ConnectionClosed,
                    "RDMA poll thread is not running".into(),
                ));
            }
            post_receives()?;
            incoming.push(conn);
            self.inbox.has_incoming.store(true, Ordering::Release);
        }
        self.shared.waker.wake();
        Ok(())
    }
}

impl Drop for DevicePoller {
    fn drop(&mut self) {
        {
            let _incoming = self.inbox.incoming.lock().unwrap();
            self.inbox.shutdown.store(true, Ordering::Release);
        }
        self.shared.waker.wake();
        if let Some(thread) = self.thread.take() {
            // Teardown can be triggered from the poll thread itself when the
            // last `Arc<State>` is dropped during connection removal; never
            // join our own thread.
            if std::thread::current().id() == thread.thread().id() {
                drop(thread); // detach; the thread is already exiting
            } else {
                let _ = thread.join();
            }
        }
    }
}

impl std::fmt::Debug for DevicePoller {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DevicePoller")
            .field("cq_capacity", &self.cq_capacity)
            .field("cq_reserved", &self.shared.budget.snapshot())
            .finish()
    }
}

/// The poll thread main loop state.
struct PollLoop {
    cq: Arc<CompletionQueue>,
    comp_channel: Arc<CompChannel>,
    wake_rx: UnixStream,
    shared: Arc<PollerShared>,
    inbox: Arc<RegistrationInbox>,
    /// Hands received buffers to the pool's dispatch worker tasks.
    dispatcher: Dispatcher,
    spin: Duration,
    /// This CQ's connections, indexed by the provider's local QP number.
    conns: HashMap<u32, ConnState, RandomState>,
    /// QPs needing flow maintenance, deduplicated by `ConnState::dirty`.
    dirty_qps: Vec<u32>,
    /// Reuse of a QPN cannot inherit the old watch.
    watched: Vec<(u32, u64)>,
    /// Undrained retirement snapshots survive scheduling yields.
    drain: CqDrain,
    /// Reused buffer swapped with the waker's queue to keep both allocations.
    woken_qps: Vec<u32>,
    unack_cq_events: u32,
}

impl PollLoop {
    /// Idle sleep timeout; bounds the latency of periodic housekeeping
    /// (5s ACK timer) when no completions arrive.
    const IDLE_TIMEOUT_MS: i32 = 100;
    /// Interval between per-connection state dumps (debug level).
    const DUMP_INTERVAL: Duration = Duration::from_secs(2);
    /// Acknowledge CQ events in batches to amortize the syscall-free ack.
    const ACK_EVENTS_BATCH: u32 = 1024;

    /// Retry receive-buffer allocation during pool pressure while busy. Idle
    /// polling uses a 1 ms timeout, preserving `poll_spin_us = 0` semantics.
    const RECEIVE_RETRY_INTERVAL: Duration = Duration::from_micros(100);

    /// Full scans cover idle keepalives, READ deadlines and error teardown.
    const HOUSEKEEPING_INTERVAL: Duration = Duration::from_millis(100);

    fn run(mut self) {
        if let Err(error) = self.run_until_shutdown() {
            tracing::error!(%error, "stopping RDMA poll thread");
        }
        // Every exit, including provider errors, closes registration and fails
        // outstanding reads before connection ownership is released.
        self.shutdown_cleanup();
    }

    fn run_until_shutdown(&mut self) -> ruapc_rdma::Result<()> {
        // The local owner lets completion proofs borrow the CQ while routing
        // mutably updates this loop. Clone once per thread, never per CQE.
        let cq = self.cq.clone();
        let mut wcs = CompletionBatch::<64>::new();
        let mut batch: DispatchBatch = Vec::new();
        let mut spin_until = Instant::now();
        let mut next_housekeeping = Instant::now();
        let mut next_tick = Instant::now();
        let mut next_receive_retry = Instant::now();
        let mut last_dump = Instant::now();
        // Notifications are armed once per idle transition. The drain after
        // arming observes any completion that raced the arm; one arriving
        // later signals the channel, so the following sleep cannot miss it.
        let mut armed = false;

        loop {
            let progressed = self.drain_completions(&cq, &mut wcs, &mut batch)?;
            // The same timestamp anchors RPC budgets before queueing and
            // schedules this drain's maintenance.
            let now = Instant::now();
            self.dispatcher.flush(&mut batch, now);

            if self.inbox.shutdown.load(Ordering::Acquire) {
                return Ok(());
            }
            // Consume before touching connections: wakeups racing maintenance
            // remain set for the next loop, even when their pipe bytes coalesce.
            let woken = self.shared.waker.pending.load(Ordering::Acquire)
                && self.shared.waker.pending.swap(false, Ordering::AcqRel);
            let registered = self.drain_incoming(false);
            if woken {
                self.drain_woken_connections();
            }
            let housekeeping = now >= next_housekeeping;
            let retry_receives = now >= next_receive_retry;
            if retry_receives {
                next_receive_retry = now + Self::RECEIVE_RETRY_INTERVAL;
            }
            if housekeeping {
                next_housekeeping = now + Self::HOUSEKEEPING_INTERVAL;
                self.maintain_connections(now, true, retry_receives);
            } else if progressed || registered || woken || retry_receives {
                self.maintain_dirty_connections(now, retry_receives);
            }
            if !self.watched.is_empty() && now >= next_tick {
                self.check_progress(now);
                next_tick = now + progress::TICK;
            }
            if tracing::enabled!(tracing::Level::DEBUG)
                && now.duration_since(last_dump) >= Self::DUMP_INTERVAL
            {
                last_dump = now;
                self.dump_connections();
            }

            if progressed {
                armed = false;
                spin_until = now + self.spin;
                continue;
            }
            if now < spin_until {
                std::hint::spin_loop();
                continue;
            }
            if !armed {
                self.cq.req_notify(false)?;
                armed = true;
                continue;
            }
            armed = false;
            if self.wait_for_event()? {
                spin_until = Instant::now() + self.spin;
            }
        }
    }

    /// Drain a bounded burst, then return to maintenance even under sustained
    /// READ traffic. Received buffers stay batched for the caller to dispatch.
    fn drain_completions(
        &mut self,
        cq: &CompletionQueue,
        wcs: &mut CompletionBatch<64>,
        batch: &mut DispatchBatch,
    ) -> ruapc_rdma::Result<bool> {
        self.drain.begin(&self.shared.budget);
        let mut progressed = false;
        loop {
            let count = self.poll_completions(cq, wcs, batch)?;
            progressed |= count > 0;
            if !self
                .drain
                .polled(&self.shared.budget, count, wcs.capacity())
            {
                break;
            }
        }
        Ok(progressed)
    }

    fn poll_completions(
        &mut self,
        cq: &CompletionQueue,
        wcs: &mut CompletionBatch<64>,
        batch: &mut DispatchBatch,
    ) -> ruapc_rdma::Result<usize> {
        let completions = cq.poll_batch(wcs)?;
        let count = completions.len();
        for wc in completions {
            self.dispatch(wc, batch);
        }
        if batch.len() >= MAX_DISPATCH_BATCH {
            self.dispatcher.flush(batch, Instant::now());
        }
        Ok(count)
    }

    fn dump_connections(&self) {
        for conn in self.conns.values() {
            tracing::debug!(
                "conn dump: qp={} ok={} pending={} flow={:?}",
                conn.socket.qp_num(),
                conn.socket.state.is_ok(),
                conn.staged_len(),
                conn.flow,
            );
        }
    }

    fn mark_dirty(conn: &mut ConnState, dirty_qps: &mut Vec<u32>) {
        if !conn.dirty {
            conn.dirty = true;
            dirty_qps.push(conn.identity.qp_num());
        }
    }

    /// Marks connections queued by [`PollerWaker::wake_conn`] dirty. Clearing
    /// each socket's flag precedes its maintenance, so later wakes requeue it.
    /// Unknown QPs belong to unregistered or removed sockets; registration
    /// clears the flag and marks the new connection dirty itself.
    fn drain_woken_connections(&mut self) {
        std::mem::swap(
            &mut self.woken_qps,
            &mut self.shared.waker.conns.lock().unwrap(),
        );
        for &qp_num in &self.woken_qps {
            if let Some(conn) = self.conns.get_mut(&qp_num) {
                conn.socket.clear_maintenance_wake();
                Self::mark_dirty(conn, &mut self.dirty_qps);
                Self::watch_if_armed(conn, &mut self.watched);
            }
        }
        self.woken_qps.clear();
    }

    fn maintain_connections(&mut self, now: Instant, sweep_reads: bool, retry_receives: bool) {
        // Every old entry is covered by this scan. Rebuild only the receive
        // deficits that need another timed attempt, without stale QP entries.
        self.dirty_qps.clear();
        self.conns.retain(|&qp_num, conn| {
            let keep = Self::maintain_connection(conn, now, sweep_reads, retry_receives);
            if keep && conn.dirty {
                self.dirty_qps.push(qp_num);
            }
            keep
        });
    }

    fn maintain_dirty_connections(&mut self, now: Instant, retry_receives: bool) {
        // Compact in place: completions cannot append QPs while this same
        // poll thread is maintaining them, so the vector retains its allocation.
        let mut retained = 0;
        for index in 0..self.dirty_qps.len() {
            let qp_num = self.dirty_qps[index];
            if let Entry::Occupied(mut entry) = self.conns.entry(qp_num) {
                if !Self::maintain_connection(entry.get_mut(), now, false, retry_receives) {
                    entry.remove();
                } else if entry.get().dirty {
                    self.dirty_qps[retained] = qp_num;
                    retained += 1;
                }
            }
        }
        self.dirty_qps.truncate(retained);
    }

    /// Returns whether the connection must remain registered. Receive-buffer
    /// pressure leaves its dirty bit set for another timed pass.
    fn maintain_connection(
        conn: &mut ConnState,
        now: Instant,
        sweep_reads: bool,
        retry_receives: bool,
    ) -> bool {
        conn.dirty = false;
        conn.post_pending_reposts();
        conn.return_read_credits();
        if sweep_reads {
            conn.sweep_read_timeouts(now);
            if !conn.socket.state.is_stalled()
                && conn.progress.sample_request(&conn.socket.progress)
            {
                conn.socket.state.stall_changed().notify_waiters();
            }
        }
        conn.drain_pending();
        if retry_receives && conn.recv_deficit > 0 && conn.socket.state.is_ok() {
            conn.retry_recv_deficit();
        }
        if let Err(e) = conn.update_flow_control() {
            tracing::error!("flow control update error: {e}");
        }
        if conn.ready_to_remove() {
            // The QP keeps its identity leased even if another owner holds
            // the socket after poller teardown.
            return false;
        }
        conn.dirty = conn.recv_deficit > 0 && conn.socket.state.is_ok();
        true
    }

    /// Sleep until a CQ notification, explicit wake, or housekeeping timeout.
    /// Draining both sources before returning avoids a permanently readable fd.
    fn wait_for_event(&mut self) -> ruapc_rdma::Result<bool> {
        // Announce sleep, then recheck: see `PollerWaker` for the handshake.
        self.shared.waker.sleeping.store(true, Ordering::SeqCst);
        if self.shared.waker.pending.load(Ordering::SeqCst) {
            self.shared.waker.sleeping.store(false, Ordering::Relaxed);
            return Ok(true);
        }
        let polled = poll_readable2(
            self.comp_channel.fd().as_raw_fd(),
            self.wake_rx.as_raw_fd(),
            if self.dirty_qps.is_empty() && self.watched.is_empty() {
                Self::IDLE_TIMEOUT_MS
            } else {
                // Bound both receive retries and active progress checks.
                1
            },
        );
        self.shared.waker.sleeping.store(false, Ordering::Relaxed);
        let (cq_ready, wake_ready) = polled?;
        if cq_ready {
            while self.comp_channel.get_event().is_ok() {
                self.unack_cq_events += 1;
            }
            if self.unack_cq_events >= Self::ACK_EVENTS_BATCH {
                self.cq.ack_events(self.unack_cq_events);
                self.unack_cq_events = 0;
            }
        }
        if wake_ready {
            let mut buf = [0u8; 256];
            while matches!(self.wake_rx.read(&mut buf), Ok(n) if n > 0) {}
        }
        Ok(cq_ready || wake_ready)
    }

    /// Moves newly registered connections from the shared inbox into the
    /// provider QP-number registry.
    fn drain_incoming(&mut self, routing_miss: bool) -> bool {
        if !routing_miss && !self.inbox.has_incoming.load(Ordering::Acquire) {
            return false;
        }
        let drained = {
            let mut incoming = self.inbox.incoming.lock().unwrap();
            self.inbox.has_incoming.store(false, Ordering::Release);
            std::mem::take(&mut *incoming)
        };
        let registered = !drained.is_empty();
        for incoming in drained {
            let qp_num = incoming.socket.qp_num();
            match self.conns.entry(qp_num) {
                Entry::Vacant(entry) => {
                    let mut conn = ConnState::new(incoming);
                    Self::mark_dirty(&mut conn, &mut self.dirty_qps);
                    // A wake can be drained before its registration.
                    Self::watch_if_armed(&mut conn, &mut self.watched);
                    entry.insert(conn);
                }
                Entry::Occupied(_) => panic!("poller QP {qp_num} already registered"),
            }
        }
        registered
    }

    fn dispatch(&mut self, wc: Completion<'_>, batch: &mut DispatchBatch) {
        let id = wc.info().wr_id;
        let qp_num = wc.qp_num();
        if let Some(conn) = self.conns.get_mut(&qp_num)
            && conn.identity.contains(qp_num, id)
        {
            conn.handle_wc(wc, batch);
            Self::mark_dirty(conn, &mut self.dirty_qps);
            return;
        }
        // Initial receives and inbox publication hold the same mutex. Bypass
        // the empty-inbox hint: a registrar can still be posting the ring.
        // Normal completions never acquire this lock.
        self.drain_incoming(true);
        if let Some(conn) = self.conns.get_mut(&qp_num)
            && conn.identity.contains(qp_num, id)
        {
            conn.handle_wc(wc, batch);
            Self::mark_dirty(conn, &mut self.dirty_qps);
        } else {
            tracing::warn!("dropping completion for unknown or retired QP identity: {wc:?}");
        }
    }

    /// Marks shutdown, fails every connection and drains the inbox so no
    /// registration (with its budget and supervisor guards) is leaked.
    fn shutdown_cleanup(&mut self) {
        let drained = {
            let mut incoming = self.inbox.incoming.lock().unwrap();
            // Under the same lock registrars check the flag, so after this
            // section the inbox stays empty forever.
            self.inbox.shutdown.store(true, Ordering::Release);
            std::mem::take(&mut *incoming)
        };
        for incoming in &drained {
            incoming.socket.set_error();
            set_qp_error(&incoming.socket);
            incoming.socket.fail_read_batches();
            // Inbox entries have not opened their metric registration yet,
            // but a sender may already have bound a waiter to the socket.
            incoming.state.connection_closed(
                incoming.socket.conn_id,
                &Error::new(
                    ErrorKind::ConnectionClosed,
                    "rdma poll thread stopped".into(),
                ),
            );
        }
        for conn in self.conns.values_mut() {
            conn.return_read_credits();
            conn.socket.set_error();
        }
        // start_error_flush can immediately hand queued requests to a
        // sibling. Exclude every member of this stopped CQ before doing so.
        for conn in self.conns.values_mut() {
            conn.start_error_flush();
            // Nobody will poll the flush completions after this thread
            // exits: resolve the waiting tasks now. The memory holds stay
            // parked in the batches and are released when the socket (and
            // its QP, first) is dropped.
            conn.socket.fail_read_batches();
        }
        // Closing every connection must precede dropping any last socket
        // owner. QP destruction can return unconsumed READ permits; no other
        // connection on this stopped CQ may use them to replenish its CQEs.
        for incoming in drained {
            incoming.socket.session.recover_pending(
                &incoming.state,
                &incoming.socket,
                Default::default(),
                incoming.pending_receiver,
            );
        }
        // RegisteredConnection guards notify ordinary waiters and close the
        // connection gauges exactly once, including already-failing sockets.
        self.conns.clear();
        self.dirty_qps.clear();
        if self.unack_cq_events > 0 {
            self.cq.ack_events(self.unack_cq_events);
            self.unack_cq_events = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::shards::DeviceShards;
    use super::*;
    use ruapc_memory::BufferSet;

    use std::sync::{atomic::AtomicUsize, mpsc};

    use ruapc_memory::CopyBatch;
    use ruapc_rdma::{QueuePair, ibv_qp_attr, ibv_qp_attr_mask, ibv_qp_state};

    use crate::{
        BufferPool, MsgMeta, PayloadFormat, Router, SocketPoolConfig, TaskSupervisor,
        rdma::{
            ConnCountGuard, RdmaBandwidthLimiter, RdmaConnectionConfig, RdmaDevice, RdmaNicInfo,
            RdmaPathInfo, RdmaQueuePairConfig, RdmaSocketConfig, SendPermit,
            test_utils::{make_rdma_devices, open_rdma_device},
        },
    };

    /// The shared CQ length must be clamped to the device's `max_cqe`:
    /// drivers reject larger requests with EINVAL (e.g. the rxe soft-RoCE
    /// driver caps `max_cqe` at 32767, below the default `device_cq_len`).
    #[tokio::test]
    async fn test_cq_len_clamped_to_device_max() {
        let device = open_rdma_device();
        let config = PollerConfig {
            cq_len: u32::MAX,
            read_limit: 1,
            spin_us: 0,
            dispatch_workers: 1,
            dispatch_spin_us: 0,
        };
        let poller = DevicePoller::start(
            device.context(),
            "cq-clamp-test",
            config,
            Dispatcher::start(
                config.dispatch_workers,
                Duration::from_micros(config.dispatch_spin_us),
            ),
            #[cfg(target_os = "linux")]
            None,
        )
        .expect("CQ creation must succeed with a clamped length");
        let max_cqe = device.context().query_device().unwrap().max_cqe;
        assert!(poller.cq_capacity <= u32::try_from(max_cqe.max(1)).unwrap_or(u32::MAX));
        assert!(poller.cq_capacity > 0);
    }

    #[test]
    fn test_ring_reservation_accounting() {
        let total = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (a, after_a) = RingReservation::add(&total, 16);
        assert_eq!(after_a, 16);
        let (b, after_b) = RingReservation::add(&total, 32);
        assert_eq!(after_b, 48);
        drop(a);
        assert_eq!(total.load(Ordering::Acquire), 32);
        drop(b);
        assert_eq!(total.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn shard_admission_tries_other_queues_and_reclaims_failed_setup() {
        let device = open_rdma_device();
        let config = PollerConfig {
            cq_len: 63,
            read_limit: 32,
            spin_us: 0,
            dispatch_workers: 1,
            dispatch_spin_us: 0,
        };
        let dispatcher = Dispatcher::start(1, Duration::ZERO);
        let mut shards = DeviceShards::default();
        for index in 0..2 {
            shards.shards.push(Arc::new(
                DevicePoller::start(
                    device.context(),
                    &format!("admission-test-{index}"),
                    config,
                    dispatcher.clone(),
                    #[cfg(target_os = "linux")]
                    None,
                )
                .unwrap(),
            ));
        }
        // Give the less loaded shard an unsaturated READ reserve. The larger
        // READ demand below can fit only on the other shard, whose shared READ
        // reserve is already paid. Lowest current usage alone is insufficient.
        let connection = |recv_queue_len, max_send_wr| RdmaConnectionConfig {
            recv_queue_len,
            max_msg_size: 1024,
            max_body_bytes: 0,
            traffic_class: 0,
            qp: RdmaQueuePairConfig {
                max_send_wr,
                ..Default::default()
            },
        };
        assert_eq!(shards.shards[0].cq_capacity, 63);
        let a = shards.shards[0]
            .reserve(Demand::connection(&connection(8, 2)))
            .unwrap();
        let b = shards.shards[1]
            .reserve(Demand::connection(&connection(2, 64)))
            .unwrap();
        assert_eq!(shards.shards[0].shared.budget.snapshot().0, 17);
        assert_eq!(shards.shards[1].shared.budget.snapshot().0, 37);
        let (chosen, c) = shards
            .reserve(Demand::connection(&connection(8, 64)))
            .unwrap();
        assert!(Arc::ptr_eq(&chosen, &shards.shards[1]));
        assert_eq!(chosen.shared.budget.snapshot().0, 53);
        assert!(
            shards
                .reserve(Demand::connection(&connection(8, 64)))
                .is_err()
        );
        // These reservations model failed setup before QP creation. Their wake
        // causes even idle shards to drain and make the credits available again.
        drop((a, b, c));
        tokio::time::timeout(Duration::from_secs(5), async {
            while shards
                .shards
                .iter()
                .any(|p| p.shared.budget.snapshot().1 != 0)
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("retired setup capacity must be reclaimed");
        assert!(
            shards
                .reserve(Demand::connection(&connection(8, 64)))
                .is_ok()
        );
    }

    #[tokio::test]
    async fn failed_new_shard_does_not_hide_existing_capacity() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let pollers = DevicePollers::default();
        let config = PollerConfig {
            cq_len: 63,
            read_limit: 1,
            spin_us: 0,
            dispatch_workers: 1,
            dispatch_spin_us: 0,
        };
        let connection = RdmaConnectionConfig {
            recv_queue_len: 2,
            max_msg_size: 1024,
            max_body_bytes: 0,
            traffic_class: 0,
            qp: RdmaQueuePairConfig::default(),
        };
        let (first, a) = pollers.reserve(device, config, 2, &connection).unwrap();
        // Bypass public config validation to deterministically fail only the new
        // CQ creation; the existing shard can still satisfy this reservation.
        let (second, b) = pollers
            .reserve(
                device,
                PollerConfig {
                    cq_len: 0,
                    ..config
                },
                2,
                &connection,
            )
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(pollers.report().len(), 1);
        assert_eq!(pollers.report()[0].connections, 2);
        drop((a, b));
    }

    /// The test controls CQ consumption itself so it can stop a registrar after
    /// posting but before publication, without racing an independently running loop.
    fn manual_poller(context: &Arc<ruapc_rdma::Context>) -> (DevicePoller, PollLoop) {
        let channel = CompChannel::create(context).unwrap();
        let cq = CompletionQueue::create(context, 16, Some(&channel)).unwrap();
        let (wake_tx, wake_rx) = UnixStream::pair().unwrap();
        wake_tx.set_nonblocking(true).unwrap();
        wake_rx.set_nonblocking(true).unwrap();
        let shared = Arc::new(PollerShared {
            budget: CqBudget::new(cq.capacity(), 1),
            waker: PollerWaker::new(wake_tx),
        });
        let inbox = Arc::new(RegistrationInbox::default());
        let poller = DevicePoller {
            cq: cq.clone(),
            shared: shared.clone(),
            inbox: inbox.clone(),
            thread: None,
            cq_capacity: cq.capacity(),
        };
        let poll_loop = PollLoop {
            cq,
            comp_channel: channel,
            wake_rx,
            shared,
            inbox,
            dispatcher: Dispatcher::start(1, Duration::ZERO),
            spin: Duration::ZERO,
            conns: HashMap::default(),
            dirty_qps: Vec::new(),
            watched: Vec::new(),
            drain: CqDrain::default(),
            woken_qps: Vec::new(),
            unack_cq_events: 0,
        };
        (poller, poll_loop)
    }

    #[tokio::test]
    async fn reservation_outlives_the_registration_inbox() {
        let device = open_rdma_device();
        let (poller, poll_loop) = manual_poller(device.context());
        let inbox = Arc::downgrade(&poller.inbox);
        let shared = Arc::downgrade(&poller.shared);
        let reservation = poller
            .reserve(Demand::connection(&RdmaConnectionConfig {
                recv_queue_len: 2,
                max_msg_size: 1024,
                max_body_bytes: 0,
                traffic_class: 0,
                qp: RdmaQueuePairConfig::default(),
            }))
            .unwrap();

        drop((poller, poll_loop));
        assert!(inbox.upgrade().is_none());
        let shared = shared.upgrade().expect("reservation keeps its CQ budget");
        assert!(shared.budget.take_retired().is_empty());
        drop(reservation);
        assert!(!shared.budget.take_retired().is_empty());
    }

    /// An admitted QP with no posted WRs lets maintenance tests control software
    /// credits without inventing CQEs or requiring a connected peer.
    fn register_idle_socket(
        poller: &DevicePoller,
        device: &RdmaDevice,
        buffer_pool: &Arc<BufferPool>,
        state: &Arc<State>,
    ) -> Arc<RdmaSocket> {
        register_idle_socket_with_read_permits(
            poller,
            device,
            buffer_pool,
            state,
            Arc::new(tokio::sync::Semaphore::new(1)),
        )
    }

    fn register_idle_socket_with_read_permits(
        poller: &DevicePoller,
        device: &RdmaDevice,
        buffer_pool: &Arc<BufferPool>,
        state: &Arc<State>,
        read_permits: Arc<tokio::sync::Semaphore>,
    ) -> Arc<RdmaSocket> {
        register_socket_with_config(
            poller,
            device,
            buffer_pool,
            state,
            read_permits,
            SocketTestConfig::default(),
        )
    }

    struct SocketTestConfig {
        session: Arc<crate::rdma::RdmaSession>,
        send_sge: u32,
        capacity: usize,
        terminal_buffer: Option<Buffer>,
        window: u32,
        aggregate: bool,
        progress: Activity,
        read_timeout: Option<Duration>,
    }

    impl Default for SocketTestConfig {
        fn default() -> Self {
            Self {
                session: crate::rdma::RdmaSession::isolated(),
                send_sge: 1,
                capacity: 4,
                terminal_buffer: None,
                window: 1,
                aggregate: false,
                progress: Default::default(),
                read_timeout: None,
            }
        }
    }

    fn register_socket_with_config(
        poller: &DevicePoller,
        device: &RdmaDevice,
        buffer_pool: &Arc<BufferPool>,
        state: &Arc<State>,
        read_permits: Arc<tokio::sync::Semaphore>,
        pending: SocketTestConfig,
    ) -> Arc<RdmaSocket> {
        let connection = RdmaConnectionConfig {
            recv_queue_len: pending.window * 2,
            max_msg_size: 1024,
            max_body_bytes: 0,
            traffic_class: 0,
            qp: RdmaQueuePairConfig {
                max_send_wr: 4,
                max_recv_wr: 4,
                max_send_sge: pending.send_sge,
                max_recv_sge: 1,
                max_inline_data: 0,
            },
        };
        let reservation = poller.reserve(Demand::connection(&connection)).unwrap();
        let mut attrs = ruapc_rdma::ibv_qp_init_attr {
            qp_type: ruapc_rdma::ibv_qp_type::IBV_QPT_RC,
            cap: ruapc_rdma::ibv_qp_cap {
                max_send_wr: 4,
                max_recv_wr: 4,
                max_send_sge: pending.send_sge,
                max_recv_sge: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let qp = QueuePair::create(device.pd(), poller.cq(), &mut attrs, device.index()).unwrap();
        let nic = RdmaNicInfo {
            device: device.info().name.clone(),
            port_num: device.info().ports[0].port_num,
            gid_index: 0,
            ip: None,
        };
        let (pending_sender, pending_receiver) = tokio::sync::mpsc::channel(pending.capacity);
        let socket = RdmaSocket::new(
            reservation.bind(qp),
            buffer_pool.clone(),
            pending_sender,
            RdmaSocketConfig {
                remote_domain: 1,
                remote_bandwidth_bps: None,
                accepted_id: None,
                failure: None,
                session: pending.session,
                max_msg_size: 1024,
                max_body_bytes: 0,
                max_inflight_large_bytes: 128 << 20,
                send_window: pending.window,
                path: RdmaPathInfo {
                    local: nic.clone(),
                    remote: nic.clone(),
                    same_connectivity_domain: true,
                },
                read_timeout: pending.read_timeout,
                read_permits,
                bandwidth_limiter: Arc::new(RdmaBandwidthLimiter::new(
                    nic.device,
                    nic.port_num,
                    0,
                    Duration::ZERO,
                    Duration::ZERO,
                )),
                sq_read_cap: 2,
                progress: pending.progress,
            },
        );
        poller
            .register(
                RegisterConn {
                    terminal_buffer: pending.terminal_buffer,
                    socket: socket.clone(),
                    state: state.clone(),
                    pending_receiver,
                    recv_submitted: 0,
                    recv_buf_size: 1024,
                    send_window: pending.window,
                    msg_aggregation: pending.aggregate,
                    supervisor_guard: TaskSupervisor::create().start_async_task(),
                    ring_reservation: RingReservation::add(&Arc::new(AtomicUsize::new(0)), 0).0,
                    conn_count_guard: ConnCountGuard::acquire(
                        &Arc::new(vec![AtomicUsize::new(0)]),
                        0,
                    ),
                },
                || Ok(()),
            )
            .unwrap();
        socket
    }

    fn connect_read_pair(device: &RdmaDevice, first: &QueuePair, second: &QueuePair) {
        let info = device.info();
        let port = info.ports.iter().find(|p| p.is_usable()).unwrap();
        let gid = port
            .gids
            .iter()
            .find(|g| g.gid_type == ruapc_rdma::GidType::RoCEv2)
            .or_else(|| port.gids.first())
            .unwrap();
        let config = |remote: &QueuePair| ruapc_rdma::QpConnectionConfig {
            local_port_num: port.port_num,
            local_gid_index: gid.index,
            pkey_index: 0,
            link_layer: port.port_attr.link_layer,
            path_mtu: port.port_attr.active_mtu,
            remote_qp_num: remote.qp_num(),
            remote_gid: gid.gid,
            remote_lid: port.port_attr.lid,
            local_psn: 7,
            remote_psn: 7,
            max_rd_atomic: 1,
            max_dest_rd_atomic: 1,
            traffic_class: 0,
            ack_timeout: ruapc_rdma::QpConnectionConfig::DEFAULT_ACK_TIMEOUT,
            retry_count: ruapc_rdma::QpConnectionConfig::DEFAULT_RETRY_COUNT,
        };
        first.connect(&config(second)).unwrap();
        second.connect(&config(first)).unwrap();
    }

    #[tokio::test]
    async fn registrar_slots_match_each_devices_protection_domain() {
        // Two opens of one NIC give independent PDs without requiring two NICs.
        // A swapped registrar order or a hard-coded zero slot fails in hardware.
        let devices = [
            RdmaDevice::new(0, open_rdma_device()),
            RdmaDevice::new(1, open_rdma_device()),
        ];
        assert!(!Arc::ptr_eq(devices[0].pd(), devices[1].pd()));
        let pool = BufferPool::new(devices.iter().map(|device| device.registrar()).collect());

        for (index, device) in devices.iter().enumerate() {
            assert_eq!(device.index(), index);
            let cq = ruapc_rdma::CompletionQueue::create(device.context(), 16, None).unwrap();
            let create_qp = || {
                QueuePair::create(
                    device.pd(),
                    &cq,
                    &mut ruapc_rdma::ibv_qp_init_attr {
                        qp_type: ruapc_rdma::ibv_qp_type::IBV_QPT_RC,
                        cap: ruapc_rdma::ibv_qp_cap {
                            max_send_wr: 4,
                            max_recv_wr: 4,
                            max_send_sge: 1,
                            max_recv_sge: 1,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    device.index(),
                )
                .unwrap()
            };
            let sender = create_qp();
            let receiver = create_qp();
            connect_read_pair(device, &sender, &receiver);

            let mut sent = pool.allocate(64).unwrap();
            sent.set_len(64);
            sent.fill(0x5a + index as u8);
            assert!(sent.memory_key(devices.len()).is_err());
            receiver.recv(pool.allocate(64).unwrap()).unwrap();
            sender
                .send_signaled(sent, ruapc_rdma::ibv_send_flags::IBV_SEND_SIGNALED)
                .unwrap();

            let mut send_cursor = ruapc_rdma::CompletionCursor::default();
            let mut recv_cursor = ruapc_rdma::CompletionCursor::default();
            let mut batch = CompletionBatch::<2>::new();
            tokio::time::timeout(Duration::from_secs(5), async {
                let mut received = false;
                let mut sent = false;
                while !received || !sent {
                    for completion in cq.poll_batch(&mut batch).unwrap() {
                        assert!(completion.info().succ(), "registration slot {index}");
                        if completion.qp_num() == receiver.qp_num() {
                            let completed =
                                receiver.complete(completion, &mut recv_cursor).unwrap();
                            assert_eq!(completed.wc.byte_len, 64);
                            let mut buffer = completed.buffer.unwrap().into_single().unwrap();
                            buffer.set_len(completed.wc.byte_len as usize);
                            assert_eq!(&buffer[..], &[0x5a + index as u8; 64]);
                            received = true;
                        } else {
                            assert_eq!(completion.qp_num(), sender.qp_num());
                            sender.complete(completion, &mut send_cursor).unwrap();
                            sent = true;
                        }
                    }
                    if !received || !sent {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            })
            .await
            .expect("both PDs must accept their pool registration keys");
        }
    }

    /// Consume exactly one authentic READ completion, leaving later CQEs untouched.
    async fn complete_one_read(poller: &DevicePoller, poll_loop: &mut PollLoop) {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut storage = CompletionBatch::<1>::new();
            loop {
                if let Some(completion) = poller.cq().poll_batch(&mut storage).unwrap().next() {
                    assert!(completion.info().succ());
                    assert!(completion.info().is_read());
                    poll_loop.dispatch(completion, &mut Vec::new());
                    // Maintenance normally returns the drain's READ permits.
                    for conn in poll_loop.conns.values_mut() {
                        conn.return_read_credits();
                    }
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("READ must complete on the connected QP");
    }

    #[tokio::test]
    async fn successful_receive_queued_before_close_is_not_reposted() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let socket = register_idle_socket(&poller, device, &pool, &state);
        let peer = register_idle_socket(&poller, device, &pool, &state);
        connect_read_pair(device, socket.qp(), peer.qp());
        assert!(poll_loop.drain_incoming(false));
        socket.qp().recv(pool.allocate(64).unwrap()).unwrap();
        poll_loop
            .conns
            .get_mut(&socket.qp_num())
            .unwrap()
            .flow
            .receive_posted();
        let mut message = pool.allocate(64).unwrap();
        message.set_len(64);
        message.fill(0x5a);
        peer.qp()
            .send_signaled(message, ruapc_rdma::ibv_send_flags::IBV_SEND_SIGNALED)
            .unwrap();

        let cq = poller.cq().clone();
        let mut storage = CompletionBatch::<1>::new();
        let mut batch = DispatchBatch::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(completion) = cq.poll_batch(&mut storage).unwrap().next() {
                    assert!(completion.info().succ());
                    if completion.info().is_recv() {
                        assert_eq!(completion.qp_num(), socket.qp_num());
                        // The provider has completed a receive, but shutdown wins
                        // before the poller consumes its CQ-issued proof. An ERR
                        // transition must not be followed by a new receive post.
                        socket.set_error();
                        poll_loop.dispatch(completion, &mut batch);
                        break;
                    }
                    poll_loop.dispatch(completion, &mut batch);
                } else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        })
        .await
        .expect("the connected peer must produce a successful receive");

        let conn = poll_loop.conns.get_mut(&socket.qp_num()).unwrap();
        assert!(
            conn.flow.flushed(),
            "a successful CQE consumed after closure must not replenish the receive ring"
        );
        assert!(
            batch.is_empty(),
            "closed connections must not dispatch messages"
        );
        assert!(
            !conn.ready_to_remove(),
            "even an empty backlog must be handed off before removal"
        );
        conn.update_flow_control().unwrap();
        assert!(conn.ready_to_remove());
        poll_loop.maintain_connections(Instant::now(), false, false);
        assert!(!poll_loop.conns.contains_key(&socket.qp_num()));
        poll_loop.shutdown_cleanup();
    }

    #[tokio::test]
    async fn close_between_receive_health_check_and_post_is_flushed_by_poller() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let socket = register_idle_socket(&poller, device, &pool, &state);
        let peer = register_idle_socket(&poller, device, &pool, &state);
        connect_read_pair(device, socket.qp(), peer.qp());
        assert!(poll_loop.drain_incoming(false));
        fill_blocked_send_stages(&mut poll_loop, &socket, &pool);

        // Reproduce the interleaving without a timing-dependent race: the poller
        // has checked health when another task requests closure. Its in-progress
        // receive post must still precede the provider's ERR transition.
        assert!(socket.state.is_ok());
        socket.set_error();
        assert!(
            !poll_loop.conns[&socket.qp_num()].ready_to_remove(),
            "software closure cannot remove the QP before requesting its provider flush"
        );
        socket.qp().recv(pool.allocate(64).unwrap()).unwrap();
        let conn = poll_loop.conns.get_mut(&socket.qp_num()).unwrap();
        conn.flow.receive_posted();
        assert!(!conn.ready_to_remove());
        assert!(!socket.pending_sender.is_closed());
        conn.update_flow_control().unwrap();
        assert!(socket.pending_sender.is_closed());
        assert!(conn.staged_for_test().is_none());

        // A second wake before the flush CQE can neither reclaim the
        // transferred queues nor settle the outstanding receive.
        socket.set_error();
        conn.drain_pending();
        conn.update_flow_control().unwrap();
        assert!(conn.staged_for_test().is_none());
        assert!(
            !conn.ready_to_remove(),
            "the posted receive still needs its CQE"
        );

        let cq = poller.cq().clone();
        let mut storage = CompletionBatch::<1>::new();
        let mut batch = DispatchBatch::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(completion) = cq.poll_batch(&mut storage).unwrap().next() {
                    assert_eq!(completion.qp_num(), socket.qp_num());
                    assert!(completion.info().is_recv());
                    assert_eq!(
                        completion.info().status,
                        ruapc_rdma::ibv_wc_status::IBV_WC_WR_FLUSH_ERR
                    );
                    poll_loop.dispatch(completion, &mut batch);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("poller closure must flush the receive admitted before its ERR transition");

        let conn = poll_loop.conns.get_mut(&socket.qp_num()).unwrap();
        assert!(conn.flow.flushed());
        assert!(conn.ready_to_remove());
        assert!(batch.is_empty());
        poll_loop.maintain_connections(Instant::now(), false, false);
        assert!(!poll_loop.conns.contains_key(&socket.qp_num()));
        poll_loop.shutdown_cleanup();
    }

    #[tokio::test]
    async fn read_deadlines_bound_first_nic_admission_and_restore_unposted_targets() {
        use crate::remote_memory::{CopyOp, WriteTarget};
        use ruapc_memory::RemoteSpace;

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let short = Duration::from_millis(50);
        for (read_timeout, parent_remaining, expected) in [
            (Some(short), None, ErrorKind::RdmaReadTimeout),
            (
                Some(Duration::from_secs(5)),
                Some(short),
                ErrorKind::Timeout,
            ),
            (None, Some(short), ErrorKind::Timeout),
        ] {
            let (poller, mut poll_loop) = manual_poller(device.context());
            let permits = Arc::new(tokio::sync::Semaphore::new(1));
            let socket = register_socket_with_config(
                &poller,
                device,
                &pool,
                &state,
                permits.clone(),
                SocketTestConfig {
                    read_timeout,
                    ..Default::default()
                },
            );
            let peer = register_idle_socket_with_read_permits(
                &poller,
                device,
                &pool,
                &state,
                permits.clone(),
            );
            connect_read_pair(device, socket.qp(), peer.qp());
            assert!(poll_loop.drain_incoming(false));
            let mut source = pool.allocate(64).unwrap();
            source.set_len(64);
            source.fill(0x5a);
            let regions = [source.remote_buffer_info(device.index()).unwrap()];
            let remote = RemoteSpace::new(&regions).unwrap();
            let ops = [CopyOp::new(0, 0, 64)];
            let mut other_destination = pool.allocate(64).unwrap();
            other_destination.set_len(64);
            let other_target = WriteTarget::new(BufferSet::new(vec![other_destination]));
            let validated = CopyBatch::new(&ops).unwrap();
            let mut other_read =
                Box::pin(peer.read_into_target(&remote, &validated, other_target, None));
            assert!(futures_util::poll!(&mut other_read).is_pending());
            assert_eq!(peer.qp().pending_read_count(), 1);

            let mut destination = pool.allocate(64).unwrap();
            destination.set_len(64);
            destination.fill(0xa5);
            let target = WriteTarget::new(BufferSet::new(vec![destination]));
            let mut read = Box::pin(socket.read_into_target(
                &remote,
                &validated,
                target.clone(),
                parent_remaining.map(|remaining| Instant::now() + remaining),
            ));
            assert!(futures_util::poll!(&mut read).is_pending());
            assert_eq!(socket.qp().pending_read_count(), 0);
            assert_eq!(permits.available_permits(), 0);

            // No completion or housekeeping pass runs: a batch waiting for its
            // first NIC permit has not entered the QP's READ ledger yet.
            let error = tokio::time::timeout(Duration::from_secs(2), read)
                .await
                .expect("READ admission must honor its own and the parent's deadline")
                .unwrap_err();
            assert_eq!(error.kind, expected);
            assert!(
                socket.state.is_ok(),
                "unposted expiry must not close the QP"
            );
            assert_eq!(socket.qp().pending_read_count(), 0);
            let returned = target.seal(None).await.unwrap();
            assert_eq!(returned[0].as_slice(), &[0xa5; 64]);
            assert_eq!(permits.available_permits(), 0);
            assert_eq!(peer.qp().pending_read_count(), 1);

            drop(other_read);
            poll_loop.shutdown_cleanup();
            drop(socket);
            assert_eq!(permits.available_permits(), 0);
            drop(peer);
            assert_eq!(permits.available_permits(), 1);
            drop(source);
        }
    }

    #[tokio::test]
    async fn read_deadlines_bound_partial_posting_without_releasing_dma() {
        use crate::remote_memory::{CopyOp, WriteTarget};
        use ruapc_memory::RemoteSpace;

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let short = Duration::from_millis(500);
        for (read_timeout, parent_remaining, expected) in [
            (Some(short), None, ErrorKind::RdmaReadTimeout),
            (
                Some(Duration::from_secs(5)),
                Some(short),
                ErrorKind::Timeout,
            ),
        ] {
            let (poller, mut poll_loop) = manual_poller(device.context());
            let permits = Arc::new(tokio::sync::Semaphore::new(2));
            let socket = register_socket_with_config(
                &poller,
                device,
                &pool,
                &state,
                permits.clone(),
                SocketTestConfig {
                    read_timeout,
                    ..Default::default()
                },
            );
            let peer = register_idle_socket_with_read_permits(
                &poller,
                device,
                &pool,
                &state,
                permits.clone(),
            );
            connect_read_pair(device, socket.qp(), peer.qp());
            assert!(poll_loop.drain_incoming(false));
            let mut source = pool.allocate(192).unwrap();
            source.set_len(192);
            source.fill(0x5a);
            let regions = [source.remote_buffer_info(device.index()).unwrap()];
            let remote = RemoteSpace::new(&regions).unwrap();
            let ops = [
                CopyOp::new(0, 0, 64),
                CopyOp::new(64, 64, 64),
                CopyOp::new(128, 128, 64),
            ];
            // A separate destination pool lets the test observe DMA ownership
            // independently of the socket's pool and the remote source.
            let destination_pool = ruapc_bufpool::BufferPoolBuilder::new(
                devices.iter().map(|device| device.registrar()).collect(),
            )
            .build();
            let destination_lifetime = Arc::downgrade(&destination_pool);
            let mut destination = destination_pool.allocate(192).unwrap();
            destination.set_len(192);
            let target = WriteTarget::new(BufferSet::new(vec![destination]));
            drop(destination_pool);
            let validated = CopyBatch::new(&ops).unwrap();
            let mut read = Box::pin(socket.read_into_target(
                &remote,
                &validated,
                target.clone(),
                parent_remaining.map(|remaining| Instant::now() + remaining),
            ));
            assert!(futures_util::poll!(&mut read).is_pending());
            assert_eq!(socket.qp().pending_read_count(), 2);

            let mut other_destination = pool.allocate(64).unwrap();
            other_destination.set_len(64);
            let other_target = WriteTarget::new(BufferSet::new(vec![other_destination]));
            let other_ops = [CopyOp::new(0, 0, 64)];
            let other_validated = CopyBatch::new(&other_ops).unwrap();
            let mut other_read =
                Box::pin(peer.read_into_target(&remote, &other_validated, other_target, None));
            assert!(futures_util::poll!(&mut other_read).is_pending());
            assert_eq!(peer.qp().pending_read_count(), 0);

            // The first completion gives SQ capacity back to this batch, but
            // its NIC permit goes to the other QP already waiting in the FIFO.
            complete_one_read(&poller, &mut poll_loop).await;
            assert!(futures_util::poll!(&mut other_read).is_pending());
            assert_eq!(peer.qp().pending_read_count(), 1);
            assert!(futures_util::poll!(&mut read).is_pending());
            assert_eq!(socket.qp().pending_read_count(), 1);
            assert_eq!(permits.available_permits(), 0);

            let error = tokio::time::timeout(Duration::from_secs(2), read)
                .await
                .expect("partial posting must stop waiting for NIC capacity at its deadline")
                .unwrap_err();
            assert_eq!(error.kind, expected);
            assert!(socket.state.is_ok());
            assert_eq!(socket.qp().pending_read_count(), 1);
            assert_eq!(permits.available_permits(), 0);
            assert!(target.seal(None).await.is_none());
            assert!(destination_lifetime.upgrade().is_some());

            // Admission expiry alone does not prove this QP is faulty. Its
            // outstanding prefix is still subject to the poller's hard watchdog.
            poll_loop.maintain_connections(Instant::now() + Duration::from_secs(10), true, false);
            assert!(!socket.state.is_ok());
            assert_eq!(socket.qp().pending_read_count(), 1);
            assert_eq!(permits.available_permits(), 0);

            drop(other_read);
            poll_loop.shutdown_cleanup();
            assert!(destination_lifetime.upgrade().is_some());
            assert_eq!(permits.available_permits(), 0);
            drop(socket);
            assert!(destination_lifetime.upgrade().is_none());
            assert_eq!(permits.available_permits(), 1);
            drop(peer);
            assert_eq!(permits.available_permits(), 2);
            drop(source);
        }
    }

    #[tokio::test]
    async fn parent_read_completion_deadline_preserves_the_hard_watchdog() {
        completion_watchdog_survives_waiter(false).await;
    }

    #[tokio::test]
    async fn cancelled_read_completion_preserves_the_hard_watchdog() {
        completion_watchdog_survives_waiter(true).await;
    }

    async fn completion_watchdog_survives_waiter(cancel_receiver: bool) {
        use crate::remote_memory::{CopyOp, WriteTarget};
        use ruapc_memory::RemoteSpace;

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let socket = register_socket_with_config(
            &poller,
            device,
            &pool,
            &state,
            permits.clone(),
            SocketTestConfig {
                read_timeout: Some(Duration::from_secs(1)),
                ..Default::default()
            },
        );
        let peer =
            register_idle_socket_with_read_permits(&poller, device, &pool, &state, permits.clone());
        connect_read_pair(device, socket.qp(), peer.qp());
        assert!(poll_loop.drain_incoming(false));
        let mut source = pool.allocate(64).unwrap();
        source.set_len(64);
        let regions = [source.remote_buffer_info(device.index()).unwrap()];
        let remote = RemoteSpace::new(&regions).unwrap();
        let mut destination = pool.allocate(64).unwrap();
        destination.set_len(64);
        let target = WriteTarget::new(BufferSet::new(vec![destination]));
        let ops = [CopyOp::new(0, 0, 64)];
        let validated = CopyBatch::new(&ops).unwrap();
        // An expired absolute request deadline cannot post even when both
        // resources are immediately available, and leaves the target reusable.
        let error = socket
            .read_into_target(&remote, &validated, target.clone(), Some(Instant::now()))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert_eq!(socket.qp().pending_read_count(), 0);
        assert_eq!(permits.available_permits(), 1);
        let mut read = Box::pin(socket.read_into_target(
            &remote,
            &validated,
            target.clone(),
            Some(Instant::now() + Duration::from_millis(50)),
        ));
        assert!(futures_util::poll!(&mut read).is_pending());
        assert_eq!(socket.qp().pending_read_count(), 1);
        let now = Instant::now();
        if cancel_receiver {
            drop(read);
        } else {
            poll_loop.maintain_connections(now + Duration::from_millis(100), true, false);
            let error = tokio::time::timeout(Duration::from_secs(1), read)
                .await
                .expect("the parent deadline must settle an already-posted batch")
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::Timeout);
        }
        assert!(socket.state.is_ok());
        assert_eq!(socket.qp().pending_read_count(), 1);
        assert_eq!(permits.available_permits(), 0);
        assert!(target.seal(None).await.is_none());

        // Taking the receiver at the parent deadline must not disable the
        // independent watchdog for READs still owned by this QP.
        poll_loop.maintain_connections(now + Duration::from_secs(2), true, false);
        assert!(!socket.state.is_ok());
        assert_eq!(socket.qp().pending_read_count(), 1);
        assert_eq!(permits.available_permits(), 0);
        poll_loop.shutdown_cleanup();
        drop(socket);
        assert_eq!(permits.available_permits(), 1);
        drop(peer);
        drop(source);
    }

    #[tokio::test]
    async fn stalled_read_keeps_its_dma_hold_even_if_woken_before_registration() {
        use crate::remote_memory::{CopyOp, WriteTarget};
        use ruapc_memory::RemoteSpace;

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = BufferPool::new(devices.iter().map(|device| device.registrar()).collect());
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(2));
        let probe = crate::rdma::RdmaProbeConfig {
            interval_ms: 0,
            ..Default::default()
        };
        let timeout = Duration::from_millis(probe.stall_timeout_ms.into());
        let socket = register_socket_with_config(
            &poller,
            device,
            &pool,
            &state,
            permits.clone(),
            SocketTestConfig {
                progress: Activity::new(&probe),
                ..Default::default()
            },
        );
        // Scale link speed to get multi-ms serialization with tiny
        // buffers. The CQEs and permit returns use real verbs.
        socket.bandwidth_limiter.set_link_bps(Some(1_000_000));
        let peer = register_idle_socket(&poller, device, &pool, &state);
        connect_read_pair(device, socket.qp(), peer.qp());
        crate::rdma::RdmaSession::attach(&socket).unwrap();
        socket.mark_active();
        let mut source = pool.allocate(64).unwrap();
        source.set_len(64);
        source.fill(0x5a);
        let regions = [source.remote_buffer_info(device.index()).unwrap()];
        let remote = RemoteSpace::new(&regions).unwrap();
        let target = |len| {
            let mut destination = pool.allocate(len).unwrap();
            destination.set_len(len);
            WriteTarget::new(BufferSet::new(vec![destination]))
        };
        let first = target(64);
        let second = target(48);
        let ops = [CopyOp::new(0, 0, 64)];
        let validated = CopyBatch::new(&ops).unwrap();
        let mut read = Box::pin(socket.read_into_target(&remote, &validated, first.clone(), None));
        assert!(futures_util::poll!(&mut read).is_pending());

        // Delay delivery of the authentic CQE. Consume the notification
        // while the connecting socket is still in the registration inbox.
        poll_loop.drain_woken_connections();
        assert!(poll_loop.watched.is_empty());
        assert!(poll_loop.drain_incoming(false));
        assert_eq!(poll_loop.watched.len(), 1);
        let now = Instant::now();
        poll_loop.check_progress(now);
        assert!(!socket.state.is_suspect());
        let ops = [CopyOp::new(0, 0, 48)];
        let validated = CopyBatch::new(&ops).unwrap();
        let mut smaller =
            Box::pin(socket.read_into_target(&remote, &validated, second.clone(), None));
        assert!(futures_util::poll!(&mut smaller).is_pending());
        poll_loop.check_progress(now + timeout);
        assert!(!socket.state.is_suspect());
        assert_eq!(socket.largest_in_flight_read(), 64);
        complete_one_read(&poller, &mut poll_loop).await;
        read.await.unwrap();
        assert_eq!(&first.seal(None).await.unwrap()[0][..], &source[..]);

        // Change the link speed while the second plan is outstanding.
        // Six ms without progress exceeds the original 3 + 0.384 ms
        // budget but still fits the updated 3 + 3.84 ms budget.
        assert_eq!(socket.largest_in_flight_read(), 48);
        poll_loop.check_progress(now + 2 * timeout);
        socket.bandwidth_limiter.set_link_bps(Some(100_000));
        for n in 3..=4 {
            poll_loop.check_progress(now + n * timeout);
            assert!(!socket.state.is_suspect());
        }
        poll_loop.check_progress(now + 5 * timeout);
        assert!(socket.state.is_stalled());
        assert!(socket.state.is_ok());
        assert_eq!(permits.available_permits(), 1);
        assert_eq!(socket.qp().pending_read_count(), 1);
        assert_eq!(socket.state.verification_epoch(), None);
        assert!(futures_util::poll!(&mut smaller).is_pending());

        complete_one_read(&poller, &mut poll_loop).await;
        smaller.await.unwrap();
        assert_eq!(permits.available_permits(), 2);
        assert_eq!(socket.largest_in_flight_read(), 0);
        assert_eq!(&second.seal(None).await.unwrap()[0][..], &source[..48]);
        poll_loop.check_progress(now + 6 * timeout);
        assert!(socket.state.is_stalled());
        poll_loop.check_progress(now + 7 * timeout);
        assert!(!socket.state.is_suspect());
        poll_loop.check_progress(now + 8 * timeout);
        assert!(poll_loop.watched.is_empty());
        poll_loop.shutdown_cleanup();
    }

    #[tokio::test]
    async fn closing_a_posted_read_without_a_watchdog_wakes_before_any_completion() {
        use crate::remote_memory::{CopyOp, WriteTarget};
        use ruapc_memory::RemoteSpace;

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let socket =
            register_idle_socket_with_read_permits(&poller, device, &pool, &state, permits.clone());
        let peer =
            register_idle_socket_with_read_permits(&poller, device, &pool, &state, permits.clone());
        connect_read_pair(device, socket.qp(), peer.qp());
        assert!(poll_loop.drain_incoming(false));
        let mut source = pool.allocate(64).unwrap();
        source.set_len(64);
        let regions = [source.remote_buffer_info(device.index()).unwrap()];
        let remote = RemoteSpace::new(&regions).unwrap();
        let destination_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let destination_lifetime = Arc::downgrade(&destination_pool);
        let mut destination = destination_pool.allocate(64).unwrap();
        destination.set_len(64);
        let target = WriteTarget::new(BufferSet::new(vec![destination]));
        drop(destination_pool);
        let ops = [CopyOp::new(0, 0, 64)];
        let validated = CopyBatch::new(&ops).unwrap();
        let mut read = Box::pin(socket.read_into_target(&remote, &validated, target.clone(), None));
        assert!(futures_util::poll!(&mut read).is_pending());
        assert_eq!(socket.qp().pending_read_count(), 1);
        socket.set_error();
        let error = tokio::time::timeout(Duration::from_secs(1), read)
            .await
            .expect("closing a QP must wake its READ even with read_timeout_ms = 0")
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert_eq!(socket.qp().pending_read_count(), 1);
        assert_eq!(permits.available_permits(), 0);
        assert!(target.seal(None).await.is_none());
        assert!(destination_lifetime.upgrade().is_some());
        poll_loop.shutdown_cleanup();
        assert!(destination_lifetime.upgrade().is_some());
        drop(socket);
        assert!(destination_lifetime.upgrade().is_none());
        assert_eq!(permits.available_permits(), 1);
        drop(peer);
        drop(source);
    }

    #[tokio::test]
    async fn shutdown_returns_unpolled_read_credits_only_after_qp_destruction() {
        use crate::remote_memory::{CopyOp, WriteTarget};
        use ruapc_memory::RemoteSpace;
        use std::task::{Context, Wake, Waker};

        // Observe recovery at the instant a NIC permit is returned. Checking
        // only after drop(socket) would miss a refund before QP destruction.
        struct RefundProbe {
            target: Arc<WriteTarget>,
            recovered: AtomicBool,
        }
        impl Wake for RefundProbe {
            fn wake(self: Arc<Self>) {
                self.recovered
                    .store(self.target.seal_now().is_some(), Ordering::Release);
            }
        }

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();

        // Exercise an unpublished connection, an ordinary registered connection,
        // a partially completed batch, and fully completed work (no double refund).
        for (completed, incoming) in [(0, true), (0, false), (1, false), (2, false)] {
            let (poller, mut poll_loop) = manual_poller(device.context());
            let permits = Arc::new(tokio::sync::Semaphore::new(1));
            let socket = register_idle_socket_with_read_permits(
                &poller,
                device,
                &pool,
                &state,
                permits.clone(),
            );
            let peer = register_idle_socket_with_read_permits(
                &poller,
                device,
                &pool,
                &state,
                permits.clone(),
            );
            connect_read_pair(device, socket.qp(), peer.qp());
            if !incoming {
                assert!(poll_loop.drain_incoming(false));
            }
            let mut source = pool.allocate(128).unwrap();
            source.set_len(128);
            source.fill(0x5a);
            let regions = [source.remote_buffer_info(device.index()).unwrap()];
            let remote = RemoteSpace::new(&regions).unwrap();
            let mut destination = pool.allocate(128).unwrap();
            destination.set_len(128);
            let target = WriteTarget::new(BufferSet::new(vec![destination]));
            let ops = [CopyOp::new(0, 0, 64), CopyOp::new(64, 64, 64)];
            let validated = CopyBatch::new(&ops).unwrap();
            let mut read =
                Box::pin(socket.read_into_target(&remote, &validated, target.clone(), None));
            assert!(futures_util::poll!(&mut read).is_pending());
            assert_eq!(socket.qp().pending_read_count(), 1);
            assert_eq!(permits.available_permits(), 0);

            for count in 0..completed {
                complete_one_read(&poller, &mut poll_loop).await;
                assert_eq!(socket.qp().pending_read_count(), 0);
                if count == 0 {
                    // The second WR was waiting for the NIC credit returned by
                    // the first CQE. The semaphore has assigned that credit to
                    // its waiter already, before the future is polled again.
                    assert_eq!(permits.available_permits(), 0);
                    assert!(futures_util::poll!(&mut read).is_pending());
                    assert_eq!(socket.qp().pending_read_count(), 1);
                    assert_eq!(permits.available_permits(), 0);
                } else {
                    assert_eq!(permits.available_permits(), 1);
                }
            }
            if completed == 2 {
                tokio::time::timeout(Duration::from_secs(1), read)
                    .await
                    .expect("processed READ completions must settle their waiter")
                    .unwrap();
                let buffers = target.seal(None).await.unwrap();
                assert_eq!(&buffers[0][..], &source[..]);
            } else {
                poll_loop.shutdown_cleanup();
                let error = tokio::time::timeout(Duration::from_secs(1), read)
                    .await
                    .expect("shutdown must settle the READ waiter")
                    .unwrap_err();
                assert_eq!(error.kind, ErrorKind::ConnectionClosed);
                assert_eq!(socket.qp().pending_read_count(), 1);
                assert_eq!(
                    permits.available_permits(),
                    0,
                    "failing the waiter cannot end DMA"
                );
            }
            poll_loop.shutdown_cleanup();
            assert!(socket.read_credits().is_closed());
            assert!(peer.read_credits().is_closed());
            if completed == 2 {
                drop(socket);
            } else {
                let probe = Arc::new(RefundProbe {
                    target,
                    recovered: AtomicBool::new(false),
                });
                let waker = Waker::from(probe.clone());
                let mut refund = std::pin::pin!(permits.acquire());
                assert!(
                    refund
                        .as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                drop(socket);
                assert!(
                    probe.recovered.load(Ordering::Acquire),
                    "READ destinations must be recoverable before reusing NIC credit"
                );
            }
            assert_eq!(
                permits.available_permits(),
                1,
                "QP destruction must refund only remaining READs"
            );
            drop(peer);
            assert_eq!(permits.available_permits(), 1);
            // The remote source outlives both provider QPs, including unpolled READs.
            drop(source);
        }
    }

    #[tokio::test]
    async fn shutdown_moves_registered_and_inbox_requests_only_to_a_surviving_cq() {
        use std::task::{Context, Wake, Waker};

        // Observe ingress closure synchronously. Waiting for the spawned
        // recovery tasks alone would hide a handoff before the last detach.
        struct HandoffProbe {
            stopped: [Arc<RdmaSocket>; 3],
            safe: AtomicUsize,
        }
        impl Wake for HandoffProbe {
            fn wake(self: Arc<Self>) {
                if self.stopped.iter().all(|path| !path.state.is_ok()) {
                    self.safe.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = BufferPool::new(devices.iter().map(|device| device.registrar()).collect());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let session = crate::rdma::RdmaSession::new([1, 2], Arc::downgrade(&state.waiter));
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let register = |poller: &DevicePoller| {
            let socket = register_socket_with_config(
                poller,
                device,
                &pool,
                &state,
                permits.clone(),
                SocketTestConfig {
                    session: session.clone(),
                    ..Default::default()
                },
            );
            crate::rdma::RdmaSession::attach(&socket).unwrap();
            socket.mark_active();
            // Block all posts, including on the survivor, so the actual
            // destination queue can be inspected without manufacturing CQEs.
            assert!(matches!(
                socket.state.try_acquire(),
                SendPermit::Granted { .. }
            ));
            socket
        };
        let (old, mut stopped) = manual_poller(device.context());
        let (other, mut running) = manual_poller(device.context());
        let survivor = register(&other);
        assert!(running.drain_incoming(false));
        let staged = register(&old);
        let staged_qpn = staged.qp_num();
        let queued = register(&old);
        assert!(stopped.drain_incoming(false));
        let inbox = register(&old);
        let probe = Arc::new(HandoffProbe {
            stopped: [staged, queued, inbox],
            safe: AtomicUsize::new(0),
        });
        let mut pending = HashMap::new();
        for socket in &probe.stopped {
            let (msgid, waiter) = state.waiter.alloc(Duration::from_secs(30));
            let mut meta = MsgMeta::request("Echo/run".into(), msgid, PayloadFormat::MessagePack);
            socket
                .send_on_path(
                    ruapc_wire::RdmaBinding::Session,
                    &mut meta,
                    &msgid,
                    &state,
                    None,
                    &mut Default::default(),
                )
                .await
                .unwrap();
            pending.insert(msgid, waiter);
        }
        let staged = stopped.conns.get_mut(&staged_qpn).unwrap();
        staged.drain_pending();
        assert_eq!(staged.staged_len(), 1);
        let waker = Waker::from(probe.clone());
        let mut context = Context::from_waker(&waker);
        let mut closed = probe
            .stopped
            .each_ref()
            .map(|s| Box::pin(s.pending_sender.closed()));
        for signal in &mut closed {
            assert!(signal.as_mut().poll(&mut context).is_pending());
        }
        stopped.shutdown_cleanup();
        assert_eq!(probe.safe.load(Ordering::Relaxed), probe.stopped.len());

        let live = running.conns.get_mut(&survivor.qp_num()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while live.staged_len() < pending.len() {
                tokio::task::yield_now().await;
                live.drain_pending();
            }
        })
        .await
        .unwrap();
        assert_eq!(state.waiter.pending_count(), pending.len());
        for frame in live.staged_for_test().unwrap().drain(..) {
            ruapc_wire::frame::decode_frames::<Error>(&bytes::Bytes::from_owner(frame), |bytes| {
                let message = crate::Message::parse(bytes)?;
                assert_eq!(
                    message.payload.deserialize::<u64>(&message.meta)?,
                    message.meta.msgid
                );
                assert!(pending.remove(&message.meta.msgid).is_some());
                Ok(())
            })
            .unwrap();
        }
        assert!(pending.is_empty());
        running.shutdown_cleanup();
    }

    #[tokio::test]
    async fn shutdown_closes_live_connections_before_refunding_incoming_reads() {
        use crate::remote_memory::{CopyOp, WriteTarget};
        use ruapc_memory::RemoteSpace;
        use std::task::{Context, Wake, Waker};

        struct RefundProbe {
            live: Arc<RdmaSocket>,
            woke: AtomicBool,
        }
        impl Wake for RefundProbe {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                assert!(
                    self.live.read_credits().is_closed(),
                    "a stopped CQ must not admit new READs from a refund"
                );
                self.woke.store(true, Ordering::Release);
            }
        }

        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let live =
            register_idle_socket_with_read_permits(&poller, device, &pool, &state, permits.clone());
        assert!(poll_loop.drain_incoming(false));
        let incoming =
            register_idle_socket_with_read_permits(&poller, device, &pool, &state, permits.clone());
        connect_read_pair(device, incoming.qp(), live.qp());
        let mut source = pool.allocate(64).unwrap();
        source.set_len(64);
        let regions = [source.remote_buffer_info(device.index()).unwrap()];
        let remote = RemoteSpace::new(&regions).unwrap();
        let mut destination = pool.allocate(64).unwrap();
        destination.set_len(64);
        let target = WriteTarget::new(BufferSet::new(vec![destination]));
        let ops = [CopyOp::new(0, 0, 64)];
        let validated = CopyBatch::new(&ops).unwrap();
        let mut read = Box::pin(incoming.read_into_target(&remote, &validated, target, None));
        assert!(futures_util::poll!(&mut read).is_pending());
        drop(read);
        assert_eq!(incoming.qp().pending_read_count(), 1);
        drop(incoming); // The inbox now owns the only socket reference.

        let probe = Arc::new(RefundProbe {
            live,
            woke: AtomicBool::new(false),
        });
        let waker = Waker::from(probe.clone());
        let mut context = Context::from_waker(&waker);
        let mut waiting = Box::pin(permits.acquire());
        assert!(std::future::Future::poll(waiting.as_mut(), &mut context).is_pending());
        poll_loop.shutdown_cleanup();
        assert!(
            probe.woke.load(Ordering::Acquire),
            "incoming QP destruction must wake the NIC waiter"
        );
        drop(waiting.await.unwrap());
        assert_eq!(permits.available_permits(), 1);
        drop(waker);
        drop(probe);
        drop(source);
    }

    #[tokio::test]
    async fn a_read_posted_after_the_shutdown_scan_does_not_wait_for_a_stopped_poller() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let socket =
            register_idle_socket_with_read_permits(&poller, device, &pool, &state, permits.clone());
        let peer =
            register_idle_socket_with_read_permits(&poller, device, &pool, &state, permits.clone());
        connect_read_pair(device, socket.qp(), peer.qp());
        let mut source = pool.allocate(64).unwrap();
        source.set_len(64);
        let remote = source.remote_buffer_info(device.index()).unwrap();
        let mut destination = pool.allocate(64).unwrap();
        destination.set_len(64);
        let (mut posting, receiver) = socket
            .qp()
            .prepare_reads(
                vec![destination],
                vec![ruapc_rdma::ReadRequest {
                    remote_addr: remote.addr,
                    rkey: remote.key.rkey,
                    segments: vec![ruapc_rdma::ReadSegment {
                        buffer: 0,
                        offset: 0,
                        len: 64,
                    }],
                }],
            )
            .unwrap();
        let device_permit = permits.acquire().await.unwrap();
        assert!(socket.state.is_ok());
        // Pause after the final health check, before publishing to the QP. The
        // cleanup's failure scan sees no batch and will never consume another CQE.
        poll_loop.shutdown_cleanup();
        assert_eq!(socket.qp().pending_read_count(), 0);
        // Providers such as RXE accept WRs on an ERR QP. Publish through the real
        // ownership map, without repeating admission or consuming its CQEs.
        match socket.qp().post_read(&mut posting) {
            Ok(()) => {
                device_permit.forget();
                assert_eq!(socket.qp().pending_read_count(), 1);
                socket.register_read_batch(&posting, 64, None, None);
                let error =
                    tokio::time::timeout(Duration::from_secs(1), socket.await_read_batch(receiver))
                        .await
                        .expect("late posting must not strand its waiter after shutdown")
                        .unwrap_err();
                assert_eq!(error.kind, ErrorKind::ConnectionClosed);
                drop(posting);
                assert_eq!(socket.qp().pending_read_count(), 1);
                assert_eq!(permits.available_permits(), 0);
            }
            Err(_) => {
                // A provider may instead reject the late WR. Ownership must roll
                // back and the still-unposted permit must return through RAII.
                assert_eq!(socket.qp().pending_read_count(), 0);
                assert_eq!(posting.remaining(), 1);
                assert_eq!(posting.cancel().unwrap()[0].len(), 64);
                drop(device_permit);
                assert_eq!(permits.available_permits(), 1);
            }
        }
        drop(socket);
        assert_eq!(permits.available_permits(), 1);
        drop(peer);
        drop(source);
    }

    fn mark_dirty(poll_loop: &mut PollLoop, qp_num: u32) {
        PollLoop::mark_dirty(
            poll_loop.conns.get_mut(&qp_num).unwrap(),
            &mut poll_loop.dirty_qps,
        );
    }

    /// Fill both pending stages without posting to the QP.
    /// Byte markers make FIFO order observable without involving frame decoding.
    fn fill_blocked_send_stages(
        poll_loop: &mut PollLoop,
        socket: &RdmaSocket,
        pool: &Arc<BufferPool>,
    ) {
        assert!(matches!(
            socket.state.try_acquire(),
            SendPermit::Granted { .. }
        ));
        let capacity = socket.pending_sender.max_capacity();
        for batch in 0..2 {
            for index in 0..capacity {
                let mut buffer = pool.allocate(1).unwrap();
                buffer.set_len(1);
                buffer[0] = (batch * capacity + index) as u8;
                socket.pending_sender.try_send(buffer).unwrap();
            }
            if batch == 0 {
                poll_loop
                    .conns
                    .get_mut(&socket.qp_num())
                    .unwrap()
                    .drain_pending();
            }
        }
        assert_eq!(socket.pending_sender.capacity(), 0);
        assert_eq!(poll_loop.conns[&socket.qp_num()].staged_len(), capacity);
    }

    #[tokio::test]
    async fn pending_send_backlog_stays_bounded_and_cancellation_preserves_capacity() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let (poller, mut poll_loop) = manual_poller(device.context());
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let socket = register_idle_socket(&poller, device, &pool, &state);
        let qp_num = socket.qp_num();
        assert!(poll_loop.drain_incoming(false));
        fill_blocked_send_stages(&mut poll_loop, &socket, &pool);

        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        let mut meta = MsgMeta::request(Default::default(), msgid, PayloadFormat::MessagePack);
        let mut sending = Box::pin(socket.send(&mut meta, &27, &state));
        assert!(futures_util::poll!(sending.as_mut()).is_pending());

        // Repeated sender wakes and housekeeping must not move the ingress
        // backlog into an ever-growing FIFO while the SEND window is exhausted.
        for _ in 0..8 {
            poll_loop.maintain_connections(Instant::now(), false, false);
            assert_eq!(poll_loop.conns[&qp_num].staged_len(), 4);
            assert_eq!(socket.pending_sender.capacity(), 0);
            assert!(futures_util::poll!(sending.as_mut()).is_pending());
        }
        drop(sending);
        drop(response);
        assert_eq!(state.waiter.pending_count(), 0);
        assert_eq!(socket.pending_sender.capacity(), 0);

        // Releasing one staging slot permits exactly one ingress dequeue. The
        // cancelled producer must not retain the newly available channel slot.
        let conn = poll_loop.conns.get_mut(&qp_num).unwrap();
        assert_eq!(conn.staged_for_test().unwrap().pop_front().unwrap()[0], 0);
        conn.drain_pending();
        assert_eq!(
            conn.staged_for_test()
                .unwrap()
                .iter()
                .map(|frame| frame[0])
                .collect::<Vec<_>>(),
            [1, 2, 3, 4]
        );
        assert_eq!(socket.pending_sender.capacity(), 1);
        let slot = socket.pending_sender.try_reserve().unwrap();
        assert_eq!(socket.pending_sender.capacity(), 0);
        drop(slot);
        assert_eq!(socket.pending_sender.capacity(), 1);
        poll_loop.shutdown_cleanup();
    }

    #[tokio::test]
    async fn full_pending_send_backlog_wakes_on_close_and_poller_shutdown() {
        for shutdown in [false, true] {
            let devices = make_rdma_devices();
            let device = &devices[0];
            let (poller, mut poll_loop) = manual_poller(device.context());
            let pool = ruapc_bufpool::BufferPoolBuilder::new(
                devices.iter().map(|device| device.registrar()).collect(),
            )
            .build();
            let (state, _stop) = State::create(
                Router::default(),
                &SocketPoolConfig {
                    rdma: None,
                    ..Default::default()
                },
            )
            .unwrap();
            let socket = register_idle_socket(&poller, device, &pool, &state);
            let qp_num = socket.qp_num();
            assert!(poll_loop.drain_incoming(false));
            fill_blocked_send_stages(&mut poll_loop, &socket, &pool);
            let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
            let mut meta = MsgMeta::request(Default::default(), msgid, PayloadFormat::MessagePack);
            let mut sending = Box::pin(socket.send(&mut meta, &27, &state));
            assert!(futures_util::poll!(sending.as_mut()).is_pending());

            if shutdown {
                poll_loop.shutdown_cleanup();
                assert!(socket.pending_sender.is_closed());
            } else {
                socket.set_error();
                // Keep the receiver and both full stages alive: logical closure
                // must wake admission without depending on queue destruction.
                assert!(!socket.pending_sender.is_closed());
                assert_eq!(socket.pending_sender.capacity(), 0);
                assert_eq!(poll_loop.conns[&qp_num].staged_len(), 4);
            }
            let error = tokio::time::timeout(Duration::from_secs(1), sending.as_mut())
                .await
                .expect("closed pending admission must wake while a socket owner remains")
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::ConnectionClosed);
            drop(sending);
            drop(response);
            poll_loop.shutdown_cleanup();
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn gathered_shared_frames_retain_both_grants_until_one_send_completion() {
        for immediate in [false, true] {
            check_shared_completion(immediate).await;
        }
    }

    #[cfg(target_os = "linux")]
    async fn check_shared_completion(immediate: bool) {
        use ruapc_bufpool::managed::{ArenaServer, WriteGrant};
        use std::os::unix::net::UnixStream;

        let devices = make_rdma_devices();
        let device = &devices[0];
        let (poller, mut poll_loop) = manual_poller(device.context());
        let registrars = || devices.iter().map(|device| device.registrar()).collect();
        let pool = BufferPool::new(registrars());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let socket = register_socket_with_config(
            &poller,
            device,
            &pool,
            &state,
            Arc::new(tokio::sync::Semaphore::new(1)),
            SocketTestConfig {
                aggregate: true,
                send_sge: 2,
                ..Default::default()
            },
        );
        let peer = register_idle_socket(&poller, device, &pool, &state);
        connect_read_pair(device, socket.qp(), peer.qp());
        assert!(poll_loop.drain_incoming(false));
        peer.qp().recv(pool.allocate(1024).unwrap()).unwrap();

        let (client, daemon) = UnixStream::pair().unwrap();
        let staging = BufferPool::managed(client, 4 << 20);
        let arenas = ArenaServer::new(registrars());
        let worker = arenas.clone();
        std::thread::spawn(move || worker.serve(daemon).unwrap());
        crate::rdma::RdmaSession::attach(&socket).unwrap();
        socket.mark_active();
        let issue = || {
            [b"left".as_slice(), b"right"].map(|word| {
                let mut buffer = staging.allocate(512).unwrap();
                buffer.set_len(256);
                buffer.extend_from_slice(word).unwrap();
                WriteGrant::new(vec![buffer]).unwrap()
            })
        };
        let claim = |grants: &[WriteGrant]| {
            grants
                .iter()
                .map(|grant| {
                    let mut view = arenas.claim(grant.regions()).unwrap().pop().unwrap();
                    view.trim_imported_prefix(256).unwrap();
                    view
                })
                .collect::<Box<[_]>>()
        };
        // Saturate the wire timeout so test preemption cannot change it.
        let deadline = Instant::now() + Duration::from_secs(u64::from(u32::MAX));
        let mut meta = MsgMeta::request("Echo/echo".into(), 0, PayloadFormat::Json);
        let mut grants = issue();
        if immediate {
            assert_eq!(
                socket
                    .try_submit_gather(&meta, claim(&grants), deadline)
                    .unwrap(),
                crate::sockets::TrySubmit::Deferred
            );
            meta.timeout_ms = u32::MAX;
            assert_eq!(
                socket
                    .try_submit_gather(&meta, claim(&grants), deadline)
                    .unwrap(),
                crate::sockets::TrySubmit::Accepted
            );
        } else {
            for buffer in claim(&grants).into_vec() {
                socket.pending_sender.try_send(buffer).unwrap();
            }
            poll_loop.maintain_connections(Instant::now(), false, false);
        }
        assert_eq!(socket.state.try_acquire(), SendPermit::Full);
        assert_eq!(poll_loop.conns[&socket.qp_num()].staged_len(), 0);
        // A copy into a temporary aggregate would release both claims here.
        assert!(grants.iter_mut().all(|grant| grant.try_recover().is_none()));

        let mut cursor = ruapc_rdma::CompletionCursor::default();
        let mut storage = CompletionBatch::<1>::new();
        let (mut sent, mut received) = (false, false);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !sent || !received {
                if let Some(wc) = poller.cq().poll_batch(&mut storage).unwrap().next() {
                    assert!(wc.info().succ());
                    if wc.qp_num() == socket.qp_num() {
                        assert!(!sent && !wc.info().is_recv());
                        poll_loop.dispatch(wc, &mut Vec::new());
                        assert!(grants.iter_mut().all(|grant| grant.try_recover().is_some()));
                        sent = true;
                    } else {
                        let done = peer.qp().complete(wc, &mut cursor).unwrap();
                        let data = done.buffer.unwrap().into_single().unwrap();
                        assert_eq!(&data[..done.wc.byte_len as usize], b"leftright");
                        received = true;
                    }
                } else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        })
        .await
        .unwrap();
        if immediate {
            // The sole credit cannot return before the peer ACK. A partial
            // queue reservation must leave the whole prefix retryable.
            let tx = &socket.pending_sender;
            let cap = tx.max_capacity();
            let reserved = tx.try_reserve_many(cap - 1).unwrap();
            grants = issue();
            assert_eq!(
                socket
                    .try_submit_gather(&meta, claim(&grants), deadline)
                    .unwrap(),
                crate::sockets::TrySubmit::Deferred
            );
            assert_eq!(tx.capacity(), 1);
            drop(reserved);
            assert_eq!(
                socket
                    .try_submit_gather(&meta, claim(&grants), deadline)
                    .unwrap(),
                crate::sockets::TrySubmit::Accepted
            );
            assert_eq!(tx.capacity(), cap - 2);
            assert!(grants.iter_mut().all(|grant| grant.try_recover().is_none()));
        }
        poll_loop.shutdown_cleanup();
        if immediate {
            assert!(grants.iter_mut().all(|grant| grant.try_recover().is_some()));
        }
    }

    #[tokio::test]
    async fn terminal_send_reuses_its_buffer_ahead_of_a_full_application_fifo() {
        use ruapc_wire::frame::{DeliveryRpc, encode_delivery_terminal};

        let devices = make_rdma_devices();
        let device = &devices[0];
        let (poller, mut poll_loop) = manual_poller(device.context());
        let pool = BufferPool::new(devices.iter().map(RdmaDevice::registrar).collect());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let terminal = pool.allocate(1024).unwrap();
        let address = terminal.as_ptr();
        let socket = register_socket_with_config(
            &poller,
            device,
            &pool,
            &state,
            Arc::new(tokio::sync::Semaphore::new(1)),
            SocketTestConfig {
                terminal_buffer: Some(terminal),
                window: 1,
                capacity: 1,
                ..Default::default()
            },
        );
        let peer = register_idle_socket(&poller, device, &pool, &state);
        connect_read_pair(device, socket.qp(), peer.qp());
        assert!(poll_loop.drain_incoming(false));
        let qpn = socket.qp_num();
        for _ in 0..2 {
            peer.qp().recv(pool.allocate(1024).unwrap()).unwrap();
            socket
                .pending_sender
                .try_send(pool.allocate(1).unwrap())
                .unwrap();
            poll_loop.conns.get_mut(&qpn).unwrap().drain_pending();
        }
        assert_eq!(socket.pending_sender.capacity(), 0);
        let mut peer_cursor = ruapc_rdma::CompletionCursor::default();
        let mut storage = CompletionBatch::<1>::new();

        // The first terminal uses the initial credit. The second must use the
        // locally completed and peer-acknowledged credit before publication.
        for control in [
            DeliveryRpc::Validate { delivery_id: 17 },
            DeliveryRpc::Validated {
                delivery_id: 23,
                valid: true,
            },
        ] {
            let expected = encode_delivery_terminal(&control).unwrap();
            socket.queue_delivery_terminal(&control).unwrap();
            poll_loop.maintain_connections(Instant::now(), false, false);
            assert!(poll_loop.conns[&qpn].terminal_buffer_for_test().is_none());
            assert_eq!(socket.state.try_acquire(), SendPermit::Full);
            assert_eq!(poll_loop.conns[&qpn].staged_len(), 1);
            assert_eq!(socket.pending_sender.capacity(), 0);

            let (mut sent, mut received) = (false, false);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !sent || !received {
                    if let Some(wc) = poller.cq().poll_batch(&mut storage).unwrap().next() {
                        assert!(wc.info().succ());
                        if wc.qp_num() == qpn {
                            assert!(!sent && !wc.info().is_recv());
                            poll_loop.dispatch(wc, &mut Vec::new());
                            let returned =
                                poll_loop.conns[&qpn].terminal_buffer_for_test().unwrap();
                            assert_eq!(returned.as_ptr(), address);
                            sent = true;
                        } else {
                            assert!(wc.info().is_recv() && !received);
                            let done = peer.qp().complete(wc, &mut peer_cursor).unwrap();
                            let bytes = done.buffer.unwrap().into_single().unwrap();
                            assert_eq!(&bytes[..done.wc.byte_len as usize], expected.as_ref());
                            received = true;
                        }
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
            })
            .await
            .expect("terminal SEND must complete despite application backlog");

            // Advance the poller's ACK ledger after the real peer receive.
            // Direct senders still see a full window until maintenance runs.
            poll_loop.conns.get_mut(&qpn).unwrap().flow.peer_ack(1);
            assert_eq!(socket.state.try_acquire(), SendPermit::Full);
        }
        poll_loop.shutdown_cleanup();
    }

    #[tokio::test]
    async fn pending_send_refill_spends_remaining_window_in_one_maintenance_pass() {
        for aggregate in [false, true] {
            let devices = make_rdma_devices();
            let device = &devices[0];
            let (poller, mut poll_loop) = manual_poller(device.context());
            let pool = ruapc_bufpool::BufferPoolBuilder::new(
                devices.iter().map(|device| device.registrar()).collect(),
            )
            .build();
            let (state, _stop) = State::create(
                Router::default(),
                &SocketPoolConfig {
                    rdma: None,
                    ..Default::default()
                },
            )
            .unwrap();
            let capacity = if aggregate { 2 } else { 1 };
            let socket = register_socket_with_config(
                &poller,
                device,
                &pool,
                &state,
                Arc::new(tokio::sync::Semaphore::new(1)),
                SocketTestConfig {
                    capacity,
                    window: 2,
                    aggregate,
                    ..Default::default()
                },
            );
            let peer = register_idle_socket(&poller, device, &pool, &state);
            connect_read_pair(device, socket.qp(), peer.qp());
            for _ in 0..2 {
                peer.qp().recv(pool.allocate(64).unwrap()).unwrap();
            }

            let qp_num = socket.qp_num();
            for batch in 0..2 {
                for index in 0..capacity {
                    let mut buffer = pool.allocate(1).unwrap();
                    buffer.set_len(1);
                    buffer[0] = (batch * capacity + index) as u8;
                    socket.pending_sender.try_send(buffer).unwrap();
                }
                if batch == 0 {
                    // Frames published before registration have no receiver
                    // waker yet. Registration schedules the initial drain.
                    assert!(poll_loop.drain_incoming(false));
                    assert!(poll_loop.dirty_qps.contains(&qp_num));
                    poll_loop.conns.get_mut(&qp_num).unwrap().drain_pending();
                }
            }
            assert_eq!(socket.pending_sender.capacity(), 0);
            assert_eq!(poll_loop.conns[&qp_num].staged_len(), capacity);

            // No CQ polling occurs between batches. The second SEND credit must
            // drain the ingress stage after the first FIFO batch is posted.
            poll_loop.maintain_connections(Instant::now(), false, false);
            assert_eq!(poll_loop.conns[&qp_num].staged_len(), 0);
            assert_eq!(socket.pending_sender.capacity(), capacity);
            assert_eq!(socket.state.try_acquire(), SendPermit::Full);
            assert!(socket.state.is_ok());

            let mut received = Vec::new();
            let mut sends_completed = 0;
            let mut cursor = ruapc_rdma::CompletionCursor::default();
            let mut storage = CompletionBatch::<1>::new();
            tokio::time::timeout(Duration::from_secs(5), async {
                while received.len() < 2 || sends_completed < 2 {
                    if let Some(completion) = poller.cq().poll_batch(&mut storage).unwrap().next() {
                        assert!(completion.info().succ());
                        if completion.qp_num() == qp_num {
                            assert!(!completion.info().is_recv());
                            poll_loop.dispatch(completion, &mut Vec::new());
                            sends_completed += 1;
                        } else {
                            assert_eq!(completion.qp_num(), peer.qp_num());
                            assert!(completion.info().is_recv());
                            // Consume genuine CQ-issued ownership evidence while
                            // retaining the received bytes for the FIFO assertion.
                            let completed = peer.qp().complete(completion, &mut cursor).unwrap();
                            let buffer = completed.buffer.unwrap().into_single().unwrap();
                            received.push(buffer[..completed.wc.byte_len as usize].to_vec());
                        }
                    } else {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            })
            .await
            .expect("both pending batches must arrive on the connected peer");
            let expected: Vec<Vec<u8>> = (0..2)
                .map(|batch| {
                    (0..capacity)
                        .map(|index| (batch * capacity + index) as u8)
                        .collect()
                })
                .collect();
            assert_eq!(received, expected);

            // A producer chose the FIFO against a full published window and
            // immediately got a software slot. Complete credit accounting while
            // it still holds that slot. No more CQEs will wake this connection.
            assert!(socket.state.window_full());
            let slot = socket.pending_sender.try_reserve().unwrap();
            poll_loop.conns.get_mut(&qp_num).unwrap().flow.peer_ack(2);
            poll_loop
                .shared
                .waker
                .pending
                .store(false, Ordering::SeqCst);
            poll_loop.drain_woken_connections();
            poll_loop.maintain_connections(Instant::now(), false, false);
            assert!(!socket.state.window_full());
            assert!(
                poller
                    .cq()
                    .poll_batch(&mut storage)
                    .unwrap()
                    .next()
                    .is_none()
            );

            // Publishing the reserved frame must wake the actual poll fd
            // even though nobody is polling the CQ or running housekeeping.
            peer.qp().recv(pool.allocate(64).unwrap()).unwrap();
            let mut next = pool.allocate(1).unwrap();
            next.set_len(1);
            poll_loop
                .shared
                .waker
                .sleeping
                .store(true, Ordering::SeqCst);
            slot.send(next);
            let ready = poll_readable2(
                poll_loop.comp_channel.fd().as_raw_fd(),
                poll_loop.wake_rx.as_raw_fd(),
                0,
            )
            .unwrap();
            poll_loop
                .shared
                .waker
                .sleeping
                .store(false, Ordering::Relaxed);
            assert_eq!(ready, (false, true));
            assert!(poll_loop.shared.waker.pending.swap(false, Ordering::AcqRel));
            poll_loop.drain_woken_connections();
            poll_loop.maintain_dirty_connections(Instant::now(), false);
            assert_eq!(socket.pending_sender.capacity(), capacity);
            assert_eq!(poll_loop.conns[&qp_num].staged_len(), 0);
            assert!(socket.state.is_ok());
            // One of the two newly available credits was spent on this frame.
            assert_eq!(
                socket.state.try_acquire(),
                SendPermit::Granted { window_tail: true }
            );
            poll_loop.shutdown_cleanup();
        }
    }

    #[tokio::test]
    async fn dirty_maintenance_is_bounded_and_survives_replacement() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let (poller, mut poll_loop) = manual_poller(device.context());
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let first = register_idle_socket(&poller, device, &buffer_pool, &state);
        let second = register_idle_socket(&poller, device, &buffer_pool, &state);
        let first_qp = first.qp_num();
        let second_qp = second.qp_num();
        assert!(poll_loop.drain_incoming(false));
        assert_eq!(poll_loop.dirty_qps.len(), 2);
        poll_loop.maintain_dirty_connections(Instant::now(), false);
        assert!(poll_loop.dirty_qps.is_empty());

        // A pending send on an unrelated connection must stay untouched when
        // only the first connection has completion work. Exhaust its window
        // first so a later full scan can drain the message without posting it.
        assert!(matches!(
            second.state.try_acquire(),
            SendPermit::Granted { .. }
        ));
        second
            .pending_sender
            .try_send(buffer_pool.allocate(64).unwrap())
            .unwrap();
        mark_dirty(&mut poll_loop, first_qp);
        mark_dirty(&mut poll_loop, first_qp);
        assert_eq!(poll_loop.dirty_qps, [first_qp]);
        poll_loop.maintain_dirty_connections(Instant::now(), false);
        assert_eq!(poll_loop.conns[&second_qp].staged_len(), 0);
        poll_loop.maintain_connections(Instant::now(), false, false);
        assert_eq!(poll_loop.conns[&second_qp].staged_len(), 1);
        assert!(
            poll_loop.dirty_qps.is_empty(),
            "a full window must not force retry polling"
        );

        // A receive allocation deficit stays listed once across both kinds of
        // maintenance, including more CQEs before the next timed retry.
        poll_loop.conns.get_mut(&first_qp).unwrap().recv_deficit = 1;
        mark_dirty(&mut poll_loop, first_qp);
        poll_loop.maintain_dirty_connections(Instant::now(), false);
        mark_dirty(&mut poll_loop, first_qp);
        assert_eq!(poll_loop.dirty_qps, [first_qp]);
        poll_loop.maintain_connections(Instant::now(), false, false);
        assert_eq!(poll_loop.dirty_qps, [first_qp]);
        poll_loop.conns.get_mut(&first_qp).unwrap().recv_deficit = 0;

        first.set_error();
        poll_loop.maintain_dirty_connections(Instant::now(), false);
        assert!(!poll_loop.conns.contains_key(&first_qp));
        assert!(poll_loop.dirty_qps.is_empty());
        drop(first);
        poll_loop
            .drain_completions(poller.cq(), &mut CompletionBatch::new(), &mut Vec::new())
            .unwrap();
        let replacement = register_idle_socket(&poller, device, &buffer_pool, &state);
        let replacement_qp = replacement.qp_num();
        assert!(poll_loop.drain_incoming(false));
        assert_eq!(poll_loop.dirty_qps, [replacement_qp]);
        poll_loop.maintain_dirty_connections(Instant::now(), false);
        assert!(!poll_loop.conns[&replacement_qp].dirty);
        assert!(poll_loop.dirty_qps.is_empty());
        poll_loop.shutdown_cleanup();
    }

    #[tokio::test]
    async fn identical_wrids_are_routed_by_their_provider_qp_numbers() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let (poller, mut poll_loop) = manual_poller(device.context());
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let sockets = [
            register_idle_socket(&poller, device, &pool, &state),
            register_idle_socket(&poller, device, &pool, &state),
        ];
        assert_ne!(sockets[0].qp_num(), sockets[1].qp_num());
        assert_eq!(
            sockets[0].qp().identity().first_sequence(),
            sockets[1].qp().identity().first_sequence()
        );

        for socket in &sockets {
            let mut init = ibv_qp_attr {
                qp_state: ibv_qp_state::IBV_QPS_INIT,
                port_num: device.info().ports[0].port_num,
                ..Default::default()
            };
            let mask = ibv_qp_attr_mask::IBV_QP_STATE
                | ibv_qp_attr_mask::IBV_QP_PORT
                | ibv_qp_attr_mask::IBV_QP_PKEY_INDEX
                | ibv_qp_attr_mask::IBV_QP_ACCESS_FLAGS;
            socket.qp().modify(&mut init, mask.0 as _).unwrap();
            socket.qp().recv(pool.allocate(64).unwrap()).unwrap();
            socket.set_error();
        }
        // This manual poller has consumed nothing yet. Account for each real
        // receive before publishing the connections to its local registry.
        for incoming in &mut *poller.inbox.incoming.lock().unwrap() {
            incoming.recv_submitted = 1;
        }
        assert!(poll_loop.drain_incoming(false));
        // The poller owns provider ERR transitions, after receive posting ends.
        poll_loop.maintain_connections(Instant::now(), false, false);
        let mut seen = std::collections::HashSet::new();
        let mut wrid = None;
        let mut storage = CompletionBatch::<8>::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while seen.len() < sockets.len() {
            for completion in poller.cq().poll_batch(&mut storage).unwrap() {
                assert!(completion.info().is_recv());
                assert_eq!(
                    completion.info().status,
                    ruapc_rdma::ibv_wc_status::IBV_WC_WR_FLUSH_ERR
                );
                if let Some(first) = wrid {
                    assert_eq!(completion.info().wr_id, first);
                } else {
                    wrid = Some(completion.info().wr_id);
                }
                assert!(seen.insert(completion.qp_num()));
                poll_loop.dispatch(completion, &mut Vec::new());
            }
            assert!(
                Instant::now() < deadline,
                "both receive flushes must arrive"
            );
            std::thread::yield_now();
        }
        for socket in &sockets {
            assert!(
                poll_loop
                    .conns
                    .get_mut(&socket.qp_num())
                    .unwrap()
                    .ready_to_remove()
            );
        }
        poll_loop.maintain_dirty_connections(Instant::now(), false);
        assert!(poll_loop.conns.is_empty());
        assert!(poll_loop.dirty_qps.is_empty());
        poll_loop.shutdown_cleanup();
    }

    #[tokio::test]
    async fn early_flush_completion_waits_for_registration_and_settles_receive() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let (poller, mut poll_loop) = manual_poller(device.context());
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let mut attrs = ruapc_rdma::ibv_qp_init_attr {
            qp_type: ruapc_rdma::ibv_qp_type::IBV_QPT_RC,
            cap: ruapc_rdma::ibv_qp_cap {
                max_send_wr: 4,
                max_recv_wr: 4,
                max_send_sge: 1,
                max_recv_sge: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let qp = QueuePair::create(device.pd(), poller.cq(), &mut attrs, device.index()).unwrap();
        let port = device.info().ports[0].port_num;
        let mut init = ibv_qp_attr {
            qp_state: ibv_qp_state::IBV_QPS_INIT,
            port_num: port,
            ..Default::default()
        };
        let mask = ibv_qp_attr_mask::IBV_QP_STATE
            | ibv_qp_attr_mask::IBV_QP_PORT
            | ibv_qp_attr_mask::IBV_QP_PKEY_INDEX
            | ibv_qp_attr_mask::IBV_QP_ACCESS_FLAGS;
        qp.modify(&mut init, mask.0 as _).unwrap();

        let nic = RdmaNicInfo {
            device: device.info().name.clone(),
            port_num: port,
            gid_index: 0,
            ip: None,
        };
        let (pending_sender, pending_receiver) = tokio::sync::mpsc::channel(1);
        let socket = RdmaSocket::new(
            poller
                .reserve(Demand::connection(&RdmaConnectionConfig {
                    qp: RdmaQueuePairConfig::default(),
                    recv_queue_len: 1,
                    max_msg_size: 1024,
                    max_body_bytes: 0,
                    traffic_class: 0,
                }))
                .unwrap()
                .bind(qp),
            buffer_pool.clone(),
            pending_sender,
            RdmaSocketConfig {
                remote_domain: 1,
                remote_bandwidth_bps: None,
                accepted_id: None,
                failure: None,
                session: crate::rdma::RdmaSession::isolated(),
                max_msg_size: 1024,
                max_body_bytes: 0,
                max_inflight_large_bytes: 128 << 20,
                send_window: 2,
                path: RdmaPathInfo {
                    local: nic.clone(),
                    remote: nic,
                    same_connectivity_domain: true,
                },
                read_timeout: None,
                read_permits: Arc::new(tokio::sync::Semaphore::new(1)),
                bandwidth_limiter: Arc::new(RdmaBandwidthLimiter::new(
                    device.info().name.clone(),
                    port,
                    0,
                    Duration::ZERO,
                    Duration::ZERO,
                )),
                sq_read_cap: 1,
                progress: Default::default(),
            },
        );
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let supervisor = TaskSupervisor::create();
        let counts = Arc::new(vec![AtomicUsize::new(0)]);
        let ring_total = Arc::new(AtomicUsize::new(0));
        let registration = RegisterConn {
            terminal_buffer: None,
            socket: socket.clone(),
            state,
            pending_receiver,
            recv_submitted: 1,
            recv_buf_size: 1024,
            send_window: 2,
            msg_aggregation: false,
            supervisor_guard: supervisor.start_async_task(),
            ring_reservation: RingReservation::add(&ring_total, 1024).0,
            conn_count_guard: ConnCountGuard::acquire(&counts, 0),
        };
        let buffer = buffer_pool.allocate(1024).unwrap();
        let cq = poller.cq().clone();
        let (posted_tx, posted_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let (polled_tx, polled_rx) = mpsc::channel();
        let (dispatched_tx, dispatched_rx) = mpsc::channel();
        let timeout = Duration::from_secs(5);

        std::thread::scope(|scope| {
            let poller = &poller;
            let socket = &socket;
            let registrar = scope.spawn(move || {
                poller.register(registration, || {
                    socket.qp().recv(buffer)?;
                    // INIT -> ERR flushes a real posted receive without needing a
                    // peer or routable network. The socket is closed for teardown.
                    socket.set_error();
                    set_qp_error(socket);
                    posted_tx.send(()).map_err(|error| {
                        Error::new(ErrorKind::ConnectionClosed, error.to_string())
                    })?;
                    resume_rx
                        .recv_timeout(timeout)
                        .map_err(|error| Error::new(ErrorKind::Timeout, error.to_string()))?;
                    Ok(())
                })
            });
            posted_rx.recv_timeout(timeout).unwrap();
            assert!(!poller.inbox.has_incoming.load(Ordering::Acquire));
            assert!(poller.inbox.incoming.try_lock().is_err());

            let router = scope.spawn(|| {
                let mut storage = CompletionBatch::<1>::new();
                let mut batch = DispatchBatch::new();
                let deadline = Instant::now() + timeout;
                loop {
                    if let Some(completion) = cq.poll_batch(&mut storage).unwrap().next() {
                        assert!(completion.info().is_recv());
                        assert_eq!(
                            completion.info().status,
                            ruapc_rdma::ibv_wc_status::IBV_WC_WR_FLUSH_ERR
                        );
                        polled_tx.send(()).unwrap();
                        poll_loop.dispatch(completion, &mut batch);
                        dispatched_tx.send(()).unwrap();
                        return;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "receive did not produce a flush CQE"
                    );
                    std::thread::yield_now();
                }
            });
            polled_rx.recv_timeout(timeout).unwrap();
            let early_dispatch = dispatched_rx.recv_timeout(Duration::from_millis(50));
            // Always release the registrar before asserting, including when a
            // regression lets the CQE escape through the empty-inbox fast path.
            resume_tx.send(()).unwrap();
            registrar.join().unwrap().unwrap();
            router.join().unwrap();
            assert!(matches!(
                early_dispatch,
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
        });

        let conn = poll_loop
            .conns
            .get_mut(&socket.qp_num())
            .expect("the early CQE must find the newly published connection");
        conn.start_error_flush();
        assert!(
            conn.ready_to_remove(),
            "the flush CQE must settle the receive ledger"
        );
        poll_loop.shutdown_cleanup();
        // Removing poller state cannot release CQ capacity while another socket
        // owner may still submit work. Destruction plus a later drain does.
        assert_eq!(poller.shared.budget.snapshot().1, 1);
        drop(socket);
        assert_eq!(poller.shared.budget.snapshot().1, 1);
        poll_loop
            .drain_completions(&cq, &mut CompletionBatch::new(), &mut Vec::new())
            .unwrap();
        assert_eq!(poller.shared.budget.snapshot(), (0, 0));
        assert_eq!(counts[0].load(Ordering::Acquire), 0);
        assert_eq!(ring_total.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn closed_connection_drops_pending_reposts_without_posting() {
        let devices = make_rdma_devices();
        let device = &devices[0];
        let pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let (poller, mut poll_loop) = manual_poller(device.context());
        let (state, _stop) = State::create(
            Router::default(),
            &SocketPoolConfig {
                rdma: None,
                ..Default::default()
            },
        )
        .unwrap();
        let socket = register_idle_socket(&poller, device, &pool, &state);
        let qp_num = socket.qp_num();
        assert!(poll_loop.drain_incoming(false));
        poll_loop
            .conns
            .get_mut(&qp_num)
            .unwrap()
            .queue_pending_repost_for_test(pool.allocate(64).unwrap());
        socket.set_error();

        let conn = poll_loop.conns.get_mut(&qp_num).unwrap();
        conn.post_pending_reposts();
        assert!(
            !conn.has_pending_reposts_for_test(),
            "a closed connection must not post its queued replacements"
        );
        poll_loop.shutdown_cleanup();
    }
}
