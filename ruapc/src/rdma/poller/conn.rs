//! Per-connection state owned by the poll thread: flow control, pending
//! sends, receive-ring accounting and teardown readiness.

use std::{collections::VecDeque, sync::Arc, time::Instant};

use bytes::Bytes;
use ruapc_rdma::{
    Completion, CompletionCursor, CompletionIdentity, WRType, WrBuffers, ibv_send_flags, ibv_wc,
};

use super::{RegisterConn, RingReservation, dispatch::DispatchBatch, flow::FlowControl};
use crate::{
    Buffer, Error, ErrorKind, Result, Socket, State,
    rdma::{RdmaSocket, SendPermit},
    task::TaskSupervisorGuard,
};

/// Upper bound for one aggregated send; packing more rarely helps and would
/// only add head-of-line latency for the packed messages.
const MAX_AGG_BYTES: usize = 64 * 1024;

/// Copy received frame batches up to this size and cache the registered
/// buffer for reposting. This keeps small messages from holding receive-ring
/// memory while handlers run. Larger batches retain the zero-copy path and
/// require another pool buffer for reposting; pool pressure can shrink the ring.
const SMALL_MSG_COPY_MAX: usize = 1024;

/// Owns the open-connection accounting and failure notification. There is one
/// guard per registered poller connection, so normal removal and poller failure
/// settle the same lifecycle exactly once. The guard owns the State reference
/// the connection already needed; it adds no allocation or shared ownership.
struct RegisteredConnection {
    state: Arc<State>,
    conn_id: u64,
}

impl RegisteredConnection {
    fn new(state: Arc<State>, conn_id: u64) -> Self {
        #[cfg(feature = "metrics")]
        state.metrics.connection_opened("RDMA");
        Self { state, conn_id }
    }
}

impl Drop for RegisteredConnection {
    fn drop(&mut self) {
        #[cfg(feature = "metrics")]
        self.state.metrics.connection_closed("RDMA");
        self.state.connection_closed(
            self.conn_id,
            &Error::new(ErrorKind::ConnectionClosed, "rdma connection closed".into()),
        );
    }
}

/// Per-connection state owned by the poll thread.
///
/// Field order matters for teardown: handlers holding buffers come before
/// `socket` so buffers are released before the QP can be destroyed.
pub(super) struct ConnState {
    /// Listed once in the poller's active maintenance queue. Never shared
    /// with posting tasks and never used to authorize completion ownership.
    pub(super) dirty: bool,
    pub(super) progress: super::progress::Monitor,
    /// Only the poll thread requests provider ERR, after any receive repost
    /// already in progress. Software closure alone does not start that flush.
    /// Records the transition attempt, never evidence of DMA completion.
    qp_error_requested: bool,
    /// CQ-assigned QP identity and sequence floor; stale completions are discarded
    /// before they can affect a replacement connection's flow control.
    pub(super) identity: CompletionIdentity,
    pub(super) flow: FlowControl,
    /// Window-blocked framed sends in FIFO order. Staging is bounded by the
    /// ingress channel's capacity, so draining cannot bypass backpressure.
    pub(super) pending_sends: VecDeque<Buffer>,
    pending_receiver: tokio::sync::mpsc::Receiver<Buffer>,
    /// Progress of the QP-owned selective SEND reclamation.
    completion_cursor: CompletionCursor,
    /// Negotiated receive buffer size (`max_msg_size`).
    recv_buf_size: usize,
    /// Whether to aggregate window-blocked sends.
    msg_aggregation: bool,
    /// Recycled receive buffers: pure-ACK completions and copied-out small
    /// messages return their buffer here so the repost skips the shared
    /// pool.
    recv_buf_cache: Vec<Buffer>,
    /// Replacement receive buffers for this drain's receive completions,
    /// posted as one chain by maintenance before it publishes ACKs. The peer
    /// can only use these slots after such an ACK, so batching cannot cause
    /// receiver-not-ready retries.
    pending_reposts: Vec<Buffer>,
    /// READ completions processed since the last credit return. Returning
    /// them once per drain takes each semaphore's lock once, not per CQE;
    /// maintenance returns them before any idle or teardown check.
    read_credits_due: usize,
    /// Receive work requests that could not be reposted (transient buffer
    /// pool exhaustion); retried on subsequent iterations instead of
    /// failing the connection.
    pub(super) recv_deficit: u64,
    pub(super) socket: Arc<RdmaSocket>,
    registration: RegisteredConnection,
    _supervisor_guard: TaskSupervisorGuard,
    _ring_reservation: RingReservation,
    _conn_count_guard: super::super::ConnCountGuard,
}

impl ConnState {
    pub(super) fn new(reg: RegisterConn) -> Self {
        let registration = RegisteredConnection::new(reg.state, reg.socket.conn_id);
        // Registration marks the connection dirty, covering any wake that was
        // queued before the poll thread could route it.
        reg.socket
            .maintenance_queued
            .swap(false, std::sync::atomic::Ordering::AcqRel);
        Self {
            dirty: false,
            progress: Default::default(),
            qp_error_requested: false,
            identity: reg.socket.queue_pair.identity(),
            flow: FlowControl::new(reg.send_window, reg.recv_submitted, Instant::now()),
            pending_sends: VecDeque::new(),
            pending_receiver: reg.pending_receiver,
            completion_cursor: CompletionCursor::default(),
            recv_buf_size: reg.recv_buf_size,
            msg_aggregation: reg.msg_aggregation,
            recv_buf_cache: Vec::new(),
            pending_reposts: Vec::new(),
            read_credits_due: 0,
            recv_deficit: 0,
            socket: reg.socket,
            registration,
            _supervisor_guard: reg.supervisor_guard,
            _ring_reservation: reg.ring_reservation,
            _conn_count_guard: reg.conn_count_guard,
        }
    }

    /// Handles one work completion for this connection.
    pub(super) fn handle_wc(&mut self, completion: Completion<'_>, batch: &mut DispatchBatch) {
        let completed = match self
            .socket
            .queue_pair
            .complete(completion, &mut self.completion_cursor)
        {
            Ok(completed) => completed,
            Err(error) => {
                tracing::error!(%error, "completion does not belong to the routed RDMA connection");
                self.socket.set_error();
                return;
            }
        };
        self.flow.data_completed_n(completed.swept_sends);
        let wc = completed.wc;
        let buffer = completed.buffer;
        let result = if wc.is_recv() {
            // Receive WRs always post a single buffer.
            self.handle_recv_completion(wc, buffer.and_then(WrBuffers::into_single), batch)
        } else {
            self.handle_send_completion(wc, buffer)
        };
        if result.is_ok() && wc.succ() {
            self.socket.mark_path_verified();
        }
        if let Err(err) = result {
            // QP setup only programs the NIC; an unreachable path often first
            // fails on the activation SEND. Preserve that completion error,
            // while suppressing the ensuing flush-completion noise.
            if self.socket.state.is_ok() {
                tracing::warn!(
                    conn_id = self.socket.conn_id,
                    local_qp = self.socket.queue_pair.qp_num(),
                    path = ?self.socket.path,
                    wr_id = ?wc.wr_id,
                    status = ?wc.status,
                    vendor_err = wc.vendor_err,
                    %err,
                    "RDMA work completion failed; closing connection"
                );
            }
            self.socket.set_error();
        }
    }

    fn handle_recv_completion(
        &mut self,
        wc: &ibv_wc,
        buffer: Option<Buffer>,
        batch: &mut DispatchBatch,
    ) -> Result<()> {
        self.flow.receive_completed();

        if !wc.succ() {
            return Err(Error::new(
                ErrorKind::RdmaRecvFailed,
                format!(
                    "recv completion error: {:?}, {:?}",
                    wc.status, wc.vendor_err
                ),
            ));
        }
        if !self.socket.state.is_ok() {
            // A successful CQE can have been queued before closure. Settle
            // its receive count without dispatching or replenishing the RQ.
            return Ok(());
        }
        if let Some(connection_id) = self.socket.accept_lease_id()
            && (!self
                .registration
                .state
                .socket_pool
                .rdma_receive_observed(connection_id, &self.socket)
                || !self.socket.state.is_ok())
        {
            return Ok(());
        }

        // Immediate data (ACK credit counters) can arrive standalone or
        // piggybacked on a data send.
        if let Some(ack) = wc.imm() {
            self.flow.peer_ack(ack);
        }

        if let Some(mut buf) = buffer {
            buf.set_len(wc.byte_len as usize);
            if buf.is_empty() {
                // Standalone ACK: the buffer is untouched, recycle it.
                self.flow.received_ack();
                self.cache_recv_buf(buf);
            } else {
                // One receive completion = one flow control credit, no
                // matter how many frames the buffer carries: the credit
                // stands for the receive-ring buffer, which is consumed
                // exactly once per WC. The frames are walked and parsed by
                // the dispatch workers, never here.
                self.flow.received_data();
                let frames = if buf.len() <= SMALL_MSG_COPY_MAX {
                    // Copy small buffers out and recycle the receive
                    // buffer; see `SMALL_MSG_COPY_MAX` for why.
                    let copied = Bytes::copy_from_slice(&buf);
                    self.cache_recv_buf(buf);
                    copied
                } else {
                    Bytes::from_owner(buf)
                };
                batch.push((
                    self.registration.state.clone(),
                    Socket::from(&self.socket),
                    frames,
                ));
            }
        } else if wc.imm().is_some() {
            self.flow.received_ack();
        } else {
            self.flow.received_data();
        }

        // Post a new recv buffer to replace the consumed one, preferring a
        // recycled buffer over a shared pool round trip.
        let new_buf = match self.recv_buf_cache.pop() {
            Some(buf) => buf,
            None => match self.socket.rdmabuf_pool.allocate(self.recv_buf_size) {
                Ok(buf) => buf,
                Err(e) => {
                    // Transient pool exhaustion: don't fail the connection,
                    // retry the repost during housekeeping. The ring shrank
                    // by one in the meantime.
                    if self.recv_deficit == 0 {
                        tracing::warn!("recv repost allocation failed (will retry): {e}");
                    }
                    self.recv_deficit += 1;
                    return Ok(());
                }
            },
        };
        self.pending_reposts.push(new_buf);
        Ok(())
    }

    /// Posts the drain's replacement receives as one chain. Runs first in
    /// maintenance, so a closed connection never posts after its ERR request.
    pub(super) fn post_pending_reposts(&mut self) {
        if self.pending_reposts.is_empty() {
            return;
        }
        if !self.socket.state.is_ok() {
            self.pending_reposts.clear();
            return;
        }
        let (posted, result) = self.socket.queue_pair.recv_many(&mut self.pending_reposts);
        self.flow.receive_posted_n(posted);
        if let Err(error) = result {
            tracing::error!("recv repost failed: {error}");
            self.socket.set_error();
        }
    }

    /// Queues a replacement receive without posting it, for tests that model
    /// a drain followed by connection closure.
    #[cfg(test)]
    pub(super) fn queue_pending_repost_for_test(&mut self, buffer: Buffer) {
        self.pending_reposts.push(buffer);
    }

    /// Whether queued replacement receives remain unposted.
    #[cfg(test)]
    pub(super) fn has_pending_reposts_for_test(&self) -> bool {
        !self.pending_reposts.is_empty()
    }

    /// Retries receive reposts that previously failed on allocation.
    pub(super) fn retry_recv_deficit(&mut self) {
        while self.recv_deficit > 0 {
            let buf = match self.recv_buf_cache.pop() {
                Some(buf) => buf,
                None => match self.socket.rdmabuf_pool.allocate(self.recv_buf_size) {
                    Ok(buf) => buf,
                    Err(_) => return,
                },
            };
            match self.socket.queue_pair.recv(buf) {
                Ok(()) => {
                    self.flow.receive_posted();
                    self.recv_deficit -= 1;
                }
                Err(e) => {
                    tracing::error!("recv repost failed: {e}");
                    self.socket.set_error();
                    return;
                }
            }
        }
    }

    /// Keeps a bounded number of receive-sized buffers for repost reuse.
    fn cache_recv_buf(&mut self, buf: Buffer) {
        const MAX_CACHED: usize = 8;
        if buf.capacity() >= self.recv_buf_size && self.recv_buf_cache.len() < MAX_CACHED {
            self.recv_buf_cache.push(buf);
        }
    }

    fn handle_send_completion(&mut self, wc: &ibv_wc, buffer: Option<WrBuffers>) -> Result<()> {
        match wc.wr_id.get_type() {
            // RDMA one-sided operation: account the completion on its
            // batch (the batch owns the memory, not the WR slot table).
            // Reads consume no peer receive buffer, so they take part in
            // no flow control accounting.
            WRType::Read => {
                debug_assert!(buffer.is_none(), "read WRs store no slot buffer");
                // The in-flight-read permits (per-NIC + per-SQ) taken at
                // post time return at the next maintenance of this drain.
                self.read_credits_due += 1;
                if wc.succ() {
                    self.progress.read();
                    return Ok(());
                }
                // Fall through to the error return below (which moves the
                // connection to the error state).
            }
            // A buffer-less immediate send is a standalone ACK; one with a
            // buffer is a data send with a piggybacked ACK, which lives in
            // the data ledger.
            WRType::SendImm if buffer.is_none() => self.flow.ack_completed(),
            _ => {
                self.progress.sent(wc.wr_id.sequence());
                self.flow.data_completed();
            }
        }

        if wc.succ() {
            Ok(())
        } else {
            Err(Error::new(
                ErrorKind::RdmaSendFailed,
                format!("send completion error: {wc:?}"),
            ))
        }
    }

    /// Returns READ permits settled by completions since the last call.
    pub(super) fn return_read_credits(&mut self) {
        self.socket
            .read_credits
            .complete(std::mem::take(&mut self.read_credits_due));
    }

    /// Moves at most the FIFO's remaining capacity out of the ingress channel.
    /// Each stage has the same fixed capacity; reserved ingress slots count
    /// toward the channel's bound. A batch removed for synchronous posting
    /// still fits the staging bound because only this poller can refill it.
    pub(super) fn drain_pending(&mut self) {
        for _ in self.pending_sends.len()..self.pending_receiver.max_capacity() {
            let Ok(buf) = self.pending_receiver.try_recv() else {
                break;
            };
            self.pending_sends.push_back(buf);
        }
    }

    /// Updates flow control state, flushes window-unblocked pending sends
    /// and emits acknowledgments when thresholds are reached.
    pub(super) fn update_flow_control(&mut self) -> Result<()> {
        if !self.socket.state.is_ok() {
            self.start_error_flush();
            // Pending sends never acquired a credit; just drop them.
            self.pending_sends.clear();
            return Ok(());
        }
        // Activation consumes the same bounded ACK capacity as keepalives.
        // Leave the request pending when the limit is full.
        if self.flow.can_submit_ack(0)
            && self.socket.take_activation_request()
            && let Err(err) = self.submit_ack(0)
        {
            self.socket.request_activation();
            return Err(err);
        }

        // One credit per data WR, returned once the WR completed locally
        // (buffer reclaimed) *and* the peer acknowledged the matching
        // receive completion.
        let finished = self.flow.finished_data();
        let now = Instant::now();

        // Liveness diagnostics: a pending send that stays window-blocked
        // for seconds indicates a flow control stall (peer ACKs missing or
        // completion accounting gone wrong).
        if !self.pending_sends.is_empty() && self.flow.stalled(now) {
            tracing::warn!(
                "flow stall: qp={} pending={} finished={finished} ok={} flow={:?}",
                self.socket.queue_pair.qp_num(),
                self.pending_sends.len(),
                self.socket.state.is_ok(),
                self.flow,
            );
        }

        // Decide whether an ACK is due *before* flushing pending sends so it
        // can piggyback on one of them (saving a standalone WR + CQE + a
        // recv buffer cycle on the peer).
        let mut ack = self.flow.due_ack(now, self.socket.sends_released());

        // Flush pending sends against the *unpublished* finished value:
        // the backlog spends freshly freed credits before
        // `update_send_finished` makes them visible to direct senders, so
        // pending traffic cannot be starved by new sends.
        let flush_result = self.flush_pending(finished, &mut ack);
        self.socket.state.update_send_finished(finished);

        // Send the standalone ACK even when the flush failed (e.g. a
        // transient allocation error): the peer's send window depends on our
        // ACKs, so skipping them would deadlock both sides.
        if let Some(imm) = ack {
            if self.flow.can_submit_ack(imm) {
                self.submit_ack(imm)?;
                self.flow.mark_acked(imm, Instant::now());
            } else if self.flow.should_warn_blocked_ack(now) {
                tracing::warn!(
                    "ack starvation: qp={} ok={} flow={:?}",
                    self.socket.queue_pair.qp_num(),
                    self.socket.state.is_ok(),
                    self.flow,
                );
            }
        }

        flush_result
    }

    /// Flushes pending sends in FIFO order while credits are available,
    /// attaching the due ACK (if any) to the first posted send as
    /// immediate data.
    ///
    /// This is the opportunistic aggregation point: messages only queue
    /// here when the send window was full, so packing whatever is *already
    /// waiting* into one RDMA send amortizes per-WR costs (doorbell, CQE,
    /// recv buffer + credit on the peer) without adding any latency on the
    /// uncontended fast path, which posts directly from the sender task.
    /// Messages are framed, so an aggregate is plain concatenation — and
    /// since credits are per WR, an aggregate consumes a *single* credit,
    /// making aggregation actively relieve the window pressure that caused
    /// the queueing.
    ///
    /// Gather shared buffers directly where the QP supports this. Ordinary
    /// frames coalesce into spare capacity or a scratch buffer, falling
    /// back to a gather list under memory pressure.
    fn flush_pending(&mut self, finished: u64, ack: &mut Option<u32>) -> Result<()> {
        let agg_cap = self.recv_buf_size.min(MAX_AGG_BYTES);
        loop {
            if self.pending_sends.is_empty() {
                // A capped drain can leave messages in the ingress channel.
                // Refill after a batch so remaining SEND credits are usable in
                // this pass, before publishing them to direct senders.
                self.drain_pending();
            }
            if self.pending_sends.is_empty() {
                break;
            }
            match self.socket.state.try_acquire_at(finished) {
                // Pending flushes are always posted signaled (see
                // `post_data`), so the tail flag needs no handling here.
                SendPermit::Granted { .. } => {}
                SendPermit::Full => break,
                SendPermit::Error => {
                    self.pending_sends.clear();
                    break;
                }
            }

            // Determine the FIFO run that fits one aggregate. The first
            // message always counts, even when it alone exceeds `agg_cap`
            // (oversized messages are posted unaggregated below).
            let mut count = 1;
            let mut total = self.pending_sends[0].len();
            if self.msg_aggregation {
                while count < self.pending_sends.len() {
                    let framed = self.pending_sends[count].len();
                    if total + framed > agg_cap {
                        break;
                    }
                    total += framed;
                    count += 1;
                }
            }

            if count < 2 {
                // No aggregation (disabled, oversized, or a single pending
                // message): post directly, no allocation needed.
                let buf = self.pending_sends.pop_front().unwrap();
                self.post_data(buf, ack)?;
                continue;
            }

            // Gather an already-bound run directly from client arenas. One
            // signaled WR retains all claims. Never wait to fill a batch.
            let gather = count.min(self.socket.queue_pair.gather_limit());
            if gather >= 2
                && self
                    .pending_sends
                    .iter()
                    .take(gather)
                    .any(Buffer::is_imported)
            {
                let frames = self.pending_sends.drain(..gather).collect();
                self.post_gather(frames, ack)?;
                continue;
            }

            // Prefer one contiguous SGE. Frames usually sit in buffers with
            // spare capacity, so append the run to the head frame in place.
            if total <= self.pending_sends[0].capacity() {
                let mut agg = self.pending_sends.pop_front().unwrap();
                for _ in 1..count {
                    let frame = self.pending_sends.pop_front().unwrap();
                    agg.extend_from_slice(&frame)?;
                }
                tracing::trace!("aggregating {count} pending messages into one {total}B send");
                self.post_data(agg, ack)?;
                continue;
            }
            // Otherwise allocate one; if the pool cannot, gather existing
            // buffers to preserve aggregation's credit savings.
            match self.socket.rdmabuf_pool.allocate(total) {
                Ok(mut agg) => {
                    agg.set_len(0);
                    for _ in 0..count {
                        let frame = self.pending_sends.pop_front().unwrap();
                        agg.extend_from_slice(&frame)?;
                    }
                    tracing::trace!("aggregating {count} pending messages into one {total}B send");
                    self.post_data(agg, ack)?;
                }
                Err(e) => {
                    // The gather list is capped by the QP's SGE limit; any
                    // remainder of the run is handled on the next loop
                    // iteration.
                    let take = count.min(self.socket.queue_pair.gather_limit());
                    if take < 2 {
                        let buf = self.pending_sends.pop_front().unwrap();
                        self.post_data(buf, ack)?;
                        continue;
                    }
                    tracing::debug!("aggregate allocation failed ({e}); posting a gather list");
                    let frames: Box<[Buffer]> = self.pending_sends.drain(..take).collect();
                    self.post_gather(frames, ack)?;
                }
            }
        }
        Ok(())
    }

    /// Posts a pending data send (one WR = one credit), piggybacking the
    /// due ACK as immediate data when present.
    ///
    /// Always signaled, bypassing the selective signaling interval: pending
    /// flushes only happen when the send window was full, so a flushed send
    /// (especially an aggregate) can be the connection's *last* data WR for
    /// a while. If it were unsignaled, its credit would stay stranded until
    /// an unrelated signaled WR sweeps it — when that happens on both peers
    /// simultaneously, neither side can send, neither receives (so no
    /// ACK-threshold ACKs are posted), and the connection deadlocks until
    /// the 5s keepalive ACK completion finally sweeps the SQ.
    fn post_data(&mut self, buf: Buffer, ack: &mut Option<u32>) -> Result<()> {
        let result = match ack.take() {
            Some(imm) => {
                let posted =
                    self.socket
                        .queue_pair
                        .send_imm(buf, imm, ibv_send_flags::IBV_SEND_SIGNALED);
                if posted.is_ok() {
                    self.flow.mark_acked(imm, Instant::now());
                }
                posted
            }
            None => self
                .socket
                .queue_pair
                .send_signaled(buf, ibv_send_flags::IBV_SEND_SIGNALED),
        };
        result
            .map(|sequence| self.socket.progress.sent(&self.socket, sequence))
            .map_err(|e| {
                tracing::error!("failed to send pending buffer: {e}");
                self.socket.set_error();
                Error::new(
                    ErrorKind::RdmaSendFailed,
                    format!("failed to send pending buffer: {e}"),
                )
            })
    }

    /// Posts an aggregated pending send as one gather-list WR (one WR =
    /// one credit), piggybacking the due ACK as immediate data when
    /// present. Always signaled, for the same reason as [`post_data`].
    ///
    /// [`post_data`]: Self::post_data
    fn post_gather(&mut self, frames: Box<[Buffer]>, ack: &mut Option<u32>) -> Result<()> {
        let imm = ack.take();
        match self.socket.queue_pair.send_gather(frames, imm) {
            Ok(sequence) => {
                self.socket.progress.sent(&self.socket, sequence);
                if let Some(imm) = imm {
                    self.flow.mark_acked(imm, Instant::now());
                }
                Ok(())
            }
            Err(e) => {
                tracing::error!("failed to send gathered pending buffers: {e}");
                self.socket.set_error();
                Err(Error::new(
                    ErrorKind::RdmaSendFailed,
                    format!("failed to send gathered pending buffers: {e}"),
                ))
            }
        }
    }

    /// One signaled keepalive on a newly suspect QP. Preserve the last
    /// standalone credit for returning ACKs. Its completion alone cannot
    /// establish READ progress or restore session preference.
    pub(super) fn probe_send(&mut self, now: Instant) {
        if self.socket.sends_released()
            && self.flow.can_submit_ack(0)
            && self.try_post_ack(0).is_ok()
        {
            self.flow.mark_acked(0, now);
        }
    }

    // A rejected optional keepalive produces no CQE. It can encounter a
    // full SQ during a stall and must not turn the hint into a hard close.
    fn try_post_ack(&mut self, imm_data: u32) -> ruapc_rdma::Result<()> {
        let ret = self
            .socket
            .queue_pair
            .send_imm_only(imm_data, ibv_send_flags::IBV_SEND_SIGNALED);
        self.flow.ack_posted(ret.is_ok());
        ret
    }

    fn submit_ack(&mut self, imm_data: u32) -> Result<()> {
        match self.try_post_ack(imm_data) {
            Ok(()) => Ok(()),
            Err(err) => {
                tracing::error!("submit ack error: {err}");
                self.socket.set_error();
                Err(Error::new(
                    ErrorKind::RdmaSendFailed,
                    format!("failed to post ack: {err}"),
                ))
            }
        }
    }

    /// Fails expired READ waiters and moves the QP to ERR. Posted memory and
    /// permits stay held until completion processing or successful QP destruction.
    pub(super) fn sweep_read_timeouts(&self, now: Instant) {
        self.socket.sweep_large_transfers(now);
        // Skip the scan while every READ permit is available: no accepted WR
        // can carry a deadline. A READ starting after this check is covered by
        // the next sweep; an accepted WR retains its SQ permit until completion
        // processing. Idle QPs likewise skip pending-list pruning, which a
        // bounded registration cadence handles instead of a sweep.
        if self.socket.read_credits.is_idle() {
            return;
        }
        if self.socket.expire_read_batches(now) {
            tracing::error!(
                "RDMA READ timeout on qp={}, moving connection to error state",
                self.socket.queue_pair.qp_num()
            );
            self.socket.set_error();
        }
    }

    /// Starts the provider flush on the thread that owns receive reposting.
    pub(super) fn start_error_flush(&mut self) {
        if !self.qp_error_requested {
            self.qp_error_requested = true;
            super::set_qp_error(&self.socket);
        }
    }

    /// Whether this connection can be torn down.
    ///
    /// Requires a provider ERR request, settled ACK/receive counters, no
    /// pending sends, and closed, idle READ admission with no pending batches.
    /// Waiting for every SQ permit covers posters paused before registering their batch;
    /// earlier removal would lose their completions and NIC permits.
    /// Successfully completed unsignaled SENDs may still own buffers until
    /// the QP is destroyed.
    pub(super) fn ready_to_remove(&mut self) -> bool {
        !self.socket.state.is_ok()
            && self.qp_error_requested
            && self.flow.flushed()
            && self.pending_sends.is_empty()
            && self.socket.read_credits.is_closed()
            && self.socket.read_credits.is_idle()
            && !self.socket.queue_pair.has_pending_reads()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "metrics")]
    use crate::test_utils::{DebugValue, TestRecorder};
    use crate::{Context, SocketPoolConfig};
    use std::time::Duration;

    #[tokio::test]
    async fn registered_connection_drop_fails_its_waiters() {
        let config = SocketPoolConfig {
            rdma: None,
            ..Default::default()
        };
        let ctx = Context::create(&config).unwrap();
        let state = &ctx.state;
        let (id, receiver) = state.waiter.alloc(Duration::from_secs(30));
        state.waiter.bind_connection(id, 42);
        let (other_id, other_receiver) = state.waiter.alloc(Duration::from_secs(30));
        state.waiter.bind_connection(other_id, 43);

        let register_and_drop = || {
            let registration = RegisteredConnection::new(state.clone(), 42);
            assert_eq!(state.waiter.pending_count(), 2);
            // The poller owns this guard; clearing its connection registry drops
            // it on both ordinary removal and any provider-error exit.
            drop(registration);
        };
        #[cfg(feature = "metrics")]
        {
            let recorder = TestRecorder::new();
            metrics::with_local_recorder(&recorder, register_and_drop);
            let metrics = recorder.snapshot();
            let (_, _, _, value) = metrics
                .iter()
                .find(|(key, ..)| key.name() == "ruapc.connections.active")
                .unwrap();
            assert!(matches!(value, DebugValue::Gauge(value) if *value == 0.0));
        }
        #[cfg(not(feature = "metrics"))]
        register_and_drop();

        assert_eq!(
            receiver.recv().await.unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(
            state.waiter.pending_count(),
            1,
            "other connections remain pending"
        );
        drop(other_receiver);
    }
}
