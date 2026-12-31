//! Bandwidth admission and transport acceptance for direct and forwarded sends.

#[cfg(target_os = "linux")]
use crate::sockets::TrySubmit;
#[cfg(target_os = "linux")]
use std::sync::RwLockReadGuard;
use std::{sync::Arc, time::Instant};

use ruapc_rdma::ibv_send_flags;
use ruapc_wire::{EncodePayload, EncodedPayload, RdmaBinding};
#[cfg(test)]
use serde::Serialize;
#[cfg(target_os = "linux")]
use tokio::sync::mpsc::error::TrySendError;

use super::{
    RdmaSocket,
    encode::{Encoded, InlineFrame},
};
use crate::{
    Buffer, Error, ErrorKind, MsgMeta, State,
    rdma::{SendPermit, SendReservations, SourceGuard},
    sockets::{SendRequest, SubmitError, SubmitResult, wait_for_slot},
};

impl RdmaSocket {
    /// Only application attachments can defer SEND admission to the peer's
    /// actual READs. Probes and reverse writes always pay before submission.
    pub(crate) async fn admit_source(
        &self,
        bytes: u64,
        remote_write: bool,
        binding: RdmaBinding,
        deadline: Instant,
        reservations: &mut SendReservations,
    ) -> SubmitResult<Option<SourceGuard>> {
        let write = if remote_write {
            Some(self.admit_remote_write(binding, deadline).await?)
        } else if binding == RdmaBinding::Session
            && self.bandwidth_limiter.source_slots.peer_reads.is_some()
        {
            return Ok(Some(SourceGuard::PeerReads(Default::default())));
        } else {
            None
        };
        self.reserve_send_bandwidth(bytes, Some(deadline), binding, reservations)
            .await?;
        Ok(write.map(|slot| SourceGuard::remote_write(slot, reservations, bytes)))
    }

    /// Bound reverse calls on the source NIC before spending port bandwidth.
    /// Never borrow local READ credits here. The peer may itself be waiting
    /// for us to READ its source in the opposite direction.
    pub(crate) async fn admit_remote_write(
        &self,
        binding: RdmaBinding,
        deadline: Instant,
    ) -> SubmitResult<tokio::sync::OwnedSemaphorePermit> {
        self.check_route(binding)?;
        let slots = &self.bandwidth_limiter.source_slots.remote_writes;
        let permit = match slots.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                #[cfg(feature = "metrics")]
                let _timer = crate::rdma::read_metrics::Wait::start(
                    &self.bandwidth_limiter.metrics.remote_write_slot,
                );
                tokio::select! {
                    biased;
                    failure = self.send_closed(binding) => return Err(failure),
                    () = tokio::time::sleep_until(deadline.into()) => return Err(ErrorKind::Timeout.into()),
                    permit = slots.clone().acquire_owned() => permit.map_err(|_| SubmitError::closed())?,
                }
            }
        };
        // The permit may be ready even though this task resumed too late.
        if Instant::now() >= deadline {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(permit)
    }

    /// Charge this port for the advertised source length, the planned
    /// remote write or the encoded large payload. With peer read credits,
    /// application read attachments defer this charge to each READ batch.
    pub(crate) async fn reserve_send_bandwidth(
        &self,
        bytes: u64,
        request_deadline: Option<Instant>,
        binding: RdmaBinding,
        reservations: &mut SendReservations,
    ) -> SubmitResult<()> {
        // A probe stays on one QP after acceptance. Before acceptance its
        // caller can retry on a sibling sharing the same port reservation.
        self.check_route(binding)?;
        let ready = reservations.reserve(&self.bandwidth_limiter, bytes, request_deadline)?;
        if ready > Instant::now() {
            tokio::select! {
                biased;
                failure = self.send_closed(binding) => return Err(failure),
                () = self.bandwidth_limiter.wait_send_until(ready) => {}
            }
        }
        if request_deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn send<P: Serialize>(
        self: &Arc<Self>,
        meta: &mut MsgMeta,
        payload: &P,
        state: &Arc<State>,
    ) -> crate::Result<()> {
        self.send_on_path(
            RdmaBinding::Path,
            meta,
            payload,
            state,
            None,
            &mut SendReservations::default(),
        )
        .await
        .map_err(SubmitError::into_error)
    }

    pub(crate) fn send_on_path(
        self: &Arc<Self>,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        payload: impl EncodePayload + Copy,
        state: &Arc<State>,
        response_deadline: Option<Instant>,
        reservations: &mut SendReservations,
    ) -> impl Future<Output = SubmitResult<()>> {
        self.send_encoded(
            binding,
            meta,
            move |meta, by| self.serialize_msg(binding, meta, payload, by),
            state,
            response_deadline,
            reservations,
        )
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn send_forwarded(
        self: &Arc<Self>,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        forward: &crate::managed::Forward,
        state: &Arc<State>,
        reservations: &mut SendReservations,
    ) -> impl Future<Output = SubmitResult<()>> {
        self.send_encoded(
            binding,
            meta,
            move |meta, by| {
                if let Some(blocks) = forward.claim_blocks()? {
                    self.frame_body_blocks(binding, meta, blocks, by)
                } else if let Some(buffer) = forward.claim_payload()? {
                    self.frame_shared(
                        binding,
                        meta,
                        buffer,
                        forward
                            .payload
                            .contiguous()
                            .ok_or(ErrorKind::InvalidArgument)?,
                        by,
                    )
                } else {
                    self.serialize_msg(binding, meta, &forward.payload, by)
                }
            },
            state,
            None,
            reservations,
        )
    }

    pub(in crate::rdma) async fn send_encoded(
        self: &Arc<Self>,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        encode: impl FnOnce(&mut MsgMeta, Option<Instant>) -> SubmitResult<Encoded>,
        state: &Arc<State>,
        response_deadline: Option<Instant>,
        reservations: &mut SendReservations,
    ) -> SubmitResult<()> {
        if meta.is_req() {
            Self::check_delivery_method(&meta.method)?;
        }
        let request = SendRequest::bind(meta, &state.waiter, self.rpc_id(binding));
        self.check_route(binding)?;
        let request = request?;
        if binding == RdmaBinding::Session
            && meta.is_req()
            && self.session.has_unconfirmed_retirement()
        {
            meta.set_prefer_rdma_ingress(true);
        }
        let deadline = request.deadline().or(response_deadline);
        if response_deadline.is_some_and(|by| Instant::now() >= by) {
            return Err(ErrorKind::Timeout.into());
        }
        let encoded = encode(meta, deadline)?;
        self.check_route(binding)?;
        match encoded {
            Encoded::Inline(frame) => self.send_buffer(meta, frame, &request, deadline).await,
            Encoded::Remote(body) => {
                request.check()?;
                // Keep the rendezvous state out of every inline send's future.
                Box::pin(self.deliver(meta, body, &request, deadline, reservations)).await
            }
        }
    }

    /// Continue the same inline submission after taking it out of a failed
    /// QP's software queue. Only the metadata changes. Never call the user's
    /// serializer or claim a managed request a second time.
    pub(in crate::rdma) async fn resume_unposted(
        &self,
        meta: &mut MsgMeta,
        payload: &[u8],
        request: &SendRequest<'_>,
    ) -> SubmitResult<()> {
        self.check_route(RdmaBinding::Session)?;
        request.refresh(meta)?;
        // The failed QP may still be selectable at the receiver.
        if self.session.has_unconfirmed_retirement() {
            meta.set_prefer_rdma_ingress(true);
        }
        let encoded = self.serialize_msg(
            RdmaBinding::Session,
            meta,
            EncodedPayload(payload),
            request.deadline(),
        )?;
        let Encoded::Inline(frame) = encoded else {
            return Err(ErrorKind::SerializeFailed.into());
        };
        self.send_buffer(meta, frame, request, request.deadline())
            .await
    }

    /// On error no bytes have been accepted. After success all subsequent
    /// failures belong to the connection/waiter, never the retryable send path.
    pub(super) async fn send_buffer(
        &self,
        meta: &mut MsgMeta,
        mut frame: InlineFrame,
        request: &SendRequest<'_>,
        deadline: Option<Instant>,
    ) -> SubmitResult<()> {
        let binding = meta.rdma_binding();
        // Only compete for the submission gate when a direct post could use
        // a credit. This snapshot never authorizes a post: a competing sender
        // can take the last credit, and a newly free credit can drain the FIFO.
        if !self.state.window_full() {
            let _submission = self.begin_submission(binding)?;
            // Do not consume a send-window credit for an expired request.
            request.check_before_send(deadline)?;
            let Some(buffer) = self.try_post(meta, frame.buffer)? else {
                return Ok(());
            };
            frame.buffer = buffer;
        }
        // Window exhausted: hand the framed message to the poll
        // thread, which flushes (and opportunistically aggregates)
        // pending sends as credits free up.
        let Ok(slot) = self.pending_sender.try_reserve() else {
            // Keep both the frame and reservation state out of the common
            // submission future once a full queue forces this send to park.
            if binding == RdmaBinding::Session {
                self.check_route(binding)?;
            }
            request.check_before_send(deadline)?;
            return Box::pin(async move {
                let slot = wait_for_slot(&self.pending_sender, deadline, self.send_closed(binding))
                    .await?;
                self.enqueue_frame(slot, meta, frame, request, deadline)
            })
            .await;
        };
        self.enqueue_frame(slot, meta, frame, request, deadline)
    }

    fn enqueue_frame(
        &self,
        slot: tokio::sync::mpsc::Permit<'_, Buffer>,
        meta: &mut MsgMeta,
        mut frame: InlineFrame,
        request: &SendRequest<'_>,
        deadline: Option<Instant>,
    ) -> SubmitResult<()> {
        let binding = meta.rdma_binding();
        if !self.state.is_ok() {
            // A session submission checks route eligibility first. Physical
            // submissions check the deadline before observing the closed QP.
            if binding == RdmaBinding::Path {
                request.check_before_send(deadline)?;
            }
            return Err(SubmitError::closed());
        }
        {
            let _submission = self.begin_submission(binding)?;
            let old_timeout = meta.timeout_ms;
            if request.deadline().is_some() {
                // Refresh checks both the live waiter and the clock. The same
                // check can authorize enqueue when the wire bytes still match.
                request.refresh(meta)?;
            } else {
                request.check_before_send(deadline)?;
            }
            if meta.timeout_ms == old_timeout {
                return self.enqueue(slot, frame.buffer);
            }
        }
        // Re-encoding can allocate and move a large inline payload. Do it
        // outside the gate, then revalidate before publishing the changed frame.
        frame.refresh_timeout(meta)?;
        let _submission = self.begin_submission(binding)?;
        request.check_before_send(deadline)?;
        self.enqueue(slot, frame.buffer)
    }

    // Direct and managed traffic must consume exactly the same window
    // credits and use the same selective signaling and failure rules.
    // Hold the submission gate across the last deadline check and post.
    fn try_post(&self, meta: &MsgMeta, buffer: Buffer) -> SubmitResult<Option<Buffer>> {
        match self.state.try_acquire() {
            SendPermit::Granted { window_tail } => {
                // The last credit can post first. Recheck fullness in SQ
                // order so that whichever WR actually closes the window
                // produces a CQE. Imported buffers must also settle on idle.
                let forced = window_tail || buffer.is_imported();
                let posted = self.qp().send_with_signal_if(
                    buffer,
                    ibv_send_flags::IBV_SEND_SIGNALED,
                    || forced || self.progress.signal_first() || self.state.window_full(),
                );
                // The window credit cannot be refunded: a rejected WR never
                // completes or gets acknowledged, so the window would shrink
                // permanently. Fail the connection like the poller's posts do;
                // the request was not accepted and remains retryable.
                let (sequence, tracked) = posted.map_err(|e| {
                    self.set_error();
                    SubmitError::PathLost(Error::new(ErrorKind::RdmaSendFailed, e.to_string()))
                })?;
                if tracked {
                    self.progress.sent(self, sequence);
                }
                if meta.is_req() && meta.rdma_binding() == RdmaBinding::Session {
                    self.progress.submitted_request(meta.msgid);
                }
                return Ok(None);
            }
            SendPermit::Error => return Err(SubmitError::closed()),
            SendPermit::Full => {}
        }
        Ok(Some(buffer))
    }

    fn enqueue(
        &self,
        slot: tokio::sync::mpsc::Permit<'_, Buffer>,
        buffer: Buffer,
    ) -> SubmitResult<()> {
        if !self.state.is_ok() {
            return Err(SubmitError::closed());
        }
        slot.send(buffer);
        Ok(())
    }

    /// Each frame already has a completion slot bound to this session.
    /// A full queue is a pre-acceptance miss for the entire buffer.
    #[cfg(target_os = "linux")]
    pub(crate) fn try_submit_frames(
        &self,
        meta: &MsgMeta,
        buffer: Buffer,
        deadline: Instant,
    ) -> SubmitResult<TrySubmit> {
        let _submission = self.begin_framed_send(meta, buffer.len())?;
        if !Self::timeout_matches(meta, deadline) {
            return Ok(TrySubmit::Deferred);
        }
        if let Some(buffer) = self.try_post(meta, buffer)? {
            match self.pending_sender.try_reserve() {
                Ok(slot) if Self::timeout_matches(meta, deadline) => self.enqueue(slot, buffer)?,
                Ok(_) => return Ok(TrySubmit::Deferred),
                Err(TrySendError::Full(())) => return Ok(TrySubmit::Deferred),
                Err(TrySendError::Closed(())) => return Err(SubmitError::closed()),
            }
        }
        Ok(TrySubmit::Accepted)
    }

    /// Gather independently claimed frames under a single window credit.
    /// If the window is full, reserve a queue slot for *every* frame before
    /// publishing any of them. The poller can regroup queued frames.
    #[cfg(target_os = "linux")]
    pub(crate) fn try_submit_gather(
        &self,
        meta: &MsgMeta,
        frames: Box<[Buffer]>,
        deadline: Instant,
    ) -> SubmitResult<TrySubmit> {
        if !(2..=self.gather_limit()).contains(&frames.len()) {
            return Err(ErrorKind::InvalidArgument.into());
        }
        let _submission = self.begin_framed_send(meta, frames.iter().map(Buffer::len).sum())?;
        if !Self::timeout_matches(meta, deadline) {
            return Ok(TrySubmit::Deferred);
        }
        match self.state.try_acquire() {
            SendPermit::Error => return Err(SubmitError::closed()),
            SendPermit::Granted { .. } => {
                // Always signaled. The QP holds every imported buffer until
                // completion, even if the application cancels the entire group.
                let sequence = self.qp().send_gather(frames, None).map_err(|e| {
                    self.set_error();
                    SubmitError::PathLost(Error::new(ErrorKind::RdmaSendFailed, e.to_string()))
                })?;
                self.progress.sent(self, sequence);
            }
            SendPermit::Full => {
                let slots = match self.pending_sender.try_reserve_many(frames.len()) {
                    Ok(slots) => slots,
                    Err(TrySendError::Full(())) => return Ok(TrySubmit::Deferred),
                    Err(TrySendError::Closed(())) => return Err(SubmitError::closed()),
                };
                if !self.state.is_ok() {
                    return Err(SubmitError::closed());
                }
                if !Self::timeout_matches(meta, deadline) {
                    return Ok(TrySubmit::Deferred);
                }
                // From the first publication on, acceptance is final for
                // the whole group. No fallible step may restart a suffix.
                for (slot, frame) in slots.zip(frames.into_vec()) {
                    slot.send(frame);
                }
            }
        }
        Ok(TrySubmit::Accepted)
    }

    // The delivery service constructs its own physical-QP RPC envelopes.
    // Ordinary calls from applications and daemon workers use these send paths.
    fn check_delivery_method(method: &str) -> SubmitResult<()> {
        if ruapc_wire::frame::is_delivery_method(method) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("reserved RDMA delivery method {method}"),
            )
            .into());
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn begin_framed_send(
        &self,
        meta: &MsgMeta,
        len: usize,
    ) -> SubmitResult<Option<RwLockReadGuard<'_, ()>>> {
        let binding = RdmaBinding::Session;
        Self::check_delivery_method(&meta.method)?;
        if Self::application_binding(&meta.method) != binding || len > self.max_msg_size {
            return Err(ErrorKind::InvalidArgument.into());
        }
        self.begin_submission(binding)
    }

    // All frames share one budget. Re-encode with the remaining time if
    // the original metadata became stale before transport acceptance.
    #[cfg(target_os = "linux")]
    fn timeout_matches(meta: &MsgMeta, deadline: Instant) -> bool {
        crate::client::wire_timeout_ms(deadline.saturating_duration_since(Instant::now()))
            == meta.timeout_ms
            && meta.timeout_ms != 0
    }
}

#[cfg(test)]
mod tests {
    use super::super::ReadCredits;
    use super::*;
    use crate::sockets::reserve_send;
    use tokio::sync::Semaphore;

    #[tokio::test]
    async fn queue_reservation_wakes_on_connection_close_without_closing_shared_nic() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 1);
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        sender.try_send(1).unwrap();
        let acquiring = reserve_send(&sender, None, || async {
            credits.closed().await;
            SubmitError::closed()
        });
        tokio::pin!(acquiring);
        assert!(futures_util::poll!(&mut acquiring).is_pending());

        credits.close();
        assert_eq!(
            acquiring.await.unwrap_err().into_error().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(receiver.try_recv().unwrap(), 1);
        assert!(receiver.try_recv().is_err());
        assert!(!device.is_closed());
        assert_eq!(device.available_permits(), 2);
    }

    #[tokio::test]
    async fn queue_reservation_observes_connection_closed_before_first_poll() {
        let credits = ReadCredits::new(Arc::new(Semaphore::new(2)), 1);
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        sender.try_send(1).unwrap();
        let acquiring = reserve_send(&sender, None, || async {
            credits.closed().await;
            SubmitError::closed()
        });
        credits.close();

        assert_eq!(
            acquiring.await.unwrap_err().into_error().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(receiver.try_recv().unwrap(), 1);
        assert!(receiver.try_recv().is_err());
    }
}
