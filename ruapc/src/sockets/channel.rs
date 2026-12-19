//! Shared send-queue ownership for TCP, WebSocket and HTTP/2 connections.

use std::{future::Future, sync::Arc, time::Instant};

use bytes::BytesMut;
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc};
use tokio_util::sync::CancellationToken;

use super::{ConnectionLifecycle, Outbound, SendRequest, reserve_send, send_queue::wait_for_slot};
use crate::{Error, ErrorKind, MsgFlags, MsgMeta, Result, Waiter, msg::frame};

/// Wire-byte budget shared by producers preparing payloads, queued frames,
/// and the carrier writing them. A frame can own 1 MiB of gathered bytes:
/// reserving before gathering prevents concurrent producers from each
/// allocating a full frame while waiting for queue capacity.
const MAX_QUEUED_DATA_BYTES: usize = 8 << 20;

/// An occupied queue entry covers a small message. Only messages that
/// outgrow it need a second reservation. Leave enough room for one legal
/// maximum-size frame, independently of the data-frame budget.
const SMALL_MESSAGE_BYTES: usize = 16 << 10;
const MAX_QUEUED_MESSAGE_BYTES: usize = frame::MAX_MSG_SIZE;

/// Stop admitting new handlers at one queue of blocked replies. Allow a
/// further queue of results from calls already running when that happens.
/// This is independent of the allowance for rejections and acknowledgements.
pub(super) const STREAM_QUEUE_CAPACITY: usize = 1024;
const MAX_WAITING_REPLIES: usize = 2 * STREAM_QUEUE_CAPACITY;

/// A receiver must keep reading when its send queue is full. Limit tasks
/// holding a deferred rejection or data acknowledgement per connection.
pub(crate) const MAX_DEFERRED_RESPONSES: usize = STREAM_QUEUE_CAPACITY;

#[derive(Debug)]
pub(crate) struct ChannelConnection {
    sender: mpsc::Sender<Outbound>,
    lifecycle: ConnectionLifecycle,
    /// The transport's name in error messages.
    transport: &'static str,
    /// Data-frame bytes that may still be queued, one permit per byte. A
    /// frame that has to wait keeps its place: it takes the bytes that are
    /// free and those released next, so no later frame, however small, is
    /// admitted before it. A frame that fits at once does not wait.
    data_bytes: Arc<Semaphore>,
    message_bytes: Arc<Semaphore>,
    waiting_replies: Semaphore,
    /// Responses that may still be handed to a task; see
    /// [`MAX_DEFERRED_RESPONSES`].
    deferred_responses: Arc<Semaphore>,
}

impl ChannelConnection {
    pub(crate) fn new(sender: mpsc::Sender<Outbound>, transport: &'static str) -> Self {
        Self {
            sender,
            lifecycle: ConnectionLifecycle::new(),
            transport,
            data_bytes: Arc::new(Semaphore::new(MAX_QUEUED_DATA_BYTES)),
            message_bytes: Arc::new(Semaphore::new(MAX_QUEUED_MESSAGE_BYTES)),
            waiting_replies: Semaphore::new(MAX_WAITING_REPLIES),
            deferred_responses: Arc::new(Semaphore::new(MAX_DEFERRED_RESPONSES)),
        }
    }

    pub(crate) fn conn_id(&self) -> u64 {
        self.lifecycle.conn_id()
    }

    pub(crate) fn request_close(&self) {
        self.lifecycle.request_close();
    }

    pub(crate) fn close_once(&self) -> bool {
        self.lifecycle.close_once()
    }

    /// While dispatching a batch, only an explicit shutdown signal needs
    /// to interrupt the reader. The carrier watches for queue teardown.
    pub(crate) fn close_requested(&self) -> bool {
        self.lifecycle.is_closed()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.close_requested() || self.sender.is_closed()
    }

    /// Completes once teardown marked this connection closed.
    ///
    /// Transport loops race their I/O against this future so that one
    /// direction failing ends the other one. Each loop keeps the queue's only
    /// sender alive through its `Arc<ChannelConnection>`, so a loop cannot wait
    /// for the queue to close while it is the one that would have to drop the
    /// sender.
    pub(crate) async fn closed(&self) {
        self.lifecycle.closed().await
    }

    /// A carrier can own the shutdown signal without retaining a sender.
    pub(super) fn child_token(&self) -> CancellationToken {
        self.lifecycle.child_token()
    }

    /// Charge large frames incrementally, before the encoder grows its
    /// buffer. Never block with a partially serialized frame or a queue slot
    /// held. Small replies, including overload errors, need no byte permits.
    pub(super) fn encode_message(
        &self,
        meta: &MsgMeta,
        payload: &impl Serialize,
    ) -> Result<Outbound> {
        let mut queued: Option<OwnedSemaphorePermit> = None;
        let bytes = frame::encode_with_reservation(meta, payload, SMALL_MESSAGE_BYTES, |needed| {
            let total = needed.next_multiple_of(SMALL_MESSAGE_BYTES);
            let held = queued.as_ref().map_or(0, OwnedSemaphorePermit::num_permits);
            let extra = self
                .message_bytes
                .clone()
                .try_acquire_many_owned((total - held) as u32)
                .map_err(|_| {
                    Error::new(
                        ErrorKind::Overloaded,
                        "stream message byte budget exhausted".into(),
                    )
                })?;
            match &mut queued {
                Some(permits) => permits.merge(extra),
                None => queued = Some(extra),
            }
            Ok::<_, Error>(total)
        })?;
        let frame = Outbound::from(bytes);
        Ok(match queued {
            Some(permits) => frame.admitted(permits),
            None => frame,
        })
    }

    /// A hint for dispatch. A handler that was already running must
    /// separately acquire a permit if its reply needs to wait.
    pub(crate) fn replies_saturated(&self) -> bool {
        self.waiting_replies.available_permits() <= MAX_WAITING_REPLIES - STREAM_QUEUE_CAPACITY
    }

    fn try_response(&self, deadline: Option<Instant>) -> Result<Option<ResponseSlot<'_>>> {
        if deadline.is_some_and(|end| end <= Instant::now()) {
            return Err(ErrorKind::Timeout.into());
        }
        match self.sender.try_reserve() {
            Ok(permit) => {
                self.check_open()?;
                Ok(Some(ResponseSlot {
                    channel: self,
                    permit,
                    deadline,
                }))
            }
            Err(mpsc::error::TrySendError::Closed(())) => Err(ErrorKind::ConnectionClosed.into()),
            Err(mpsc::error::TrySendError::Full(())) => Ok(None),
        }
    }

    /// Only the cold path needs the timer, close notification and wait guard.
    pub(crate) async fn reserve_response(
        &self,
        deadline: Option<Instant>,
    ) -> Result<ResponseSlot<'_>> {
        if let Some(slot) = self.try_response(deadline)? {
            return Ok(slot);
        }
        Box::pin(self.wait_for_reply_slot(deadline)).await
    }

    #[cold]
    async fn wait_for_reply_slot(&self, deadline: Option<Instant>) -> Result<ResponseSlot<'_>> {
        self.check_open()?;
        let _waiting = self
            .waiting_replies
            .try_acquire()
            .map_err(|_| ErrorKind::Overloaded)?;
        let permit = wait_for_slot(&self.sender, deadline, self.closed()).await?;
        self.check_open()?;
        Ok(ResponseSlot {
            channel: self,
            permit,
            deadline,
        })
    }

    /// Receive loops must keep reading while their own send queue is full.
    /// Share one deferral limit between rejections and data acknowledgements.
    /// The caller must end this connection if deferral is exhausted.
    pub(crate) fn send_or_defer(
        self: &Arc<Self>,
        meta: MsgMeta,
        payload: Result<()>,
        deadline: Option<Instant>,
    ) -> Result<()> {
        if let Some(slot) = self.try_response(deadline)? {
            return slot.send(&meta, &payload);
        }
        self.check_open()?;
        let slot = self.try_defer_response().ok_or_else(|| {
            Error::new(
                ErrorKind::Overloaded,
                "too many pending stream responses".into(),
            )
        })?;
        let channel = self.clone();
        tokio::spawn(async move {
            let _slot = slot;
            if let Ok(permit) = wait_for_slot(&channel.sender, deadline, channel.closed()).await {
                let response = ResponseSlot {
                    channel: &channel,
                    permit,
                    deadline,
                };
                let _ = response.send(&meta, &payload);
            }
        });
        Ok(())
    }

    /// Reserves capacity within the request's budget, then encodes and commits
    /// without yielding. Responses have no local response waiter or deadline.
    pub(crate) async fn send(
        &self,
        meta: &mut MsgMeta,
        waiter: &Waiter,
        encode: impl FnOnce(&MsgMeta) -> Result<Outbound>,
    ) -> Result<()> {
        // Bind before checking closure: a concurrent teardown must see this
        // request, or this check must reject it. Reversing the order loses
        // the eager failure when the connection closes between the two.
        let request = SendRequest::bind(meta, waiter, self.conn_id());
        self.check_open()?;
        let request = request?;
        let permit = match self.sender.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(ErrorKind::ConnectionClosed.into());
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                let permit =
                    reserve_send(&self.sender, request.deadline(), || self.lifecycle.closed())
                        .await?;
                self.check_open()?;
                request.refresh(meta)?;
                permit
            }
        };
        let frame = encode(meta)?;
        // Serialization can take time or run application code. Recheck both
        // conditions before synchronous submission, even on the fast path.
        self.check_open()?;
        request.check()?;
        permit.send(frame);
        Ok(())
    }

    /// Reserves the wire bytes of one frame before gathering its payload.
    /// The producer takes a queue entry only once it has a complete frame.
    pub(crate) async fn reserve_data(
        &self,
        bytes: usize,
        deadline: Instant,
    ) -> Result<DataReservation<'_>> {
        self.check_open()?;
        if deadline <= Instant::now() {
            return Err(ErrorKind::Timeout.into());
        }
        if bytes > MAX_QUEUED_DATA_BYTES {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "data frame exceeds the connection's byte budget".into(),
            ));
        }
        let permits = bytes as u32;
        let queued = match self.data_bytes.clone().try_acquire_many_owned(permits) {
            Ok(queued) => Ok(queued),
            Err(TryAcquireError::Closed) => Err(ErrorKind::ConnectionClosed.into()),
            // Keep the timer out of every frame's future, as `reserve_send`
            // does: only a full budget waits.
            Err(TryAcquireError::NoPermits) => {
                Box::pin(self.wait_for_bytes(permits, deadline)).await
            }
        }?;
        Ok(DataReservation {
            channel: self,
            queued,
            deadline,
        })
    }

    #[cold]
    async fn wait_for_bytes(
        &self,
        permits: u32,
        deadline: Instant,
    ) -> Result<OwnedSemaphorePermit> {
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline.into()) => Err(ErrorKind::Timeout.into()),
            () = self.lifecycle.closed() => Err(ErrorKind::ConnectionClosed.into()),
            queued = self.data_bytes.clone().acquire_many_owned(permits) => queued
                .map_err(|_| ErrorKind::ConnectionClosed.into()),
        }
    }

    /// Reserves room for one response that will wait in a task of its own for
    /// send-queue capacity, until the returned permit is dropped. `None`
    /// means the connection already has [`MAX_DEFERRED_RESPONSES`] of them.
    pub(crate) fn try_defer_response(&self) -> Option<OwnedSemaphorePermit> {
        self.deferred_responses.clone().try_acquire_owned().ok()
    }

    fn check_open(&self) -> Result<()> {
        if self.is_closed() {
            return Err(Error::new(
                ErrorKind::ConnectionClosed,
                format!("{} connection is closed", self.transport),
            ));
        }
        Ok(())
    }
}

/// A queue slot for exactly one response. Encoding and commit do not yield.
pub(crate) struct ResponseSlot<'a> {
    channel: &'a ChannelConnection,
    permit: mpsc::Permit<'a, Outbound>,
    deadline: Option<Instant>,
}

impl ResponseSlot<'_> {
    pub(crate) fn reply(self, meta: MsgMeta, payload: &impl Serialize) -> Result<()> {
        debug_assert!(meta.is_rsp());
        match self.channel.encode_message(&meta, payload) {
            Ok(frame) => self.commit(frame),
            Err(error) => self.encoding_failed(meta, error),
        }
    }

    // An encoding failure has not consumed the slot. Reuse it for one
    // bounded framework error and report the original failure to metrics.
    #[cold]
    fn encoding_failed(self, mut meta: MsgMeta, error: Error) -> Result<()> {
        meta.flags.insert(MsgFlags::IsFrameworkError);
        self.send(&meta, &Err::<(), _>(Error::kind(error.kind.clone())))?;
        Err(error)
    }

    fn send(self, meta: &MsgMeta, payload: &impl Serialize) -> Result<()> {
        debug_assert!(meta.is_rsp());
        let frame = self.channel.encode_message(meta, payload)?;
        self.commit(frame)
    }

    fn commit(self, frame: Outbound) -> Result<()> {
        // Serialization can run application code, close the connection or
        // consume the remaining budget.
        self.channel.check_open()?;
        if self.deadline.is_some_and(|end| end <= Instant::now()) {
            return Err(ErrorKind::Timeout.into());
        }
        self.permit.send(frame);
        Ok(())
    }
}

/// Holds byte capacity through frame preparation, queueing, and carrier I/O.
pub(crate) struct DataReservation<'a> {
    channel: &'a ChannelConnection,
    queued: OwnedSemaphorePermit,
    deadline: Instant,
}

impl DataReservation<'_> {
    /// The gather operation owns its byte reservation through the copy and
    /// returns it with the filled frame for transport admission.
    pub(crate) async fn send_gathered<F>(
        self,
        gather: impl FnOnce(OwnedSemaphorePermit) -> F,
    ) -> Result<()>
    where
        F: Future<Output = Result<(BytesMut, OwnedSemaphorePermit)>>,
    {
        let (bytes, queued) = gather(self.queued).await?;
        Self { queued, ..self }.send(bytes.freeze().into()).await
    }

    pub(crate) async fn send(self, frame: Outbound) -> Result<()> {
        if frame.byte_len() != self.queued.num_permits() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "data frame length differs from its reservation".into(),
            ));
        }
        let permit = reserve_send(&self.channel.sender, Some(self.deadline), || {
            self.channel.closed()
        })
        .await?;
        self.channel.check_open()?;
        if self.deadline <= Instant::now() {
            return Err(ErrorKind::Timeout.into());
        }
        permit.send(frame.admitted(self.queued));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, time::Duration};

    use bytes::Bytes;

    use super::*;
    use crate::{
        Context, Message, MsgFlags, Socket, SocketPoolConfig,
        msg::frame::parse_message,
        sockets::{tcp::TcpSocket, test_util::Sent},
    };

    impl ChannelConnection {
        async fn send_data(&self, frame: Outbound, deadline: Instant) -> Result<()> {
            self.reserve_data(frame.byte_len(), deadline)
                .await?
                .send(frame)
                .await
        }
    }

    #[tokio::test]
    async fn large_messages_keep_their_budget_until_written_and_leave_small_replies_room() {
        let (sender, mut rx) = mpsc::channel(3);
        let mut channel = ChannelConnection::new(sender, "test");
        let capacity = SMALL_MESSAGE_BYTES * 2;
        channel.message_bytes = Arc::new(Semaphore::new(capacity));
        let meta = MsgMeta {
            flags: MsgFlags::IsRsp | MsgFlags::UseMessagePack,
            ..Default::default()
        };
        let slot = async || channel.reserve_response(None).await.unwrap();
        let large = "x".repeat(SMALL_MESSAGE_BYTES);
        slot().await.send(&meta, &large).unwrap();
        assert_eq!(channel.message_bytes.available_permits(), 0);
        let frame = rx.try_recv().unwrap().into_bytes();
        assert_eq!(frame, frame::encode(&meta, &large).unwrap());
        assert_eq!(
            slot().await.send(&meta, &large).unwrap_err().kind,
            ErrorKind::Overloaded
        );
        assert_eq!(channel.sender.capacity(), 3);

        slot().await.send(&meta, &()).unwrap();
        assert_eq!(queued(&mut rx).unwrap(), frame::encode(&meta, &()).unwrap());
        assert_eq!(channel.message_bytes.available_permits(), 0);
        assert_eq!(
            channel.data_bytes.available_permits(),
            MAX_QUEUED_DATA_BYTES
        );
        drop(frame);
        assert_eq!(channel.message_bytes.available_permits(), capacity);
        slot().await.send(&meta, &large).unwrap();
        drop(rx);
        assert_eq!(channel.message_bytes.available_permits(), capacity);
    }

    #[tokio::test]
    async fn overloaded_response_reuses_its_slot_ahead_of_waiting_senders() {
        let base = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let (sender, mut rx) = mpsc::channel(1);
        let socket = Socket::TCP(TcpSocket::new(sender));
        let channel = socket.stream_channel().unwrap();
        let _held = channel
            .message_bytes
            .try_acquire_many(MAX_QUEUED_MESSAGE_BYTES as u32)
            .unwrap();
        for format in [MsgFlags::UseMessagePack, MsgFlags::empty()] {
            let mut meta = request_meta(42);
            meta.flags |= format;
            let mut ctx = Context::server_ctx(&base.state, &socket, meta);
            // Occupy the queue and line up a competing sender after the reply.
            // Releasing the reply slot to reacquire it would let that sender
            // take the slot and leave the error response blocked.
            channel.sender.try_send(occupied()).unwrap();
            let reply = ctx.send_rsp(Ok::<_, Error>("x".repeat(SMALL_MESSAGE_BYTES)));
            let next = channel.sender.reserve();
            tokio::pin!(reply, next);
            assert!(futures_util::poll!(&mut reply).is_pending());
            assert!(futures_util::poll!(&mut next).is_pending());
            rx.try_recv().unwrap();
            assert!(futures_util::poll!(&mut reply).is_ready());
            assert!(futures_util::poll!(&mut next).is_pending());
            let reply = Sent::decode(rx.try_recv().unwrap()).message();
            assert_eq!(reply.meta.msgid, 42);
            assert_eq!(
                reply.meta.flags,
                MsgFlags::IsRsp | MsgFlags::IsFrameworkError | format
            );
            let result: Result<String> = reply.payload.deserialize(&reply.meta).unwrap();
            assert_eq!(result.unwrap_err().kind, ErrorKind::Overloaded);
            assert!(rx.try_recv().is_err());
            assert!(!channel.is_closed());
        }
    }

    #[tokio::test]
    async fn rejected_growth_releases_partial_message_reservations_and_slot() {
        let (sender, mut rx) = mpsc::channel(1);
        let mut channel = ChannelConnection::new(sender, "test");
        let capacity = SMALL_MESSAGE_BYTES * 3;
        channel.message_bytes = Arc::new(Semaphore::new(capacity));
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::from_secs(10));
        let mut meta = request_meta(msgid);
        let part = "x".repeat(SMALL_MESSAGE_BYTES);
        let payload = [&part, &part, &part];
        let error = channel
            .send(&mut meta, &waiter, |meta| {
                channel.encode_message(meta, &payload)
            })
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Overloaded);
        assert_eq!(channel.message_bytes.available_permits(), capacity);
        assert_eq!(channel.sender.capacity(), 1);
        assert!(queued(&mut rx).is_none());
        assert!(waiter.contains_message_id(msgid));
    }

    #[tokio::test]
    async fn preparing_a_frame_uses_byte_capacity_but_no_queue_entry() {
        let (sender, receiver) = mpsc::channel(1);
        let connection = ChannelConnection::new(sender, "test");
        let deadline = in_five_seconds();
        let reservation = connection
            .reserve_data(MAX_QUEUED_DATA_BYTES, deadline)
            .await
            .unwrap();
        let waiting = connection.reserve_data(1, deadline);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        assert_eq!(receiver.capacity(), 1);
        drop(reservation);
        let next = waiting.await.unwrap();
        assert_eq!(
            next.send(data_frame(2)).await.unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            connection.data_bytes.available_permits(),
            MAX_QUEUED_DATA_BYTES
        );
    }

    fn full_queue() -> (ChannelConnection, mpsc::Receiver<Outbound>) {
        let (sender, receiver) = mpsc::channel(1);
        sender.try_send(occupied()).unwrap();
        (ChannelConnection::new(sender, "test"), receiver)
    }

    fn occupied() -> Outbound {
        Bytes::from_static(b"occupied").into()
    }

    /// The next queued frame, or `None` when the queue is empty.
    fn queued(receiver: &mut mpsc::Receiver<Outbound>) -> Option<Bytes> {
        receiver.try_recv().ok().map(Outbound::into_bytes)
    }

    fn request_meta(msgid: u64) -> MsgMeta {
        MsgMeta {
            msgid,
            flags: MsgFlags::IsReq,
            timeout_ms: 10_000,
            ..Default::default()
        }
    }

    fn data_frame(bytes: usize) -> Outbound {
        Outbound::from(Bytes::from(vec![7u8; bytes]))
    }

    fn in_five_seconds() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    /// A connection admits data frames by bytes as well as entries: the
    /// second oversized frame waits until the first has been written.
    #[tokio::test]
    async fn queued_data_bytes_limit_admission_until_written() {
        let half = MAX_QUEUED_DATA_BYTES / 2 + 1;
        let (sender, mut receiver) = mpsc::channel(4);
        let connection = ChannelConnection::new(sender, "test");
        let deadline = in_five_seconds();
        connection
            .send_data(data_frame(half), deadline)
            .await
            .unwrap();

        let sending = connection.send_data(data_frame(half), deadline);
        tokio::pin!(sending);
        assert!(futures_util::poll!(sending.as_mut()).is_pending());

        // The send loop taking the first frame releases its queued bytes.
        assert_eq!(receiver.recv().await.unwrap().byte_len(), half);
        sending.await.unwrap();
        assert_eq!(receiver.recv().await.unwrap().byte_len(), half);
        assert_eq!(
            connection.data_bytes.available_permits(),
            MAX_QUEUED_DATA_BYTES
        );
    }

    /// A data frame's bytes stay reserved until its last segment is written,
    /// not just its head: a frame that shares its sender's buffers is still
    /// queued while those segments wait.
    #[tokio::test]
    async fn multi_segment_frames_release_their_bytes_after_the_last_segment() {
        let half = MAX_QUEUED_DATA_BYTES / 2 + 1;
        let (sender, mut receiver) = mpsc::channel(4);
        let connection = ChannelConnection::new(sender, "test");
        let deadline = in_five_seconds();
        let frame = Outbound::with_data(
            Bytes::from_static(b"head"),
            vec![Bytes::from(vec![7u8; half - 4])],
        );
        connection.send_data(frame, deadline).await.unwrap();

        let sending = connection.send_data(data_frame(half), deadline);
        tokio::pin!(sending);
        let mut segments: Vec<_> = receiver.recv().await.unwrap().segments().collect();
        // The head is written; the shared data still waits.
        segments.remove(0);
        assert!(futures_util::poll!(sending.as_mut()).is_pending());
        drop(segments);
        sending.await.unwrap();
    }

    /// A frame that waits for queued bytes holds no queue entry, so messages
    /// can still use the whole queue meanwhile.
    #[tokio::test]
    async fn frames_waiting_for_bytes_leave_queue_entries_to_messages() {
        let half = MAX_QUEUED_DATA_BYTES / 2 + 1;
        let (sender, mut receiver) = mpsc::channel(2);
        let connection = ChannelConnection::new(sender, "test");
        let deadline = in_five_seconds();
        connection
            .send_data(data_frame(half), deadline)
            .await
            .unwrap();
        let sending = connection.send_data(data_frame(half), deadline);
        tokio::pin!(sending);
        assert!(futures_util::poll!(sending.as_mut()).is_pending());
        // The second entry is still free while the frame waits for bytes.
        assert_eq!(connection.sender.capacity(), 1);
        drop(receiver.recv().await.unwrap());
        sending.await.unwrap();
        assert_eq!(connection.sender.capacity(), 1);
    }

    /// A waiting frame keeps its place. A large frame that waits for bytes
    /// is not overtaken by later small ones that would fit the bytes
    /// released so far, so it cannot starve behind a stream of them.
    #[tokio::test]
    async fn a_waiting_large_frame_is_not_overtaken_by_smaller_ones() {
        let third = MAX_QUEUED_DATA_BYTES / 3;
        let (sender, mut receiver) = mpsc::channel(8);
        let connection = ChannelConnection::new(sender, "test");
        let deadline = in_five_seconds();
        for _ in 0..3 {
            connection
                .send_data(data_frame(third), deadline)
                .await
                .unwrap();
        }
        // Needs two of the three queued frames to be written.
        let large = connection.send_data(data_frame(2 * third), deadline);
        tokio::pin!(large);
        assert!(futures_util::poll!(large.as_mut()).is_pending());
        // One written frame leaves room for the small frame, but not for the
        // large one that asked first.
        drop(receiver.recv().await.unwrap());
        let small = connection.send_data(data_frame(third), deadline);
        tokio::pin!(small);
        assert!(futures_util::poll!(small.as_mut()).is_pending());
        assert!(futures_util::poll!(large.as_mut()).is_pending());

        drop(receiver.recv().await.unwrap());
        large.await.unwrap();
        assert!(futures_util::poll!(small.as_mut()).is_pending());
        drop(receiver.recv().await.unwrap());
        small.await.unwrap();
        assert_eq!(receiver.recv().await.unwrap().byte_len(), 2 * third);
        assert_eq!(receiver.recv().await.unwrap().byte_len(), third);
    }

    /// The same holds for bytes that were free before the large frame came:
    /// it reserves them while it waits, so a later frame that would have fit
    /// them waits behind it. This is how the semaphore's waiters behave, not
    /// something its nonblocking fast path promises; the fast path only ever
    /// runs ahead of a frame that is not waiting yet.
    #[tokio::test]
    async fn a_waiting_frame_reserves_the_bytes_that_were_already_free() {
        let half = MAX_QUEUED_DATA_BYTES / 2 + 1;
        let (sender, mut receiver) = mpsc::channel(8);
        let connection = ChannelConnection::new(sender, "test");
        let deadline = in_five_seconds();
        connection
            .send_data(data_frame(half), deadline)
            .await
            .unwrap();
        // Almost half the budget is free, and a small frame fits it.
        connection.send_data(data_frame(1), deadline).await.unwrap();
        assert!(connection.data_bytes.available_permits() > 1);

        let large = connection.send_data(data_frame(half), deadline);
        tokio::pin!(large);
        assert!(futures_util::poll!(large.as_mut()).is_pending());
        assert_eq!(connection.data_bytes.available_permits(), 0);
        let small = connection.send_data(data_frame(1), deadline);
        tokio::pin!(small);
        assert!(futures_util::poll!(small.as_mut()).is_pending());

        // The first frame's bytes complete the large frame, then the small.
        assert_eq!(receiver.recv().await.unwrap().byte_len(), half);
        large.await.unwrap();
        small.await.unwrap();
        let order: Vec<_> = std::iter::from_fn(|| receiver.try_recv().ok())
            .map(|frame| frame.byte_len())
            .collect();
        assert_eq!(order, [1, half, 1]);

        assert_eq!(
            connection.data_bytes.available_permits(),
            MAX_QUEUED_DATA_BYTES
        );
    }

    /// A waiting frame that gives up returns the bytes it had reserved.
    #[tokio::test]
    async fn a_frame_that_stops_waiting_returns_its_reserved_bytes() {
        let half = MAX_QUEUED_DATA_BYTES / 2 + 1;
        let (sender, _receiver) = mpsc::channel(8);
        let connection = ChannelConnection::new(sender, "test");
        let deadline = in_five_seconds();
        connection
            .send_data(data_frame(half), deadline)
            .await
            .unwrap();
        let free = MAX_QUEUED_DATA_BYTES - half;
        {
            let large = connection.send_data(data_frame(half), deadline);
            tokio::pin!(large);
            assert!(futures_util::poll!(large.as_mut()).is_pending());
            assert_eq!(connection.data_bytes.available_permits(), 0);
        }
        assert_eq!(connection.data_bytes.available_permits(), free);
    }

    /// Queued-byte admission observes its deadline and connection closure,
    /// and a frame that gave up leaves the budget as it found it.
    #[tokio::test]
    async fn queued_data_byte_admission_honors_deadline_and_closure() {
        let half = MAX_QUEUED_DATA_BYTES / 2 + 1;
        let (sender, mut receiver) = mpsc::channel(4);
        let connection = ChannelConnection::new(sender, "test");
        connection
            .send_data(data_frame(half), in_five_seconds())
            .await
            .unwrap();
        let available = connection.data_bytes.available_permits();

        // An expired deadline admits nothing, even a frame that would fit.
        let error = connection
            .send_data(data_frame(1), Instant::now())
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);

        let error = tokio::time::timeout(
            Duration::from_secs(2),
            connection.send_data(data_frame(half), Instant::now() + Duration::from_millis(20)),
        )
        .await
        .expect("queued-byte admission must observe its deadline")
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert_eq!(connection.data_bytes.available_permits(), available);

        let sending = connection.send_data(data_frame(half), in_five_seconds());
        tokio::pin!(sending);
        assert!(futures_util::poll!(sending.as_mut()).is_pending());
        assert!(connection.close_once());
        assert_eq!(sending.await.unwrap_err().kind, ErrorKind::ConnectionClosed);
        assert_eq!(connection.data_bytes.available_permits(), available);
        assert_eq!(receiver.recv().await.unwrap().byte_len(), half);
    }

    /// A full entry queue holds a data frame back within its deadline, and
    /// the frame that gave up returns its bytes.
    #[tokio::test]
    async fn a_full_entry_queue_bounds_data_frames_by_their_deadline() {
        let (connection, mut receiver) = full_queue();
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            connection.send_data(data_frame(16), Instant::now() + Duration::from_millis(20)),
        )
        .await
        .expect("entry admission must observe the frame's deadline")
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert_eq!(
            connection.data_bytes.available_permits(),
            MAX_QUEUED_DATA_BYTES
        );
        assert_eq!(queued(&mut receiver).unwrap(), b"occupied"[..]);
        assert!(queued(&mut receiver).is_none());
    }

    #[tokio::test]
    async fn only_blocked_handler_replies_charge_the_wait_limit() {
        let (channel, mut queue) = full_queue();
        let _other = channel
            .waiting_replies
            .try_acquire_many(MAX_WAITING_REPLIES as u32 - 1)
            .unwrap();
        let mut waiting = Box::pin(channel.reserve_response(None));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert!(channel.replies_saturated());
        assert!(
            matches!(channel.reserve_response(None).await, Err(err) if err.kind == ErrorKind::Overloaded)
        );
        drop(waiting);
        assert_eq!(channel.waiting_replies.available_permits(), 1);

        let deadline = Instant::now() + Duration::from_millis(20);
        assert!(
            matches!(channel.reserve_response(Some(deadline)).await, Err(err) if err.kind == ErrorKind::Timeout)
        );
        assert_eq!(channel.waiting_replies.available_permits(), 1);
        queue.try_recv().unwrap();
        let slot = channel.reserve_response(None).await.unwrap();
        assert_eq!(channel.waiting_replies.available_permits(), 1);
        slot.send(
            &MsgMeta {
                flags: MsgFlags::IsRsp,
                ..Default::default()
            },
            &(),
        )
        .unwrap();

        let mut waiting = Box::pin(channel.reserve_response(None));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        channel.request_close();
        assert!(matches!(waiting.await, Err(err) if err.kind == ErrorKind::ConnectionClosed));
        assert_eq!(channel.waiting_replies.available_permits(), 1);
    }

    #[tokio::test]
    async fn saturated_replies_shed_new_calls_and_defer_only_small_errors() {
        let base = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let (tx, mut queue) = mpsc::channel(1);
        tx.try_send(occupied()).unwrap();
        let socket = Socket::TCP(TcpSocket::new(tx));
        let channel = socket.stream_channel().unwrap();
        let backlog = channel
            .waiting_replies
            .try_acquire_many(STREAM_QUEUE_CAPACITY as u32)
            .unwrap();
        assert!(channel.replies_saturated());

        // Exhausting the handler allowance cannot prevent control replies.
        let ctx = Context::server_ctx(&base.state, &socket, request_meta(1));
        let state = ctx.state.clone();
        crate::spawn_handler(ctx, "Test/saturated", crate::Payload::Empty, |_, _| async {
            panic!("a new handler ran on a saturated connection")
        });
        // A handler that started before saturation can still wait.
        let mut running = Box::pin(channel.reserve_response(None));
        assert!(futures_util::poll!(&mut running).is_pending());
        drop(running);
        // At the hard limit even a previously admitted call gets an error.
        let burst = channel
            .waiting_replies
            .try_acquire_many(STREAM_QUEUE_CAPACITY as u32)
            .unwrap();
        let mut raced = Context::server_ctx(&state, &socket, request_meta(2));
        raced.send_rsp(Ok::<_, Error>("large".repeat(8192))).await;
        assert_eq!(
            channel.deferred_responses.available_permits(),
            MAX_DEFERRED_RESPONSES - 2
        );
        queue.try_recv().unwrap();
        let mut ids = Vec::new();
        for _ in 0..2 {
            let response = tokio::time::timeout(Duration::from_secs(2), queue.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(response.byte_len() < 1024);
            let msg = Sent::decode(response).message();
            assert!(msg.meta.flags.contains(MsgFlags::IsFrameworkError));
            let result: Result<()> = msg.payload.deserialize(&msg.meta).unwrap();
            let error = result.unwrap_err();
            assert_eq!(error.kind, ErrorKind::Overloaded);
            assert_eq!(error.msg.contains("may have executed"), msg.meta.msgid == 2);
            ids.push(msg.meta.msgid);
        }
        ids.sort_unstable();
        assert_eq!(ids, [1, 2]);
        assert!(!channel.is_closed());
        drop((backlog, burst));
        assert!(!channel.replies_saturated());
    }

    /// Only so many responses may wait in tasks of their own; each slot
    /// comes back when its task ends.
    #[test]
    fn deferred_responses_are_bounded_per_connection() {
        let (sender, _receiver) = mpsc::channel(1);
        let connection = ChannelConnection::new(sender, "test");
        let mut slots: Vec<_> = (0..MAX_DEFERRED_RESPONSES)
            .map(|_| connection.try_defer_response().unwrap())
            .collect();
        assert!(connection.try_defer_response().is_none());
        slots.pop();
        assert!(connection.try_defer_response().is_some());
    }

    #[tokio::test]
    async fn full_queue_expires_without_waiter_sweeping_or_late_submission() {
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::from_millis(20));
        let mut meta = request_meta(msgid);
        let (connection, mut receiver) = full_queue();

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            connection.send(&mut meta, &waiter, |_| {
                panic!("an expired queued request must not be serialized")
            }),
        )
        .await
        .expect("send must observe its deadline without a sweep");

        assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);
        assert!(waiter.contains_message_id(msgid));
        assert_eq!(queued(&mut receiver).unwrap(), b"occupied"[..]);
        assert!(queued(&mut receiver).is_none());
    }

    #[tokio::test]
    async fn expired_request_is_rejected_even_with_available_capacity() {
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::ZERO);
        let mut meta = request_meta(msgid);
        let (sender, mut receiver) = mpsc::channel(1);
        let connection = ChannelConnection::new(sender, "test");

        let error = connection
            .send(&mut meta, &waiter, |_| {
                panic!("an expired request must not be serialized")
            })
            .await
            .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(queued(&mut receiver).is_none());
    }

    #[tokio::test]
    async fn capacity_becoming_available_at_expiry_does_not_accept_request() {
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::from_millis(20));
        let mut meta = request_meta(msgid);
        let (connection, mut receiver) = full_queue();
        let sending = connection.send(&mut meta, &waiter, |_| {
            panic!("an expired request must not win the capacity race")
        });
        tokio::pin!(sending);
        assert!(futures_util::poll!(sending.as_mut()).is_pending());

        // Both the deadline and capacity are ready before send is polled again.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(queued(&mut receiver).unwrap(), b"occupied"[..]);
        assert_eq!(sending.await.unwrap_err().kind, ErrorKind::Timeout);
        assert!(queued(&mut receiver).is_none());
    }

    #[tokio::test]
    async fn closing_connection_wakes_sender_even_while_receiver_is_alive() {
        for release_capacity in [false, true] {
            let waiter = Waiter::default();
            let (msgid, _response) = waiter.alloc(Duration::from_secs(10));
            let mut meta = request_meta(msgid);
            let (connection, mut receiver) = full_queue();
            let sending = connection.send(&mut meta, &waiter, |_| {
                panic!("a closed connection must not serialize requests")
            });
            tokio::pin!(sending);
            assert!(futures_util::poll!(sending.as_mut()).is_pending());

            if release_capacity {
                // Test closure and capacity becoming ready in the same poll.
                assert_eq!(queued(&mut receiver).unwrap(), b"occupied"[..]);
            }
            assert!(connection.close_once());
            let result = tokio::time::timeout(Duration::from_secs(1), sending)
                .await
                .expect("logical closure must wake a full-queue send");
            assert_eq!(result.unwrap_err().kind, ErrorKind::ConnectionClosed);

            if !release_capacity {
                assert_eq!(queued(&mut receiver).unwrap(), b"occupied"[..]);
            }
            assert!(queued(&mut receiver).is_none());
        }
    }

    #[tokio::test]
    async fn metadata_budget_is_refreshed_after_reservation() {
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::from_secs(10));
        let mut meta = request_meta(msgid);
        let (connection, mut receiver) = full_queue();
        let serializations = Cell::new(0);
        {
            let sending = connection.send(&mut meta, &waiter, |meta| {
                serializations.set(serializations.get() + 1);
                connection.encode_message(meta, &"payload")
            });
            tokio::pin!(sending);
            assert!(futures_util::poll!(sending.as_mut()).is_pending());
            assert_eq!(serializations.get(), 0);

            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(queued(&mut receiver).unwrap(), b"occupied"[..]);
            sending.await.unwrap();
        }

        assert_eq!(serializations.get(), 1);
        let mut encoded = BytesMut::from(queued(&mut receiver).unwrap().as_ref());
        let message = Message::parse(parse_message(&mut encoded).unwrap().unwrap()).unwrap();
        assert_eq!(message.meta, meta);
        assert!(message.meta.timeout_ms > 0);
        assert!(message.meta.timeout_ms <= 9_980);
        assert_eq!(
            message
                .payload
                .deserialize::<String>(&message.meta)
                .unwrap(),
            "payload"
        );
    }

    #[tokio::test]
    async fn responses_do_not_use_local_waiter_deadlines() {
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::ZERO);
        let mut meta = MsgMeta {
            msgid,
            flags: MsgFlags::IsRsp,
            ..Default::default()
        };
        let (connection, mut receiver) = full_queue();
        {
            let sending = connection.send(&mut meta, &waiter, |meta| {
                connection.encode_message(meta, &())
            });
            tokio::pin!(sending);
            assert!(futures_util::poll!(sending.as_mut()).is_pending());
            assert_eq!(queued(&mut receiver).unwrap(), b"occupied"[..]);
            sending.await.unwrap();
        }

        assert_eq!(meta.timeout_ms, 0);
        assert!(queued(&mut receiver).is_some());
        assert!(waiter.contains_message_id(msgid));
    }

    #[tokio::test]
    async fn request_expiring_during_serialization_is_not_submitted() {
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::from_millis(20));
        let mut meta = request_meta(msgid);
        let (sender, mut receiver) = mpsc::channel(1);
        let connection = ChannelConnection::new(sender, "test");

        let error = connection
            .send(&mut meta, &waiter, |_| {
                std::thread::sleep(Duration::from_millis(30));
                Ok(Bytes::from_static(b"expired").into())
            })
            .await
            .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(queued(&mut receiver).is_none());
    }

    #[tokio::test]
    async fn request_cancelled_during_serialization_is_not_submitted() {
        let waiter = Waiter::default();
        let (msgid, response) = waiter.alloc(Duration::from_secs(10));
        let mut meta = request_meta(msgid);
        let (sender, mut receiver) = mpsc::channel(1);
        let connection = ChannelConnection::new(sender, "test");

        let error = connection
            .send(&mut meta, &waiter, |_| {
                drop(response);
                Ok(Bytes::from_static(b"cancelled").into())
            })
            .await
            .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(!waiter.contains_message_id(msgid));
        assert!(queued(&mut receiver).is_none());
        assert_eq!(connection.sender.capacity(), 1);
    }

    #[tokio::test]
    async fn connection_closing_during_serialization_is_not_submitted() {
        let waiter = Waiter::default();
        let (msgid, _response) = waiter.alloc(Duration::from_secs(10));
        let mut meta = request_meta(msgid);
        let (sender, mut receiver) = mpsc::channel(1);
        let connection = ChannelConnection::new(sender, "test");

        let error = connection
            .send(&mut meta, &waiter, |_| {
                assert!(connection.close_once());
                Ok(Bytes::from_static(b"closed").into())
            })
            .await
            .unwrap_err();

        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(queued(&mut receiver).is_none());
    }
}
