//! Data frames on stream connections: raw bytes pushed into the write space
//! of a request that is pending at the receiver.
//!
//! This is the one primitive behind both stream transfers. `remote_write`
//! pushes the handler's buffers into the original request's write space.
//! `remote_read` receives packed bytes for a reverse call and scatters them
//! according to that call's local destination plan.
//!
//! A frame names a request by its message ID. As for the reverse RPCs, the ID
//! selects a write space only on the connection that carries the request.

use std::{io::IoSliceMut, sync::Arc, time::Instant};

use bytes::BytesMut;
use ruapc_memory::{CopyBatch, RangeCursor, ReadSource};

use super::WriteTarget;
use crate::{
    Context, CopyOp, Error, ErrorKind, MAX_COPY_OPS, MsgFlags, MsgMeta, Result, Socket, State,
    msg::frame::{
        DataHead, DataPlacement, DataRange, MAX_DATA_LEN, MAX_DATA_RANGES, encode_data_head,
    },
    sockets::ChannelConnection,
    task::MemoryRoutes,
};

/// The request named by a reverse RPC or data frame is not pending on the
/// connection that delivered it, or attached no such memory. The cases are
/// deliberately indistinguishable to the peer.
pub(super) fn request_gone(operation: &str, attachment: &str) -> Error {
    Error::new(
        ErrorKind::Timeout,
        format!(
            "{operation}: original request is gone (timed out, completed, on another \
             connection, or attached no {attachment} buffers)"
        ),
    )
}

/// A checked frame piece may combine adjacent logical ranges on either side;
/// the two spaces have independent segment boundaries.
fn contiguous_ranges(
    piece: &[CopyOp],
    offset: impl Fn(&CopyOp) -> u64 + Copy,
) -> impl Iterator<Item = (u64, u64)> {
    piece
        .chunk_by(move |a, b| offset(a) + a.len == offset(b))
        .map(move |run| {
            let start = offset(&run[0]);
            let last = &run[run.len() - 1];
            (start, offset(last) + last.len - start)
        })
}

/// Adjacent logical destinations form one wire range regardless of the layout
/// of their sources. Preserve operation order across gaps.
fn write_head(id: u64, ack: Option<u64>, piece: &[CopyOp]) -> Result<(BytesMut, usize)> {
    let ranges: Vec<DataRange> = contiguous_ranges(piece, |op| op.dst_offset).collect();
    // The splitter bounds the raw byte count of the entire piece.
    let len = ranges.iter().map(|&(_, len)| len as usize).sum();
    let mut encoded = BytesMut::with_capacity(64 + 20 * ranges.len());
    let head = DataHead {
        id,
        placement: DataPlacement::Ranges { ranges, ack },
    };
    encode_data_head(&head, len, &mut encoded)?;
    Ok((encoded, len))
}

/// Encode the small read header before budgeting and preparing the frame.
pub(super) fn packed_head(id: u64, len: usize) -> Result<BytesMut> {
    let head = DataHead {
        id,
        placement: DataPlacement::Packed,
    };
    let mut encoded = BytesMut::with_capacity(48);
    encode_data_head(&head, len, &mut encoded)?;
    Ok(encoded)
}

/// The stream connection that carries the data frames of `socket`.
pub(super) fn data_channel(socket: &Socket) -> Result<&Arc<ChannelConnection>> {
    socket.stream_channel().ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidArgument,
            "this connection carries no data frames (unary HTTP has JSON bodies only, and RDMA \
             transfers bulk bytes with READs)"
                .into(),
        )
    })
}

/// Splits a checked batch into the pieces that one data frame each carries.
///
/// Each operation can require its own destination range on the wire.
fn frame_pieces<'a>(batch: &CopyBatch<'a>) -> Result<impl Iterator<Item = Vec<CopyOp>> + use<'a>> {
    Ok(batch.split(MAX_DATA_LEN as u64, MAX_COPY_OPS.min(MAX_DATA_RANGES))?)
}

/// Pushes the source bytes of `batch` into the write space of the request
/// that `ctx` handles, and waits for the peer to confirm the last frame.
///
/// Each frame owns its bytes so that the queue can outlive the source
/// borrow on cancellation or failure. Gather only after reserving the
/// frame's wire bytes and before taking a queue entry.
///
/// The peer applies frames in order and acknowledges only the last one. Its
/// write space refuses every frame after one it could not accept, so that
/// acknowledgement covers the whole transfer.
pub(super) async fn push(
    ctx: &Context,
    socket: &Socket,
    batch: &CopyBatch<'_>,
    source: &ReadSource<'_>,
    deadline: Instant,
) -> Result<()> {
    let channel = data_channel(socket)?;
    let mut pieces = frame_pieces(batch)?.peekable();
    if pieces.peek().is_none() {
        return Ok(());
    }
    // The acknowledgement is an ordinary response to this message ID. Bind
    // it first, so that closing the connection fails the wait eagerly.
    let waiter = &ctx.state.waiter;
    let (ack, acknowledged) = waiter.alloc_until(deadline, MemoryRoutes::default());
    waiter.bind_connection(ack, channel.conn_id());
    while let Some(piece) = pieces.next() {
        let ack = pieces.peek().is_none().then_some(ack);
        let (mut frame, len) = write_head(ctx.msg_meta().msgid, ack, &piece)?;
        let reservation = channel.reserve_data(frame.len() + len, deadline).await?;
        frame.reserve(len);
        for (offset, length) in contiguous_ranges(&piece, |op| op.src_offset) {
            source.for_each_slice(offset, length, |slice| frame.extend_from_slice(slice))?;
        }
        reservation.send(frame.freeze().into()).await?;
        #[cfg(feature = "metrics")]
        ctx.state.metrics.data_frame_sent(len);
    }
    let reply = acknowledged.recv().await?;
    reply.payload.deserialize::<Result<()>>(&reply.meta)?
}

/// One data frame being received: its bytes go to the write space it names,
/// or nowhere.
///
/// The transport owns the framing and hands over exactly the frame's bytes,
/// from memory or by letting the destination be read into directly. Whatever
/// happens to the write space, all of the frame's bytes are consumed, so the
/// stream stays in step.
pub(crate) struct IncomingData {
    /// `None` once the remaining bytes are only discarded.
    target: Option<Arc<WriteTarget>>,
    ranges: RangeCursor,
    /// Raw bytes of the whole frame for metrics.
    #[cfg(feature = "metrics")]
    len: usize,
    /// Raw bytes that the transport has yet to hand over.
    remaining: usize,
    ack: Option<u64>,
    /// The first failure, which the acknowledgement reports.
    result: Result<()>,
}

impl IncomingData {
    /// Routes a frame that `socket` received and that carries `len` bytes.
    /// The frame reaches a write space only if the request it names is
    /// pending on this very connection.
    pub(crate) fn begin(state: &State, socket: &Socket, head: DataHead, len: usize) -> Self {
        let ack = match &head.placement {
            DataPlacement::Packed => None,
            DataPlacement::Ranges { ack, .. } => *ack,
        };
        let admitted = socket
            .stream_channel()
            .and_then(|channel| state.waiter.write_target(head.id, channel.conn_id()))
            .ok_or_else(|| request_gone("data frame", "write"))
            .and_then(|target| {
                target
                    .admit(head.placement, len)
                    .map(|ranges| (target, ranges))
            });
        let (target, ranges, result) = match admitted {
            Ok((target, ranges)) => (Some(target), ranges, Ok(())),
            Err(error) => (None, RangeCursor::default(), Err(error)),
        };
        Self {
            target,
            ranges,
            #[cfg(feature = "metrics")]
            len,
            remaining: len,
            ack,
            result,
        }
    }

    /// Bytes of the frame that the transport has not handed over yet.
    pub(crate) fn remaining(&self) -> usize {
        self.remaining
    }

    /// Stops writing: the frame's remaining bytes are discarded.
    fn fail(&mut self, error: Error) {
        self.target = None;
        if self.result.is_ok() {
            self.result = Err(error);
        }
    }

    /// Consumes the frame's next bytes from memory.
    pub(crate) fn write(&mut self, mut bytes: &[u8]) {
        debug_assert!(bytes.len() <= self.remaining);
        self.remaining = self.remaining.saturating_sub(bytes.len());
        while !bytes.is_empty() {
            // The ranges describe exactly the frame's bytes.
            let Some((offset, missing)) = self.ranges.front() else {
                return;
            };
            let Some(target) = &self.target else { return };
            let count = usize::try_from(missing).map_or(bytes.len(), |n| n.min(bytes.len()));
            let (piece, rest) = bytes.split_at(count);
            if let Err(error) = target.push(offset, piece) {
                return self.fail(error);
            }
            self.ranges.next_span(count as u64);
            bytes = rest;
        }
    }

    /// Lets `read` fill the rest of the current range directly, as far as one
    /// vectored socket read gets, and consumes the bytes it reports.
    ///
    /// Returns `None` without calling `read` when fewer than `min` bytes of
    /// the range are missing, or when the frame's bytes are being discarded;
    /// the caller then reads into memory and uses [`write`](Self::write).
    /// `read` runs while the write space is locked and must not block.
    pub(crate) fn read_with(
        &mut self,
        min: usize,
        read: impl FnOnce(&mut [IoSliceMut<'_>]) -> std::io::Result<usize>,
    ) -> Option<std::io::Result<usize>> {
        let (offset, missing) = self.ranges.front()?;
        if missing < min as u64 {
            return None;
        }
        let target = self.target.as_ref()?;
        match target.push_with(offset, missing, read) {
            Ok(Ok(count)) => {
                self.ranges.next_span(count as u64);
                self.remaining = self.remaining.saturating_sub(count);
                Some(Ok(count))
            }
            Ok(Err(error)) => Some(Err(error)),
            Err(error) => {
                self.fail(error);
                None
            }
        }
    }

    /// Ends a completely consumed frame and answers it if its sender asked.
    ///
    /// The answer is a response message for the sender's waiter. It reports
    /// this frame's fate, and through the write space's refusal that of every
    /// earlier frame of the same transfer.
    ///
    /// # Errors
    ///
    /// Fails when the connection refuses the answer, as a closed one does,
    /// and with [`ErrorKind::Overloaded`] when the answer can neither be
    /// queued nor deferred: the peer asks for answers faster than it reads
    /// them. The receive loop that gets an error must end its connection.
    pub(crate) fn finish(self, _state: &Arc<State>, socket: &Socket) -> Result<()> {
        debug_assert_eq!(self.remaining, 0);
        #[cfg(feature = "metrics")]
        _state
            .metrics
            .data_frame_received(self.len, self.result.is_ok());
        let Some(ack) = self.ack else {
            if let Err(error) = &self.result {
                tracing::debug!("discarded a data frame: {error}");
            }
            return Ok(());
        };
        let meta = MsgMeta {
            msgid: ack,
            flags: MsgFlags::IsRsp | MsgFlags::UseMessagePack,
            ..Default::default()
        };
        data_channel(socket)?.send_or_defer(meta, self.result, None)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use ruapc_memory::BufferSet;

    use super::*;
    use crate::{
        Buffer, Message, Payload, SocketPoolConfig,
        core::ContextEndpoint,
        sockets::{MAX_DEFERRED_RESPONSES, Outbound, test_util::Sent},
        tcp::TcpSocket,
    };

    type Queue = tokio::sync::mpsc::Receiver<Outbound>;

    fn state() -> Arc<State> {
        let config = SocketPoolConfig {
            #[cfg(feature = "rdma")]
            rdma: None,
            ..Default::default()
        };
        Context::create(&config).unwrap().state
    }

    fn filled(state: &State, bytes: &[u8]) -> Buffer {
        let mut buffer = state.buffer_pool.allocate(bytes.len().max(1)).unwrap();
        buffer.set_len(bytes.len());
        buffer.copy_from_slice(bytes);
        buffer
    }

    /// A handler context for request `msgid` on a fresh TCP connection.
    fn handler(state: &Arc<State>, msgid: u64) -> (Context, Queue) {
        let (sender, queue) = tokio::sync::mpsc::channel(64);
        let ctx = Context::server_ctx(
            state,
            Socket::TCP(TcpSocket::new(sender)),
            MsgMeta {
                msgid,
                ..Default::default()
            },
        );
        (ctx, queue)
    }

    fn socket(ctx: &Context) -> &Socket {
        match &ctx.endpoint {
            ContextEndpoint::Connected(socket) => socket,
            _ => unreachable!("handler contexts are connected"),
        }
    }

    fn answer(ctx: &Context, id: u64, result: &Result<()>) {
        ctx.state.waiter.post(
            id,
            ctx.conn_id(),
            Message::new(
                MsgMeta {
                    msgid: id,
                    flags: MsgFlags::UseMessagePack | MsgFlags::IsRsp,
                    ..Default::default()
                },
                Payload::from(Bytes::from(rmp_serde::to_vec_named(result).unwrap())),
            ),
        );
    }

    #[tokio::test]
    async fn queued_frames_own_their_bytes_after_drop_or_forget() {
        let state = state();
        let ops = [
            CopyOp::new(1, 3, 3),
            CopyOp::new(0, 6, 1),
            CopyOp::new(0, 0, 2),
        ];
        let batch = CopyBatch::new(&ops).unwrap();
        for forget in [false, true] {
            let (ctx, mut queue) = handler(&state, 41);
            let mut buffers = [filled(&state, b"ab"), filled(&state, b"cd")];
            let source = ReadSource::new(&buffers);
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut pushing = Box::pin(push(&ctx, socket(&ctx), &batch, &source, deadline));
            assert!(futures_util::poll!(pushing.as_mut()).is_pending());
            assert_eq!(queue.len(), 1);
            if forget {
                std::mem::forget(pushing);
            } else {
                drop(pushing);
            }

            // The caller can reuse the source before the send loop sees the frame.
            for buffer in &mut buffers {
                buffer.fill(0);
            }
            let (head, payload) = Sent::decode(queue.try_recv().unwrap()).data();
            assert_eq!(payload.as_ref(), b"bcdaab");
            let DataPlacement::Ranges {
                ranges,
                ack: Some(ack),
            } = head.placement
            else {
                panic!("the last write frame requests an ACK");
            };
            assert_eq!(ranges, [(3, 4), (0, 2)]);
            answer(&ctx, ack, &Ok(()));
            assert_eq!(state.waiter.pending_count(), 0);
        }
    }

    #[tokio::test]
    async fn multi_frame_push_waits_for_the_final_ack() {
        let state = state();
        let (ctx, mut queue) = handler(&state, 41);
        let len = MAX_DATA_LEN + 5;
        let pattern: Vec<u8> = (0..len).map(|index| (index % 253) as u8).collect();
        let buffers = [filled(&state, &pattern[..7]), filled(&state, &pattern[7..])];
        let source = ReadSource::new(&buffers);
        let ops = [
            CopyOp::new(3, 0, len as u64 - 3),
            CopyOp::new(0, len as u64, 3),
        ];
        let batch = CopyBatch::new(&ops).unwrap();

        for outcome in [
            Some(Ok(())),
            Some(Err(Error::kind(ErrorKind::BuffersInUse))),
            None,
        ] {
            let deadline = Instant::now() + Duration::from_millis(300);
            let pushing = push(&ctx, socket(&ctx), &batch, &source, deadline);
            let peer = async {
                let (first, bytes) = Sent::decode(queue.recv().await.unwrap()).data();
                assert_eq!(first, head(41, &[(0, MAX_DATA_LEN as u64)]));
                assert!(bytes[..] == pattern[3..3 + MAX_DATA_LEN]);

                let (last, bytes) = Sent::decode(queue.recv().await.unwrap()).data();
                assert_eq!(last.id, 41);
                let DataPlacement::Ranges {
                    ranges,
                    ack: Some(ack),
                } = last.placement
                else {
                    panic!("the last write frame requests an ACK");
                };
                assert_eq!(ranges, [(MAX_DATA_LEN as u64, 2), (len as u64, 3)]);
                assert_eq!(&bytes[..2], &pattern[3 + MAX_DATA_LEN..]);
                assert_eq!(&bytes[2..], &pattern[..3]);
                if let Some(result) = &outcome {
                    answer(&ctx, ack, result);
                }
            };
            let (result, ()) = tokio::join!(pushing, peer);
            match outcome {
                Some(Ok(())) => result.unwrap(),
                Some(Err(error)) => assert_eq!(result.unwrap_err().kind, error.kind),
                None => assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout),
            }
            assert_eq!(state.waiter.pending_count(), 0);
        }
    }

    /// A target and the ID of the request that attaches it on the
    /// connection of `ctx`, which stays pending while its waiter is kept.
    fn pending_target<'c>(
        ctx: &'c Context,
        contents: &[&[u8]],
    ) -> (Arc<WriteTarget>, u64, impl Sized + use<'c>) {
        let buffers = contents
            .iter()
            .map(|bytes| filled(&ctx.state, bytes))
            .collect();
        let target = WriteTarget::new(BufferSet::new(buffers));
        let (id, response) = ctx.state.waiter.alloc_until(
            Instant::now() + Duration::from_secs(5),
            MemoryRoutes {
                write_target: Some(target.clone()),
                ..Default::default()
            },
        );
        ctx.state.waiter.bind_connection(id, ctx.conn_id().unwrap());
        (target, id, response)
    }

    fn head(id: u64, ranges: &[(u64, u64)]) -> DataHead {
        DataHead {
            id,
            placement: DataPlacement::Ranges {
                ack: None,
                ranges: ranges.to_vec(),
            },
        }
    }

    /// A direct read fills the rest of one range at most, spanning buffers,
    /// and leaves short remainders to buffered writes.
    #[tokio::test]
    async fn direct_reads_fill_one_range_across_buffers() {
        let state = state();
        let (ctx, _queue) = handler(&state, 1);
        let (target, id, _pending) = pending_target(&ctx, &[b"aaaa", b"bbbbbbbb"]);
        let mut incoming =
            IncomingData::begin(&state, socket(&ctx), head(id, &[(2, 6), (9, 2)]), 8);
        // Too short a remainder for a read of its own.
        assert!(incoming.read_with(7, |_| unreachable!()).is_none());
        let read = incoming.read_with(6, |slices| {
            assert_eq!(
                slices.iter().map(|slice| slice.len()).collect::<Vec<_>>(),
                [2, 4]
            );
            slices[0].copy_from_slice(b"XY");
            slices[1][..1].copy_from_slice(b"Z");
            Ok(3)
        });
        assert_eq!(read.unwrap().unwrap(), 3);
        assert_eq!(incoming.remaining(), 5);
        // A failed read consumes nothing.
        let failed = incoming.read_with(1, |_| Err(std::io::ErrorKind::WouldBlock.into()));
        assert!(failed.unwrap().is_err());
        incoming.write(b"uvw");
        incoming.write(b"12");
        assert_eq!(incoming.remaining(), 0);
        incoming.finish(&state, socket(&ctx)).unwrap();
        assert_eq!(target.received(), 8);
        let buffers = target.seal(None).await.unwrap();
        assert_eq!(buffers[0].as_slice(), b"aaXY");
        assert_eq!(buffers[1].as_slice(), b"Zuvwb12b");
    }

    /// A frame for nobody is consumed without a destination, and never
    /// offers a direct read.
    #[tokio::test]
    async fn frames_without_a_destination_are_consumed() {
        let state = state();
        let (ctx, _queue) = handler(&state, 1);
        let mut incoming = IncomingData::begin(&state, socket(&ctx), head(99, &[(0, 4)]), 4);
        assert!(incoming.read_with(0, |_| unreachable!()).is_none());
        incoming.write(b"lost");
        assert_eq!(incoming.remaining(), 0);
        incoming.finish(&state, socket(&ctx)).unwrap();
    }

    /// An answer that a closed connection refuses fails the frame at once;
    /// it is neither deferred nor reported as sent.
    #[tokio::test]
    async fn acknowledgements_refused_by_a_closed_connection_fail_the_frame() {
        let state = state();
        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        let tcp = TcpSocket::new(sender);
        let socket = Socket::TCP(tcp.clone());
        let frame = |ack| {
            let head = DataHead {
                id: u64::MAX,
                placement: DataPlacement::Ranges {
                    ack,
                    ranges: Vec::new(),
                },
            };
            IncomingData::begin(&state, &socket, head, 0)
        };
        assert!(tcp.mark_closed());
        let error = frame(Some(1)).finish(&state, &socket).unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(queue.try_recv().is_err());
        // A frame that asks for no answer has nothing to send.
        frame(None).finish(&state, &socket).unwrap();
    }

    /// An acknowledgement that finds the send queue full waits in a task,
    /// never in the receive loop. A peer that keeps asking without reading
    /// gets only so many such tasks before the frame fails its connection.
    #[tokio::test]
    async fn acknowledgements_for_a_peer_that_does_not_read_are_bounded() {
        let state = state();
        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        sender
            .try_send(Bytes::from_static(b"occupied").into())
            .unwrap();
        let socket = Socket::TCP(TcpSocket::new(sender.clone()));
        // The frames name no pending request; each still asks for an answer.
        let finish = |ack: u64| {
            let head = DataHead {
                id: u64::MAX,
                placement: DataPlacement::Ranges {
                    ack: Some(ack),
                    ranges: Vec::new(),
                },
            };
            IncomingData::begin(&state, &socket, head, 0).finish(&state, &socket)
        };
        for ack in 0..MAX_DEFERRED_RESPONSES as u64 {
            finish(ack).unwrap();
        }
        assert_eq!(finish(u64::MAX).unwrap_err().kind, ErrorKind::Overloaded);

        // A peer that reads gets every deferred answer, and its slots back.
        assert_eq!(queue.recv().await.unwrap().into_bytes(), b"occupied"[..]);
        let mut answered = Vec::new();
        while answered.len() < MAX_DEFERRED_RESPONSES {
            let answer = Sent::decode(queue.recv().await.unwrap()).message();
            let result = answer.payload.deserialize::<Result<()>>(&answer.meta);
            assert_eq!(result.unwrap().unwrap_err().kind, ErrorKind::Timeout);
            answered.push(answer.meta.msgid);
        }
        answered.sort_unstable();
        assert!(
            answered
                .iter()
                .copied()
                .eq(0..MAX_DEFERRED_RESPONSES as u64)
        );
        // Every slot came back with its task: a full queue defers again.
        sender
            .try_send(Bytes::from_static(b"occupied").into())
            .unwrap();
        finish(7).unwrap();
        assert_eq!(queue.recv().await.unwrap().into_bytes(), b"occupied"[..]);
        let answer = Sent::decode(queue.recv().await.unwrap()).message();
        assert_eq!(answer.meta.msgid, 7);
    }

    /// Every frame is counted once where it is sent and once where it is
    /// consumed, with its raw bytes; a frame that reached no write space
    /// also counts as discarded.
    #[cfg(feature = "metrics")]
    #[test]
    fn data_frames_are_counted_where_they_are_sent_and_consumed() {
        use crate::test_utils::{DebugValue, TestRecorder};

        let recorder = TestRecorder::new();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let len = MAX_DATA_LEN + 5;
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let state = state();
                let (base, mut queue) = handler(&state, 0);
                let (target, id, _pending) = pending_target(&base, &[&vec![0; len]]);
                // The connection loops back: the handler pushes to a request
                // that is pending on its own connection.
                let ctx = Context::server_ctx(
                    &state,
                    socket(&base),
                    MsgMeta {
                        msgid: id,
                        ..Default::default()
                    },
                );
                let buffers = [filled(&state, &vec![7; len])];
                let source = ReadSource::new(&buffers);
                let ops = [CopyOp::new(0, 0, len as u64)];
                let batch = CopyBatch::new(&ops).unwrap();
                let deadline = Instant::now() + Duration::from_secs(5);
                let pushing = push(&ctx, socket(&ctx), &batch, &source, deadline);
                let peer = async {
                    loop {
                        let frame = queue.recv().await.unwrap();
                        crate::sockets::test_util::deliver(&state, socket(&ctx), frame, 4096);
                    }
                };
                tokio::select! {
                    result = pushing => result.unwrap(),
                    () = peer => unreachable!(),
                }
                assert_eq!(target.received(), len as u64);
                // A frame for nobody is consumed and discarded.
                let mut lost =
                    IncomingData::begin(&state, socket(&ctx), head(u64::MAX, &[(0, 3)]), 3);
                lost.write(b"abc");
                lost.finish(&state, socket(&ctx)).unwrap();
            });
        });
        let values = recorder.snapshot();
        let counter = |name: &str, direction: Option<&str>| {
            values
                .iter()
                .find(|(key, ..)| {
                    key.name() == name
                        && direction.is_none_or(|direction| {
                            key.labels().any(|label| label.value() == direction)
                        })
                })
                .map(|(.., value)| match value {
                    DebugValue::Counter(value) => *value,
                    other => panic!("{name} is not a counter: {other:?}"),
                })
                .unwrap_or_else(|| panic!("{name} was not recorded"))
        };
        assert_eq!(counter("ruapc.data.frames.total", Some("sent")), 2);
        assert_eq!(counter("ruapc.data.bytes.total", Some("sent")), len as u64);
        assert_eq!(counter("ruapc.data.frames.total", Some("received")), 3);
        assert_eq!(
            counter("ruapc.data.bytes.total", Some("received")),
            len as u64 + 3
        );
        assert_eq!(counter("ruapc.data.frames.discarded.total", None), 1);
    }

    /// A full batch of disjoint, 64-bit destinations encodes successfully
    /// even when the wire's per-frame range limit is lower than the batch limit.
    #[test]
    fn worst_case_piece_head_fits_the_data_frame_limit() {
        let len = MAX_DATA_LEN.div_ceil(MAX_COPY_OPS) as u64;
        let ops: Vec<CopyOp> = (0..MAX_COPY_OPS)
            .map(|index| CopyOp::new(0, (1u64 << 40) + index as u64 * (len + 1), len))
            .collect();
        let batch = CopyBatch::new(&ops).unwrap();
        let mut encoded_bytes = 0;
        for piece in frame_pieces(&batch).unwrap() {
            assert!(piece.len() <= MAX_DATA_RANGES);
            // The wire encoder checks both the range count and encoded head size.
            let (_, bytes) = write_head(u64::MAX, Some(u64::MAX), &piece).unwrap();
            encoded_bytes += bytes as u64;
        }
        assert_eq!(encoded_bytes, batch.byte_count());
    }
}
