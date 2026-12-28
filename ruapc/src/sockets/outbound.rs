//! Frames queued for a stream connection's send loop.

use std::task::{Context, Poll, ready};

use bytes::{Bytes, BytesMut};
use tokio::sync::{OwnedSemaphorePermit, mpsc};

/// WS and HTTP/2 can put several already queued message frames into one
/// contiguous write. A single frame may be larger than the aggregate limit.
pub(crate) struct OutboundQueue {
    rx: mpsc::Receiver<Outbound>,
    ready: Vec<Outbound>,
}

impl OutboundQueue {
    pub(crate) const MAX_FRAMES: usize = 64;
    pub(crate) const MAX_BYTES: usize = 64 << 10;

    pub(crate) fn new(rx: mpsc::Receiver<Outbound>) -> Self {
        Self {
            rx,
            ready: Vec::new(),
        }
    }

    pub(crate) fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Outbound>> {
        if self.ready.is_empty() {
            // Take only what's ready now. Never wait to fill a batch.
            ready!(
                self.rx
                    .poll_recv_many(cx, &mut self.ready, Self::MAX_FRAMES)
            );
            // Pop from the end in wire order even when a data frame or
            // the byte limit splits this burst into several writes.
            self.ready.reverse();
        }

        // Keep data frames and large messages with their byte reservations.
        let mut size = 0;
        let mut count = 0;
        for frame in self.ready.iter().rev() {
            if frame.queued.is_some() || frame.byte_len() > Self::MAX_BYTES - size {
                break;
            }
            size += frame.byte_len();
            count += 1;
        }
        if count < 2 {
            // Forward a lone frame unchanged, or report a drained channel.
            return Poll::Ready(self.ready.pop());
        }
        let mut bytes = BytesMut::with_capacity(size);
        for frame in self.ready.drain(self.ready.len() - count..).rev() {
            bytes.extend_from_slice(&frame.bytes);
        }
        Poll::Ready(Some(bytes.into()))
    }
}

/// A contiguous frame or batch. Data frames and large messages hold
/// their byte reservations until the carrier writes or drops them.
#[derive(Debug)]
pub(crate) struct Outbound {
    // TCP writes slices directly and batching consumes the originals. Freezing
    // a frame with spare capacity can allocate a shared owner for each one.
    pub(super) bytes: BytesMut,
    queued: Option<OwnedSemaphorePermit>,
}

impl From<BytesMut> for Outbound {
    fn from(bytes: BytesMut) -> Self {
        Self {
            bytes,
            queued: None,
        }
    }
}

impl AsRef<[u8]> for Outbound {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Outbound {
    pub(crate) fn admitted(mut self, queued: OwnedSemaphorePermit) -> Self {
        self.queued = Some(queued);
        self
    }

    pub(crate) fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    /// Keep the reservation alive while the HTTP body chunk is in use.
    pub(crate) fn into_bytes(self) -> Bytes {
        if self.queued.is_some() {
            Bytes::from_owner(self)
        } else {
            self.bytes.freeze()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{future::poll_fn, sync::Arc};

    use futures_util::FutureExt;
    use tokio::sync::Semaphore;

    use super::*;

    impl From<Bytes> for Outbound {
        fn from(bytes: Bytes) -> Self {
            Self::from(BytesMut::from(bytes))
        }
    }

    /// A frame that was admitted with all `permits` of the returned budget.
    fn admitted(frame: Outbound, permits: u32) -> (Outbound, Arc<Semaphore>) {
        let budget = Arc::new(Semaphore::new(permits as usize));
        let queued = budget.clone().try_acquire_many_owned(permits).unwrap();
        (frame.admitted(queued), budget)
    }

    #[tokio::test]
    async fn one_ready_message_is_immediate_and_keeps_its_storage() {
        let (tx, rx) = mpsc::channel(1);
        let mut queue = OutboundQueue::new(rx);
        let mut message = BytesMut::with_capacity(128);
        message.extend_from_slice(b"one");
        let ptr = message.as_ptr();
        tx.try_send(message.into()).unwrap();
        let first = poll_fn(|cx| queue.poll_recv(cx))
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_eq!(first.into_bytes().as_ptr(), ptr);
        assert!(poll_fn(|cx| queue.poll_recv(cx)).now_or_never().is_none());
    }

    #[tokio::test]
    async fn aggregates_stop_at_the_frame_and_byte_limits() {
        let (tx, rx) = mpsc::channel(128);
        let mut queue = OutboundQueue::new(rx);
        let count = OutboundQueue::MAX_FRAMES;
        let size = OutboundQueue::MAX_BYTES;
        let sequence: Vec<_> = (0..count as u8).collect();
        for &value in &sequence {
            tx.try_send(Bytes::from(vec![value]).into()).unwrap();
        }
        let big = BytesMut::zeroed(size + 1);
        let ptr = big.as_ptr();
        for bytes in [
            BytesMut::from(vec![1; size - 1].as_slice()),
            BytesMut::from(&[2][..]),
            BytesMut::from(&[3][..]),
            big,
            BytesMut::from(&[5][..]),
            BytesMut::from(&[6][..]),
        ] {
            tx.try_send(bytes.into()).unwrap();
        }
        drop(tx);
        let mut chunks = Vec::new();
        while let Some(frame) = poll_fn(|cx| queue.poll_recv(cx)).await {
            chunks.push(frame.into_bytes());
        }
        assert_eq!(chunks.len(), 5);
        assert_eq!(chunks[0], sequence);
        assert_eq!(chunks[1].len(), size);
        assert_eq!(chunks[1][size - 1], 2);
        assert_eq!(chunks[2], [3][..]);
        assert_eq!(chunks[3].as_ptr(), ptr);
        assert_eq!(chunks[4], [5, 6][..]);
    }

    #[tokio::test]
    async fn gathered_data_alone_owns_its_budget_between_batches() {
        let (tx, rx) = mpsc::channel(5);
        let mut queue = OutboundQueue::new(rx);
        let (data, budget) = admitted(Bytes::from_static(b"data").into(), 4);
        let message = || Outbound::from(Bytes::from_static(b"x"));
        for frame in [message(), message(), data, message(), message()] {
            tx.try_send(frame).unwrap();
        }
        let mut next = || {
            poll_fn(|cx| queue.poll_recv(cx))
                .now_or_never()
                .unwrap()
                .unwrap()
                .into_bytes()
        };
        assert_eq!(next(), b"xx"[..]);
        let bytes = next();
        assert_eq!(bytes, b"data"[..]);
        assert_eq!(budget.available_permits(), 0);
        drop(bytes);
        assert_eq!(budget.available_permits(), 4);
        assert_eq!(next(), b"xx"[..]);
    }

    #[test]
    fn a_chunk_slice_holds_the_frames_budget_without_copying() {
        let data = BytesMut::from(&b"data"[..]);
        let ptr = data.as_ptr();
        let (frame, budget) = admitted(data.into(), 4);
        let chunk = frame.into_bytes();
        assert_eq!(chunk.as_ptr(), ptr);
        let tail = chunk.slice(2..);
        drop(chunk);
        assert_eq!(budget.available_permits(), 0);
        drop(tail);
        assert_eq!(budget.available_permits(), 4);
    }

    /// An admitted frame that never reaches a carrier returns its bytes.
    #[test]
    fn dropping_a_queued_frame_releases_its_queued_bytes() {
        let (frame, budget) = admitted(Outbound::from(Bytes::from_static(b"head")), 4);
        assert_eq!(budget.available_permits(), 0);
        drop(frame);
        assert_eq!(budget.available_permits(), 4);
    }
}
