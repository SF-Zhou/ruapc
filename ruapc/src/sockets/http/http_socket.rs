use std::{
    pin::Pin,
    sync::{Arc, Weak},
    task::{Context as TaskContext, Poll, ready},
};

use bytes::{Bytes, BytesMut};
use hyper::body::Frame;
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_util::sync::WaitForCancellationFutureOwned;

use crate::{
    Error, ErrorKind, Message, MsgMeta, Result, Socket, State,
    msg::SendMsg,
    sockets::{ChannelConnection, Outbound, OutboundQueue, lifecycle::DuplexSocket},
};

/// HTTP reply path or bidirectional RPC stream.
#[derive(Clone, Debug)]
pub enum HttpSocket {
    /// Reply to one unary HTTP request by its local message ID.
    ForResponse(u64),
    /// Send requests and responses on the same HTTP/2 stream.
    Stream(StreamSocket),
}

/// Sender half of an HTTP/2 `/_rpc` bidirectional stream.
#[derive(Clone, Debug)]
pub struct StreamSocket {
    inner: Arc<ChannelConnection>,
}

impl DuplexSocket for StreamSocket {
    const NAME: &'static str = "HTTP";

    fn from_sender(sender: mpsc::Sender<Outbound>) -> Self {
        Self {
            inner: Arc::new(ChannelConnection::new(sender, Self::NAME)),
        }
    }

    fn channel(&self) -> &Arc<ChannelConnection> {
        &self.inner
    }
}

impl StreamSocket {
    /// Unique id of the underlying connection.
    pub(crate) fn conn_id(&self) -> u64 {
        self.inner.conn_id()
    }

    #[cfg(all(test, feature = "rdma"))]
    pub(crate) fn mark_closed(&self) -> bool {
        self.inner.close_once()
    }
}

impl From<StreamSocket> for Socket {
    fn from(stream: StreamSocket) -> Self {
        Self::HTTP(HttpSocket::Stream(stream))
    }
}

/// Request and response body for a bidirectional HTTP/2 RPC stream.
///
/// Adjacent small messages can share a body chunk. Each data frame owns
/// one chunk that holds its byte reservation.
pub struct ChannelBody {
    queue: OutboundQueue,
    /// Notify the reader on drop without keeping our own sender alive.
    channel: Weak<ChannelConnection>,
    /// Socket clones can outlive receive EOF. Register once per stream so
    /// shutdown wakes an idle body even while a handler retains its sender.
    closed: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl ChannelBody {
    pub(super) fn new(rx: mpsc::Receiver<Outbound>, stream: &StreamSocket) -> Self {
        Self {
            queue: OutboundQueue::new(rx),
            channel: Arc::downgrade(stream.channel()),
            closed: Box::pin(stream.channel().child_token().cancelled_owned()),
        }
    }
}

impl Drop for ChannelBody {
    fn drop(&mut self) {
        // Hyper can reset the stream while the reader is still dispatching
        // a buffered DATA chunk. Publish closure before dropping the queue.
        if let Some(channel) = self.channel.upgrade() {
            channel.request_close();
        }
    }
}

impl hyper::body::Body for ChannelBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        if self.closed.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        while let Some(frame) = ready!(self.queue.poll_recv(cx)) {
            if !frame.bytes.is_empty() {
                return Poll::Ready(Some(Ok(Frame::data(frame.into_bytes()))));
            }
        }
        Poll::Ready(None)
    }
}

impl HttpSocket {
    pub(crate) fn respond(
        msgid: u64,
        meta: &MsgMeta,
        payload: &impl Serialize,
        state: &State,
    ) -> Result<()> {
        if !meta.is_rsp() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("invalid msg type {:?}", meta),
            ));
        }
        let mut bytes = BytesMut::new();
        if let Err(err) = serde_json::to_writer(SendMsg::writer(&mut bytes), payload) {
            state
                .waiter
                .fail_unary(msgid, ErrorKind::SerdeJsonError.into());
            return Err(err.into());
        }
        let msg = Message {
            meta: meta.clone(),
            payload: bytes.into(),
        };
        state.waiter.post(msgid, None, msg);
        Ok(())
    }
}
