use std::sync::Arc;

use serde::Serialize;
use tokio::sync::mpsc;

use crate::{
    State,
    error::Result,
    msg::{MsgMeta, frame::encode},
    sockets::{ChannelConnection, Outbound, lifecycle::DuplexSocket},
};

#[derive(Debug, Clone)]
pub struct TcpSocket {
    inner: Arc<ChannelConnection>,
}

impl TcpSocket {
    pub(crate) fn new(stream: mpsc::Sender<Outbound>) -> Self {
        Self {
            inner: Arc::new(ChannelConnection::new(stream, Self::NAME)),
        }
    }

    /// Unique id of the underlying connection.
    pub(crate) fn conn_id(&self) -> u64 {
        self.inner.conn_id()
    }

    #[cfg(test)]
    pub(crate) fn mark_closed(&self) -> bool {
        self.inner.close_once()
    }
}

impl DuplexSocket for TcpSocket {
    const NAME: &'static str = "TCP";

    fn from_sender(sender: mpsc::Sender<Outbound>) -> Self {
        Self::new(sender)
    }

    fn channel(&self) -> &ChannelConnection {
        &self.inner
    }
}

impl TcpSocket {
    pub(crate) async fn send<P: Serialize>(
        &self,
        meta: &mut MsgMeta,
        payload: &P,
        state: &Arc<State>,
    ) -> Result<()> {
        self.inner
            .send(meta, &state.waiter, |meta| {
                encode(meta, payload).map_err(Into::into)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::{Context, ErrorKind, MsgFlags, SocketPoolConfig};

    #[tokio::test]
    async fn closed_socket_rejects_request_after_binding_waiter() {
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let socket = TcpSocket::new(sender);
        assert!(socket.mark_closed());
        let (msgid, _waiter) = ctx.state.waiter.alloc(Duration::from_secs(1));
        let mut meta = MsgMeta {
            msgid,
            flags: MsgFlags::IsReq,
            ..Default::default()
        };

        let err = socket.send(&mut meta, &(), &ctx.state).await.unwrap_err();
        assert_eq!(err.kind, ErrorKind::ConnectionClosed);
    }
}
