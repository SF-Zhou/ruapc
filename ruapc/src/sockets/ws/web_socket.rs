use std::sync::Arc;

use tokio::sync::mpsc;

use crate::sockets::{ChannelConnection, Outbound, lifecycle::DuplexSocket};

#[derive(Debug, Clone)]
pub struct WebSocket {
    inner: Arc<ChannelConnection>,
}

impl WebSocket {
    pub(crate) fn new(stream: mpsc::Sender<Outbound>) -> Self {
        Self {
            inner: Arc::new(ChannelConnection::new(stream, Self::NAME)),
        }
    }

    /// Unique id of the underlying connection.
    pub(crate) fn conn_id(&self) -> u64 {
        self.inner.conn_id()
    }

    #[cfg(all(test, feature = "rdma"))]
    pub(crate) fn mark_closed(&self) -> bool {
        self.inner.close_once()
    }
}

impl DuplexSocket for WebSocket {
    const NAME: &'static str = "WebSocket";
    #[cfg(feature = "metrics")]
    const METRIC_LABEL: &'static str = "WS";

    fn from_sender(sender: mpsc::Sender<Outbound>) -> Self {
        Self::new(sender)
    }

    fn channel(&self) -> &Arc<ChannelConnection> {
        &self.inner
    }
}
