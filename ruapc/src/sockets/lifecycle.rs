use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use foldhash::fast::RandomState;
use tokio::sync::{RwLock, mpsc};
use tokio_util::sync::CancellationToken;

use super::{ChannelConnection, Outbound};
use crate::{Endpoint, Error, ErrorKind, Result, State, TaskSupervisor, task::next_conn_id};

/// Identity and close-once state shared by stream transports.
#[derive(Debug)]
pub(crate) struct ConnectionLifecycle {
    conn_id: u64,
    closed: std::sync::atomic::AtomicBool,
    close_notification: CancellationToken,
}

impl ConnectionLifecycle {
    pub(crate) fn new() -> Self {
        Self {
            conn_id: next_conn_id(),
            closed: std::sync::atomic::AtomicBool::new(false),
            close_notification: CancellationToken::new(),
        }
    }

    pub(crate) fn conn_id(&self) -> u64 {
        self.conn_id
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn close_once(&self) -> bool {
        if self.closed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return false;
        }
        self.close_notification.cancel();
        true
    }

    pub(crate) async fn closed(&self) {
        self.close_notification.cancelled().await;
    }
}

/// Operations required by the client-side one-connection-per-endpoint maps.
/// This is a static generic bound; RuaPC never dispatches through `dyn`.
pub(crate) trait PoolConnection: Clone {
    fn is_closed(&self) -> bool;
    fn same_connection(&self, other: &Self) -> bool;
}

#[derive(Debug)]
pub(crate) struct ConnectionMap<S> {
    inner: Arc<RwLock<HashMap<Endpoint, S, RandomState>>>,
}

impl<S> Clone for ConnectionMap<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<S> Default for ConnectionMap<S> {
    fn default() -> Self {
        Self {
            inner: Arc::default(),
        }
    }
}

impl<S: PoolConnection> ConnectionMap<S> {
    pub(crate) fn try_get_live(&self, endpoint: &Endpoint) -> Option<S> {
        self.inner
            .try_read()
            .ok()?
            .get(endpoint)
            .filter(|socket| !socket.is_closed())
            .cloned()
    }

    pub(crate) async fn get_live(&self, endpoint: &Endpoint) -> Option<S> {
        self.inner
            .read()
            .await
            .get(endpoint)
            .filter(|socket| !socket.is_closed())
            .cloned()
    }

    pub(crate) async fn publish(&self, endpoint: Endpoint, socket: S) {
        self.inner.write().await.insert(endpoint, socket);
    }

    /// Creates and publishes a socket while holding the map lock. Use this
    /// when creation starts teardown tasks that may immediately evict it.
    pub(crate) async fn try_publish_with(
        &self,
        endpoint: Endpoint,
        create: impl FnOnce() -> Result<S>,
    ) -> Result<S> {
        let mut sockets = self.inner.write().await;
        let socket = create()?;
        sockets.insert(endpoint, socket.clone());
        Ok(socket)
    }

    pub(crate) async fn evict_if_current(&self, endpoint: &Endpoint, socket: &S) {
        let mut sockets = self.inner.write().await;
        if sockets
            .get(endpoint)
            .is_some_and(|current| current.same_connection(socket))
        {
            sockets.remove(endpoint);
        }
    }
}

/// TCP and WebSocket run the two halves of a connection as separate tasks.
/// HTTP/2 sends through the HTTP body instead.
pub(super) trait DuplexSocket: Clone + Send + Sync + 'static {
    const NAME: &'static str;
    #[cfg(feature = "metrics")]
    const METRIC_LABEL: &'static str = Self::NAME;

    fn from_sender(sender: mpsc::Sender<Outbound>) -> Self;
    fn channel(&self) -> &ChannelConnection;
}

impl<S: DuplexSocket> PoolConnection for S {
    fn is_closed(&self) -> bool {
        self.channel().is_closed()
    }

    fn same_connection(&self, other: &Self) -> bool {
        self.channel().conn_id() == other.channel().conn_id()
    }
}

#[derive(Clone)]
pub(super) struct DuplexConnection<S> {
    socket: S,
    sockets: ConnectionMap<S>,
    endpoint: Option<Endpoint>,
    addr: SocketAddr,
    state: Arc<State>,
}

impl<S: DuplexSocket> DuplexConnection<S> {
    pub(super) fn start<Tx, Rx>(
        sockets: &ConnectionMap<S>,
        supervisor: &TaskSupervisor,
        endpoint: Option<Endpoint>,
        addr: SocketAddr,
        state: &Arc<State>,
        send: impl FnOnce(mpsc::Receiver<Outbound>) -> Tx,
        receive: impl FnOnce(S, Arc<State>) -> Rx,
    ) -> Result<S>
    where
        Tx: Future<Output = Result<()>> + Send + 'static,
        Rx: Future<Output = Result<()>> + Send + 'static,
    {
        // Reserve both registrations before either task can start or record
        // a connection. Shutdown may race either registration.
        let register = || {
            supervisor.try_start_async_task().ok_or_else(|| {
                Error::new(
                    ErrorKind::ConnectionClosed,
                    format!("{} pool stopped", S::NAME),
                )
            })
        };
        let sender = register()?;
        let receiver = register()?;
        let (tx, rx) = mpsc::channel(1024);
        let socket = S::from_sender(tx);
        let writer = Self {
            socket: socket.clone(),
            sockets: sockets.clone(),
            endpoint,
            addr,
            state: state.clone(),
        };
        let reader = writer.clone();
        let send = send(rx);
        let receive = receive(socket.clone(), state.clone());
        #[cfg(feature = "metrics")]
        state.metrics.connection_opened(S::METRIC_LABEL);

        tokio::spawn(async move {
            writer.run("send", sender.stopped(), send).await;
        });
        tokio::spawn(async move {
            reader.run("receive", receiver.stopped(), receive).await;
        });
        Ok(socket)
    }

    async fn run(
        self,
        direction: &'static str,
        stopped: impl Future<Output = ()>,
        io: impl Future<Output = Result<()>>,
    ) {
        let channel = self.socket.channel();
        let closed =
            |reason: &str| Error::new(ErrorKind::ConnectionClosed, format!("{} {reason}", S::NAME));
        // Both halves hold the queue sender. Explicitly wake the other half
        // on EOF or failure even when its own I/O will never make progress.
        let error = tokio::select! {
            () = stopped => closed("pool stopped"),
            () = channel.closed() => closed("connection closed"),
            result = io => result.err().unwrap_or_else(|| Error::new(
                ErrorKind::ConnectionClosed,
                format!("{} {direction} loop ended", S::NAME),
            )),
        };
        let addr = self.addr;
        tracing::debug!("{direction} loop for {addr} ended: {error}");
        if !channel.close_once() {
            return;
        }
        #[cfg(feature = "metrics")]
        self.state.metrics.connection_closed(S::METRIC_LABEL);
        if let Some(endpoint) = &self.endpoint {
            self.sockets.evict_if_current(endpoint, &self.socket).await;
        }
        let error = Error::new(
            ErrorKind::ConnectionClosed,
            format!("connection to {addr} closed: {error}"),
        );
        self.state.connection_closed(channel.conn_id(), &error);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[derive(Clone)]
    struct TestConnection {
        id: u64,
        closed: Arc<AtomicBool>,
    }

    impl TestConnection {
        fn new(id: u64) -> Self {
            Self {
                id,
                closed: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    impl PoolConnection for TestConnection {
        fn is_closed(&self) -> bool {
            self.closed.load(Ordering::Acquire)
        }

        fn same_connection(&self, other: &Self) -> bool {
            self.id == other.id
        }
    }

    #[test]
    fn lifecycle_closes_once() {
        let lifecycle = ConnectionLifecycle::new();
        assert!(!lifecycle.is_closed());
        assert!(lifecycle.close_once());
        assert!(lifecycle.is_closed());
        assert!(!lifecycle.close_once());
    }

    #[tokio::test]
    async fn stale_eviction_preserves_replacement() {
        let map = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let old = TestConnection::new(1);
        let replacement = TestConnection::new(2);
        map.publish(endpoint.clone(), old.clone()).await;
        map.publish(endpoint.clone(), replacement.clone()).await;

        map.evict_if_current(&endpoint, &old).await;

        assert_eq!(map.get_live(&endpoint).await.unwrap().id, replacement.id);
    }

    #[tokio::test]
    async fn closed_connections_are_not_returned() {
        let map = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let connection = TestConnection::new(1);
        map.publish(endpoint.clone(), connection.clone()).await;
        connection.closed.store(true, Ordering::Release);

        assert!(map.get_live(&endpoint).await.is_none());
    }
}
