use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{ChannelConnection, Outbound, connect::ConnectionMap};
use crate::{Endpoint, Error, ErrorKind, Result, State, TaskSupervisor, task::next_conn_id};

/// Identity and close-once state shared by stream transports.
#[derive(Debug)]
pub(crate) struct ConnectionLifecycle {
    conn_id: u64,
    state: AtomicU8,
    close_notification: CancellationToken,
}

impl ConnectionLifecycle {
    const OPEN: u8 = 0;
    const CLOSING: u8 = 1;
    const CLOSED: u8 = 2;

    pub(crate) fn new() -> Self {
        Self {
            conn_id: next_conn_id(),
            state: AtomicU8::new(Self::OPEN),
            close_notification: CancellationToken::new(),
        }
    }

    pub(crate) fn conn_id(&self) -> u64 {
        self.conn_id
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) != Self::OPEN
    }

    /// Stop admission and wake the transport. A transport task still owns
    /// waiter failure, metrics and eviction, even after several such requests.
    pub(crate) fn request_close(&self) {
        if self
            .state
            .compare_exchange(
                Self::OPEN,
                Self::CLOSING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            self.close_notification.cancel();
        }
    }

    pub(crate) fn close_once(&self) -> bool {
        if self.state.swap(Self::CLOSED, Ordering::AcqRel) == Self::CLOSED {
            return false;
        }
        self.close_notification.cancel();
        true
    }

    pub(crate) async fn closed(&self) {
        self.close_notification.cancelled().await;
    }

    pub(super) fn child_token(&self) -> CancellationToken {
        self.close_notification.child_token()
    }
}

/// TCP and WebSocket run the two halves of a connection as separate tasks.
/// HTTP/2 sends through the HTTP body instead.
pub(super) trait DuplexSocket: Clone + Send + Sync + 'static {
    const NAME: &'static str;
    #[cfg(feature = "metrics")]
    const METRIC_LABEL: &'static str = Self::NAME;

    fn from_sender(sender: mpsc::Sender<Outbound>) -> Self;
    fn channel(&self) -> &Arc<ChannelConnection>;

    fn open_queue() -> (Self, mpsc::Receiver<Outbound>) {
        let (tx, rx) = mpsc::channel(super::channel::STREAM_QUEUE_CAPACITY);
        (Self::from_sender(tx), rx)
    }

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
    registration: Option<(ConnectionMap<S>, Endpoint)>,
    addr: SocketAddr,
    state: Arc<State>,
}

impl<S: DuplexSocket> DuplexConnection<S> {
    /// Call after task registration, with no await before spawning the I/O.
    /// Only outbound connections have an entry in the client pool.
    pub(super) fn new(
        socket: S,
        registration: Option<(ConnectionMap<S>, Endpoint)>,
        addr: SocketAddr,
        state: &Arc<State>,
    ) -> Self {
        #[cfg(feature = "metrics")]
        state.metrics.connection_opened(S::METRIC_LABEL);
        Self {
            socket,
            registration,
            addr,
            state: state.clone(),
        }
    }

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
        let (socket, rx) = S::open_queue();
        let registration = endpoint.map(|endpoint| (sockets.clone(), endpoint));
        let writer = Self::new(socket.clone(), registration, addr, state);
        let reader = writer.clone();
        let send = send(rx);
        let receive = receive(socket.clone(), state.clone());
        tokio::spawn(async move {
            writer.run("send", sender.stopped(), send).await;
        });
        tokio::spawn(async move {
            reader.run("receive", receiver.stopped(), receive).await;
        });
        Ok(socket)
    }

    pub(super) async fn run(
        self,
        direction: &'static str,
        stopped: impl Future<Output = ()>,
        io: impl Future<Output = Result<()>>,
    ) {
        let channel = self.socket.channel();
        let closed =
            |reason: &str| Error::new(ErrorKind::ConnectionClosed, format!("{} {reason}", S::NAME));
        // Wake the other half on EOF or failure even when its own I/O will
        // never make progress. For HTTP/2 this also wakes the outgoing body.
        let error = tokio::select! {
            biased;
            () = stopped => closed("pool stopped"),
            () = channel.closed() => closed("connection closed"),
            result = io => result.err().unwrap_or_else(|| Error::new(
                ErrorKind::ConnectionClosed,
                format!("{} {direction} loop ended", S::NAME),
            )),
        };
        let addr = self.addr;
        if !channel.close_once() {
            return;
        }
        tracing::debug!("{direction} loop for {addr} ended: {error}");
        #[cfg(feature = "metrics")]
        self.state.metrics.connection_closed(S::METRIC_LABEL);
        let error = Error::new(
            ErrorKind::ConnectionClosed,
            format!("connection to {addr} closed: {error}"),
        );
        self.state.connection_closed(channel.conn_id(), &error);
        if let Some((sockets, endpoint)) = &self.registration {
            sockets.evict_if_current(endpoint, &self.socket);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_closes_once() {
        let lifecycle = ConnectionLifecycle::new();
        assert!(!lifecycle.is_closed());
        assert!(lifecycle.close_once());
        assert!(lifecycle.is_closed());
        assert!(!lifecycle.close_once());
    }

    #[tokio::test]
    async fn requested_close_fails_waiters_and_evicts_the_socket() {
        use std::{future::pending, time::Duration};

        use crate::{Context, SocketPoolConfig, tcp::TcpSocket};
        use futures_util::FutureExt;

        let ctx = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let map = ConnectionMap::default();
        let addr = "127.0.0.1:10001".parse().unwrap();
        let endpoint = Endpoint::tcp([addr]).unwrap();
        let (socket, _queue) = TcpSocket::open_queue();
        map.acquire(&endpoint, None, |_| async { Ok(socket.clone()) })
            .await
            .unwrap();
        let connection = DuplexConnection::new(
            socket.clone(),
            Some((map.clone(), endpoint.clone())),
            addr,
            &ctx.state,
        );
        let (id, reply) = ctx.state.waiter.alloc(Duration::from_secs(30));
        ctx.state.waiter.bind_connection(id, socket.conn_id());

        let mut run = std::pin::pin!(connection.run("receive", pending(), pending()));
        assert!(futures_util::poll!(run.as_mut()).is_pending());
        socket.channel().request_close();
        socket.channel().request_close();
        assert!(socket.is_closed());
        assert!(futures_util::poll!(run.as_mut()).is_ready());
        assert_eq!(
            reply.recv().now_or_never().unwrap().unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert!(!socket.channel().close_once());
        assert!(map.get_live(&endpoint).is_none());
    }
}
