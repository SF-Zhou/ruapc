use std::{io::IoSlice, net::SocketAddr, sync::Arc};

use bytes::{Buf, BufMut, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::mpsc,
};
use tokio_util::sync::DropGuard;

use super::TcpSocket;
use crate::{
    Endpoint, Socket, State, TaskSupervisor,
    error::{Error, ErrorKind, Result},
    msg::frame::{self, Frame, Parsed},
    remote_memory::IncomingData,
    sockets::{Outbound, connect::ConnectionMap, lifecycle::DuplexConnection},
};

pub struct TcpSocketPool {
    socket_map: ConnectionMap<TcpSocket>,
    task_supervisor: TaskSupervisor,
}

impl TcpSocketPool {
    pub(crate) fn drop_guard(&self) -> DropGuard {
        self.task_supervisor.drop_guard()
    }

    pub(crate) async fn join(&self) {
        self.task_supervisor.all_stopped().await;
    }

    pub(crate) async fn acquire_with_deadline(
        &self,
        endpoint: &Endpoint,
        deadline: Option<std::time::Instant>,
        state: &Arc<State>,
    ) -> Result<Socket> {
        self.socket_map
            .acquire(endpoint, deadline, |addr| {
                self.connect_address(endpoint, addr, state)
            })
            .await
            .map(Into::into)
    }

    async fn connect_address(
        &self,
        endpoint: &Endpoint,
        addr: SocketAddr,
        state: &Arc<State>,
    ) -> Result<TcpSocket> {
        let stream = TcpStream::connect(addr)
            .await
            .map_err(|e| Error::new(ErrorKind::TcpConnectFailed, e.to_string()))?;
        super::configure_stream(&stream);

        self.add_socket(Some(endpoint.clone()), addr, stream, state)
    }

    pub(crate) fn try_acquire(&self, endpoint: &Endpoint) -> Option<Socket> {
        self.socket_map.try_get_live(endpoint).map(Into::into)
    }

    pub(crate) fn acquire_existing(&self, endpoint: &Endpoint) -> Option<Socket> {
        self.socket_map.get_live(endpoint).map(Into::into)
    }

    pub fn new() -> Self {
        Self {
            socket_map: ConnectionMap::default(),
            task_supervisor: TaskSupervisor::create(),
        }
    }

    pub fn add_socket(
        &self,
        endpoint: Option<Endpoint>,
        addr: SocketAddr,
        stream: tokio::net::TcpStream,
        state: &Arc<State>,
    ) -> Result<TcpSocket> {
        let (recv_stream, send_stream) = stream.into_split();
        DuplexConnection::start(
            &self.socket_map,
            &self.task_supervisor,
            endpoint,
            addr,
            state,
            |queue| Self::start_send_loop(send_stream, queue),
            |socket, state| Self::start_recv_loop(recv_stream, socket, state),
        )
    }

    async fn start_recv_loop(
        mut recv_stream: OwnedReadHalf,
        tcp_socket: TcpSocket,
        state: Arc<State>,
    ) -> Result<()> {
        let mut buffer = BytesMut::with_capacity(1 << 20);
        let socket = Socket::TCP(tcp_socket);
        loop {
            match frame::parse_frame(&mut buffer)? {
                Parsed::Frame(Frame::Message(bytes)) => {
                    state.handle_frame(&socket, bytes)?;
                }
                Parsed::Frame(Frame::Data { head, len }) => {
                    let mut incoming = IncomingData::begin(&state, &socket, head, len);
                    Self::receive_data(&mut recv_stream, &mut buffer, &mut incoming).await?;
                    incoming.finish(&state, &socket)?;
                }
                // The parser sized the buffer for a frame known to be
                // incomplete, instead of doubling and copying it through
                // repeated reads. Read little beyond that frame: bytes of a
                // data frame that land here are copied once more, those read
                // later go straight to their destination.
                Parsed::Incomplete { missing } => {
                    let limit = missing.saturating_add(READ_AHEAD);
                    if buffer.capacity() - buffer.len() < READ_AHEAD {
                        buffer.reserve(READ_AHEAD);
                    }
                    let n = recv_stream
                        .read_buf(&mut (&mut buffer).limit(limit))
                        .await
                        .map_err(recv_failed)?;
                    if n == 0 {
                        return Err(end_of_stream());
                    }
                }
            }
        }
    }

    /// Consumes a data frame's raw bytes, which follow its head on the stream.
    ///
    /// Bytes that arrived in the receive buffer with the head are copied from
    /// there. The others are read from the socket straight into their
    /// destination while its write space is locked: only the nonblocking
    /// read runs under the lock, never the wait for readiness. Ranges too
    /// short for a read of their own, and bytes without a destination, pass
    /// through the receive buffer, which is empty by then.
    async fn receive_data(
        recv_stream: &mut OwnedReadHalf,
        buffer: &mut BytesMut,
        incoming: &mut IncomingData,
    ) -> Result<()> {
        let buffered = incoming.remaining().min(buffer.len());
        incoming.write(&buffer[..buffered]);
        buffer.advance(buffered);
        while incoming.remaining() > 0 {
            recv_stream.readable().await.map_err(recv_failed)?;
            let direct = incoming.read_with(DIRECT_READ_MIN, |slices| {
                recv_stream.try_read_vectored(slices)
            });
            let read = direct.unwrap_or_else(|| {
                let limit = incoming.remaining().min(READ_AHEAD);
                buffer.reserve(limit);
                let read = recv_stream.try_read_buf(&mut (&mut *buffer).limit(limit));
                incoming.write(buffer);
                buffer.clear();
                read
            });
            match read {
                Ok(0) => return Err(end_of_stream()),
                Ok(_) => {}
                // Readiness was stale; wait for the socket again.
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(recv_failed(error)),
            }
        }
        Ok(())
    }

    async fn start_send_loop(
        mut send_stream: OwnedWriteHalf,
        mut receiver: mpsc::Receiver<Outbound>,
    ) -> Result<()> {
        const LIMIT: usize = 64;
        let mut frames = Vec::with_capacity(LIMIT);
        while receiver.recv_many(&mut frames, LIMIT).await > 0 {
            frames.retain(|frame| !frame.bytes.is_empty());
            while !frames.is_empty() {
                let mut slices = [IoSlice::new(&[]); LIMIT];
                for (slice, frame) in slices.iter_mut().zip(&frames) {
                    *slice = IoSlice::new(&frame.bytes);
                }
                match send_stream.write_vectored(&slices[..frames.len()]).await {
                    Ok(0) => {
                        return Err(Error::new(
                            ErrorKind::TcpSendMsgFailed,
                            "socket accepted no bytes".into(),
                        ));
                    }
                    Ok(written) => consume_written(&mut frames, written),
                    Err(e) => return Err(Error::new(ErrorKind::TcpSendMsgFailed, e.to_string())),
                }
            }
        }
        Ok(())
    }
}

/// Release only complete frames and keep a partial frame's full reservation.
fn consume_written(frames: &mut Vec<Outbound>, mut written: usize) {
    let mut complete = 0;
    for frame in frames.iter_mut() {
        if written < frame.byte_len() {
            frame.bytes.advance(written);
            break;
        }
        written -= frame.byte_len();
        complete += 1;
    }
    frames.drain(..complete);
}

/// Bytes read beyond what the frame under assembly needs. Batches small
/// messages into few reads, and bounds how much of a data frame is received
/// into the buffer instead of its destination.
const READ_AHEAD: usize = 64 << 10;

/// Shortest remainder of a destination range that gets a socket read of its
/// own. Shorter ones are cheaper to read together and copy.
const DIRECT_READ_MIN: usize = 4 << 10;

fn recv_failed(error: std::io::Error) -> Error {
    Error::new(ErrorKind::TcpRecvMsgFailed, error.to_string())
}

fn end_of_stream() -> Error {
    Error::new(ErrorKind::TcpRecvMsgFailed, "socket eof".to_string())
}

impl std::fmt::Debug for TcpSocketPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpSocketPool").finish()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::Semaphore,
    };

    use super::*;
    use crate::sockets::lifecycle::DuplexSocket;
    use crate::{Context, MsgFlags, MsgMeta, RawStream, SocketPoolConfig, sockets::AcquireOptions};

    #[test]
    fn partial_vectored_writes_release_only_complete_frames() {
        let budget = Arc::new(Semaphore::new(8));
        let mut frames: Vec<_> = [b"abcd", b"efgh"]
            .map(|bytes| {
                let permit = budget.clone().try_acquire_many_owned(4).unwrap();
                Outbound::from(Bytes::from_static(bytes)).admitted(permit)
            })
            .into();
        consume_written(&mut frames, 2);
        assert_eq!(budget.available_permits(), 0);
        assert_eq!(frames[0].bytes, b"cd"[..]);
        consume_written(&mut frames, 3);
        assert_eq!(budget.available_permits(), 4);
        assert_eq!(frames[0].bytes, b"fgh"[..]);
        consume_written(&mut frames, 3);
        assert_eq!(budget.available_permits(), 8);
        assert!(frames.is_empty());
    }

    #[tokio::test]
    async fn test_tcp_socket_pool_debug_format() {
        let pool = TcpSocketPool::new();
        let debug = format!("{pool:?}");
        assert!(debug.contains("TcpSocketPool"));
    }

    /// A peer that sends EOF is gone: the server must close its own write half
    /// (and thus the descriptor) instead of keeping the connection half open in
    /// `CLOSE_WAIT` until the pool stops.
    #[tokio::test]
    async fn peer_eof_closes_server_write_half() {
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = ctx.state.clone();
        let accept = tokio::spawn(async move {
            while let Ok((stream, peer)) = listener.accept().await {
                state
                    .clone()
                    .handle_new_stream(RawStream::TCP(stream), peer)
                    .await;
            }
        });

        // Send FIN without waiting for the connection to be fully established
        // on the server side; EOF is observable as soon as the accept loop ran.
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.shutdown().await.unwrap();
        let mut buf = [0u8; 1];
        let closed = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf)).await;
        accept.abort();
        let n = closed
            .expect("server must close the connection after peer EOF")
            .expect("client read must succeed");
        assert_eq!(n, 0, "client must observe the server FIN");
    }

    /// The client-side mirror: when the remote closes, the recv loop must evict
    /// the socket and close the local half instead of holding the pooled
    /// connection (and its descriptor) open.
    #[tokio::test]
    async fn remote_eof_evicts_and_closes_client_socket() {
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.shutdown().await.unwrap();
            let mut buf = [0u8; 1];
            let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
                .await
                .expect("client must close its half after the server EOF")
                .expect("server read must succeed");
            assert_eq!(n, 0);
        });

        let endpoint: Endpoint = format!("tcp://{addr}").parse().unwrap();
        let socket = ctx
            .state
            .socket_pool
            .acquire(&endpoint, &ctx.state)
            .await
            .unwrap();
        let Socket::TCP(tcp_socket) = &socket else {
            panic!("TCP endpoint must acquire a TCP socket");
        };
        server.await.unwrap();

        // The receive loop runs teardown asynchronously with respect to the
        // FIN the raw peer observed; wait for the eviction to become visible.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if ctx
                .state
                .socket_pool
                .try_acquire(&endpoint, AcquireOptions::default())
                .is_none()
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "closed connection must be evicted from the pool"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(tcp_socket.is_closed());
    }

    /// A failed send loop must end the pending receive loop of the same
    /// connection without stopping the pool.
    ///
    /// The receive loop cannot observe the failure by itself: the peer keeps its
    /// write direction open, so reads stay pending forever. Only the connection's
    /// teardown signal raced into the select ends it. Without that arm the
    /// receive task keeps the read half and its descriptor registered, so the
    /// registration count stays above the idle baseline and only stopping the
    /// whole pool would reclaim them.
    #[tokio::test]
    async fn send_failure_releases_pending_receive_half() {
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let pool = TcpSocketPool::new();
        let idle_tasks = pool.task_supervisor.running_tasks();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // The test peer owns the connection for the whole test: dropping it would
        // send a FIN and end the receive loop through the EOF path instead.
        let _client = TcpStream::connect(addr).await.unwrap();
        let (mut server_stream, peer) = listener.accept().await.unwrap();

        // Half-close only the write direction before the pool takes the stream:
        // the send loop's next write fails, while the receive loop stays blocked
        // because the peer never sends data or EOF.
        server_stream.shutdown().await.unwrap();
        let socket = pool
            .add_socket(None, peer, server_stream, &ctx.state)
            .unwrap();

        // One queued request makes the send loop attempt the failing write. The
        // response receiver stays bound: teardown eagerly fails it.
        let (msgid, response) = ctx.state.waiter.alloc(Duration::from_secs(10));
        let mut meta = MsgMeta {
            msgid,
            flags: MsgFlags::IsReq,
            ..Default::default()
        };
        Socket::from(&socket)
            .send(&mut meta, &(), &ctx.state)
            .await
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(2), response.recv())
            .await
            .expect("teardown must fail the bound waiter before its deadline")
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);

        // The receive loop future owned the read half and one task registration;
        // returning to the idle count proves both were released. The supervisor
        // keeps one guard for its internal stop observer, so the idle count
        // also shows the pool itself is still running.
        let stopped = tokio::time::timeout(Duration::from_secs(2), async {
            while pool.task_supervisor.running_tasks() != idle_tasks {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            stopped.is_ok(),
            "receive task stayed registered: {} != {idle_tasks}",
            pool.task_supervisor.running_tasks(),
        );
        assert!(socket.is_closed());

        // Only the failed connection may end: the pool keeps accepting new
        // connections and their loops stay registered.
        let _client2 = TcpStream::connect(addr).await.unwrap();
        let (server_stream2, peer2) = listener.accept().await.unwrap();
        let second = pool
            .add_socket(None, peer2, server_stream2, &ctx.state)
            .expect("a connection failure must not stop the pool");
        assert!(!second.is_closed());
        assert_eq!(pool.task_supervisor.running_tasks(), idle_tasks + 2);
    }
}
