use std::{future::poll_fn, net::SocketAddr, sync::Arc};

use bytes::Bytes;
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
};
use tokio_tungstenite::{
    WebSocketStream, accept_async_with_config, client_async_with_config, tungstenite,
};
use tokio_util::sync::DropGuard;

use super::WebSocket;
use crate::{
    ConnectionMap, Endpoint, Message, RawStream, Socket, State, TaskSupervisor,
    error::{Error, ErrorKind, Result},
    msg::frame::{Frame, FrameDecoder, MAX_MSG_SIZE, decode_frames},
    remote_memory::IncomingData,
    sockets::{Outbound, OutboundQueue, connect::ConnectGroups, lifecycle::DuplexConnection, tcp},
};

/// Keep room for a single large stream frame. Aggregates have a smaller limit.
pub(crate) fn web_socket_config() -> tungstenite::protocol::WebSocketConfig {
    tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(MAX_MSG_SIZE))
        .max_frame_size(Some(MAX_MSG_SIZE))
}

pub struct WebSocketPool {
    socket_map: ConnectionMap<WebSocket>,
    connect_groups: ConnectGroups,
    task_supervisor: TaskSupervisor,
}

impl WebSocketPool {
    pub(crate) fn new() -> Self {
        Self {
            socket_map: ConnectionMap::default(),
            connect_groups: Default::default(),
            task_supervisor: TaskSupervisor::create(),
        }
    }

    pub(crate) async fn handle_new_stream(
        &self,
        state: &Arc<State>,
        stream: RawStream,
        addr: SocketAddr,
    ) -> Result<()> {
        match stream {
            RawStream::TCP(tcp_stream) => {
                let stream = accept_async_with_config(tcp_stream, Some(web_socket_config()))
                    .await
                    .map_err(|e| Error::new(ErrorKind::WebSocketAcceptFailed, e.to_string()))?;
                self.add_socket(None, addr, stream, state)?;
            }
            RawStream::WS(web_socket_stream) => {
                self.add_socket(None, addr, *web_socket_stream, state)?;
            }
        }
        Ok(())
    }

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
        self.connect_groups
            .acquire(&self.socket_map, endpoint, deadline, |addr| {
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
    ) -> Result<WebSocket> {
        // Connect the TCP stream ourselves so socket options (nodelay,
        // keepalive) can be applied before the WebSocket handshake.
        let tcp_stream = tokio::net::TcpStream::connect(addr)
            .await
            .map_err(|e| Error::new(ErrorKind::WebSocketConnectFailed, e.to_string()))?;
        tcp::configure_stream(&tcp_stream);
        let (stream, _) = client_async_with_config(
            format!("ws://{addr}"),
            tcp_stream,
            Some(web_socket_config()),
        )
        .await
        .map_err(|e| Error::new(ErrorKind::WebSocketConnectFailed, e.to_string()))?;

        self.socket_map
            .try_publish_with(endpoint.clone(), || {
                self.add_socket(Some(endpoint.clone()), addr, stream, state)
            })
            .await
    }

    pub(crate) fn try_acquire(&self, endpoint: &Endpoint) -> Option<Socket> {
        self.socket_map.try_get_live(endpoint).map(Into::into)
    }

    pub(crate) async fn acquire_existing(&self, endpoint: &Endpoint) -> Option<Socket> {
        self.socket_map.get_live(endpoint).await.map(Into::into)
    }

    pub fn add_socket<S>(
        &self,
        endpoint: Option<Endpoint>,
        addr: SocketAddr,
        stream: WebSocketStream<S>,
        state: &Arc<State>,
    ) -> Result<WebSocket>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (send_stream, recv_stream) = stream.split();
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

    async fn start_recv_loop<S>(
        mut recv_stream: SplitStream<WebSocketStream<S>>,
        web_socket: WebSocket,
        state: Arc<State>,
    ) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let socket = Socket::WS(web_socket);
        while let Some(msg) = recv_stream.next().await {
            let msg = msg.map_err(|e| Error::new(ErrorKind::WebSocketRecvFailed, e.to_string()))?;
            match msg {
                tungstenite::Message::Binary(bytes) => Self::handle_binary(bytes, &socket, &state)?,
                tungstenite::Message::Close(_) => {
                    return Err(Error::kind(ErrorKind::WebSocketClosed));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// A binary message carries complete message frames or one data frame
    /// with exactly its raw bytes. No frame spans two binary messages.
    /// As on TCP, a malformed suffix can follow already dispatched messages.
    fn handle_binary(mut input: Bytes, socket: &Socket, state: &Arc<State>) -> Result<()> {
        let size = input.len();
        let frame = FrameDecoder::default()
            .decode_frame(&mut input)?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ParseMsgFailed,
                    "incomplete WebSocket frame".into(),
                )
            })?;
        match frame {
            Frame::Message(body) => {
                if !input.is_empty() && size > OutboundQueue::MAX_BYTES {
                    return Err(Error::new(
                        ErrorKind::ParseMsgFailed,
                        "WebSocket message batch too large".into(),
                    ));
                }
                state.handle_recv(socket, Message::parse(body)?)?;
                let mut count = 1;
                decode_frames(&input, |body| {
                    count += 1;
                    if count > OutboundQueue::MAX_FRAMES {
                        return Err(Error::new(
                            ErrorKind::ParseMsgFailed,
                            "too many frames in WebSocket message".into(),
                        ));
                    }
                    state.handle_recv(socket, Message::parse(body)?)
                })
            }
            // The rest of the message is the frame's raw bytes, copied from
            // it into their destination.
            Frame::Data { head, len } => {
                if input.len() != len {
                    return Err(Error::new(
                        ErrorKind::ParseMsgFailed,
                        format!(
                            "WebSocket message carries {} bytes for a data frame of {len}",
                            input.len()
                        ),
                    ));
                }
                let mut incoming = IncomingData::begin(state, socket, head, len);
                incoming.write(&input);
                incoming.finish(state, socket)
            }
        }
    }

    async fn start_send_loop<S>(
        mut send_stream: SplitSink<WebSocketStream<S>, tungstenite::Message>,
        receiver: mpsc::Receiver<Outbound>,
    ) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut queue = OutboundQueue::new(receiver);
        while let Some(frame) = poll_fn(|cx| queue.poll_recv(cx)).await {
            // Tungstenite can drop the bytes before flushing its own buffer.
            // Leave the byte reservation in the segment until send completes.
            let segment = frame.into_segment();
            send_stream
                .send(tungstenite::Message::Binary(segment.bytes))
                .await
                .map_err(|e| Error::new(ErrorKind::WebSocketSendFailed, e.to_string()))?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for WebSocketPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSocketPool").finish()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::FutureExt;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, duplex},
        net::{TcpListener, TcpStream},
        sync::Semaphore,
    };

    use super::*;
    use crate::msg::frame::encode;
    use crate::sockets::{MAX_DEFERRED_RESPONSES, PoolConnection};
    use crate::{Context, ListenMode, MsgFlags, MsgMeta, RawStream, SocketPoolConfig};
    use tokio_tungstenite::tungstenite::protocol::Role;

    #[tokio::test]
    async fn ready_replies_share_a_binary_message_and_reach_their_waiters() {
        let state = Context::create(&SocketPoolConfig::stream_only())
            .unwrap()
            .state;
        let (tx, rx) = mpsc::channel(OutboundQueue::MAX_FRAMES);
        let socket = Socket::WS(WebSocket::new(tx));
        let mut replies = Vec::new();
        for value in 0..OutboundQueue::MAX_FRAMES {
            let (msgid, reply) = state.waiter.alloc(Duration::from_secs(10));
            state
                .waiter
                .bind_connection(msgid, socket.conn_id().unwrap());
            let mut meta = MsgMeta {
                msgid,
                flags: MsgFlags::IsRsp,
                ..Default::default()
            };
            socket.send(&mut meta, &value, &state).await.unwrap();
            replies.push(reply);
        }

        let (local, peer) = duplex(OutboundQueue::MAX_BYTES);
        let stream = WebSocketStream::from_raw_socket(local, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(peer, Role::Server, None).await;
        let mut send = Box::pin(WebSocketPool::start_send_loop(stream.split().0, rx));
        assert!(send.as_mut().now_or_never().is_none());
        let msg = peer.next().now_or_never().unwrap().unwrap().unwrap();
        WebSocketPool::handle_binary(msg.into_data(), &socket, &state).unwrap();
        for (value, reply) in replies.into_iter().enumerate() {
            let msg = reply.recv().now_or_never().unwrap().unwrap();
            assert_eq!(msg.payload.deserialize::<usize>(&msg.meta).unwrap(), value);
        }
        assert!(peer.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn exhausted_deferrals_stop_the_current_batch_before_the_next_reply() {
        let state = Context::create(&SocketPoolConfig::stream_only())
            .unwrap()
            .state;
        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(Bytes::from_static(b"occupied").into()).unwrap();
        let socket = Socket::WS(WebSocket::new(tx));
        let channel = socket.stream_channel().unwrap();
        let _held: Vec<_> = (0..MAX_DEFERRED_RESPONSES)
            .map(|_| channel.try_defer_response().unwrap())
            .collect();
        let (msgid, _reply) = state.waiter.alloc(Duration::from_secs(30));
        state.waiter.bind_connection(msgid, channel.conn_id());
        let unknown = MsgMeta {
            flags: MsgFlags::IsReq,
            method: "Unknown/method".into(),
            timeout_ms: 30_000,
            ..Default::default()
        };
        let response = MsgMeta {
            flags: MsgFlags::IsRsp,
            msgid,
            ..Default::default()
        };
        let batch = [
            encode(&unknown, &()).unwrap(),
            encode(&response, &()).unwrap(),
        ]
        .concat();
        let err = WebSocketPool::handle_binary(batch.into(), &socket, &state).unwrap_err();
        assert_eq!(err.kind, ErrorKind::ConnectionClosed);
        assert!(channel.is_closed());
        assert!(state.waiter.contains_message_id(msgid));
    }

    #[tokio::test]
    async fn blocked_flush_keeps_data_budget_until_cancelled() {
        let (local, _peer) = duplex(1);
        let stream = WebSocketStream::from_raw_socket(local, Role::Server, None).await;
        let (tx, rx) = mpsc::channel(1);
        let budget = Arc::new(Semaphore::new(4));
        let permit = budget.clone().try_acquire_many_owned(4).unwrap();
        tx.try_send(Outbound::from(Bytes::from_static(b"data")).admitted(permit))
            .unwrap();
        let mut send = Box::pin(WebSocketPool::start_send_loop(stream.split().0, rx));
        assert!(send.as_mut().now_or_never().is_none());
        assert_eq!(tx.capacity(), 1);
        assert_eq!(budget.available_permits(), 0);
        drop(send);
        assert_eq!(budget.available_permits(), 4);
    }

    #[tokio::test]
    async fn binary_message_limits_only_apply_to_aggregates() {
        let state = Context::create(&SocketPoolConfig::stream_only())
            .unwrap()
            .state;
        let (sender, _queue) = mpsc::channel(1);
        let socket = Socket::WS(WebSocket::new(sender));
        let meta = MsgMeta {
            flags: MsgFlags::IsRsp,
            ..Default::default()
        };
        let small = encode(&meta, &"x").unwrap();
        let big = encode(&meta, &"x".repeat(OutboundQueue::MAX_BYTES)).unwrap();
        WebSocketPool::handle_binary(big.clone(), &socket, &state).unwrap();
        for invalid in [
            small.repeat(OutboundQueue::MAX_FRAMES + 1),
            [small.as_ref(), big.as_ref()].concat(),
            [small.as_ref(), &small[..small.len() - 1]].concat(),
        ] {
            let err = WebSocketPool::handle_binary(invalid.into(), &socket, &state).unwrap_err();
            assert_eq!(err.kind, ErrorKind::ParseMsgFailed);
        }
    }

    /// A data frame must be alone with exactly the bytes its head describes.
    #[tokio::test]
    async fn data_frames_require_a_dedicated_binary_message() {
        use crate::sockets::test_util::{data_frame, pending_write_space};

        let config = SocketPoolConfig {
            #[cfg(feature = "rdma")]
            rdma: None,
            ..Default::default()
        };
        let state = Context::create(&config).unwrap().state;
        let (sender, _queue) = mpsc::channel(8);
        let socket = Socket::WS(WebSocket::new(sender));
        let (target, id, _pending) = pending_write_space(&state, &socket, b"........");
        let frame = data_frame(id, None, &[(2, 4)], b"wxyz");

        WebSocketPool::handle_binary(frame.clone(), &socket, &state).unwrap();
        assert_eq!(target.received(), 4);

        // Fewer or more bytes than the head describes, a cut head and a
        // second frame in the same message all fail the connection, and
        // none of them writes anything.
        let mut longer = bytes::BytesMut::from(&frame[..]);
        longer.extend_from_slice(b"!");
        let mut doubled = bytes::BytesMut::from(&frame[..]);
        doubled.extend_from_slice(&frame);
        let message = encode(&MsgMeta::default(), &"x").unwrap();
        let mut trailed = bytes::BytesMut::from(&message[..]);
        trailed.extend_from_slice(b"!");
        for invalid in [
            frame.slice(..frame.len() - 1),
            longer.freeze(),
            doubled.freeze(),
            [message.as_ref(), frame.as_ref()].concat().into(),
            [frame.as_ref(), message.as_ref()].concat().into(),
            frame.slice(..frame.len() - 5),
            frame.slice(..3),
            Bytes::new(),
            trailed.freeze(),
            message.slice(..message.len() - 1),
        ] {
            let error = WebSocketPool::handle_binary(invalid, &socket, &state).unwrap_err();
            assert_eq!(error.kind, ErrorKind::ParseMsgFailed);
        }
        assert_eq!(target.received(), 4);
        assert_eq!(target.seal_now().unwrap()[0].as_slice(), b"..wxyz..");
    }

    #[tokio::test]
    async fn test_web_socket_pool_debug_format() {
        let pool = WebSocketPool::new();
        let debug = format!("{pool:?}");
        assert!(debug.contains("WebSocketPool"));
        // Exercise shutdown through the guard used by the composite pool.
        drop(pool.drop_guard());
        pool.join().await;
    }

    /// A peer that sends EOF is gone: the server must close the underlying
    /// stream instead of keeping it half open until the pool stops.
    #[tokio::test]
    async fn peer_eof_closes_server_connection() {
        let config = SocketPoolConfig {
            listen_mode: ListenMode::WS,
            ..Default::default()
        };
        let ctx = Context::create(&config).unwrap();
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

        let mut client = TcpStream::connect(addr).await.unwrap();
        let request = format!(
            "GET / HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\r\n"
        );
        client.write_all(request.as_bytes()).await.unwrap();
        // Consume the upgrade response: the server has installed its receive
        // loop by the time the handshake completes, so the EOF below is the
        // only end-of-stream it can observe. The timeout keeps a regression
        // that stalls the accept path from hanging the test.
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut response = Vec::new();
            let mut chunk = [0u8; 512];
            while !response.windows(4).any(|window| window == b"\r\n\r\n") {
                let n = client.read(&mut chunk).await.unwrap();
                assert!(n > 0, "connection ended during the WebSocket handshake");
                response.extend_from_slice(&chunk[..n]);
            }
        })
        .await
        .expect("server must answer the WebSocket handshake");
        client.shutdown().await.unwrap();
        let mut buf = [0u8; 1];
        let closed = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf)).await;
        accept.abort();
        let n = closed
            .expect("server must close the WebSocket after peer EOF")
            .expect("client read must succeed");
        assert_eq!(n, 0, "client must observe the server FIN");
    }

    /// The WebSocket mirror of the TCP send-failure regression: when the sink
    /// fails while the peer keeps the stream open, only the connection's
    /// teardown signal can end the pending receive half. Without that arm the
    /// receive task keeps the stream (and its descriptor) alive until the whole
    /// pool stops.
    #[tokio::test]
    async fn send_failure_releases_pending_receive_half() {
        let config = SocketPoolConfig {
            listen_mode: ListenMode::WS,
            ..Default::default()
        };
        let ctx = Context::create(&config).unwrap();
        let pool = WebSocketPool::new();
        let idle_tasks = pool.task_supervisor.running_tasks();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // The test peer owns the connection for the whole test: dropping it would
        // end the receive loop through the EOF path instead.
        let _client = TcpStream::connect(addr).await.unwrap();
        let (mut server_stream, peer) = listener.accept().await.unwrap();

        // Half-close only the write direction before the pool takes the stream:
        // the sink's next send fails, while the receive loop stays blocked
        // because the peer never sends data or a close frame. The stream is
        // wrapped without a handshake, which the pool's framing does not need.
        server_stream.shutdown().await.unwrap();
        let stream = WebSocketStream::from_raw_socket(
            server_stream,
            Role::Server,
            Some(web_socket_config()),
        )
        .await;
        let socket = pool.add_socket(None, peer, stream, &ctx.state).unwrap();

        // One queued request makes the send loop attempt the failing send. The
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

        // The receive loop future owned the stream halves and one task
        // registration; returning to the idle count proves both were released.
        // The supervisor keeps one guard for its internal stop observer, so the
        // idle count also shows the pool itself is still running.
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
        let stream2 = WebSocketStream::from_raw_socket(
            server_stream2,
            Role::Server,
            Some(web_socket_config()),
        )
        .await;
        let second = pool
            .add_socket(None, peer2, stream2, &ctx.state)
            .expect("a connection failure must not stop the pool");
        assert!(!second.is_closed());
        assert_eq!(pool.task_supervisor.running_tasks(), idle_tasks + 2);
    }
}
