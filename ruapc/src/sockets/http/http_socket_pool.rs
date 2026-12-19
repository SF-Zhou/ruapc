use std::{net::SocketAddr, sync::Arc};

use bytes::Bytes;
use http_body_util::{BodyExt, Either, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Body, Incoming},
    rt::Executor,
};
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto::Builder;
use tokio::net::TcpStream;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{
    http_socket::{ChannelBody, StreamSocket},
    service::HttpService,
};
use crate::{
    ConnectionMap, Endpoint, Error, ErrorKind, Message, Result, Socket, SocketPoolConfig, State,
    TaskSupervisor, TaskSupervisorHandle,
    msg::frame::{Frame, FrameDecoder},
    remote_memory::IncomingData,
    sockets::{
        connect::ConnectGroups,
        lifecycle::{DuplexConnection, DuplexSocket},
        tcp,
    },
};

/// One client HTTP/2 connection serves exactly one RPC stream. Hyper spawns
/// its driver and request body pump through the executor, independently of
/// the dispatch future returned by handshake. Stop all three together even
/// if a dial is cancelled or HTTP flow control has stalled the body pump.
#[derive(Clone)]
struct ClientExecutor {
    supervisor: TaskSupervisorHandle,
    closed: CancellationToken,
}

impl<F: Future<Output = ()> + Send + 'static> Executor<F> for ClientExecutor {
    fn execute(&self, future: F) {
        let closed = self.closed.clone();
        let _ = self.supervisor.try_spawn(async move {
            closed.run_until_cancelled(future).await;
        });
    }
}

tokio::task_local! {
    // Hyper runs a server request and its outgoing HTTP/2 body in the
    // same per-stream task. Only /_rpc takes a guard for this task.
    static SERVER_STREAM: CancellationToken;
}

#[derive(Clone)]
struct ServerExecutor(TaskSupervisorHandle);

impl<F: Future<Output = ()> + Send + 'static> Executor<F> for ServerExecutor {
    fn execute(&self, future: F) {
        let _ = self.0.try_spawn(async move {
            let closed = CancellationToken::new();
            SERVER_STREAM
                .scope(closed.clone(), closed.run_until_cancelled(future))
                .await;
        });
    }
}

pub struct HttpSocketPool {
    socket_map: ConnectionMap<StreamSocket>,
    connect_groups: ConnectGroups,
    service: Arc<HttpService>,
    http: Builder<ServerExecutor>,
    task_supervisor: TaskSupervisor,
}

impl HttpSocketPool {
    pub(crate) fn create(config: &SocketPoolConfig) -> Result<Self> {
        let task_supervisor = TaskSupervisor::create();
        let mut http = Builder::new(ServerExecutor(task_supervisor.handle()));
        http.http1().keep_alive(true);
        Ok(Self {
            socket_map: ConnectionMap::default(),
            connect_groups: Default::default(),
            service: Arc::new(HttpService::new(
                config.normalized_http_base_path()?,
                config.listen_mode,
            )),
            http,
            task_supervisor,
        })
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

    pub(crate) fn try_acquire(&self, endpoint: &Endpoint) -> Option<Socket> {
        self.socket_map.try_get_live(endpoint).map(Into::into)
    }

    pub(crate) async fn acquire_existing(&self, endpoint: &Endpoint) -> Option<Socket> {
        self.socket_map.get_live(endpoint).await.map(Into::into)
    }

    pub(crate) fn handle_new_stream(
        &self,
        state: &Arc<State>,
        stream: TcpStream,
        addr: SocketAddr,
    ) -> Result<()> {
        let state = state.clone();
        let http = self.http.clone();
        let service = self.service.clone();
        let supervisor = self.task_supervisor.handle();

        let task_supervisor = self
            .task_supervisor
            .try_start_async_task()
            .ok_or_else(|| Error::new(ErrorKind::ConnectionClosed, "HTTP pool stopped".into()))?;
        tokio::spawn(async move {
            let connection = http.serve_connection_with_upgrades(
                TokioIo::new(stream),
                hyper::service::service_fn(move |req: Request<Incoming>| {
                    service
                        .clone()
                        .handle_request(req, state.clone(), addr, supervisor.clone())
                }),
            );
            tokio::select! {
                () = task_supervisor.stopped() => {},
                r = connection => {
                    if let Err(e) = r {
                        tracing::debug!(%addr, error = %e, "HTTP connection ended");
                    }
                }
            }
        });

        Ok(())
    }

    /// Handle a `POST /_rpc` request for bidirectional streaming.
    ///
    /// The request is the incoming direction. Hyper drives the response
    /// through the outgoing queue.
    pub(super) fn handle_rpc_stream(
        req: Request<Incoming>,
        state: Arc<State>,
        addr: SocketAddr,
        supervisor: &TaskSupervisorHandle,
    ) -> Result<Response<Either<Full<Bytes>, ChannelBody>>> {
        let (stream, queue) = StreamSocket::open_queue();
        let outgoing = ChannelBody::new(queue, &stream);
        Self::start_stream(stream, req.into_body(), None, addr, state, supervisor)?;
        Ok(Response::builder()
            .header("Content-Type", "application/octet-stream")
            .body(Either::Right(outgoing))
            .unwrap())
    }

    fn start_stream<B>(
        stream: StreamSocket,
        incoming: B,
        registration: Option<(ConnectionMap<StreamSocket>, Endpoint)>,
        addr: SocketAddr,
        state: Arc<State>,
        supervisor: &TaskSupervisorHandle,
    ) -> Result<()>
    where
        B: Body<Data = Bytes> + Unpin + Send + 'static,
        B::Error: std::fmt::Display + Send,
    {
        let task = supervisor
            .try_start_async_task()
            .ok_or_else(|| Error::new(ErrorKind::ConnectionClosed, "HTTP pool stopped".into()))?;
        // A flow-controlled send can hold a chunk and stop polling the
        // body altogether. End that pump on receive teardown, without
        // cancelling other streams sharing the server's HTTP/2 connection.
        let (side, driver) = if registration.is_some() {
            ("client", None)
        } else {
            (
                "server",
                SERVER_STREAM
                    .try_with(|stop| stop.clone().drop_guard())
                    .ok(),
            )
        };
        let connection = DuplexConnection::new(stream.clone(), registration, addr, &state);
        tokio::spawn(async move {
            let _driver = driver;
            let socket = Socket::from(stream);
            let receive = async {
                let result = Self::recv_loop(incoming, &socket, &state).await;
                Self::log_stream_result(addr, side, &result);
                result
            };
            connection.run("receive", task.stopped(), receive).await;
        });
        Ok(())
    }

    fn log_stream_result(addr: SocketAddr, side: &'static str, result: &Result<()>) {
        let Err(error) = result else {
            return;
        };
        match error.kind {
            // Local shutdown and a peer closing/resetting its HTTP body are
            // connection lifecycle events. Pending callers receive their own
            // ConnectionClosed errors through the waiter. So is closing the
            // stream of a peer that does not read its acknowledgements: its
            // frames were valid, and TCP and WebSocket log it the same way.
            ErrorKind::ConnectionClosed | ErrorKind::HttpWaitRspFailed | ErrorKind::Overloaded => {}
            _ => tracing::warn!(%addr, side, %error, "invalid HTTP RPC stream"),
        }
    }

    /// Read frames from an HTTP body stream.
    ///
    /// Uses the same wire format as TCP: `[magic][len][body]`.
    async fn recv_loop<B>(mut body: B, socket: &Socket, state: &Arc<State>) -> Result<()>
    where
        B: hyper::body::Body<Data = Bytes> + Unpin,
        B::Error: std::fmt::Display,
    {
        let mut decoder = FrameDecoder::default();
        // The data frame whose raw bytes the stream currently carries.
        let mut receiving: Option<IncomingData> = None;
        while let Some(frame) = body.frame().await {
            let frame =
                frame.map_err(|e| Error::new(ErrorKind::HttpWaitRspFailed, e.to_string()))?;
            // Trailers carry no RPC data. Complete frames retain their original
            // Bytes allocation; only frames spanning DATA chunks are buffered.
            let Ok(mut data) = frame.into_data() else {
                continue;
            };
            loop {
                if let Some(incoming) = &mut receiving {
                    // Raw bytes go from each chunk to their destination; the
                    // frame is never assembled.
                    let chunk = data.split_to(incoming.remaining().min(data.len()));
                    incoming.write(&chunk);
                    if incoming.remaining() > 0 {
                        break;
                    }
                    if let Some(incoming) = receiving.take() {
                        incoming.finish(state, socket)?;
                    }
                }
                match decoder.decode_frame(&mut data)? {
                    Some(Frame::Message(bytes)) => {
                        let msg = Message::parse(bytes)?;
                        state.handle_recv(socket, msg)?;
                    }
                    Some(Frame::Data { head, len }) => {
                        receiving = Some(IncomingData::begin(state, socket, head, len));
                    }
                    None => break,
                }
            }
        }
        // The body ended. A clean end cannot interrupt a frame that was
        // already announced; report it instead of treating the stream as done.
        if let Some(incoming) = receiving.take() {
            return Err(Error::new(
                ErrorKind::HttpWaitRspFailed,
                format!(
                    "HTTP RPC stream ended inside a data frame, {} bytes missing",
                    incoming.remaining()
                ),
            ));
        }
        if decoder.has_partial() {
            return Err(Error::new(
                ErrorKind::HttpWaitRspFailed,
                "HTTP RPC stream ended inside a frame".into(),
            ));
        }
        Ok(())
    }

    /// The client sends through the POST body and receives the response body.
    async fn connect_address(
        &self,
        endpoint: &Endpoint,
        addr: SocketAddr,
        state: &Arc<State>,
    ) -> Result<StreamSocket> {
        use hyper::client::conn::http2;

        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|e| Error::new(ErrorKind::TcpConnectFailed, e.to_string()))?;
        tcp::configure_stream(&tcp);

        let (stream, queue) = StreamSocket::open_queue();
        let closed = stream.channel().child_token();
        // Keep the entire dial cancellable, including a wait for the map
        // lock. The receive task takes over shutdown after publication.
        let dialing = closed.clone().drop_guard();
        let executor = ClientExecutor {
            supervisor: self.task_supervisor.handle(),
            closed,
        };
        let (mut sender, conn) = http2::handshake(executor.clone(), TokioIo::new(tcp))
            .await
            .map_err(|e| Error::new(ErrorKind::HttpWaitRspFailed, e.to_string()))?;
        executor.execute(async move {
            if let Err(err) = conn.await {
                tracing::debug!("HTTP/2 client connection ended: {err}");
            }
        });

        let base_path = self.service.base_path();
        let req = Request::builder()
            .uri(format!("http://{addr}{base_path}/_rpc"))
            .method(hyper::Method::POST)
            .body(ChannelBody::new(queue, &stream))
            .map_err(|e| Error::new(ErrorKind::HttpBuildReqFailed, e.to_string()))?;

        let rsp = sender
            .send_request(req)
            .await
            .map_err(|e| Error::new(ErrorKind::HttpSendReqFailed, e.to_string()))?;
        if rsp.status() != StatusCode::OK || rsp.body().is_end_stream() {
            return Err(Error::new(
                ErrorKind::HttpWaitRspFailed,
                format!("HTTP RPC stream did not open (status {})", rsp.status()),
            ));
        }

        self.socket_map
            .try_publish_with(endpoint.clone(), || {
                if stream.channel().is_closed() {
                    return Err(ErrorKind::ConnectionClosed.into());
                }
                Self::start_stream(
                    stream.clone(),
                    rsp.into_body(),
                    Some((self.socket_map.clone(), endpoint.clone())),
                    addr,
                    state.clone(),
                    &executor.supervisor,
                )?;
                dialing.disarm();
                Ok(stream)
            })
            .await
    }
}

impl std::fmt::Debug for HttpSocketPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpSocketPool").finish()
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, sync::Mutex, time::Duration};

    use futures_util::FutureExt;
    use http_body_util::StreamBody;
    use hyper::body::Frame as BodyFrame;
    use hyper_util::rt::TokioExecutor;
    use tokio::{
        io::AsyncReadExt,
        net::TcpListener,
        sync::{Semaphore, mpsc},
        time::timeout,
    };

    use super::*;
    use crate::sockets::test_util::{data_frame, pending_write_space};
    use crate::{MsgFlags, MsgMeta, sockets::Outbound};

    const IO_TIMEOUT: Duration = Duration::from_secs(5);

    /// A request or response body that delivers `chunks` and then ends.
    fn body(chunks: &[Bytes]) -> impl hyper::body::Body<Data = Bytes, Error = Infallible> + Unpin {
        let frames: Vec<_> = chunks
            .iter()
            .map(|chunk| Ok(BodyFrame::data(chunk.clone())))
            .collect();
        StreamBody::new(futures_util::stream::iter(frames))
    }

    fn stream() -> (Arc<State>, Socket, ChannelBody) {
        let state = crate::Context::create(&SocketPoolConfig::stream_only())
            .unwrap()
            .state;
        let (stream, queue) = StreamSocket::open_queue();
        let outgoing = ChannelBody::new(queue, &stream);
        (state, stream.into(), outgoing)
    }

    fn ready_chunk(body: &mut ChannelBody) -> Bytes {
        body.frame()
            .now_or_never()
            .expect("queued messages must be sent without waiting")
            .expect("body ended before the next chunk")
            .unwrap()
            .into_data()
            .unwrap()
    }

    #[tokio::test]
    async fn incoming_eof_wakes_idle_body_with_a_live_handler_socket() {
        let ctx = crate::Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let supervisor = TaskSupervisor::create();
        let (stream, queue) = StreamSocket::open_queue();
        let mut outgoing = ChannelBody::new(queue, &stream);
        HttpSocketPool::start_stream(
            stream.clone(),
            Full::new(Bytes::new()),
            None,
            "127.0.0.1:10001".parse().unwrap(),
            ctx.state.clone(),
            &supervisor.handle(),
        )
        .unwrap();

        // The current-thread runtime only starts the receive task after
        // this idle body has registered its waker.
        assert!(
            timeout(IO_TIMEOUT, outgoing.frame())
                .await
                .unwrap()
                .is_none()
        );
        assert!(stream.channel().is_closed());
    }

    fn close_request() -> Bytes {
        crate::msg::frame::encode(
            &MsgMeta {
                method: "Test/close".into(),
                flags: MsgFlags::IsReq,
                timeout_ms: 30_000,
                ..Default::default()
            },
            &(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn outgoing_body_dropped_while_polling_input_prevents_dispatch() {
        let (stream, queue) = StreamSocket::open_queue();
        let outgoing = ChannelBody::new(queue, &stream);
        // A single poll can observe both a reset and still-buffered input.
        // The outer select cannot interrupt the reader within this poll.
        let incoming = StreamBody::new(futures_util::stream::iter(std::iter::once_with(
            move || {
                drop(outgoing);
                Ok::<_, Infallible>(BodyFrame::data(close_request()))
            },
        )));
        let mut router = crate::Router::default();
        router.add_method::<(), ()>(
            "Test/close",
            Box::new(|_, _| panic!("dispatched a request after closure")),
        );
        let ctx =
            crate::Context::create_with_router(router, &SocketPoolConfig::stream_only()).unwrap();
        let result = HttpSocketPool::recv_loop(incoming, &stream.into(), &ctx.state).await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::ConnectionClosed);
    }

    #[tokio::test]
    async fn dropping_body_during_dispatch_stops_the_current_data_chunk() {
        let (stream, queue) = StreamSocket::open_queue();
        let outgoing = ChannelBody::new(queue, &stream);
        let body = Mutex::new(Some(outgoing));
        let mut router = crate::Router::default();
        router.add_method::<(), ()>(
            "Test/close",
            Box::new(move |_, _| {
                // Hyper may drop the body before the receive task yields.
                let outgoing = body.lock().unwrap().take().expect("second request ran");
                drop(outgoing);
                Ok(())
            }),
        );
        let ctx =
            crate::Context::create_with_router(router, &SocketPoolConfig::stream_only()).unwrap();
        let frame = close_request();
        let chunk = Bytes::from([frame.as_ref(), frame.as_ref()].concat());
        let result = HttpSocketPool::recv_loop(Full::new(chunk), &stream.into(), &ctx.state).await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::ConnectionClosed);
    }

    #[tokio::test]
    async fn dropping_outgoing_body_stops_a_stalled_receiver_and_fails_waiters() {
        let ctx = crate::Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let supervisor = TaskSupervisor::create();
        let baseline = supervisor.running_tasks();
        let (stream, queue) = StreamSocket::open_queue();
        let outgoing = ChannelBody::new(queue, &stream);
        let (id, reply) = ctx.state.waiter.alloc(Duration::from_secs(30));
        ctx.state.waiter.bind_connection(id, stream.conn_id());
        let incoming = StreamBody::new(futures_util::stream::pending::<
            std::result::Result<BodyFrame<Bytes>, Infallible>,
        >());
        HttpSocketPool::start_stream(
            stream.clone(),
            incoming,
            None,
            "127.0.0.1:10001".parse().unwrap(),
            ctx.state.clone(),
            &supervisor.handle(),
        )
        .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(supervisor.running_tasks(), baseline + 1);
        drop(outgoing);
        let error = timeout(IO_TIMEOUT, reply.recv())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(stream.channel().is_closed());
        assert_eq!(supervisor.running_tasks(), baseline);
    }

    #[tokio::test]
    async fn closing_a_flow_controlled_response_releases_only_its_own_queue() {
        let config = SocketPoolConfig::stream_only();
        let ctx = crate::Context::create(&config).unwrap();
        let pool = HttpSocketPool::create(&config).unwrap();
        let supervisor = pool.task_supervisor.handle();
        let (client, server) = tokio::io::duplex(1 << 16);
        let (sessions, mut opened) = mpsc::unbounded_channel();
        let service = hyper::service::service_fn(move |request: Request<Incoming>| {
            let sessions = sessions.clone();
            let state = ctx.state.clone();
            let supervisor = supervisor.clone();
            async move {
                let (tx, rx) = mpsc::channel(1);
                let stream = StreamSocket::from_sender(tx.clone());
                let body = ChannelBody::new(rx, &stream);
                HttpSocketPool::start_stream(
                    stream.clone(),
                    request.into_body(),
                    None,
                    "127.0.0.1:10001".parse().unwrap(),
                    state,
                    &supervisor,
                )?;
                sessions.send((stream, tx)).unwrap();
                Ok::<_, Error>(Response::new(body))
            }
        });
        let server = pool.http.serve_connection(TokioIo::new(server), service);
        let exercise = async {
            let (mut client, driver) =
                hyper::client::conn::http2::Builder::new(TokioExecutor::new())
                    .initial_stream_window_size(0)
                    .handshake(TokioIo::new(client))
                    .await
                    .unwrap();
            let driver = tokio::spawn(driver);
            let open = || {
                let (stream, rx) = StreamSocket::open_queue();
                let request = Request::post("http://localhost/_rpc")
                    .body(ChannelBody::new(rx, &stream))
                    .unwrap();
                (stream, request)
            };
            let (_first_body, request) = open();
            let _first_response = client.send_request(request).await.unwrap();
            let (first, first_tx) = opened.recv().await.unwrap();
            let (_other_body, request) = open();
            let _other_response = client.send_request(request).await.unwrap();
            let (_other, other_tx) = opened.recv().await.unwrap();

            // The first send fills the one-entry queue. The next one can
            // complete only once Hyper owns a chunk with no window to send it.
            for _ in 0..2 {
                first_tx
                    .send(Bytes::from_static(b"blocked").into())
                    .await
                    .unwrap();
            }
            first.channel().request_close();
            first_tx.closed().await;
            assert!(!other_tx.is_closed());
            let (_third_body, request) = open();
            assert_eq!(
                client.send_request(request).await.unwrap().status(),
                StatusCode::OK
            );
            driver.abort();
        };
        timeout(IO_TIMEOUT, async {
            tokio::select! {
                result = server => panic!("HTTP/2 connection stopped early: {result:?}"),
                () = exercise => {}
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cancelling_a_stalled_http_dial_releases_the_driver_and_tcp_stream() {
        let config = SocketPoolConfig::stream_only();
        let ctx = crate::Context::create(&config).unwrap();
        let pool = HttpSocketPool::create(&config).unwrap();
        let baseline = pool.task_supervisor.running_tasks();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}").parse().unwrap();
        timeout(IO_TIMEOUT, async {
            let mut dial = Box::pin(pool.connect_address(&endpoint, addr, &ctx.state));
            let mut peer = tokio::select! {
                result = &mut dial => panic!("unexpected handshake result: {result:?}"),
                stream = async {
                    let (mut peer, _) = listener.accept().await.unwrap();
                    let mut preface = [0; 24];
                    peer.read_exact(&mut preface).await.unwrap();
                    peer
                } => stream,
            };
            assert!(pool.task_supervisor.running_tasks() > baseline);
            drop(dial);
            peer.read_to_end(&mut Vec::new()).await.unwrap();
            while pool.task_supervisor.running_tasks() != baseline {
                tokio::task::yield_now().await;
            }
            assert!(pool.try_acquire(&endpoint).is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_empty_success_response_cannot_publish_a_stream() {
        let config = SocketPoolConfig::stream_only();
        let ctx = crate::Context::create(&config).unwrap();
        let pool = HttpSocketPool::create(&config).unwrap();
        let baseline = pool.task_supervisor.running_tasks();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}").parse().unwrap();
        let server = async {
            let (peer, _) = listener.accept().await.unwrap();
            let service = hyper::service::service_fn(|_: Request<Incoming>| async {
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
            });
            // Receiving the failed dial's disconnect also proves the driver
            // stopped while the pool itself stayed live.
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(peer), service)
                .await;
        };
        let client = async {
            let err = pool
                .connect_address(&endpoint, addr, &ctx.state)
                .await
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::HttpWaitRspFailed);
            assert!(pool.try_acquire(&endpoint).is_none());
            while pool.task_supervisor.running_tasks() != baseline {
                tokio::task::yield_now().await;
            }
        };
        timeout(IO_TIMEOUT, async { tokio::join!(server, client) })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ready_replies_share_one_body_chunk_and_reach_distinct_waiters() {
        let (state, socket, mut outgoing) = stream();
        let mut replies = Vec::new();
        let conn_id = socket.conn_id().unwrap();
        for value in ["one", "two", "three"] {
            let (msgid, reply) = state.waiter.alloc(Duration::from_secs(10));
            state.waiter.bind_connection(msgid, conn_id);
            let mut meta = MsgMeta {
                msgid,
                flags: MsgFlags::IsRsp,
                ..Default::default()
            };
            socket.send(&mut meta, &value, &state).await.unwrap();
            replies.push((value, reply));
        }

        // The sender stays open. The first poll must yield the whole burst.
        let chunk = ready_chunk(&mut outgoing);
        HttpSocketPool::recv_loop(Full::new(chunk), &socket, &state)
            .await
            .unwrap();
        for (value, reply) in replies {
            let msg = reply.recv().now_or_never().unwrap().unwrap();
            assert_eq!(msg.payload.deserialize::<String>(&msg.meta).unwrap(), value);
        }
        assert!(outgoing.frame().now_or_never().is_none());
    }

    #[tokio::test]
    async fn data_segments_stay_shared_and_ordered_between_messages() {
        let (tx, rx) = mpsc::channel(3);
        let mut outgoing = ChannelBody::new(rx, &StreamSocket::from_sender(tx.clone()));
        let before = crate::msg::frame::encode(&MsgMeta::default(), &"before").unwrap();
        let after = crate::msg::frame::encode(&MsgMeta::default(), &"after").unwrap();
        let data = data_frame(1, None, &[(0, 4)], b"abcd");
        let head = data.slice(..data.len() - 4);
        let payload = data.slice(head.len()..);
        let budget = Arc::new(Semaphore::new(data.len()));
        let permit = budget
            .clone()
            .try_acquire_many_owned(data.len() as u32)
            .unwrap();
        let frame = Outbound::with_data(head.clone(), vec![payload.clone()]).admitted(permit);
        tx.try_send(before.clone().into()).unwrap();
        tx.try_send(frame).unwrap();
        tx.try_send(after.clone().into()).unwrap();
        drop(tx);

        for (expected, available) in [
            (&before, 0),
            (&head, 0),
            (&payload, 0),
            (&after, data.len()),
        ] {
            let chunk = ready_chunk(&mut outgoing);
            assert_eq!(&chunk, expected);
            assert_eq!(chunk.as_ptr(), expected.as_ptr());
            assert_eq!(budget.available_permits(), available);
        }
        assert!(outgoing.frame().await.is_none());
    }

    /// A data frame's bytes reach their destination from whatever body
    /// chunks carry them, without the frame being assembled.
    #[tokio::test]
    async fn data_frames_cross_body_chunks() {
        let (state, socket, _queue) = stream();
        let (target, id, _pending) = pending_write_space(&state, &socket, b"........");
        let frame = data_frame(id, None, &[(6, 1), (1, 3)], b"wxyz");
        for split in 0..=frame.len() {
            let chunks = [frame.slice(..split), frame.slice(split..), frame.clone()];
            HttpSocketPool::recv_loop(body(&chunks), &socket, &state)
                .await
                .unwrap();
        }
        assert_eq!(target.received(), 8 * (frame.len() as u64 + 1));
        assert_eq!(target.seal_now().unwrap()[0].as_slice(), b".xyz..w.");
    }

    /// A body that ends inside a frame did not end cleanly, wherever the
    /// frame was cut: in its header, its head or its raw bytes.
    #[tokio::test]
    async fn a_body_cannot_end_inside_a_frame() {
        let (state, socket, _queue) = stream();
        let (target, id, _pending) = pending_write_space(&state, &socket, b"........");
        let frame = data_frame(id, None, &[(2, 4)], b"wxyz");
        let head = frame.len() - 4;
        // A clean end follows complete frames, or nothing at all.
        for chunks in [&[][..], std::slice::from_ref(&frame)] {
            HttpSocketPool::recv_loop(body(chunks), &socket, &state)
                .await
                .unwrap();
        }
        for cut in 1..frame.len() {
            let chunks = [frame.clone(), frame.slice(..cut)];
            let error = HttpSocketPool::recv_loop(body(&chunks), &socket, &state)
                .await
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::HttpWaitRspFailed, "cut {cut}");
            if cut < head {
                assert!(error.msg.contains("inside a frame"), "cut {cut}: {error}");
            } else {
                let missing = format!("{} bytes missing", frame.len() - cut);
                assert!(error.msg.contains(&missing), "cut {cut}: {error}");
            }
        }
        // The same holds for a message frame.
        let message = crate::msg::frame::encode(&crate::MsgMeta::default(), &"x").unwrap();
        let error = HttpSocketPool::recv_loop(body(&[message.slice(..9)]), &socket, &state)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::HttpWaitRspFailed);
        drop(target);
    }
}
