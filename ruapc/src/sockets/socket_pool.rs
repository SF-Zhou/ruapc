use std::{net::SocketAddr, sync::Arc};

use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio_tungstenite::WebSocketStream;
use tokio_util::sync::DropGuard;

#[cfg(feature = "rdma")]
use crate::rdma::{
    ConnectionLease, PrepareConnectionRequest, PrepareConnectionResponse, RdmaDevice,
    RdmaPeerAdvertisement, RdmaSocket, RdmaSocketPool,
};
#[cfg(feature = "rdma")]
use crate::{BufferPool, TaskSupervisorHandle};
use crate::{
    Endpoint as RpcEndpoint, Error, ErrorKind, ListenMode, Result, Socket, SocketPoolConfig, State,
    TaskSupervisor, Transport, http::HttpSocketPool, msg::frame::MAGIC_NUM, tcp::TcpSocketPool,
    ws::WebSocketPool,
};

/// Hold the selected session from lookup through request admission. The
/// response waiter takes over once the request has a message ID.
pub(crate) struct Acquired {
    pub(crate) socket: Socket,
    #[cfg(feature = "rdma")]
    pub(crate) activity: crate::rdma::SessionUse,
}

impl From<Socket> for Acquired {
    fn from(socket: Socket) -> Self {
        Self {
            socket,
            #[cfg(feature = "rdma")]
            activity: Default::default(),
        }
    }
}

/// Constraints and budget applied when acquiring a connection.
#[derive(Clone, Copy, Default)]
pub(crate) struct AcquireOptions<'a> {
    /// None uses the local default (e.g. an explicit pool warmup).
    #[cfg(feature = "rdma")]
    pub(crate) rdma_qos: Option<crate::RdmaQos>,
    /// Remote RDMA NICs to avoid when picking or establishing a
    /// connection (soft constraint; only the RDMA pool reads it).
    #[cfg_attr(not(feature = "rdma"), expect(dead_code))]
    pub(crate) avoided_remote_nics: Option<&'a std::collections::HashSet<String>>,
    /// Estimated outbound bytes the peer may READ from this request.
    #[cfg(feature = "rdma")]
    pub(crate) read_charge: u64,
    /// Deadline for establishing a new connection. All transports honor
    /// it; the RDMA pool additionally threads it through its multi-step
    /// bootstrap handshake.
    pub(crate) deadline: Option<std::time::Instant>,
}

#[cfg(feature = "rdma")]
impl AcquireOptions<'_> {
    /// The avoided-NIC set, normalized to a (possibly empty) set.
    fn avoided_nics(&self) -> &std::collections::HashSet<String> {
        static EMPTY: std::sync::LazyLock<std::collections::HashSet<String>> =
            std::sync::LazyLock::new(std::collections::HashSet::new);
        self.avoided_remote_nics.unwrap_or(&EMPTY)
    }
}

/// Composite transport pool. Outbound requests select a child by
/// [`Endpoint::transport`](crate::Endpoint::transport); `listen_mode` only
/// controls how accepted streams are decoded.
pub struct SocketPool {
    #[cfg(feature = "rdma")]
    pub(crate) default_rdma_qos: crate::RdmaQos,
    tcp: TcpSocketPool,
    ws: WebSocketPool,
    http: HttpSocketPool,
    #[cfg(feature = "rdma")]
    rdma: Option<RdmaSocketPool>,
    pub listen_mode: ListenMode,
    task_supervisor: TaskSupervisor,
}

/// Raw network stream types.
pub enum RawStream {
    /// Raw TCP stream.
    TCP(TcpStream),
    /// WebSocket stream over upgraded HTTP connection.
    WS(Box<WebSocketStream<TokioIo<Upgraded>>>),
}

impl SocketPool {
    /// Creates all lightweight stream pools and, when explicitly enabled,
    /// the RDMA pool.
    pub fn create(
        config: &SocketPoolConfig,
        #[cfg(feature = "rdma")] devices: &Arc<[RdmaDevice]>,
        #[cfg(feature = "rdma")] buffer_pool: &Arc<BufferPool>,
    ) -> Result<Self> {
        config.validate()?;
        let task_supervisor = TaskSupervisor::create();
        let tcp = TcpSocketPool::new();
        let ws = WebSocketPool::new();
        let http = HttpSocketPool::create(config)?;
        #[cfg(feature = "rdma")]
        let rdma = config
            .rdma
            .as_ref()
            .map(|rdma| RdmaSocketPool::new(devices.clone(), buffer_pool.clone(), rdma.clone()))
            .transpose()?;

        let task = task_supervisor.start_async_task();
        let tcp_guard = tcp.drop_guard();
        let ws_guard = ws.drop_guard();
        let http_guard = http.drop_guard();
        #[cfg(feature = "rdma")]
        let rdma_guard = rdma.as_ref().map(RdmaSocketPool::drop_guard);
        tokio::spawn(async move {
            task.stopped().await;
            drop(http_guard);
            drop(ws_guard);
            drop(tcp_guard);
            #[cfg(feature = "rdma")]
            drop(rdma_guard);
        });

        Ok(Self {
            #[cfg(feature = "rdma")]
            default_rdma_qos: config.rdma.as_ref().map_or_else(Default::default, |pool| {
                crate::RdmaQos {
                    service_level: pool.connection.service_level,
                    traffic_class: pool.connection.traffic_class,
                }
            }),
            tcp,
            ws,
            http,
            #[cfg(feature = "rdma")]
            rdma,
            listen_mode: config.listen_mode,
            task_supervisor,
        })
    }

    /// Acquires a socket using the transport carried by `endpoint`.
    pub async fn acquire(&self, endpoint: &RpcEndpoint, state: &Arc<State>) -> Result<Socket> {
        self.acquire_with_options(endpoint, AcquireOptions::default(), state)
            .await
            .map(|a| a.socket)
    }

    /// Acquires within the caller's budget, including address fallback and
    /// transport handshakes. RDMA consumes the whole group as its peer key.
    pub(crate) async fn acquire_with_options(
        &self,
        endpoint: &RpcEndpoint,
        options: AcquireOptions<'_>,
        state: &Arc<State>,
    ) -> Result<Acquired> {
        match endpoint.transport() {
            Transport::TCP => self
                .tcp
                .acquire_with_deadline(endpoint, options.deadline, state)
                .await
                .map(Into::into),
            Transport::WS => self
                .ws
                .acquire_with_deadline(endpoint, options.deadline, state)
                .await
                .map(Into::into),
            Transport::HTTP => self
                .http
                .acquire_with_deadline(endpoint, options.deadline, state)
                .await
                .map(Into::into),
            #[cfg(feature = "rdma")]
            Transport::RDMA => match &self.rdma {
                Some(pool) => {
                    pool.acquire_for_read(
                        endpoint,
                        options.rdma_qos.unwrap_or(self.default_rdma_qos),
                        options.avoided_nics(),
                        options.deadline,
                        state,
                        options.read_charge,
                    )
                    .await
                }
                None => Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "RDMA endpoint requires SocketPoolConfig.rdma = Some(...)".into(),
                )),
            },
            #[cfg(not(feature = "rdma"))]
            Transport::RDMA => Err(Self::rdma_feature_required()),
        }
    }

    /// Returns `None` if a live connection is not immediately available.
    #[cfg_attr(not(feature = "rdma"), expect(unused_variables))]
    pub(crate) fn try_acquire(
        &self,
        endpoint: &RpcEndpoint,
        options: AcquireOptions<'_>,
    ) -> Option<Result<Acquired>> {
        match endpoint.transport() {
            Transport::TCP => self
                .tcp
                .try_acquire(endpoint)
                .map(|socket| Ok(socket.into())),
            Transport::WS => self
                .ws
                .try_acquire(endpoint)
                .map(|socket| Ok(socket.into())),
            Transport::HTTP => self
                .http
                .try_acquire(endpoint)
                .map(|socket| Ok(socket.into())),
            #[cfg(feature = "rdma")]
            Transport::RDMA => match &self.rdma {
                Some(pool) => pool
                    .try_acquire_for_read(
                        endpoint,
                        options.rdma_qos.unwrap_or(self.default_rdma_qos),
                        options.avoided_nics(),
                        options.read_charge,
                    )
                    .map(Ok),
                None => Some(Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "RDMA endpoint requires SocketPoolConfig.rdma = Some(...)".into(),
                ))),
            },
            #[cfg(not(feature = "rdma"))]
            Transport::RDMA => Some(Err(Self::rdma_feature_required())),
        }
    }

    /// Like [`SocketPool::try_acquire`], but wait for an in-progress cache
    /// update. A dial never holds the cache lock.
    pub(crate) fn acquire_existing(
        &self,
        endpoint: &RpcEndpoint,
        options: AcquireOptions<'_>,
    ) -> Option<Result<Acquired>> {
        let socket = match endpoint.transport() {
            Transport::TCP => self.tcp.acquire_existing(endpoint),
            Transport::WS => self.ws.acquire_existing(endpoint),
            Transport::HTTP => self.http.acquire_existing(endpoint),
            Transport::RDMA => return self.try_acquire(endpoint, options),
        }?;
        Some(Ok(socket.into()))
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn task_supervisor_handle(&self) -> TaskSupervisorHandle {
        self.task_supervisor.handle()
    }

    #[cfg(not(feature = "rdma"))]
    fn rdma_feature_required() -> Error {
        Error::new(
            ErrorKind::InvalidArgument,
            "RDMA endpoint requires the `rdma` Cargo feature".into(),
        )
    }

    /// Handles a new incoming connection stream.
    pub async fn handle_new_stream(
        &self,
        state: &Arc<State>,
        stream: RawStream,
        addr: SocketAddr,
    ) -> Result<()> {
        let RawStream::TCP(stream) = stream else {
            if !self.listen_mode.contains(ListenMode::WS) {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "WebSocket listener is disabled".into(),
                ));
            }
            return self.ws.handle_new_stream(state, stream, addr).await;
        };
        if self.listen_mode == ListenMode::TCP
            || (self.listen_mode.contains(ListenMode::TCP)
                && Self::peek_is_tcp_magic(&stream).await?)
        {
            self.tcp.add_socket(None, addr, stream, state).map(|_| ())
        } else if !self.listen_mode.contains(ListenMode::HTTP) {
            // Without HTTP routes, preserve the dedicated WebSocket handshake.
            self.ws
                .handle_new_stream(state, RawStream::TCP(stream), addr)
                .await
        } else {
            // The HTTP service independently gates WebSocket upgrades.
            self.http.handle_new_stream(state, stream, addr)
        }
    }

    /// Decides whether an accepted stream speaks the RuaPC TCP protocol by
    /// peeking at its first bytes.
    ///
    /// `peek` returns whatever is buffered, which can be a strict prefix of
    /// the magic (e.g. the lone `R` of a fragmented HTTP `REPORT` request).
    /// Committing on a prefix would misroute, so wait until the full magic
    /// arrived or a byte diverged. Peeking cannot block on "more than N
    /// bytes", hence the short sleep between polls; the deadline bounds a
    /// peer that stalls mid-prefix (then only a genuine — if broken — RuaPC
    /// client is plausible, so fall back to TCP).
    async fn peek_is_tcp_magic(stream: &tokio::net::TcpStream) -> Result<bool> {
        let magic = MAGIC_NUM.to_be_bytes();
        let mut buf = [0u8; std::mem::size_of::<u32>()];
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        loop {
            let n = stream
                .peek(&mut buf)
                .await
                .map_err(|e| Error::new(ErrorKind::TcpRecvMsgFailed, e.to_string()))?;
            if n == 0 {
                // EOF before any data: hand to HTTP for a graceful close.
                return Ok(false);
            }
            if buf[..n] != magic[..n] {
                return Ok(false);
            }
            if n >= magic.len() || tokio::time::Instant::now() >= deadline {
                return Ok(true);
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    /// Returns the underlying RDMA socket pool, if this pool has one.
    #[cfg(feature = "rdma")]
    pub(crate) fn rdma_pool(&self) -> Option<&RdmaSocketPool> {
        self.rdma.as_ref()
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn rdma_peer_advertisement(&self) -> Result<RdmaPeerAdvertisement> {
        match &self.rdma {
            Some(pool) => pool.rdma_peer_advertisement(),
            None => Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA is not enabled".into(),
            )),
        }
    }

    #[cfg(feature = "rdma")]
    pub(crate) async fn rdma_prepare_connection(
        &self,
        request: &PrepareConnectionRequest,
        state: &Arc<State>,
        deadline: Option<std::time::Instant>,
    ) -> Result<PrepareConnectionResponse> {
        match &self.rdma {
            Some(pool) => pool.rdma_prepare_connection(request, state, deadline).await,
            None => Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA is not enabled".into(),
            )),
        }
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn rdma_cancel_connection(&self, lease: &ConnectionLease) -> Result<()> {
        match &self.rdma {
            Some(pool) => {
                pool.rdma_cancel_connection(lease);
                Ok(())
            }
            None => Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA is not enabled".into(),
            )),
        }
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn rdma_receive_observed(
        &self,
        connection_id: u64,
        socket: &std::sync::Arc<RdmaSocket>,
    ) -> bool {
        self.rdma
            .as_ref()
            .is_some_and(|pool| pool.rdma_receive_observed(connection_id, socket))
    }

    /// Stops the socket pool and initiates connection cleanup.
    pub fn stop(&self) {
        self.task_supervisor.stop();
    }

    /// Creates a drop guard for this socket pool.
    pub fn drop_guard(&self) -> DropGuard {
        self.task_supervisor.drop_guard()
    }

    /// Waits for all connections in the pool to close.
    pub async fn join(&self) {
        self.task_supervisor.all_stopped().await;
        self.tcp.join().await;
        self.ws.join().await;
        self.http.join().await;
        #[cfg(feature = "rdma")]
        if let Some(pool) = &self.rdma {
            pool.join().await;
        }
    }
}

impl std::fmt::Debug for SocketPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SocketPool")
            .field("listen_mode", &self.listen_mode)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Context;
    #[cfg(feature = "rdma")]
    use crate::rdma::test_utils::make_rdma_devices;

    #[tokio::test]
    async fn stream_only_pool_rejects_rdma_endpoints() {
        let ctx = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let endpoint = "http+rdma://127.0.0.1:0,[::1]:0".parse().unwrap();
        let error = ctx
            .state
            .socket_pool
            .acquire(&endpoint, &ctx.state)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(error.msg.contains("RDMA endpoint requires"), "{error}");
    }

    #[tokio::test]
    async fn composite_pool_lifecycle() {
        let config = SocketPoolConfig::default();
        let pool = SocketPool::create(
            &config,
            #[cfg(feature = "rdma")]
            &Arc::from([]),
            #[cfg(feature = "rdma")]
            &BufferPool::new(Vec::new()),
        )
        .unwrap();
        pool.stop();
        drop(pool.drop_guard());
        pool.join().await;
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn rdma_is_enabled_by_default_and_can_be_disabled() {
        let devices = make_rdma_devices();
        let config = SocketPoolConfig::default();
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let pool = SocketPool::create(&config, &devices, &buffer_pool).unwrap();
        let info = pool.rdma_peer_advertisement().unwrap();
        assert!(!info.devices.is_empty());
        let disabled = SocketPoolConfig::stream_only();
        let disabled_devices = Arc::from([]);
        let disabled_buffers = ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build();
        let disabled_pool =
            SocketPool::create(&disabled, &disabled_devices, &disabled_buffers).unwrap();
        assert!(disabled_pool.rdma_peer_advertisement().is_err());
    }
}
