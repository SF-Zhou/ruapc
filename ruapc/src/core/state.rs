use std::{
    net::SocketAddr,
    sync::{Arc, atomic::AtomicUsize},
    time::Instant,
};

use bytes::{Buf, Bytes};
use tokio_util::sync::DropGuard;

use super::router::Method;
use crate::{
    BufferPool, Context, Error, ErrorKind, Message, RawStream, Result, Router, Socket, SocketPool,
    SocketPoolConfig, Waiter,
};

#[cfg(feature = "metrics")]
use crate::metrics::Metrics;
#[cfg(feature = "rdma")]
use crate::rdma::{RdmaDevice, RdmaPathPolicyConfig, RdmaPathReport};

/// Router, connection pools, request correlation and registered-memory resources.
///
/// Created by [`Server::create`](crate::Server::create) or [`Context::create`]
/// and shared by their contexts and active connections. Use [`Context::state`]
/// or [`Server::state`](crate::Server::state) to access it.
/// Incoming messages are dispatched internally by the transports.
///
/// ```compile_fail
/// use ruapc::{Message, Socket, State};
/// use std::sync::Arc;
/// fn inject(state: &Arc<State>, socket: &Socket, message: Message) {
///     state.handle_recv(socket, message).unwrap();
/// }
/// ```
pub struct State {
    /// Router containing registered service methods.
    pub router: Router,
    /// Waiter for correlating requests with responses.
    pub(crate) waiter: Arc<Waiter>,
    /// Socket pool for managing connections.
    pub(crate) socket_pool: SocketPool,
    /// Shared buffer pool for transports and application memory attachments.
    pub buffer_pool: Arc<BufferPool>,
    #[cfg(target_os = "linux")]
    pub(crate) manager: Option<crate::managed::Manager>,
    /// Configured RDMA devices, in buffer-pool registration order.
    #[cfg(feature = "rdma")]
    pub rdma_devices: Arc<[RdmaDevice]>,
    /// Metric emission helpers (see [`crate::metrics`]); the actual
    /// storage/export belongs to the user-installed [`metrics::Recorder`].
    #[cfg(feature = "metrics")]
    pub(crate) metrics: Metrics,
    /// Admission slots held across all methods. Unused when the cap is zero.
    pub(crate) server_inflight: AtomicUsize,
    /// Concurrent handler limit shared by generated and built-in services (0 = unlimited).
    /// Excess requests receive [`ErrorKind::Overloaded`](crate::ErrorKind).
    pub(crate) max_inflight_requests: usize,
}

impl State {
    /// Validates configuration, discovers devices, builds method schemas, and
    /// creates buffer/connection pools and response-waiter expiry tracking.
    /// Requires a Tokio runtime. The supplied router already contains the
    /// built-in methods handled by this state.
    ///
    /// Returns shared state and a guard that requests connection-pool shutdown
    /// on drop. Configuration, OpenAPI conversion and pool initialization errors
    /// are propagated.
    pub(crate) fn create(
        mut router: Router,
        config: &SocketPoolConfig,
    ) -> Result<(Arc<Self>, DropGuard)> {
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        let local;
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        let config = if config.rdma_manager_sock.is_some() {
            local = SocketPoolConfig {
                rdma: None,
                ..config.clone()
            };
            &local
        } else {
            config
        };
        config.validate()?;
        #[cfg(feature = "rdma")]
        let rdma_devices = Self::discover_rdma_devices(config);
        #[cfg(feature = "rdma")]
        let registrars = rdma_devices
            .iter()
            .map(|device| device.registrar())
            .collect();
        #[cfg(not(feature = "rdma"))]
        let registrars = Vec::new();
        #[cfg(target_os = "linux")]
        let connection = config
            .rdma_manager_sock
            .as_deref()
            .map(|path| crate::managed::Manager::connect(path, config))
            .transpose()?;
        let local_pool = || {
            ruapc_bufpool::BufferPoolBuilder::new(registrars)
                .max_memory(config.buffer_pool_memory)
                .transparent_huge_pages(config.buffer_pool_thp)
                .build()
        };

        #[cfg(target_os = "linux")]
        let (manager, buffer_pool) = match connection {
            Some((manager, pool)) => (Some(manager), pool),
            None => (None, local_pool()),
        };
        #[cfg(not(target_os = "linux"))]
        let buffer_pool = local_pool();
        router.build_open_api()?;
        let http_base_path = config.normalized_http_base_path()?;
        if !http_base_path.is_empty() {
            router.openapi.servers.push(openapiv3::Server {
                url: http_base_path,
                ..Default::default()
            });
        }
        let socket_pool = SocketPool::create(
            config,
            #[cfg(feature = "rdma")]
            &rdma_devices,
            #[cfg(feature = "rdma")]
            &buffer_pool,
        )?;

        let waiter: Arc<Waiter> = Arc::default();
        // Network and unary HTTP waiters share an expiry sweep.
        waiter.spawn_sweeper();

        let state = Self {
            router,
            #[cfg(target_os = "linux")]
            manager,
            waiter,
            socket_pool,
            buffer_pool,
            #[cfg(feature = "rdma")]
            rdma_devices,
            #[cfg(feature = "metrics")]
            metrics: Metrics::default(),
            server_inflight: AtomicUsize::new(0),
            max_inflight_requests: config.max_inflight_requests,
        };
        let state = Arc::new(state);
        #[cfg(target_os = "linux")]
        if let Some(manager) = &state.manager {
            manager.start(Arc::downgrade(&state))?;
        }
        let drop_guard = state.drop_guard();
        Ok((state, drop_guard))
    }

    /// Discovers and creates devices based on the socket pool configuration.
    ///
    /// When the `rdma` feature is enabled and `SocketPoolConfig::rdma` is
    /// `Some`, discovers available RDMA devices
    /// before constructing the shared buffer pool. Devices with a DOWN port
    /// are retained when `rdma.path.allow_down_ports` is enabled so the
    /// periodic refresher can observe a later transition to ACTIVE.
    #[cfg(feature = "rdma")]
    fn discover_rdma_devices(config: &SocketPoolConfig) -> Arc<[RdmaDevice]> {
        let mut devices = Vec::new();
        if let Some(rdma) = &config.rdma
            && let Ok(mut active_devices) = ruapc_rdma::ActiveDevice::available()
        {
            sort_rdma_devices(&mut active_devices);
            let prefer_rxe = std::env::var("RUAPC_PREFER_RXE").is_ok();
            for dev in active_devices {
                if !rdma_device_allowed(dev.info(), prefer_rxe, &rdma.path) {
                    continue;
                }
                devices.push(RdmaDevice::new(devices.len(), dev));
            }
        }
        devices.into()
    }

    pub(crate) fn handle_frame(self: &Arc<Self>, socket: &Socket, body: Bytes) -> Result<()> {
        self.handle_frame_in_batch(
            socket,
            body,
            None,
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            None,
        )
    }

    pub(crate) fn handle_frame_in_batch(
        self: &Arc<Self>,
        socket: &Socket,
        mut body: Bytes,
        received_at: Option<Instant>,
        #[cfg(all(feature = "rdma", target_os = "linux"))] batch: Option<
            &mut crate::managed::ReplyBatch,
        >,
    ) -> Result<()> {
        // One lookup supplies both the owned name and the synchronous dispatch
        // target. Neither the context nor the method table retains the frame.
        #[cfg(feature = "rdma")]
        let frame_len = ruapc_wire::frame::HEADER_LEN + body.len();
        let mut method = None;
        let (meta, offset) = ruapc_wire::parse_body_with(&body, |name| {
            if let Some((key, handler)) = self.router.resolve(name) {
                method = Some(handler);
                key
            } else {
                name.into()
            }
        })?;
        body.advance(offset);
        let msg = Message::new(meta, body.into());
        // Intercept the two physical-path RPCs only on an inline network frame.
        // Their IDs belong to the QP's delivery table, never the business waiter.
        #[cfg(feature = "rdma")]
        if let Socket::RDMA(path) = socket
            && ruapc_wire::frame::is_delivery_method(&msg.meta.method)
        {
            if frame_len > path.max_msg_size {
                return Err(ErrorKind::RdmaRecvFailed.into());
            }
            let began = received_at.unwrap_or_else(Instant::now);
            return path.handle_delivery_rpc(msg.into_delivery_rpc()?, self, began);
        }
        let request_deadline = msg.meta.is_req().then(|| {
            Context::received_deadline(&msg.meta, received_at.unwrap_or_else(Instant::now))
        });
        self.handle_resolved(
            socket,
            msg,
            method,
            request_deadline,
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            batch,
        )
    }

    #[cfg(test)]
    pub(crate) fn handle_recv(self: &Arc<Self>, socket: &Socket, msg: Message) -> Result<()> {
        let deadline = Context::received_deadline(&msg.meta, Instant::now());
        self.handle_confirmed(socket, msg, deadline)
    }

    /// The validated READ has already consumed part of the original call budget.
    #[cfg(any(feature = "rdma", test))]
    pub(crate) fn handle_confirmed(
        self: &Arc<Self>,
        socket: &Socket,
        mut msg: Message,
        deadline: Instant,
    ) -> Result<()> {
        let method = self.router.resolve_owned(&mut msg.meta.method);
        let request_deadline = msg.meta.is_req().then_some(deadline);
        self.handle_resolved(
            socket,
            msg,
            method,
            request_deadline,
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            None,
        )
    }

    /// Dispatches requests with an incoming deadline, or delivers responses to
    /// their waiter. Messages with neither flag are logged and ignored.
    fn handle_resolved(
        self: &Arc<Self>,
        socket: &Socket,
        msg: Message,
        method: Option<&Method>,
        request_deadline: Option<Instant>,
        #[cfg(all(feature = "rdma", target_os = "linux"))] batch: Option<
            &mut crate::managed::ReplyBatch,
        >,
    ) -> Result<()> {
        #[cfg(feature = "rdma")]
        if let Socket::RDMA(path) = socket {
            path.validate_received_binding(&msg.meta)?;
        }
        if let Some(deadline) = request_deadline {
            self.handle_request(socket, msg, method, deadline)?;
        } else if msg.meta.is_rsp() {
            self.waiter.post_response(
                msg.meta.msgid,
                socket.received_rpc_id(&msg.meta),
                msg,
                #[cfg(all(feature = "rdma", target_os = "linux"))]
                batch,
            );
        } else {
            tracing::warn!("invalid msg type {:?}", msg.meta);
        }
        Ok(())
    }

    /// The frame decoder or unary HTTP path has already looked up the
    /// handler. A miss may still identify a managed reverse call.
    pub(crate) fn handle_request(
        self: &Arc<Self>,
        socket: &Socket,
        msg: Message,
        method: Option<&Method>,
        deadline: Instant,
    ) -> Result<()> {
        debug_assert!(msg.meta.is_req());
        // The stream can close while a ready chunk is being decoded.
        let channel = socket.stream_channel();
        if channel.is_some_and(|ch| ch.close_requested()) {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        #[cfg(all(feature = "rdma", target_os = "linux"))]
        if method.is_none()
            && let Some(parent) = msg.meta.parent_msgid()
            && let Some(conn_id) = socket.received_rpc_id(&msg.meta)
            && let Some((route, parent_deadline)) = self.waiter.managed_route(parent, conn_id)
        {
            // Cap both the callback and its session use before starting
            // the timer. The relative wire budget starts at arrival.
            let deadline = deadline.min(parent_deadline);
            if let Some(ctx) = Context::server_ctx_until(self, socket, msg.meta, deadline) {
                route.callback(ctx, msg.payload);
            }
            return Ok(());
        }
        let Some(ctx) = Context::server_ctx_until(self, socket, msg.meta, deadline) else {
            // Retirement won the race. There is no route for a callback reply.
            return Ok(());
        };
        Router::dispatch_resolved(method, ctx, msg.payload);
        // A rejection can exhaust the deferral limit and request closure.
        // Stop this batch now, before dispatching more buffered requests.
        // The outer I/O task sees the close signal only on its next poll.
        if channel.is_some_and(|ch| ch.close_requested()) {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        Ok(())
    }

    /// Fails waiters bound to a dead connection. Running handlers continue.
    pub(crate) fn connection_closed(&self, conn_id: u64, err: &Error) {
        self.waiter.fail_connection(conn_id, err);
    }

    /// Hands an accepted stream to the configured transport pool and logs
    /// setup errors. Connection tasks are owned by that pool.
    pub async fn handle_new_stream(self: Arc<Self>, stream: RawStream, addr: SocketAddr) {
        if let Err(e) = self
            .socket_pool
            .handle_new_stream(&self, stream, addr)
            .await
        {
            tracing::error!("handle new tcp stream error: {e}");
        }
    }

    /// Requests connection-pool shutdown when the returned guard is dropped.
    pub(crate) fn drop_guard(&self) -> DropGuard {
        self.socket_pool.drop_guard()
    }

    /// Reports RDMA paths and their requested QoS, per-device connection
    /// counts, remote memory admission and completion queue usage.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidArgument`] if this state has no local RDMA pool.
    #[cfg(feature = "rdma")]
    pub async fn rdma_path_report(&self) -> Result<RdmaPathReport> {
        match self.socket_pool.rdma_pool() {
            Some(pool) => Ok(pool.path_report().await),
            None => Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA is not supported: invalid socket type".into(),
            )),
        }
    }
}

#[cfg(feature = "rdma")]
fn sort_rdma_devices(devices: &mut [ruapc_rdma::ActiveDevice]) {
    devices.sort_by(|left, right| left.info().name.cmp(&right.info().name));
}

#[cfg(feature = "rdma")]
fn rdma_device_allowed(
    info: &ruapc_rdma::DeviceInfo,
    prefer_rxe: bool,
    path: &RdmaPathPolicyConfig,
) -> bool {
    let has_allowed_port = info.ports.iter().any(|port| {
        port.is_usable()
            || (path.allow_down_ports
                && port.port_attr.state == ruapc_rdma::ibv_port_state::IBV_PORT_DOWN)
    });
    has_allowed_port && path.allows_device_name(&info.name, prefer_rxe)
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("State").finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Message, MsgMeta, Payload, PayloadFormat, ReplyKind, SocketPoolConfig,
        sockets::tcp::TcpSocket,
    };
    use std::time::Duration;

    #[cfg(feature = "rdma")]
    #[test]
    fn rdma_devices_are_sorted_by_name() {
        let mut devices = ruapc_rdma::ActiveDevice::available().expect("no RDMA devices");
        devices.reverse();
        sort_rdma_devices(&mut devices);

        assert!(devices.is_sorted_by(|left, right| left.info().name <= right.info().name));
    }

    #[cfg(feature = "rdma")]
    fn rdma_device_info(name: &str, state: ruapc_rdma::ibv_port_state) -> ruapc_rdma::DeviceInfo {
        ruapc_rdma::DeviceInfo {
            name: name.to_owned(),
            ports: vec![ruapc_rdma::Port {
                port_num: 1,
                port_attr: ruapc_rdma::ibv_port_attr {
                    state,
                    link_layer: ruapc_rdma::LinkLayer::Ethernet,
                    ..Default::default()
                },
                gids: Vec::new(),
            }],
            ..Default::default()
        }
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn rdma_device_discovery_respects_down_port_policy() {
        use ruapc_rdma::ibv_port_state::{
            IBV_PORT_ACTIVE, IBV_PORT_ACTIVE_DEFER, IBV_PORT_ARMED, IBV_PORT_DOWN, IBV_PORT_INIT,
            IBV_PORT_NOP,
        };

        let active = rdma_device_info("mlx5_0", IBV_PORT_ACTIVE);
        let active_defer = rdma_device_info("mlx5_0", IBV_PORT_ACTIVE_DEFER);
        let down = rdma_device_info("mlx5_0", IBV_PORT_DOWN);
        let no_ports = ruapc_rdma::DeviceInfo {
            name: "mlx5_0".to_owned(),
            ..Default::default()
        };
        let mut path = RdmaPathPolicyConfig::default();

        assert!(rdma_device_allowed(&active, false, &path));
        assert!(rdma_device_allowed(&active_defer, false, &path));
        assert!(!rdma_device_allowed(&down, false, &path));

        path.allow_down_ports = true;
        assert!(rdma_device_allowed(&down, false, &path));
        for state in [IBV_PORT_NOP, IBV_PORT_INIT, IBV_PORT_ARMED] {
            assert!(!rdma_device_allowed(
                &rdma_device_info("mlx5_0", state),
                false,
                &path,
            ));
        }
        assert!(!rdma_device_allowed(&no_ports, false, &path));
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn rdma_device_discovery_applies_name_policies_after_port_policy() {
        use ruapc_rdma::ibv_port_state::IBV_PORT_DOWN;

        let mlx5_0 = rdma_device_info("mlx5_0", IBV_PORT_DOWN);
        let mlx5_1 = rdma_device_info("mlx5_1", IBV_PORT_DOWN);
        let path = RdmaPathPolicyConfig {
            device_filter: vec!["mlx5_0".to_owned(), "mlx5_1".to_owned()],
            device_exclude: vec!["mlx5_1".to_owned()],
            allow_down_ports: true,
            ..Default::default()
        };

        assert!(rdma_device_allowed(&mlx5_0, false, &path));
        assert!(!rdma_device_allowed(&mlx5_1, false, &path));
        assert!(!rdma_device_allowed(
            &rdma_device_info("mlx5_2", IBV_PORT_DOWN),
            false,
            &path,
        ));
        assert!(!rdma_device_allowed(&mlx5_0, true, &path));
    }

    #[tokio::test]
    async fn frames_reuse_the_receiving_routers_own_method_name() {
        use crate::MethodName;
        use ruapc_wire::frame::{HEADER_LEN, encode};

        let name = "DynamicService/long_method";
        let meta =
            MsgMeta::request(name.into(), 1, PayloadFormat::MessagePack).with_timeout_ms(1000);
        let body = encode(&meta, &()).unwrap().slice(HEADER_LEN..);
        let mut names = Vec::new();
        for _ in 0..2 {
            let mut router = Router::default();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            router.add_method::<(), ()>(
                name.to_owned(),
                Box::new(move |ctx, _| {
                    tx.send(ctx.msg_meta.method).unwrap();
                    Ok(())
                }),
            );
            let (state, _guard) = State::create(router, &SocketPoolConfig::stream_only()).unwrap();
            let socket = Socket::TCP(TcpSocket::new(tokio::sync::mpsc::channel(1).0));
            let (registered, _) = state.router.resolve(name).unwrap();
            for _ in 0..2 {
                state.handle_frame(&socket, body.clone()).unwrap();
                let received = rx.try_recv().unwrap();
                assert!(MethodName::ptr_eq(&received, &registered));
                assert!(!MethodName::ptr_eq(&received, &meta.method));
                names.push(received);
            }
        }
        drop(body);
        assert!(!MethodName::ptr_eq(&names[0], &names[2]));
        assert!(names.iter().all(|method| method == name));
    }

    #[tokio::test]
    async fn a_response_without_msgid_cannot_complete_request_zero() {
        use ruapc_wire::frame::{HEADER_LEN, encode};

        let (state, _guard) =
            State::create(Router::default(), &SocketPoolConfig::stream_only()).unwrap();
        let connection = Socket::TCP(TcpSocket::new(tokio::sync::mpsc::channel(1).0));
        let (id, pending) = state.waiter.alloc(Duration::from_secs(5));
        assert_eq!(id, 0);
        state
            .waiter
            .bind_connection(id, connection.conn_id().unwrap());

        let missing = Bytes::from_static(b"\0\0\0\x08\x81\xa5flags\x02null");
        let err = state.handle_frame(&connection, missing).unwrap_err();
        assert_eq!(err.kind, ErrorKind::DeserializeFailed);
        assert!(state.waiter.contains_message_id(id));

        let reply = MsgMeta::response(id, PayloadFormat::Json, ReplyKind::Application);
        let body = encode(&reply, &()).unwrap().slice(HEADER_LEN..);
        state.handle_frame(&connection, body).unwrap();
        assert_eq!(pending.recv().await.unwrap().meta, reply);
    }

    #[tokio::test]
    async fn responses_complete_only_waiters_bound_to_the_receiving_connection() {
        let config = SocketPoolConfig {
            #[cfg(feature = "rdma")]
            rdma: None,
            ..Default::default()
        };
        let (state, _guard) = State::create(Router::default(), &config).unwrap();
        let tcp_socket = || Socket::TCP(TcpSocket::new(tokio::sync::mpsc::channel(1).0));
        let connection = tcp_socket();
        let other = tcp_socket();
        let response = |msgid| {
            Message::new(
                MsgMeta::response(msgid, PayloadFormat::Json, ReplyKind::Application),
                Payload::empty(),
            )
        };

        let (id, pending) = state.waiter.alloc(Duration::from_secs(5));
        state.handle_recv(&other, response(id)).unwrap();
        assert!(state.waiter.contains_message_id(id));
        state
            .waiter
            .bind_connection(id, connection.conn_id().unwrap());
        state.handle_recv(&other, response(id)).unwrap();
        assert!(state.waiter.contains_message_id(id));
        state.handle_recv(&connection, response(id)).unwrap();
        assert_eq!(pending.recv().await.unwrap().meta.msgid, id);
    }

    #[tokio::test]
    async fn test_handle_recv_invalid_msg_type_warns_and_ok() {
        let config = SocketPoolConfig::default();
        let router = Router::default();
        let (state, _guard) = State::create(router, &config).unwrap();

        // Create a socket just so we have a value to pass (not actually used for this path).
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let tcp_socket = TcpSocket::new(tx);
        let socket = Socket::TCP(tcp_socket);

        // Default metadata has neither a request nor a response marker.
        let msg = Message::default();

        let result = state.handle_recv(&socket, msg);
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_state_debug_format() {
        // State::Debug is a stub that just prints "State { }".
        // Trigger it through Context which holds an Arc<State>.
        use crate::{Context, SocketPoolConfig};
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let debug = format!("{:?}", *ctx.state);
        assert!(debug.contains("State"));
    }
}
