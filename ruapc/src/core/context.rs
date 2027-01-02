use std::sync::Arc;

use serde::Serialize;
use tokio_util::sync::DropGuard;

#[cfg(feature = "rdma")]
use crate::rdma::{RdmaSession, RdmaSocket, SessionUse};
#[cfg(feature = "rdma")]
use ruapc_wire::RdmaBinding;

#[cfg(feature = "metrics")]
use crate::metrics::MetricTransport;
use crate::{
    CallStatus, Endpoint, Error, ErrorKind, Extensions, Metadata, Result, Router, Socket,
    SocketPoolConfig, State,
    http::HttpSocket,
    msg::{MsgMeta, ReplyKind},
    sockets::ChannelConnection,
};

/// Shared by the handlers receiving requests on this path. Its session and
/// registration evidence survive the physical QP without owning it.
#[cfg(feature = "rdma")]
#[derive(Debug)]
pub(crate) struct RdmaIngress {
    pub(crate) session: Arc<RdmaSession>,
    pub(crate) path: std::sync::Weak<RdmaSocket>,
    pub(crate) remote_domain: u64,
    pub(crate) remote_port: u8,
}

/// An incoming callback can outlive the initiating RPC. Release its use
/// when a reply is submitted, the last context goes away, or the reply
/// deadline passes. An expired handler may continue running.
#[cfg(feature = "rdma")]
struct CallbackActivity {
    active: std::sync::Mutex<Option<(SessionUse, tokio::sync::oneshot::Sender<()>)>>,
}

#[cfg(feature = "rdma")]
impl CallbackActivity {
    fn start(activity: SessionUse, deadline: std::time::Instant) -> Arc<Self> {
        let (done, finished) = tokio::sync::oneshot::channel();
        let activity = Arc::new(Self {
            active: std::sync::Mutex::new(Some((activity, done))),
        });
        let weak = Arc::downgrade(&activity);
        tokio::spawn(async move {
            if tokio::time::timeout_at(deadline.into(), finished)
                .await
                .is_err()
                && let Some(activity) = weak.upgrade()
            {
                activity.finish();
            }
        });
        activity
    }

    fn finish(&self) {
        self.active.lock().unwrap().take();
    }
}

/// An established connection or one logical endpoint for an RPC.
#[derive(Clone, Debug, Default)]
pub(crate) enum ContextEndpoint {
    /// No valid endpoint (default state).
    #[default]
    Invalid,
    /// An established TCP, WebSocket or HTTP connection.
    Connected(Socket),
    /// Application work belongs to the session. The ingress QP supplies the
    /// initial memory registration and a fast path for a single-member reply.
    #[cfg(feature = "rdma")]
    RdmaSession(Arc<RdmaIngress>),
    /// Physical control and reverse calls made on its behalf stay on this QP.
    #[cfg(feature = "rdma")]
    RdmaControl(Arc<RdmaSocket>),
    /// One server's transport and equivalent addresses.
    Endpoint(Endpoint),
    #[cfg(target_os = "linux")]
    ManagedCallback(crate::managed::CallbackRoute),
}

impl ContextEndpoint {
    fn received(socket: &Socket, _meta: &MsgMeta) -> Self {
        #[cfg(feature = "rdma")]
        if let Socket::RDMA(path) = socket {
            return match _meta.rdma_binding() {
                RdmaBinding::Session => Self::RdmaSession(path.ingress.clone()),
                RdmaBinding::Path => Self::RdmaControl(path.clone()),
            };
        }
        Self::Connected(socket.clone())
    }
}

/// RPC context carrying request metadata and connection information.
///
/// Handlers use it to access shared state, inspect their deadline, and issue
/// nested or reverse RPCs. Clones share state and connection lifetime guards;
/// [`with_endpoint`](Self::with_endpoint) selects a destination for a new call.
///
/// # Examples
///
/// Creating a client context:
///
/// ```rust,no_run
/// # use ruapc::{Context, Endpoint, SocketPoolConfig};
/// # #[tokio::main]
/// # async fn main() -> ruapc::Result<()> {
/// let ctx = Context::create(&SocketPoolConfig::default())?;
/// let endpoint: Endpoint = "tcp://127.0.0.1:8000".parse()?;
/// let ctx = ctx.with_endpoint(endpoint);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Context {
    drop_guard: Option<Arc<DropGuard>>,
    #[cfg(feature = "rdma")]
    callback: Option<Arc<CallbackActivity>>,
    /// Shared state containing router and socket pool.
    pub state: Arc<State>,
    pub(crate) endpoint: ContextEndpoint,
    pub(super) msg_meta: MsgMeta,
    pub(crate) extensions: Extensions,
    // Endpoint changes clear all public incoming fields. Retain a snapshot
    // only as a source for the explicit Propagate allowlist.
    parent_metadata: Metadata,
    /// Deadline of the request being handled, derived from the client's
    /// `timeout_ms` budget on arrival. `None` for client-created contexts.
    pub(crate) deadline: Option<std::time::Instant>,
}

impl Context {
    /// Creates client state and connection pools with the default [`Router`].
    ///
    /// Requires a Tokio runtime. Select a destination with
    /// [`with_endpoint`](Self::with_endpoint) before making calls. Configuration,
    /// schema generation and socket-pool initialization errors are returned.
    pub fn create(config: &SocketPoolConfig) -> Result<Self> {
        Self::create_with_router(Router::default(), config)
    }

    /// Creates client state with handlers for incoming reverse RPCs.
    ///
    /// Register services on `router` before calling this. Runtime requirements
    /// and initialization errors are the same as [`create`](Self::create).
    pub fn create_with_router<M>(router: Router<M>, config: &SocketPoolConfig) -> Result<Self> {
        let (state, drop_guard) = State::create(router.into_runtime(), config)?;
        Ok(Self {
            state,
            endpoint: ContextEndpoint::Invalid,
            drop_guard: Some(Arc::new(drop_guard)),
            #[cfg(feature = "rdma")]
            callback: None,
            msg_meta: MsgMeta::default(),
            extensions: Extensions::new(),
            parent_metadata: Metadata::new(),
            deadline: None,
        })
    }

    /// Reuses shared state for bootstrap RPCs to an RDMA peer.
    #[cfg(feature = "rdma")]
    pub(crate) fn create_with_state_and_endpoint(state: &Arc<State>, endpoint: Endpoint) -> Self {
        Self {
            state: state.clone(),
            endpoint: ContextEndpoint::Endpoint(endpoint),
            drop_guard: None,
            callback: None,
            msg_meta: MsgMeta::default(),
            extensions: Extensions::new(),
            parent_metadata: Metadata::new(),
            deadline: None,
        }
    }

    /// Shares state while selecting a destination and resetting message metadata.
    ///
    /// The deadline (if any) is inherited: nested RPCs issued while handling
    /// a request keep the caller's remaining time budget. [`crate::Propagate`]
    /// can copy selected application fields from the parent. All addresses in
    /// `endpoint` identify the same server; the connection pool selects an
    /// address without changing the logical destination.
    #[must_use]
    pub fn with_endpoint(&self, endpoint: Endpoint) -> Self {
        Self {
            state: self.state.clone(),
            endpoint: ContextEndpoint::Endpoint(endpoint),
            drop_guard: self.drop_guard.clone(),
            #[cfg(feature = "rdma")]
            callback: None,
            msg_meta: MsgMeta::default(),
            extensions: Extensions::new(),
            parent_metadata: self.propagation_source().clone(),
            deadline: self.deadline,
        }
    }

    /// Borrows the incoming metadata, including the request ID, read regions
    /// and total write length. [`Self::with_endpoint`] resets this metadata.
    ///
    /// ```compile_fail,E0616
    /// fn replace(ctx: &mut ruapc::Context, other: &ruapc::Context) {
    ///     ctx.msg_meta = other.msg_meta().clone();
    /// }
    /// ```
    ///
    /// ```compile_fail,E0594
    /// fn change_id(ctx: &mut ruapc::Context) {
    ///     ctx.msg_meta().msgid = 42;
    /// }
    /// ```
    #[must_use]
    pub fn msg_meta(&self) -> &MsgMeta {
        &self.msg_meta
    }

    /// Application fields received with this request. Client-created
    /// contexts and contexts returned by [`Self::with_endpoint`] have none.
    #[must_use]
    pub fn metadata(&self) -> &Metadata {
        &self.msg_meta.metadata
    }

    /// Typed local data installed by middleware for the current handler.
    /// Clones share a snapshot. A new endpoint starts with an empty set.
    #[must_use]
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    pub(crate) fn propagation_source(&self) -> &Metadata {
        if self.parent_metadata.is_empty() {
            self.metadata()
        } else {
            &self.parent_metadata
        }
    }

    /// Deadline derived from the incoming time budget; client-created contexts
    /// have none. A missing or zero wire budget expires on arrival.
    #[must_use]
    pub fn deadline(&self) -> Option<std::time::Instant> {
        self.deadline
    }

    /// Remaining time budget of the request being handled. Returns
    /// `Duration::ZERO` after the deadline and `None` for a context without
    /// an inherited or incoming request deadline.
    #[must_use]
    pub fn remaining_time(&self) -> Option<std::time::Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(std::time::Instant::now()))
    }

    /// Whether the local request deadline has passed. Running handlers are
    /// not cancelled on expiry; poll this to stop work cooperatively.
    #[must_use]
    pub fn is_expired(&self) -> bool {
        self.deadline
            .is_some_and(|end| end <= std::time::Instant::now())
    }

    /// Skip invocation if scheduling or decoding consumed the budget.
    /// Metrics are a feature of the runtime crate.
    #[doc(hidden)]
    pub fn expired_dispatch_status(&self) -> Option<CallStatus> {
        #[cfg(feature = "metrics")]
        {
            self.is_expired().then_some(CallStatus::Timeout)
        }
        #[cfg(not(feature = "metrics"))]
        {
            self.is_expired().then_some(())
        }
    }

    /// Network binding for this request, keyed by stream, RDMA session or
    /// control QP. Client-created contexts, managed callbacks and unary HTTP
    /// exchanges have no network binding here.
    pub(crate) fn conn_id(&self) -> Option<u64> {
        match &self.endpoint {
            ContextEndpoint::Connected(socket) => socket.conn_id(),
            #[cfg(feature = "rdma")]
            ContextEndpoint::RdmaSession(ingress) => Some(ingress.session.conn_id),
            #[cfg(feature = "rdma")]
            ContextEndpoint::RdmaControl(path) => Some(path.conn_id),
            _ => None,
        }
    }

    #[cfg(all(test, feature = "rdma"))]
    pub(crate) fn rdma_ingress(&self) -> Option<Arc<RdmaSocket>> {
        match &self.endpoint {
            ContextEndpoint::RdmaSession(ingress) => ingress.path.upgrade(),
            ContextEndpoint::RdmaControl(path) => Some(path.clone()),
            _ => None,
        }
    }

    #[cfg(all(test, feature = "rdma"))]
    pub(crate) fn rdma_session(&self) -> Option<&Arc<RdmaSession>> {
        match &self.endpoint {
            ContextEndpoint::RdmaSession(ingress) => Some(&ingress.session),
            _ => None,
        }
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn rdma_control_path(&self) -> Option<&Arc<RdmaSocket>> {
        match &self.endpoint {
            ContextEndpoint::RdmaControl(path) => Some(path),
            _ => None,
        }
    }

    #[cfg(feature = "metrics")]
    pub(crate) fn metric_transport(&self) -> MetricTransport {
        match &self.endpoint {
            ContextEndpoint::Connected(socket) => socket.into(),
            #[cfg(feature = "rdma")]
            ContextEndpoint::RdmaSession(..) | ContextEndpoint::RdmaControl(_) => {
                MetricTransport::Rdma
            }
            ContextEndpoint::Endpoint(endpoint) => endpoint.transport().into(),
            #[cfg(target_os = "linux")]
            ContextEndpoint::ManagedCallback(_) => MetricTransport::Rdma,
            ContextEndpoint::Invalid => MetricTransport::Unknown,
        }
    }

    #[cfg(test)]
    pub(crate) fn server_ctx(
        state: &Arc<State>,
        socket: impl std::borrow::Borrow<Socket>,
        msg_meta: MsgMeta,
    ) -> Self {
        let deadline = Self::received_deadline(&msg_meta, std::time::Instant::now());
        Self::server_ctx_until(state, socket.borrow(), msg_meta, deadline)
            .expect("test request on a retired RDMA session")
    }

    pub(crate) fn received_deadline(
        meta: &MsgMeta,
        received_at: std::time::Instant,
    ) -> std::time::Instant {
        received_at + std::time::Duration::from_millis(u64::from(meta.timeout_ms))
    }

    pub(crate) fn server_ctx_until(
        state: &Arc<State>,
        socket: &Socket,
        mut msg_meta: MsgMeta,
        deadline: std::time::Instant,
    ) -> Option<Self> {
        // Managed routing (including large-body confirmation) has finished.
        // Neither the SDK callback nor local handlers inherit this hop's ID.
        msg_meta.clear_parent_msgid();
        let endpoint = ContextEndpoint::received(socket, &msg_meta);
        let ctx = Self::on_connection(state.clone(), endpoint, msg_meta, Some(deadline));
        #[cfg(feature = "rdma")]
        if let ContextEndpoint::RdmaSession(ingress) = &ctx.endpoint
            && let Some(activity) = ingress.session.callback_use(&ctx.msg_meta).ok()?
        {
            return Some(Self {
                callback: Some(CallbackActivity::start(activity, deadline)),
                ..ctx
            });
        }
        Some(ctx)
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn finish_callback(&self) {
        if let Some(callback) = &self.callback {
            callback.finish();
        }
    }

    pub(crate) fn on_connection(
        state: Arc<State>,
        endpoint: ContextEndpoint,
        msg_meta: MsgMeta,
        deadline: Option<std::time::Instant>,
    ) -> Self {
        Self {
            state,
            endpoint,
            msg_meta,
            extensions: Extensions::new(),
            parent_metadata: Metadata::new(),
            deadline,
            drop_guard: None,
            #[cfg(feature = "rdma")]
            callback: None,
        }
    }

    /// Attempts to send a response on this context's connection.
    ///
    /// This preserves the request ID and payload encoding. A pre-submission
    /// encoding or admission failure can reach the caller as a framework error.
    /// An `Err` supplied here uses the application's declared
    /// error type. Use
    /// [`send_err_rsp`](Self::send_err_rsp) for framework-generated errors.
    pub async fn send_rsp<Rsp, E>(&mut self, rsp: std::result::Result<Rsp, E>)
    where
        Rsp: Serialize,
        E: std::error::Error + From<Error> + Serialize,
    {
        self.send_rsp_for_dispatch(rsp).await;
    }

    /// Sends the generated handler's response and reports its dispatch outcome.
    #[doc(hidden)]
    pub async fn send_rsp_for_dispatch<Rsp, E>(
        &mut self,
        rsp: std::result::Result<Rsp, E>,
    ) -> CallStatus
    where
        Rsp: Serialize,
        E: std::error::Error + From<Error> + Serialize,
    {
        #[cfg(feature = "metrics")]
        let status = if rsp.is_ok() {
            CallStatus::Ok
        } else {
            CallStatus::ApplicationError
        };
        let result = self.send_rsp_inner(&rsp, ReplyKind::Application).await;
        #[cfg(feature = "rdma")]
        if let Err(error) = &result
            && matches!(
                self.endpoint,
                ContextEndpoint::RdmaSession(_) | ContextEndpoint::RdmaControl(_)
            )
            && !self.is_expired()
        {
            // Direct RDMA returns an error only before accepting the response.
            // The handler has already run. Report that failure on the same RPC.
            drop(rsp);
            Box::pin(self.send_err_rsp(error.for_failed_reply())).await;
        }
        #[cfg(feature = "rdma")]
        self.finish_callback();
        #[cfg(feature = "metrics")]
        {
            result.map_or_else(|error| CallStatus::from(&error.kind), |()| status)
        }
        #[cfg(not(feature = "metrics"))]
        let _ = result;
    }

    pub(super) fn reply_channel(&self) -> Option<&Arc<ChannelConnection>> {
        match &self.endpoint {
            ContextEndpoint::Connected(socket) => socket.stream_channel(),
            _ => None,
        }
    }

    /// Never block the receive loop on its own send queue.
    pub(super) fn reject(mut self, error: Error) {
        if let Some(channel) = self.reply_channel() {
            self.reject_stream(channel, error);
        } else {
            tokio::spawn(async move { self.send_err_rsp(error).await });
        }
    }

    #[cold]
    fn reject_stream(&self, channel: &Arc<ChannelConnection>, error: Error) {
        let meta = self.msg_meta.response_to(ReplyKind::FrameworkError);
        if let Err(error) = channel.send_or_defer(meta, Err(error), self.deadline)
            && error.kind == ErrorKind::Overloaded
        {
            channel.request_close();
        }
    }

    async fn send_rsp_inner(&self, rsp: &impl Serialize, kind: ReplyKind) -> Result<()> {
        match &self.endpoint {
            ContextEndpoint::Connected(Socket::HTTP(HttpSocket::ForResponse(id))) => {
                HttpSocket::respond(*id, &self.msg_meta.response_to(kind), rsp, &self.state)
            }
            ContextEndpoint::Connected(socket) => {
                let channel = socket.stream_channel().ok_or(ErrorKind::NotConnected)?;
                match channel.reserve_response(self.deadline).await {
                    Ok(slot) => slot.reply(self.msg_meta.response_to(kind), rsp),
                    Err(error) => {
                        // Saturation can race execution. Discard the result
                        // and defer only a small error, never the handler.
                        if error.kind == ErrorKind::Overloaded {
                            self.reject_stream(
                                channel,
                                Error::new(
                                    ErrorKind::Overloaded,
                                    "reply backlog full, method may have executed".into(),
                                ),
                            );
                        }
                        Err(error)
                    }
                }
            }
            #[cfg(target_os = "linux")]
            ContextEndpoint::ManagedCallback(token) => {
                self.state
                    .manager
                    .as_ref()
                    .ok_or(ErrorKind::NotConnected)?
                    .respond(
                        *token,
                        self.msg_meta.make_reply_header(kind),
                        rsp,
                        self.deadline.ok_or(ErrorKind::Timeout)?,
                    )
                    .await
            }
            #[cfg(feature = "rdma")]
            ContextEndpoint::RdmaSession(ingress) => {
                ingress
                    .session
                    .respond(
                        &ingress.path,
                        &mut self.msg_meta.response_to(kind),
                        rsp,
                        &self.state,
                        self.deadline,
                    )
                    .await
            }
            #[cfg(feature = "rdma")]
            ContextEndpoint::RdmaControl(path) => path
                .send_on_path(
                    RdmaBinding::Path,
                    &mut self.msg_meta.response_to(kind),
                    rsp,
                    &self.state,
                    self.deadline,
                    &mut Default::default(),
                )
                .await
                .map_err(crate::sockets::SubmitError::into_error),
            _ => {
                tracing::error!("invalid argument: send rsp without connected socket");
                Err(ErrorKind::NotConnected.into())
            }
        }
    }

    /// Sends a framework-generated error with best-effort delivery.
    ///
    /// Marks the response so typed clients decode [`Error`] first, then convert
    /// it through the application's `From<Error>` implementation. The payload
    /// retains the same `Result::Err` envelope as [`send_rsp`](Self::send_rsp).
    pub async fn send_err_rsp(&mut self, err: Error) {
        let _ = self
            .send_rsp_inner(&Err::<(), _>(err), ReplyKind::FrameworkError)
            .await;
        #[cfg(feature = "rdma")]
        self.finish_callback();
    }

    /// Sends a framework error and reports its dispatch outcome.
    #[doc(hidden)]
    pub async fn send_err_rsp_for_dispatch(&mut self, err: Error) -> CallStatus {
        #[cfg(feature = "metrics")]
        let status = CallStatus::from(&err.kind);
        let result = self
            .send_rsp_inner(&Err::<(), _>(err), ReplyKind::FrameworkError)
            .await;
        #[cfg(feature = "rdma")]
        self.finish_callback();
        #[cfg(feature = "metrics")]
        {
            result.map_or_else(|error| CallStatus::from(&error.kind), |()| status)
        }
        #[cfg(not(feature = "metrics"))]
        let _ = result;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ErrorKind, Message, PayloadFormat, msg::frame::FrameDecoder, tcp::TcpSocket};

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn late_rdma_callback_prevents_qos_eviction_only_until_its_reply() {
        use crate::{
            Client, RawCall, RdmaQos, Server, Transport, rdma::test_utils::small_rdma_config,
        };
        use std::time::Duration;

        let mut config = small_rdma_config();
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.preconnect_max_per_peer = 1;
        peers.qos_idle_timeout_ms = 0;
        let (save, mut parents) = tokio::sync::mpsc::unbounded_channel();
        let mut router = Router::default();
        router.add_method::<(), ()>(
            "Test/retain",
            Box::new(move |mut ctx, _| {
                save.send(ctx.clone()).unwrap();
                tokio::spawn(async move { ctx.send_rsp(Ok::<_, Error>(())).await });
                Ok(())
            }),
        );
        let server = Server::create(router, &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();

        let (hold, mut callbacks) = tokio::sync::mpsc::unbounded_channel();
        let mut router = Router::default();
        router.add_method::<String, ()>(
            "RdmaService/late_callback",
            Box::new(move |ctx, _| {
                hold.send(ctx).unwrap();
                Ok(())
            }),
        );
        let ctx = Context::create_with_router(router, &config)
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
        let client = Client {
            max_retries: 0,
            timeout: Duration::from_secs(10),
            ..Client::default()
        };
        client
            .ruapc_raw_call::<_, (), Error>(&ctx, &(), None, "Test/retain")
            .await
            .unwrap();
        assert_eq!(ctx.state.waiter.pending_count(), 0);
        let parent = parents.recv().await.unwrap();
        let other = client.with_rdma_qos(RdmaQos {
            service_level: 1,
            traffic_class: 0,
        });
        // Both inline and confirmed READ requests can arrive after the
        // original caller has received its reply.
        let mut retained = Vec::new();
        for size in [1, 80 << 10] {
            let body = "x".repeat(size);
            let call = client.ruapc_raw_call::<_, (), Error>(
                &parent,
                &body,
                None,
                "RdmaService/late_callback",
            );
            let answer = async {
                let mut callback = callbacks.recv().await.unwrap();
                retained.push(callback.clone());
                let error = other
                    .ruapc_raw_call::<_, (), Error>(&ctx, &(), None, "Test/retain")
                    .await
                    .unwrap_err();
                assert_eq!(error.kind, ErrorKind::Overloaded);
                callback.send_rsp(Ok::<_, Error>(())).await;
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(call, answer).0.unwrap();
            })
            .await
            .unwrap();
        }
        let path = retained[0].rdma_ingress().unwrap();
        for (method, binding) in [
            ("RdmaService/probe", RdmaBinding::Path),
            ("MemoryService/validate_read_source", RdmaBinding::Path),
            ("MemoryService/validate_read_source", RdmaBinding::Session),
        ] {
            let mut meta = MsgMeta::request(method.into(), 11, PayloadFormat::MessagePack);
            meta.set_rdma_binding(binding);
            assert!(path.session.callback_use(&meta).unwrap().is_none());
        }
        other
            .ruapc_raw_call::<_, (), Error>(&ctx, &(), None, "Test/retain")
            .await
            .unwrap();
        assert!(path.session.callback_use(retained[0].msg_meta()).is_err());
        drop(retained);
        server.stop();
        server.join().await;
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn retained_callback_releases_its_use_even_when_the_handler_never_replies() {
        use std::time::{Duration, Instant};

        let callback = CallbackActivity::start(
            SessionUse::default(),
            Instant::now() + Duration::from_millis(10),
        );
        assert!(callback.active.lock().unwrap().is_some());
        tokio::time::timeout(Duration::from_secs(2), async {
            while callback.active.lock().unwrap().is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn failed_response_encoding_sends_one_framework_error() {
        struct Unencodable;

        impl Serialize for Unencodable {
            fn serialize<S: serde::Serializer>(
                &self,
                _: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("cannot serialize response"))
            }
        }

        let base = client_context();
        for format in [PayloadFormat::Json, PayloadFormat::MessagePack] {
            let (sender, mut queue) = tokio::sync::mpsc::channel(2);
            let ctx = Context::server_ctx(
                &base.state,
                Socket::TCP(TcpSocket::new(sender)),
                MsgMeta::request(Default::default(), 42, format).with_timeout_ms(30_000),
            );
            let local = ctx
                .send_rsp_inner(&Ok::<_, Error>(Unencodable), ReplyKind::Application)
                .await
                .unwrap_err();
            assert!(matches!(
                local.kind,
                ErrorKind::SerializeFailed | ErrorKind::SerdeJsonError
            ));
            let response =
                crate::sockets::test_util::Sent::decode(queue.try_recv().unwrap()).message();
            assert_eq!(
                response.meta,
                MsgMeta::response(42, format, ReplyKind::FrameworkError)
            );
            let result: Result<()> = response.payload.deserialize(&response.meta).unwrap();
            assert_eq!(result.unwrap_err().kind, local.kind);
            assert!(queue.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn responses_preserve_routing_and_classify_errors_by_origin() {
        let base = client_context();
        for format in [PayloadFormat::Json, PayloadFormat::MessagePack] {
            let (sender, mut queue) = tokio::sync::mpsc::channel(1);
            let mut request_meta =
                MsgMeta::request("Test/reply".into(), 42, format).with_timeout_ms(30_000);
            request_meta.set_prefer_rdma_ingress(true);
            let mut ctx = Context::server_ctx(
                &base.state,
                Socket::TCP(TcpSocket::new(sender)),
                request_meta.clone(),
            );
            let error = Error::new(ErrorKind::HandlerPanic, "handler panicked".into());
            for (kind, expected) in [
                (ReplyKind::FrameworkError, Err(error.clone())),
                (ReplyKind::Application, Err(error.clone())),
                (ReplyKind::Application, Ok(7_u32)),
            ] {
                if kind == ReplyKind::FrameworkError {
                    ctx.send_err_rsp(expected.clone().unwrap_err()).await;
                } else {
                    ctx.send_rsp(expected.clone()).await;
                }
                let mut encoded = queue.try_recv().unwrap().into_bytes();
                let body = FrameDecoder::default()
                    .decode(&mut encoded)
                    .unwrap()
                    .unwrap();
                let response = Message::parse(body).unwrap();
                let mut expected_meta = MsgMeta::response(42, format, kind);
                expected_meta.set_prefer_rdma_ingress(true);
                assert_eq!(response.meta, expected_meta);
                // Framework errors retain the Result envelope understood by
                // existing clients whose declared error type is Error.
                assert_eq!(
                    response
                        .payload
                        .deserialize::<Result<u32>>(&response.meta)
                        .unwrap(),
                    expected
                );
                assert_eq!(ctx.msg_meta, request_meta);
                assert!(encoded.is_empty());
            }
        }
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn dispatch_status_uses_the_send_error_when_the_response_cannot_be_queued() {
        let base = client_context();
        let (sender, queue) = tokio::sync::mpsc::channel(2);
        let request_meta = MsgMeta::request(Default::default(), 42, PayloadFormat::MessagePack)
            .with_timeout_ms(30_000);
        let mut ctx = Context::server_ctx(
            &base.state,
            Socket::TCP(TcpSocket::new(sender)),
            request_meta,
        );
        let error = Error::kind(ErrorKind::HandlerPanic);

        assert!(matches!(
            ctx.send_rsp_for_dispatch::<(), Error>(Err(error.clone()))
                .await,
            CallStatus::ApplicationError
        ));
        assert!(matches!(
            ctx.send_err_rsp_for_dispatch(error.clone()).await,
            CallStatus::HandlerPanic
        ));

        drop(queue);
        assert!(matches!(
            ctx.send_rsp_for_dispatch::<(), Error>(Err(error.clone()))
                .await,
            CallStatus::ConnectionError
        ));
        assert!(matches!(
            ctx.send_err_rsp_for_dispatch(error).await,
            CallStatus::ConnectionError
        ));
    }

    fn client_context() -> Context {
        Context::create(&SocketPoolConfig {
            #[cfg(feature = "rdma")]
            rdma: None,
            ..Default::default()
        })
        .unwrap()
    }

    #[tokio::test]
    async fn endpoint_changes_isolate_local_state_and_only_forward_selected_fields() {
        use crate::{Call, Metadata, PayloadFormat, Propagate, middleware::run_client};

        let mut parent = client_context();
        parent.extensions.insert(42_u32);
        parent.msg_meta.metadata.insert("trace", [0, 255]).unwrap();
        parent
            .msg_meta
            .metadata
            .insert("private", "secret")
            .unwrap();
        parent.msg_meta.metadata.insert("override", "old").unwrap();
        let ep: Endpoint = "tcp://127.0.0.1:8000".parse().unwrap();
        let child = parent.with_endpoint(ep.clone()).with_endpoint(ep);
        assert!(child.extensions().is_empty());
        assert!(child.metadata().is_empty());
        assert_eq!(child.msg_meta(), &MsgMeta::default());
        let current = || Call::client(&child, "Child/run", PayloadFormat::Json, Metadata::new());
        let send = |metadata: Metadata| async move { Ok(Ok::<_, ()>(metadata)) };
        let empty = run_client(&(), &mut current(), send)
            .await
            .unwrap()
            .unwrap();
        assert!(empty.is_empty());
        let mut fields = Metadata::new();
        fields.insert("override", "new").unwrap();
        let mut call = Call::client(&child, "Child/run", PayloadFormat::Json, fields);
        let copy = Propagate::new(["trace", "override", "missing"]);
        let tags = run_client(&copy, &mut call, send).await.unwrap().unwrap();
        assert_eq!(tags.len(), 2);
        assert_eq!(tags.get("trace"), Some([0, 255].as_slice()));
        assert_eq!(tags.get_str("override").unwrap(), Some("new"));
        assert_eq!(parent.metadata().get_str("override").unwrap(), Some("old"));
        assert!(child.metadata().is_empty());
        assert_eq!(parent.extensions().get::<u32>(), Some(&42));
    }

    #[tokio::test]
    async fn selecting_endpoint_preserves_group_state_and_parent_deadline() {
        let mut parent = client_context();
        parent.deadline = Some(std::time::Instant::now() + std::time::Duration::from_secs(5));
        parent.msg_meta.method = "Parent/call".into();
        parent.msg_meta.msgid = 42;
        let endpoint: Endpoint = "tcp://127.0.0.1:8001,127.0.0.1:8000".parse().unwrap();

        let ctx = parent.with_endpoint(endpoint.clone());
        let ContextEndpoint::Endpoint(actual) = &ctx.endpoint else {
            panic!("with_endpoint must retain one logical endpoint");
        };
        assert_eq!(actual, &endpoint);
        assert_eq!(actual.addrs().len(), 2);
        assert!(Arc::ptr_eq(&ctx.state, &parent.state));
        assert!(Arc::ptr_eq(
            ctx.drop_guard.as_ref().unwrap(),
            parent.drop_guard.as_ref().unwrap(),
        ));
        assert_eq!(ctx.deadline, parent.deadline);
        assert!(ctx.msg_meta.method.is_empty());
        assert_eq!(ctx.msg_meta.msgid, 0);
        assert_eq!(parent.msg_meta.msgid, 42);
        assert!(matches!(parent.endpoint, ContextEndpoint::Invalid));

        let replacement: Endpoint = "tcp://127.0.0.1:9000".parse().unwrap();
        let replaced = ctx.with_endpoint(replacement.clone());
        assert!(matches!(
            replaced.endpoint,
            ContextEndpoint::Endpoint(actual) if actual == replacement
        ));
        assert!(matches!(ctx.endpoint, ContextEndpoint::Endpoint(actual) if actual == endpoint));
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn bootstrap_context_keeps_every_equivalent_address() {
        let base = client_context();
        let endpoint: Endpoint = "tcp://127.0.0.1:8000,127.0.0.1:8001".parse().unwrap();
        let ctx = Context::create_with_state_and_endpoint(&base.state, endpoint.clone());

        assert!(matches!(ctx.endpoint, ContextEndpoint::Endpoint(actual) if actual == endpoint));
        assert!(Arc::ptr_eq(&ctx.state, &base.state));
        assert!(ctx.drop_guard.is_none());
        assert!(ctx.deadline.is_none());
    }
}
