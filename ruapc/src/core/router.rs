#[cfg(feature = "metrics")]
use std::time::Instant;
use std::{collections::HashMap, sync::Arc};

use foldhash::fast::RandomState;
use openapiv3::OpenAPI;
use schemars::JsonSchema;

pub use ruapc_schema::MethodSchema;
use ruapc_schema::{RpcResult, SchemaRegistry};

#[cfg(feature = "metrics")]
use crate::CallStatus;
#[cfg(feature = "rdma")]
use crate::rdma::RdmaService;
use crate::{
    ClientRequest, Context, MethodName, Middleware, Payload,
    error::{Error, ErrorKind, Result},
    remote_memory::MemoryService,
};

/// Type alias for service method handler functions.
type Func = Box<dyn Fn(Context, Payload) -> Result<()> + Send + Sync>;

/// Internal method representation containing metadata and handler.
pub(crate) struct Method {
    /// Method schema information.
    schema: MethodSchema,
    /// The actual handler function for this method.
    func: Func,
}

#[crate::service]
trait SchemaService {
    async fn openapi(&self, ctx: &Context, _: &()) -> Result<String>;
}

impl SchemaService for () {
    async fn openapi(&self, ctx: &Context, _: &()) -> Result<String> {
        // State creation includes later method registrations and the HTTP base path.
        Ok(serde_json::to_string(&ctx.state.router.openapi)?)
    }
}

/// Fetches the peer's OpenAPI document as JSON through `SchemaService/openapi`.
///
/// This typed RPC uses the client's middleware, codec, deadlines and retry
/// policy. Pass a [`ClientRequest`] to set request metadata or RDMA QoS.
/// It works on a TCP-only listener. Older peers without the built-in method
/// return [`ErrorKind::InvalidArgument`].
///
/// ```no_run
/// # use ruapc::{Client, Context, Result, SocketPoolConfig};
/// # async fn example() -> Result<()> {
/// let ctx = Context::create(&SocketPoolConfig::stream_only())?
///     .with_endpoint("tcp://127.0.0.1:8000".parse()?);
/// let json = ruapc::fetch_openapi(&Client::default(), &ctx).await?;
/// let doc: serde_json::Value = serde_json::from_str(&json)?;
/// for path in doc["paths"].as_object().unwrap().keys() {
///     println!("{path}");
/// }
/// # Ok(())
/// # }
/// ```
pub async fn fetch_openapi<'a, M: Middleware + 'a>(
    client: impl Into<ClientRequest<'a, M>>,
    ctx: &Context,
) -> Result<String> {
    client.into().openapi(ctx, &()).await
}

/// Service registry, request dispatch and method schemas.
///
/// Define services with [`#[service]`](crate::service) and call their generated
/// `ruapc_export` before passing the router to [`Server::create`](crate::Server::create)
/// or [`Context::create_with_router`]. The default router includes
/// schema discovery and remote memory, plus RDMA bootstrap, session maintenance and
/// health probes when that feature is enabled.
///
/// Use [`Router::new`] for middleware shared by all generated methods or
/// [`Router::with_middleware`] for a group of application services.
///
/// All registered methods appear in [`method_names`](Self::method_names),
/// [`method_schemas`](Self::method_schemas) and the generated OpenAPI document.
/// By default an RPC peer can retrieve the complete document with [`fetch_openapi`].
/// Unary HTTP matches names without percent-decoding the path. Middleware
/// and handlers enforce service-specific transport and context requirements.
///
/// ```compile_fail
/// use ruapc::{Context, Payload, Router};
/// fn dispatch(router: &Router, context: Context, payload: Payload) {
///     router.dispatch(context, payload);
/// }
/// ```
pub struct Router<M = ()> {
    table: MethodTable,
    middleware: M,
    /// OpenAPI specification populated by [`build_open_api`](Self::build_open_api),
    /// which server and context creation call automatically.
    pub openapi: OpenAPI,
}

// Generated exports borrow the table without knowing the router's root layer.
#[doc(hidden)]
#[derive(Default)]
pub struct MethodTable {
    schemas: SchemaRegistry,
    /// The keys also supply the owned names carried by incoming contexts.
    methods: HashMap<MethodName, Method, RandomState>,
}

/// A group of service exports sharing the same middleware.
///
/// Pass `&mut group` to each `ruapc_export` to reuse the group, or pass
/// it by value for a single export. After the group's last use you can
/// register more services on its parent.
#[must_use = "pass these routes to ruapc_export to register a service"]
pub struct Routes<'a, M> {
    table: &'a mut MethodTable,
    middleware: M,
}

// Only the registration handles ((), Arc and pairs of handles) need Clone.
// Each layer retains a single instance across all exports in its scope.
impl<'a, M: Clone> From<&'a mut Router<M>> for Routes<'a, M> {
    fn from(router: &'a mut Router<M>) -> Self {
        Self {
            table: &mut router.table,
            middleware: router.middleware.clone(),
        }
    }
}

impl<'a, M: Clone> From<&'a mut Routes<'_, M>> for Routes<'a, M> {
    fn from(group: &'a mut Routes<'_, M>) -> Self {
        Self {
            table: group.table,
            middleware: group.middleware.clone(),
        }
    }
}

impl<'a, M: Middleware> Routes<'a, M> {
    fn push<N: Middleware>(self, layer: N) -> Routes<'a, (M, Arc<N>)> {
        Routes {
            table: self.table,
            middleware: (self.middleware, Arc::new(layer)),
        }
    }

    /// Borrows this group and adds an inner layer for a subgroup or one service.
    /// Use [`Middleware::then`] to add several layers in a single borrow.
    pub fn with_middleware<N: Middleware>(&mut self, layer: N) -> Routes<'_, (M, Arc<N>)>
    where
        M: Clone,
    {
        Routes::from(self).push(layer)
    }

    /// Bind once per export so a request clones a single shared handle.
    #[doc(hidden)]
    pub fn bind<S: ?Sized>(self, service: Arc<S>) -> (&'a mut MethodTable, Arc<(Arc<S>, M)>) {
        (self.table, Arc::new((service, self.middleware)))
    }
}

impl Default for Router {
    fn default() -> Self {
        Self::with_builtins(())
    }
}

impl<M: Middleware + 'static> Router<Arc<M>> {
    /// Shares a middleware chain across every generated service on this router.
    ///
    /// The chain includes schema discovery, reverse memory RPCs and RDMA
    /// connection setup. The internal clients for memory and transport RPCs
    /// do not send application credentials. Use [`Self::with_middleware`]
    /// to limit authentication to selected services. HTTP GET endpoints
    /// such as `/openapi.json` run independently of RPC middleware.
    pub fn new(middleware: M) -> Self {
        Self::with_builtins(Arc::new(middleware))
    }
}

impl<M: Middleware + Clone + 'static> Router<M> {
    fn with_builtins(middleware: M) -> Self {
        let mut router = Self::transport_only(middleware);
        SchemaService::ruapc_export(Arc::new(()), &mut router);
        router
    }

    /// The RDMA daemon handles memory and transport operations locally.
    /// Discovery belongs to the SDK router that owns the parent request.
    pub(crate) fn transport_only(middleware: M) -> Self {
        let mut router = Self {
            table: MethodTable::default(),
            middleware,
            openapi: OpenAPI::default(),
        };
        MemoryService::ruapc_export(Arc::new(()), &mut router);
        #[cfg(feature = "rdma")]
        RdmaService::ruapc_export(Arc::new(()), &mut router);
        router
    }

    /// Borrows this router to register services with an additional inner layer.
    ///
    /// Pass `router.with_middleware(limit)` directly to one `ruapc_export`,
    /// or keep the [`Routes`] and pass `&mut group` to multiple exports.
    /// The layer is shared and need not implement [`Clone`]. Existing
    /// registrations keep their middleware.
    pub fn with_middleware<N: Middleware>(&mut self, layer: N) -> Routes<'_, (M, Arc<N>)> {
        Routes::from(self).push(layer)
    }
}

impl<M> Router<M> {
    /// Each registered handler already owns its chain. Keep the runtime
    /// independent of the middleware type after registration ends.
    pub(super) fn into_runtime(self) -> Router {
        Router {
            table: self.table,
            middleware: (),
            openapi: self.openapi,
        }
    }
}

impl Router {
    /// Interposes on an existing handler without changing its schemas.
    #[cfg(any(
        test,
        all(target_os = "linux", feature = "rdma", feature = "test-support")
    ))]
    pub(crate) fn wrap_method(&mut self, name: &str, wrap: impl FnOnce(Func) -> Func) {
        let method = self
            .table
            .methods
            .get_mut(name)
            .expect("test method must exist");
        let original = std::mem::replace(&mut method.func, Box::new(|_, _| Ok(())));
        method.func = wrap(original);
    }

    /// Checks the wire name syntax accepted by [`Self::add_method`].
    /// This does not require a registered method or a running server.
    /// An HTTP client must also ensure the path is valid for its transport.
    ///
    /// ```
    /// use ruapc::Router;
    /// assert!(Router::is_valid_method_name("Catalog.v1/get"));
    /// assert!(!Router::is_valid_method_name("Catalog.v1/get/extra"));
    /// ```
    #[must_use]
    pub fn is_valid_method_name(name: &str) -> bool {
        name.split_once('/').is_some_and(|(service, method)| {
            // Match the macro's service name rules. URL parsers normalize dot segments.
            !matches!(service, "" | "." | "..")
                && service
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
                && !method.is_empty()
                && !method.contains('/')
                && method.trim() == method
        })
    }

    /// Registers a method and its request/response schemas.
    ///
    /// `name` is the wire name `Service/method`. The callback receives the
    /// context and undecoded payload. OpenAPI describes exactly `Rsp`.
    /// Custom callbacks manage scheduling, admission, replies and lifecycle
    /// metrics. Returning `Err` from the callback sends no reply by itself.
    /// Only a router without root middleware supports raw callbacks.
    ///
    /// # Panics
    ///
    /// Panics on duplicate names or invalid `Service/method` pairs. A service
    /// name must be nonempty, contain only ASCII letters, digits or `-._~`,
    /// and differ from `.` and `..`. Methods must be nonempty and contain
    /// neither `/` nor surrounding whitespace.
    pub fn add_method<Req, Rsp>(&mut self, name: impl Into<MethodName>, func: Func)
    where
        Req: JsonSchema,
        Rsp: JsonSchema,
    {
        self.table
            .register(name.into(), func, SchemaRegistry::register::<Req, Rsp>);
    }
}

impl MethodTable {
    /// Register a generated handler that can also return framework errors.
    #[doc(hidden)]
    pub fn add_service_method<Req: JsonSchema, Rsp: RpcResult>(
        &mut self,
        name: MethodName,
        func: Func,
    ) {
        self.register(name, func, SchemaRegistry::register_rpc::<Req, Rsp, Error>);
    }

    fn register(
        &mut self,
        name: MethodName,
        func: Func,
        schema: impl FnOnce(&mut SchemaRegistry) -> MethodSchema,
    ) {
        assert!(
            Router::is_valid_method_name(&name),
            "RPC method `{name}` must have the form `Service/method`. \
             Use ASCII letters, digits or `-._~` for the service, excluding `.` and `..`"
        );
        assert!(
            !self.methods.contains_key(&name),
            "RPC method `{name}` is already registered"
        );

        self.methods.insert(
            name,
            Method {
                schema: schema(&mut self.schemas),
                func,
            },
        );
    }
}

impl<M> Router<M> {
    /// Rebuilds [`openapi`](Self::openapi) from all methods as OpenAPI 3.0
    /// POST endpoints with request, response and referenced component schemas.
    /// Server and context creation call this automatically.
    ///
    /// # Errors
    ///
    /// Returns an error if generated schemas cannot be converted to OpenAPI types.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use ruapc::Router;
    /// # let mut router = Router::default();
    /// router.build_open_api().unwrap();
    /// let openapi_json = serde_json::to_string_pretty(&router.openapi).unwrap();
    /// ```
    pub fn build_open_api(&mut self) -> Result<()> {
        self.openapi = self.table.schemas.build(self.method_schemas())?;
        Ok(())
    }

    /// Returns an iterator over all registered method names.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use ruapc::Router;
    /// # let router = Router::default();
    /// for method_name in router.method_names() {
    ///     println!("Registered method: {}", method_name);
    /// }
    /// ```
    pub fn method_names(&self) -> impl Iterator<Item = &str> {
        self.table.methods.keys().map(MethodName::as_str)
    }

    /// Returns whether `name` identifies a registered method.
    pub fn has_method(&self, name: &str) -> bool {
        self.table.methods.contains_key(name)
    }

    /// Returns the schemas of all registered methods.
    pub fn method_schemas(&self) -> impl Iterator<Item = (&str, &MethodSchema)> {
        self.table
            .methods
            .iter()
            .map(|(name, method)| (name.as_str(), &method.schema))
    }
}

impl Router {
    /// Borrow the input only for this lookup. The returned name remains
    /// valid after the frame, the handler and even this router are dropped.
    pub(crate) fn resolve(&self, name: &str) -> Option<(MethodName, &Method)> {
        self.table
            .methods
            .get_key_value(name)
            .map(|(key, method)| (key.clone(), method))
    }

    // Nested metadata (large RDMA payloads and managed callbacks) has
    // already been deserialized by the enclosing message's decoder.
    #[cfg(any(feature = "rdma", target_os = "linux", test))]
    pub(super) fn resolve_owned(&self, name: &mut MethodName) -> Option<&Method> {
        if name.is_empty() {
            return None;
        }
        let (key, handler) = self.resolve(name)?;
        *name = key;
        Some(handler)
    }

    /// Calls the registered callback for `ctx.msg_meta().method` synchronously.
    ///
    /// Generated callbacks schedule handler execution with admission control,
    /// deadline checks and panic containment. Custom callbacks supply their own
    /// policies; their returned errors are discarded here. An unknown method
    /// receives a best-effort [`ErrorKind::InvalidArgument`] response.
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn dispatch(&self, mut ctx: Context, payload: Payload) {
        let method = self.resolve_owned(&mut ctx.msg_meta.method);
        Self::dispatch_resolved(method, ctx, payload);
    }

    pub(super) fn dispatch_resolved(method: Option<&Method>, ctx: Context, payload: Payload) {
        if let Some(method) = method {
            let _ = (method.func)(ctx, payload);
        } else {
            #[cfg(feature = "metrics")]
            {
                let start = Instant::now();
                ctx.state.metrics.server_method("_OTHER").record_unadmitted(
                    ctx.metric_transport(),
                    start,
                    CallStatus::MethodNotFound,
                );
            }
            // Keep a deferred error small even for a very long method name.
            let message = format!("method not found: {:.256}", ctx.msg_meta.method);
            tracing::debug!("{message}");
            ctx.reject(Error::new(ErrorKind::InvalidArgument, message));
        }
    }
}

impl<M> std::fmt::Debug for Router<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Router")
            .field("methods", &self.method_names().collect::<Vec<_>>())
            .field("generator", &())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use schemars::JsonSchema;
    use serde::{Deserialize, Serialize};

    #[cfg(feature = "rdma")]
    use crate::{ListenMode, Server, SocketPoolConfig};

    #[derive(Serialize, Deserialize, JsonSchema)]
    struct DummyReq {
        value: String,
    }

    #[derive(Serialize, Deserialize, JsonSchema)]
    struct DummyRsp {
        result: u64,
    }

    fn noop_func(_ctx: Context, _payload: Payload) -> Result<()> {
        Ok(())
    }

    #[test]
    fn test_router_default_has_exact_builtin_methods() {
        let mut router = Router::default();
        router.build_open_api().unwrap();
        let mut all_names: Vec<_> = router.method_names().collect();
        all_names.sort_unstable();
        let mut expected = vec![
            "MemoryService/read_inline",
            "MemoryService/read_into_target",
            "MemoryService/validate_read_source",
            "SchemaService/openapi",
        ];
        #[cfg(feature = "rdma")]
        expected.extend([
            "RdmaService/cancel_connection",
            "RdmaService/discover",
            "RdmaService/prepare_connection",
            "RdmaService/probe",
            "RdmaService/read_regions",
            "RdmaService/acquire_read_credit",
            "RdmaService/retire_path",
            "RdmaService/drain_path",
            "RdmaService/check_path",
            "RdmaService/activate_path",
        ]);
        expected.sort_unstable();
        assert_eq!(all_names, expected);
        let mut schemas: Vec<_> = router.method_schemas().map(|(name, _)| name).collect();
        schemas.sort_unstable();
        assert_eq!(schemas, expected);
        assert_eq!(router.openapi.paths.paths.len(), expected.len());
        for name in expected {
            assert!(router.has_method(name));
            assert!(MethodName::is_static(&router.resolve(name).unwrap().0));
            assert!(router.openapi.paths.paths.contains_key(&format!("/{name}")));
        }

        let document = serde_json::to_value(&router.openapi).unwrap();
        assert_resolved_references(&document, &document);
    }

    fn assert_resolved_references(value: &serde_json::Value, document: &serde_json::Value) {
        match value {
            serde_json::Value::Object(object) => {
                if let Some(reference) = object.get("$ref").and_then(serde_json::Value::as_str) {
                    let pointer = reference.strip_prefix('#').expect("local schema reference");
                    assert!(
                        document.pointer(pointer).is_some(),
                        "unresolved {reference}"
                    );
                }
                for value in object.values() {
                    assert_resolved_references(value, document);
                }
            }
            serde_json::Value::Array(values) => {
                for value in values {
                    assert_resolved_references(value, document);
                }
            }
            _ => {}
        }
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn test_builtin_rdma_probe_over_http_requires_rdma_connection() {
        let config = SocketPoolConfig {
            listen_mode: ListenMode::UNIFIED,
            rdma: None,
            ..Default::default()
        };
        let server = Server::create(Router::default(), &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        assert!(
            server
                .state()
                .router
                .openapi
                .paths
                .paths
                .contains_key("/RdmaService/probe")
        );
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("http://{address}/RdmaService/probe"))
            .json(&7u64)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let error = response
            .json::<Result<serde_json::Value>>()
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(
            error
                .to_string()
                .contains("requires an established RDMA connection")
        );
        server.stop();
        server.join().await;
    }

    #[test]
    fn test_add_method_and_method_names() {
        let mut router = Router::default();
        let initial_count = router.method_names().count();

        router.add_method::<DummyReq, DummyRsp>("TestSvc/do_thing", Box::new(noop_func));

        let new_count = router.method_names().count();
        assert_eq!(new_count, initial_count + 1);
        assert!(router.method_names().any(|n| n == "TestSvc/do_thing"));
        assert!(router.has_method("TestSvc/do_thing"));
        assert!(!router.has_method("TestSvc/missing"));
    }

    #[test]
    fn test_build_open_api_populates_paths() {
        let mut router = Router::default();
        router.add_method::<DummyReq, DummyRsp>("MySvc/my_op", Box::new(noop_func));
        router.build_open_api().unwrap();

        let openapi = &router.openapi;
        assert_eq!(openapi.openapi, "3.0.0");
        // Paths should include the registered method.
        let path_keys: Vec<_> = openapi.paths.paths.keys().collect();
        assert!(
            path_keys.iter().any(|k| k.contains("MySvc/my_op")),
            "expected MySvc/my_op in OpenAPI paths, got: {:?}",
            path_keys
        );

        let first = serde_json::to_value(&router.openapi).unwrap();
        router.build_open_api().unwrap();
        let second = serde_json::to_value(&router.openapi).unwrap();
        assert_eq!(second, first, "OpenAPI generation should be idempotent");
    }

    #[test]
    fn test_build_open_api_error_preserves_previous_document() {
        struct Unsupported;

        impl JsonSchema for Unsupported {
            fn schema_name() -> std::borrow::Cow<'static, str> {
                "Unsupported".into()
            }

            fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
                schemars::json_schema!({"properties": 42})
            }
        }

        let mut router = Router::default();
        router.build_open_api().unwrap();
        let previous = serde_json::to_value(&router.openapi).unwrap();
        router.add_method::<Unsupported, ()>("Unsupported/run", Box::new(noop_func));

        let error = router.build_open_api().unwrap_err();
        assert_eq!(error.kind, ErrorKind::SerdeJsonError);
        assert_eq!(serde_json::to_value(&router.openapi).unwrap(), previous);
    }

    #[test]
    #[should_panic(expected = "RPC method `Duplicate/run` is already registered")]
    fn test_duplicate_wire_name_is_rejected() {
        let mut router = Router::default();
        router.add_method::<DummyReq, DummyRsp>("Duplicate/run", Box::new(noop_func));
        router.add_method::<DummyReq, DummyRsp>("Duplicate/run", Box::new(noop_func));
    }

    #[test]
    #[should_panic(expected = "must have the form `Service/method`")]
    fn test_invalid_wire_method_name_is_rejected() {
        let mut router = Router::default();
        router.add_method::<DummyReq, DummyRsp>("missing_separator", Box::new(noop_func));
    }

    #[test]
    fn service_names_are_literal_url_segments() {
        for service in [
            "", ".", "..", " A", "A B", "A/B", "A?B", "A#B", "A%20B", "Écho",
        ] {
            let result = std::panic::catch_unwind(|| {
                Router::default()
                    .add_method::<(), ()>(format!("{service}/ping"), Box::new(noop_func));
            });
            assert!(result.is_err(), "accepted {service:?}");
        }

        let mut router = Router::default();
        for name in ["2Control.v1-beta_3~/ping", "123/调用", ".../do_work"] {
            router.add_method::<(), ()>(name, Box::new(noop_func));
            assert!(router.has_method(name));
        }
    }

    #[test]
    fn test_router_debug_format() {
        let router = Router::default();
        let debug = format!("{:?}", router);
        assert!(debug.contains("Router"));
    }

    #[tokio::test]
    async fn test_dispatch_found_method_calls_func() {
        use crate::{Endpoint, SocketPoolConfig};
        let mut router = Router::default();
        router.add_method::<DummyReq, DummyRsp>("TestSvc/noop", Box::new(noop_func));

        // Build a context so dispatch has something to work with.
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let mut ctx =
            ctx.with_endpoint(Endpoint::tcp(["127.0.0.1:9999".parse().unwrap()]).unwrap());
        ctx.msg_meta.method = "TestSvc/noop".into();

        // dispatch() calls the func synchronously when the method is found.
        router.dispatch(ctx, Payload::empty());
    }

    #[tokio::test]
    async fn unknown_method_replies_immediately_on_a_writable_stream() {
        use crate::{
            MsgMeta, PayloadFormat, ReplyKind, Socket, SocketPoolConfig, sockets::test_util::Sent,
            tcp::TcpSocket,
        };
        use ruapc_wire::frame::{HEADER_LEN, encode};
        let base = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let socket = Socket::TCP(TcpSocket::new(tx));
        let meta = MsgMeta::request("UnknownSvc/missing".into(), 42, PayloadFormat::MessagePack)
            .with_timeout_ms(30_000);
        let body = encode(&meta, &()).unwrap().slice(HEADER_LEN..);
        base.state.handle_frame(&socket, body).unwrap();
        assert!(!base.state.router.has_method(&meta.method));
        let msg = Sent::decode(rx.try_recv().unwrap()).message();
        assert_eq!(
            msg.meta,
            MsgMeta::response(42, PayloadFormat::MessagePack, ReplyKind::FrameworkError)
        );
        let result: Result<()> = msg.payload.deserialize(&msg.meta).unwrap();
        assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidArgument);
    }
}
