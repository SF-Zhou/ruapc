use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use ruapc::{
    Call, Client, Context, ErrorKind, JsonMethod, ListenMode, Metadata, Middleware, Next, Outcome,
    Propagate, Result, Router, Server, Side, SocketPoolConfig, call_json, fetch_openapi,
};

const TRACE: &[u8] = b"\0trace\xff";

// Local values do not need Clone or Serde implementations.
struct Credentials(&'static str);
struct Principal(String);
struct Checked;

impl Middleware for Credentials {
    async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
        assert_eq!(call.side(), Side::Client);
        assert!(call.msg_meta().is_none());
        assert!(call.metadata().is_empty());
        assert!(call.extensions().is_empty());
        call.outgoing_metadata_mut()
            .unwrap()
            .insert("account", self.0)?;
        call.extensions_mut().insert(Credentials(self.0));
        let result = next.run(call).await;
        assert!(call.outgoing_metadata_mut().is_none());
        assert_eq!(call.metadata().get("trace"), Some(TRACE));
        assert!(call.extensions().contains::<Checked>());
        result
    }
}

async fn check_client(call: &mut Call<'_>) -> Result<()> {
    let account = call.extensions().get::<Credentials>().unwrap().0;
    assert_eq!(call.metadata().get_str("account")?, Some(account));
    assert!(call.context().extensions().is_empty());
    call.outgoing_metadata_mut()
        .unwrap()
        .insert("trace", TRACE)?;
    call.extensions_mut().insert(Checked);
    Ok(())
}

fn client(account: &'static str) -> Client<impl Middleware> {
    Client::default()
        .with_middleware(Credentials(account))
        .with_middleware(check_client)
}

async fn authenticate(call: &mut Call<'_>) -> Result<()> {
    assert_eq!(call.side(), Side::Server);
    assert!(call.extensions().is_empty());
    assert!(call.outgoing_metadata_mut().is_none());
    let meta = call.msg_meta().unwrap();
    assert_ne!(meta.msgid, 0);
    assert_eq!(meta.method.as_str(), call.method());
    assert_eq!(&meta.metadata, call.metadata());
    let account = call
        .metadata()
        .get_str("account")?
        .ok_or(ErrorKind::Unauthenticated)?;
    let principal = Principal(account.to_owned());
    call.extensions_mut().insert(principal);
    Ok(())
}

async fn authorize(call: &mut Call<'_>) -> Result<()> {
    let principal = call.context().extensions().get::<Principal>().unwrap();
    if principal.0 == "blocked" {
        return Err(ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

#[derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct IdentityReply {
    account: String,
    trace: Vec<u8>,
}

impl IdentityReply {
    fn new(account: &str, trace: &[u8]) -> Self {
        Self {
            account: account.to_owned(),
            trace: trace.to_vec(),
        }
    }
}

#[ruapc::service]
trait Identity {
    async fn who(&self, ctx: &Context, callback: &bool) -> Result<IdentityReply>;
}

#[ruapc::service]
trait Audit {
    async fn check(&self, ctx: &Context, req: &()) -> Result<()>;
}

async fn check_reverse(call: &mut Call<'_>) -> Result<()> {
    assert_eq!(call.side(), Side::Client);
    assert!(call.msg_meta().is_none());
    assert!(call.context().metadata().contains_key("account"));
    assert!(call.context().extensions().contains::<Principal>());
    assert!(call.metadata().is_empty());
    assert!(call.extensions().is_empty());
    Ok(())
}

async fn receive_callback(call: &mut Call<'_>) -> Result<()> {
    assert_eq!(call.side(), Side::Server);
    assert_eq!(call.method(), "Audit/check");
    assert!(call.extensions().is_empty());
    call.extensions_mut().insert(Checked);
    Ok(())
}

impl Audit for () {
    async fn check(&self, ctx: &Context, _: &()) -> Result<()> {
        assert_eq!(ctx.metadata().len(), 1);
        assert_eq!(ctx.metadata().get("trace"), Some(TRACE));
        assert!(ctx.extensions().contains::<Checked>());
        Ok(())
    }
}

impl Identity for () {
    async fn who(&self, ctx: &Context, callback: &bool) -> Result<IdentityReply> {
        let account = &ctx.extensions().get::<Principal>().unwrap().0;
        assert_eq!(ctx.metadata().get_str("account")?, Some(account.as_str()));
        if *callback {
            Client::default()
                .with_middleware(check_reverse)
                .with_middleware(Propagate::new(["trace"]))
                .check(ctx, &())
                .await?;
        }
        Ok(IdentityReply::new(
            account,
            ctx.metadata().get("trace").unwrap(),
        ))
    }
}

async fn start(config: &SocketPoolConfig) -> (Server, SocketAddr) {
    let mut router = Router::default();
    Identity::ruapc_export(
        Arc::new(()),
        router
            .with_middleware(authenticate)
            .with_middleware(authorize),
    );
    let server = Server::create(router, config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    (server, addr)
}

#[tokio::test]
async fn concurrent_calls_and_callbacks_have_independent_metadata_and_extensions() {
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let (server, addr) = start(&config).await;
    let mut callbacks = Router::default();
    Audit::ruapc_export(Arc::new(()), callbacks.with_middleware(receive_callback));
    let base = Context::create_with_router(callbacks, &config).unwrap();
    let alice = client("alice");
    let mut bob = client("bob");
    bob.use_msgpack = false;
    for scheme in [
        "tcp",
        "ws",
        "http",
        #[cfg(feature = "rdma")]
        "tcp+rdma",
    ] {
        let ctx = base.with_endpoint(format!("{scheme}://{addr}").parse().unwrap());
        let (a, b) = tokio::join!(alice.who(&ctx, &true), bob.who(&ctx, &false));
        assert_eq!(a.unwrap(), IdentityReply::new("alice", TRACE));
        assert_eq!(b.unwrap(), IdentityReply::new("bob", TRACE));
        let reply = call_json(&alice, &ctx, "Identity/who", &false)
            .await
            .unwrap();
        assert!(reply.is_ok());
        let json: Result<IdentityReply> = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(json.unwrap(), IdentityReply::new("alice", TRACE));
        assert!(ctx.metadata().is_empty());
        assert!(ctx.extensions().is_empty());
    }
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn explicit_fields_are_per_call_and_visible_to_the_first_layer() {
    fn fields(account: &str) -> Metadata {
        let mut metadata = Metadata::new();
        metadata.insert("account", account).unwrap();
        metadata.insert("trace", TRACE).unwrap();
        metadata
    }

    let config = SocketPoolConfig::stream_only();
    let (server, addr) = start(&config).await;
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("tcp://{addr}").parse().unwrap());
    let client = Client::default();
    let alice = client.with_metadata(fields("alice"));
    let (typed, dynamic, plain) = tokio::join!(
        alice.who(&ctx, &false),
        call_json(
            client.with_metadata(fields("bob")),
            &ctx,
            "Identity/who",
            &false
        ),
        client.who(&ctx, &false)
    );
    assert_eq!(typed.unwrap(), IdentityReply::new("alice", TRACE));
    let decoded: Result<IdentityReply> = serde_json::from_str(&dynamic.unwrap().body).unwrap();
    assert_eq!(decoded.unwrap(), IdentityReply::new("bob", TRACE));
    assert_eq!(plain.unwrap_err().kind, ErrorKind::Unauthenticated);

    async fn stamp(call: &mut Call<'_>) -> Result<()> {
        assert_eq!(call.metadata().get_str("account")?, Some("alice"));
        assert_eq!(call.metadata().get("trace"), Some(TRACE));
        call.outgoing_metadata_mut()
            .unwrap()
            .insert("trace", "edited")?;
        Ok(())
    }

    let client = client.with_middleware(stamp);
    let alice = client.with_metadata(fields("alice"));
    let who = JsonMethod::new("Identity/who").unwrap();
    let (typed, dynamic) = tokio::join!(alice.who(&ctx, &false), who.call(&alice, &ctx, &false));
    let expected = IdentityReply::new("alice", b"edited");
    assert_eq!(typed.unwrap(), expected);
    let decoded: Result<IdentityReply> = serde_json::from_str(&dynamic.unwrap().body).unwrap();
    assert_eq!(decoded.unwrap(), expected);
    assert_eq!(alice.who(&ctx, &false).await.unwrap(), expected);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn authentication_and_authorization_rejections_are_distinct() {
    #[cfg(feature = "metrics")]
    let recorder = ruapc::test_utils::TestRecorder::new();
    #[cfg(feature = "metrics")]
    let _recording = metrics::set_default_local_recorder(&recorder);
    let config = SocketPoolConfig::stream_only();
    let (server, addr) = start(&config).await;
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("tcp://{addr}").parse().unwrap());
    assert_eq!(
        Client::default().who(&ctx, &false).await.unwrap_err().kind,
        ErrorKind::Unauthenticated
    );
    assert_eq!(
        client("blocked").who(&ctx, &false).await.unwrap_err().kind,
        ErrorKind::PermissionDenied
    );
    #[cfg(feature = "metrics")]
    {
        use ruapc::test_utils::DebugValue;
        let snapshot = recorder.snapshot();
        for metric in ["ruapc.client.calls.total", "ruapc.server.calls.total"] {
            for status in ["unauthenticated", "permission_denied"] {
                assert!(
                    snapshot.iter().any(|(key, _, _, value)| {
                        key.name() == metric
                            && key
                                .labels()
                                .any(|label| label.key() == "status" && label.value() == status)
                            && matches!(value, DebugValue::Counter(1))
                    }),
                    "missing {metric} for {status}"
                );
            }
        }
    }
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn group_shares_state_across_services_and_skips_discovery() {
    struct ExpectCall(usize);

    impl Audit for ExpectCall {
        async fn check(&self, ctx: &Context, _: &()) -> Result<()> {
            assert_eq!(ctx.extensions().get::<usize>(), Some(&self.0));
            assert_eq!(ctx.extensions().get::<Principal>().unwrap().0, "blocked");
            Ok(())
        }
    }

    // The counter is owned by the layer and cannot be cloned per service.
    let calls = AtomicUsize::new(0);
    let count = move |call: &mut Call<'_>| {
        call.extensions_mut()
            .insert(calls.fetch_add(1, Ordering::Relaxed) + 1);
        std::future::ready(Result::Ok(()))
    };
    let mut router = Router::default();
    let mut group = router.with_middleware(authenticate.then(count));
    Identity::ruapc_export(Arc::new(()), group.with_middleware(authorize));
    Audit::ruapc_export(Arc::new(ExpectCall(2)), &mut group);
    let config = SocketPoolConfig::stream_only();
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("tcp://{addr}").parse().unwrap());

    let anonymous = Client::default();
    fetch_openapi(&anonymous, &ctx).await.unwrap();
    assert_eq!(
        anonymous.check(&ctx, &()).await.unwrap_err().kind,
        ErrorKind::Unauthenticated
    );
    // Only Identity has the additional authorization policy.
    let blocked = client("blocked");
    assert_eq!(
        blocked.who(&ctx, &false).await.unwrap_err().kind,
        ErrorKind::PermissionDenied
    );
    blocked.check(&ctx, &()).await.unwrap();
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn unary_http_imports_only_configured_header_names() {
    struct ExpectedTenant(Option<&'static str>);

    impl Audit for ExpectedTenant {
        async fn check(&self, ctx: &Context, _: &()) -> Result<()> {
            assert_eq!(ctx.metadata().get_str("x-tenant")?, self.0);
            assert_eq!(ctx.metadata().len(), usize::from(self.0.is_some()));
            Ok(())
        }
    }

    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    for (headers, tenant) in [(vec!["x-tenant".into()], Some("west")), (vec![], None)] {
        let config = SocketPoolConfig {
            listen_mode: ListenMode::HTTP,
            http_metadata_headers: headers,
            ..SocketPoolConfig::stream_only()
        };
        let mut router = Router::default();
        Audit::ruapc_export(Arc::new(ExpectedTenant(tenant)), &mut router);
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let response = http
            .post(format!("http://{addr}/Audit/check"))
            .header("X-Tenant", "west")
            .header("Authorization", "Bearer ignored")
            .header("X-RuaPC-Meta-X-Tenant", "ignored")
            .header("X-RuaPC-Meta-Trace", "ignored")
            .json(&())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        response.json::<Result<()>>().await.unwrap().unwrap();
        server.stop();
        server.join().await;
    }
}

#[tokio::test]
async fn root_authentication_covers_unary_and_native_rpcs_including_discovery() {
    const BEARER: &str = "Bearer Test-Token";

    async fn verify_bearer(call: &mut Call<'_>) -> Result<()> {
        if call.metadata().get("authorization") != Some(BEARER.as_bytes()) {
            return Err(ErrorKind::Unauthenticated.into());
        }
        call.extensions_mut().insert(Principal("alice".into()));
        Ok(())
    }

    struct ProtectedAudit;
    impl Audit for ProtectedAudit {
        async fn check(&self, ctx: &Context, _: &()) -> Result<()> {
            assert!(ctx.metadata().get("authorization") == Some(BEARER.as_bytes()));
            assert_eq!(ctx.extensions().get::<Principal>().unwrap().0, "alice");
            Ok(())
        }
    }

    let config = SocketPoolConfig {
        listen_mode: ListenMode::TCP | ListenMode::HTTP,
        ..SocketPoolConfig::stream_only()
    };
    let mut router = Router::new(verify_bearer);
    Audit::ruapc_export(Arc::new(ProtectedAudit), &mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("tcp://{addr}").parse().unwrap());

    // The documentation GET serves the document directly. The unary POST
    // uses the same protected SchemaService registration as native RPC.
    let doc = http
        .get(format!("http://{addr}/openapi.json"))
        .send()
        .await
        .unwrap();
    assert_eq!(doc.status(), 200);
    let doc: serde_json::Value = doc.json().await.unwrap();
    assert!(doc["paths"]["/Audit/check"].is_object());
    let response = http
        .post(format!("http://{addr}/SchemaService/openapi"))
        .json(&())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let discovery = response.json::<Result<String>>().await.unwrap();
    assert_eq!(discovery.unwrap_err().kind, ErrorKind::Unauthenticated);

    let client = Client::default();
    for (credential, expected) in [
        (Some(BEARER), Ok(())),
        (None, Err(ErrorKind::Unauthenticated)),
        (Some("Bearer invalid"), Err(ErrorKind::Unauthenticated)),
    ] {
        let mut request = http.post(format!("http://{addr}/Audit/check")).json(&());
        let mut fields = Metadata::new();
        if let Some(value) = credential {
            request = request.header("Authorization", value);
            fields.insert("authorization", value).unwrap();
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 200);
        let unary = response.json::<Result<()>>().await.unwrap();
        assert_eq!(unary.map_err(|e| e.kind), expected);

        let request = client.with_metadata(fields);
        assert_eq!(request.check(&ctx, &()).await.map_err(|e| e.kind), expected);
        let discovery = fetch_openapi(&request, &ctx).await;
        assert_eq!(discovery.map(|_| ()).map_err(|e| e.kind), expected);
    }
    server.stop();
    server.join().await;
}
