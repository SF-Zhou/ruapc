//! Discovery follows the selected RPC connection in both directions.

#![forbid(unsafe_code)]

use std::sync::Arc;

use ruapc::{
    Call, Client, Context, Endpoint, ErrorKind, ListenMode, Metadata, Router, Server,
    SocketPoolConfig, call_json, fetch_openapi,
};
use serde_json::Value;

#[ruapc::service]
trait Inspect {
    async fn peer_schema(&self, ctx: &Context, _: &()) -> ruapc::Result<String>;
}

impl Inspect for () {
    async fn peer_schema(&self, ctx: &Context, _: &()) -> ruapc::Result<String> {
        fetch_openapi(&Client::default(), ctx).await
    }
}

async fn check_discovery(
    scheme: &str,
    server_config: &SocketPoolConfig,
    client_config: &SocketPoolConfig,
) {
    let mut router = Router::default();
    Arc::new(()).ruapc_export(&mut router);
    let server = Server::create(router, server_config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let endpoint: Endpoint = format!("{scheme}://{addr}").parse().unwrap();
    // Distinct callback names make a daemon's or another client's document detectable.
    let make_client = |method: &'static str| {
        let mut router = Router::default();
        router.add_method::<(), ruapc::Result<()>>(method, Box::new(|_, _| Ok(())));
        Context::create_with_router(router, client_config)
            .unwrap()
            .with_endpoint(endpoint.clone())
    };
    let ctx = make_client("First/callback");
    let client = Client::default();

    let json = fetch_openapi(&client, &ctx).await.unwrap();
    let schema: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(
        schema,
        serde_json::to_value(&server.state().router.openapi).unwrap()
    );
    for path in [
        "/Inspect/peer_schema",
        "/MemoryService/read_inline",
        "/SchemaService/openapi",
    ] {
        assert!(schema["paths"][path]["post"].is_object(), "{path}");
    }

    let reply = call_json(&client, &ctx, "SchemaService/openapi", &Value::Null)
        .await
        .unwrap();
    assert!(reply.is_ok(), "{reply:?}");
    let raw = serde_json::from_str::<ruapc::Result<String>>(&reply.body)
        .unwrap()
        .unwrap();
    assert_eq!(json, raw);

    async fn require_scope(call: &mut Call<'_>) -> ruapc::Result<()> {
        assert_eq!(call.method(), "SchemaService/openapi");
        // Consume the local scope so the next call needs a fresh snapshot.
        let scope = call.outgoing_metadata_mut().unwrap().remove("scope");
        if scope.as_deref() != Some(b"schema") {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    let guarded = Client::default().with_middleware(require_scope);
    let mut fields = Metadata::new();
    fields.insert("scope", "schema").unwrap();
    let request = guarded.with_metadata(fields);
    assert_eq!(fetch_openapi(&request, &ctx).await.unwrap(), json);
    assert_eq!(
        fetch_openapi(&guarded, &ctx).await.unwrap_err().kind,
        ErrorKind::PermissionDenied
    );
    assert_eq!(fetch_openapi(request, &ctx).await.unwrap(), json);

    // Through ruapcd both SDK contexts share a daemon and the same remote peer.
    let other = make_client("Second/callback");
    let check_peer = async |ctx: &Context, path: &str| {
        let peer = client.peer_schema(ctx, &()).await.unwrap();
        let peer: Value = serde_json::from_str(&peer).unwrap();
        assert!(peer["paths"][path]["post"].is_object(), "missing {path}");
        assert_eq!(
            peer,
            serde_json::to_value(&ctx.state.router.openapi).unwrap()
        );
    };
    tokio::join!(
        check_peer(&ctx, "/First/callback"),
        check_peer(&other, "/Second/callback")
    );

    server.stop();
    server.join().await;
}

#[tokio::test]
async fn discovery_on_each_stream_listener() {
    for (listen_mode, scheme) in [
        (ListenMode::TCP, "tcp"),
        (ListenMode::WS, "ws"),
        (ListenMode::HTTP, "http"),
    ] {
        let config = SocketPoolConfig {
            listen_mode,
            http_base_path: "/api/v1/".into(),
            ..SocketPoolConfig::stream_only()
        };
        check_discovery(scheme, &config, &config).await;
    }
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn discovery_over_rdma() {
    let config = SocketPoolConfig::default();
    check_discovery("tcp+rdma", &config, &config).await;
}

#[cfg(all(feature = "rdma", target_os = "linux"))]
#[tokio::test]
async fn discovery_through_ruapcd() {
    use ruapc::managed::test_utils::{Daemon, config};

    let config = config();
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    check_discovery("tcp+rdma", &config, &daemon.client_config()).await;
}
