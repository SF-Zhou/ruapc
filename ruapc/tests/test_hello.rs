#![forbid(unsafe_code)]
// `#[service]` request types must be owned deserializable types behind a
// reference (`&String`), so `&str` is not an option here.
#![allow(clippy::ptr_arg)]

use std::{str::FromStr, sync::Arc};

use ruapc::{Endpoint, ListenMode, SocketPoolConfig, Transport};

#[ruapc::service]
trait Foo {
    async fn hello(&self, _: &ruapc::Context, req: &String) -> ruapc::Result<String>;
}

struct FooImpl;

impl Foo for FooImpl {
    async fn hello(&self, _: &ruapc::Context, req: &String) -> ruapc::Result<String> {
        Ok(format!("hello {}!", req))
    }
}

#[tokio::test]
async fn test_hello() {
    tracing_subscriber::fmt().init();

    for scheme in [
        "tcp",
        "ws",
        "http",
        #[cfg(feature = "rdma")]
        "tcp+rdma",
    ] {
        let foo = Arc::new(FooImpl);
        let mut router = ruapc::Router::default();
        foo.ruapc_export(&mut router);

        let config = SocketPoolConfig {
            listen_mode: ListenMode::UNIFIED,
            ..Default::default()
        };
        let server = ruapc::Server::create(router, &config).unwrap();
        let addr = std::net::SocketAddr::from_str("0.0.0.0:0").unwrap();
        let addr = server.listen(addr).await.unwrap();

        let client = ruapc::Client::default();
        let ctx = ruapc::Context::create(&config)
            .unwrap()
            .with_endpoint(format!("{scheme}://{addr}").parse().unwrap());
        let rsp = client.hello(&ctx, &"ruapc".to_string()).await.unwrap();
        assert_eq!(rsp, "hello ruapc!");

        server.stop();
        tokio::time::timeout(std::time::Duration::from_secs(30), server.join())
            .await
            .unwrap();

        client.hello(&ctx, &"ruapc".to_string()).await.unwrap_err();
    }
}

#[tokio::test]
async fn dynamic_json_and_typed_messagepack_share_a_stream_client() {
    use ruapc::{Client, Context, ErrorKind, JsonMethod, Router, Server, call_json};

    let mut router = Router::default();
    Arc::new(FooImpl).ruapc_export(&mut router);
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..SocketPoolConfig::stream_only()
    };
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let client = Client::default();
    let ctx = Context::create(&config).unwrap();
    let hello = JsonMethod::new("Foo/hello").unwrap();
    assert_eq!(hello.as_str(), "Foo/hello");
    assert_eq!(
        JsonMethod::new("Foo").unwrap_err().kind,
        ErrorKind::InvalidArgument
    );
    for scheme in ["tcp", "ws", "http"] {
        let ctx = ctx.with_endpoint(format!("{scheme}://{addr}").parse().unwrap());
        let reply = call_json(&client, &ctx, "Foo/hello", &serde_json::json!("world"))
            .await
            .unwrap();
        assert!(reply.is_ok());
        assert_eq!(reply.body, r#"{"Ok":"hello world!"}"#);
        let repeated = hello
            .call(&client, &ctx, &serde_json::json!("world"))
            .await
            .unwrap();
        assert!(repeated.is_ok());
        assert_eq!(repeated.body, reply.body);
        // An owned Rust string is a JSON string even when it looks like an object.
        let text = r#"{"id":42}"#.to_owned();
        let reply = call_json(&client, &ctx, "Foo/hello", &text).await.unwrap();
        assert_eq!(
            serde_json::from_str::<ruapc::Result<String>>(&reply.body)
                .unwrap()
                .unwrap(),
            format!("hello {text}!")
        );
        let missing = call_json(&client, &ctx, "Foo/missing", &serde_json::Value::Null)
            .await
            .unwrap();
        assert!(!missing.is_ok());
        let error = serde_json::from_str::<ruapc::Result<()>>(&missing.body)
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(client.use_msgpack);
        assert_eq!(
            client.hello(&ctx, &"typed".into()).await.unwrap(),
            "hello typed!"
        );
    }
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn test_http() {
    let foo = Arc::new(FooImpl);
    let mut router = ruapc::Router::default();
    foo.ruapc_export(&mut router);

    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let server = ruapc::Server::create(router, &config).unwrap();
    let addr = std::net::SocketAddr::from_str("0.0.0.0:0").unwrap();
    let addr = server.listen(addr).await.unwrap();

    // The test server is local; ignore ambient proxy configuration.
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let req = client
        .post(format!("http://{}/Foo/hello", addr))
        .json(&"ruapc")
        .build()
        .unwrap();
    let rsp = client
        .execute(req)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<ruapc::Result<String>>()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rsp, "hello ruapc!");

    server.stop();
    server.join().await;
}

#[tokio::test]
async fn test_typed_http_with_base_path() {
    let foo = Arc::new(FooImpl);
    let mut router = ruapc::Router::default();
    foo.ruapc_export(&mut router);

    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        http_base_path: "/rpc".to_string(),
        ..Default::default()
    };
    let server = ruapc::Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();

    let client = ruapc::Client::default();
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::new(Transport::HTTP, [addr]).unwrap());
    let rsp = client.hello(&ctx, &"ruapc".to_string()).await.unwrap();
    assert_eq!(rsp, "hello ruapc!");

    server.stop();
    server.join().await;
}

/// Drives many concurrent requests over one RDMA connection so the small send
/// window overflows: exercises the pending-send path and opportunistic
/// aggregation, and validates every response.
#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_concurrent() {
    let foo = Arc::new(FooImpl);
    let mut router = ruapc::Router::default();
    foo.ruapc_export(&mut router);

    let mut config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let rdma = config.rdma.as_mut().unwrap();
    rdma.peers.connections_per_remote_nic = 0;
    rdma.peers.preconnect_max_per_peer = 1;
    let server = ruapc::Server::create(router, &config).unwrap();
    let addr = std::net::SocketAddr::from_str("0.0.0.0:0").unwrap();
    let addr = server.listen(addr).await.unwrap();

    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    let mut tasks = Vec::new();
    for task_id in 0..128 {
        let ctx = ctx.clone();
        tasks.push(tokio::spawn(async move {
            let client = ruapc::Client::default();
            for round in 0..8 {
                let name = format!("task{task_id}-round{round}");
                let rsp = client.hello(&ctx, &name).await.unwrap();
                assert_eq!(rsp, format!("hello {name}!"));
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    server.stop();
    tokio::time::timeout(std::time::Duration::from_secs(30), server.join())
        .await
        .unwrap();
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma() {
    use ruapc::Result;

    let foo = Arc::new(FooImpl);
    let mut router = ruapc::Router::default();
    foo.ruapc_export(&mut router);

    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let server = ruapc::Server::create(router, &config).unwrap();
    let addr = std::net::SocketAddr::from_str("0.0.0.0:0").unwrap();
    let addr = server.listen(addr).await.unwrap();

    let client = ruapc::Client::default();

    let mut ctx = ruapc::Context::create(&config).unwrap();
    client.hello(&ctx, &"ruapc".to_string()).await.unwrap_err();
    ctx.send_rsp(Result::Ok(())).await;

    let ctx = ctx.with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    for _ in 0..256 {
        let rsp = client.hello(&ctx, &"ruapc".to_string()).await.unwrap();
        assert_eq!(rsp, "hello ruapc!");
    }

    server.stop();
    tokio::time::timeout(std::time::Duration::from_secs(30), server.join())
        .await
        .unwrap();

    client.hello(&ctx, &"ruapc".to_string()).await.unwrap_err();
}
