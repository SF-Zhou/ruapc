#![forbid(unsafe_code)]
// `#[service]` request types must be owned deserializable types behind a
// reference (`&String`), so `&str` is not an option here.
#![allow(clippy::ptr_arg)]

use std::{str::FromStr, sync::Arc};

use ruapc::rdma::RdmaConnDirection;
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

/// End-to-end NIC awareness: after an RDMA call, both sides report the
/// connection with its full path and per-device connection counters.
#[tokio::test]
async fn test_rdma_path_report() {
    let _ = tracing_subscriber::fmt().try_init();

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
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    let rsp = client.hello(&ctx, &"ruapc".to_string()).await.unwrap();
    assert_eq!(rsp, "hello ruapc!");

    // Client side: at least one healthy outbound path towards the server.
    let report = ctx.state.rdma_path_report().await.unwrap();
    let outbound: Vec<_> = report
        .paths
        .iter()
        .filter(|p| p.direction == RdmaConnDirection::Outbound)
        .collect();
    assert!(!outbound.is_empty());
    let path = &outbound[0].path;
    assert_eq!(
        outbound[0].peer,
        Some(Endpoint::rdma(Transport::TCP, [addr]).unwrap()),
    );
    assert!(outbound[0].healthy);
    assert!(!path.local.device.is_empty());
    assert!(!path.remote.device.is_empty());
    // The local NIC's live connection counter accounts this connection.
    let load = report
        .devices
        .iter()
        .find(|d| d.device == path.local.device)
        .unwrap();
    assert!(load.connections >= 1);
    assert_eq!(load.read_wr_limit, 32);
    assert_eq!(load.read_wrs_in_use, 0);
    assert_eq!(load.remote_write_limit, 32);
    assert_eq!(load.remote_writes_in_use, 0);
    assert_eq!(load.peer_read_limit, 0);
    assert_eq!(load.peer_reads_in_use, 0);
    assert!(load.read_bytes_per_sec_limit.is_some_and(|rate| rate > 0));

    // Server side: the mirrored inbound path, including the client's
    // device name (carried in the connect request).
    let server_report = server.state().rdma_path_report().await.unwrap();
    let inbound = server_report
        .paths
        .iter()
        .find(|p| {
            p.direction == RdmaConnDirection::Inbound
                && p.path.local.device == path.remote.device
                && p.path.remote.device == path.local.device
        })
        .unwrap();
    assert_eq!(inbound.peer, None);
    assert_eq!(inbound.path.local.device, path.remote.device);
    assert_eq!(inbound.path.remote.device, path.local.device);

    server.stop();
    tokio::time::timeout(std::time::Duration::from_secs(30), server.join())
        .await
        .unwrap();
}
