//! Exercise fail-stop behavior in a subprocess. Only the fixture daemon is stopped.
#![cfg(all(target_os = "linux", feature = "rdma"))]
#![forbid(unsafe_code)]

use std::{
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};

use ruapc::{
    managed::test_utils::{Daemon, config},
    *,
};
use rustix::process::{Pid, Signal, kill_process};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};

const BYTES: usize = 128 * 1024;

#[service]
trait TestDownload {
    async fn download(&self, ctx: &Context, req: &()) -> Result<String>;
}

struct Service;

impl TestDownload for Service {
    async fn download(&self, _: &Context, _: &()) -> Result<String> {
        // Larger than the 16 KiB SEND limit, so the daemon must use READ.
        Ok("Z".repeat(BYTES))
    }
}

const SOCKET: &str = "RUAPC_TEST_WATCHDOG_SOCK";
const ADDRESS: &str = "RUAPC_TEST_WATCHDOG_ADDRESS";

#[tokio::test]
async fn suspended_manager_exits_the_sdk_but_slow_reads_do_not() {
    if let Some(socket) = std::env::var_os(SOCKET) {
        let addr = std::env::var(ADDRESS).unwrap().parse().unwrap();
        let ctx = Context::create(&SocketPoolConfig {
            rdma_manager_sock: Some(socket.into()),
            ..Default::default()
        })
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
        let client = Client {
            timeout: Duration::from_secs(10),
            ..Default::default()
        };
        let start = Instant::now();
        for _ in 0..2 {
            assert_eq!(client.download(&ctx, &()).await.unwrap(), "Z".repeat(BYTES));
        }
        // The daemon's second READ waits for bandwidth across multiple
        // watchdog intervals, while its local workers remain responsive.
        assert!(start.elapsed() >= Duration::from_millis(1500));
        // A blocked logger must not prevent the watchdog from terminating
        // the process. Hold stderr on a different thread from the monitor.
        let _stderr = std::io::stderr().lock();
        println!("watchdog SDK ready");
        // The SDK runtime itself might be blocked on synchronous growth.
        // Park its only thread. An async timer here could not fire.
        std::thread::sleep(Duration::from_secs(15));
        panic!("SDK survived a suspended daemon");
    }

    let config = config();
    let mut router = Router::default();
    Arc::new(Service).ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let mut daemon_config = config;
    daemon_config.rdma_manager_watchdog_ms = 750;
    daemon_config.rdma_manager_lanes = 3;
    daemon_config.rdma_manager_workers = 2;
    let read = &mut daemon_config.rdma.as_mut().unwrap().remote_memory;
    // Leave room for path verification READs. The first transfer consumes
    // the burst and the second must wait about two seconds at 64 KiB/s.
    let speed = server.state().rdma_devices[0]
        .info()
        .ports
        .iter()
        .filter(|p| p.is_usable())
        .filter_map(|p| p.bandwidth_bps())
        .max()
        .unwrap();
    read.bandwidth_limit_ratio = (BYTES * 8 / 2) as f64 / speed as f64;
    read.bandwidth_limit_max_wait_ms = 5000;
    let mut daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &daemon_config).await;
    let mut sdk = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "suspended_manager_exits_the_sdk_but_slow_reads_do_not",
            "--nocapture",
        ])
        .env(SOCKET, &daemon.sock)
        .env(ADDRESS, addr.to_string())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(sdk.stdout.take().unwrap()).lines();
    timeout(Duration::from_secs(20), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.contains("watchdog SDK ready") {
                return;
            }
        }
        panic!("SDK exited while the daemon was healthy");
    })
    .await
    .unwrap();
    // Even an idle SDK with a parked runtime must survive several intervals.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert!(sdk.try_wait().unwrap().is_none());
    kill_process(Pid::from_child(&daemon.child), Signal::STOP).unwrap();
    let status = timeout(Duration::from_secs(5), sdk.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(70));
    // Both the process and its lane sockets remained alive.
    assert!(daemon.child.try_wait().unwrap().is_none());
    drop(daemon);
    server.stop();
    timeout(Duration::from_secs(10), server.join())
        .await
        .unwrap();
}
