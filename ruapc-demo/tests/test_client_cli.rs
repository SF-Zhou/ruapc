use std::{process::Output, sync::Arc};

use ruapc::{BufferReply, Context, Result, Router, Server};
use ruapc_demo::test_support::{TEST_TIMEOUT, TestServer, config};
use ruapc_demo::{EchoService, MemBenchService, ReadCrcReq, Request, WriteCrcReq};
use tokio::{process::Command, time::timeout};

async fn client(args: &[&str]) -> Output {
    client_with_log(args, "off").await
}

async fn client_with_log(args: &[&str], level: &str) -> Output {
    timeout(
        TEST_TIMEOUT,
        Command::new(env!("CARGO_BIN_EXE_client"))
            .args(args)
            .args(["--worker-threads", "2"])
            .env("RUST_LOG", level)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("client command timed out")
    .expect("client should start")
}

async fn rejects(args: &[&str], message: &str) {
    let output = client(args).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "command unexpectedly succeeded: {args:?}"
    );
    assert!(stderr.contains(message), "{args:?}: {stderr}");
}

#[tokio::test]
async fn binaries_report_demo_and_linked_core_features_separately() {
    for binary in [env!("CARGO_BIN_EXE_client"), env!("CARGO_BIN_EXE_server")] {
        let output = timeout(
            TEST_TIMEOUT,
            Command::new(binary)
                .arg("--build-features")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(output.status.success(), "{binary}: {output:?}");
        let report = String::from_utf8(output.stdout).unwrap();
        let core: Vec<_> = report
            .lines()
            .filter_map(|s| s.strip_prefix("ruapc/"))
            .collect();
        assert_eq!(core, ruapc::BUILD_FEATURES);
        assert_eq!(
            report.lines().any(|s| s == "ruapc-demo/rdma"),
            cfg!(feature = "rdma")
        );
        assert_eq!(
            report.lines().any(|s| s == "ruapc-demo/metrics"),
            cfg!(feature = "metrics")
        );
    }
}

#[tokio::test]
async fn client_runs_individual_calls_and_load_modes() {
    let server = TestServer::start(env!("CARGO_BIN_EXE_server"), "").await;
    let endpoint = format!("tcp://{}", server.addr);
    for rpc in ["echo", "read", "write", "write-lent"] {
        let output = client(&[&endpoint, "--rpc", rpc, "--buffer-size", "4097"]).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    for (rpc, mode) in [("read", "--stress"), ("write", "--bench")] {
        let output = client(&[
            &endpoint,
            "--rpc",
            rpc,
            mode,
            "--secs",
            "1",
            "--warmup-secs",
            "0",
            "--coroutines",
            "2",
            "--buffer-size",
            "4097",
        ])
        .await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    server.stop().await;
}

#[tokio::test]
async fn paced_client_accounts_for_all_measured_arrivals() {
    let server = TestServer::start(env!("CARGO_BIN_EXE_server"), "").await;
    let output = client_with_log(
        &[
            &format!("tcp://{}", server.addr),
            "--bench",
            "--coroutines=4",
            "--secs=2",
            "--warmup-secs=1",
            "--offered-rps=1000",
        ],
        "info",
    )
    .await;
    server.stop().await;
    let log = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{log}");
    let count = |prefix: &str| -> u64 {
        log.split_once(prefix)
            .unwrap()
            .1
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    let ok = count("requests: ");
    assert!(ok > 0 && log.contains("0 fails"), "{log}");
    assert_eq!(ok + count("arrivals: 1000 offered, "), 1000);
    assert!(log.contains("dispatch delay p99_us="));
}

#[tokio::test]
async fn client_accepts_one_address_group_and_rejects_multiple_schemes() {
    let server = TestServer::start(env!("CARGO_BIN_EXE_server"), "").await;
    let unavailable = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = unavailable.local_addr().unwrap();
    drop(unavailable);
    for transport in ["tcp", "ws", "http"] {
        let endpoint = format!("{transport}://{dead},{},{}", server.addr, server.addr);
        let output = client(&[&endpoint, "--rpc", "read", "--buffer-size", "4097"]).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let endpoint = format!("tcp://{}", server.addr);
    rejects(
        &[&format!("{endpoint},ws://{}", server.addr)],
        "invalid value",
    )
    .await;
    rejects(&[&endpoint, &endpoint], "unexpected argument").await;
    server.stop().await;
}

#[tokio::test]
async fn client_reports_argument_connection_and_preparation_errors() {
    for (flags, message) in [
        (vec!["--secs", "0"], "--secs"),
        (vec!["--coroutines", "0"], "--coroutines"),
        (vec!["--offered-rps", "1"], "--bench"),
        (vec!["--bench", "--offered-rps", "0"], "--offered-rps"),
        (
            vec![
                "--bench",
                "--offered-rps",
                "2",
                "--secs",
                "18446744073709551615",
            ],
            "offered request count",
        ),
        (vec!["--bench", "--stress"], "cannot be used"),
        (vec!["--bench", "--secs", "3"], "--secs must"),
        (vec!["--buffer-size", "67108865"], "--buffer-size"),
    ] {
        rejects(&flags, message).await;
    }
    // Logging is disabled by client(); calls must still execute and fail.
    rejects(&["tcp://127.0.0.1:0"], "TcpConnectFailed").await;
    // One worker fills the pool and waits at the barrier; the other's
    // preparation must fail and abort the run before its default 60 seconds.
    rejects(
        &[
            "tcp://127.0.0.1:0",
            "--bench",
            "--rpc",
            "read",
            "--pool-mem-mb",
            "64",
            "--buffer-size",
            "67108864",
            "--coroutines",
            "2",
        ],
        "InvalidArgument",
    )
    .await;
}

// Another workspace member can enable ruapc/rdma without enabling it here.
#[cfg(not(feature = "rdma"))]
#[tokio::test]
async fn client_requires_the_demo_feature_for_direct_rdma() {
    rejects(&["tcp+rdma://127.0.0.1:0"], "RDMA endpoint requires").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn client_routes_rdma_to_the_configured_manager() {
    rejects(&["--pool-preallocate"], "--rdma-manager-sock").await;
    let path = std::env::temp_dir().join(format!("ruapc-demo-{}.sock", std::process::id()));
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let args = [
        "tcp+rdma://127.0.0.1:0",
        "--rdma-manager-sock",
        path.to_str().unwrap(),
        "--pool-preallocate",
    ];
    // Catch the attempted manager handshake without opening an RDMA device.
    let (output, accepted) = tokio::join!(
        client(&args),
        timeout(TEST_TIMEOUT, async {
            drop(listener.accept().await.unwrap());
        })
    );
    std::fs::remove_file(path).unwrap();
    accepted.expect("client should contact the manager");
    assert!(!output.status.success(), "manager closed during setup");
}

struct CorruptService;

impl EchoService for CorruptService {
    async fn echo(&self, _: &Context, _: &Request) -> Result<String> {
        Ok("incorrect echo".into())
    }
}

impl MemBenchService for CorruptService {
    async fn read_crc(&self, _: &Context, _: &ReadCrcReq) -> Result<u32> {
        Ok(1)
    }
    async fn write_crc(&self, ctx: &Context, _: &WriteCrcReq) -> Result<BufferReply<u32>> {
        Ok(ctx.sent_nothing().into_reply(1))
    }
}

#[tokio::test]
async fn client_rejects_incorrect_echo_and_crc() {
    let mut router = Router::default();
    EchoService::ruapc_export(Arc::new(CorruptService), &mut router);
    MemBenchService::ruapc_export(Arc::new(CorruptService), &mut router);
    let server = Server::create(router, &config("")).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let endpoint = format!("tcp://{addr}");
    for (rpc, message) in [
        ("echo", "echo response"),
        ("read", "crc32c mismatch"),
        ("write", "crc32c mismatch"),
        ("write-lent", "crc32c mismatch"),
    ] {
        // Empty read/write spaces have CRC32C zero; the service returns one.
        rejects(
            &[
                &endpoint,
                "--rpc",
                rpc,
                "--stress",
                "--secs",
                "1",
                "--coroutines",
                "1",
                "--buffer-size",
                "0",
            ],
            message,
        )
        .await;
    }
    server.stop();
    timeout(TEST_TIMEOUT, server.join())
        .await
        .expect("fake server should stop");
}
