use std::{process::Output, sync::Arc};

use ruapc::{BufferReply, Context, Result, Router, Server};
use ruapc_demo::test_support::{TEST_TIMEOUT, TestServer, config, demo_command};
use ruapc_demo::{EchoService, MemBenchService, ReadCrcReq, Request, WriteCrcReq};
use tokio::time::timeout;

async fn client(args: &[&str]) -> Output {
    client_with_log(args, "off").await
}

async fn client_with_log(args: &[&str], level: &str) -> Output {
    timeout(
        TEST_TIMEOUT,
        demo_command(env!("CARGO_BIN_EXE_client"))
            .args(args)
            .args(["--worker-threads", "2"])
            .env("RUST_LOG", level)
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

#[cfg(all(target_os = "linux", feature = "rdma"))]
#[test]
fn daemon_presets_parse_with_the_expected_memory_and_spin_window() {
    for json in [
        include_str!("../ruapcd-mixed.json"),
        include_str!("../ruapcd-throughput.json"),
    ] {
        let config: ruapc::SocketPoolConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.buffer_pool_memory, 1 << 30);
        assert_eq!(config.rdma.unwrap().polling.poll_spin_us, 50);
    }
}

#[tokio::test]
async fn binaries_report_demo_and_linked_core_features_separately() {
    for binary in [env!("CARGO_BIN_EXE_client"), env!("CARGO_BIN_EXE_server")] {
        let output = timeout(
            TEST_TIMEOUT,
            demo_command(binary).arg("--build-features").output(),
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
        for (name, enabled) in [
            ("jemalloc", cfg!(feature = "jemalloc")),
            ("metrics", cfg!(feature = "metrics")),
            ("middleware-bench", cfg!(feature = "middleware-bench")),
            ("rdma", cfg!(feature = "rdma")),
        ] {
            let feature = format!("ruapc-demo/{name}");
            assert_eq!(
                report.lines().any(|s| s == feature),
                enabled,
                "{binary} {name}"
            );
        }
    }
}

#[cfg(feature = "middleware-bench")]
#[tokio::test]
async fn echo_modes_require_msgpack_and_a_matching_metadata_verifier() {
    rejects(&["--echo-middleware=one", "--use-msgpack"], "--bench").await;
    rejects(&["--echo-middleware=two", "--bench"], "--use-msgpack").await;
    rejects(
        &[
            "--echo-middleware=plain",
            "--bench",
            "--use-msgpack",
            "--rpc=read",
        ],
        "--rpc echo",
    )
    .await;

    fn flags<'a>(endpoint: &'a str, mode: &'a str) -> [&'a str; 10] {
        [
            endpoint,
            "--echo-middleware",
            mode,
            "--bench",
            "--use-msgpack",
            "--coroutines=1",
            "--duration=1s",
            "--warmup=0s",
            "--offered-rps=4",
            "--payload-size=16B",
        ]
    }
    let server = TestServer::start(env!("CARGO_BIN_EXE_server"), "").await;
    let endpoint = format!("tcp://{}", server.addr);
    rejects(&flags(&endpoint, "metadata"), "with --verify-echo-metadata").await;
    server.stop().await;

    let mut command = demo_command(env!("CARGO_BIN_EXE_server"));
    command.arg("--verify-echo-metadata");
    let server = TestServer::spawn(command, "").await;
    let endpoint = format!("tcp://{}", server.addr);
    rejects(&flags(&endpoint, "plain"), "without --verify-echo-metadata").await;
    let output = client_with_log(&flags(&endpoint, "metadata"), "info").await;
    server.stop().await;
    let log = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(log.contains("Echo middleware: Metadata"), "{log}");
    assert!(log.contains(" ok, 0 fails"), "{log}");
    assert!(!log.contains("requests: 0 ok"), "{log}");
}

#[cfg(feature = "metrics")]
#[tokio::test]
async fn client_and_server_export_completed_calls() {
    use std::process::Stdio;

    use metrics_exporter_summary::MetricValue;
    use metrics_summary_protocol::{
        ProtocolLimits, Status, TCP_MAGIC, ack, decode_request, encode_ack,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        process::Command,
    };

    const TOKEN: &str = "test-token";

    async fn with_collector(binary: &str) -> (Command, TcpListener) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut command = demo_command(binary);
        command
            .env(
                "METRICS_COLLECTOR_URL",
                format!("tcp://{}", listener.local_addr().unwrap()),
            )
            .env("METRICS_COLLECTOR_TOKEN", TOKEN);
        (command, listener)
    }

    async fn collect(listener: TcpListener, side: &str, pid: u32) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut magic = [0; 4];
        stream.read_exact(&mut magic).await.unwrap();
        assert_eq!(&magic, TCP_MAGIC);
        assert_eq!(stream.read_u16().await.unwrap() as usize, TOKEN.len());
        let mut token = [0; TOKEN.len()];
        stream.read_exact(&mut token).await.unwrap();
        assert_eq!(token, TOKEN.as_bytes());
        stream.write_all(TCP_MAGIC).await.unwrap();

        let limits = ProtocolLimits::default();
        let calls = format!("ruapc.{side}.calls.total");
        // The two RPCs can land in separate one-second collection windows.
        let mut echo = 0;
        let mut greet = 0;
        while stream.peek(&mut [0]).await.unwrap() != 0 {
            let len = stream.read_u32().await.unwrap() as usize;
            assert!(len <= limits.max_encoded_bytes);
            let mut body = vec![0; len];
            stream.read_exact(&mut body).await.unwrap();
            let (batch, policy) = decode_request(&body, &limits).unwrap();
            assert_eq!(batch.source.application, format!("ruapc-demo-{side}"));
            assert_eq!(batch.source.instance, format!("pid-{pid}"));
            let reply = encode_ack(&ack(Some(batch.id), policy, Status::Ok, "")).unwrap();
            stream.write_u32(reply.len() as u32).await.unwrap();
            stream.write_all(&reply).await.unwrap();
            for row in &batch.rows {
                if row.name.as_ref() != calls {
                    continue;
                }
                assert_eq!(row.labels["status"], "ok");
                assert_eq!(row.labels["transport"], "TCP");
                let MetricValue::CounterDelta { delta_value } = row.value else {
                    panic!("expected a counter delta for {calls}");
                };
                match row.labels["method"].as_str() {
                    "EchoService/echo" => echo += delta_value,
                    "GreetService/greet" => greet += delta_value,
                    _ => continue,
                }
            }
            // The server stays up until the test stops it. Keep acknowledging
            // the one-shot client's final batches until it closes the stream.
            if side == "server" && echo > 0 && greet > 0 {
                break;
            }
        }
        assert_eq!(echo, 1, "{side} EchoService/echo");
        assert_eq!(greet, 1, "{side} GreetService/greet");
    }

    let (command, server_sink) = with_collector(env!("CARGO_BIN_EXE_server")).await;
    let server = TestServer::spawn(command, "").await;
    let (mut command, client_sink) = with_collector(env!("CARGO_BIN_EXE_client")).await;
    // The one-shot client normally exits before its first periodic collection.
    let client = command
        .arg(format!("tcp://{}", server.addr))
        .args(["--worker-threads", "2"])
        .env("RUST_LOG", "warn")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let client_pid = client.id().unwrap();
    timeout(TEST_TIMEOUT, async {
        let (output, (), ()) = tokio::join!(
            client.wait_with_output(),
            collect(client_sink, "client", client_pid),
            collect(server_sink, "server", server.pid()),
        );
        let output = output.unwrap();
        assert!(output.status.success(), "{output:?}");
        for stream in [&output.stdout, &output.stderr] {
            let log = String::from_utf8_lossy(stream);
            assert!(!log.contains("metrics delivery incomplete"), "{log}");
            assert!(!log.contains("metrics shutdown failed"), "{log}");
        }
    })
    .await
    .expect("demo binaries should export completed RPCs");
    server.stop().await;
}

#[tokio::test]
async fn client_continues_without_a_valid_collector() {
    let server = TestServer::start(env!("CARGO_BIN_EXE_server"), "").await;
    for (url, token) in [
        ("tcp://127.0.0.1:1", None),
        (" ", Some("test-secret")),
        ("tcp://invalid", Some("test-secret")),
    ] {
        let mut command = demo_command(env!("CARGO_BIN_EXE_client"));
        command
            .arg(format!("tcp://{}", server.addr))
            .args(["--worker-threads", "2"])
            .env("RUST_LOG", "info")
            .env("METRICS_COLLECTOR_URL", url);
        if let Some(token) = token {
            command.env("METRICS_COLLECTOR_TOKEN", token);
        }
        let output = timeout(TEST_TIMEOUT, command.output())
            .await
            .unwrap()
            .unwrap();
        assert!(output.status.success());
        let log = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            log.contains("metrics export disabled"),
            cfg!(feature = "metrics")
        );
        assert!(!log.contains("test-secret"));
    }
    server.stop().await;
}

#[tokio::test]
async fn client_runs_individual_calls_and_load_modes() {
    let server = TestServer::start(env!("CARGO_BIN_EXE_server"), "").await;
    let endpoint = format!("tcp://{}", server.addr);
    for rpc in ["echo", "read", "write", "write-lent"] {
        let output = client(&[&endpoint, "--rpc", rpc, "--buffer-size", "4097B"]).await;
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
            "--duration",
            "1s",
            "--warmup",
            "0s",
            "--coroutines",
            "2",
            "--buffer-size",
            "4KiB",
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
            "--duration=2s",
            "--warmup=1s",
            "--offered-rps=1000",
            "--payload-size=0B,16B,32B,64B,128B",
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
    assert!(log.contains("echo payload sizes (bytes): [0, 16, 32, 64, 128]"));
}

#[tokio::test]
async fn client_accepts_one_address_group_and_rejects_multiple_schemes() {
    let server = TestServer::start(env!("CARGO_BIN_EXE_server"), "").await;
    let unavailable = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = unavailable.local_addr().unwrap();
    drop(unavailable);
    for transport in ["tcp", "ws", "http"] {
        let endpoint = format!("{transport}://{dead},{},{}", server.addr, server.addr);
        // Trying another address in this group does not spend a retry.
        let output = client(&[
            &endpoint,
            "--max-retries=0",
            "--rpc",
            "read",
            "--buffer-size",
            "4097B",
        ])
        .await;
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
        (vec!["--duration", "0s"], "--duration"),
        (vec!["--max-retries", "4294967296"], "--max-retries"),
        (vec!["--coroutines", "0"], "--coroutines"),
        (vec!["--offered-rps", "1"], "--bench"),
        (vec!["--bench", "--offered-rps", "0"], "--offered-rps"),
        (
            vec![
                "--bench",
                "--offered-rps",
                "2",
                "--duration",
                "18446744073709551615s",
            ],
            "offered request count",
        ),
        (vec!["--bench", "--stress"], "cannot be used"),
        (vec!["--bench", "--duration", "3s"], "--duration must"),
        (vec!["--buffer-size", "65MiB"], "--buffer-size"),
        (vec!["--buffer-size", "67108865B"], "--buffer-size"),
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
            "--pool-mem",
            "64MiB",
            "--buffer-size",
            "64MiB",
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
    rejects(&["--pool-preallocate"], "--ruapcd").await;
    let path = std::env::temp_dir().join(format!("ruapc-demo-{}.sock", std::process::id()));
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let args = [
        "tcp+rdma://127.0.0.1:0",
        "--ruapcd",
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
                "--duration",
                "1s",
                "--coroutines",
                "1",
                "--buffer-size",
                "0B",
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
