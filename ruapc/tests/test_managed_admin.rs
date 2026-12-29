//! Drive the standalone manager and CLI through the shared manager socket.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use std::{
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::Path,
    sync::Arc,
    time::Duration,
};

use ruapc::{
    managed::test_utils::{Daemon, config},
    *,
};
use serde_json::Value;
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

#[service]
trait Download {
    async fn block(&self, ctx: &Context, req: &()) -> Result<String>;
}
struct Service;
impl Download for Service {
    async fn block(&self, _: &Context, _: &()) -> Result<String> {
        Ok("a".repeat(128 * 1024))
    }
}

async fn run_cli(path: &Path, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_ruapc"))
        .arg("admin")
        .arg("--ruapcd")
        .arg(path)
        .args(args)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

async fn inspect(path: &Path, view: &str) -> Value {
    serde_json::from_str(&run_cli(path, &[view, "--json"]).await).unwrap()
}

#[tokio::test]
async fn daemon_reports_build_features_without_a_socket() {
    let output = Command::new(env!("CARGO_BIN_EXE_ruapcd"))
        .arg("--build-features")
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let report = String::from_utf8(output.stdout).unwrap();
    assert!(
        report
            .lines()
            .eq(BUILD_FEATURES.iter().map(|name| format!("ruapc/{name}")))
    );
}

#[cfg(feature = "metrics")]
#[tokio::test]
async fn daemon_exports_requests_and_reports_them_in_diagnostics() {
    use std::cell::Cell;

    use http_body_util::{BodyExt, Full};
    use hyper::{
        Method, Request, Response,
        body::{Bytes, Incoming},
        server::conn::http1,
        service::service_fn,
    };
    use hyper_util::rt::TokioIo;
    use metrics_exporter_summary::MetricValue;
    use metrics_summary_protocol::{
        CONTENT_TYPE, ProtocolLimits, Status, ack, decode_request, encode_ack,
    };
    use tokio::net::TcpListener;

    const REQUESTS: &str = "ruapc.managed.requests.total";

    async fn collect(listener: TcpListener, pid: u32) {
        // The first collection window can close before the RPC is admitted.
        let seen = &Cell::new(false);
        let service = service_fn(|req: Request<Incoming>| async move {
            assert_eq!(req.method(), Method::POST);
            assert_eq!(req.uri().path(), "/v1/batches");
            assert_eq!(req.headers()["authorization"], "Bearer test-token");
            assert_eq!(req.headers()["content-type"], CONTENT_TYPE);
            let body = req.into_body().collect().await.unwrap().to_bytes();
            let (batch, policy) = decode_request(&body, &ProtocolLimits::default()).unwrap();
            assert_eq!(batch.source.application, "ruapcd");
            assert_eq!(batch.source.instance, format!("pid-{pid}"));
            seen.set(batch.rows.iter().any(|row| {
                row.name.as_ref() == REQUESTS
                    && matches!(row.value, MetricValue::CounterDelta { delta_value: 1.. })
            }));
            let reply = encode_ack(&ack(Some(batch.id), policy, Status::Ok, "")).unwrap();
            Response::builder()
                .header("content-type", CONTENT_TYPE)
                .body(Full::new(Bytes::from(reply)))
        });
        while !seen.get() {
            let (socket, _) = listener.accept().await.unwrap();
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(socket), service)
                .await
                .unwrap();
        }
    }

    let config = config();
    let mut router = Router::default();
    Arc::new(Service).ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/batches", listener.local_addr().unwrap());
    let daemon = Daemon::spawn(
        env!("CARGO_BIN_EXE_ruapcd"),
        &config,
        Some((&url, "test-token")),
    )
    .await;
    let ctx = Context::create(&daemon.client_config())
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
    Client::default().block(&ctx, &()).await.unwrap();
    timeout(Duration::from_secs(5), collect(listener, daemon.child.id()))
        .await
        .expect("collector did not receive the daemon request count");
    let rows = inspect(&daemon.sock, "metrics").await;
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .any(|row| row["name"] == REQUESTS && row["value"].as_u64().unwrap() > 0)
    );
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn operator_sees_live_clients_physical_reads_and_disconnects() {
    let mut config = config();
    config.rdma_manager_lanes = 3;
    config.rdma_manager_watchdog_ms = 3000;
    let mut router = Router::default();
    Arc::new(Service).ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let sockets: Vec<_> = std::fs::read_dir(daemon.sock.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_socket())
        .map(|entry| entry.path())
        .collect();
    assert_eq!(sockets.as_slice(), std::slice::from_ref(&daemon.sock));
    assert_eq!(
        std::fs::metadata(&daemon.sock)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let output = Command::new(env!("CARGO_BIN_EXE_ruapc"))
        .args(["admin", "stats", "--json"])
        .env("RUAPC_RUAPCD", &daemon.sock)
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let idle: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(idle["pid"], daemon.child.id());
    assert_eq!(idle["clients"], serde_json::json!([]));
    assert_eq!(idle["rdma"]["paths"], serde_json::json!([]));
    assert_eq!(idle["lanes"], 3);
    assert_eq!(idle["rx_bytes"], 0);

    let a = Context::create(&daemon.client_config())
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
    let b = Context::create(&daemon.client_config()).unwrap();
    let held = b.state.buffer_pool.allocate(65536).unwrap();
    let response = Client::default().block(&a, &()).await.unwrap();
    assert_eq!(response, "a".repeat(128 * 1024));
    let clients = inspect(&daemon.sock, "clients").await;
    let clients = clients.as_array().unwrap();
    assert_eq!(clients.len(), 2);
    assert_ne!(clients[0]["id"], clients[1]["id"]);
    assert!(clients[0]["account"].is_u64());
    assert_eq!(clients[0]["account"], clients[1]["account"]);
    assert!(clients.iter().all(|c| c["pid"] == std::process::id()));
    // Both States share a scheduling account. Only the downloader has
    // registered RX storage and only the other State has application memory.
    let rx = clients
        .iter()
        .find(|c| c["application_bytes"] == 0)
        .unwrap();
    assert!(rx["rx_bytes"].as_u64().unwrap() >= 128 * 1024);
    assert_eq!(rx["staging_bytes"], 0);
    assert_eq!(
        inspect(&daemon.sock, "stats").await["rx_bytes"],
        rx["rx_bytes"]
    );
    assert!(clients.iter().any(|c| c["rx_bytes"] == 0));
    assert!(
        clients
            .iter()
            .any(|c| c["application_bytes"].as_u64().unwrap() >= 65536)
    );
    assert!(
        inspect(&daemon.sock, "connections").await[0]["healthy"]
            .as_bool()
            .unwrap()
    );
    let paths = run_cli(&daemon.sock, &["connections"]).await;
    assert!(paths.lines().nth(1).unwrap().starts_with("S1\t"));
    assert_eq!(
        inspect(&daemon.sock, "devices").await[0]["read_wr_limit"],
        32
    );
    assert_eq!(inspect(&daemon.sock, "health").await["responsive"], true);
    #[cfg(feature = "metrics")]
    {
        assert!(clients.iter().any(|c| c["admitted"] == 1));
        let metrics = inspect(&daemon.sock, "metrics").await;
        assert!(metrics.as_array().unwrap().iter().any(|row| {
            row["name"] == "ruapc.rdma.read.bytes.total"
                && row["value"].as_u64().unwrap() >= 128 * 1024
        }));
        assert!(metrics.as_array().unwrap().iter().any(|row| {
            row["name"] == "ruapc.rdma.read.wait.seconds"
                && row["labels"]["stage"] == "completion"
                && row["count"].as_u64().unwrap() > 0
        }));
    }
    #[cfg(not(feature = "metrics"))]
    assert_eq!(
        inspect(&daemon.sock, "metrics").await,
        serde_json::json!([])
    );
    drop((held, a, b));
    timeout(Duration::from_secs(5), async {
        loop {
            let status = inspect(&daemon.sock, "stats").await;
            if status["clients"] == serde_json::json!([])
                && status["application_bytes"] == 0
                && status["rx_bytes"] == 0
            {
                assert_eq!(status["instance"], idle["instance"]);
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn scheduling_accounts_follow_processes_across_states_and_exit() {
    const SOCKET: &str = "RUAPC_SCHEDULING_TEST_SOCKET";
    const PER_STATE: usize = 5 << 20;
    if let Some(socket) = std::env::var_os(SOCKET) {
        let config = SocketPoolConfig {
            rdma_manager_sock: Some(socket.into()),
            buffer_pool_memory: PER_STATE,
            buffer_pool_preallocate: true,
            ..Default::default()
        };
        let states = [
            Context::create(&config).unwrap(),
            Context::create(&config).unwrap(),
        ];
        for state in &states {
            assert_eq!(state.state.buffer_pool.allocated_memory(), PER_STATE);
        }
        // The parent observes both live States and kills only this fixture.
        sleep(Duration::from_secs(30)).await;
        return;
    }
    // Each SDK alone exceeds the daemon's own pool. No remote traffic or
    // transport buffer allocation is needed for application registration.
    let mut manager = config();
    manager.buffer_pool_memory = 4 << 20;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &manager).await;
    let local = Context::create(&daemon.client_config()).unwrap();
    let mut held = local.state.buffer_pool.allocate(4 << 20).unwrap();
    held[0] = 42;
    let wait_for = async |count| {
        timeout(Duration::from_secs(10), async {
            loop {
                let rows = inspect(&daemon.sock, "clients").await;
                if rows.as_array().unwrap().len() == count {
                    return rows;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    };
    // Establish the parent as the first group in the ID-ordered table.
    wait_for(1).await;
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "scheduling_accounts_follow_processes_across_states_and_exit",
        ])
        .env(SOCKET, &daemon.sock)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let child_pid = child.id().unwrap();
    let rows = wait_for(3).await;
    let clients = rows.as_array().unwrap();
    let parent = clients
        .iter()
        .find(|c| c["pid"] == std::process::id())
        .unwrap();
    let children: Vec<_> = clients.iter().filter(|c| c["pid"] == child_pid).collect();
    assert_eq!(children.len(), 2);
    assert_eq!(children[0]["account"], children[1]["account"]);
    assert_ne!(children[0]["account"], parent["account"]);
    let table = run_cli(&daemon.sock, &["clients"]).await;
    let labels: Vec<_> = table
        .lines()
        .skip(1)
        .map(|row| row.split('\t').nth(1).unwrap())
        .collect();
    assert_eq!(labels, ["A1", "A2", "A2"]);
    let wait_bytes = async |bytes: usize| {
        timeout(Duration::from_secs(10), async {
            while inspect(&daemon.sock, "stats").await["application_bytes"] != bytes {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    };
    wait_bytes(held.len() + 2 * PER_STATE).await;
    child.kill().await.unwrap();
    let survivors = wait_for(1).await;
    assert_eq!(survivors[0]["id"], parent["id"]);
    assert_eq!(survivors[0]["account"], parent["account"]);
    wait_bytes(held.len()).await;
    assert_eq!(held[0], 42);
    drop((held, local));
    wait_bytes(0).await;
}

#[tokio::test]
async fn a_stalled_handshake_and_full_client_budget_only_refuse_new_states() {
    use tokio::io::AsyncWriteExt;

    let mut config = config();
    config.rdma_manager_max_clients = 3;
    config.rdma_manager_max_handshakes = 1;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let config = daemon.client_config();
    let reconnect = || async {
        timeout(Duration::from_secs(3), async {
            loop {
                match Context::create(&config) {
                    Ok(ctx) => return ctx,
                    Err(e) => assert_eq!(e.kind, ErrorKind::Overloaded),
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("connection permits were not returned")
    };
    let refused = || {
        assert_eq!(
            Context::create(&config).err().unwrap().kind,
            ErrorKind::Overloaded
        )
    };
    // Stall the first handshake before any SDK or diagnostic connection can
    // hold the only permit. No clients have been registered yet.
    let mut stalled = tokio::net::UnixStream::connect(&daemon.sock).await.unwrap();
    refused();
    // An expired query gets no reply. Keep the socket open and require the
    // next SDK to get the permit before the five-second handshake timeout.
    let expired = MsgMeta::request("RuapcdService/snapshot".into(), 1, PayloadFormat::Json)
        .with_timeout_ms(0);
    let frame = ruapc_wire::frame::encode(&expired, &()).unwrap();
    stalled.write_all(&frame).await.unwrap();
    let first = reconnect().await;
    drop(stalled);
    let second = reconnect().await;
    let third = reconnect().await;
    refused();
    // Once the final handshake completes, diagnostics must work even though
    // the SDK client budget is full and must not consume a request slot.
    let full = timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(snapshot) = managed::diagnostics::snapshot(&daemon.sock).await
                && snapshot.clients.len() == 3
            {
                return snapshot;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("diagnostics did not report all three live SDK clients");
    assert!(full.clients.iter().all(|client| client.slots == 0));
    refused();
    drop(second);
    let replacement = reconnect().await;
    drop((first, third, replacement));
}

#[tokio::test]
async fn established_calls_survive_listener_fd_exhaustion() {
    use rustix::process::{Pid, Resource, Rlimit, getrlimit, prlimit};
    use std::{io::Read, process::Stdio};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    const SOCKET: &str = "RUAPC_FD_TEST_SOCKET";
    const ADDRESS: &str = "RUAPC_FD_TEST_ADDRESS";
    let client = Client {
        timeout: Duration::from_secs(5),
        max_retries: 0,
        ..Default::default()
    };
    let expected = "a".repeat(128 * 1024);
    if let Some(socket) = std::env::var_os(SOCKET) {
        let addr = std::env::var(ADDRESS).unwrap().parse().unwrap();
        let ctx = Context::create(&SocketPoolConfig {
            rdma_manager_sock: Some(socket.into()),
            ..Default::default()
        })
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
        // Warm the RDMA session and RX pool before the daemon runs out of FDs.
        assert_eq!(client.block(&ctx, &()).await.unwrap(), expected);
        println!("session ready");
        std::io::stdin().read_exact(&mut [0]).unwrap();
        assert_eq!(client.block(&ctx, &()).await.unwrap(), expected);
        return;
    }

    let config = config();
    let mut router = Router::default();
    Arc::new(Service).ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let mut daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    // A regression would make the live SDK exit 70. Isolate it from the harness.
    let mut sdk = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "established_calls_survive_listener_fd_exhaustion",
            "--nocapture",
        ])
        .env(SOCKET, &daemon.sock)
        .env(ADDRESS, address.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(20), async {
        let mut lines = BufReader::new(sdk.stdout.take().unwrap()).lines();
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("SDK exited before warmup");
            if line.contains("session ready") {
                break;
            }
        }

        // With a few FDs left, refuse a new SDK but keep diagnostics working.
        let pid = Some(Pid::from_child(&daemon.child));
        let open = std::fs::read_dir(format!("/proc/{}/fd", daemon.child.id()))
            .unwrap()
            .count();
        let limit = Rlimit {
            current: Some(open as u64 + 8),
            ..getrlimit(Resource::Nofile)
        };
        let saved = prlimit(pid, Resource::Nofile, limit).unwrap();
        assert_eq!(
            Context::create(&daemon.client_config()).err().unwrap().kind,
            ErrorKind::Overloaded
        );
        assert_eq!(
            inspect(&daemon.sock, "clients")
                .await
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // Descriptors 0, 1 and 2 are occupied by stdio, forcing EMFILE on
        // accept while leaving the two-entry RDMA poll(2) call valid.
        prlimit(
            pid,
            Resource::Nofile,
            Rlimit {
                current: Some(3),
                ..saved
            },
        )
        .unwrap();
        let pending = tokio::net::UnixStream::connect(&daemon.sock).await.unwrap();
        sleep(Duration::from_millis(250)).await;
        assert!(daemon.child.try_wait().unwrap().is_none());
        sdk.stdin.take().unwrap().write_u8(1).await.unwrap();
        assert!(sdk.wait().await.unwrap().success());
        drop(pending);
        prlimit(pid, Resource::Nofile, saved).unwrap();

        let fresh = Context::create(&daemon.client_config())
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
        assert_eq!(client.block(&fresh, &()).await.unwrap(), expected);
    })
    .await
    .expect("descriptor pressure stalled the manager");
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn disabled_watchdog_is_visible_and_does_not_block_queries() {
    let mut config = config();
    config.rdma_manager_watchdog_ms = 0;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let ctx = Context::create(&daemon.client_config()).unwrap();
    let report = inspect(&daemon.sock, "health").await;
    assert_eq!(report["watchdog_ms"], 0);
    assert!(report["last_worker_probe_age_ms"].is_null());
    let sampled = run_cli(&daemon.sock, &["stats", "--sample-ms", "10"]).await;
    assert!(sampled.contains("clients=1"));
    drop(ctx);
}
