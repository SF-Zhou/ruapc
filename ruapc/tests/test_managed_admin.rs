//! Drive the standalone manager and CLI through their actual private sockets.
#![cfg(all(target_os = "linux", feature = "rdma"))]
#![forbid(unsafe_code)]

use std::{os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};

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

async fn inspect(path: &Path, view: &str) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_ruapcctl"))
        .arg("--sock")
        .arg(path)
        .args([view, "--json"])
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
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
    let daemon = Daemon::with_admin(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let admin = daemon.sock.with_file_name("admin.sock");
    assert_eq!(
        std::fs::metadata(&admin).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let idle = inspect(&admin, "stats").await;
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
    let clients = inspect(&admin, "clients").await;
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
    assert_eq!(inspect(&admin, "stats").await["rx_bytes"], rx["rx_bytes"]);
    assert!(clients.iter().any(|c| c["rx_bytes"] == 0));
    assert!(
        clients
            .iter()
            .any(|c| c["application_bytes"].as_u64().unwrap() >= 65536)
    );
    assert!(
        inspect(&admin, "connections").await[0]["healthy"]
            .as_bool()
            .unwrap()
    );
    assert_eq!(inspect(&admin, "devices").await[0]["read_wr_limit"], 32);
    assert_eq!(inspect(&admin, "health").await["responsive"], true);
    #[cfg(feature = "metrics")]
    {
        assert!(clients.iter().any(|c| c["admitted"] == 1));
        let metrics = inspect(&admin, "metrics").await;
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
    assert_eq!(inspect(&admin, "metrics").await, serde_json::json!([]));
    drop((held, a, b));
    timeout(Duration::from_secs(5), async {
        loop {
            let status = inspect(&admin, "stats").await;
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
    if let Some(socket) = std::env::var_os(SOCKET) {
        let config = SocketPoolConfig {
            rdma_manager_sock: Some(socket.into()),
            ..Default::default()
        };
        let _states = [
            Context::create(&config).unwrap(),
            Context::create(&config).unwrap(),
        ];
        // The parent observes both live States and kills only this fixture.
        sleep(Duration::from_secs(30)).await;
        return;
    }
    let daemon = Daemon::with_admin(env!("CARGO_BIN_EXE_ruapcd"), &config()).await;
    let admin = daemon.sock.with_file_name("admin.sock");
    let _local = Context::create(&daemon.client_config()).unwrap();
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
    let wait_for = async |count| {
        timeout(Duration::from_secs(10), async {
            loop {
                let rows = inspect(&admin, "clients").await;
                if rows.as_array().unwrap().len() == count {
                    return rows;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    };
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
    child.kill().await.unwrap();
    let survivors = wait_for(1).await;
    assert_eq!(survivors[0]["id"], parent["id"]);
    assert_eq!(survivors[0]["account"], parent["account"]);
}

#[tokio::test]
async fn disabled_watchdog_is_visible_and_does_not_block_queries() {
    let mut config = config();
    config.rdma_manager_watchdog_ms = 0;
    let daemon = Daemon::with_admin(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let admin = daemon.sock.with_file_name("admin.sock");
    let ctx = Context::create(&daemon.client_config()).unwrap();
    let report = inspect(&admin, "health").await;
    assert_eq!(report["watchdog_ms"], 0);
    assert!(report["last_worker_probe_age_ms"].is_null());
    let sampled = Command::new(env!("CARGO_BIN_EXE_ruapcctl"))
        .arg("--sock")
        .arg(&admin)
        .args(["stats", "--sample-ms", "10"])
        .output()
        .await
        .unwrap();
    assert!(sampled.status.success());
    assert!(String::from_utf8_lossy(&sampled.stdout).contains("clients=1"));
    drop(ctx);
}
