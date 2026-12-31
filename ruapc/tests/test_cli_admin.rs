//! The admin command can read a daemon snapshot in a stream-only build.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use std::{env, fs, path::Path, process, time::Duration};

use bytes::BytesMut;
use ruapc::Message;
use ruapc_wire::{ReplyKind, frame};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    process::Command,
    time::timeout,
};

#[tokio::test]
async fn admin_requires_a_control_socket() {
    let output = Command::new(env!("CARGO_BIN_EXE_ruapc"))
        .args(["admin", "health"])
        .env_remove("RUAPC_RUAPCD")
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--ruapcd"));
}

async fn serve_snapshot(listener: &UnixListener, snapshot: &Value) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut buf = BytesMut::new();
    let body = loop {
        assert_ne!(stream.read_buf(&mut buf).await.unwrap(), 0);
        if let Some(body) = frame::parse_message(&mut buf).unwrap() {
            break body;
        }
    };
    let Message { meta, payload } = Message::parse(body).unwrap();
    assert!(meta.is_req());
    assert_eq!(meta.method, "RuapcdService/snapshot");
    payload.deserialize::<()>(&meta).unwrap();

    let reply = meta.response_to(ReplyKind::Application);
    let bytes = frame::encode(&reply, &ruapc::Result::Ok(snapshot)).unwrap();
    stream.write_all(&bytes).await.unwrap();
}

#[tokio::test]
async fn admin_groups_rows_and_accepts_missing_optional_path_fields() {
    let sock = env::temp_dir().join(format!("ruapc-admin-{}.sock", process::id()));
    let listener = UnixListener::bind(&sock).unwrap();
    let peer = "tcp+rdma://127.0.0.1:8000,127.0.0.1:8001";
    let nic = json!({"device":"mlx5_0", "port_num":1, "gid_index":3});
    let client = |id: u64, account: u64| {
        json!({
            "id":id, "account":account, "slots":1, "admitted":7, "rejected":2,
            "application_bytes":0, "staging_bytes":0, "rx_bytes":0
        })
    };
    let snapshot = json!({
        "pid":1, "instance":2, "uptime_ns":3, "lanes":1, "workers":1, "watchdog_ms":0,
        "application_bytes":0, "staging_bytes":0, "rx_bytes":0, "transport_bytes":0,
        "clients":[client(1, 900), client(2, 70), client(3, 900)],
        "metrics":[{"name":"ruapc.managed.requests.total","labels":{},"value":21}],
        "rdma":{
            "completion_queues":[], "devices":[],
            "paths":[{
                "session_id":42, "peer":peer, "direction":"Outbound", "qp_num":5,
                "healthy":true, "suspect":false,
                "path":{"local":nic, "remote":nic, "same_connectivity_domain":false}
            }, {
                "session_id":43, "peer":peer, "direction":"Outbound", "qp_num":8,
                "qos":{"service_level":3, "traffic_class":104},
                "healthy":true, "suspect":false,
                "path":{"local":nic, "remote":nic, "same_connectivity_domain":false}
            }]
        }
    });
    let run = async |args: &[&str], default_socket: &Path| {
        let mut cli = Command::new(env!("CARGO_BIN_EXE_ruapc"));
        cli.arg("admin")
            .args(args)
            .env("RUAPC_RUAPCD", default_socket)
            .env("RUAPC_URL", "invalid")
            .kill_on_drop(true);
        let (output, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(cli.output(), serve_snapshot(&listener, &snapshot))
        })
        .await
        .unwrap();
        let output = output.unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };

    let path = sock.to_str().unwrap();
    let missing = sock.with_extension("missing");
    let report = run(&["connections", "--ruapcd", path], &missing).await;
    let clients = run(&["clients"], &sock).await;
    let paths = run(&["--ruapcd", path, "connections", "--json"], &missing).await;
    let stats = run(&["--json"], &sock).await;
    fs::remove_file(sock).unwrap();

    assert_eq!(
        report.lines().nth(1).unwrap(),
        format!("S1\t5\tmlx5_0/1\tmlx5_0/1\tActive\ttrue\tfalse\tfalse\t0\t{peer}\t0\t0")
    );
    assert_eq!(
        report.lines().nth(2).unwrap(),
        format!("S2\t8\tmlx5_0/1\tmlx5_0/1\tActive\ttrue\tfalse\tfalse\t0\t{peer}\t3\t104")
    );
    let groups: Vec<_> = clients
        .lines()
        .skip(1)
        .map(|row| row.split('\t').nth(1).unwrap())
        .collect();
    assert_eq!(groups, ["A1", "A2", "A1"]);
    let stats: Value = serde_json::from_str(&stats).unwrap();
    assert_eq!(stats["clients"][0]["account"], 900);
    assert_eq!(stats["clients"][0]["admitted"], 7);
    assert_eq!(stats["clients"][0]["rejected"], 2);
    assert_eq!(stats["metrics"][0]["value"], 21);
    assert_eq!(stats["pid"], 1);
    assert_eq!(stats["rdma"]["paths"][0]["peer"], peer);
    assert!(stats["rdma"]["paths"][0].get("qos").is_none());
    assert_eq!(
        stats["rdma"]["paths"][1]["qos"],
        snapshot["rdma"]["paths"][1]["qos"]
    );
    assert_eq!(
        stats["rdma"]["paths"],
        serde_json::from_str::<Value>(&paths).unwrap()
    );
}
