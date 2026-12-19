//! The operator tool can read a daemon snapshot in a stream-only build.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use std::{env, fs, process, time::Duration};

use serde_json::json;
use tokio::{io::AsyncWriteExt, net::UnixListener, process::Command, time::timeout};

#[tokio::test]
async fn connections_accepts_a_snapshot_without_optional_path_fields() {
    let sock = env::temp_dir().join(format!("ruapcctl-{}.sock", process::id()));
    let listener = UnixListener::bind(&sock).unwrap();
    let peer = "tcp+rdma://127.0.0.1:8000,127.0.0.1:8001";
    let nic = json!({"device":"mlx5_0", "port_num":1, "gid_index":3});
    let snapshot = json!({
        "pid":1, "instance":2, "uptime_ns":3, "lanes":1, "workers":1, "watchdog_ms":0,
        "application_bytes":0, "staging_bytes":0, "rx_bytes":0, "transport_bytes":0,
        "clients":[], "metrics":[],
        "rdma":{
            "completion_queues":[], "devices":[],
            "paths":[{
                "session_id":42, "peer":peer, "direction":"Outbound", "qp_num":5,
                "healthy":true, "suspect":false,
                "path":{"local":nic, "remote":nic, "same_connectivity_domain":false}
            }]
        }
    });
    let mut cli = Command::new(env!("CARGO_BIN_EXE_ruapcctl"));
    cli.arg("--sock")
        .arg(&sock)
        .arg("connections")
        .kill_on_drop(true);
    let serve = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        stream
            .write_all(snapshot.to_string().as_bytes())
            .await
            .unwrap();
    };
    let result = timeout(Duration::from_secs(5), async {
        tokio::join!(cli.output(), serve)
    })
    .await;
    fs::remove_file(sock).unwrap();
    let output = result.unwrap().0.unwrap();
    assert!(output.status.success(), "{output:?}");
    let report = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        report.lines().nth(1).unwrap(),
        format!("S1\t5\tmlx5_0/1\tmlx5_0/1\tActive\ttrue\tfalse\tfalse\t0\t{peer}")
    );
}
