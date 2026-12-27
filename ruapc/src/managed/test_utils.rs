//! One real ruapcd per fixture. Drop the connected client contexts first.

use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    process::{self, Child, Command},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use crate::{ErrorKind, ListenMode, MsgMeta, Result, Router, SocketPoolConfig};
use tokio::{sync::mpsc, time};

/// Keep tests on one connectable device, including CI's Soft-RoCE NIC.
pub fn config() -> SocketPoolConfig {
    let prefer_rxe = std::env::var_os("RUAPC_PREFER_RXE").is_some();
    let device = ruapc_rdma::ActiveDevice::available()
        .unwrap()
        .into_iter()
        .find(|device| {
            (!prefer_rxe || device.info().name.starts_with("rxe"))
                && device.info().ports.iter().any(|port| {
                    port.is_usable()
                        && (!port.port_attr.link_layer.is_ethernet() || !port.gids.is_empty())
                })
        })
        .expect("managed integration tests need a usable RDMA device");
    let mut config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        buffer_pool_memory: 128 << 20,
        ..Default::default()
    };
    let rdma = config.rdma.as_mut().unwrap();
    rdma.path.device_filter = vec![device.info().name.clone()];
    rdma.connection.max_msg_size = 16 * 1024;
    rdma.connection.recv_queue_len = 4;
    rdma.connection.qp.max_send_wr = 16;
    rdma.connection.qp.max_recv_wr = 16;
    rdma.connection.qp.max_send_sge = 1;
    rdma.polling.poll_threads_per_device = 1;
    rdma.polling.dispatch_workers = 2;
    rdma.peers.connections_per_remote_nic = 0;
    rdma.probe.interval_ms = 0;
    rdma.maintenance.interval_ms = 0;
    config
}

pub struct Daemon {
    pub child: Child,
    pub sock: PathBuf,
}

impl Daemon {
    pub async fn start(binary: &str, config: &SocketPoolConfig) -> Self {
        Self::spawn(binary, config, false, None).await
    }

    pub async fn with_admin(binary: &str, config: &SocketPoolConfig) -> Self {
        Self::spawn(binary, config, true, None).await
    }

    pub async fn spawn(
        binary: &str,
        config: &SocketPoolConfig,
        admin: bool,
        collector: Option<(&str, &str)>,
    ) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!("ruapcd-{}-{id}", process::id()));
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
        let sock = directory.join("manager.sock");
        let path = directory.join("config.json");
        fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
        let admin_path = directory.join("admin.sock");
        let mut cmd = Command::new(binary);
        // Never send test traffic to a collector inherited from the shell.
        cmd.env_remove("METRICS_COLLECTOR_URL")
            .env_remove("METRICS_COLLECTOR_TOKEN");
        if let Some((url, token)) = collector {
            cmd.env("METRICS_COLLECTOR_URL", url)
                .env("METRICS_COLLECTOR_TOKEN", token);
        }
        if admin {
            cmd.arg("--admin-sock").arg(&admin_path);
        }
        let child = cmd
            .env("TOKIO_WORKER_THREADS", "2")
            .arg("--sock")
            .arg(&sock)
            .arg("--config")
            .arg(path)
            .spawn()
            .unwrap();
        let mut daemon = Self { child, sock };
        time::timeout(Duration::from_secs(15), async {
            while !daemon.sock.exists() || (admin && !admin_path.exists()) {
                if let Some(status) = daemon.child.try_wait().unwrap() {
                    panic!("ruapcd exited during startup with {status}");
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("ruapcd did not create its socket");
        daemon
    }

    pub fn client_config(&self) -> SocketPoolConfig {
        SocketPoolConfig {
            rdma_manager_sock: Some(self.sock.clone()),
            buffer_pool_memory: 128 << 20,
            ..Default::default()
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_file(&self.sock);
        let _ = fs::remove_file(self.sock.with_file_name("admin.sock"));
        let _ = fs::remove_file(self.sock.with_file_name("config.json"));
        let _ = fs::remove_dir(self.sock.parent().unwrap());
    }
}

/// Reverse requests received through an acquired shared RX vector.
pub fn shared_callbacks(ctx: &crate::Context) -> u64 {
    ctx.state
        .manager
        .as_ref()
        .expect("managed context")
        .shared_callbacks()
}

/// Shared response buffers recovered successfully by this client state.
pub fn shared_replies(ctx: &crate::Context) -> u64 {
    ctx.state
        .manager
        .as_ref()
        .expect("managed context")
        .shared_replies()
}

/// Wait for the optional staging warmup started by a preceding SDK call.
pub async fn wait_for_staging(ctx: &crate::Context) {
    ctx.state
        .manager
        .as_ref()
        .expect("managed context")
        .wait_for_staging()
        .await;
}

/// Network requests and callback replies accepted with a shared TX body vector.
pub fn shared_submissions(ctx: &crate::Context) -> u64 {
    ctx.state
        .manager
        .as_ref()
        .expect("managed context")
        .shared_submissions()
}

/// Hold two incoming callback writes before READ dispatch. Each continuation
/// runs the original handler with its unmodified context and payload.
pub fn hold_target_reads(
    router: &mut Router,
) -> mpsc::Receiver<(MsgMeta, impl FnOnce() -> Result<()> + use<>)> {
    let (tx, rx) = mpsc::channel(2);
    router.wrap_method("MemoryService/read_into_target", move |handler| {
        let handler = Arc::new(handler);
        Box::new(move |ctx, payload| {
            let handler = handler.clone();
            tx.try_send((ctx.msg_meta().clone(), move || handler(ctx, payload)))
                .map_err(|_| ErrorKind::Overloaded.into())
        })
    });
    rx
}
