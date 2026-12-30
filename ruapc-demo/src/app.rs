//! Shared process and transport setup for the demo binaries.

use ruapc::SocketPoolConfig;
#[cfg(feature = "metrics")]
use ruapc::metrics_export;
#[cfg(feature = "rdma")]
use ruapc::rdma::{RdmaSocketPoolConfig, RdmaSubnetDomains, RdmaSubnetPolicy};

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
}

#[derive(clap::Args, Debug, Clone, Copy)]
pub struct RuntimeOptions {
    /// Print enabled Cargo features for the demo and linked RuaPC library, then exit.
    #[arg(long, exclusive = true)]
    build_features: bool,

    /// Worker threads per runtime. Zero uses Tokio's default.
    #[arg(long, default_value = "0")]
    worker_threads: usize,
}

impl RuntimeOptions {
    pub fn print_build_features_if_requested(&self) -> bool {
        if !self.build_features {
            return false;
        }
        const FEATURES: &[&str] = &[
            #[cfg(feature = "default")]
            "default",
            #[cfg(feature = "jemalloc")]
            "jemalloc",
            #[cfg(feature = "metrics")]
            "metrics",
            #[cfg(feature = "middleware-bench")]
            "middleware-bench",
            #[cfg(feature = "rdma")]
            "rdma",
            #[cfg(feature = "test-support")]
            "test-support",
        ];
        for feature in FEATURES {
            println!("ruapc-demo/{feature}");
        }
        for feature in ruapc::BUILD_FEATURES {
            println!("ruapc/{feature}");
        }
        true
    }

    pub fn run(
        self,
        _application: &str,
        main: impl Future<Output = ruapc::Result<()>>,
    ) -> ruapc::Result<()> {
        init_tracing();
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        builder.enable_all();
        if self.worker_threads > 0 {
            builder.worker_threads(self.worker_threads);
        }
        let runtime = builder.build()?;
        #[cfg(feature = "metrics")]
        let exporter = if let Some((recorder, control)) = metrics_export::from_env(_application) {
            recorder.install().map_err(std::io::Error::other)?;
            tracing::info!("{_application} metrics export enabled");
            Some(control)
        } else {
            None
        };
        let result = runtime.block_on(main);
        drop(runtime);
        // A one-shot client can finish before the first periodic collection.
        #[cfg(feature = "metrics")]
        if let Some(control) = exporter {
            metrics_export::shutdown(control);
        }
        result
    }
}

#[derive(clap::Args, Debug, Clone)]
pub struct PoolOptions {
    /// Buffer pool memory limit in MiB (0 = library default).
    #[arg(long = "pool-mem-mb", default_value = "0", value_parser = parse_memory_limit)]
    memory_limit: usize,

    /// Request transparent huge pages for local and shared buffers on 64-bit Linux.
    #[arg(long)]
    pool_thp: bool,

    #[cfg(feature = "rdma")]
    #[command(flatten)]
    rdma: RdmaOptions,
}

impl PoolOptions {
    pub fn config(&self, _enable_rdma: bool) -> SocketPoolConfig {
        let mut config = SocketPoolConfig {
            buffer_pool_thp: self.pool_thp,
            #[cfg(feature = "rdma")]
            rdma: _enable_rdma.then(|| self.rdma.config()),
            ..SocketPoolConfig::stream_only()
        };
        if self.memory_limit != 0 {
            config.buffer_pool_memory = self.memory_limit;
        }
        config
    }
}

fn parse_memory_limit(value: &str) -> Result<usize, String> {
    value
        .parse::<usize>()
        .map_err(|error| error.to_string())?
        .checked_mul(1024 * 1024)
        .ok_or_else(|| "buffer pool limit exceeds addressable memory".to_owned())
}

#[cfg(feature = "rdma")]
#[derive(clap::Args, Debug, Clone)]
struct RdmaOptions {
    /// RDMA: number of CQ and poll-thread shards per device.
    #[arg(long, default_value = "1")]
    poll_threads: u32,

    /// Target connections to each eligible remote RDMA NIC (0 disables this target).
    #[arg(long, default_value = "1")]
    conns_per_remote_nic: u32,

    /// Minimum total RDMA connections across all NICs for a peer.
    #[arg(long, default_value = "1")]
    conns_per_peer: u32,

    /// RDMA: comma-separated device allowlist (e.g. "mlx5_0").
    #[arg(long, value_delimiter = ',')]
    rdma_devices: Vec<String>,

    /// Require matching RDMA connectivity domains (e.g. "192.0.2.0/24;198.51.100.0/24").
    #[arg(long)]
    rdma_subnets: Option<RdmaSubnetDomains>,

    /// RDMA: poll-thread busy-poll window in microseconds.
    #[arg(long, default_value = "50")]
    poll_spin_us: u64,

    /// RDMA: dispatch polling window in microseconds. Workers yield between bursts.
    #[arg(long, default_value = "50")]
    dispatch_spin_us: u64,

    /// RDMA: dispatch worker tasks shared by all poll threads.
    #[arg(long, default_value = "32")]
    dispatch_workers: u32,

    /// Requested RDMA receive depth per QP. The data SEND window is half
    /// the negotiated depth, rounded down.
    #[arg(long, default_value = "8")]
    recv_queue_len: u32,

    /// RDMA: GRH traffic class (RoCE DSCP/ECN byte) for outbound connections.
    #[arg(long, default_value = "0")]
    traffic_class: u8,

    /// InfiniBand service level (0–15) for outbound connections.
    /// The acceptor follows the initiator. For managed clients, set it on ruapcd.
    #[arg(long, default_value = "0", value_parser = clap::value_parser!(u8).range(0..=15))]
    service_level: u8,
}

#[cfg(feature = "rdma")]
impl RdmaOptions {
    fn config(&self) -> RdmaSocketPoolConfig {
        let mut config = RdmaSocketPoolConfig::default();
        config.polling.poll_threads_per_device = self.poll_threads;
        config.polling.poll_spin_us = self.poll_spin_us;
        config.polling.dispatch_spin_us = self.dispatch_spin_us;
        config.polling.dispatch_workers = self.dispatch_workers;
        config.peers.connections_per_remote_nic = self.conns_per_remote_nic;
        config.peers.connections_per_peer = self.conns_per_peer;
        config.path.device_filter = self.rdma_devices.clone();
        if let Some(domains) = &self.rdma_subnets {
            config.path.subnets.clone_from(domains);
            config.path.subnet_policy = RdmaSubnetPolicy::Require;
        }
        config.connection.recv_queue_len = self.recv_queue_len;
        config.connection.traffic_class = self.traffic_class;
        config.connection.service_level = self.service_level;
        config
    }
}
