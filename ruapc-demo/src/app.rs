//! Shared process and transport setup for the demo binaries.

#[cfg(feature = "metrics")]
use ruapc::metrics_export;
#[cfg(feature = "rdma")]
use ruapc::rdma::{RdmaSocketPoolConfig, RdmaSubnetDomains, RdmaSubnetPolicy};
use ruapc::{SocketPoolConfig, units};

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
    /// Buffer pool limit (e.g. 1GiB). Use 0B for the library default.
    #[arg(
        long = "pool-mem", value_name = "SIZE",
        default_value = "0B", value_parser = units::bytes::<usize>
    )]
    memory_limit: usize,

    /// Request transparent huge pages for local and shared buffers on 64-bit Linux.
    #[arg(long)]
    pool_thp: bool,

    /// RoCE GRH traffic class (DSCP/ECN byte) for outbound RDMA calls.
    #[arg(long, default_value = "0")]
    traffic_class: u8,

    /// Native InfiniBand service level (0–15) for outbound RDMA calls.
    #[arg(long, default_value = "0", value_parser = clap::value_parser!(u8).range(0..=15))]
    service_level: u8,

    #[cfg(feature = "rdma")]
    #[command(flatten)]
    rdma: RdmaOptions,
}

impl PoolOptions {
    pub fn config(&self, _enable_rdma: bool) -> SocketPoolConfig {
        let mut config = SocketPoolConfig {
            buffer_pool_thp: self.pool_thp,
            default_rdma_qos: ruapc::RdmaQos {
                service_level: self.service_level,
                traffic_class: self.traffic_class,
            },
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

#[cfg(feature = "rdma")]
#[derive(clap::Args, Debug, Clone)]
struct RdmaOptions {
    /// Maximum CQ shards per RDMA device, each with one poll thread.
    #[arg(long, default_value = "1")]
    poll_threads: u32,

    /// Target connections per eligible remote NIC in each RDMA QoS session (0 disables this target).
    #[arg(long, default_value = "1")]
    conns_per_remote_nic: u32,

    /// Minimum connection target across all NICs in each RDMA QoS session.
    #[arg(long, default_value = "1")]
    conns_per_peer: u32,

    /// RDMA: comma-separated device allowlist (e.g. "mlx5_0").
    #[arg(long, value_delimiter = ',')]
    rdma_devices: Vec<String>,

    /// Require matching RDMA connectivity domains (e.g. "192.0.2.0/24;198.51.100.0/24").
    #[arg(long)]
    rdma_subnets: Option<RdmaSubnetDomains>,

    /// RDMA poll-thread busy-poll window.
    #[arg(
        long = "poll-spin", value_name = "DURATION",
        default_value = "50us", value_parser = units::microseconds::<u64>
    )]
    poll_spin_us: u64,

    /// RDMA dispatch polling window. Workers yield between bursts.
    #[arg(
        long = "dispatch-spin", value_name = "DURATION",
        default_value = "50us", value_parser = units::microseconds::<u64>
    )]
    dispatch_spin_us: u64,

    /// RDMA: dispatch worker tasks shared by all poll threads.
    #[arg(long, default_value = "32")]
    dispatch_workers: u32,

    /// Requested RDMA receive depth per QP. The data SEND window is half
    /// the negotiated depth, rounded down.
    #[arg(long, default_value = "8")]
    recv_queue_len: u32,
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
        config
    }
}
