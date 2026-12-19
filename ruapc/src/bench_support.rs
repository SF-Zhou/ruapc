//! Shared configuration for the echo and remote-memory RPC benchmarks.

#[cfg(feature = "rdma")]
use crate::rdma::RdmaSocketPoolConfig;
use crate::{BUILD_FEATURES, ListenMode, SocketPoolConfig, Transport};

pub struct BenchOptions {
    pub warmup_iters: usize,
    pub serial_iters: Option<usize>,
    transport: Option<Transport>,
    rdma_device: Option<String>,
}

impl BenchOptions {
    pub fn from_env(default_warmup: usize) -> Self {
        let transport = optional_env("RUAPC_BENCH_TRANSPORT")
            .map(|value| value.parse().expect("invalid RUAPC_BENCH_TRANSPORT"));
        let rdma_device = optional_env("RUAPC_BENCH_RDMA_DEVICE");
        assert!(
            cfg!(feature = "rdma") || (transport != Some(Transport::RDMA) && rdma_device.is_none()),
            "RDMA benchmark options require cargo bench -p ruapc --features rdma",
        );
        let serial_iters = iterations("RUAPC_BENCH_SERIAL_ITERS");
        assert_ne!(
            serial_iters,
            Some(0),
            "RUAPC_BENCH_SERIAL_ITERS must be positive"
        );
        Self {
            warmup_iters: iterations("RUAPC_BENCH_WARMUP_ITERS").unwrap_or(default_warmup),
            serial_iters,
            transport,
            rdma_device,
        }
    }

    pub fn report(&self) {
        println!("ruapc features: {}", BUILD_FEATURES.join(", "));
        println!(
            "transport: {:?}; RDMA device: {:?}",
            self.transport, self.rdma_device
        );
    }

    pub fn transports(&self) -> impl Iterator<Item = (Transport, &'static str)> {
        [
            (Transport::TCP, "tcp"),
            (Transport::WS, "ws"),
            (Transport::HTTP, "http"),
            #[cfg(feature = "rdma")]
            (Transport::RDMA, "tcp+rdma"),
        ]
        .into_iter()
        .filter(|(transport, _)| self.transport.is_none_or(|selected| selected == *transport))
    }

    pub fn config(&self, buffer_pool_memory: usize) -> SocketPoolConfig {
        SocketPoolConfig {
            listen_mode: ListenMode::UNIFIED,
            buffer_pool_memory,
            #[cfg(feature = "rdma")]
            rdma: self
                .transports()
                .any(|(t, _)| t == Transport::RDMA)
                .then(|| {
                    let mut config = RdmaSocketPoolConfig::default();
                    if let Some(device) = &self.rdma_device {
                        config.path.device_filter = vec![device.clone()];
                    }
                    config
                }),
            ..SocketPoolConfig::stream_only()
        }
    }
}

fn optional_env(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => panic!("invalid {name}: {error}"),
    }
}

fn iterations(name: &str) -> Option<usize> {
    optional_env(name).map(|value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a nonnegative integer"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_transports_determine_pool_configuration() {
        let mut options = BenchOptions {
            warmup_iters: 1,
            serial_iters: None,
            transport: None,
            rdma_device: None,
        };
        assert_eq!(
            options.transports().any(|(t, _)| t == Transport::RDMA),
            cfg!(feature = "rdma")
        );
        #[cfg(feature = "rdma")]
        assert!(options.config(1024).rdma.is_some());

        options.transport = Some(Transport::TCP);
        assert!(options.transports().eq([(Transport::TCP, "tcp")]));
        assert_eq!(
            options.config(1024),
            SocketPoolConfig {
                listen_mode: ListenMode::UNIFIED,
                buffer_pool_memory: 1024,
                ..SocketPoolConfig::stream_only()
            }
        );
    }
}
