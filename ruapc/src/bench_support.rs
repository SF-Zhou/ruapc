//! Shared configuration and test hooks for RPC benchmarks.

#[cfg(feature = "rdma")]
use crate::rdma::RdmaSocketPoolConfig;
use crate::{BUILD_FEATURES, ListenMode, SocketPoolConfig, Transport};

/// Counts actual INIT -> RTR failures injected on one acceptor NIC.
#[cfg(feature = "rdma")]
pub struct RtrFault(std::sync::Arc<crate::rdma::InboundRtrFault>);

#[cfg(feature = "rdma")]
impl RtrFault {
    /// Delay the first `count` inbound opens on the failing NIC. Arm before traffic.
    pub fn block_opens(&self, count: usize, duration: std::time::Duration) -> crate::Result<()> {
        if count == 0 || duration.is_zero() {
            return Err(crate::ErrorKind::InvalidArgument.into());
        }
        self.0.block.set((count, duration)).map_err(|_| {
            crate::Error::new(
                crate::ErrorKind::InvalidArgument,
                "RTR delay already set".into(),
            )
        })
    }

    /// Elapsed time and completion of each injected synchronous wait, in entry
    /// order. Sampling does not require any executor or setup worker to run.
    pub fn blocked_opens(&self) -> Vec<(std::time::Duration, bool)> {
        self.0
            .holds
            .lock()
            .unwrap()
            .iter()
            .map(|(start, done)| (done.unwrap_or_else(|| start.elapsed()), done.is_some()))
            .collect()
    }

    pub fn opens(&self) -> usize {
        self.0.opens.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn joins(&self) -> usize {
        self.0.joins.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Advertise an active device first but reject its inbound QPs at RTR.
/// Install before traffic on a dedicated server. The fault remains active
/// for this pool's lifetime, including after its counter handle is dropped.
#[cfg(feature = "rdma")]
pub fn fail_inbound_rtr(state: &crate::State, device: &str) -> crate::Result<RtrFault> {
    let pool = state
        .socket_pool
        .rdma_pool()
        .ok_or(crate::ErrorKind::InvalidArgument)?;
    pool.fail_inbound_rtr(device).map(RtrFault)
}

/// Silently fail one or all healthy active inbound paths in a server-local
/// session. Returns the number selected from the snapshot. A stale session
/// ID cannot affect paths that replaced it.
#[cfg(feature = "rdma")]
pub fn fail_inbound(state: &crate::State, session_id: u64, all: bool) -> usize {
    state
        .socket_pool
        .rdma_pool()
        .map_or(0, |pool| pool.fail_inbound(session_id, all))
}

/// Pins the session's QPs and spare CQ credits until drop. Released
/// reservations follow the normal retirement and CQ drain rules.
#[cfg(feature = "rdma")]
#[must_use]
pub struct CqPressure {
    _paths: Vec<std::sync::Arc<crate::rdma::RdmaSocket>>,
    hold: crate::rdma::CqHold,
}

#[cfg(feature = "rdma")]
impl CqPressure {
    /// Number of admissions denied for lack of credits on this CQ since activation.
    pub fn rejections(&self) -> usize {
        self.hold.rejections()
    }
}

/// Fill the sole CQ on a dedicated, single-device server and silently fail
/// one healthy inbound path in the specified server-local session.
/// All outstanding reservations must belong to this session's active paths.
#[cfg(feature = "rdma")]
pub fn fail_inbound_at_capacity(
    state: &crate::State,
    session_id: u64,
) -> crate::Result<CqPressure> {
    let pool = state
        .socket_pool
        .rdma_pool()
        .ok_or(crate::ErrorKind::InvalidArgument)?;
    let (paths, hold) = pool.fail_inbound_at_capacity(session_id)?;
    Ok(CqPressure {
        _paths: paths,
        hold,
    })
}

/// Sample local response waiters and outstanding RDMA accept leases.
/// Managed network state belongs to the daemon, not the SDK.
#[cfg(feature = "rdma")]
pub fn outstanding(state: &crate::State) -> (usize, usize) {
    let leases = state
        .socket_pool
        .rdma_pool()
        .map_or(0, |pool| pool.pending_accept_leases());
    (state.waiter.pending_count(), leases)
}

/// Registered bytes reserved for receive rings by this process's RDMA pool.
#[cfg(feature = "rdma")]
pub fn receive_ring_bytes(state: &crate::State) -> Option<usize> {
    state
        .socket_pool
        .rdma_pool()
        .map(|pool| pool.receive_ring_bytes())
}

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
    use std::{env, process::Command};

    use super::*;

    // Only the child sees the overrides, even when tests run in parallel.
    fn run_options(vars: &[(&str, &str)]) -> Result<String, String> {
        let output = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "bench_support::tests::benchmark_options_from_env",
                "--nocapture",
            ])
            .env("RUAPC_TEST_BENCH_OPTIONS", "1")
            .env_remove("RUAPC_BENCH_TRANSPORT")
            .env_remove("RUAPC_BENCH_RDMA_DEVICE")
            .env_remove("RUAPC_BENCH_SERIAL_ITERS")
            .env_remove("RUAPC_BENCH_WARMUP_ITERS")
            .envs(
                vars.iter()
                    .map(|(name, value)| (format!("RUAPC_BENCH_{name}"), value)),
            )
            .output()
            .unwrap();
        if output.status.success() {
            Ok(String::from_utf8(output.stdout).unwrap())
        } else {
            Err(String::from_utf8_lossy(&output.stderr).into_owned())
        }
    }

    #[test]
    fn benchmark_options_from_env() {
        if env::var_os("RUAPC_TEST_BENCH_OPTIONS").is_some() {
            let options = BenchOptions::from_env(7);
            options.report();
            println!(
                "iterations: {} {:?}",
                options.warmup_iters, options.serial_iters
            );
            #[cfg(feature = "rdma")]
            if options.transport == Some(Transport::RDMA) {
                let rdma = options.config(1024).rdma.unwrap();
                assert_eq!(rdma.path.device_filter, ["rxe_0"]);
            }
            return;
        }

        let defaults = run_options(&[]).unwrap();
        assert!(defaults.contains(&format!("ruapc features: {}", BUILD_FEATURES.join(", "))));
        assert!(defaults.contains("transport: None; RDMA device: None"));
        assert!(defaults.contains("iterations: 7 None"));

        let selected = run_options(&[
            ("TRANSPORT", "tcp"),
            ("WARMUP_ITERS", "0"),
            ("SERIAL_ITERS", "13"),
        ])
        .unwrap();
        assert!(selected.contains("transport: Some(TCP)"));
        assert!(selected.contains("iterations: 0 Some(13)"));

        #[cfg(feature = "rdma")]
        {
            let rdma = run_options(&[("TRANSPORT", "RDMA"), ("RDMA_DEVICE", "rxe_0")]).unwrap();
            assert!(rdma.contains(r#"transport: Some(RDMA); RDMA device: Some("rxe_0")"#));
        }
    }

    #[test]
    fn rejects_invalid_benchmark_options() {
        for (key, value, message) in [
            ("TRANSPORT", "udp", "invalid RUAPC_BENCH_TRANSPORT"),
            ("WARMUP_ITERS", "-1", "must be a nonnegative integer"),
            ("SERIAL_ITERS", "0", "must be positive"),
            #[cfg(not(feature = "rdma"))]
            ("TRANSPORT", "rdma", "--features rdma"),
            #[cfg(not(feature = "rdma"))]
            ("RDMA_DEVICE", "rxe_0", "--features rdma"),
        ] {
            let err = run_options(&[(key, value)]).unwrap_err();
            assert!(err.contains(message), "{key}={value}: {err}");
        }
    }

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
