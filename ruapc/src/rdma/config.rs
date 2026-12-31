//! Public RDMA transport configuration.

use ruapc_rdma_policy::RdmaSubnetPolicy;
use ruapc_wire::{MAX_BODY_BYTES, frame::MAX_MSG_SIZE};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{Error, ErrorKind, Result};

/// RDMA socket pool configuration grouped by runtime responsibility.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaSocketPoolConfig {
    pub connection: RdmaConnectionTuningConfig,
    pub polling: RdmaPollingConfig,
    pub path: RdmaPathPolicyConfig,
    pub peers: RdmaPeerPoolConfig,
    pub maintenance: RdmaMaintenanceConfig,
    pub probe: RdmaProbeConfig,
    pub remote_memory: RdmaRemoteMemoryConfig,
}

impl RdmaSocketPoolConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        self.connection.validate()?;
        self.polling.validate()?;
        self.peers.validate()?;
        self.maintenance.validate()?;
        self.probe.validate()?;
        self.remote_memory.validate()
    }
}

/// Queue-pair, receive-ring and message transport settings.
#[derive(Deserialize, Serialize, Debug, PartialEq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaConnectionTuningConfig {
    /// Requested limits for each queue pair. Peers negotiate the send and
    /// receive queue depths. Scatter/gather limits and inline SEND capacity
    /// are local to each peer.
    pub qp: RdmaQueuePairConfig,
    /// Dedicated setup threads per local device, started on first use.
    /// Incoming and outgoing connections share these threads. Range 1–64.
    pub setup_threads_per_device: u32,
    /// Requested receive depth. The data SEND window is half the negotiated
    /// depth, rounded down to a minimum of one work request.
    pub recv_queue_len: u32,
    /// Index into the local port's partition key (P_Key) table used when
    /// the QP enters INIT. Each peer selects its own index. Defaults to 0.
    pub pkey_index: u16,
    /// Selective signaling interval. Must be nonzero.
    pub send_signal_interval: u32,
    /// Maximum complete inline RPC frame size, including metadata and framing.
    /// Must be at least 16 KiB and less than 64 MiB.
    #[serde(with = "crate::units::size")]
    pub max_msg_size: u32,
    /// Inclusive limit on encoded payload bytes, excluding metadata and framing.
    /// Zero selects inline-only transfer. Positive limits must cover
    /// `max_msg_size` and may reach 4 GiB.
    #[serde(with = "crate::units::size")]
    pub max_body_bytes: u64,
    /// Per-connection byte budget for large messages, applied independently
    /// to outgoing sources and incoming destinations. Must be nonzero and
    /// cover `max_body_bytes`. Sources and destinations reserve their rounded
    /// buffer capacities from this local limit as they allocate storage.
    #[serde(with = "crate::units::size")]
    pub max_inflight_large_bytes: u64,
    /// Combine queued RPC frames into one RDMA SEND when they fit, without
    /// waiting for more frames. Also enables request batching in `ruapcd`.
    /// Enabled by default.
    pub msg_aggregation: bool,
    /// Local QP ACK timeout exponent (0..=31). Zero requests an infinite
    /// timeout. Otherwise the nominal ACK timeout is `4.096 µs × 2^ack_timeout`.
    /// This setting and `retry_count` do not bound the time until the provider
    /// reports a SEND failure.
    pub ack_timeout: u8,
    /// Local QP transport retry count (0..=7).
    pub retry_count: u8,
}

impl Default for RdmaConnectionTuningConfig {
    fn default() -> Self {
        // Leave room for rounded allocations and keep the default budget
        // representable by the local semaphore on 32-bit targets.
        let max_body_bytes = if usize::BITS >= 64 {
            MAX_BODY_BYTES
        } else {
            64 << 20
        };
        Self {
            qp: RdmaQueuePairConfig::default(),
            setup_threads_per_device: 2,
            recv_queue_len: 8,
            pkey_index: 0,
            send_signal_interval: 8,
            max_msg_size: 256 * 1024,
            max_body_bytes,
            max_inflight_large_bytes: max_body_bytes + (64 << 20),
            msg_aggregation: true,
            ack_timeout: ruapc_rdma::QpConnectionConfig::DEFAULT_ACK_TIMEOUT,
            retry_count: ruapc_rdma::QpConnectionConfig::DEFAULT_RETRY_COUNT,
        }
    }
}

impl RdmaConnectionTuningConfig {
    pub const MIN_RECV_QUEUE_LEN: u32 = 2;
    pub const MIN_MAX_MSG_SIZE: u32 = 16 * 1024;
    /// Largest complete inline message accepted by the shared frame codec.
    pub const MAX_INLINE_FRAME_SIZE: u32 = (MAX_MSG_SIZE - 1) as u32;

    fn validate(&self) -> Result<()> {
        if !(1..=64).contains(&self.setup_threads_per_device) {
            return Err(invalid_config(
                "rdma.connection.setup_threads_per_device must be in 1..=64",
            ));
        }
        if self.qp.max_send_wr < Self::MIN_RECV_QUEUE_LEN {
            return Err(invalid_config(format!(
                "rdma.connection.qp.max_send_wr must be at least {}",
                Self::MIN_RECV_QUEUE_LEN
            )));
        }
        if self.recv_queue_len < Self::MIN_RECV_QUEUE_LEN {
            return Err(invalid_config(format!(
                "rdma.connection.recv_queue_len must be at least {}",
                Self::MIN_RECV_QUEUE_LEN
            )));
        }
        if self.recv_queue_len > self.qp.max_recv_wr {
            return Err(invalid_config(
                "rdma.connection.recv_queue_len must not exceed qp.max_recv_wr",
            ));
        }
        if self.qp.max_send_sge == 0 || self.qp.max_recv_sge == 0 {
            return Err(invalid_config(
                "rdma.connection.qp scatter/gather limits must be nonzero",
            ));
        }
        if self.ack_timeout > 31 || self.retry_count > 7 {
            return Err(invalid_config(
                "rdma.connection.ack_timeout must be at most 31 and retry_count at most 7",
            ));
        }
        if self.send_signal_interval == 0 {
            return Err(invalid_config(
                "rdma.connection.send_signal_interval must be nonzero",
            ));
        }
        if !(Self::MIN_MAX_MSG_SIZE..=Self::MAX_INLINE_FRAME_SIZE).contains(&self.max_msg_size) {
            return Err(invalid_config(format!(
                "rdma.connection.max_msg_size must be at least {} and less than 64 MiB",
                Self::MIN_MAX_MSG_SIZE
            )));
        }
        Self::validate_body_limit(self.max_body_bytes, self.max_msg_size)?;
        if self.max_inflight_large_bytes == 0
            || self.max_inflight_large_bytes < self.max_body_bytes
            || self.max_inflight_large_bytes > tokio::sync::Semaphore::MAX_PERMITS as u64
        {
            return Err(invalid_config(
                "rdma.connection.max_inflight_large_bytes must be nonzero, cover max_body_bytes and fit the local semaphore",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_body_limit(limit: u64, max_inline: u32) -> Result<()> {
        if limit != 0 && !(u64::from(max_inline)..=MAX_BODY_BYTES).contains(&limit) {
            return Err(invalid_config(
                "rdma.connection.max_body_bytes must be zero or between max_msg_size and 4 GiB inclusive",
            ));
        }
        Ok(())
    }
}

/// Shared completion-queue, poll-thread and dispatch-worker settings.
#[derive(Deserialize, Serialize, Debug, PartialEq, Eq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaPollingConfig {
    /// On Linux, prefer CPUs local to each NIC for its CQ threads. The
    /// standalone daemon also places and sizes its runtime at startup.
    /// Defaults to true. Disable to keep the inherited CPU policy.
    pub numa_affinity: bool,
    /// Requested entries per CQ shard, clamped to the device limit.
    /// Admission uses the actual capacity returned by the provider.
    pub device_cq_len: u32,
    /// Busy-poll duration after the latest completion. Zero disables spinning.
    #[serde(rename = "poll_spin", with = "crate::units::micros")]
    pub poll_spin_us: u64,
    /// Maximum CQ shards (one poll thread each) per device. Shards start
    /// lazily and receive connections according to available CQ credits.
    pub poll_threads_per_device: u32,
    pub dispatch_workers: u32,
    /// How long a dispatch worker keeps checking its queue after a batch,
    /// yielding to the runtime, before it parks. Parking makes the poll thread
    /// wake a sleeping runtime thread for the next batch, which dominates
    /// serial round-trip latency; spinning costs some throughput under
    /// moderate concurrency. Zero parks immediately.
    #[serde(rename = "dispatch_spin", with = "crate::units::micros")]
    pub dispatch_spin_us: u64,
}

impl Default for RdmaPollingConfig {
    fn default() -> Self {
        Self {
            numa_affinity: true,
            device_cq_len: 65_536,
            poll_spin_us: 50,
            poll_threads_per_device: 1,
            dispatch_workers: 32,
            dispatch_spin_us: 50,
        }
    }
}

impl RdmaPollingConfig {
    fn validate(&self) -> Result<()> {
        if self.device_cq_len == 0 {
            return Err(invalid_config("rdma.polling.device_cq_len must be nonzero"));
        }
        if self.poll_threads_per_device == 0 {
            return Err(invalid_config(
                "rdma.polling.poll_threads_per_device must be nonzero",
            ));
        }
        if self.dispatch_workers == 0 {
            return Err(invalid_config(
                "rdma.polling.dispatch_workers must be nonzero",
            ));
        }
        Ok(())
    }
}

/// Static local-device and subnet selection policy.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Eq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaPathPolicyConfig {
    /// If non-empty, only listed RDMA devices are used.
    pub device_filter: Vec<String>,
    /// Excluded devices. Exclusion takes precedence over `device_filter`.
    pub device_exclude: Vec<String>,
    /// Retain devices with a port currently in the DOWN state during discovery.
    /// The port remains unavailable for connections until it becomes active.
    /// Defaults to `false`.
    pub allow_down_ports: bool,
    /// Connectivity domains used to match local and remote NIC addresses.
    pub subnets: RdmaSubnetDomains,
    pub subnet_policy: RdmaSubnetPolicy,
}

impl RdmaPathPolicyConfig {
    pub(crate) fn allows_device_name(&self, name: &str, prefer_rxe: bool) -> bool {
        (!prefer_rxe || name.starts_with("rxe"))
            && (self.device_filter.is_empty() || self.device_filter.iter().any(|item| item == name))
            && !self.device_exclude.iter().any(|item| item == name)
    }
}

/// Connection counts, admission limits and handshake lease settings.
#[derive(Deserialize, Serialize, Debug, PartialEq, Eq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaPeerPoolConfig {
    /// Desired active QPs per compatible remote NIC in each QoS session.
    /// Defaults to one. Zero requests only the session minimum.
    pub connections_per_remote_nic: u32,
    /// Minimum total target per QoS session before applying the shared cap.
    /// Defaults to one, so per-NIC targets normally determine the count.
    pub connections_per_peer: u32,
    /// Maximum connection slots across all QoS pairs of one endpoint.
    /// Within a session, coverage takes priority over extra stripes on an
    /// already covered NIC. Retired connections drain separately.
    /// Defaults to `u32::MAX`. CQ and memory limits always apply.
    pub preconnect_max_per_peer: u32,
    /// Idle time in milliseconds before a QoS session can retire. Defaults to one hour.
    /// Zero disables the timer. Idle sessions can still yield to new pairs.
    #[serde(rename = "qos_idle_timeout", with = "crate::units::millis")]
    pub qos_idle_timeout_ms: u64,
    /// Acceptor budget from preparation to explicit activation. Initiators
    /// abandon setup that has used half of it. At least 15,000 milliseconds.
    #[serde(rename = "connect_lease", with = "crate::units::millis")]
    pub connect_lease_ms: u64,
}

impl Default for RdmaPeerPoolConfig {
    fn default() -> Self {
        Self {
            connections_per_peer: 1,
            connections_per_remote_nic: 1,
            preconnect_max_per_peer: u32::MAX,
            qos_idle_timeout_ms: 3_600_000,
            connect_lease_ms: 30_000,
        }
    }
}

impl RdmaPeerPoolConfig {
    pub(super) fn active_target(&self, remote_count: usize) -> usize {
        ruapc_rdma_policy::coverage::connection_target(
            remote_count,
            self.connections_per_remote_nic as usize,
            self.connections_per_peer as usize,
            self.preconnect_max_per_peer as usize,
        )
    }

    fn validate(&self) -> Result<()> {
        if self.connections_per_peer == 0 {
            return Err(invalid_config(
                "rdma.peers.connections_per_peer must be nonzero",
            ));
        }
        if self.preconnect_max_per_peer < self.connections_per_peer {
            return Err(invalid_config(
                "rdma.peers.preconnect_max_per_peer must cover connections_per_peer",
            ));
        }
        if self.connect_lease_ms < 15_000 {
            return Err(invalid_config(
                "rdma.peers.connect_lease must be at least 15s",
            ));
        }
        Ok(())
    }
}

/// Background connection maintenance and rebalancing settings.
#[derive(Deserialize, Serialize, Debug, PartialEq, Eq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaMaintenanceConfig {
    /// Periodic maintenance interval in milliseconds. Zero disables periodic
    /// retries and rebalancing. Initial connections, health probes, recovery
    /// and idle session retirement can still run independently.
    #[serde(rename = "interval", with = "crate::units::millis")]
    pub interval_ms: u64,
    /// Minimum device load improvement for a migration that leaves the
    /// session's local NIC balance unchanged.
    pub rebalance_threshold: u32,
    /// Maximum duration of a planned drain, including notice delivery, in milliseconds.
    #[serde(rename = "drain_timeout", with = "crate::units::millis")]
    pub drain_timeout_ms: u64,
}

impl Default for RdmaMaintenanceConfig {
    fn default() -> Self {
        Self {
            interval_ms: 5_000,
            rebalance_threshold: 2,
            drain_timeout_ms: 10_000,
        }
    }
}

impl RdmaMaintenanceConfig {
    fn validate(&self) -> Result<()> {
        if self.rebalance_threshold == 0 {
            return Err(invalid_config(
                "rdma.maintenance.rebalance_threshold must be nonzero",
            ));
        }
        Ok(())
    }
}

/// Transport progress and connection health checks in both RDMA directions.
#[derive(Deserialize, Serialize, Debug, PartialEq, Eq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaProbeConfig {
    /// Minimum time without transport progress before avoiding a path.
    /// Zero disables fast detection independently of the periodic probe.
    /// Only posted work counts. Large READs get additional link time.
    #[serde(rename = "stall_timeout", with = "crate::units::millis")]
    pub stall_timeout_ms: u32,
    /// Base delay in milliseconds before the first health-check round and
    /// after each completed round, randomized to 0.5–1.5 times this value.
    /// Zero disables periodic and on-demand RPC probes. Passive detection
    /// still follows `stall_timeout_ms`.
    #[serde(rename = "interval", with = "crate::units::millis")]
    pub interval_ms: u64,
    /// Total budget in milliseconds for one probe's RPC and remote READ checks.
    /// Must be nonzero when probing is enabled.
    #[serde(rename = "timeout", with = "crate::units::millis")]
    pub timeout_ms: u64,
    /// Consecutive timed-out probes before closing and replacing a connection.
    /// Success or a non-timeout error resets the count. Must be nonzero when enabled.
    pub max_consecutive_timeouts: u32,
}

impl Default for RdmaProbeConfig {
    fn default() -> Self {
        Self {
            stall_timeout_ms: 3,
            interval_ms: 60_000,
            timeout_ms: 1_000,
            max_consecutive_timeouts: 3,
        }
    }
}

impl RdmaProbeConfig {
    fn validate(&self) -> Result<()> {
        if self.interval_ms == 0 {
            return Ok(());
        }
        if self.timeout_ms == 0 {
            return Err(invalid_config(
                "rdma.probe.timeout must be nonzero when probing is enabled",
            ));
        }
        if self.max_consecutive_timeouts == 0 {
            return Err(invalid_config(
                "rdma.probe.max_consecutive_timeouts must be nonzero when probing is enabled",
            ));
        }
        Ok(())
    }
}

/// RDMA remote memory timeout, concurrency and bandwidth settings.
#[derive(Deserialize, Serialize, Debug, PartialEq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaRemoteMemoryConfig {
    /// READ admission and completion budget in milliseconds. Zero disables
    /// this budget; the request deadline still applies.
    #[serde(rename = "read_timeout", with = "crate::units::millis")]
    pub read_timeout_ms: u64,
    /// Shared in-flight READ work requests per local NIC across all ports
    /// and QPs. Defaults to 32. Every WR in a chain consumes one credit.
    pub max_inflight_read_wrs: u32,
    /// Concurrent nonempty `remote_write` calls per source NIC, shared by
    /// all its ports and QPs. Each call holds one slot on each NIC that
    /// exported its keys until the reverse RPC finishes or is dropped.
    /// Independent of local READ work requests.
    /// Must be nonzero. Defaults to 32.
    pub max_inflight_remote_writes: u32,
    /// Concurrent `remote_read` calls by peers reading this NIC's request
    /// attachments. Zero (default) charges the advertised length up front
    /// without a credit RPC. A positive limit requires one credit per
    /// nonempty read and charges only the requested bytes. Validation or
    /// request completion releases the credit. For managed clients set this
    /// on `ruapcd`.
    pub max_inflight_peer_reads: u32,
    /// Sustained remote I/O payload rate as a fraction of link speed,
    /// independently per port and direction. Defaults to 0.95. Zero
    /// disables bandwidth shaping and keeps concurrency limits.
    pub bandwidth_limit_ratio: f64,
    /// Burst tolerance in milliseconds. The default of zero uses the 1 ms
    /// minimum. A burst always allows at least one complete reservation.
    #[serde(rename = "bandwidth_limit_burst", with = "crate::units::millis")]
    pub bandwidth_limit_burst_ms: u64,
    /// Maximum bandwidth-budget wait. Zero rejects immediately.
    #[serde(rename = "bandwidth_limit_max_wait", with = "crate::units::millis")]
    pub bandwidth_limit_max_wait_ms: u64,
}

impl Default for RdmaRemoteMemoryConfig {
    fn default() -> Self {
        Self {
            read_timeout_ms: 10_000,
            max_inflight_read_wrs: 32,
            max_inflight_remote_writes: 32,
            max_inflight_peer_reads: 0,
            bandwidth_limit_ratio: 0.95,
            bandwidth_limit_burst_ms: 0,
            bandwidth_limit_max_wait_ms: 1_000,
        }
    }
}

impl RdmaRemoteMemoryConfig {
    pub(crate) fn read_timeout(&self) -> Option<std::time::Duration> {
        (self.read_timeout_ms > 0).then(|| std::time::Duration::from_millis(self.read_timeout_ms))
    }

    fn validate(&self) -> Result<()> {
        if self.max_inflight_read_wrs == 0
            || self.max_inflight_read_wrs as usize > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(invalid_config(
                "rdma.remote_memory.max_inflight_read_wrs must be nonzero and fit a semaphore",
            ));
        }
        if self.max_inflight_remote_writes == 0
            || self.max_inflight_remote_writes as usize > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(invalid_config(
                "rdma.remote_memory.max_inflight_remote_writes must be nonzero and fit a semaphore",
            ));
        }
        if self.max_inflight_peer_reads as usize > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(invalid_config(
                "rdma.remote_memory.max_inflight_peer_reads must fit a semaphore",
            ));
        }
        if !self.bandwidth_limit_ratio.is_finite()
            || !(0.0..=1.0).contains(&self.bandwidth_limit_ratio)
        {
            return Err(invalid_config(
                "rdma.remote_memory.bandwidth_limit_ratio must be finite and between 0 and 1",
            ));
        }
        Ok(())
    }
}

/// Groups of CIDRs that describe RDMA connectivity domains.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Eq, Clone)]
#[serde(transparent)]
pub struct RdmaSubnetDomains(Vec<Vec<ipnet::IpNet>>);

impl RdmaSubnetDomains {
    pub fn new(domains: Vec<Vec<ipnet::IpNet>>) -> Self {
        Self(domains)
    }

    pub fn domains(&self) -> &[Vec<ipnet::IpNet>] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn try_from_string(value: &str) -> Result<Self> {
        value.parse()
    }
}

impl std::fmt::Display for RdmaSubnetDomains {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (domain_index, domain) in self.0.iter().enumerate() {
            if domain_index > 0 {
                f.write_str(";")?;
            }
            for (subnet_index, subnet) in domain.iter().enumerate() {
                if subnet_index > 0 {
                    f.write_str(",")?;
                }
                subnet.fmt(f)?;
            }
        }
        Ok(())
    }
}

impl std::str::FromStr for RdmaSubnetDomains {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value.trim().is_empty() {
            return Ok(Self::default());
        }
        let mut domains = Vec::new();
        for (domain_index, domain) in value.split(';').enumerate() {
            if domain.trim().is_empty() {
                return Err(invalid_config(format!(
                    "RDMA subnet domain {} is empty",
                    domain_index + 1
                )));
            }
            let mut subnets = Vec::new();
            for (subnet_index, subnet) in domain.split(',').enumerate() {
                let subnet = subnet.trim();
                if subnet.is_empty() {
                    return Err(invalid_config(format!(
                        "RDMA subnet {} in domain {} is empty",
                        subnet_index + 1,
                        domain_index + 1
                    )));
                }
                subnets.push(subnet.parse().map_err(|error| {
                    invalid_config(format!(
                        "invalid RDMA subnet {subnet:?} at domain {}, position {}: {error}",
                        domain_index + 1,
                        subnet_index + 1
                    ))
                })?);
            }
            domains.push(subnets);
        }
        Ok(Self(domains))
    }
}

impl From<Vec<Vec<ipnet::IpNet>>> for RdmaSubnetDomains {
    fn from(domains: Vec<Vec<ipnet::IpNet>>) -> Self {
        Self::new(domains)
    }
}

/// Queue Pair capabilities requested for an RDMA connection.
#[derive(Deserialize, Serialize, JsonSchema, Debug, PartialEq, Eq, Clone, Copy)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaQueuePairConfig {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub max_send_sge: u32,
    pub max_recv_sge: u32,
    /// Requested inline SEND capacity in bytes. SENDs (including small
    /// aggregates and gather lists) that fit the provider-granted capacity
    /// are copied into the WQE, saving the NIC a DMA read of the payload.
    /// Zero disables inline SENDs.
    #[serde(with = "crate::units::size")]
    #[schemars(with = "String")]
    pub max_inline_data: u32,
}

impl Default for RdmaQueuePairConfig {
    fn default() -> Self {
        Self {
            max_send_wr: 64,
            max_recv_wr: 64,
            max_send_sge: 16,
            max_recv_sge: 1,
            max_inline_data: 256,
        }
    }
}

fn invalid_config(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::InvalidArgument, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ErrorKind, SocketPoolConfig};

    #[test]
    fn partial_nested_config_uses_struct_defaults() {
        let config: SocketPoolConfig = serde_json::from_str(
            r#"{"rdma":{"connection":{"recv_queue_len":16},"path":{"device_exclude":["mlx5_1"],"allow_down_ports":true,"subnet_policy":"require"}}}"#,
        )
        .unwrap();
        let rdma = config.rdma.unwrap();
        assert_eq!(rdma.connection.recv_queue_len, 16);
        assert_eq!(rdma.connection.qp, RdmaQueuePairConfig::default());
        assert_eq!(rdma.polling, RdmaPollingConfig::default());
        assert_eq!(rdma.path.device_exclude, ["mlx5_1"]);
        assert!(rdma.path.allow_down_ports);
        assert_eq!(rdma.path.subnet_policy, RdmaSubnetPolicy::Require);
        assert_eq!(rdma.peers, RdmaPeerPoolConfig::default());
        assert_eq!(rdma.maintenance, RdmaMaintenanceConfig::default());
        assert_eq!(rdma.probe, RdmaProbeConfig::default());
        assert_eq!(rdma.remote_memory, RdmaRemoteMemoryConfig::default());
    }

    #[test]
    fn rust_and_serde_defaults_are_identical() {
        assert_eq!(
            serde_json::from_str::<RdmaSocketPoolConfig>("{}").unwrap(),
            RdmaSocketPoolConfig::default()
        );
        assert!(!RdmaPathPolicyConfig::default().allow_down_ports);
        assert_eq!(
            serde_json::from_str::<RdmaQueuePairConfig>(r#"{"max_send_wr":128}"#).unwrap(),
            RdmaQueuePairConfig {
                max_send_wr: 128,
                ..Default::default()
            }
        );
    }

    #[test]
    fn qos_idle_timeout_defaults_to_one_hour_and_can_be_disabled() {
        let mut config = serde_json::from_str::<RdmaPeerPoolConfig>("{}").unwrap();
        assert_eq!(config.qos_idle_timeout_ms, 3_600_000);
        config.qos_idle_timeout_ms = 0;
        config.validate().unwrap();
    }

    #[test]
    fn configuration_converts_units_once_and_roundtrips() {
        let config: RdmaSocketPoolConfig = serde_json::from_value(serde_json::json!({
            "connection": {
                "max_msg_size": "64KiB", "max_body_bytes": "1MiB",
                "max_inflight_large_bytes": "2MiB", "qp": {"max_inline_data": "128B"}
            },
            "polling": {"poll_spin": "0.1ms", "dispatch_spin": "25us"},
            "peers": {"qos_idle_timeout": "1h 30m", "connect_lease": "45s"},
            "maintenance": {"interval": "2s", "drain_timeout": "1m"},
            "probe": {"stall_timeout": "5ms", "interval": "2m", "timeout": "500ms"},
            "remote_memory": {
                "read_timeout": "3s", "bandwidth_limit_burst": "10ms",
                "bandwidth_limit_max_wait": "0s"
            }
        }))
        .unwrap();
        config.validate().unwrap();
        assert_eq!(config.connection.max_msg_size, 64 << 10);
        assert_eq!(config.connection.max_body_bytes, 1 << 20);
        assert_eq!(config.connection.max_inflight_large_bytes, 2 << 20);
        assert_eq!(config.connection.qp.max_inline_data, 128);
        assert_eq!(config.polling.poll_spin_us, 100);
        assert_eq!(config.polling.dispatch_spin_us, 25);
        assert_eq!(config.peers.qos_idle_timeout_ms, 5_400_000);
        assert_eq!(config.peers.connect_lease_ms, 45_000);
        assert_eq!(config.maintenance.interval_ms, 2_000);
        assert_eq!(config.maintenance.drain_timeout_ms, 60_000);
        assert_eq!(config.probe.stall_timeout_ms, 5);
        assert_eq!(config.probe.interval_ms, 120_000);
        assert_eq!(config.probe.timeout_ms, 500);
        assert_eq!(config.remote_memory.read_timeout_ms, 3_000);
        assert_eq!(config.remote_memory.bandwidth_limit_burst_ms, 10);
        assert_eq!(config.remote_memory.bandwidth_limit_max_wait_ms, 0);
        let text = serde_json::to_value(&config).unwrap();
        assert_eq!(text["peers"]["qos_idle_timeout"], "1h 30m");
        assert_eq!(text["connection"]["max_msg_size"], "64KiB");
        assert_eq!(
            serde_json::from_value::<RdmaSocketPoolConfig>(text).unwrap(),
            config
        );
    }

    #[test]
    fn rejects_unitless_overflowing_and_non_integral_settings() {
        for input in [
            r#"{"peers":{"qos_idle_timeout":3600000}}"#,
            r#"{"polling":{"poll_spin":"1ns"}}"#,
            r#"{"probe":{"timeout":"0.5ms"}}"#,
            r#"{"connection":{"max_msg_size":"4GiB"}}"#,
            r#"{"connection":{"ack_timeout":"1s"}}"#,
            r#"{"connection":{"recv_queue_len":"1KiB"}}"#,
        ] {
            assert!(
                serde_json::from_str::<RdmaSocketPoolConfig>(input).is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn large_message_limits_and_byte_budgets_are_validated() {
        let defaults = RdmaConnectionTuningConfig::default();
        assert_eq!(
            defaults.max_body_bytes,
            if usize::BITS >= 64 {
                1u64 << 32
            } else {
                64 << 20
            }
        );
        assert_eq!(
            defaults.max_inflight_large_bytes,
            defaults.max_body_bytes + (64 << 20)
        );
        defaults.validate().unwrap();

        for config in [
            RdmaConnectionTuningConfig {
                max_body_bytes: u64::from(defaults.max_msg_size) - 1,
                ..defaults.clone()
            },
            RdmaConnectionTuningConfig {
                max_body_bytes: MAX_BODY_BYTES + 1,
                ..defaults.clone()
            },
            RdmaConnectionTuningConfig {
                max_inflight_large_bytes: 0,
                ..defaults.clone()
            },
            RdmaConnectionTuningConfig {
                max_inflight_large_bytes: defaults.max_body_bytes - 1,
                ..defaults.clone()
            },
            RdmaConnectionTuningConfig {
                max_inflight_large_bytes: tokio::sync::Semaphore::MAX_PERMITS as u64 + 1,
                ..defaults.clone()
            },
        ] {
            assert!(config.validate().is_err());
        }

        RdmaConnectionTuningConfig {
            max_body_bytes: 0,
            max_inflight_large_bytes: 1,
            ..defaults.clone()
        }
        .validate()
        .unwrap();
        RdmaConnectionTuningConfig {
            max_inflight_large_bytes: defaults.max_body_bytes,
            ..defaults
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn rejects_invalid_effective_limits() {
        let mut config = RdmaSocketPoolConfig::default();
        assert_eq!(config.connection.setup_threads_per_device, 2);
        config.connection.setup_threads_per_device = 0;
        assert!(config.validate().is_err());
        config.connection.setup_threads_per_device = 65;
        assert!(config.validate().is_err());
        config.connection.setup_threads_per_device = 4;
        config.validate().unwrap();
        config.connection.recv_queue_len = 0;
        assert!(config.validate().is_err());
        config.connection = RdmaConnectionTuningConfig::default();
        config.connection.qp.max_send_wr = 1;
        assert!(config.validate().is_err());
        config.connection = RdmaConnectionTuningConfig::default();
        config.connection.qp.max_send_sge = 0;
        assert!(config.validate().is_err());
        config.connection = RdmaConnectionTuningConfig::default();
        config.polling.dispatch_workers = 0;
        assert!(config.validate().is_err());
        config.polling = RdmaPollingConfig::default();
        config.remote_memory.max_inflight_read_wrs = 0;
        assert!(config.validate().is_err());
        config.remote_memory.max_inflight_read_wrs = 1;
        config.remote_memory.max_inflight_remote_writes = 0;
        assert!(config.validate().is_err());
        config.remote_memory.max_inflight_remote_writes = 1;
        config.validate().unwrap();
    }

    #[test]
    fn inline_limits_share_the_frame_boundary_when_large_messages_are_disabled() {
        let mut config = RdmaConnectionTuningConfig {
            max_body_bytes: 0,
            ..Default::default()
        };
        for limit in [
            RdmaConnectionTuningConfig::MIN_MAX_MSG_SIZE,
            RdmaConnectionTuningConfig::MAX_INLINE_FRAME_SIZE,
        ] {
            config.max_msg_size = limit;
            config.validate().unwrap();
        }
        for limit in [
            RdmaConnectionTuningConfig::MIN_MAX_MSG_SIZE - 1,
            MAX_MSG_SIZE as u32,
            u32::MAX,
        ] {
            config.max_msg_size = limit;
            assert_eq!(
                config.validate().unwrap_err().kind,
                ErrorKind::InvalidArgument
            );
        }
    }

    #[test]
    fn probe_defaults_and_nested_roundtrip() {
        let defaults = RdmaProbeConfig::default();
        assert_eq!(defaults.stall_timeout_ms, 3);
        assert_eq!(defaults.interval_ms, 60_000);
        assert_eq!(defaults.timeout_ms, 1_000);
        assert_eq!(defaults.max_consecutive_timeouts, 3);
        defaults.validate().unwrap();
        assert_eq!(
            serde_json::from_str::<RdmaProbeConfig>("{}").unwrap(),
            defaults
        );

        let config: SocketPoolConfig = serde_json::from_value(serde_json::json!({
            "rdma": { "probe": { "interval": "250ms", "timeout": "50ms" } }
        }))
        .unwrap();
        assert_eq!(
            config.rdma.as_ref().unwrap().probe,
            RdmaProbeConfig {
                interval_ms: 250,
                timeout_ms: 50,
                ..defaults
            }
        );
        let encoded = serde_json::to_value(&config).unwrap();
        assert_eq!(
            encoded["rdma"]["probe"],
            serde_json::json!({
                "stall_timeout": "3ms",
                "interval": "250ms",
                "timeout": "50ms",
                "max_consecutive_timeouts": 3
            })
        );
        assert_eq!(
            serde_json::from_value::<SocketPoolConfig>(encoded).unwrap(),
            config
        );
        assert!(
            serde_json::from_value::<SocketPoolConfig>(serde_json::json!({
                "rdma": { "probe": { "timeout_s": 50 } }
            }))
            .is_err()
        );
    }

    #[test]
    fn probe_validation_requires_nonzero_budget_and_threshold_when_enabled() {
        for probe in [
            RdmaProbeConfig {
                timeout_ms: 0,
                ..Default::default()
            },
            RdmaProbeConfig {
                max_consecutive_timeouts: 0,
                ..Default::default()
            },
        ] {
            let config = RdmaSocketPoolConfig {
                probe,
                ..Default::default()
            };
            let error = config.validate().unwrap_err();
            assert_eq!(error.kind, ErrorKind::InvalidArgument);
        }

        RdmaSocketPoolConfig {
            probe: RdmaProbeConfig {
                interval_ms: 0,
                timeout_ms: 0,
                max_consecutive_timeouts: 0,
                ..Default::default()
            },
            ..Default::default()
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn read_admission_defaults_apply_to_partial_configurations() {
        for json in [
            r#"{}"#,
            r#"{"remote_memory":{}}"#,
            r#"{"remote_memory":{"read_timeout":"10ms"}}"#,
        ] {
            let config: RdmaSocketPoolConfig = serde_json::from_str(json).unwrap();
            assert_eq!(config.remote_memory.max_inflight_read_wrs, 32);
            assert_eq!(config.remote_memory.max_inflight_remote_writes, 32);
            assert_eq!(config.remote_memory.max_inflight_peer_reads, 0);
            assert_eq!(config.remote_memory.bandwidth_limit_ratio, 0.95);
        }
    }

    #[test]
    fn rdma_bandwidth_limit_validation() {
        for ratio in [0.0, 0.95, 1.0] {
            let mut config = RdmaSocketPoolConfig::default();
            config.remote_memory.bandwidth_limit_ratio = ratio;
            assert!(config.validate().is_ok());
        }
        for ratio in [-0.1, 1.1, f64::NAN, f64::INFINITY] {
            let mut config = RdmaSocketPoolConfig::default();
            config.remote_memory.bandwidth_limit_ratio = ratio;
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn rdma_subnet_domains_string_roundtrip() {
        let domains =
            RdmaSubnetDomains::try_from_string(" 10.11.0.0/16, 10.12.0.0/16 ; 2001:db8::/32 ")
                .unwrap();
        assert_eq!(
            domains.to_string(),
            "10.11.0.0/16,10.12.0.0/16;2001:db8::/32"
        );
        assert_eq!(
            serde_json::to_value(&domains).unwrap(),
            serde_json::json!([["10.11.0.0/16", "10.12.0.0/16"], ["2001:db8::/32"]])
        );
        assert_eq!(
            domains.to_string().parse::<RdmaSubnetDomains>().unwrap(),
            domains
        );
        assert!(RdmaSubnetDomains::try_from_string("").unwrap().is_empty());
    }

    #[test]
    fn rdma_subnet_domains_reject_invalid_strings() {
        for value in [
            ";",
            "10.0.0.0/8;",
            ";10.0.0.0/8",
            "10.0.0.0/8,,10.1.0.0/16",
            "invalid",
        ] {
            let error = RdmaSubnetDomains::try_from_string(value).unwrap_err();
            assert_eq!(error.kind, ErrorKind::InvalidArgument, "{value}");
        }
    }
}
