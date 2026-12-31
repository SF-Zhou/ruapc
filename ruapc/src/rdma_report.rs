//! RDMA path awareness: NIC identities and path reports.
//!
//! A *path* is the pair of NICs an RDMA connection runs on. Peers are
//! identified by their bootstrap transport and complete address group.
//! Each requested QoS pair selects a session with its own paths.

use std::net::IpAddr;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::Endpoint;

/// Identity of one NIC endpoint (device + port + GID) of an RDMA path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RdmaNicInfo {
    /// RDMA device name (e.g. `mlx5_0`).
    pub device: String,
    /// Port number on the device (1-based).
    pub port_num: u8,
    /// GID index used on that port.
    pub gid_index: u8,
    /// IP address carried by the GID (RoCE v2 only; `None` for IB/RoCE v1).
    pub ip: Option<IpAddr>,
}

/// The pair of NICs an RDMA connection runs on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RdmaPathInfo {
    /// NIC on this side of the connection.
    pub local: RdmaNicInfo,
    /// NIC on the peer side of the connection.
    pub remote: RdmaNicInfo,
    /// Whether both NIC addresses belong to one client-configured
    /// connectivity domain.
    pub same_connectivity_domain: bool,
}

/// Direction of an RDMA connection relative to this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum RdmaConnDirection {
    /// Established by this side (client role).
    Outbound,
    /// Accepted from a peer (server role).
    Inbound,
}

/// Lifecycle phase of an RDMA stripe.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[repr(u8)]
pub enum StripePhase {
    /// Eligible to carry new session traffic.
    #[default]
    Active,
    /// Completing accepted work during path replacement or session retirement.
    Draining,
    /// The connection has yet to be published or activated.
    Prepared,
}

/// One RDMA connection and the path it runs on.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RdmaPathEntry {
    /// Process-local identity shared by members of the same logical connection.
    /// The peer assigns its own independent identity.
    pub session_id: u64,
    /// Requested QoS shared by all paths in this session.
    #[serde(default, skip_serializing_if = "crate::RdmaQos::is_default")]
    pub qos: crate::RdmaQos,
    /// RDMA endpoint containing the complete bootstrap address group
    /// (outbound connections only).
    pub peer: Option<Endpoint>,
    /// Whether this side established or accepted the connection.
    pub direction: RdmaConnDirection,
    /// The NIC pair the connection runs on.
    pub path: RdmaPathInfo,
    /// Zero-based outbound slot on the remote NIC within this QoS session.
    /// A replacement can share this number with the old draining QP.
    /// Inbound paths and paths draining after session retirement have no slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<usize>,
    /// Local queue pair number.
    pub qp_num: u32,
    /// True until the QP enters the error state. Session routing also
    /// requires an active path.
    pub healthy: bool,
    /// Lower routing preference due to stalled progress or a periodic probe timeout.
    pub suspect: bool,
    /// Progress stalled or this QP is still verifying recovery.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stalled: bool,
    /// Number of distinct progress stalls in this QP's lifetime.
    #[serde(default, skip_serializing_if = "no_stalls")]
    pub stall_count: u64,
    /// Whether this QP is awaiting activation, routing session traffic, or draining.
    #[serde(default)]
    pub phase: StripePhase,
}

fn no_stalls(count: &u64) -> bool {
    *count == 0
}

/// Connections and remote memory admission on one local RDMA device.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RdmaDeviceLoad {
    /// RDMA device name.
    pub device: String,
    /// Live connections (outbound + inbound) on this device.
    pub connections: usize,
    /// Device-wide limit across all QPs, ports and CQ shards.
    #[serde(default)]
    pub read_wr_limit: u32,
    /// Reserved or posted READ work requests still holding device credit.
    #[serde(default)]
    pub read_wrs_in_use: u32,
    /// Device-wide limit on calls sourcing a remote write.
    #[serde(default)]
    pub remote_write_limit: u32,
    /// Source slots held by remote writes across all ports and peers.
    #[serde(default)]
    pub remote_writes_in_use: u32,
    /// Per-NIC source credits for peers reading attachments. Zero disables credit RPCs.
    #[serde(default)]
    pub peer_read_limit: u32,
    /// Reserved or granted source credits across all ports and peers.
    #[serde(default)]
    pub peer_reads_in_use: u32,
    /// Aggregate payload bytes/s across usable ports with known rates.
    /// Each port is limited independently. None disables bandwidth shaping.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_bytes_per_sec_limit: Option<u64>,
}

/// One CQ shard's admission and QP registry. Reservations include QPs
/// being prepared and destroyed QPs whose residual completions need draining.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RdmaCqLoad {
    pub device: String,
    pub shard: usize,
    pub capacity: u32,
    pub reserved: u32,
    pub connections: u64,
    /// Live QP leases, including QPs still being prepared or externally held.
    pub registered_qps: usize,
    /// Starting sequence floor for newly registered QPs in this CQ.
    pub next_sequence_floor: u64,
    /// Fixed WRID sequence width, independent of this CQ's capacity.
    pub sequence_bits: u32,
}

/// Snapshot of RDMA paths, per-device load and completion queues.
///
/// Non-exhaustive so diagnostics can grow without breaking callers; obtain it
/// from `State::rdma_path_report()`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct RdmaPathReport {
    /// CQ shard capacities and current reserved completion credits.
    pub completion_queues: Vec<RdmaCqLoad>,
    /// Per-device connection counts, local READ credits, source limits and usage.
    pub devices: Vec<RdmaDeviceLoad>,
    /// Published outbound paths, draining paths from retired sessions and
    /// live inbound paths, including prepared inbound QPs. Device counts
    /// can include unpublished outbound QPs.
    pub paths: Vec<RdmaPathEntry>,
    /// Endpoints filling their connection targets or awaiting another attempt.
    /// Each affected QoS session contributes one entry, so an endpoint can repeat.
    /// Targets include the total floor (`connections_per_peer`) and per-NIC
    /// coverage (`connections_per_remote_nic`). A pending fill alone does
    /// not keep an idle peer alive.
    #[serde(default)]
    pub pending_fill_peers: Vec<Endpoint>,
    /// The subset of `pending_fill_peers` recovering from active path loss.
    /// Recovery continues even with no connections left, until the session
    /// meets its target or the pool retires it.
    #[serde(default)]
    pub recovering_peers: Vec<Endpoint>,
}
