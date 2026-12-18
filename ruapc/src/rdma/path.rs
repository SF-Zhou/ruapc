//! RDMA path awareness: NIC identities and path reports.
//!
//! A *path* is the pair of NICs an RDMA connection runs on. Peers are
//! identified by their bootstrap transport and complete address group; the
//! path belongs to each individual connection (stripe).

use std::net::IpAddr;

use ruapc_rdma::ibv_gid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::Endpoint;

/// Best-effort IP address carried by a GID.
///
/// RoCE v2 GIDs embed the IP address of the associated net device
/// (IPv4-mapped for RoCE v2 over IPv4). IB and RoCE v1 GIDs are link-local
/// EUI-64 values that do not correspond to an IP, so they yield `None`.
pub(crate) fn gid_ip(gid: &ibv_gid) -> Option<IpAddr> {
    if gid.is_null() {
        return None;
    }
    let v6 = gid.as_ipv6();
    if v6.is_unicast_link_local() {
        return None;
    }
    Some(v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4))
}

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
    /// Completing accepted work during migration.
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
    /// RDMA endpoint containing the complete bootstrap address group
    /// (outbound connections only).
    pub peer: Option<Endpoint>,
    /// Whether this side established or accepted the connection.
    pub direction: RdmaConnDirection,
    /// The NIC pair the connection runs on.
    pub path: RdmaPathInfo,
    /// Local queue pair number.
    pub qp_num: u32,
    /// Whether the connection is usable (not in the error state).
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

/// Connections and READ admission on one local RDMA device.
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

/// Snapshot of all live RDMA connections and per-device load.
///
/// Non-exhaustive so diagnostics can grow without breaking callers; obtain it
/// from `State::rdma_path_report()`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct RdmaPathReport {
    /// CQ shard capacities and current reserved completion credits.
    pub completion_queues: Vec<RdmaCqLoad>,
    /// Per-device connection counts and READ admission budgets.
    pub devices: Vec<RdmaDeviceLoad>,
    /// Every live connection with its path.
    pub paths: Vec<RdmaPathEntry>,
    /// Peers whose last reconciliation pass ended below a connection target:
    /// the `connections_per_peer` healthy-stripe count or the per-remote-NIC
    /// coverage (`min_connections_per_remote_nic`). Retried under backoff
    /// while the peer remains desired; never keeps an idle peer alive.
    #[serde(default)]
    pub pending_fill_peers: Vec<Endpoint>,
    /// Peers recovering from health-detected connection failures. Such a peer
    /// stays desired until its targets are met again, even when none of its
    /// connections remain and `paths` therefore lists none of them.
    #[serde(default)]
    pub recovering_peers: Vec<Endpoint>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_gid(addr: &str) -> ibv_gid {
        let bits = addr.parse::<std::net::Ipv6Addr>().unwrap().to_bits();
        let mut gid = ibv_gid::default();
        gid.global.subnet_prefix = ((bits >> 64) as u64).to_be();
        gid.global.interface_id = (bits as u64).to_be();
        gid
    }

    #[test]
    fn test_gid_ip_v4_mapped() {
        assert_eq!(
            gid_ip(&make_gid("::ffff:10.1.2.3")),
            Some("10.1.2.3".parse().unwrap())
        );
    }

    #[test]
    fn test_gid_ip_v6_global() {
        assert_eq!(
            gid_ip(&make_gid("2001:db8::1")),
            Some("2001:db8::1".parse().unwrap())
        );
    }

    #[test]
    fn test_gid_ip_link_local_and_null() {
        // IB / RoCE v1 style link-local GIDs carry no IP.
        assert_eq!(gid_ip(&make_gid("fe80::a288:c2ff:fe32:1a74")), None);
        assert_eq!(gid_ip(&ibv_gid::default()), None);
    }
}
