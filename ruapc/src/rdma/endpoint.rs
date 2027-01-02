use ruapc_rdma::{LinkLayer, ibv_gid, ibv_mtu};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{RdmaConnectionTuningConfig, RdmaQueuePairConfig};
use crate::{Error, ErrorKind, Result};

/// Queue-pair and address metadata exchanged during RDMA bootstrap.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy)]
pub struct RdmaQpEndpoint {
    /// Owner-assigned identity of the PD used to register attachments on this QP.
    pub registration_domain: u64,
    /// Queue pair number.
    pub qp_num: u32,
    /// Local port number used by this QP.
    pub port_num: u8,
    /// Physical port speed at bootstrap. Only a hint for route selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_bps: Option<u64>,
    /// Local GID index used by this QP.
    pub gid_index: u8,
    /// Local Identifier for InfiniBand routing.
    pub lid: u16,
    /// Global Identifier for RoCE routing.
    pub gid: ibv_gid,
    /// Link layer for this endpoint.
    pub link_layer: LinkLayer,
    /// Active MTU for the selected port.
    pub active_mtu: ibv_mtu,
    /// Initial packet sequence number this endpoint will use on its send
    /// queue (the peer programs it as `rq_psn`).
    ///
    /// Randomized per QP: qp numbers are recycled by the driver, and a new
    /// QP reusing the (qp_num, GID) pair of a recently destroyed one with a
    /// predictable PSN can silently blackhole against stale peer state.
    pub psn: u32,
    /// Device cap on concurrent RDMA READs per QP. Both sides program the
    /// minimum advertised value as `max_rd_atomic` / `max_dest_rd_atomic`.
    pub rd_atomic_cap: u8,
}

impl RdmaQpEndpoint {
    /// Checks the wire endpoint before its values reach the verbs interface.
    pub(crate) fn validate(&self) -> Result<()> {
        const MAX_QPN_PSN: u32 = 0xFF_FFFF;
        if self.registration_domain == 0 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "zero RDMA registration_domain".into(),
            ));
        }
        if self.qp_num == 0 || self.qp_num > MAX_QPN_PSN {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA endpoint qp_num {} must be in 1..={MAX_QPN_PSN}",
                    self.qp_num
                ),
            ));
        }
        if self.psn > MAX_QPN_PSN {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA endpoint psn {} exceeds the 24-bit limit {MAX_QPN_PSN}",
                    self.psn
                ),
            ));
        }
        if self.port_num == 0 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA endpoint port_num 0 is invalid; ports are numbered from 1".into(),
            ));
        }
        if !(1..=16).contains(&self.rd_atomic_cap) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA endpoint rd_atomic_cap {} must be in 1..=16",
                    self.rd_atomic_cap
                ),
            ));
        }
        // `ibv_mtu` is a Rust enum: deserialization already restricts the
        // active MTU to the five verbs-supported sizes (256 through 4096).
        match self.link_layer {
            LinkLayer::Unspecified => {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "RDMA endpoint link_layer is Unspecified; expected InfiniBand or Ethernet"
                        .into(),
                ));
            }
            // Native IB uses LID routing in our QP setup, so a GID is optional.
            LinkLayer::InfiniBand if !(1..=0xBFFF).contains(&self.lid) => {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!(
                        "RDMA InfiniBand endpoint lid {} must be a unicast LID in 1..=49151",
                        self.lid
                    ),
                ));
            }
            LinkLayer::Ethernet => {
                let gid = self.gid.as_ipv6();
                if gid.is_unspecified() || gid.is_multicast() {
                    return Err(Error::new(
                        ErrorKind::InvalidArgument,
                        format!("RDMA Ethernet endpoint gid {gid} must be a nonzero unicast GID"),
                    ));
                }
            }
            LinkLayer::InfiniBand => {}
        }
        Ok(())
    }
}

/// Server-side RDMA device/port/GID selected by the client.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone)]
pub struct DeviceSelection {
    /// RDMA device name, such as mlx5_0.
    pub device_name: String,
    /// Target port number on the device.
    pub port_num: u8,
    /// Target GID index on the port.
    pub gid_index: u8,
}

/// Directional connection limits exchanged during RDMA bootstrap.
///
/// Send and receive limits are expressed from the owner's perspective. A
/// local send queue is therefore bounded by the peer's receive limit, and
/// vice versa. Scatter/gather limits are deliberately absent because they
/// are properties of the local work requests only.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq)]
pub struct RdmaConnectionLimits {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    /// Number of receive buffers the endpoint can pre-post.
    pub recv_queue_len: u32,
    /// Maximum complete inline frame size accepted by the endpoint.
    /// Must be at least 16 KiB and less than 64 MiB.
    pub max_msg_size: u32,
    /// Largest encoded payload accepted through RDMA READ, in bytes.
    /// Missing or zero means that only inline messages are supported.
    /// Positive limits must cover `max_msg_size` and may reach 4 GiB.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub max_body_bytes: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl RdmaConnectionLimits {
    /// Resolves connection limits for `self` against a peer's directional
    /// capabilities, preserving this endpoint's point of view.
    pub(crate) fn negotiate(self, peer: Self) -> Result<Self> {
        let max_send_wr = self.max_send_wr.min(peer.max_recv_wr);
        let max_recv_wr = self.max_recv_wr.min(peer.max_send_wr);
        let negotiated = Self {
            max_send_wr,
            max_recv_wr,
            // Both peers use this value for their receive ring and derive
            // their send-credit window from it. Keep it symmetric and
            // within both negotiated QP directions.
            recv_queue_len: self
                .recv_queue_len
                .min(peer.recv_queue_len)
                .min(max_send_wr)
                .min(max_recv_wr),
            max_msg_size: self.max_msg_size.min(peer.max_msg_size),
            max_body_bytes: self.max_body_bytes.min(peer.max_body_bytes),
        };
        negotiated.validate()?;
        Ok(negotiated)
    }

    pub(crate) fn validate(self) -> Result<()> {
        if self.recv_queue_len < RdmaConnectionTuningConfig::MIN_RECV_QUEUE_LEN {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA recv_queue_len {} must be at least {}",
                    self.recv_queue_len,
                    RdmaConnectionTuningConfig::MIN_RECV_QUEUE_LEN
                ),
            ));
        }
        if self.recv_queue_len > self.max_send_wr || self.recv_queue_len > self.max_recv_wr {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA recv_queue_len {} exceeds max_send_wr {} or max_recv_wr {}",
                    self.recv_queue_len, self.max_send_wr, self.max_recv_wr
                ),
            ));
        }
        if !(RdmaConnectionTuningConfig::MIN_MAX_MSG_SIZE
            ..=RdmaConnectionTuningConfig::MAX_INLINE_FRAME_SIZE)
            .contains(&self.max_msg_size)
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA max_msg_size {} must be at least {} and less than 64 MiB",
                    self.max_msg_size,
                    RdmaConnectionTuningConfig::MIN_MAX_MSG_SIZE
                ),
            ));
        }
        RdmaConnectionTuningConfig::validate_body_limit(self.max_body_bytes, self.max_msg_size)
    }
}

/// Fully resolved settings used only by the local RDMA runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RdmaConnectionConfig {
    pub qp: RdmaQueuePairConfig,
    pub recv_queue_len: u32,
    pub max_msg_size: u32,
    pub max_body_bytes: u64,
    /// GRH traffic class selected by the connection initiator.
    pub traffic_class: u8,
    /// Native InfiniBand service level selected by the initiator.
    pub service_level: u8,
}

impl From<RdmaConnectionConfig> for RdmaConnectionLimits {
    fn from(config: RdmaConnectionConfig) -> Self {
        Self {
            max_send_wr: config.qp.max_send_wr,
            max_recv_wr: config.qp.max_recv_wr,
            recv_queue_len: config.recv_queue_len,
            max_msg_size: config.max_msg_size,
            max_body_bytes: config.max_body_bytes,
        }
    }
}

/// An explicit open is required for a new generation. A failed join must
/// never implicitly open a new session using a caller-supplied token.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq)]
pub enum SessionRequest {
    /// Parallel prepares for a new session share a short-lived random batch
    /// ID. The acceptor issues the session token and stages each member.
    OpenBatch([u64; 2]),
    /// Add a leased path to a live session using the server-issued token.
    Join([u64; 2]),
}

/// RDMA bootstrap request sent after the initiator selects an acceptor port.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone)]
pub struct PrepareConnectionRequest {
    /// Open a new session or attach this QP to an existing one.
    pub session: SessionRequest,
    /// The initiator routes reverse calls to SDKs by parent request ID.
    /// Every path in the session must advertise the same value.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub managed: bool,
    /// Random initiator token used to correlate this bootstrap attempt.
    /// It is not an authentication credential.
    pub attempt_id: u64,
    /// Initiator queue-pair endpoint.
    pub endpoint: RdmaQpEndpoint,
    /// Name of the initiator-side RDMA device.
    pub source_device: String,
    /// Whether both NIC addresses matched one configured connectivity domain.
    pub same_connectivity_domain: bool,
    /// Acceptor device/port/GID selected by the initiator.
    pub target: DeviceSelection,
    /// Initiator limits, expressed from the initiator's perspective.
    pub limits: RdmaConnectionLimits,
    /// GRH traffic class chosen by the initiator.
    pub traffic_class: u8,
    /// Native InfiniBand service level selected by the initiator.
    pub service_level: u8,
}

impl PrepareConnectionRequest {
    pub(super) fn qos(&self) -> crate::RdmaQos {
        crate::RdmaQos {
            service_level: self.service_level,
            traffic_class: self.traffic_class,
        }
    }

    /// Validate peer input before allocating a session or starting QP setup.
    pub(crate) fn validate(&self) -> Result<()> {
        if self.attempt_id == 0 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA bootstrap attempt id must be non-zero".into(),
            ));
        }
        self.endpoint.validate()?;
        self.limits.validate()?;
        self.qos().validate()
    }
}

/// Identifies one accepted connection for lifecycle control RPCs.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy)]
pub struct ConnectionLease {
    pub attempt_id: u64,
    pub accepted_connection_id: u64,
}

/// Acceptor result for a prepared RDMA connection.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy)]
pub struct PrepareConnectionResponse {
    /// Opaque server-issued token shared only by QPs in this session.
    pub session_token: [u64; 2],
    pub endpoint: RdmaQpEndpoint,
    pub lease: ConnectionLease,
    /// Actual limits configured by the acceptor, from its own perspective.
    pub limits: RdmaConnectionLimits,
}

impl PrepareConnectionResponse {
    /// Confirms that the acceptor prepared the exact path and limits requested.
    /// A stale discovery result must fail bootstrap instead of producing peers
    /// with different receive rings, send windows, or message-size limits.
    pub(crate) fn validate_for(&self, request: &PrepareConnectionRequest) -> Result<()> {
        let matches_session = match request.session {
            SessionRequest::OpenBatch(id) => id != [0; 2] && id != self.session_token,
            SessionRequest::Join(token) => token == self.session_token,
        };
        if self.session_token == [0; 2] || !matches_session {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA prepare response has a missing or mismatched session token".into(),
            ));
        }
        if self.lease.attempt_id == 0
            || self.lease.attempt_id != request.attempt_id
            || self.lease.accepted_connection_id == 0
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA prepare response lease {:?} does not identify request attempt_id {} with a nonzero accepted_connection_id",
                    self.lease, request.attempt_id
                ),
            ));
        }
        self.endpoint.validate()?;
        if self.endpoint.port_num != request.target.port_num
            || self.endpoint.gid_index != request.target.gid_index
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA prepare response port {} GID index {} differs from requested target {}:{} GID index {}",
                    self.endpoint.port_num,
                    self.endpoint.gid_index,
                    request.target.device_name,
                    request.target.port_num,
                    request.target.gid_index
                ),
            ));
        }
        if self.endpoint.link_layer != request.endpoint.link_layer {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA prepare response link layer {} differs from initiator {}",
                    self.endpoint.link_layer, request.endpoint.link_layer
                ),
            ));
        }
        self.limits.validate()?;
        let expected = RdmaConnectionLimits {
            max_send_wr: request.limits.max_recv_wr,
            max_recv_wr: request.limits.max_send_wr,
            recv_queue_len: request.limits.recv_queue_len,
            max_msg_size: request.limits.max_msg_size,
            max_body_bytes: request.limits.max_body_bytes,
        };
        if self.limits != expected {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA prepare response limits {:?} differ from expected acceptor limits {expected:?}; peer capabilities may have changed since discovery",
                    self.limits
                ),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_endpoint() -> RdmaQpEndpoint {
        RdmaQpEndpoint {
            registration_domain: 1,
            qp_num: 42,
            bandwidth_bps: None,
            port_num: 1,
            gid_index: 0,
            lid: 1,
            gid: ibv_gid::default(),
            link_layer: LinkLayer::InfiniBand,
            active_mtu: ibv_mtu::IBV_MTU_1024,
            psn: 0,
            rd_atomic_cap: 16,
        }
    }

    #[test]
    fn endpoint_speed_is_optional_in_named_messagepack() {
        let mut endpoint = valid_endpoint();
        for speed in [None, Some(100_000_000_000)] {
            endpoint.bandwidth_bps = speed;
            let wire = rmp_serde::to_vec_named(&endpoint).unwrap();
            let key = b"bandwidth_bps";
            assert_eq!(wire.windows(key.len()).any(|w| w == key), speed.is_some());
            let decoded: RdmaQpEndpoint = rmp_serde::from_slice(&wire).unwrap();
            assert_eq!(decoded.bandwidth_bps, speed);
        }
    }

    fn prepared_connection() -> (PrepareConnectionRequest, PrepareConnectionResponse) {
        let request = PrepareConnectionRequest {
            session: SessionRequest::OpenBatch([7, 11]),
            managed: false,
            attempt_id: 11,
            endpoint: valid_endpoint(),
            source_device: "initiator_0".into(),
            same_connectivity_domain: true,
            target: DeviceSelection {
                device_name: "acceptor_0".into(),
                port_num: 2,
                gid_index: 3,
            },
            limits: RdmaConnectionLimits {
                max_send_wr: 80,
                max_recv_wr: 4,
                recv_queue_len: 4,
                max_msg_size: 64 * 1024,
                max_body_bytes: ruapc_wire::MAX_BODY_BYTES,
            },
            traffic_class: 0,
            service_level: 0,
        };
        let response = PrepareConnectionResponse {
            session_token: [42, 43],
            endpoint: RdmaQpEndpoint {
                qp_num: 43,
                port_num: request.target.port_num,
                gid_index: request.target.gid_index,
                ..valid_endpoint()
            },
            lease: ConnectionLease {
                attempt_id: request.attempt_id,
                accepted_connection_id: 12,
            },
            limits: RdmaConnectionLimits {
                max_send_wr: 4,
                max_recv_wr: 80,
                ..request.limits
            },
        };
        (request, response)
    }

    #[test]
    fn prepare_advertises_managed_callbacks_only_when_enabled() {
        let (mut request, _) = prepared_connection();
        for managed in [false, true] {
            request.managed = managed;
            let wire = rmp_serde::to_vec_named(&request).unwrap();
            let fields: serde_json::Value = rmp_serde::from_slice(&wire).unwrap();
            assert_eq!(fields.get("managed").is_some(), managed);
            let decoded: PrepareConnectionRequest = rmp_serde::from_slice(&wire).unwrap();
            assert_eq!(decoded.managed, managed);
        }
    }

    #[test]
    fn prepare_carries_the_initiators_service_level() {
        let (mut request, _) = prepared_connection();
        request.traffic_class = 104;
        for level in [0, 3, 15] {
            request.service_level = level;
            let wire = rmp_serde::to_vec_named(&request).unwrap();
            let decoded: PrepareConnectionRequest = rmp_serde::from_slice(&wire).unwrap();
            assert_eq!(decoded.traffic_class, 104);
            assert_eq!(decoded.service_level, level);
            decoded.validate().unwrap();
        }
        let mut fields = serde_json::to_value(&request).unwrap();
        fields.as_object_mut().unwrap().remove("service_level");
        assert!(serde_json::from_value::<PrepareConnectionRequest>(fields).is_err());
        request.service_level = 16;
        let err = request.validate().unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidArgument);
        assert!(err.msg.contains("service_level"));
    }

    #[test]
    fn endpoint_accepts_native_ib_without_gid_and_unicast_roce_addresses() {
        let endpoint = valid_endpoint();
        endpoint.validate().unwrap();
        for address in ["fe80::1", "::ffff:192.0.2.1", "2001:db8:1::"] {
            RdmaQpEndpoint {
                link_layer: LinkLayer::Ethernet,
                lid: 0,
                gid: serde_json::from_value(serde_json::json!(address)).unwrap(),
                ..endpoint
            }
            .validate()
            .unwrap();
        }
        RdmaQpEndpoint {
            qp_num: 0xFF_FFFF,
            psn: 0xFF_FFFF,
            rd_atomic_cap: 1,
            lid: 0xBFFF,
            ..endpoint
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn endpoint_rejects_invalid_wire_values_before_qp_setup() {
        let endpoint = valid_endpoint();
        for (invalid, field) in [
            (
                RdmaQpEndpoint {
                    registration_domain: 0,
                    ..endpoint
                },
                "registration_domain",
            ),
            (
                RdmaQpEndpoint {
                    qp_num: 0,
                    ..endpoint
                },
                "qp_num",
            ),
            (
                RdmaQpEndpoint {
                    qp_num: 0x100_0000,
                    ..endpoint
                },
                "qp_num",
            ),
            (
                RdmaQpEndpoint {
                    psn: 0x100_0000,
                    ..endpoint
                },
                "psn",
            ),
            (
                RdmaQpEndpoint {
                    port_num: 0,
                    ..endpoint
                },
                "port_num",
            ),
            (
                RdmaQpEndpoint {
                    rd_atomic_cap: 0,
                    ..endpoint
                },
                "rd_atomic_cap",
            ),
            (
                RdmaQpEndpoint {
                    rd_atomic_cap: 17,
                    ..endpoint
                },
                "rd_atomic_cap",
            ),
            (
                RdmaQpEndpoint {
                    link_layer: LinkLayer::Unspecified,
                    ..endpoint
                },
                "link_layer",
            ),
            (RdmaQpEndpoint { lid: 0, ..endpoint }, "lid"),
            (
                RdmaQpEndpoint {
                    lid: 0xC000,
                    ..endpoint
                },
                "lid",
            ),
            (
                RdmaQpEndpoint {
                    link_layer: LinkLayer::Ethernet,
                    ..endpoint
                },
                "gid",
            ),
            (
                RdmaQpEndpoint {
                    link_layer: LinkLayer::Ethernet,
                    gid: serde_json::from_value(serde_json::json!("ff02::1")).unwrap(),
                    ..endpoint
                },
                "gid",
            ),
        ] {
            let err = invalid.validate().unwrap_err();
            assert_eq!(err.kind, ErrorKind::InvalidArgument);
            assert!(err.msg.contains(field), "{err}");
        }
    }

    #[test]
    fn endpoint_wire_format_rejects_unknown_mtu() {
        let mut endpoint = serde_json::to_value(valid_endpoint()).unwrap();
        endpoint["active_mtu"] = serde_json::json!("IBV_MTU_8192");
        assert!(serde_json::from_value::<RdmaQpEndpoint>(endpoint).is_err());
    }

    #[test]
    fn prepare_requires_an_explicit_session_and_a_matching_join_token() {
        let (mut request, response) = prepared_connection();
        response.validate_for(&request).unwrap();
        let mut legacy = serde_json::to_value(&request).unwrap();
        legacy.as_object_mut().unwrap().remove("session");
        assert!(serde_json::from_value::<PrepareConnectionRequest>(legacy).is_err());

        request.session = SessionRequest::Join(response.session_token);
        let encoded = rmp_serde::to_vec_named(&request).unwrap();
        let decoded = rmp_serde::from_slice::<PrepareConnectionRequest>(&encoded).unwrap();
        assert_eq!(decoded.session, request.session);
        response.validate_for(&decoded).unwrap();
        for session_token in [[0; 2], [43, 42]] {
            let err = PrepareConnectionResponse {
                session_token,
                ..response
            }
            .validate_for(&request)
            .unwrap_err();
            assert!(err.msg.contains("session"), "{err}");
        }
        request.session = SessionRequest::OpenBatch([7, 11]);
        assert!(
            PrepareConnectionResponse {
                session_token: [0; 2],
                ..response
            }
            .validate_for(&request)
            .is_err()
        );
    }

    #[test]
    fn batch_open_requires_a_distinct_server_token() {
        let (mut request, response) = prepared_connection();
        request.session = SessionRequest::OpenBatch([11, 22]);
        let bytes = rmp_serde::to_vec_named(&request).unwrap();
        let decoded: PrepareConnectionRequest = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(decoded.session, request.session);
        response.validate_for(&decoded).unwrap();
        for session_token in [[0; 2], [11, 22]] {
            let invalid = PrepareConnectionResponse {
                session_token,
                ..response
            };
            assert!(invalid.validate_for(&request).is_err());
        }
        request.session = SessionRequest::OpenBatch([0; 2]);
        assert!(response.validate_for(&request).is_err());
    }

    #[test]
    fn prepare_response_requires_correlated_nonzero_lease() {
        let (request, response) = prepared_connection();
        response.validate_for(&request).unwrap();
        for lease in [
            ConnectionLease {
                attempt_id: 0,
                ..response.lease
            },
            ConnectionLease {
                attempt_id: request.attempt_id + 1,
                ..response.lease
            },
            ConnectionLease {
                accepted_connection_id: 0,
                ..response.lease
            },
        ] {
            let err = PrepareConnectionResponse { lease, ..response }
                .validate_for(&request)
                .unwrap_err();
            assert!(err.msg.contains("lease"), "{err}");
        }
    }

    #[test]
    fn prepare_response_requires_valid_endpoint_on_selected_port_and_link() {
        let (request, response) = prepared_connection();
        for endpoint in [
            RdmaQpEndpoint {
                port_num: 1,
                ..response.endpoint
            },
            RdmaQpEndpoint {
                gid_index: 0,
                ..response.endpoint
            },
            RdmaQpEndpoint {
                psn: 0x100_0000,
                ..response.endpoint
            },
            RdmaQpEndpoint {
                link_layer: LinkLayer::Ethernet,
                gid: serde_json::from_value(serde_json::json!("fe80::1")).unwrap(),
                ..response.endpoint
            },
        ] {
            assert!(
                PrepareConnectionResponse {
                    endpoint,
                    ..response
                }
                .validate_for(&request)
                .is_err()
            );
        }
    }

    #[test]
    fn prepare_response_rejects_changed_or_unmirrored_limits() {
        let (request, response) = prepared_connection();
        for limits in [
            request.limits,
            RdmaConnectionLimits {
                max_send_wr: 5,
                ..response.limits
            },
            RdmaConnectionLimits {
                max_recv_wr: 79,
                ..response.limits
            },
            RdmaConnectionLimits {
                recv_queue_len: 3,
                ..response.limits
            },
            RdmaConnectionLimits {
                max_msg_size: 32 * 1024,
                ..response.limits
            },
            RdmaConnectionLimits {
                max_body_bytes: 32 * 1024 * 1024,
                ..response.limits
            },
            RdmaConnectionLimits {
                max_body_bytes: 0,
                ..response.limits
            },
        ] {
            let err = PrepareConnectionResponse { limits, ..response }
                .validate_for(&request)
                .unwrap_err();
            assert!(err.msg.contains("limits"), "{err}");
            assert!(err.msg.contains("discovery"), "{err}");
        }
    }

    #[test]
    fn asymmetric_limits_are_mirrored_between_peers() {
        let initiator = RdmaConnectionLimits {
            max_send_wr: 96,
            max_recv_wr: 24,
            recv_queue_len: 20,
            max_msg_size: 256 * 1024,
            max_body_bytes: ruapc_wire::MAX_BODY_BYTES,
        };
        let acceptor = RdmaConnectionLimits {
            max_send_wr: 4,
            max_recv_wr: 80,
            recv_queue_len: 8,
            max_msg_size: 64 * 1024,
            max_body_bytes: 16 * 1024 * 1024,
        };

        let initiator_resolved = initiator.negotiate(acceptor).unwrap();
        let acceptor_resolved = acceptor.negotiate(initiator_resolved).unwrap();

        assert_eq!(initiator_resolved.max_send_wr, 80);
        assert_eq!(initiator_resolved.max_recv_wr, 4);
        assert_eq!(acceptor_resolved.max_send_wr, 4);
        assert_eq!(acceptor_resolved.max_recv_wr, 80);
        assert_eq!(initiator_resolved.recv_queue_len, 4);
        assert_eq!(acceptor_resolved.recv_queue_len, 4);
        assert_eq!(initiator_resolved.max_msg_size, 64 * 1024);
        assert_eq!(acceptor_resolved.max_msg_size, 64 * 1024);
        assert_eq!(initiator_resolved.max_body_bytes, 16 * 1024 * 1024);
        assert_eq!(acceptor_resolved.max_body_bytes, 16 * 1024 * 1024);
    }

    #[test]
    fn receive_queue_negotiation_stays_symmetric_when_send_is_smaller() {
        let initiator = RdmaConnectionLimits {
            max_send_wr: 4,
            max_recv_wr: 96,
            recv_queue_len: 20,
            max_msg_size: 256 * 1024,
            max_body_bytes: ruapc_wire::MAX_BODY_BYTES,
        };
        let acceptor = RdmaConnectionLimits {
            max_send_wr: 80,
            max_recv_wr: 24,
            recv_queue_len: 20,
            max_msg_size: 64 * 1024,
            max_body_bytes: ruapc_wire::MAX_BODY_BYTES,
        };

        let initiator_resolved = initiator.negotiate(acceptor).unwrap();
        let acceptor_resolved = acceptor.negotiate(initiator_resolved).unwrap();

        assert_eq!(initiator_resolved.recv_queue_len, 4);
        assert_eq!(acceptor_resolved.recv_queue_len, 4);
        assert_eq!(
            initiator_resolved.recv_queue_len,
            acceptor_resolved.recv_queue_len
        );
    }

    #[test]
    fn rejects_negotiated_limits_too_small_for_the_runtime() {
        let local = RdmaConnectionLimits {
            max_send_wr: 64,
            max_recv_wr: 64,
            recv_queue_len: 8,
            max_msg_size: 256 * 1024,
            max_body_bytes: ruapc_wire::MAX_BODY_BYTES,
        };

        for peer in [
            RdmaConnectionLimits {
                max_send_wr: 1,
                ..local
            },
            RdmaConnectionLimits {
                max_recv_wr: 1,
                ..local
            },
            RdmaConnectionLimits {
                recv_queue_len: 1,
                ..local
            },
            RdmaConnectionLimits {
                max_msg_size: RdmaConnectionTuningConfig::MIN_MAX_MSG_SIZE - 1,
                ..local
            },
        ] {
            let err = local.negotiate(peer).unwrap_err();
            assert_eq!(err.kind, ErrorKind::InvalidArgument);
        }
    }

    #[test]
    fn omitted_large_message_limit_selects_inline_only_in_both_directions() {
        let disabled = RdmaConnectionLimits {
            max_send_wr: 32,
            max_recv_wr: 64,
            recv_queue_len: 8,
            max_msg_size: 64 * 1024,
            max_body_bytes: 0,
        };
        let encoded = rmp_serde::to_vec_named(&disabled).unwrap();
        let fields: serde_json::Value = rmp_serde::from_slice(&encoded).unwrap();
        assert!(fields.get("max_body_bytes").is_none());
        let decoded: RdmaConnectionLimits = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(decoded.max_body_bytes, 0);

        let enabled = RdmaConnectionLimits {
            max_body_bytes: ruapc_wire::MAX_BODY_BYTES,
            ..disabled
        };
        let encoded = rmp_serde::to_vec_named(&enabled).unwrap();
        let decoded: RdmaConnectionLimits = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(decoded.max_body_bytes, 1 << 32);
        assert_eq!(decoded.negotiate(enabled).unwrap().max_body_bytes, 1 << 32);
        for (initiator, acceptor) in [(disabled, enabled), (enabled, disabled)] {
            let resolved = initiator.negotiate(acceptor).unwrap();
            assert_eq!(resolved.max_body_bytes, 0);
            assert_eq!(acceptor.negotiate(resolved).unwrap().max_body_bytes, 0);
        }
    }

    #[test]
    fn body_limits_cover_inline_messages_and_include_four_gibibytes() {
        let limits = prepared_connection().0.limits;
        for max_body_bytes in [
            u64::from(limits.max_msg_size) - 1,
            ruapc_wire::MAX_BODY_BYTES + 1,
        ] {
            assert!(
                RdmaConnectionLimits {
                    max_body_bytes,
                    ..limits
                }
                .validate()
                .is_err()
            );
        }
        RdmaConnectionLimits {
            max_body_bytes: 0,
            ..limits
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn inline_only_limits_enforce_the_shared_complete_frame_boundary() {
        let mut limits = RdmaConnectionLimits {
            max_body_bytes: 0,
            ..prepared_connection().0.limits
        };
        for limit in [
            RdmaConnectionTuningConfig::MIN_MAX_MSG_SIZE,
            RdmaConnectionTuningConfig::MAX_INLINE_FRAME_SIZE,
        ] {
            limits.max_msg_size = limit;
            limits.validate().unwrap();
            assert_eq!(limits.negotiate(limits).unwrap().max_msg_size, limit);
        }
        for limit in [
            RdmaConnectionTuningConfig::MIN_MAX_MSG_SIZE - 1,
            RdmaConnectionTuningConfig::MAX_INLINE_FRAME_SIZE + 1,
            u32::MAX,
        ] {
            limits.max_msg_size = limit;
            assert_eq!(
                limits.validate().unwrap_err().kind,
                ErrorKind::InvalidArgument
            );
            assert_eq!(
                limits.negotiate(limits).unwrap_err().kind,
                ErrorKind::InvalidArgument
            );
        }
    }
}
