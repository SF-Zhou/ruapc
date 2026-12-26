use std::{num::NonZeroU64, sync::Arc, time::Duration};

use ruapc_bufpool::RemoteBufferInfo;
use ruapc_rdma::{DeviceInfo, Gid, LinkLayer, Port};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{
    Context, CopyOp, Error, ErrorKind, MsgMeta, Result, Socket,
    core::ContextEndpoint,
    rdma::{self, RdmaSocket, RdmaSocketPoolConfig},
    service,
};

/// Version of the RDMA bootstrap protocol.
pub(crate) const RDMA_BOOTSTRAP_PROTOCOL_VERSION: u32 = 6;

fn port_is_connectable(port: &Port) -> bool {
    port.is_usable() && (!port.port_attr.link_layer.is_ethernet() || !port.gids.is_empty())
}

/// Port information advertised for RDMA connection negotiation.
///
/// Deliberately kept independent of the `ibv_*` structures generated from
/// the ibverbs headers: it carries exactly the fields the peer needs to
/// select a port/GID pair, nothing else. Only usable ports (active, with an
/// InfiniBand or Ethernet link layer) are advertised, so no port state
/// travels on the wire.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Clone)]
pub struct RdmaPortInfo {
    /// Port number (1-based).
    pub port_num: u8,
    /// Link layer type (InfiniBand or Ethernet).
    pub link_layer: LinkLayer,
    /// Usable GIDs of this port (filtered at collection time).
    pub gids: Vec<Gid>,
}

/// RDMA device information for connection negotiation.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Clone)]
pub struct RdmaDeviceInfo {
    /// Device name (e.g., "mlx5_0").
    pub name: String,
    /// Live RDMA connections (outbound + inbound) currently on this device.
    /// Advertised so that clients can prefer less-loaded server NICs.
    pub active_connections: u32,
    /// Server-advertised per-connection RDMA resource limits for this device.
    pub limits: rdma::RdmaConnectionLimits,
    /// Usable ports on this device.
    pub ports: Vec<RdmaPortInfo>,
}

impl RdmaDeviceInfo {
    fn from_device_info(
        info: &DeviceInfo,
        config: &RdmaSocketPoolConfig,
        active_connections: u32,
    ) -> Option<Self> {
        let ports: Vec<_> = info
            .ports
            .iter()
            .filter(|port| port_is_connectable(port))
            .map(|port| RdmaPortInfo {
                port_num: port.port_num,
                link_layer: port.port_attr.link_layer,
                gids: port.gids.clone(),
            })
            .collect();
        if ports.is_empty() {
            return None;
        }
        let max_send_wr = config
            .connection
            .qp
            .max_send_wr
            .min(info.device_attr.max_qp_wr as u32);
        let max_recv_wr = config
            .connection
            .qp
            .max_recv_wr
            .min(info.device_attr.max_qp_wr as u32);
        Some(Self {
            name: info.name.clone(),
            active_connections,
            limits: rdma::RdmaConnectionLimits {
                max_send_wr,
                max_recv_wr,
                recv_queue_len: config.connection.recv_queue_len.min(max_recv_wr),
                max_msg_size: config.connection.max_msg_size,
                max_large_msg_size: config.connection.max_large_msg_size,
            },
            ports,
        })
    }
}

/// Information about available RDMA devices in the system.
///
/// This structure is exchanged between client and server during
/// RDMA connection negotiation. It contains only the minimal
/// information needed to select a compatible device/port/GID pair.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Clone)]
pub struct RdmaPeerAdvertisement {
    /// Bootstrap wire protocol version understood by this peer.
    pub protocol_version: u32,
    /// List of available RDMA devices with connection-relevant info
    pub devices: Vec<RdmaDeviceInfo>,
}

impl RdmaPeerAdvertisement {
    /// Build an advertisement from the full device info list.
    ///
    /// Only usable ports are advertised. Device discovery has already
    /// filtered the GID tables.
    pub(crate) fn from_devices(
        devices: &[super::RdmaDevice],
        config: &RdmaSocketPoolConfig,
        conn_counts: &[std::sync::atomic::AtomicUsize],
    ) -> Self {
        RdmaPeerAdvertisement {
            protocol_version: RDMA_BOOTSTRAP_PROTOCOL_VERSION,
            devices: devices
                .iter()
                .enumerate()
                .filter_map(|(index, d)| {
                    let info = d.info();
                    let active_connections = conn_counts
                        .get(index)
                        .map(|c| c.load(std::sync::atomic::Ordering::Acquire))
                        .unwrap_or(0)
                        .try_into()
                        .unwrap_or(u32::MAX);
                    RdmaDeviceInfo::from_device_info(&info, config, active_connections)
                })
                .collect(),
        }
    }
}

pub(super) const PROBE_BYTES: usize = std::mem::size_of::<u64>();

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub(crate) struct ProbeReply {
    pub(crate) rpc_nonce: u64,
    pub(crate) read_nonce: u64,
}

/// Identifies a live session attachment and the limiting budget of this probe.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub(crate) struct ReadRegionsRequest {
    pub(crate) request_id: u64,
    /// An early shaper refusal should report the reader's independent watchdog.
    pub(crate) read_timeout_limited: bool,
}

/// Identity of an activated path as seen by the acceptor.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub(crate) struct CheckPathRequest {
    pub(crate) session_token: [u64; 2],
    pub(crate) accepted_id: u64,
}

/// Presence alone says nothing about transport progress.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub(crate) enum PathStatus {
    Present,
    PathGone,
    SessionGone,
}

/// Bootstrap command addressed to one accepted QP in a negotiated generation.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema)]
pub(crate) struct DrainPathRequest {
    pub(crate) session_token: [u64; 2],
    pub(crate) accepted_id: u64,
    pub(crate) grace_ms: u64,
}

impl DrainPathRequest {
    pub(crate) fn for_path(path: &RdmaSocket, grace_ms: u64) -> Self {
        Self {
            session_token: path.session.token,
            accepted_id: path.accepted_id,
            grace_ms,
        }
    }
}

/// An immutable serialized payload exposed for READ on this connection.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub(crate) struct LargePayloadOffer {
    pub(crate) transfer_id: u64,
    pub(crate) payload_len: u64,
    pub(crate) regions: Vec<RemoteBufferInfo>,
    #[schemars(with = "PayloadMetadataSchema")]
    pub(crate) meta: MsgMeta,
}

// Schema-only projection: wire metadata has no dependency on schema generation.
// Keep these wire shapes and defaults aligned with ruapc_wire::MsgMeta;
// Vec projects the array representation of its ThinVec of read regions.
#[derive(JsonSchema)]
#[allow(dead_code)]
struct PayloadMetadataSchema {
    #[schemars(default)]
    method: String,
    #[schemars(default)]
    flags: u8,
    #[schemars(default)]
    msgid: u64,
    #[schemars(default, skip_serializing_if = "Option::is_none")]
    parent_msgid: Option<NonZeroU64>,
    #[schemars(default)]
    read_regions: Vec<RemoteBufferInfo>,
    #[schemars(default)]
    write_len: u64,
    #[schemars(default)]
    timeout_ms: u32,
}

/// Identifies a source whose READs have settled, or were never posted.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub(crate) struct FinishPayloadRequest {
    pub(crate) transfer_id: u64,
}

/// Service interface for RDMA operations.
///
/// Manages RDMA connections, queries device information, checks connection
/// health, and transfers connection-owned serialized payloads. Payload methods
/// require delivery through the established RDMA connection. All methods share
/// the configured handler concurrency limit.
#[service]
pub(crate) trait RdmaService {
    /// Discovers the peer's connectable RDMA devices and limits.
    async fn discover(&self, ctx: &Context, _: &()) -> Result<rdma::RdmaPeerAdvertisement>;

    /// Prepares an RDMA connection with the selected acceptor endpoint.
    async fn prepare_connection(
        &self,
        ctx: &Context,
        request: &rdma::PrepareConnectionRequest,
    ) -> Result<rdma::PrepareConnectionResponse>;

    /// Best-effort idempotent cleanup when the initiator abandons a prepared
    /// connection before activating it. The bootstrap service assumes a
    /// trusted control plane; the lease correlates lifecycle state but does
    /// not authenticate the caller.
    async fn cancel_connection(&self, ctx: &Context, lease: &rdma::ConnectionLease) -> Result<()>;

    /// Checks RPC delivery and reads the attached nonce over the same RDMA connection.
    async fn probe(&self, ctx: &Context, nonce: &u64) -> Result<ProbeReply>;

    /// Retires another path in the same session by its acceptor connection ID.
    async fn retire_path(&self, ctx: &Context, accepted_id: &u64) -> Result<()>;

    /// Activates a staged QP over its own physical connection.
    async fn activate_path(&self, ctx: &Context, _: &()) -> Result<()>;

    /// Starts a bounded drain over the group's bootstrap transport.
    async fn drain_path(&self, ctx: &Context, notice: &DrainPathRequest) -> Result<()>;

    /// Checks membership without sending work on a stalled QP.
    async fn check_path(&self, ctx: &Context, request: &CheckPathRequest) -> Result<PathStatus>;

    /// Exports a session request's source for this QP's local device.
    async fn read_regions(
        &self,
        ctx: &Context,
        request: &ReadRegionsRequest,
    ) -> Result<Vec<RemoteBufferInfo>>;

    /// Starts receiving a serialized payload on the incoming RDMA connection.
    async fn offer(&self, ctx: &Context, offer: &LargePayloadOffer) -> Result<()>;

    /// Releases a settled source and reports whether its payload remains valid.
    async fn finish(&self, ctx: &Context, request: &FinishPayloadRequest) -> Result<bool>;
}

/// Default implementation of `RdmaService` for the unit type.
///
/// Connection management delegates to the socket pool; payload transfers and
/// health probes operate on the incoming RDMA socket.
impl RdmaService for () {
    /// Retrieves RDMA device information from the socket pool.
    async fn discover(&self, ctx: &Context, (): &()) -> Result<rdma::RdmaPeerAdvertisement> {
        ctx.state.socket_pool.rdma_peer_advertisement()
    }

    /// Prepares an RDMA connection using the socket pool.
    async fn prepare_connection(
        &self,
        ctx: &Context,
        request: &rdma::PrepareConnectionRequest,
    ) -> Result<rdma::PrepareConnectionResponse> {
        ctx.state
            .socket_pool
            .rdma_prepare_connection(request, &ctx.state)
    }

    async fn cancel_connection(&self, ctx: &Context, lease: &rdma::ConnectionLease) -> Result<()> {
        ctx.state.socket_pool.rdma_cancel_connection(lease)
    }

    async fn probe(&self, ctx: &Context, nonce: &u64) -> Result<ProbeReply> {
        control_socket(ctx)?;
        if ctx.remote_read_space()?.total_len() != PROBE_BYTES as u64 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA probe requires exactly eight bytes of read space".into(),
            ));
        }
        let mut destination = ctx
            .state
            .buffer_pool
            .allocate(PROBE_BYTES)
            .map_err(|error| Error::new(ErrorKind::InvalidArgument, error.to_string()))?;
        destination.set_len(PROBE_BYTES);
        let destinations = ctx
            .remote_read(&[CopyOp::new(0, 0, PROBE_BYTES as u64)], vec![destination])
            .await?;
        let mut read_bytes = [0; PROBE_BYTES];
        read_bytes.copy_from_slice(&destinations[0]);
        Ok(ProbeReply {
            rpc_nonce: *nonce,
            read_nonce: u64::from_le_bytes(read_bytes),
        })
    }

    async fn retire_path(&self, ctx: &Context, accepted_id: &u64) -> Result<()> {
        if let Some(sibling) = control_sibling(control_socket(ctx)?, *accepted_id)? {
            sibling.retire_from_peer();
        }
        Ok(())
    }

    async fn activate_path(&self, ctx: &Context, _: &()) -> Result<()> {
        let path = control_socket(ctx)?;
        if path.direction != rdma::RdmaConnDirection::Inbound {
            return Err(ErrorKind::InvalidArgument.into());
        }
        ctx.state
            .socket_pool
            .rdma_pool()
            .ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "RDMA is not enabled".into()))?
            .activate_candidate(path)
    }

    async fn drain_path(&self, ctx: &Context, notice: &DrainPathRequest) -> Result<()> {
        bootstrap_pool(ctx)?.drain_accepted(notice)
    }

    async fn check_path(&self, ctx: &Context, request: &CheckPathRequest) -> Result<PathStatus> {
        let pool = bootstrap_pool(ctx)?;
        if request.session_token == [0; 2] || request.accepted_id == 0 {
            return Err(ErrorKind::InvalidArgument.into());
        }
        // A missing join anchor or a draining member is not proof of loss.
        let Some(session) = pool.inbound_session(request.session_token) else {
            return Ok(PathStatus::SessionGone);
        };
        Ok(if session.member(request.accepted_id).is_some() {
            PathStatus::Present
        } else {
            PathStatus::PathGone
        })
    }

    async fn read_regions(
        &self,
        ctx: &Context,
        request: &ReadRegionsRequest,
    ) -> Result<Vec<RemoteBufferInfo>> {
        let socket = control_socket(ctx)?;
        let (source, deadline) = ctx
            .state
            .waiter
            .read_source(request.request_id, socket.session.conn_id)
            .ok_or_else(|| Error::kind(ErrorKind::Timeout))?;
        // Enforce both deadlines, but let the reader identify the limiting
        // budget for an early bandwidth refusal. The control RPC's remaining
        // time is rounded up to milliseconds and anchored again on arrival.
        let deadline = ctx.deadline.map_or(deadline, |parent| deadline.min(parent));
        source
            .regions(
                socket.device_index(),
                &socket.bandwidth_limiter,
                deadline,
                request.read_timeout_limited,
            )
            .await
    }

    async fn offer(&self, ctx: &Context, offer: &LargePayloadOffer) -> Result<()> {
        let socket = control_socket(ctx)?;
        let began = ctx
            .deadline()
            .and_then(|deadline| {
                deadline.checked_sub(Duration::from_millis(u64::from(ctx.msg_meta().timeout_ms)))
            })
            .ok_or_else(|| Error::kind(ErrorKind::InvalidArgument))?;
        socket.start_large_receive(offer.clone(), &ctx.state, began)
    }

    async fn finish(&self, ctx: &Context, request: &FinishPayloadRequest) -> Result<bool> {
        control_socket(ctx)?.finish_large(request.transfer_id, &ctx.state)
    }
}

fn bootstrap_pool(ctx: &Context) -> Result<&rdma::RdmaSocketPool> {
    if !matches!(
        &ctx.endpoint,
        ContextEndpoint::Connected(Socket::TCP(_) | Socket::HTTP(_) | Socket::WS(_))
    ) {
        return Err(ErrorKind::InvalidArgument.into());
    }
    ctx.state
        .socket_pool
        .rdma_pool()
        .ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "RDMA is not enabled".into()))
}

fn control_sibling(socket: &RdmaSocket, accepted_id: u64) -> Result<Option<Arc<RdmaSocket>>> {
    if accepted_id == socket.accepted_id || accepted_id == 0 {
        return Err(ErrorKind::InvalidArgument.into());
    }
    Ok(socket.session.member(accepted_id))
}

fn control_socket(ctx: &Context) -> Result<&Arc<RdmaSocket>> {
    ctx.rdma_control_path().ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidArgument,
            "RDMA control RPC requires an established RDMA connection and a physical QP binding"
                .into(),
        )
    })
}

pub(crate) fn is_payload_method(method: &str) -> bool {
    matches!(method, "RdmaService/offer" | "RdmaService/finish")
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use ruapc_memory::ReadSource;

    use super::*;
    use crate::{
        SocketPoolConfig, rdma::test_utils::RdmaConnection, remote_memory::serve_read_source,
        task::MemoryRoutes,
    };

    #[tokio::test]
    async fn key_refresh_preserves_the_readers_budget_after_wire_rounding() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let socket = &connection.socket;
        let mut buffer = state.buffer_pool.allocate(8).unwrap();
        buffer.set_len(8);
        let buffers = [buffer];
        let source = ReadSource::new(&buffers);
        let deadline = Instant::now() + Duration::from_secs(1);
        // Fill this port's burst so a new attachment cannot be admitted
        // before either deadline. No bytes are actually transferred.
        socket
            .bandwidth_limiter
            .reserve_send_delay(1 << 40, deadline)
            .unwrap();
        let ctx = socket.control_context(state.clone(), Some(deadline + Duration::from_millis(1)));
        for (source_deadline, read_timeout_limited, expected) in [
            (deadline, true, ErrorKind::RdmaReadTimeout),
            (deadline, false, ErrorKind::Timeout),
            (Instant::now(), true, ErrorKind::Timeout),
        ] {
            let (route, mut owner) = serve_read_source(&source);
            owner.set_admitted_ports(Default::default(), 8);
            let (request_id, _pending) = state.waiter.alloc_until(
                source_deadline,
                MemoryRoutes {
                    read_source: Some(route),
                    ..Default::default()
                },
            );
            state
                .waiter
                .bind_connection(request_id, socket.session.conn_id);
            let request = ReadRegionsRequest {
                request_id,
                read_timeout_limited,
            };
            let err = owner
                .drive(().read_regions(&ctx, &request))
                .await
                .unwrap_err();
            assert_eq!(err.kind, expected);
        }
        drop(ctx);
        connection.shutdown().await;
    }

    #[test]
    fn ethernet_advertisement_requires_a_gid() {
        let mut ethernet = Port {
            port_num: 1,
            port_attr: ruapc_rdma::ibv_port_attr {
                state: ruapc_rdma::ibv_port_state::IBV_PORT_ACTIVE,
                link_layer: LinkLayer::Ethernet,
                ..Default::default()
            },
            gids: Vec::new(),
        };
        assert!(!port_is_connectable(&ethernet));
        let config = RdmaSocketPoolConfig::default();
        let ethernet_only = DeviceInfo {
            name: "ethernet-only".into(),
            ports: vec![ethernet.clone()],
            ..Default::default()
        };
        assert!(RdmaDeviceInfo::from_device_info(&ethernet_only, &config, 0).is_none());

        ethernet.gids.push(Gid {
            index: 0,
            gid: ruapc_rdma::ibv_gid::default(),
            gid_type: ruapc_rdma::GidType::RoCEv2,
        });
        assert!(port_is_connectable(&ethernet));
        let ethernet_with_gid = DeviceInfo {
            name: "ethernet-with-gid".into(),
            ports: vec![ethernet],
            ..Default::default()
        };
        assert!(RdmaDeviceInfo::from_device_info(&ethernet_with_gid, &config, 0).is_some());

        let infiniband = Port {
            port_num: 1,
            port_attr: ruapc_rdma::ibv_port_attr {
                state: ruapc_rdma::ibv_port_state::IBV_PORT_ACTIVE,
                link_layer: LinkLayer::InfiniBand,
                ..Default::default()
            },
            gids: Vec::new(),
        };
        assert!(port_is_connectable(&infiniband));
    }

    #[tokio::test]
    async fn test_rdma_bootstrap_discover_returns_connectable_devices() {
        let config = SocketPoolConfig::default();
        let ctx = Context::create(&config).expect("failed to create RDMA context");
        let result = ().discover(&ctx, &()).await;
        assert!(result.is_ok());
        let advertisement = result.unwrap();
        assert_eq!(
            advertisement.protocol_version,
            RDMA_BOOTSTRAP_PROTOCOL_VERSION
        );
        assert!(!advertisement.devices.is_empty());
        assert!(
            advertisement
                .devices
                .iter()
                .all(|device| !device.ports.is_empty())
        );
        let lease = rdma::ConnectionLease {
            attempt_id: u64::MAX,
            accepted_connection_id: u64::MAX,
        };
        ().cancel_connection(&ctx, &lease).await.unwrap();
    }

    #[tokio::test]
    async fn test_rdma_bootstrap_prepare_non_rdma_returns_err() {
        // With a TCP pool, preparation propagates the socket-pool error.
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let endpoint = rdma::RdmaQpEndpoint {
            registration_domain: 1,
            qp_num: 0,
            port_num: 1,
            bandwidth_bps: None,
            gid_index: 0,
            gid: ruapc_rdma::ibv_gid::default(),
            lid: 0,
            link_layer: ruapc_rdma::LinkLayer::Ethernet,
            active_mtu: ruapc_rdma::ibv_mtu::IBV_MTU_512,
            psn: 0,
            rd_atomic_cap: 1,
        };
        let request = rdma::PrepareConnectionRequest {
            session: rdma::endpoint::SessionRequest::OpenBatch([1, 2]),
            attempt_id: 1,
            endpoint,
            source_device: "test".into(),
            same_connectivity_domain: false,
            target: rdma::DeviceSelection {
                device_name: "missing".into(),
                port_num: 1,
                gid_index: 0,
            },
            limits: rdma::RdmaConnectionLimits {
                max_send_wr: 64,
                max_recv_wr: 64,
                recv_queue_len: 64,
                max_msg_size: 1024 * 1024,
                max_large_msg_size: 0,
            },
            traffic_class: 0,
        };
        let result = ().prepare_connection(&ctx, &request).await;
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod payload_tests {
    use super::*;
    use crate::{Client, Endpoint, Router, Server, SocketPoolConfig, Transport};

    #[test]
    fn payload_metadata_schema_allows_an_optional_nonzero_parent() {
        let schema = schemars::schema_for!(PayloadMetadataSchema);
        let fields = &schema.as_value()["properties"];
        assert_eq!(fields["method"]["type"], "string");
        assert_eq!(fields["method"]["default"], "");
        let parent = &fields["parent_msgid"];
        assert_eq!(parent["minimum"], 1);
        assert!(parent.get("default").is_none());
        assert!(
            schema.as_value()["required"]
                .as_array()
                .is_none_or(|fields| fields.iter().all(|field| field != "parent_msgid"))
        );
    }

    #[test]
    fn payload_metadata_schema_advertises_an_optional_write_length() {
        let schema = schemars::schema_for!(PayloadMetadataSchema);
        let fields = &schema.as_value()["properties"];
        let write_len = &fields["write_len"];
        assert_eq!(write_len["type"], "integer");
        assert_eq!(write_len["format"], "uint64");
        assert_eq!(write_len["minimum"], 0);
        assert_eq!(write_len["default"], 0);
        assert!(fields.get("write_regions").is_none());
        assert!(
            schema.as_value()["required"]
                .as_array()
                .is_none_or(|fields| fields.iter().all(|field| field != "write_len"))
        );
    }

    fn offer() -> LargePayloadOffer {
        LargePayloadOffer {
            transfer_id: 1,
            payload_len: 1,
            regions: Vec::new(),
            meta: MsgMeta::default(),
        }
    }

    #[tokio::test]
    async fn payload_methods_reject_unconnected_and_tcp_contexts() {
        let config = SocketPoolConfig {
            rdma: None,
            ..Default::default()
        };
        let context = Context::create(&config).unwrap();
        let finish = FinishPayloadRequest { transfer_id: 1 };
        assert_eq!(
            ().offer(&context, &offer()).await.unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            ().finish(&context, &finish).await.unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        let server = Server::create(Router::default(), &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let context = context.with_endpoint(Endpoint::new(Transport::TCP, [address]).unwrap());
        for use_msgpack in [true, false] {
            let client = Client {
                use_msgpack,
                ..Default::default()
            };
            for error in [
                client.offer(&context, &offer()).await.unwrap_err(),
                client.finish(&context, &finish).await.unwrap_err(),
            ] {
                assert_eq!(error.kind, ErrorKind::InvalidArgument);
                assert!(error.msg.contains("established RDMA connection"));
            }
        }
        context.state.socket_pool.stop();
        context.state.socket_pool.join().await;
        server.stop();
        server.join().await;
    }
}
