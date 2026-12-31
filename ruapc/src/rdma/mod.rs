mod config;
#[cfg(target_os = "linux")]
mod numa;
pub use config::{
    RdmaConnectionTuningConfig, RdmaMaintenanceConfig, RdmaPathPolicyConfig, RdmaPeerPoolConfig,
    RdmaPollingConfig, RdmaProbeConfig, RdmaQueuePairConfig, RdmaRemoteMemoryConfig,
    RdmaSocketPoolConfig, RdmaSubnetDomains,
};
pub use ruapc_rdma_policy::RdmaSubnetPolicy;

mod endpoint;
pub(crate) use endpoint::{
    ConnectionLease, DeviceSelection, PrepareConnectionRequest, PrepareConnectionResponse,
    RdmaConnectionConfig, RdmaConnectionLimits, RdmaQpEndpoint,
};

pub use crate::rdma_report::{
    RdmaConnDirection, RdmaCqLoad, RdmaDeviceLoad, RdmaNicInfo, RdmaPathEntry, RdmaPathInfo,
    RdmaPathReport, StripePhase,
};

mod rate_limiter;
#[cfg(feature = "metrics")]
mod read_metrics;
pub(crate) use rate_limiter::{RdmaBandwidthLimiter, RecvReservations, SendReservations};

mod source_admission;
pub(crate) use source_admission::{PeerReadGrants, SourceAdmission, SourceGuard, SourceWait};

mod rdma_device;
pub use rdma_device::RdmaDevice;

mod rdma_device_refresher;
pub(crate) use rdma_device_refresher::start_device_refresher;

mod rdma_service;
pub(crate) use rdma_service::{RdmaPeerAdvertisement, RdmaService};

mod probe;
pub(crate) use probe::probe_connection;

mod rdma_state;
pub(crate) use rdma_state::{RdmaState, SendPermit};

mod poller;
#[cfg(feature = "test-support")]
pub(crate) use poller::CqHold;
pub(crate) use poller::{DevicePollers, PollerConfig, RegisterConn};

mod session;
#[cfg(target_os = "linux")]
pub(crate) use session::ManagedTraffic;
pub(crate) use session::RdmaSession;

mod rdma_socket;
pub(crate) use rdma_socket::{RdmaSocket, RdmaSocketConfig};

mod rdma_socket_pool;
#[cfg(feature = "test-support")]
pub(crate) use rdma_socket_pool::InboundRtrFault;
pub(crate) use rdma_socket_pool::{ConnCountGuard, RdmaSocketPool, SessionUse};

#[cfg(test)]
pub(crate) mod test_utils;
