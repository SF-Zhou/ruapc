/// Socket abstraction layer.
mod socket;
pub use socket::Socket;

mod channel;
mod outbound;
pub(crate) use outbound::{Outbound, OutboundQueue};
mod send_queue;
#[cfg(all(feature = "rdma", target_os = "linux"))]
pub(crate) use send_queue::TrySubmit;
#[cfg(test)]
pub(crate) mod test_util;
pub(crate) use send_queue::{SendRequest, SubmitError, SubmitResult, reserve_send, wait_for_slot};
mod connect;
pub(crate) use channel::ChannelConnection;
#[cfg(test)]
pub(crate) use channel::MAX_DEFERRED_RESPONSES;
mod lifecycle;
pub(crate) use lifecycle::ConnectionLifecycle;

mod endpoint;
pub use endpoint::{Endpoint, ListenMode, Transport};

/// Socket pool configuration.
mod config;
pub use config::{RdmaQos, SocketPoolConfig};

/// Socket pool management.
mod socket_pool;
pub(crate) use socket_pool::{AcquireOptions, Acquired};
pub use socket_pool::{RawStream, SocketPool};

/// HTTP transport implementation.
pub mod http;
/// TCP transport implementation.
pub mod tcp;
/// WebSocket transport implementation.
pub mod ws;
