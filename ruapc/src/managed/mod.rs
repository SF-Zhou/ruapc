//! Linux client-side RDMA management. Set
//! [`SocketPoolConfig::rdma_manager_sock`](crate::SocketPoolConfig::rdma_manager_sock)
//! to connect to a local `ruapcd` before allocating any buffers.

mod admission;
#[cfg(feature = "rdma")]
mod scheduler;
#[cfg(feature = "rdma")]
pub(crate) use admission::Permit;
#[cfg(feature = "rdma")]
pub(crate) use scheduler::Reservation;
mod client;
mod grant;
mod ids;
#[cfg(feature = "rdma")]
pub(crate) use ids::{ID_ALIGN, ID_COUNT};
mod protocol;
mod stream;
mod watchdog;
pub(crate) use client::{CallbackRoute, Manager, RecoveryRoute};
pub(crate) use grant::Grant;
pub(crate) use protocol::Direction;
#[cfg(feature = "rdma")]
pub(crate) use protocol::HEADROOM;
#[cfg(feature = "rdma")]
mod daemon;
#[cfg(feature = "rdma")]
pub use daemon::serve;
#[cfg(feature = "rdma")]
pub(crate) use daemon::{Attachments, Completion, Completions, Forward, Peer, Receipt, ReplyBatch};
#[cfg(feature = "rdma")]
#[doc(hidden)]
pub use daemon::{admin, serve_with_admin};

#[cfg(all(feature = "rdma", feature = "test-support"))]
#[doc(hidden)]
pub mod test_utils;
