//! Linux client-side RDMA management. Set
//! [`SocketPoolConfig::rdma_manager_sock`](crate::SocketPoolConfig::rdma_manager_sock)
//! to connect to a local `ruapcd` before allocating any buffers.

mod admission;
pub mod diagnostics;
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
#[cfg(feature = "rdma")]
pub(crate) use protocol::request_headroom;
#[cfg(feature = "rdma")]
mod daemon;
#[cfg(feature = "rdma")]
pub use daemon::serve;
#[cfg(feature = "rdma")]
#[doc(hidden)]
pub use daemon::serve_with_diagnostics;
#[cfg(feature = "rdma")]
pub(crate) use daemon::{
    Attachments, Completion, Completions, Forward, Peer, Receipt, ReplyBatch, ReplyDestination,
};

#[cfg(test)]
pub(crate) fn full_metadata() -> crate::Metadata {
    let mut map = crate::Metadata::new();
    map.insert("a", [0xff; 4096]).unwrap();
    map.insert("b", [0; 4085]).unwrap();
    assert_eq!(map.encoded_len(), crate::Metadata::MAX_ENCODED_LEN);
    map
}

#[cfg(all(feature = "rdma", feature = "test-support"))]
#[doc(hidden)]
pub mod test_utils;
