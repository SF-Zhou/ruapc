//! Linux client-side RDMA management. Set
//! [`SocketPoolConfig::rdma_manager_sock`](crate::SocketPoolConfig::rdma_manager_sock)
//! to connect to a local `ruapcd` before allocating any buffers.

mod admission;
mod client;
mod grant;
mod ids;
mod protocol;
mod stream;
mod watchdog;
pub(crate) use client::{CallbackRoute, Manager, RecoveryRoute};
pub(crate) use grant::Grant;
pub(crate) use protocol::Direction;
