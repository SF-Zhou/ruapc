use std::sync::Arc;
use std::time::Instant;

use ruapc_bufpool::RemoteBufferInfo;
#[cfg(feature = "rdma")]
use ruapc_wire::RdmaBinding;
use serde::Serialize;
use thin_vec::ThinVec;

use super::{ChannelConnection, lifecycle::DuplexSocket};
use crate::{Buffer, MsgMeta, Result, State, http::HttpSocket, tcp::TcpSocket, ws::WebSocket};
#[cfg(feature = "rdma")]
use crate::{
    Error, ErrorKind,
    rdma::{RdmaSocket, SendReservations},
};

/// Socket abstraction supporting multiple transport protocols.
///
/// The `Socket` enum provides a unified interface for different transport types:
/// - TCP: Raw TCP socket
/// - WS: WebSocket connection
/// - HTTP: HTTP/1.1 and HTTP/2 (h2c) connection
/// - RDMA: RDMA connection (requires "rdma" feature)
///
/// All socket types support the same `send` operation for transmitting messages.
#[derive(Clone, Debug)]
pub enum Socket {
    /// TCP socket.
    TCP(TcpSocket),
    /// WebSocket.
    WS(WebSocket),
    /// HTTP socket.
    HTTP(HttpSocket),
    /// RDMA socket (requires "rdma" feature).
    #[cfg(feature = "rdma")]
    RDMA(Arc<RdmaSocket>),
}

impl Socket {
    /// Process-unique identity of this connection. A unary HTTP exchange has
    /// none: it cannot carry requests of its own, nor their reverse RPCs.
    pub(crate) fn conn_id(&self) -> Option<u64> {
        match self {
            Self::TCP(socket) => Some(socket.conn_id()),
            Self::WS(socket) => Some(socket.conn_id()),
            Self::HTTP(HttpSocket::Stream(socket)) => Some(socket.conn_id()),
            Self::HTTP(HttpSocket::ForResponse(_)) => None,
            #[cfg(feature = "rdma")]
            Self::RDMA(socket) => Some(socket.conn_id),
        }
    }

    /// Session membership is established by bootstrap on this socket.
    pub(crate) fn received_rpc_id(&self, _meta: &MsgMeta) -> Option<u64> {
        #[cfg(feature = "rdma")]
        if let Self::RDMA(socket) = self {
            return Some(socket.rpc_id(_meta.rdma_binding()));
        }
        self.conn_id()
    }

    /// Remote NIC to avoid on retry. A planned drain leaves other QPs on
    /// the same NIC eligible.
    pub(crate) fn rdma_remote_device(&self) -> Option<&str> {
        match self {
            #[cfg(feature = "rdma")]
            Self::RDMA(socket) if !socket.state.is_ok() || socket.is_active() => {
                Some(&socket.path.remote.device)
            }
            _ => None,
        }
    }

    /// Reserves local SEND bandwidth for memory the peer is expected to read.
    #[allow(unused_variables)]
    pub(crate) async fn reserve_rdma_send_bandwidth(
        &self,
        bytes: u64,
        request_deadline: Option<Instant>,
        #[cfg(feature = "rdma")] binding: RdmaBinding,
        #[cfg(feature = "rdma")] reservations: &mut SendReservations,
    ) -> Result<()> {
        match self {
            #[cfg(feature = "rdma")]
            Self::RDMA(socket) => {
                socket
                    .reserve_send_bandwidth(bytes, request_deadline, binding, reservations)
                    .await
            }
            _ => Ok(()),
        }
    }
}

impl Socket {
    /// Exports read-source lengths for streams, or registered addresses and keys
    /// for the RDMA connection's local NIC. Stream copies use the request's
    /// source mailbox or owned write target, never addresses or registration keys.
    pub(crate) fn export_regions(&self, buffers: &[Buffer]) -> Result<ThinVec<RemoteBufferInfo>> {
        match self {
            Socket::TCP(_) | Socket::WS(_) | Socket::HTTP(_) => Ok(buffers
                .iter()
                .map(|buffer| RemoteBufferInfo {
                    len: buffer.len() as u64,
                    ..Default::default()
                })
                .collect()),
            #[cfg(feature = "rdma")]
            Socket::RDMA(socket) => {
                let device = socket.queue_pair.device_index;
                // Collecting through Result loses the exact size hint, so even
                // a single region would grow the ThinVec to four slots.
                let mut regions = ThinVec::with_capacity(buffers.len());
                for buffer in buffers {
                    let region = buffer.remote_buffer_info(device).map_err(|error| {
                        Error::new(ErrorKind::InvalidArgument, error.to_string())
                    })?;
                    regions.push(region);
                }
                Ok(regions)
            }
        }
    }

    /// Sends a message through this socket.
    pub async fn send<P: Serialize>(
        &self,
        meta: &mut MsgMeta,
        payload: &P,
        state: &Arc<State>,
    ) -> Result<()> {
        #[cfg(feature = "rdma")]
        let binding = if meta.is_req() {
            RdmaSocket::application_binding(&meta.method)
        } else {
            RdmaBinding::Session
        };
        self.send_with_reservations(
            meta,
            payload,
            state,
            #[cfg(feature = "rdma")]
            binding,
            #[cfg(feature = "rdma")]
            &mut SendReservations::default(),
        )
        .await
    }

    pub(crate) async fn send_with_reservations<P: Serialize>(
        &self,
        meta: &mut MsgMeta,
        payload: &P,
        state: &Arc<State>,
        #[cfg(feature = "rdma")] binding: RdmaBinding,
        #[cfg(feature = "rdma")] reservations: &mut SendReservations,
    ) -> Result<()> {
        let channel = match self {
            Socket::TCP(socket) => socket.channel(),
            Socket::WS(socket) => socket.channel(),
            Socket::HTTP(HttpSocket::Stream(socket)) => socket.channel(),
            Socket::HTTP(HttpSocket::ForResponse(msgid)) => {
                return HttpSocket::respond(*msgid, meta, payload, state);
            }
            #[cfg(feature = "rdma")]
            Socket::RDMA(rdma_socket) => {
                if meta.is_req() {
                    RdmaSocket::validate_request_binding(&meta.method, binding)?;
                }
                return rdma_socket
                    .send_on_path(binding, meta, payload, state, None, reservations)
                    .await;
            }
        };
        channel
            .send(meta, &state.waiter, |meta| {
                channel.encode_message(meta, payload)
            })
            .await
    }

    /// Send queue shared by framed messages and data frames. `None` for a
    /// unary HTTP exchange, which carries JSON bodies only, and for RDMA,
    /// which moves bulk bytes with READs instead.
    ///
    /// Frames reach a pending request only on the connection that carries it:
    /// this channel's [`conn_id`](ChannelConnection::conn_id) is the only
    /// identity a data frame may be routed by.
    pub(crate) fn stream_channel(&self) -> Option<&Arc<ChannelConnection>> {
        match self {
            Self::TCP(socket) => Some(socket.channel()),
            Self::WS(socket) => Some(socket.channel()),
            Self::HTTP(HttpSocket::Stream(socket)) => Some(socket.channel()),
            Self::HTTP(HttpSocket::ForResponse(_)) => None,
            #[cfg(feature = "rdma")]
            Self::RDMA(_) => None,
        }
    }
}

impl From<TcpSocket> for Socket {
    fn from(value: TcpSocket) -> Self {
        Socket::TCP(value)
    }
}

impl From<&TcpSocket> for Socket {
    fn from(value: &TcpSocket) -> Self {
        Socket::TCP(value.clone())
    }
}

impl From<WebSocket> for Socket {
    fn from(value: WebSocket) -> Self {
        Socket::WS(value)
    }
}

impl From<&WebSocket> for Socket {
    fn from(value: &WebSocket) -> Self {
        Socket::WS(value.clone())
    }
}

impl From<HttpSocket> for Socket {
    fn from(value: HttpSocket) -> Self {
        Socket::HTTP(value)
    }
}

impl From<&HttpSocket> for Socket {
    fn from(value: &HttpSocket) -> Self {
        Socket::HTTP(value.clone())
    }
}

#[cfg(feature = "rdma")]
impl From<Arc<RdmaSocket>> for Socket {
    fn from(value: Arc<RdmaSocket>) -> Self {
        Socket::RDMA(value)
    }
}

#[cfg(feature = "rdma")]
impl From<&Arc<RdmaSocket>> for Socket {
    fn from(value: &Arc<RdmaSocket>) -> Self {
        Socket::RDMA(value.clone())
    }
}

#[cfg(all(test, feature = "rdma"))]
mod tests {
    use super::*;
    use crate::rdma::test_utils::RdmaConnection;

    #[tokio::test]
    async fn rdma_exports_one_slot_per_buffer_in_order() {
        let connection = RdmaConnection::establish().await;
        let socket = Socket::from(&connection.socket);
        let pool = &connection.context.state.buffer_pool;
        let device = connection.socket.queue_pair.device_index;
        let buffers = [pool.allocate(8).unwrap(), pool.allocate(16).unwrap()];
        let expected = buffers
            .each_ref()
            .map(|b| b.remote_buffer_info(device).unwrap());
        for count in 0..=buffers.len() {
            let regions = socket.export_regions(&buffers[..count]).unwrap();
            assert_eq!(regions.capacity(), count);
            assert_eq!(regions.as_slice(), &expected[..count]);
        }
        let error = socket.export_regions(&[Buffer::empty(pool)]).unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        drop(socket);
        connection.shutdown().await;
    }
}
