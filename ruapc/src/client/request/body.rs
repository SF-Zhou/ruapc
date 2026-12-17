//! Payload-specific operations for one network attempt.

use std::{sync::Arc, time::Instant};

use ruapc_bufpool::RemoteBufferInfo;
use serde::Serialize;
use thin_vec::ThinVec;

use super::ReadAttachment;
#[cfg(feature = "rdma")]
use crate::rdma::SendReservations;
use crate::{
    Message, MsgMeta, Receiver, Result, Socket, State, Waiter,
    client::attempt::{AttemptFailure, export_attached_regions},
    remote_memory::{ReadSourceSender, ReadSourceService, WriteTarget, serve_read_source},
    task::MemoryRoutes,
};
#[cfg(feature = "rdma")]
use ruapc_wire::RdmaBinding;

/// The selected path and payload bandwidth reservation stay together
/// from exporting regions through acceptance by the transport.
pub(super) struct SendPath<'a> {
    pub(super) socket: &'a Socket,
    pub(super) state: &'a Arc<State>,
    #[cfg(feature = "rdma")]
    pub(super) binding: RdmaBinding,
    #[cfg(feature = "rdma")]
    pub(super) payload: &'a mut SendReservations,
}

pub(super) struct Prepared {
    pub(super) read_regions: ThinVec<RemoteBufferInfo>,
    pub(super) write_regions: ThinVec<RemoteBufferInfo>,
    pub(super) read_bytes: u64,
}

pub(super) trait RequestBody {
    type Response;

    fn previous_failure(&self) -> Option<AttemptFailure> {
        None
    }

    async fn prepare(
        &self,
        path: &SendPath<'_>,
        target: Option<&Arc<WriteTarget>>,
        deadline: Instant,
    ) -> std::result::Result<Prepared, AttemptFailure>;

    fn serve(&self) -> Option<(ReadSourceSender, ReadSourceService<'_>)>;

    fn register<'a>(
        &self,
        waiter: &'a Waiter,
        deadline: Instant,
        routes: MemoryRoutes,
    ) -> (u64, Receiver<'a, Self::Response>);

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> Result<()>;
}

pub(super) struct Direct<'a, Req> {
    pub(super) request: &'a Req,
    pub(super) read: ReadAttachment<'a>,
}

impl<Req: Serialize> RequestBody for Direct<'_, Req> {
    type Response = Message;

    async fn prepare(
        &self,
        path: &SendPath<'_>,
        target: Option<&Arc<WriteTarget>>,
        _deadline: Instant,
    ) -> std::result::Result<Prepared, AttemptFailure> {
        let (read_regions, write_regions) =
            export_attached_regions(path.socket, self.read.buffers(), target)?;
        Ok(Prepared {
            read_regions,
            write_regions,
            read_bytes: self.read.charge_bytes,
        })
    }

    fn serve(&self) -> Option<(ReadSourceSender, ReadSourceService<'_>)> {
        self.read.source.map(serve_read_source)
    }

    fn register<'a>(
        &self,
        waiter: &'a Waiter,
        deadline: Instant,
        routes: MemoryRoutes,
    ) -> (u64, Receiver<'a, Self::Response>) {
        waiter.alloc_until(deadline, routes)
    }

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> Result<()> {
        path.socket
            .send_with_reservations(
                meta,
                self.request,
                path.state,
                #[cfg(feature = "rdma")]
                path.binding,
                #[cfg(feature = "rdma")]
                path.payload,
            )
            .await
    }
}
