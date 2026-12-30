//! Payload-specific operations for one network attempt. All requests
//! use the same retry, admission, and source-service lifecycle.

use std::{sync::Arc, time::Instant};

use ruapc_bufpool::RemoteBufferInfo;
use serde::Serialize;
use thin_vec::ThinVec;

use super::ReadAttachment;
#[cfg(feature = "rdma")]
use crate::rdma::SendReservations;
use crate::{
    Message, Metadata, MsgMeta, Receiver, Socket, State, Waiter,
    client::attempt::AttemptFailure,
    remote_memory::{ReadSourceSender, ReadSourceService, WriteTarget, serve_read_source},
    sockets::SubmitResult,
    task::MemoryRoutes,
};
#[cfg(all(feature = "rdma", target_os = "linux"))]
use crate::{managed, rdma::RdmaSocket, remote_memory::serve_managed_source};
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

#[cfg(all(feature = "rdma", target_os = "linux"))]
impl<'a> SendPath<'a> {
    fn rdma(&self) -> crate::Result<&'a Arc<RdmaSocket>> {
        match self.socket {
            Socket::RDMA(path) => Ok(path),
            _ => Err(crate::ErrorKind::NotConnected.into()),
        }
    }
}

pub(super) struct Prepared {
    pub(super) read_regions: ThinVec<RemoteBufferInfo>,
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(super) dispatch: Option<Box<managed::Reservation>>,
}

pub(super) trait RequestBody {
    type Response;

    fn metadata(&self) -> &Metadata;

    /// Bytes for path selection and up-front SEND admission. With peer
    /// credits enabled, each read reserves its actual bytes separately.
    #[cfg(feature = "rdma")]
    fn read_charge(&self) -> u64;

    fn previous_failure(&self) -> Option<AttemptFailure> {
        None
    }

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    fn preferred_path(&self, _path: &RdmaSocket) -> Option<Arc<RdmaSocket>> {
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

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> SubmitResult<()>;
}

pub(super) struct Direct<'a, Req> {
    pub(super) request: &'a Req,
    pub(super) read: ReadAttachment<'a>,
    pub(super) metadata: &'a Metadata,
}

impl<Req: Serialize> RequestBody for Direct<'_, Req> {
    type Response = Message;

    fn metadata(&self) -> &Metadata {
        self.metadata
    }

    #[cfg(feature = "rdma")]
    fn read_charge(&self) -> u64 {
        self.read.charge_bytes
    }

    async fn prepare(
        &self,
        path: &SendPath<'_>,
        _target: Option<&Arc<WriteTarget>>,
        _deadline: Instant,
    ) -> std::result::Result<Prepared, AttemptFailure> {
        let read_regions = path.socket.export_regions(self.read.buffers())?;
        #[cfg(feature = "rdma")]
        if let (Socket::RDMA(rdma), Some(target)) = (path.socket, _target) {
            target.check_registration(rdma.device_index())?;
        }
        Ok(Prepared {
            read_regions,
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            dispatch: None,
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

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> SubmitResult<()> {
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

#[cfg(all(feature = "rdma", target_os = "linux"))]
impl RequestBody for managed::Forward {
    type Response = managed::Completion;

    fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    fn read_charge(&self) -> u64 {
        self.charge
    }

    // A failed synchronous SEND already consumed a pre-acceptance attempt.
    fn previous_failure(&self) -> Option<AttemptFailure> {
        self.failed.clone()
    }

    fn preferred_path(&self, path: &RdmaSocket) -> Option<Arc<RdmaSocket>> {
        path.session.managed_path(path, self.traffic)
    }

    async fn prepare(
        &self,
        path: &SendPath<'_>,
        _target: Option<&Arc<WriteTarget>>,
        deadline: Instant,
    ) -> std::result::Result<Prepared, AttemptFailure> {
        let rdma = path.rdma()?;
        let dispatch = self
            .schedule(rdma, path.binding, deadline)
            .await
            .map_err(|err| {
                AttemptFailure::submission(err, path.socket.rdma_remote_device(), deadline)
            })?;
        Ok(Prepared {
            read_regions: self.attachments.initial_regions(rdma.device_index())?,
            dispatch,
        })
    }

    fn serve(&self) -> Option<(ReadSourceSender, ReadSourceService<'_>)> {
        self.attachments
            .has_reads()
            .then(|| serve_managed_source(self.attachments.clone(), self.attachments.source_len()))
    }

    fn register<'a>(
        &self,
        waiter: &'a Waiter,
        deadline: Instant,
        routes: MemoryRoutes,
    ) -> (u64, Receiver<'a, Self::Response>) {
        waiter.alloc_managed(deadline, routes, self.attachments.clone())
    }

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> SubmitResult<()> {
        path.rdma()?
            .send_forwarded(path.binding, meta, self, path.state, path.payload)
            .await
    }
}
