//! Payload-specific operations for one network attempt. Both kinds of
//! request use the same retry, admission, and source-service lifecycle.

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
    fn rdma(&self) -> Result<&'a Arc<RdmaSocket>> {
        match self.socket {
            Socket::RDMA(path) => Ok(path),
            _ => Err(crate::ErrorKind::NotConnected.into()),
        }
    }
}

pub(super) struct Prepared {
    pub(super) read_regions: ThinVec<RemoteBufferInfo>,
    pub(super) write_regions: ThinVec<RemoteBufferInfo>,
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(super) dispatch: Option<Box<managed::Reservation>>,
}

pub(super) trait RequestBody {
    type Response;

    /// Bytes the peer may READ from this attempt. Use the same value for
    /// path selection and subsequent per-port bandwidth admission.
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

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> Result<()>;
}

pub(super) struct Direct<'a, Req> {
    pub(super) request: &'a Req,
    pub(super) read: ReadAttachment<'a>,
}

impl<Req: Serialize> RequestBody for Direct<'_, Req> {
    type Response = Message;

    fn read_charge(&self) -> u64 {
        self.read.charge_bytes
    }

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

#[cfg(all(feature = "rdma", target_os = "linux"))]
impl RequestBody for managed::Forward {
    type Response = managed::Completion;

    fn read_charge(&self) -> u64 {
        self.charge
    }

    // A failed synchronous SEND already consumed a pre-acceptance attempt.
    fn previous_failure(&self) -> Option<AttemptFailure> {
        let (error, nic) = self.failed.as_ref()?;
        Some(AttemptFailure::send(error.clone(), nic.clone()))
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
            .map_err(|err| AttemptFailure::on_path(err, path.socket, path.binding, deadline))?;
        Ok(Prepared {
            read_regions: self
                .attachments
                .initial_regions(rdma.queue_pair.device_index)?,
            write_regions: self.attachments.write_regions(),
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

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> Result<()> {
        path.rdma()?
            .send_forwarded(path.binding, meta, self, path.state, path.payload)
            .await
    }
}
