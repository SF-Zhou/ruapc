//! A transfer binds validated memory to the request and connection that own it.

#[cfg(feature = "rdma")]
use std::sync::Arc;

use ruapc_memory::{BufferSet, CopyBatch};

use super::{BufferAvailability, WriteReceipt, rpc_transfer};
use crate::{
    Buffer, Context, CopyOp, Error, ErrorKind, RemoteIoError, RemoteSpace, Result, Socket,
    core::ContextEndpoint,
};
#[cfg(feature = "rdma")]
use crate::{
    core::RdmaIngress,
    rdma::{RdmaSession, RdmaSocket},
};

#[derive(Clone, Copy)]
enum Connection<'a> {
    Stream(&'a Socket),
    #[cfg(target_os = "linux")]
    Managed(&'a crate::managed::Manager, crate::managed::CallbackRoute),
    #[cfg(feature = "rdma")]
    Rdma(ReadRoute<'a>),
}

/// Control READs use their physical QP. Session READs keep the registration
/// evidence from the request even after its ingress QP has been destroyed.
#[cfg(feature = "rdma")]
#[derive(Clone, Copy)]
pub(crate) enum ReadRoute<'a> {
    Control(&'a Arc<RdmaSocket>),
    Session {
        session: &'a RdmaSession,
        ingress: &'a RdmaIngress,
    },
}

#[cfg(feature = "rdma")]
impl<'a> ReadRoute<'a> {
    pub(crate) fn from_context(ctx: &'a Context) -> Option<Self> {
        match &ctx.endpoint {
            ContextEndpoint::RdmaControl(path) => Some(Self::Control(path)),
            ContextEndpoint::RdmaSession(ingress, _) => Some(Self::Session {
                session: &ingress.session,
                ingress,
            }),
            _ => None,
        }
    }
}

enum Direction {
    Read,
    Write,
}

/// Only preparation in this module constructs a transfer. Executors consume it,
/// so they cannot select a different request, connection, or memory space.
pub(crate) struct Transfer<'ctx, 'ops> {
    pub(crate) ctx: &'ctx Context,
    socket: Connection<'ctx>,
    #[cfg(feature = "rdma")]
    pub(crate) remote: RemoteSpace<'ctx>,
    pub(crate) ops: CopyBatch<'ops>,
    pub(crate) local: BufferSet,
}

fn connection(ctx: &Context) -> Result<Connection<'_>> {
    #[cfg(feature = "rdma")]
    if let Some(route) = ReadRoute::from_context(ctx) {
        return Ok(Connection::Rdma(route));
    }
    match &ctx.endpoint {
        ContextEndpoint::Connected(socket) => Ok(Connection::Stream(socket)),
        #[cfg(target_os = "linux")]
        ContextEndpoint::ManagedCallback(token) => Ok(Connection::Managed(
            ctx.state.manager.as_ref().ok_or(ErrorKind::NotConnected)?,
            *token,
        )),
        _ => Err(Error::new(
            ErrorKind::NotConnected,
            "remote memory transfers require a connected handler context".into(),
        )),
    }
}

impl<'ctx, 'ops> Transfer<'ctx, 'ops> {
    fn prepare(
        ctx: &'ctx Context,
        remote: Result<RemoteSpace<'ctx>>,
        ops: &'ops [CopyOp],
        local: BufferSet,
        direction: Direction,
    ) -> std::result::Result<Self, RemoteIoError> {
        let validation = (|| {
            local.layout().check_region_limit()?;
            let socket = connection(ctx)?;
            let remote = remote?;
            let ops = CopyBatch::new(ops)?;
            let (source, destination) = match direction {
                Direction::Read => (remote.total_len(), local.layout().total()),
                Direction::Write => (local.layout().total(), remote.total_len()),
            };
            ops.check_bounds(source, destination)?;
            Ok::<_, Error>((socket, remote, ops))
        })();
        match validation {
            Ok((socket, _remote, ops)) => Ok(Self {
                ctx,
                socket,
                #[cfg(feature = "rdma")]
                remote: _remote,
                ops,
                local,
            }),
            Err(error) => Err(RemoteIoError::new(error, Some(local.into_buffers()))),
        }
    }
}

pub(crate) struct PreparedRead<'ctx, 'ops>(Transfer<'ctx, 'ops>);
pub(crate) struct PreparedWrite<'ctx, 'ops>(Transfer<'ctx, 'ops>);

impl<'ctx, 'ops> PreparedRead<'ctx, 'ops> {
    pub(crate) fn into_parts(self) -> Transfer<'ctx, 'ops> {
        self.0
    }

    // Prove Send at the transport boundary so downstream service futures
    // need not recursively check the entire socket and poller graph.
    #[expect(clippy::manual_async_fn, reason = "explicit Send bound for callers")]
    fn execute(
        self,
    ) -> impl Future<Output = std::result::Result<Vec<Buffer>, RemoteIoError>> + Send {
        async move {
            if self.0.ops.byte_count() == 0 {
                return Ok(self.0.local.into_buffers());
            }
            match self.0.socket {
                Connection::Stream(_) => rpc_transfer::read(self).await,
                #[cfg(target_os = "linux")]
                Connection::Managed(manager, token) => manager
                    .transfer(token, self.0, crate::managed::Direction::Read)
                    .await?
                    .ok_or_else(|| Error::kind(ErrorKind::BuffersInUse).into()),
                #[cfg(feature = "rdma")]
                Connection::Rdma(route) => route.read_remote(self).await,
            }
        }
    }
}

impl<'ctx, 'ops> PreparedWrite<'ctx, 'ops> {
    pub(crate) fn into_parts(self) -> Transfer<'ctx, 'ops> {
        self.0
    }

    // Prove Send at the transport boundary so downstream service futures
    // need not recursively check the entire socket and poller graph.
    #[expect(clippy::manual_async_fn, reason = "explicit Send bound for callers")]
    fn execute(
        self,
    ) -> impl Future<Output = std::result::Result<WriteReceipt, RemoteIoError>> + Send {
        async move {
            let sources = if self.0.ops.byte_count() == 0 {
                BufferAvailability::Available(self.0.local.into_buffers())
            } else {
                match self.0.socket {
                    Connection::Stream(socket) => rpc_transfer::write(self, socket).await?,
                    #[cfg(target_os = "linux")]
                    Connection::Managed(manager, token) => manager
                        .transfer(token, self.0, crate::managed::Direction::Write)
                        .await?
                        .map_or(
                            BufferAvailability::Unavailable,
                            BufferAvailability::Available,
                        ),
                    #[cfg(feature = "rdma")]
                    Connection::Rdma(_) => rpc_transfer::write_via_read(self).await?,
                }
            };
            Ok(WriteReceipt::new(sources))
        }
    }
}

pub(super) async fn read(
    ctx: &Context,
    ops: &[CopyOp],
    local: Vec<Buffer>,
) -> std::result::Result<Vec<Buffer>, RemoteIoError> {
    PreparedRead(Transfer::prepare(
        ctx,
        ctx.remote_read_space(),
        ops,
        BufferSet::new(local),
        Direction::Read,
    )?)
    .execute()
    .await
}

pub(super) async fn write(
    ctx: &Context,
    ops: &[CopyOp],
    local: Vec<Buffer>,
) -> std::result::Result<WriteReceipt, RemoteIoError> {
    PreparedWrite(Transfer::prepare(
        ctx,
        ctx.remote_write_space(),
        ops,
        BufferSet::new(local),
        Direction::Write,
    )?)
    .execute()
    .await
}

pub(super) async fn read_all(ctx: &Context) -> Result<Vec<Buffer>> {
    connection(ctx)?;
    let remote = ctx.remote_read_space()?;
    let mut local = Vec::with_capacity(remote.regions().len());
    for region in remote.regions().iter().filter(|region| region.len != 0) {
        let len = usize::try_from(region.len)
            .map_err(|_| Error::new(ErrorKind::InvalidArgument, "region too large".into()))?;
        let mut buffer = ctx
            .state
            .buffer_pool
            .allocate(len)
            .map_err(|error| Error::new(ErrorKind::InvalidArgument, error.to_string()))?;
        buffer.set_len(len);
        local.push(buffer);
    }
    let ops = [CopyOp::new(0, 0, remote.total_len())];
    // Internally allocated destinations have no caller that needs recovery.
    Ok(PreparedRead(Transfer::prepare(
        ctx,
        Ok(remote),
        &ops,
        BufferSet::new(local),
        Direction::Read,
    )?)
    .execute()
    .await?)
}

pub(super) async fn write_all(
    ctx: &Context,
    local: Vec<Buffer>,
) -> std::result::Result<WriteReceipt, RemoteIoError> {
    let local = BufferSet::new(local);
    let ops = [CopyOp::new(0, 0, local.layout().total())];
    PreparedWrite(Transfer::prepare(
        ctx,
        ctx.remote_write_space(),
        &ops,
        local,
        Direction::Write,
    )?)
    .execute()
    .await
}
