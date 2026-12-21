//! A transfer binds validated memory to the request and connection that own it.

#[cfg(feature = "rdma")]
use std::sync::Arc;

use ruapc_memory::{BufferSet, CopyBatch, ReadSource};

use super::{WriteReceipt, data, rpc_transfer};
use crate::{
    Buffer, Client, Context, CopyOp, Error, ErrorKind, RemoteIoError, RemoteSpace, Result, Socket,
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
            ContextEndpoint::RdmaSession(ingress) => Some(Self::Session {
                session: &ingress.session,
                ingress,
            }),
            _ => None,
        }
    }
}

/// Only preparation in this module constructs a transfer. Executors consume it,
/// so they cannot select a different request, connection, or memory space.
pub(crate) struct PreparedRead<'ctx, 'ops> {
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

impl<'ctx, 'ops> PreparedRead<'ctx, 'ops> {
    fn prepare(
        ctx: &'ctx Context,
        remote: Result<RemoteSpace<'ctx>>,
        ops: &'ops [CopyOp],
        local: BufferSet,
    ) -> std::result::Result<Self, RemoteIoError> {
        let validation = (|| {
            local.layout().check_region_limit()?;
            let socket = connection(ctx)?;
            let remote = remote?;
            let ops = CopyBatch::new(ops)?;
            ops.check_bounds(remote.total_len(), local.layout().total())?;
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

    // Prove Send at the transport boundary so downstream service futures
    // need not recursively check the entire socket and poller graph.
    #[expect(clippy::manual_async_fn, reason = "explicit Send bound for callers")]
    fn execute(
        self,
    ) -> impl Future<Output = std::result::Result<Vec<Buffer>, RemoteIoError>> + Send {
        async move {
            if self.ops.byte_count() == 0 {
                return Ok(self.local.into_buffers());
            }
            match self.socket {
                Connection::Stream(_) => rpc_transfer::read(self).await,
                #[cfg(target_os = "linux")]
                Connection::Managed(manager, token) => manager.transfer(token, self).await,
                #[cfg(feature = "rdma")]
                Connection::Rdma(route) => route.read_remote(self).await,
            }
        }
    }
}

pub(super) async fn read(
    ctx: &Context,
    ops: &[CopyOp],
    local: Vec<Buffer>,
) -> std::result::Result<Vec<Buffer>, RemoteIoError> {
    PreparedRead::prepare(ctx, ctx.remote_read_space(), ops, BufferSet::new(local))?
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
    Ok(
        PreparedRead::prepare(ctx, Ok(remote), &ops, BufferSet::new(local))?
            .execute()
            .await?,
    )
}

/// Check the whole batch before publishing the source or queueing a frame.
#[expect(clippy::manual_async_fn, reason = "explicit Send bound for callers")]
pub(super) fn write(
    ctx: &Context,
    ops: &[CopyOp],
    source: ReadSource<'_>,
) -> impl Future<Output = Result<WriteReceipt>> + Send {
    async move {
        source.layout().check_region_limit()?;
        let socket = connection(ctx)?;
        let remote = ctx.remote_write_space()?;
        let batch = CopyBatch::new(ops)?;
        batch.check_bounds(source.layout().total(), remote.total_len())?;
        if batch.byte_count() == 0 {
            return Ok(WriteReceipt::new());
        }
        match socket {
            Connection::Stream(socket) => {
                let deadline = Client::default().response_deadline(ctx);
                data::push(ctx, socket, &batch, &source, deadline).await?;
            }
            #[cfg(any(feature = "rdma", target_os = "linux"))]
            _ => rpc_transfer::write_via_read(ctx, &batch, &source).await?,
        }
        Ok(WriteReceipt::new())
    }
}
