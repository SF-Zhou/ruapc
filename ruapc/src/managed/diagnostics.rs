//! Read-only diagnostics over the local ruapcd control socket.

use std::{collections::BTreeMap, path::Path, time::Duration};

use bytes::{Bytes, BytesMut};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::mpsc,
    time,
};

#[cfg(feature = "rdma")]
pub use super::daemon::diagnostics::Config;
use crate::{
    Client, Context, ErrorKind, Result, Socket, SocketPoolConfig, core::ContextEndpoint,
    msg::frame, rdma_report::RdmaPathReport, tcp::TcpSocket,
};

/// Diagnostics provided by every `ruapcd`, including on reverse RPCs.
#[crate::service]
pub trait RuapcdService {
    /// Read daemon counters and connection reports. The daemon samples
    /// these independently while traffic continues.
    async fn snapshot(&self, ctx: &Context, request: &()) -> Result<Snapshot>;
}

#[derive(Serialize, Deserialize, JsonSchema)]
pub struct Snapshot {
    pub pid: u32,
    pub instance: u64,
    pub uptime_ns: u64,
    pub lanes: usize,
    pub workers: usize,
    pub watchdog_ms: u32,
    #[serde(default)]
    pub last_worker_probe_age_ms: Option<u64>,
    pub application_bytes: usize,
    pub staging_bytes: usize,
    pub rx_bytes: usize,
    pub transport_bytes: usize,
    pub clients: Vec<ClientLoad>,
    pub rdma: RdmaPathReport,
    pub metrics: Vec<Series>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
pub struct ClientLoad {
    pub id: u64,
    pub account: u64,
    pub pid: Option<i32>,
    pub slots: usize,
    pub application_bytes: usize,
    pub staging_bytes: usize,
    pub rx_bytes: usize,
    pub admitted: Option<u64>,
    pub rejected: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
pub struct Series {
    pub name: String,
    pub labels: BTreeMap<String, String>,
    /// Counter value or histogram sum. Time sums are in nanoseconds.
    pub value: u64,
    pub count: Option<u64>,
}

// Carry exactly one normal request and reply over the control stream. The
// framed channel gives the generated client and server the same waiter,
// dispatch, deadline and codec handling as a TCP call, without a pool entry.
fn channel() -> (Socket, mpsc::Receiver<crate::sockets::Outbound>) {
    let (tx, rx) = mpsc::channel(1);
    (Socket::TCP(TcpSocket::new(tx)), rx)
}

async fn read_message(stream: &mut UnixStream, prefix: &[u8]) -> Result<Bytes> {
    let mut buffer = BytesMut::from(prefix);
    loop {
        if let Some(body) = frame::parse_message(&mut buffer)? {
            return Ok(body);
        }
        if stream.read_buf(&mut buffer).await? == 0 {
            return Err(ErrorKind::ConnectionClosed.into());
        }
    }
}

/// Calls `RuapcdService/snapshot` on the daemon's existing control socket.
/// No local RDMA devices or SDK registration are needed.
pub async fn snapshot(path: &Path) -> Result<Snapshot> {
    const TIMEOUT: Duration = Duration::from_secs(3);
    time::timeout(TIMEOUT, async {
        let mut stream = UnixStream::connect(path).await?;
        let mut ctx = Context::create(&SocketPoolConfig::stream_only())?;
        let (socket, mut outgoing) = channel();
        ctx.endpoint = ContextEndpoint::Connected(socket.clone());
        let client = Client {
            timeout: TIMEOUT,
            max_retries: 0,
            ..Client::default()
        };
        let exchange = async {
            let frame = outgoing.recv().await.ok_or(ErrorKind::ConnectionClosed)?;
            stream.write_all(frame.as_ref()).await?;
            let response = read_message(&mut stream, &[]).await?;
            ctx.state.handle_frame(&socket, response)
        };
        let (report, ()) = tokio::try_join!(client.snapshot(&ctx, &()), exchange)?;
        Ok(report)
    })
    .await
    .map_err(|_| ErrorKind::Timeout)?
}

#[cfg(feature = "rdma")]
pub(super) async fn serve(
    ctx: &Context,
    mut stream: UnixStream,
    header: &[u8; frame::HEADER_LEN],
) -> Result<()> {
    let request = read_message(&mut stream, header).await?;
    let (socket, mut replies) = channel();
    ctx.state.handle_frame(&socket, request)?;
    // Only a live handler should keep the reply channel open. Dispatch
    // drops expired requests without sending a response.
    drop(socket);
    let reply = replies.recv().await.ok_or(ErrorKind::ConnectionClosed)?;
    stream.write_all(reply.as_ref()).await?;
    Ok(())
}
