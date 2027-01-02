//! Negotiate an SDK connection, start its arena service and keep the lanes
//! registered until this client disconnects.

use std::{
    io::{Read, Write},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    sync::Arc,
    time::{Duration, Instant},
};

use ruapc_bufpool::managed::{ArenaServer, recv_pidfd, refuse_stream, ring, rx, send_stream};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::retry_on_intr,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::{Daemon, Peer, connections::Opening, reply};
use crate::{
    Context, ErrorKind, Result, State,
    managed::{
        admission::Shared,
        protocol::{HANDSHAKE, HELLO, ProcessNonce, STAGING_IDLE, configure, invalid},
        stream::Credits,
        watchdog::daemon as watchdog,
    },
};

// A submission pump competes with network dispatch and callbacks on the
// same runtime. Limit the automatic fan-out for small runtimes and give
// the common single-QP setup a single ring pair.
pub(super) fn lane_count(requested: usize, qps: u32, workers: usize) -> Result<usize> {
    match requested {
        0 if qps <= 1 => Ok(1),
        0 => Ok((workers.saturating_mul(2) / 3)
            .clamp(1, 10)
            .min(qps.saturating_mul(3) as usize)),
        n @ 1..=ring::MAX_LANES => Ok(n),
        _ => Err(invalid("rdma_manager_lanes must be between 0 and 16")),
    }
}

struct Growth(UnixStream);
impl Drop for Growth {
    fn drop(&mut self) {
        let _ = self.0.shutdown(Shutdown::Both);
    }
}

struct Lane {
    signal: UnixStream,
    rings: (ring::Writer, ring::Reader),
    start: u64,
}

struct Handshake {
    _growth: Growth,
    connections: Vec<Lane>,
    monitor: Option<watchdog::Channel>,
    process: ProcessNonce,
    pidfd: Option<OwnedFd>,
    replies: Arc<reply::Replies>,
}

// A child process may keep inherited lane sockets open past SDK exit. PID
// namespaces and numeric PID reuse do not affect the original process handle.
fn process_exited(fd: &OwnedFd) -> bool {
    let mut fds = [PollFd::new(fd, PollFlags::IN)];
    // A zombie signals IN, and a reaped process can also report HUP.
    // Errors leave the ordinary lane EOF detection in effect.
    retry_on_intr(|| poll(&mut fds, Some(&Timespec::default())))
        .is_ok_and(|_| fds[0].revents().intersects(PollFlags::IN | PollFlags::HUP))
}

fn handshake(
    mut socket: UnixStream,
    state: Arc<State>,
    daemon: &Daemon,
) -> Result<(Handshake, UnixStream)> {
    configure(&socket, Some(HANDSHAKE))?;
    let (client, growth) = UnixStream::pair()?;
    let shutdown = Growth(growth.try_clone()?);
    send_stream(&socket, &client)?;
    drop(client);
    let mut process = ProcessNonce::default();
    socket.read_exact(&mut process)?;
    let pidfd = recv_pidfd(&socket)?;
    let monitor = watchdog::offer(&socket, daemon.heartbeat.clone())?;
    let mut limit = [0; 8];
    socket.read_exact(&mut limit)?;
    let limit =
        usize::try_from(u64::from_le_bytes(limit).min(ruapc_wire::MAX_BODY_BYTES + (64 << 20)))
            .unwrap_or(usize::MAX)
            .min(daemon.rx_budget.limit());
    let pool = rx::Pool::offer_with_options(
        &socket,
        state.rdma_devices.iter().map(|d| d.registrar()).collect(),
        limit,
        daemon.rx_budget.clone(),
        daemon.options,
    )?;
    let replies = reply::Replies::new(pool, limit);
    let mut result = Vec::with_capacity(daemon.lanes);
    for rings in ring::offer_lanes_with_options(&socket, daemon.lanes, daemon.options)? {
        let start = state.waiter.reserve_ids()?;
        // Separate wakeups prevent a reader on one lane from consuming
        // the notification that another lane has armed. On a single lane
        // the ID completes the handshake, so acquire the socket first.
        let signal = if result.is_empty() {
            let signal = socket.try_clone()?;
            socket.write_all(&start.to_le_bytes())?;
            signal
        } else {
            let (signal, remote) = UnixStream::pair()?;
            socket.write_all(&start.to_le_bytes())?;
            send_stream(&socket, &remote)?;
            signal
        };
        result.push(Lane {
            signal,
            rings,
            start,
        });
    }
    Ok((
        Handshake {
            _growth: shutdown,
            connections: result,
            monitor,
            process,
            pidfd,
            replies,
        },
        growth,
    ))
}

// The SDK hello and an RPC frame header are both eight bytes. Identify
// the protocol before starting an arena thread or sending file descriptors.
async fn accept_sdk(
    mut socket: tokio::net::UnixStream,
    base: &Context,
) -> Result<Option<tokio::net::UnixStream>> {
    use crate::msg::frame;
    use tokio::io::AsyncReadExt;

    let mut header = [0; frame::HEADER_LEN];
    socket.read_exact(&mut header).await?;
    if &header == HELLO {
        return Ok(Some(socket));
    }
    if !header.starts_with(&frame::MAGIC_NUM.to_be_bytes()) {
        return Err(invalid("unknown ruapcd protocol"));
    }
    crate::managed::diagnostics::serve(base, socket, &header).await?;
    Ok(None)
}

pub(super) async fn serve_client(
    socket: tokio::net::UnixStream,
    base: Context,
    daemon: Arc<Daemon>,
    opening: Opening,
    slots: Arc<Shared>,
) -> Result<()> {
    let Some(socket) = tokio::time::timeout(HANDSHAKE, accept_sdk(socket, &base))
        .await
        .map_err(|_| ErrorKind::Timeout)??
    else {
        return Ok(());
    };
    let Ok(client) = opening.clients.clone().try_acquire_owned() else {
        let _ = refuse_stream(&socket.into_std()?);
        return Ok(());
    };
    let client = Arc::new(client);
    let pid = socket
        .peer_cred()
        .ok()
        .and_then(|cred| cred.pid())
        .filter(|pid| *pid > 0);
    let socket = socket.into_std()?;
    let state = base.state.clone();
    let lanes = daemon.lanes;
    let arenas = ArenaServer::with_options(
        state.rdma_devices.iter().map(|d| d.registrar()).collect(),
        daemon.application.clone(),
        daemon.options,
    );
    let owner = arenas.clone();
    let manager = daemon.clone();
    // The handshake and arena service use the same dedicated thread.
    // Slow SDKs cannot occupy the blocking pool needed for RX registration.
    let arena_client = client.clone();
    let (ready, result) = oneshot::channel();
    // A growth-stream failure alone leaves existing arenas usable. Keep the
    // arena thread for teardown until this control task also drops its end.
    let (_session, disconnected) = oneshot::channel::<()>();
    std::thread::Builder::new()
        .name("ruapcd-arenas".into())
        .spawn(move || {
            let _client = arena_client;
            if !opening.has_headroom(lanes) {
                let _ = refuse_stream(&socket);
                let _ = ready.send(Err(ErrorKind::Overloaded.into()));
                return;
            }
            let setup = handshake(socket, state, &manager);
            drop(opening.handshake);
            match setup {
                Ok((hello, growth)) => {
                    if ready.send(Ok(hello)).is_ok()
                        && let Err(error) =
                            owner.serve_with_staging(growth, manager.staging.clone())
                    {
                        tracing::debug!(%error, "arena allocator stopped");
                    }
                    // Growth has stopped. Drop the table on this blocking thread
                    // even if a queued operation still holds a Peer. Only the
                    // arenas of outstanding claims survive retirement.
                    let _ = disconnected.blocking_recv();
                    owner.retire();
                }
                Err(error) => {
                    let _ = ready.send(Err(error));
                }
            }
        })?;
    let Handshake {
        _growth,
        connections,
        monitor,
        process,
        pidfd,
        replies,
    } = result.await.map_err(invalid)??;
    let mut slots = slots.for_process(process);
    let _connected = daemon
        .clients
        .clone()
        .register(pid, &mut slots, &arenas, &replies.pool);
    let credits = Credits::with_incoming_budget(daemon.incoming_bodies.clone());
    let mut last_sweep = Instant::now();
    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let mut peers = Vec::with_capacity(lanes);
    for (
        worker,
        Lane {
            signal,
            rings,
            start,
        },
    ) in daemon.workers.assign(lanes).into_iter().zip(connections)
    {
        configure(&signal, None)?;
        let (tx, stream) = credits.open(tokio::net::UnixStream::from_std(signal)?, rings);
        let peer = Peer::new(
            worker,
            stop.clone(),
            tx,
            arenas.clone(),
            slots.clone(),
            replies.clone(),
            #[cfg(feature = "metrics")]
            base.state.metrics.managed(),
        );
        #[cfg(feature = "metrics")]
        _connected.attach(&peer);
        peer.register(base.clone(), stream, start, client.clone())?;
        peers.push(peer);
    }
    // One housekeeping timer per SDK. No timer needs to poll an idle ring.
    let mut sweep = tokio::time::interval(Duration::from_secs(1));
    sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let publish = watchdog::publish(monitor);
    tokio::pin!(publish);
    loop {
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            result = &mut publish => return result,
            _ = sweep.tick() => {
                if pidfd.as_ref().is_some_and(process_exited) {
                    return Ok(());
                }
                for peer in &peers {
                    peer.reads.retain(|_, (_, handle)| handle.is_pending());
                }
                if last_sweep.elapsed() >= STAGING_IDLE {
                    replies.retire_idle();
                    last_sweep = Instant::now();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SocketPoolConfig;
    use ruapc_bufpool::managed::{recv_stream, send_pidfd};
    use rustix::process::{Pid, PidfdFlags, pidfd_open};
    use std::process::{Command, Stdio};

    #[tokio::test]
    async fn old_ipc_is_rejected_before_sending_the_growth_descriptor() {
        let ctx = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let (mut client, daemon) = UnixStream::pair().unwrap();
        client.write_all(b"RUAIPC21").unwrap();
        client.shutdown(Shutdown::Write).unwrap();

        daemon.set_nonblocking(true).unwrap();
        let daemon = tokio::net::UnixStream::from_std(daemon).unwrap();
        let Err(error) = accept_sdk(daemon, &ctx).await else {
            panic!("accepted an SDK that rejects zero-based request ID leases");
        };
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert_eq!(
            recv_stream(&client).unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn process_exit_is_observed_even_when_the_socket_stays_open() {
        let mut child = Command::new("cat").stdin(Stdio::piped()).spawn().unwrap();
        let Ok(fd) = pidfd_open(Pid::from_child(&child), PidfdFlags::empty()) else {
            // The SDK falls back to lane EOF on restricted kernels.
            child.wait().unwrap();
            return;
        };
        let (mut client, mut daemon) = UnixStream::pair().unwrap();
        let process = [1; 16];
        client.write_all(&process).unwrap();
        send_pidfd(&client, Some(fd)).unwrap();
        let mut nonce = ProcessNonce::default();
        daemon.read_exact(&mut nonce).unwrap();
        assert_eq!(nonce, process);
        let pidfd = recv_pidfd(&daemon).unwrap().unwrap();
        assert!(!process_exited(&pidfd));
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(process_exited(&pidfd));
        client.write_all(&[1]).unwrap();
    }

    #[test]
    fn automatic_lanes_follow_the_pool_and_runtime() {
        assert_eq!(lane_count(0, 1, 16).unwrap(), 1);
        assert_eq!(lane_count(0, 4, 1).unwrap(), 1);
        assert_eq!(lane_count(0, 4, 6).unwrap(), 4);
        assert_eq!(lane_count(0, 2, 16).unwrap(), 6);
        assert_eq!(lane_count(0, 4, 17).unwrap(), 10);
        assert_eq!(lane_count(16, 1, 1).unwrap(), 16);
        assert!(lane_count(17, 1, 1).is_err());
    }
}
