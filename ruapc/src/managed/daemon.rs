//! A single RDMA client State shared by local processes, with independent
//! per-connection arena namespaces, cancellation, and callback routing.

mod connections;
pub(super) mod diagnostics;
mod forward;
mod handshake;
mod reply;
mod slots;
mod submit;
mod worker;

pub(crate) use forward::{Attachments, Forward};
use handshake::{lane_count, serve_client};
pub(crate) use reply::{Destination as ReplyDestination, Receipt};
pub(crate) use slots::{Completion, Completions, ReplyBatch};
use submit::{Operation, PendingRequest, Prepared, RequestPlan, Resume};
use worker::{Worker, Workers};

#[cfg(test)]
use bytes::Bytes;
use dashmap::DashMap;
use ruapc_bufpool::managed::{ArenaBudget, ArenaOptions, ArenaServer, ArenaUsage, refuse_stream};
use ruapc_rdma::ReadHandle;
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Instant,
};
use tokio::{
    net::UnixListener,
    signal::unix::{SignalKind, signal},
    sync::{Semaphore, oneshot},
};
use tokio_util::sync::CancellationToken;

use super::{
    admission::{Admission, Permit, Shared},
    diagnostics::RuapcdService,
    ids::Issued,
    protocol::{
        Call, Control, Descriptor, MAX_STAGING, Op, Route, Submission, TEMPLATES, Template,
        invalid, request_slots,
    },
    stream::{Sender, Stream},
    watchdog::daemon as watchdog,
};
use crate::{
    Context, ErrorKind, ReplyHeader, Result, SocketPoolConfig, Transport, Waiter, rdma::RdmaSocket,
};

struct BoundSocket(PathBuf, u64);
impl BoundSocket {
    fn bind(path: &Path) -> Result<(UnixListener, Self)> {
        let listener = UnixListener::bind(path)?;
        let guard = Self(path.to_owned(), fs::metadata(path)?.ino());
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        Ok((listener, guard))
    }
}
impl Drop for BoundSocket {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.0).is_ok_and(|m| m.ino() == self.1) {
            let _ = fs::remove_file(&self.0);
        }
    }
}

// Shared by SDK setup and the service registered on the daemon's router.
// Access the RPC State through the handler's Context to avoid an Arc cycle.
struct Daemon {
    instance: u64,
    since: Instant,
    diagnostics: diagnostics::Config,
    clients: diagnostics::Clients,
    options: ArenaOptions,
    application: Arc<ArenaUsage>,
    staging: Arc<ArenaBudget>,
    rx_budget: Arc<ArenaBudget>,
    incoming_bodies: Arc<Semaphore>,
    lanes: usize,
    workers: Workers,
    heartbeat: Option<watchdog::Heartbeats>,
}

/// Runs a local communication manager until interrupted. Use a private directory
/// shared only with trusted clients. The socket is created with mode 0600.
/// Both local clients and connected RDMA peers can read daemon diagnostics.
/// Every application connects once per State and must exit before the daemon.
pub async fn serve(path: &Path, config: &SocketPoolConfig) -> Result<()> {
    serve_with_diagnostics(path, config, diagnostics::Config::default()).await
}

pub async fn serve_with_diagnostics(
    path: &Path,
    config: &SocketPoolConfig,
    diagnostics: diagnostics::Config,
) -> Result<()> {
    let Some(rdma) = &config.rdma else {
        return Err(invalid("ruapcd requires a local rdma configuration"));
    };
    if config.rdma_manager_sock.is_some() {
        return Err(invalid("ruapcd cannot connect to another manager"));
    }
    let threads = tokio::runtime::Handle::current().metrics().num_workers();
    // Discovery happens per endpoint after startup. Size fixed workers for
    // the minimum placement with one eligible remote NIC.
    let qps = rdma
        .peers
        .connections_per_peer
        .max(rdma.peers.connections_per_remote_nic)
        .min(rdma.peers.preconnect_max_per_peer);
    let lanes = lane_count(config.rdma_manager_lanes, qps, threads)?;
    let count = worker::worker_count(config.rdma_manager_workers, lanes, threads, qps)?;
    let mut incoming = connections::Connections::new(config)?;
    let mut tasks = tokio::task::JoinSet::new();
    let workers = Workers::start(count, &mut tasks);
    let watchdog_ms = config.rdma_manager_watchdog_ms;
    let daemon = Arc::new(Daemon {
        instance: getrandom::u64().map_err(invalid)?,
        since: Instant::now(),
        diagnostics,
        clients: diagnostics::Clients::default(),
        options: ArenaOptions {
            transparent_huge_pages: config.buffer_pool_thp,
        },
        application: Arc::new(ArenaUsage::default()),
        staging: ArenaBudget::new(config.buffer_pool_memory.min(MAX_STAGING)),
        rx_budget: ArenaBudget::new(config.buffer_pool_memory),
        incoming_bodies: super::stream::Credits::body_budget(),
        lanes,
        heartbeat: workers.watchdog(watchdog_ms, &mut tasks),
        workers,
    });
    // A local handler takes precedence over forwarding to the caller's SDK.
    let mut router = crate::Router::transport_only(());
    daemon.clone().ruapc_export(&mut router);
    let base = Context::create_with_router(router, config)?;
    base.state
        .socket_pool
        .rdma_pool()
        .filter(|pool| !pool.devices.is_empty())
        .ok_or_else(|| invalid("ruapcd found no usable RDMA devices"))?
        .enable_managed_callbacks();
    let (listener, _guard) = BoundSocket::bind(path)?;
    tracing::info!(
        ?path,
        lanes,
        workers = count,
        max_clients = config.rdma_manager_max_clients,
        max_handshakes = config.rdma_manager_max_handshakes,
        watchdog_ms,
        "ruapcd listening"
    );
    let mut stop = signal(SignalKind::terminate())?;
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    let slots = Shared::new(base.state.rdma_devices.len());
    loop {
        let socket = tokio::select! {
            accepted = incoming.accept(&listener) => accepted?,
            result = tasks.join_next() => {
                result.expect("data workers live until shutdown").map_err(invalid)??;
                continue;
            },
            _ = stop.recv() => break,
            _ = &mut interrupt => break,
        };
        let Some(opening) = incoming.try_open() else {
            // A nonblocking refusal needs neither a task nor another FD.
            if let Ok(socket) = socket.into_std() {
                let _ = refuse_stream(&socket);
            }
            continue;
        };
        let base = base.clone();
        let slots = slots.clone();
        let daemon = daemon.clone();
        tasks.spawn(async move {
            if let Err(error) = serve_client(socket, base, daemon, opening, slots).await {
                tracing::debug!(%error, "ruapcd client disconnected");
            }
            Ok(())
        });
    }
    tasks.shutdown().await;
    Ok(())
}

enum CallbackReply {
    Inline(ReplyHeader, crate::Payload),
    Shared {
        id: u64,
        header: ReplyHeader,
        blocks: Vec<ruapc_bufpool::managed::Region>,
    },
}

struct Callback {
    ctx: Context,
    reply: oneshot::Sender<Result<CallbackReply>>,
}

pub(crate) struct Peer {
    #[cfg(feature = "metrics")]
    traffic: std::sync::OnceLock<diagnostics::Handles>,
    #[cfg(feature = "metrics")]
    metrics: Arc<crate::metrics::ManagedMetrics>,
    tx: Sender,
    arenas: Arc<ArenaServer>,
    slots: Admission,
    calls: DashMap<u64, CancellationToken>,
    replies: Arc<reply::Replies>,
    probes: DashMap<u64, oneshot::Sender<bool>>,
    callbacks: DashMap<u64, Callback>,
    reads: DashMap<u64, (Weak<RdmaSocket>, ReadHandle)>,
    stop: CancellationToken,
    worker: Worker,
}

/// Dropping a worker can discard a lane without returning from its read loop.
/// Cancel its jobs and release only this lane's handed-off slots.
struct LaneGuard<'a> {
    peer: &'a Peer,
    waiter: Option<&'a Waiter>,
}

impl Drop for LaneGuard<'_> {
    fn drop(&mut self) {
        self.peer.stop.cancel();
        if let Some(waiter) = self.waiter {
            waiter.cancel_managed(self.peer, None);
        }
    }
}

async fn serve_lane(peer: Arc<Peer>, base: Context, stream: Stream, start: u64) -> Result<()> {
    let mut guard = LaneGuard {
        peer: &peer,
        waiter: None,
    };
    // Cold lanes need only readiness state. Allocate replay protection and
    // template storage on the first complete frame.
    let mut state = None;
    let run = stream.run_batches(true, |frames| {
        let (ids, templates) = state.get_or_insert_with(|| {
            // A lane that never received a frame cannot own completions.
            // Arm cleanup before its first submission, including on panic.
            guard.waiter = Some(&base.state.waiter);
            (
                Issued::new(start),
                (0..TEMPLATES).map(|_| None::<Prepared>).collect::<Vec<_>>(),
            )
        });
        #[cfg(feature = "metrics")]
        let (count, start) = (frames.len(), Instant::now());
        let mut pending = frames.drain(..);
        while let Some((control, _)) = pending.as_slice().first() {
            if let Op(Descriptor::Submit { template, .. }) = control {
                let spec = templates
                    .get_mut(usize::from(*template))
                    .and_then(Option::as_mut)
                    .ok_or_else(|| invalid("undefined request template"))?;
                spec.submit(&base, &peer, ids, &mut pending)?;
                continue;
            }
            let (control, data) = pending.next().unwrap();
            // Definitions and submissions share a FIFO. Install the definition
            // before dispatch so a later call can never race task scheduling.
            let control = match control {
                Control::RenewIds { start } if data.is_empty() => {
                    let start = ids.renew(start, || base.state.waiter.reserve_ids())?;
                    peer.tx.notify(Control::Ids { start });
                    continue;
                }
                Control::Define { template, spec } => {
                    let entry = templates
                        .get_mut(usize::from(template))
                        .ok_or_else(|| invalid("invalid template index"))?;
                    if !data.is_empty()
                        || entry.is_some()
                        || spec.endpoint.transport() != Transport::RDMA
                        || !Template::fits(&spec.endpoint, &spec.method)
                    {
                        return Err(invalid("invalid or duplicate request template"));
                    }
                    *entry = Some(Prepared::new(spec));
                    continue;
                }
                control => control,
            };
            if let Control::Call(Call {
                request: Submission { id, .. },
                ..
            })
            | Control::Read { id, .. }
            | Control::RespondBlocks { id, .. }
            | Control::RejectedSubmission { id } = &control
            {
                ids.accept(*id)?;
            }
            peer.receive(&base, control, data)?;
        }
        #[cfg(feature = "metrics")]
        peer.metrics.drained(count, start);
        Ok(())
    });
    tokio::select! {
        biased;
        () = peer.stop.cancelled() => Ok(()),
        result = run => result,
    }
}

impl Peer {
    fn new(
        worker: Worker,
        stop: CancellationToken,
        tx: Sender,
        arenas: Arc<ArenaServer>,
        slots: Admission,
        replies: Arc<reply::Replies>,
        #[cfg(feature = "metrics")] metrics: Arc<crate::metrics::ManagedMetrics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            worker,
            #[cfg(feature = "metrics")]
            traffic: Default::default(),
            #[cfg(feature = "metrics")]
            metrics,
            tx,
            arenas,
            slots,
            calls: DashMap::with_shard_amount(32),
            replies,
            probes: DashMap::with_shard_amount(32),
            callbacks: DashMap::with_shard_amount(32),
            reads: DashMap::with_shard_amount(32),
            stop,
        })
    }

    fn reserve(&self, len: usize, progress: bool) -> Result<Permit> {
        let cost = request_slots(len);
        if progress {
            self.slots.progress(cost)
        } else {
            self.slots.acquire(cost)
        }
    }

    fn admit(&self, id: u64, len: usize, progress: bool) -> Option<Permit> {
        match self.reserve(len, progress) {
            Ok(permit) => Some(permit),
            Err(error) => {
                #[cfg(feature = "metrics")]
                {
                    self.metrics.rejected();
                    if let Some(traffic) = self.traffic.get() {
                        traffic.rejected.increment(1);
                    }
                }
                self.tx.notify(Control::Failed { id, error });
                None
            }
        }
    }

    fn receive(
        self: &Arc<Self>,
        base: &Context,
        control: Control,
        data: impl Into<crate::Payload>,
    ) -> Result<()> {
        let data = data.into();
        match control {
            Control::Call(call) => {
                let plan = RequestPlan::new(
                    &call.request,
                    data.len(),
                    matches!(call.route, Route::Callback(_)),
                )?;
                let id = call.request.id;
                // Unlike the packed four-bit field, a named control can
                // contain an out-of-range SL. Reject just this RPC.
                if let Some(qos) = plan.rdma_qos
                    && let Err(error) = qos.validate()
                {
                    self.respond(id, Err(error));
                    return Ok(());
                }
                if let Some(slot) = self.admit(id, plan.len, plan.progress) {
                    self.forward(
                        base,
                        id,
                        Operation::Request(Box::new(PendingRequest {
                            call,
                            plan,
                            payload: data,
                            resume: Resume::Fresh,
                        })),
                        slot,
                    )?;
                }
            }
            Control::Read {
                id,
                token,
                regions,
                ops,
            } if data.is_empty() => {
                if let Some(slot) = self.admit(id, 0, true) {
                    self.forward(
                        base,
                        id,
                        Operation::Read {
                            token,
                            regions,
                            ops,
                        },
                        slot,
                    )?;
                }
            }
            Op(Descriptor::Cancel { id }) => {
                if let Some(call) = self.calls.get(&id) {
                    call.cancel();
                } else {
                    base.state.waiter.cancel_managed(self, Some(id));
                }
            }
            Op(Descriptor::Confirm { token, ok }) => {
                if let Some((_, tx)) = self.probes.remove(&token) {
                    let _ = tx.send(ok);
                }
            }
            Control::RejectedSubmission { id } => {
                self.respond(id, Err(ErrorKind::Overloaded.into()))
            }
            Control::CallbackOverloaded { token } => {
                if let Some((_, callback)) = self.callbacks.remove(&token) {
                    let _ = callback.reply.send(Err(ErrorKind::Overloaded.into()));
                }
            }
            Control::Respond { token, header } => {
                if let Some((_, callback)) = self.callbacks.remove(&token) {
                    let _ = callback.reply.send(Ok(CallbackReply::Inline(header, data)));
                }
            }
            Control::RespondBlocks {
                token,
                id,
                header,
                blocks,
            } if data.is_empty() => {
                crate::managed::protocol::request_len(None, &blocks, 0)?;
                if blocks.is_empty() {
                    return Err(invalid("missing callback body blocks"));
                }
                let delivered = self.callbacks.remove(&token).is_some_and(|(_, callback)| {
                    callback
                        .reply
                        .send(Ok(CallbackReply::Shared { id, header, blocks }))
                        .is_ok()
                });
                if !delivered {
                    self.tx.notify(Control::Failed {
                        id,
                        error: ErrorKind::Timeout.into(),
                    });
                }
            }
            Op(Descriptor::CloseRead { id }) => {
                if let Some((_, (path, handle))) = self.reads.remove(&id)
                    && handle.is_pending()
                    && let Some(socket) = path.upgrade()
                {
                    socket.set_error();
                }
            }
            _ => return Err(invalid("unexpected client control")),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::forward::route;
    use super::*;
    use crate::{
        ErrorKind, Message, MsgMeta, PayloadFormat, ReplyKind,
        managed::{
            protocol::{Deadline, MAX_CALLS, SLOT_BYTES},
            stream::test_sender,
        },
        task::MemoryRoutes,
    };
    use ruapc_bufpool::managed::ring;
    use std::time::{Duration, Instant};

    fn reply(id: u64, body: Bytes) -> Message {
        Message::new(
            MsgMeta::response(id, PayloadFormat::Json, ReplyKind::Application),
            body.into(),
        )
    }

    pub(super) fn test_peer(tx: Sender) -> Arc<Peer> {
        Peer::new(
            Worker::test(),
            CancellationToken::new(),
            tx,
            ArenaServer::new(vec![]),
            Admission::default(),
            reply::pair().0,
            #[cfg(feature = "metrics")]
            crate::metrics::Metrics::default().managed(),
        )
    }

    #[tokio::test]
    async fn cancelled_read_destination_does_not_publish_or_pin_the_pool() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let end = Instant::now() + Duration::from_secs(3);
        let owner = route(&peer, waiter.reserve_ids().unwrap());
        let (id, rx) = waiter.alloc_managed(end, MemoryRoutes::default(), owner.clone());
        waiter.bind_connection(id, 7);
        let (buffer, dest) = owner
            .read_destination(SLOT_BYTES, SLOT_BYTES, end, || true)
            .await
            .unwrap();
        drop(rx);
        assert!(!peer.replies.pool.release_idle());
        dest.deliver(
            &waiter,
            7,
            MsgMeta::response(id, PayloadFormat::Json, ReplyKind::Application),
            buffer,
        );
        assert!(peer.replies.pool.release_idle());
        assert_eq!(waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn ranges_skip_direct_ids_and_a_retry_cannot_handoff_the_first_id() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let deadline = Instant::now() + Duration::from_secs(1);
        let direct = waiter.alloc(Duration::from_secs(1));
        let first = waiter.reserve_ids().unwrap();
        assert!(first > direct.0);
        assert_eq!(first % crate::managed::ID_ALIGN, 0);
        let owner = route(&peer, first);
        let alloc = || waiter.alloc_managed(deadline, MemoryRoutes::default(), owner.clone());
        let (initial, rx) = alloc();
        assert_eq!(initial, first);
        drop(rx);
        let (retry, rx) = alloc();
        assert_eq!(retry, first + crate::managed::ID_COUNT);
        assert!(waiter.reserve_ids().unwrap() > retry);
        waiter.bind_connection(retry, 1);
        let mut slot = Some(peer.slots.acquire(1).unwrap());
        assert!(!waiter.handoff(&owner, &mut slot));
        waiter.post(retry, Some(1), reply(retry, Bytes::new()));
        rx.recv().await.unwrap();
        drop(direct);
        assert_eq!(waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn colliding_worker_routes_survive_inline_rollback_and_expiry() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = Waiter::default();
        let table = waiter.completions.get_or_init(Completions::default);
        let mut ids = table.collisions();
        let end = Instant::now() + Duration::from_secs(60);
        let inline: Vec<_> = ids
            .by_ref()
            .take(4)
            .map(|id| table.prepare(id, 3, end, &peer).unwrap())
            .collect();
        let a = ids.next().unwrap();
        let b = ids.next().unwrap();
        assert!(table.prepare(a, 3, end, &peer).is_none());
        let (id, first) = waiter.alloc_managed(end, MemoryRoutes::default(), route(&peer, a));
        let owner = route(&peer, b);
        let (second_id, second) = waiter.alloc_managed(end, MemoryRoutes::default(), owner.clone());
        assert_eq!((id, second_id), (a, b));
        waiter.bind_connection(a, 3);
        waiter.bind_connection(b, 4);
        assert_eq!(table.len(), 6);
        waiter.post(b, Some(3), Message::default());
        waiter.post_managed(
            4,
            MsgMeta::response(b, PayloadFormat::Json, ReplyKind::Application),
            &route(&peer, b),
            Err(ErrorKind::InvalidArgument.into()),
        );
        assert!(waiter.contains_message_id(b));
        drop(first);
        drop(inline);
        waiter.fail_connection(3, &ErrorKind::ConnectionClosed.into());
        assert_eq!(table.len(), 1);
        assert!(Arc::ptr_eq(&waiter.managed_route(b, 4).unwrap().0, &owner));
        waiter.expire(end);
        assert_eq!(second.recv().await.unwrap_err().kind, ErrorKind::Timeout);
        assert_eq!(waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn handoff_routes_exactly_one_completion_and_releases_admission() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx.clone());
        let other = test_peer(tx);
        let waiter = Waiter::default();
        let deadline = Instant::now() + Duration::from_secs(1);
        let base = waiter.reserve_ids().unwrap();
        for n in 0..6 {
            let owner = route(&peer, base + n);
            let (id, rx) = waiter.alloc_managed(deadline, MemoryRoutes::default(), owner.clone());
            let mut slot = Some(peer.slots.acquire(1).unwrap());
            assert!(!waiter.handoff(&owner, &mut slot)); // not bound
            waiter.bind_connection(id, 7);
            assert!(!waiter.handoff(&route(&peer, id), &mut slot));
            if n == 5 {
                waiter.post(id, Some(7), reply(id, Bytes::new()));
                assert!(!waiter.handoff(&owner, &mut slot));
                rx.recv().await.unwrap();
                continue;
            }
            assert!(waiter.handoff(&owner, &mut slot));
            rx.disarm();
            assert!(slot.is_none());
            waiter.cancel_managed(&other, Some(id));
            waiter.cancel_managed(&other, None);
            waiter.post(id, Some(8), Message::default());
            assert!(waiter.contains_message_id(id));
            match n {
                0 => waiter.post(id, Some(7), reply(id, Bytes::from_static(b"ok"))),
                1 => waiter.fail_connection(7, &ErrorKind::ConnectionClosed.into()),
                2 => waiter.expire(deadline),
                3 => waiter.cancel_managed(&peer, Some(id)),
                _ => waiter.cancel_managed(&peer, None),
            }
            assert_eq!(waiter.pending_count(), 0);
            assert_eq!(peer.slots.available(), MAX_CALLS);
        }
        let mut buf = bytes::BytesMut::new();
        reader.read(&mut buf, ring::CAPACITY).unwrap();
        let mut next = || {
            ruapc_wire::ipc::decode_frame::<Control>(&mut buf)
                .unwrap()
                .unwrap()
        };
        let (head, body) = next();
        assert!(matches!(head, Op(Descriptor::Reply { id, .. }) if id == base));
        assert_eq!(body, &b"ok"[..]);
        for (n, kind) in [(1, ErrorKind::ConnectionClosed), (2, ErrorKind::Timeout)] {
            assert!(
                matches!(next(), (Control::Failed { id, error }, _) if id == base+n && error.kind == kind)
            );
        }
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn synchronous_routes_finish_once_with_the_original_binding() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx.clone());
        let other = test_peer(tx);
        let waiter = Waiter::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        let base = waiter.reserve_ids().unwrap();
        let slots = waiter.completions.get_or_init(Completions::default);
        for n in 0..9 {
            let id = base + n;
            let permit = peer.slots.acquire(1).unwrap();
            let ticket = slots.prepare(id, 7, deadline, &peer).unwrap();
            assert_eq!(waiter.deadline_on_connection(id, 7), Some(deadline));
            assert!(waiter.managed_route(id, 8).is_none());
            waiter.post(id, Some(8), Message::default());
            assert!(waiter.contains_message_id(id));
            match n {
                0 => {
                    // The response won before submission returned. Disconnect
                    // cannot replace it and the slot cannot be reused yet.
                    waiter.post(id, Some(7), reply(id, Bytes::new()));
                    waiter.fail_connection(7, &ErrorKind::ConnectionClosed.into());
                    assert_eq!(
                        reader
                            .read(&mut bytes::BytesMut::new(), ring::CAPACITY)
                            .unwrap()
                            .0,
                        0
                    );
                }
                1 | 6 => waiter.fail_connection(7, &ErrorKind::ConnectionClosed.into()),
                2 => waiter.expire(deadline),
                _ => {}
            }
            if n == 6 {
                // Synchronous post failure. Discard the raced error and
                // let the normal retry cycle decide what to do.
                drop(ticket);
                drop(permit);
                assert!(!waiter.contains_message_id(id));
                continue;
            }
            ticket.commit(permit, Default::default());
            waiter.cancel_managed(&other, Some(id));
            waiter.cancel_managed(&other, None);
            match n {
                0..=2 => {}
                3 => {
                    let (owner, _) = waiter.managed_route(id, 7).unwrap();
                    assert!(Arc::ptr_eq(&owner, &waiter.managed_route(id, 7).unwrap().0));
                    let meta = MsgMeta::response(id, PayloadFormat::Json, ReplyKind::Application);
                    waiter.post_managed(
                        7,
                        meta.clone(),
                        &route(&peer, id),
                        Err(ErrorKind::InvalidArgument.into()),
                    );
                    assert!(waiter.contains_message_id(id));
                    waiter.post_managed(
                        7,
                        meta,
                        &owner,
                        Ok(Receipt::Reused {
                            grant: 88,
                            len: 4096,
                        }),
                    );
                }
                4 => waiter.fail_connection(7, &ErrorKind::ConnectionClosed.into()),
                5 => waiter.expire(deadline),
                7 => waiter.cancel_managed(&peer, Some(id)),
                _ => waiter.cancel_managed(&peer, None),
            }
            waiter.post(id, Some(7), reply(id, Bytes::new()));
            assert_eq!(waiter.pending_count(), 0);
            assert_eq!(peer.slots.available(), MAX_CALLS);
        }
        let mut buf = bytes::BytesMut::new();
        reader.read(&mut buf, ring::CAPACITY).unwrap();
        for n in 0..6 {
            let (control, _) = ruapc_wire::ipc::decode_frame::<Control>(&mut buf)
                .unwrap()
                .unwrap();
            match control {
                Op(Descriptor::Reply { id, .. }) if n == 0 => assert_eq!(id, base),
                Op(Descriptor::SharedReply {
                    id,
                    grant: 88,
                    len: 4096,
                    ..
                }) if n == 3 => assert_eq!(id, base + n),
                Control::Failed { id, error } => {
                    assert_eq!(id, base + n);
                    assert_eq!(
                        error.kind,
                        if n % 3 == 1 {
                            ErrorKind::ConnectionClosed
                        } else {
                            ErrorKind::Timeout
                        }
                    );
                }
                _ => panic!("wrong completion"),
            }
        }
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn invalid_service_level_rejects_only_the_named_call() {
        let base = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx);
        let endpoint: crate::Endpoint = "tcp+rdma://127.0.0.1:1".parse().unwrap();
        let by = Deadline::new(Instant::now() + Duration::from_secs(10));
        let call = |id, service_level| {
            Control::Call(Call {
                request: Submission {
                    id,
                    service_level,
                    traffic_class: 0,
                    metadata: Default::default(),
                    shared: None,
                    memory: None,
                    connect_by: by.0,
                    parent_deadline: None,
                },
                route: Route::Peer(endpoint.clone()),
                method: "Test/run".into(),
                timeout: Duration::from_secs(1),
                max_retries: 0,
                use_msgpack: true,
            })
        };
        peer.receive(&base, call(1, 16), Bytes::new()).unwrap();
        assert!(peer.calls.is_empty());
        let mut buf = bytes::BytesMut::new();
        reader.read(&mut buf, ring::CAPACITY).unwrap();
        assert!(matches!(
            ruapc_wire::ipc::decode_frame::<Control>(&mut buf).unwrap(),
            Some((Control::Failed { id: 1, error }, _)) if error.kind == ErrorKind::InvalidArgument
        ));
        // A new call on the same lane can still reach the worker.
        peer.receive(&base, call(2, 15), Bytes::new()).unwrap();
        assert!(peer.calls.contains_key(&2));
        peer.stop.cancel();
    }

    #[tokio::test]
    async fn cancellation_precedes_first_poll_and_survives_a_suspended_send() {
        // No reply: the original ID must become directly cancellable on
        // the network waiter, even after cold connection establishment.
        let config = crate::rdma::test_utils::small_rdma_config();
        let mut router = crate::Router::default();
        let (announced, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
        router.add_method::<(), ()>(
            "Worker/hold",
            Box::new(move |ctx, _| {
                announced.send(ctx.msg_meta().msgid).unwrap();
                Ok(())
            }),
        );
        let server = crate::Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let base = Context::create(&config).unwrap();
        let endpoint = crate::Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = &base.state.waiter;
        let start = waiter.reserve_ids().unwrap();
        let submit = |id| {
            let call = Call {
                request: Submission {
                    service_level: 0,
                    traffic_class: 0,
                    metadata: Default::default(),
                    id,
                    shared: None,
                    memory: None,
                    connect_by: Deadline::new(Instant::now() + Duration::from_secs(10)).0,
                    parent_deadline: None,
                },
                route: Route::Peer(endpoint.clone()),
                method: "Worker/hold".into(),
                timeout: Duration::from_secs(30),
                max_retries: 0,
                use_msgpack: true,
            };
            peer.receive(&base, Control::Call(call), Bytes::from_static(&[0xc0]))
                .unwrap();
        };
        let cancel = |id| {
            peer.receive(&base, Op(Descriptor::Cancel { id }), Bytes::new())
                .unwrap()
        };
        // This test uses a current-thread runtime. No worker has run yet.
        submit(start);
        cancel(start);
        submit(start + 1);
        assert_eq!(peer.calls.len(), 2);
        tokio::time::timeout(Duration::from_secs(10), async {
            assert_eq!(arrivals.recv().await, Some(start + 1));
            while !peer.calls.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!waiter.contains_message_id(start));
        assert!(waiter.contains_message_id(start + 1));
        assert_eq!(peer.slots.available(), MAX_CALLS - 1);
        cancel(start + 1);
        assert!(!waiter.contains_message_id(start + 1));
        assert_eq!(peer.slots.available(), MAX_CALLS);

        base.state.socket_pool.stop();
        server.stop();
        tokio::join!(base.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn aborting_a_lane_returns_its_permits_and_preserves_other_lanes() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let first = test_peer(tx.clone());
        let other = test_peer(tx);
        let waiter = Arc::new(Waiter::default());
        let slots = waiter.completions.get_or_init(Completions::default);
        let deadline = Instant::now() + Duration::from_secs(5);
        for (id, peer) in [(1, &first), (2, &other)] {
            slots
                .prepare(id, 7, deadline, peer)
                .unwrap()
                .commit(peer.slots.acquire(1).unwrap(), Default::default());
        }
        let (ready, started) = oneshot::channel();
        let task = tokio::spawn({
            let waiter = waiter.clone();
            let first = first.clone();
            async move {
                let _guard = LaneGuard {
                    peer: &first,
                    waiter: Some(&waiter),
                };
                ready.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
        started.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(first.stop.is_cancelled());
        assert_eq!(first.slots.available(), MAX_CALLS);
        assert!(!other.stop.is_cancelled());
        assert_eq!(other.slots.available(), MAX_CALLS - 1);
        assert!(!waiter.contains_message_id(1));
        assert!(waiter.contains_message_id(2));
    }

    #[tokio::test]
    async fn shared_drain_releases_credits_before_publishing_replies_to_each_lane() {
        let (tx1, _stream1, _socket1, mut rx1) = test_sender();
        let (tx2, _stream2, _socket2, mut rx2) = test_sender();
        let peers = [test_peer(tx1), test_peer(tx2)];
        let waiter = Waiter::default();
        let slots = waiter.completions.get_or_init(Completions::default);
        let mut batch = ReplyBatch::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut ids = Vec::new();
        for n in 0..10 {
            let peer = &peers[n % 2];
            // Identical SDK slot numbers in different leases.
            let id = waiter.reserve_ids().unwrap() + 7;
            ids.push(id);
            let permit = peer.slots.acquire(1).unwrap();
            slots
                .prepare(id, 7, deadline, peer)
                .unwrap()
                .commit(permit, Default::default());
            let response = reply(id, Bytes::from(vec![n as u8]));
            waiter.post_response(id, Some(7), response, Some(&mut batch));
        }
        assert_eq!(waiter.pending_count(), 0);
        assert!(peers.iter().all(|p| p.slots.available() == MAX_CALLS));
        batch.flush();
        assert!(peers.iter().all(|p| p.slots.available() == MAX_CALLS));
        for (lane, rx) in [&mut rx1, &mut rx2].into_iter().enumerate() {
            let mut buf = bytes::BytesMut::new();
            rx.read(&mut buf, ring::CAPACITY).unwrap();
            for n in (lane..10).step_by(2) {
                let (control, body) = ruapc_wire::ipc::decode_frame::<Control>(&mut buf)
                    .unwrap()
                    .unwrap();
                assert!(matches!(control, Op(Descriptor::Reply { id, .. }) if id == ids[n]));
                assert_eq!(body.as_ref(), [n as u8]);
            }
            assert!(buf.is_empty());
        }
    }
}
