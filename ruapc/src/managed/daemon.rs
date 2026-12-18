//! A single RDMA client State shared by local processes, with independent
//! per-connection arena namespaces, cancellation, and callback routing.
pub mod admin;
mod connections;
mod reply;
mod slots;
mod submit;
mod worker;
use crate::rdma::ManagedTraffic;
pub(crate) use reply::Receipt;
pub(crate) use slots::{Completion, Completions, ReplyBatch};
use submit::{Operation, PendingRequest, Prepared, RequestPlan, Resume};
use worker::{Worker, Workers};

use bytes::Bytes;
use dashmap::DashMap;
use ruapc_bufpool::{
    RemoteBufferInfo,
    managed::{ArenaBudget, ArenaServer, Region, refuse_stream, ring, send_stream},
};
use ruapc_memory::SpaceLayout;
use ruapc_rdma::ReadHandle;
use ruapc_wire::{EncodedPayload, RdmaBinding};
use std::{
    fmt, fs,
    io::{Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        net::UnixStream,
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use thin_vec::ThinVec;
use tokio::{
    net::UnixListener,
    signal::unix::{SignalKind, signal},
    sync::oneshot,
};
use tokio_util::sync::CancellationToken;

use super::{
    admission::{Admission, Permit, Shared},
    protocol::*,
    stream::{Credits, Sender, Stream},
    watchdog::daemon as watchdog,
};
use crate::{
    Buffer, Client, Context, CopyOp, Error, ErrorKind, Message, MsgFlags, MsgMeta, Payload, Result,
    SocketPoolConfig, Transport, core::ContextEndpoint, rdma::RdmaSocket, task::next_conn_id,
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

// A submission pump competes with network dispatch and callbacks on the
// same runtime. Limit the automatic fan-out for small runtimes and give
// the common single-QP setup a single ring pair.
fn lane_count(requested: usize, qps: u32, workers: usize) -> Result<usize> {
    match requested {
        0 if qps <= 1 => Ok(1),
        0 => Ok((workers.saturating_mul(2) / 3)
            .clamp(1, 10)
            .min(qps.saturating_mul(3) as usize)),
        n @ 1..=ring::MAX_LANES => Ok(n),
        _ => Err(invalid("rdma_manager_lanes must be between 0 and 16")),
    }
}

/// Runs a local communication manager until interrupted. Use a private directory
/// shared only with trusted clients. The socket is created with mode 0600.
/// Every application connects once per State and must exit before the daemon.
pub async fn serve(path: &Path, config: &SocketPoolConfig) -> Result<()> {
    serve_with_admin(path, config, None).await
}

pub async fn serve_with_admin(
    path: &Path,
    config: &SocketPoolConfig,
    admin: Option<admin::Config>,
) -> Result<()> {
    let Some(rdma) = &config.rdma else {
        return Err(invalid("ruapcd requires a local rdma configuration"));
    };
    if config.rdma_manager_sock.is_some() {
        return Err(invalid("ruapcd cannot connect to another manager"));
    }
    let threads = tokio::runtime::Handle::current().metrics().num_workers();
    let lanes = lane_count(
        config.rdma_manager_lanes,
        rdma.peers.connections_per_peer,
        threads,
    )?;
    let count = worker::worker_count(
        config.rdma_manager_workers,
        lanes,
        threads,
        rdma.peers.connections_per_peer,
    )?;
    let mut incoming = connections::Connections::new(config)?;
    let base = Context::create(config)?;
    if base.state.rdma_devices.is_empty() {
        return Err(invalid("ruapcd found no usable RDMA devices"));
    }
    let budget = ArenaBudget::new(config.buffer_pool_memory);
    let rx_budget = ArenaBudget::new(config.buffer_pool_memory);
    let staging = ArenaBudget::new(config.buffer_pool_memory.min(MAX_STAGING));
    let (listener, _guard) = BoundSocket::bind(path)?;
    let mut tasks = tokio::task::JoinSet::new();
    let mut workers = Workers::start(count, &mut tasks);
    let watchdog_ms = config.rdma_manager_watchdog_ms;
    let heartbeat = workers.watchdog(watchdog_ms, &mut tasks);
    let (clients, _admin_guard) = if let Some(admin) = admin {
        let clients = admin::Clients::default();
        let server = admin::Server {
            clients: clients.clone(),
            state: base.state.clone(),
            budget: budget.clone(),
            staging: staging.clone(),
            rx_budget: rx_budget.clone(),
            lanes,
            workers: count,
            heartbeat: heartbeat.clone(),
        };
        (Some(clients), Some(server.start(admin, &mut tasks)?))
    } else {
        (None, None)
    };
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
        let arenas = ArenaServer::with_budget(
            base.state
                .rdma_devices
                .iter()
                .map(|d| d.registrar())
                .collect(),
            config.buffer_pool_memory,
            budget.clone(),
        );
        let slots = slots.clone();
        let clients = clients.clone();
        let staging = staging.clone();
        let placement = Placement {
            opening,
            rx_budget: rx_budget.clone(),
            workers: workers.assign(lanes),
            heartbeat: heartbeat.clone(),
        };
        tasks.spawn(async move {
            if let Err(error) =
                serve_client(socket, base, arenas, slots, staging, placement, clients).await
            {
                tracing::debug!(%error, "ruapcd client disconnected");
            }
            Ok(())
        });
    }
    tasks.shutdown().await;
    Ok(())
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

struct Placement {
    opening: connections::Opening,
    rx_budget: Arc<ArenaBudget>,
    workers: Vec<Worker>,
    heartbeat: Option<watchdog::Heartbeats>,
}

struct Handshake {
    _growth: Growth,
    connections: Vec<Lane>,
    monitor: Option<watchdog::Channel>,
    process: ProcessNonce,
    replies: Arc<reply::Replies>,
}

fn handshake(
    mut socket: UnixStream,
    state: Arc<crate::State>,
    rx_budget: Arc<ArenaBudget>,
    lanes: usize,
    heartbeat: Option<watchdog::Heartbeats>,
) -> Result<(Handshake, UnixStream)> {
    configure(&socket, Some(HANDSHAKE))?;
    let mut hello = [0; 8];
    socket.read_exact(&mut hello)?;
    if &hello != HELLO {
        return Err(invalid("unknown ruapcd protocol"));
    }
    let (client, growth) = UnixStream::pair()?;
    let shutdown = Growth(growth.try_clone()?);
    send_stream(&socket, &client)?;
    drop(client);
    let mut process = ProcessNonce::default();
    socket.read_exact(&mut process)?;
    let monitor = watchdog::offer(&socket, heartbeat)?;
    let mut limit = [0; 8];
    socket.read_exact(&mut limit)?;
    let limit = u64::from_le_bytes(limit).min(MAX_STAGING as u64) as usize;
    let pool = ruapc_bufpool::managed::rx::Pool::offer(
        &socket,
        state.rdma_devices.iter().map(|d| d.registrar()).collect(),
        limit,
        rx_budget,
    )?;
    let replies = reply::Replies::new(pool, limit);
    let mut result = Vec::with_capacity(lanes);
    for rings in ring::offer_lanes(&socket, lanes)? {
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
            replies,
        },
        growth,
    ))
}

struct Callback {
    ctx: Context,
    reply: oneshot::Sender<(MsgFlags, Bytes)>,
}

pub(crate) struct Peer {
    #[cfg(feature = "metrics")]
    traffic: std::sync::OnceLock<admin::Handles>,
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

async fn serve_client(
    socket: tokio::net::UnixStream,
    base: Context,
    arenas: Arc<ArenaServer>,
    slots: Arc<Shared>,
    staging: Arc<ArenaBudget>,
    placement: Placement,
    clients: Option<admin::Clients>,
) -> Result<()> {
    let pid = clients
        .as_ref()
        .and_then(|_| socket.peer_cred().ok()?.pid())
        .filter(|pid| *pid > 0);
    let lanes = placement.workers.len();
    let socket = socket.into_std()?;
    let owner = arenas.clone();
    let state = base.state.clone();
    // The handshake and arena service use the same dedicated thread.
    // Slow SDKs cannot occupy the blocking pool needed for RX registration.
    let opening = placement.opening;
    let client = opening.client.clone();
    let (ready, result) = oneshot::channel();
    std::thread::Builder::new()
        .name("ruapcd-arenas".into())
        .spawn(move || {
            if !opening.has_headroom(lanes) {
                let _ = refuse_stream(&socket);
                let _ = ready.send(Err(ErrorKind::Overloaded.into()));
                return;
            }
            let setup = handshake(
                socket,
                state,
                placement.rx_budget,
                lanes,
                placement.heartbeat,
            );
            drop(opening.handshake);
            match setup {
                Ok((hello, growth)) => {
                    if ready.send(Ok(hello)).is_ok()
                        && let Err(error) = owner.serve_with_staging(growth, staging)
                    {
                        tracing::debug!(%error,"arena allocator stopped");
                    }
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
        replies,
    } = result.await.map_err(invalid)??;
    let mut slots = slots.for_process(process);
    let _connected =
        clients.map(|clients| clients.register(pid, &mut slots, &arenas, &replies.pool));
    let credits = Credits::default();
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
    ) in placement.workers.into_iter().zip(connections)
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
        if let Some(client) = &_connected {
            client.attach(&peer);
        }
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
                for peer in &peers {
                    peer.reads.retain(|_, (_, handle)| handle.is_pending());
                }
                if last_sweep.elapsed()>=STAGING_IDLE {
                    replies.retire_idle();
                    last_sweep=Instant::now();
                }
            }
        }
    }
}

/// Dropping a worker can discard a lane without returning from its read loop.
/// Cancel its jobs and release only this lane's handed-off slots.
struct LaneGuard<'a> {
    peer: &'a Peer,
    waiter: Option<&'a crate::Waiter>,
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
                super::ids::Issued::new(start),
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
            | Control::Transfer { id, .. } = &control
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

    fn receive(self: &Arc<Self>, base: &Context, control: Control, data: Bytes) -> Result<()> {
        match control {
            Control::Call(call) => {
                let plan = RequestPlan::new(
                    &call.request,
                    data.len(),
                    matches!(call.route, Route::Callback(_)),
                )?;
                let id = call.request.id;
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
            Control::Transfer {
                id,
                token,
                regions,
                ops,
                direction,
            } if data.is_empty() => {
                if let Some(slot) = self.admit(id, 0, true) {
                    self.forward(
                        base,
                        id,
                        Operation::Transfer {
                            token,
                            regions,
                            ops,
                            direction,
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
            Control::Respond { token, flags } => {
                if let Some((_, callback)) = self.callbacks.remove(&token) {
                    let _ = callback.reply.send((flags, data));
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

    async fn execute(
        self: &Arc<Self>,
        base: &Context,
        id: u64,
        operation: Operation,
        slot: Permit,
    ) {
        let mut slot = Some(slot);
        let result = match operation {
            Operation::Request(request) => match self.request(base, *request, &mut slot).await {
                Ok(None) => return,
                Ok(Some(reply)) => Ok(reply),
                Err(err) => Err(err),
            },
            Operation::Transfer {
                token,
                regions,
                ops,
                direction,
            } => self
                .transfer(token, &regions, &ops, direction)
                .await
                .map(Completion::Inline),
        };
        drop(slot);
        self.respond(id, result);
    }

    async fn transfer(
        &self,
        token: u64,
        regions: &[Region],
        ops: &[CopyOp],
        direction: Direction,
    ) -> Result<Message> {
        let ctx = self
            .callbacks
            .get(&token)
            .ok_or(ErrorKind::NotConnected)?
            .ctx
            .clone();
        if ctx.is_expired() {
            return Err(ErrorKind::Timeout.into());
        }
        let local = self.arenas.claim(regions).map_err(invalid)?;
        match direction {
            Direction::Read => drop(ctx.remote_read(ops, local).await?),
            Direction::Write => drop(ctx.remote_write(ops, local).await?),
        }
        Ok(Message::new(MsgMeta::default(), Payload::Empty))
    }

    async fn request(
        self: &Arc<Self>,
        base: &Context,
        pending: PendingRequest,
        slot: &mut Option<Permit>,
    ) -> Result<Option<Completion>> {
        let PendingRequest {
            call,
            plan,
            payload,
            resume,
        } = pending;
        let Call {
            request,
            route,
            method,
            timeout,
            max_retries,
            use_msgpack,
        } = call;
        let Submission {
            id, shared, memory, ..
        } = request;
        let ruapc_wire::ipc::Memory {
            read,
            write,
            charge,
        } = memory.map(|m| *m).unwrap_or_default();
        let mut ctx = match route {
            Route::Peer(ep) if ep.transport() == Transport::RDMA => base.with_endpoint(ep),
            Route::Peer(_) => return Err(invalid("expected RDMA endpoint")),
            Route::Callback(token) => self
                .callbacks
                .get(&token)
                .ok_or(ErrorKind::NotConnected)?
                .ctx
                .clone(),
        };
        let first = matches!(resume, Resume::Fresh);
        let resuming_send = matches!(resume, Resume::Deferred(_) | Resume::Rerouted(_));
        let failed = match resume {
            Resume::Fresh => None,
            Resume::Deferred(by) | Resume::Rerouted(by) => {
                ctx.deadline = Some(ctx.deadline.map_or(by, |d| d.min(by)));
                matches!(resume, Resume::Rerouted(_))
                    .then(|| (ErrorKind::ConnectionClosed.into(), None))
            }
            Resume::Failed(error, nic) => Some((error, Some(nic))),
        };
        if let Some(by) = plan.parent {
            ctx.deadline = Some(ctx.deadline.map_or(by, |d| d.min(by)));
        }
        let client = Client {
            connect_timeout: plan.connect_by.saturating_duration_since(Instant::now()),
            timeout,
            max_retries,
            use_msgpack,
        };
        // Deferred and rerouted submissions already acquired a connection.
        // A zero connect budget still allows reuse under the response deadline.
        if ctx.is_expired() || (client.connect_timeout.is_zero() && !resuming_send) {
            return Err(ErrorKind::Timeout.into());
        }
        let source_len = layout(&read)?.map_or(0, |layout| layout.total());
        let writes = layout(&write)?;
        let demand = plan.demand(source_len, writes.as_ref(), charge);
        let attachments = Arc::new(Attachments {
            first: AtomicBool::new(first),
            scheduled: demand.is_some(),
            request: shared,
            id,
            peer: self.clone(),
            read,
            write,
            source_len,
            writes,
        });
        let forward = Forward {
            demand,
            traffic: plan.traffic,
            failed,
            payload,
            charge,
            attachments,
        };
        Ok(client
            .forward(&ctx, &method, &forward, slot)
            .await?
            .map(|r| forward.attachments.place(r)))
    }
}

fn layout(regions: &[Region]) -> Result<Option<SpaceLayout>> {
    // A zero-length region still identifies an attachment. Only a missing
    // region list can skip constructing the checked prefix sums.
    if regions.is_empty() {
        return Ok(None);
    }
    Ok(Some(SpaceLayout::from_lens(regions.iter().map(|r| r.len))?))
}

pub(crate) struct Forward {
    pub(crate) traffic: ManagedTraffic,
    demand: Option<(u64, u64)>,
    pub(crate) failed: Option<(Error, Option<String>)>,
    pub(crate) attachments: Arc<Attachments>,
    pub(crate) payload: Bytes,
    pub(crate) charge: u64,
}

impl Forward {
    pub(crate) async fn schedule(
        &self,
        path: &RdmaSocket,
        binding: RdmaBinding,
        by: Instant,
    ) -> Result<Option<Box<super::Reservation>>> {
        let peer = &self.attachments.peer;
        let Some((send, receive)) = self.demand else {
            return Ok(None);
        };
        let Some((device, account)) = peer.slots.device(path.queue_pair.device_index) else {
            return Ok(None);
        };
        #[cfg(feature = "metrics")]
        let start = Instant::now();
        let permit = device
            .acquire(path, binding, account, send, receive, by)
            .await?;
        #[cfg(feature = "metrics")]
        peer.metrics.dispatched(permit.limit, start);
        Ok(Some(permit))
    }

    /// Each attempt obtains a fresh exclusive view. Only a failure before
    /// admission can release the view and allow another attempt.
    pub(crate) fn claim_payload(&self) -> Result<Option<Buffer>> {
        let Some(region) = self.attachments.request else {
            return Ok(None);
        };
        let mut buffers = self
            .attachments
            .peer
            .arenas
            .claim(&[region])
            .map_err(invalid)?;
        Ok(Some(buffers.pop().expect("claimed one region")))
    }
}

pub(crate) struct Attachments {
    first: AtomicBool,
    // The worker keeps the device reservation until completion or handoff.
    scheduled: bool,
    request: Option<Region>,
    id: u64,
    peer: Arc<Peer>,
    read: Vec<Region>,
    write: Vec<Region>,
    source_len: u64,
    writes: Option<SpaceLayout>,
}

impl fmt::Debug for Attachments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Attachments")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

struct Remove<'a, T>(&'a DashMap<u64, T>, u64);
impl<T> Drop for Remove<'_, T> {
    fn drop(&mut self) {
        self.0.remove(&self.1);
    }
}

impl Attachments {
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn complete(&self, result: Result<Completion>, slot: Permit) {
        let result = result.map(|r| self.place(r));
        drop(slot);
        self.peer.respond(self.id, result);
    }

    // A pre-acceptance retry gets a fresh network identity. The original
    // request ID remains the completion identity on the local link.
    pub(crate) fn first_id(&self) -> Option<u64> {
        self.first.swap(false, Ordering::Relaxed).then_some(self.id)
    }

    pub(crate) fn has_reads(&self) -> bool {
        !self.read.is_empty()
    }
    pub(crate) fn has_writes(&self) -> bool {
        self.writes.is_some()
    }
    pub(crate) fn source_len(&self) -> u64 {
        self.source_len
    }
    pub(crate) fn write_layout(&self) -> &SpaceLayout {
        self.writes
            .as_ref()
            .expect("only calls with write regions create a managed write target")
    }
    pub(crate) fn write_regions(&self) -> ThinVec<RemoteBufferInfo> {
        self.write
            .iter()
            .map(|r| RemoteBufferInfo {
                len: r.len,
                ..Default::default()
            })
            .collect()
    }
    pub(crate) fn claim(&self) -> Result<Vec<Buffer>> {
        self.peer
            .arenas
            .claim(&self.write)
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::WouldBlock => ErrorKind::BuffersInUse.into(),
                _ => invalid(e),
            })
    }
    pub(crate) fn track_read(&self, socket: Weak<RdmaSocket>, handle: ReadHandle) {
        self.peer.reads.insert(self.id, (socket, handle));
    }
    pub(crate) fn initial_regions(&self, device: usize) -> Result<ThinVec<RemoteBufferInfo>> {
        if !self.has_reads() {
            return Ok(ThinVec::new());
        }
        Ok(self
            .peer
            .arenas
            .regions(&self.read, device)
            .map_err(invalid)?
            .into_iter()
            .collect())
    }

    pub(crate) async fn validate(&self, deadline: Instant) -> Result<()> {
        let token = next_conn_id();
        let (tx, rx) = oneshot::channel();
        self.peer.probes.insert(token, tx);
        let _guard = Remove(&self.peer.probes, token);
        self.peer.tx.notify(Op(Descriptor::Probe {
            id: self.id,
            token,
            by: Deadline::new(deadline).0,
        }));
        tokio::select! {
            () = self.peer.stop.cancelled() => Err(ErrorKind::ConnectionClosed.into()),
            result = tokio::time::timeout_at(deadline.into(), rx) => match result {
                Ok(Ok(true)) if Instant::now() < deadline => Ok(()),
                _ => Err(ErrorKind::Timeout.into()),
            }
        }
    }

    pub(crate) async fn regions(
        &self,
        device: usize,
        deadline: Instant,
    ) -> Result<Vec<RemoteBufferInfo>> {
        self.validate(deadline).await?;
        self.peer
            .arenas
            .regions(&self.read, device)
            .map_err(invalid)
    }

    pub(crate) fn callback(self: Arc<Self>, ctx: Context, payload: Payload) {
        self.peer.worker.clone().callback(self, ctx, payload);
    }

    async fn reverse(&self, ctx: &Context, payload: Payload) -> Result<()> {
        let ContextEndpoint::RdmaSession(ingress, _) = &ctx.endpoint else {
            return Err(ErrorKind::NotConnected.into());
        };
        let deadline = ctx.deadline.ok_or(ErrorKind::Timeout)?;
        // A callback can have expired while waiting in the worker inbox.
        // timeout_at alone would still poll the initial IPC send.
        if ctx.is_expired() {
            return Err(ErrorKind::Timeout.into());
        }
        if self.peer.stop.is_cancelled() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        let token = next_conn_id();
        let (reply, rx) = oneshot::channel();
        self.peer.callbacks.insert(
            token,
            Callback {
                ctx: ctx.clone(),
                reply,
            },
        );
        let _guard = Remove(&self.peer.callbacks, token);
        // The application needs only logical lengths. Keep server keys
        // and registration addresses on the trusted verbs path.
        let mut meta = ctx.msg_meta.clone();
        for region in meta.read_regions.iter_mut().chain(&mut meta.write_regions) {
            region.addr = 0;
            region.key = Default::default();
        }
        let exchange = async {
            self.peer.tx.send_received(
                Control::Callback {
                    id: self.id,
                    token,
                    meta,
                    by: Deadline::new(deadline),
                },
                payload,
            )?;
            rx.await
                .map_err(|_| Error::kind(ErrorKind::ConnectionClosed))
        };
        let (flags, data) = tokio::select! {
            biased;
            () = self.peer.stop.cancelled() => return Err(ErrorKind::ConnectionClosed.into()),
            result = tokio::time::timeout_at(deadline.into(), exchange) => {
                result.map_err(|_| ErrorKind::Timeout)??
            }
        };
        let mut meta = MsgMeta {
            msgid: ctx.msg_meta.msgid,
            flags: callback_flags(ctx.msg_meta.flags, flags),
            ..Default::default()
        };
        ingress
            .session
            .respond(
                &ingress.path,
                &mut meta,
                EncodedPayload(&data),
                &ctx.state,
                Some(deadline),
            )
            .await
    }
}

// The ingress hint belongs to the incoming route. Only the server's
// original flags can choose a QP or a codec for a callback response.
fn callback_flags(incoming: MsgFlags, result: MsgFlags) -> MsgFlags {
    MsgFlags::IsRsp
        | (incoming & (MsgFlags::UseMessagePack | MsgFlags::PreferRdmaIngress))
        | (result & MsgFlags::IsFrameworkError)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{Waiter, managed::stream::test_sender, task::MemoryRoutes};

    #[test]
    fn callbacks_keep_the_original_ingress_and_codec() {
        let routing = MsgFlags::UseMessagePack | MsgFlags::PreferRdmaIngress;
        let response = MsgFlags::IsRsp | MsgFlags::IsFrameworkError;
        assert_eq!(
            callback_flags(MsgFlags::IsReq | routing, response),
            response | routing
        );
        assert_eq!(
            callback_flags(MsgFlags::IsReq, response | routing),
            response
        );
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

    pub(super) fn test_peer(tx: Sender) -> Arc<Peer> {
        Peer::new(
            Worker::test(),
            CancellationToken::new(),
            tx,
            ArenaServer::new(vec![], 0),
            Admission::default(),
            crate::managed::daemon::reply::pair().0,
            #[cfg(feature = "metrics")]
            crate::metrics::Metrics::default().managed(),
        )
    }

    pub(super) fn route(peer: &Arc<Peer>, id: u64) -> Arc<Attachments> {
        Arc::new(Attachments {
            first: AtomicBool::new(true),
            scheduled: false,
            id,
            request: None,
            peer: peer.clone(),
            read: vec![],
            write: vec![],
            source_len: 0,
            writes: None,
        })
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
            .read_destination(SLOT_BYTES, SLOT_BYTES, end)
            .await
            .unwrap();
        drop(rx);
        assert!(!peer.replies.pool.release_idle());
        dest.deliver(
            &waiter,
            7,
            MsgMeta {
                msgid: id,
                ..Default::default()
            },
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
        waiter.post(retry, Some(1), Message::default());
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
            MsgMeta {
                msgid: b,
                ..Default::default()
            },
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
                waiter.post(id, Some(7), Message::default());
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
                0 => waiter.post(
                    id,
                    Some(7),
                    Message::new(MsgMeta::default(), Bytes::from_static(b"ok").into()),
                ),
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
    async fn reverse_calls_preserve_the_earlier_of_parent_and_wire_deadlines() {
        let connection = crate::rdma::test_utils::RdmaConnection::establish().await;
        let state = &connection.context.state;
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx);
        let parent = state.waiter.reserve_ids().unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        state
            .waiter
            .completions
            .get_or_init(Completions::default)
            .prepare(parent, connection.socket.session.conn_id, deadline, &peer)
            .unwrap()
            .commit(peer.slots.acquire(1).unwrap());

        for timeout_ms in [0, 60_000, 10_000] {
            let meta = MsgMeta {
                method: "Reverse/test".into(),
                flags: MsgFlags::IsReq,
                msgid: u64::from(timeout_ms),
                parent_msgid: Some(parent),
                timeout_ms,
                ..Default::default()
            };
            let wire = Duration::from_millis(u64::from(timeout_ms));
            let earliest = (Instant::now() + wire).min(deadline);
            state
                .handle_recv(
                    &crate::Socket::RDMA(connection.socket.clone()),
                    Message::new(meta, Payload::Empty),
                )
                .unwrap();
            let latest = (Instant::now() + wire).min(deadline);
            let mut buf = bytes::BytesMut::new();
            if timeout_ms == 0 {
                // Admission happens before enqueue. The expired callback
                // must release its permit without publishing an SDK frame.
                assert_eq!(peer.slots.available(), MAX_CALLS - 2);
                tokio::time::timeout(Duration::from_secs(3), async {
                    while peer.slots.available() != MAX_CALLS - 1 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert!(peer.callbacks.is_empty());
                assert_eq!(reader.read(&mut buf, ring::CAPACITY).unwrap().0, 0);
                continue;
            }
            tokio::time::timeout(Duration::from_secs(3), async {
                while reader.read(&mut buf, ring::CAPACITY).unwrap().0 == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let (Control::Callback { token, by, .. }, _) =
                ruapc_wire::ipc::decode_frame(&mut buf).unwrap().unwrap()
            else {
                panic!("missing callback");
            };
            // The daemon's token governs nested RPCs. The SDK gets the
            // same absolute limit, including any time already spent in IPC.
            let actual = peer.callbacks.get(&token).unwrap().ctx.deadline().unwrap();
            assert!((earliest..=latest).contains(&actual));
            assert!(by.instant() <= actual);
        }
        state.waiter.cancel_managed(&peer, None);
        peer.stop.cancel();
        connection.shutdown().await;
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
                    waiter.post(id, Some(7), Message::default());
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
            ticket.commit(permit);
            waiter.cancel_managed(&other, Some(id));
            waiter.cancel_managed(&other, None);
            match n {
                0..=2 => {}
                3 => {
                    let (owner, _) = waiter.managed_route(id, 7).unwrap();
                    assert!(Arc::ptr_eq(&owner, &waiter.managed_route(id, 7).unwrap().0));
                    let meta = MsgMeta {
                        msgid: id,
                        ..Default::default()
                    };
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
            waiter.post(id, Some(7), Message::default());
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
    async fn ready_prefix_rolls_back_on_replay_and_stops_at_a_control() {
        let config = crate::rdma::test_utils::small_rdma_config();
        let server = crate::Server::create(crate::Router::default(), &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let base = Context::create(&config).unwrap();
        let endpoint = crate::Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        base.state
            .socket_pool
            .acquire(&endpoint, &base.state)
            .await
            .unwrap();
        let mut spec = Prepared::new(Template {
            endpoint,
            method: "RdmaService/discover".into(),
            timeout: Duration::from_secs(10),
            max_retries: 0,
            use_msgpack: true,
        });
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let start = base.state.waiter.reserve_ids().unwrap();
        let mut ids = crate::managed::ids::Issued::new(start);
        let frame = |n| {
            (
                Op(Descriptor::Submit {
                    template: 0,
                    request: Submission {
                        id: start + n,
                        shared: None,
                        memory: None,
                        connect_by: Deadline::new(Instant::now() + Duration::from_secs(10)).0,
                        parent_deadline: None,
                    },
                }),
                Bytes::from_static(&[0xc0]),
            )
        };
        let mut bad = vec![frame(0), frame(1), frame(0)];
        let error = spec
            .submit(&base, &peer, &mut ids, &mut bad.drain(..))
            .unwrap_err();
        assert!(error.msg.contains("replayed request ID"));
        for id in [start, start + 1] {
            assert!(!base.state.waiter.contains_message_id(id));
        }
        assert_eq!(peer.slots.available(), MAX_CALLS);

        let cancel = (Op(Descriptor::Cancel { id: start + 2 }), Bytes::new());
        let mut good = vec![frame(2), frame(3), cancel, frame(4)];
        let mut pending = good.drain(..);
        spec.submit(&base, &peer, &mut ids, &mut pending).unwrap();
        assert!(matches!(
            pending.next(),
            Some((Op(Descriptor::Cancel { .. }), _))
        ));
        assert_eq!(pending.len(), 1);
        ids.accept(start + 4).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while peer.slots.available() != MAX_CALLS {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        base.state.socket_pool.stop();
        server.stop();
        tokio::join!(base.state.socket_pool.join(), server.join());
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
                announced.send(ctx.msg_meta.msgid).unwrap();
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
                .commit(peer.slots.acquire(1).unwrap());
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
        for n in 0..10 {
            let peer = &peers[n % 2];
            // Identical SDK slot numbers in different leases.
            let id = waiter.reserve_ids().unwrap() + 7;
            let permit = peer.slots.acquire(1).unwrap();
            slots.prepare(id, 7, deadline, peer).unwrap().commit(permit);
            let response = Message::new(MsgMeta::default(), Bytes::from(vec![n as u8]).into());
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
                assert!(
                    matches!(control,Op(Descriptor::Reply{id,..}) if id == n as u64 * crate::managed::ID_COUNT + 7)
                );
                assert_eq!(body.as_ref(), [n as u8]);
            }
            assert!(buf.is_empty());
        }
    }

    #[test]
    fn only_absent_regions_skip_the_checked_layout() {
        let region = |len| Region {
            arena: 1,
            offset: 0,
            len,
            grant: 0,
        };
        assert!(layout(&[]).unwrap().is_none());
        assert_eq!(layout(&[region(0)]).unwrap().unwrap().total(), 0);
        assert_eq!(layout(&[region(2), region(3)]).unwrap().unwrap().total(), 5);
        for invalid in [
            vec![region(u64::MAX), region(1)],
            vec![region(0); crate::MAX_REGIONS + 1],
        ] {
            assert_eq!(layout(&invalid).unwrap_err().kind, ErrorKind::InvalidCopyOp);
        }
    }
}
