mod deadline;
mod reply;
mod request;
mod slots;
mod staging;
mod templates;

use staging::Staging;
#[cfg(test)]
pub(super) use tests::{callback_manager, callback_route};

use super::{
    Grant,
    admission::Admission,
    grant::Reclaimer,
    protocol::*,
    stream::{Credits, RingBody, Sender, Stream},
    watchdog::{Monitor, manager_lost},
};
use crate::{
    Buffer, BufferPool, Client, Context, ErrorKind, Message, MethodName, PayloadFormat,
    RemoteIoError, ReplyHeader, Result, SocketPoolConfig, State,
    client::ReadAttachment,
    core::ContextEndpoint,
    remote_memory::{ReadSource, WriteTarget, WriteTargetOwner, transfer::PreparedRead},
};
use ruapc_bufpool::managed::{ArenaOptions, WriteGrant, recv_stream, ring, rx, send_pidfd};
use rustix::{
    net::{self, AddressFamily, SocketAddrUnix, SocketFlags, SocketType},
    process::{PidfdFlags, getpid, pidfd_open},
};
use serde::Serialize;
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    pin::pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct Pending {
    source: Option<mpsc::Sender<Probe>>,
}

const PROBE_CAPACITY: usize = 32;

// The SDK only needs to confirm a borrow. The lane can route a probe but
// never answer positively. No source pointer crosses this mailbox.
struct Probe {
    token: u64,
    by: Instant,
    reply: Option<Sender>,
}

impl Probe {
    fn answer(&mut self, ok: bool) {
        if let Some(tx) = self.reply.take() {
            tx.notify(Op(Descriptor::Confirm {
                token: self.token,
                ok,
            }));
        }
    }

    fn confirm(mut self, _source: &ReadSource<'_>, end: Instant) {
        self.answer(Instant::now() < end.min(self.by));
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        // Includes a stale ID, a closed mailbox or a cancelled owner.
        self.answer(false);
    }
}

async fn drive_probes<T>(
    source: &ReadSource<'_>,
    end: Instant,
    mut probes: mpsc::Receiver<Probe>,
    response: impl Future<Output = T>,
) -> T {
    let mut response = pin!(response);
    loop {
        for _ in 0..PROBE_CAPACITY {
            tokio::select! {
                biased;
                result = &mut response => return result,
                probe = probes.recv() => match probe {
                    Some(probe) => probe.confirm(source, end),
                    None => return response.await,
                }
            }
        }
        tokio::task::yield_now().await;
    }
}

// Callback tokens belong to the lane that accepted the parent. All
// operations on a callback, including nested calls, return to that lane.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CallbackRoute {
    lane: usize,
    token: u64,
}

struct Link {
    lane: usize,
    templates: templates::Templates,
    rx: rx::Reader,
    staging: Arc<Staging>,
    reclaimer: Reclaimer,
    #[cfg(all(feature = "rdma", feature = "test-support"))]
    shared_replies: std::sync::atomic::AtomicU64,
    #[cfg(all(feature = "rdma", feature = "test-support"))]
    shared_callbacks: std::sync::atomic::AtomicU64,
    #[cfg(all(feature = "rdma", feature = "test-support"))]
    shared_submissions: std::sync::atomic::AtomicU64,
    tx: Sender,
    calls: slots::Calls,
    deadlines: deadline::Deadlines,
}

pub(crate) struct Manager {
    watchdog: Option<Monitor>,
    links: Box<[Arc<Link>]>,
    streams: Mutex<Vec<Stream>>,
    rotation: LaneRotation,
    slots: Admission,
    stop: CancellationToken,
    growth: UnixStream,
}

impl Drop for Manager {
    fn drop(&mut self) {
        self.stop.cancel();
        // An unresponsive manager can keep a blocking allocation inside recv.
        // Interrupt it independently of the pool mutex and the lane readers.
        let _ = self.growth.shutdown(std::net::Shutdown::Both);
    }
}

#[derive(Debug)]
pub(crate) struct RecoveryRoute {
    reclaimer: Reclaimer,
    sender: Option<Sender>,
    id: u64,
}

impl RecoveryRoute {
    pub(crate) fn track(&self, grant: WriteGrant) -> Grant {
        self.reclaimer.track(grant)
    }

    pub(crate) fn close_read(&self) {
        if let Some(tx) = &self.sender {
            tx.notify(Op(Descriptor::CloseRead { id: self.id }));
        }
    }
    #[cfg(test)]
    pub(crate) fn disconnected() -> Self {
        Self {
            sender: None,
            reclaimer: Reclaimer::new(),
            id: 0,
        }
    }
}

struct Cancel<'a> {
    link: Option<&'a Link>,
    id: u64,
    published: bool,
}
impl Drop for Cancel<'_> {
    fn drop(&mut self) {
        if let Some(link) = self.link
            && link.calls.cancel(self.id)
            && self.published
        {
            link.tx.notify(Op(Descriptor::Cancel { id: self.id }));
        }
    }
}

// Keep a lightly loaded client on a small number of warm lanes. Use the
// existing admission estimate, so a large transfer adds pressure just like
// multiple small RPCs. This hint never reserves work or pins a physical QP.
fn active_lanes(limit: usize, occupied: usize, read: bool) -> usize {
    // Even one SDK thread benefits from distributing concurrent calls
    // over multiple daemon workers.
    // Read sources also exchange a probe and confirmation on the same
    // lane after a READ. Spread that extra round trip over more workers.
    let per_lane = if read { 4 } else { 8 };
    (1 + occupied / per_lane).min(limit)
}

// A shared counter can skip lanes indefinitely when a repeating mix of
// reads and writes takes successive values modulo different lane counts.
struct LaneRotation {
    cursors: Box<[AtomicUsize]>,
}

impl LaneRotation {
    fn new(limit: usize) -> Self {
        Self {
            cursors: (0..limit).map(|_| AtomicUsize::new(0)).collect(),
        }
    }

    fn next(&self, occupied: usize, read: bool) -> usize {
        let count = active_lanes(self.cursors.len(), occupied, read);
        if count == 1 {
            return 0;
        }
        self.cursors[count - 1].fetch_add(1, Ordering::Relaxed) % count
    }
}

// A daemon in a sibling PID namespace may see PID 0 for unrelated clients.
// Share one opaque scheduling identity across States in this process. This
// is a fairness hint from a trusted SDK and grants no access to any arena.
fn process_nonce() -> std::io::Result<ProcessNonce> {
    use std::os::unix::fs::MetadataExt;

    static SEED: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
    let namespace = std::fs::metadata("/proc/self/ns/pid").map_or(0, |m| m.ino());
    nonce_for(&SEED, std::process::id(), namespace)
}

fn nonce_for(seed: &[AtomicU64; 4], pid: u32, namespace: u64) -> std::io::Result<ProcessNonce> {
    use rustix::rand::{GetRandomFlags, getrandom};

    // Publish each random word together with its owner. A forked child
    // refreshes inherited words without waiting on an inherited lock.
    let mut nonce = ProcessNonce::default();
    for (cell, dst) in seed.iter().zip(nonce.as_chunks_mut::<4>().0) {
        let mut word = cell.load(Ordering::Relaxed);
        while (word >> 32) as u32 != pid {
            let mut bytes = [0; 4];
            if getrandom(&mut bytes[..], GetRandomFlags::empty())? != bytes.len() {
                continue;
            }
            let new = (u64::from(pid) << 32) | u64::from(u32::from_ne_bytes(bytes));
            word = match cell.compare_exchange(word, new, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => new,
                Err(published) => published,
            };
        }
        *dst = (word as u32).to_le_bytes();
    }
    // A child in a new PID namespace can even have its parent's local PID.
    for (dst, salt) in nonce.iter_mut().zip(namespace.to_le_bytes()) {
        *dst ^= salt;
    }
    Ok(nonce)
}

// A full Unix listen queue can block connect before the handshake timer
// applies. Linux reports EAGAIN synchronously on a nonblocking local socket.
fn connect_control(address: &SocketAddrUnix) -> Result<UnixStream> {
    let socket = net::socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
        None,
    )
    .map_err(std::io::Error::from)?;
    match net::connect(&socket, address) {
        Ok(()) => Ok(socket.into()),
        Err(rustix::io::Errno::AGAIN) => Err(ErrorKind::Overloaded.into()),
        Err(error) => Err(std::io::Error::from(error).into()),
    }
}

fn open_growth(mut socket: &UnixStream) -> Result<UnixStream> {
    // A full daemon can send a refusal and close before we write HELLO.
    // Drain that queued reply even if the write raced the close.
    if let Err(error) = socket.write_all(HELLO)
        && !matches!(
            error.kind(),
            std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
        )
    {
        return Err(error.into());
    }
    recv_stream(socket).map_err(|error| {
        if error.kind() == std::io::ErrorKind::ResourceBusy {
            crate::Error::new(ErrorKind::Overloaded, "ruapcd refused SDK admission".into())
        } else if error.kind() == std::io::ErrorKind::UnexpectedEof {
            // A daemon rejecting HELLO closes before passing any descriptors.
            // Early shutdown looks the same, so include the expected version
            // without claiming that a mismatch was the only possible cause.
            crate::Error::new(ErrorKind::ConnectionClosed, format!(
                "ruapcd closed during handshake (SDK expects {}). Check the daemon log and upgrade the SDK and daemon together",
                String::from_utf8_lossy(HELLO)))
        } else {
            error.into()
        }
    })
}

// Bound each blocking exchange during setup. A large pool can take many
// exchanges, so a single handshake timeout for the whole pool is too short.
fn preallocate_pools(
    growth: UnixStream,
    max_memory: usize,
    staging: usize,
    options: ArenaOptions,
    timeout: Duration,
) -> Result<(Arc<BufferPool>, Arc<BufferPool>)> {
    use std::io::ErrorKind as IoErrorKind;

    configure(&growth, Some(timeout))?;
    let pools = BufferPool::managed_preallocated_with_options(
        growth.try_clone()?,
        max_memory,
        staging,
        options,
    )
    .map_err(|error| {
        let kind = match error.kind() {
            IoErrorKind::WouldBlock | IoErrorKind::TimedOut => ErrorKind::Timeout,
            IoErrorKind::BrokenPipe | IoErrorKind::ConnectionReset | IoErrorKind::UnexpectedEof => {
                ErrorKind::ConnectionClosed
            }
            kind => ErrorKind::Unknown(kind.to_string()),
        };
        crate::Error::new(
            kind,
            format!("failed to preallocate {max_memory} managed bytes: {error}"),
        )
    })?;
    // Socket options are shared with the pools' descriptor. Normal growth
    // and staging retirement run with the live State's watchdog instead.
    growth.set_read_timeout(None)?;
    growth.set_write_timeout(None)?;
    Ok(pools)
}

impl Manager {
    pub(crate) fn connect(
        path: &Path,
        config: &SocketPoolConfig,
    ) -> Result<(Self, Arc<BufferPool>)> {
        let max_memory = config.buffer_pool_memory;
        let options = ArenaOptions {
            transparent_huge_pages: config.buffer_pool_thp,
        };
        let address = SocketAddrUnix::new(path).map_err(std::io::Error::from)?;
        let mut socket = connect_control(&address)?;
        configure(&socket, Some(HANDSHAKE))?;
        let growth = open_growth(&socket)?;
        socket.write_all(&process_nonce()?)?;
        // Open in the SDK's PID namespace. On older or restricted kernels
        // the daemon can still detect disconnection through lane EOF.
        send_pidfd(&socket, pidfd_open(getpid(), PidfdFlags::empty()).ok())?;
        let watchdog = Monitor::accept(&socket)?;
        let limit = max_memory.min(MAX_STAGING);
        socket.write_all(&(limit as u64).to_le_bytes())?;
        let rx = rx::Reader::accept_with_limit(&socket, options, limit)?;
        let rings = ring::accept_lanes_with_options(&socket, options)?;
        let credits = Credits::default();
        let reclaimer = Reclaimer::new();
        let mut links = Vec::with_capacity(rings.len());
        let mut streams = Vec::with_capacity(rings.len());
        for (lane, pair) in rings.into_iter().enumerate() {
            let mut start = [0; 8];
            socket.read_exact(&mut start)?;
            let calls = slots::Calls::new(u64::from_le_bytes(start))?;
            let signal = if lane == 0 {
                socket.try_clone()?
            } else {
                recv_stream(&socket)?
            };
            // The original socket is still used by the blocking handshake.
            // Switch it to nonblocking only after all descriptors arrive.
            links.push((signal, pair, calls));
        }
        // The daemon starts serving growth after sending the last lane.
        // Complete preallocation before Manager::start arms the watchdog
        // and lane readers so any failure is a context creation error.
        let (application, staging) = if config.buffer_pool_preallocate {
            preallocate_pools(growth.try_clone()?, max_memory, limit, options, HANDSHAKE)?
        } else {
            BufferPool::managed_with_options(growth.try_clone()?, max_memory, limit, options)
        };
        let staging = Staging::new(staging);
        let links = links
            .into_iter()
            .enumerate()
            .map(|(lane, (signal, pair, calls))| {
                configure(&signal, None)?;
                let (tx, stream) = credits.open(tokio::net::UnixStream::from_std(signal)?, pair);
                streams.push(stream);
                Ok(Arc::new(Link {
                    lane,
                    templates: templates::Templates::default(),
                    rx: rx.clone(),
                    staging: staging.clone(),
                    reclaimer: reclaimer.clone(),
                    #[cfg(all(feature = "rdma", feature = "test-support"))]
                    shared_replies: Default::default(),
                    #[cfg(all(feature = "rdma", feature = "test-support"))]
                    shared_callbacks: Default::default(),
                    #[cfg(all(feature = "rdma", feature = "test-support"))]
                    shared_submissions: Default::default(),
                    tx,
                    calls,
                    deadlines: Default::default(),
                }))
            })
            .collect::<Result<Box<[_]>>>()?;
        Ok((
            Self {
                watchdog,
                rotation: LaneRotation::new(links.len()),
                links,
                streams: Mutex::new(streams),
                slots: Admission::default(),
                stop: CancellationToken::new(),
                growth,
            },
            application,
        ))
    }

    pub(crate) fn start(&self, state: Weak<State>) -> Result<()> {
        if let Some(watchdog) = &self.watchdog {
            watchdog.start(state.clone())?;
        }
        let streams = std::mem::take(&mut *self.streams.lock().unwrap());
        assert_eq!(streams.len(), self.links.len());
        // A reader wakes the RPCs that received replies in its batch. Let
        // Tokio schedule each lane independently so one hot reader cannot
        // serialize another lane's wakeups. MAX_LANES bounds the task count.
        for (link, stream) in self.links.iter().cloned().zip(streams) {
            let stop = self.stop.clone();
            let state = state.clone();
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {}
                    () = link.deadlines.sweep(&link.calls) => unreachable!(),
                    () = link.staging.reclaim_idle(), if link.lane == 0 => unreachable!(),
                    _ = stream.run(true, |control, data| link.receive(&state, control, data)) => {
                        // EOF cannot establish DMA completion. Losing even
                        // one lane invalidates the entire shared arena set.
                        if state.upgrade().is_some() && !stop.is_cancelled() {
                            manager_lost();
                        }
                    }
                }
            });
        }
        Ok(())
    }

    fn choose(&self, endpoint: &ContextEndpoint, read: bool) -> &Link {
        if let ContextEndpoint::ManagedCallback(route) = endpoint {
            return &self.links[route.lane];
        }
        if self.links.len() == 1 {
            return &self.links[0];
        }
        let occupied = MAX_CALLS - self.slots.available();
        &self.links[self.rotation.next(occupied, read)]
    }

    pub(crate) async fn call(
        &self,
        client: &Client,
        ctx: &Context,
        req: &impl Serialize,
        attachment: ReadAttachment<'_>,
        write_target: Option<&Arc<WriteTarget>>,
        (method, metadata): (&MethodName, crate::Metadata),
    ) -> Result<Message> {
        let start = ClockSample::now();
        let connect = start.instant + client.connect_timeout;
        let end = connect + client.timeout;
        let end = ctx.deadline.map_or(end, |d| d.min(end));
        let link = self.choose(&ctx.endpoint, !attachment.buffers().is_empty());
        let pool = &ctx.state.buffer_pool;
        let buffers = attachment.buffers();
        let mut read = Vec::with_capacity(buffers.len());
        for buffer in buffers {
            if !buffer.belongs_to(pool) {
                return Err(invalid(
                    "managed sources must come from this context's buffer pool",
                ));
            }
            read.push(buffer.managed_region().map_err(invalid)?);
        }
        let ticket = link.reserve()?;
        let id = ticket.id();
        let write = if let Some(target) = write_target {
            target.grant(
                pool,
                RecoveryRoute {
                    id,
                    sender: Some(link.tx.clone()),
                    reclaimer: link.reclaimer.clone(),
                },
            )?
        } else {
            Vec::new()
        };
        let format = PayloadFormat::from_use_msgpack(client.use_msgpack);
        let (len, body) = request::encode(
            req,
            format,
            &metadata,
            &link.staging,
            &link.reclaimer,
            link.tx.body_budget(),
            end,
        )?;
        let _slot = self.slots.acquire_borrowed(request_slots(len))?;
        if read.len() > crate::MAX_REGIONS || write.len() > crate::MAX_REGIONS {
            return Err(ErrorKind::InvalidCopyOp.into());
        }
        let charge = attachment.charge_bytes;
        let memory = (!read.is_empty() || !write.is_empty() || charge != 0).then(|| {
            Box::new(ruapc_wire::ipc::Memory {
                body: Vec::new(),
                read,
                write,
                charge,
            })
        });
        // New peer calls carry the SDK's resolved pair. Callbacks already
        // have a session and send neither field in the named control.
        let qos = client.rdma_qos.unwrap_or_default();
        let mut request = Submission {
            metadata,
            id,
            service_level: qos.service_level,
            traffic_class: qos.traffic_class,
            shared: None,
            memory,
            connect_by: start.deadline(connect).0,
            parent_deadline: ctx.deadline.map(|by| start.deadline(by).0),
        };
        let (data, grant) = body.attach(&mut request);
        #[cfg(all(feature = "rdma", feature = "test-support"))]
        let shared_vector = request
            .memory
            .as_ref()
            .is_some_and(|memory| !memory.body.is_empty());
        let control = if let ContextEndpoint::Endpoint(peer) = &ctx.endpoint
            && let Some(template) = link
                .templates
                .get(&link.tx, peer, method, client, end)
                .await?
        {
            Op(Descriptor::Submit { template, request })
        } else {
            let route = match &ctx.endpoint {
                ContextEndpoint::Endpoint(peer) => Route::Peer(peer.clone()),
                ContextEndpoint::ManagedCallback(route) => Route::Callback(route.token),
                _ => return Err(ErrorKind::NotConnected.into()),
            };
            Control::Call(Call {
                request,
                route,
                timeout: client.timeout,
                max_retries: client.max_retries,
                use_msgpack: client.use_msgpack,
                method: method.clone(),
            })
        };
        // The grant remains live across connection setup and any safe retry.
        // Dropping this future seals it even if Cancel is delayed in the ring.
        let response = link
            .exchange(&ticket, attachment.source, control, data, end)
            .await?;
        #[cfg(all(feature = "rdma", feature = "test-support"))]
        let from_shared = !matches!(response, reply::Response::Inline(..));
        let (header, body) = match response {
            reply::Response::Inline(header, body) => (header, body),
            reply::Response::Rx(header, data) => (header, data),
            reply::Response::Reused {
                header,
                generation,
                len,
            } => (header, reply::recover(grant, generation, len)?.into()),
        };
        #[cfg(all(feature = "rdma", feature = "test-support"))]
        if from_shared {
            link.shared_replies.fetch_add(1, Ordering::Relaxed);
        }
        #[cfg(all(feature = "rdma", feature = "test-support"))]
        if shared_vector {
            link.shared_submissions.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Message::new(header.into_meta(0), body))
    }

    #[cfg(all(feature = "rdma", feature = "test-support"))]
    pub(super) fn shared_callbacks(&self) -> u64 {
        self.links
            .iter()
            .map(|link| link.shared_callbacks.load(Ordering::Relaxed))
            .sum()
    }

    #[cfg(all(feature = "rdma", feature = "test-support"))]
    pub(super) fn shared_replies(&self) -> u64 {
        self.links
            .iter()
            .map(|link| link.shared_replies.load(Ordering::Relaxed))
            .sum()
    }

    #[cfg(all(feature = "rdma", feature = "test-support"))]
    pub(super) async fn wait_for_staging(&self) {
        self.links[0].staging.wait_for_maintenance().await;
    }

    #[cfg(all(feature = "rdma", feature = "test-support"))]
    pub(super) fn shared_submissions(&self) -> u64 {
        self.links
            .iter()
            .map(|link| link.shared_submissions.load(Ordering::Relaxed))
            .sum()
    }

    /// Grant the daemon exclusive access to a callback's READ destinations.
    /// Callback writes borrow sources through the ordinary nested call path.
    pub(crate) async fn transfer(
        &self,
        callback: CallbackRoute,
        work: PreparedRead<'_, '_>,
    ) -> std::result::Result<Vec<Buffer>, RemoteIoError> {
        let target = WriteTargetOwner::new(WriteTarget::new(work.local));
        let transfer = async {
            let link = &self.links[callback.lane];
            let _slot = self.slots.acquire_borrowed(1)?;
            let ticket = link.reserve()?;
            let id = ticket.id();
            let route = RecoveryRoute {
                id,
                sender: Some(link.tx.clone()),
                reclaimer: link.reclaimer.clone(),
            };
            let regions = target.grant(&work.ctx.state.buffer_pool, route)?;
            let deadline = work.ctx.deadline.ok_or(ErrorKind::Timeout)?;
            let request = Control::Read {
                id,
                token: callback.token,
                regions,
                ops: work.ops.ops().to_vec(),
            };
            let response = tokio::time::timeout_at(
                deadline.into(),
                link.exchange(
                    &ticket,
                    None,
                    request,
                    RingBody::Inline(Vec::new()),
                    deadline,
                ),
            )
            .await
            .map_err(|_| ErrorKind::Timeout)??;
            response.check_read_ack()
        }
        .await;
        match (transfer, target.seal_now()) {
            (Ok(()), Some(buffers)) => Ok(buffers),
            (Ok(()), None) => Err(RemoteIoError::new(ErrorKind::BuffersInUse.into(), None)),
            (Err(e), buffers) => Err(RemoteIoError::new(e, buffers)),
        }
    }

    pub(crate) async fn respond(
        &self,
        callback: CallbackRoute,
        header: ReplyHeader,
        response: &impl Serialize,
        deadline: Instant,
    ) -> Result<()> {
        let link = &self.links[callback.lane];
        if Instant::now() >= deadline {
            return Err(ErrorKind::Timeout.into());
        }
        let notify_overload = |error: &crate::Error| {
            if error.kind == ErrorKind::Overloaded && Instant::now() < deadline {
                link.tx.notify(Control::CallbackOverloaded {
                    token: callback.token,
                });
            }
        };
        let grant = match request::encode_callback(
            response,
            header.payload_format(),
            &link.staging,
            &link.reclaimer,
            link.tx.body_budget(),
            deadline,
        ) {
            Ok(request::WholeBody::Ring(data)) => {
                let control = Control::Respond {
                    token: callback.token,
                    header,
                };
                return link.tx.send_encoded(control, data, deadline).await;
            }
            Ok(request::WholeBody::SharedBlocks(grant)) => grant,
            Err(error) => {
                if error.kind == ErrorKind::Overloaded {
                    notify_overload(&error);
                } else if header.kind() == crate::ReplyKind::Application
                    && Instant::now() < deadline
                {
                    // Encoding stopped before publication. Later errors from the
                    // daemon's acknowledgement must never trigger a second reply.
                    let header =
                        ReplyHeader::new(header.payload_format(), crate::ReplyKind::FrameworkError);
                    let bytes = payload(
                        &Err::<(), _>(error.for_failed_reply()),
                        header.payload_format(),
                    )?;
                    Box::pin(link.tx.send(
                        Control::Respond {
                            token: callback.token,
                            header,
                        },
                        bytes,
                        deadline,
                    ))
                    .await?;
                }
                return Err(error);
            }
        };
        let start = Instant::now();
        if start >= deadline {
            return Err(ErrorKind::Timeout.into());
        }
        let ticket = link.reserve().inspect_err(notify_overload)?;
        let control = Control::RespondBlocks {
            token: callback.token,
            id: ticket.id(),
            header,
            blocks: grant.regions().to_vec(),
        };
        // Acceptance ends further path retries. An accepted network source still
        // owns its claim when this function seals and releases its local grant.
        // Only a multi-block callback needs the exchange future. Keeping it
        // off the ordinary reply future also keeps each TCP handler task small.
        let response = Box::pin(link.exchange(
            &ticket,
            None,
            control,
            RingBody::Inline(Vec::new()),
            deadline,
        ))
        .await?;
        response.check_read_ack()?;
        #[cfg(all(feature = "rdma", feature = "test-support"))]
        link.shared_submissions.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

impl Link {
    fn reserve(&self) -> Result<slots::Ticket<'_>> {
        self.calls
            .reserve(|start| self.tx.notify(Control::RenewIds { start }))
    }

    async fn exchange(
        &self,
        ticket: &slots::Ticket<'_>,
        borrow: Option<&ReadSource<'_>>,
        control: Control,
        data: RingBody,
        deadline: Instant,
    ) -> Result<reply::Response> {
        let id = ticket.id();
        let (source, driver) = borrow
            .map(|source| {
                let (tx, rx) = mpsc::channel(PROBE_CAPACITY);
                (tx, (source, rx))
            })
            .unzip();
        ticket.insert(Pending { source });
        let mut cancel = Cancel {
            link: Some(self),
            id,
            published: false,
        };
        if let Some(frame) = self.tx.try_encoded(control, data, deadline)? {
            Box::pin(self.tx.finish_queued(frame, deadline)).await?;
        }
        cancel.published = true;
        let response = self.deadlines.response(ticket, deadline.into());
        let result = match driver {
            Some((source, rx)) => drive_probes(source, deadline, rx, response).await,
            None => response.await,
        };
        // A local timer can end the wait while the published ID is still live.
        // Collecting any matched reply (including an RPC error) retires it.
        if ticket.is_retired() {
            cancel.link = None;
        }
        result
    }

    fn receive(
        self: &Arc<Self>,
        state: &Weak<State>,
        control: Control,
        data: impl Into<crate::Payload>,
    ) -> Result<()> {
        let data = data.into();
        match control {
            Control::Ids { start } if data.is_empty() => self.calls.install(start)?,
            Op(Descriptor::Reply { id, header }) => {
                self.calls
                    .complete(id, Ok(reply::Response::Inline(header, data)));
            }
            Control::Failed { id, error } => {
                self.calls.complete(id, Err(error));
            }
            Op(Descriptor::SharedReply {
                id,
                header,
                grant,
                len,
            }) => {
                self.calls.complete(
                    id,
                    Ok(reply::Response::Reused {
                        header,
                        generation: grant,
                        len: len as usize,
                    }),
                );
            }
            Op(Descriptor::RxGroup {
                id,
                header,
                generation,
                parts,
            }) => {
                let views = self.rx.take_group(generation, &parts).map_err(invalid)?;
                self.calls.complete(
                    id,
                    Ok(reply::Response::Rx(
                        header,
                        crate::Payload::from_segments(views),
                    )),
                );
            }
            Op(Descriptor::RxReply {
                id,
                header,
                generation,
                slot,
                len,
            }) => {
                // Take even a late reply. The last Bytes owner returns its
                // slot, including when cancellation has withdrawn the ticket.
                let body = self.rx.take(generation, slot, len).map_err(invalid)?;
                self.calls
                    .complete(id, Ok(reply::Response::Rx(header, body.into())));
            }
            Op(Descriptor::Probe { id, token, by }) => {
                let source = self
                    .calls
                    .with_mut(id, |call| call.source.clone())
                    .flatten();
                let probe = Probe {
                    token,
                    by: Deadline(by).instant(),
                    reply: Some(self.tx.clone()),
                };
                if let Some(mailbox) = source
                    && let Err(mpsc::error::TrySendError::Full(probe)) = mailbox.try_send(probe)
                {
                    // A burst of concurrent READs must not block the lane.
                    tokio::spawn(async move {
                        let _ = tokio::time::timeout_at(probe.by.into(), mailbox.send(probe)).await;
                    });
                }
            }
            Control::CallbackOverloaded { token } => {
                self.tx.notify(Control::CallbackOverloaded { token })
            }
            Control::Callback {
                id,
                token,
                meta,
                by,
                shared,
            } => {
                let data = if let Some(rx) = shared {
                    if !data.is_empty() {
                        return Err(invalid("shared callback contains inline bytes"));
                    }
                    let parts = self
                        .rx
                        .take_group(rx.generation, &rx.parts)
                        .map_err(invalid)?;
                    #[cfg(all(feature = "rdma", feature = "test-support"))]
                    self.shared_callbacks.fetch_add(1, Ordering::Relaxed);
                    crate::Payload::from_segments(parts)
                } else {
                    data
                };
                if let Some(state) = state.upgrade() {
                    let mut ctx = Context::on_connection(
                        state.clone(),
                        ContextEndpoint::ManagedCallback(CallbackRoute {
                            lane: self.lane,
                            token,
                        }),
                        meta,
                        Some(by.instant()),
                    );
                    if self.calls.contains_key(&id) {
                        state.router.dispatch(ctx, data);
                    } else {
                        tokio::spawn(async move {
                            ctx.send_err_rsp(ErrorKind::Timeout.into()).await;
                        });
                    }
                }
            }
            _ => return Err(invalid("unexpected manager control")),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReplyKind;
    use bytes::Bytes;

    #[tokio::test]
    async fn only_the_borrower_confirms_live_probes_and_drop_refuses_the_rest() {
        use crate::managed::stream::test_sender;
        use std::{future::pending, time::Duration};

        let (tx, _stream, _socket, mut reader) = test_sender();
        let mut buf = bytes::BytesMut::new();
        let mut replies = || {
            reader.read(&mut buf, ring::CAPACITY).unwrap();
            let mut results = Vec::new();
            while let Some((control, _)) = ruapc_wire::ipc::decode_frame(&mut buf).unwrap() {
                let Op(Descriptor::Confirm { token, ok }) = control else {
                    panic!("unexpected response");
                };
                results.push((token, ok));
            }
            results
        };
        let probe = |token, by| Probe {
            token,
            by,
            reply: Some(tx.clone()),
        };
        let source = ReadSource::new(&[]);
        let by = Instant::now() + Duration::from_secs(5);
        let (sender, rx) = mpsc::channel(PROBE_CAPACITY);
        let mut owner = Box::pin(drive_probes(&source, by, rx, pending::<()>()));
        sender.try_send(probe(1, by)).unwrap();
        sender.try_send(probe(2, Instant::now())).unwrap();
        assert!(replies().is_empty());
        assert!(futures_util::poll!(&mut owner).is_pending());
        assert_eq!(replies(), [(1, true), (2, false)]);
        sender.try_send(probe(3, by)).unwrap();
        assert!(replies().is_empty());
        drop(owner);
        assert_eq!(replies(), [(3, false)]);

        let (sender, rx) = mpsc::channel(PROBE_CAPACITY);
        sender.try_send(probe(4, by)).unwrap();
        drop(sender);
        let mut expired = Box::pin(drive_probes(&source, Instant::now(), rx, pending::<()>()));
        assert!(futures_util::poll!(&mut expired).is_pending());
        assert_eq!(replies(), [(4, false)]);
    }

    fn test_link(tx: Sender) -> (Arc<Link>, Arc<rx::Pool>) {
        test_link_at(0, tx)
    }

    fn test_link_at(lane: usize, tx: Sender) -> (Arc<Link>, Arc<rx::Pool>) {
        use crate::managed::ids::ID_ALIGN;
        use ruapc_bufpool::managed::ArenaBudget;
        let (a, b) = UnixStream::pair().unwrap();
        let reader = std::thread::spawn(move || rx::Reader::accept(&b).unwrap());
        let pool = rx::Pool::offer(&a, vec![], 1 << 20, ArenaBudget::new(1 << 20)).unwrap();
        let link = Arc::new(Link {
            lane,
            templates: Default::default(),
            rx: reader.join().unwrap(),
            staging: Staging::new(
                ruapc_bufpool::BufferPoolBuilder::new(vec![])
                    .max_memory(0)
                    .build(),
            ),
            reclaimer: Reclaimer::new(),
            #[cfg(all(feature = "rdma", feature = "test-support"))]
            shared_replies: Default::default(),
            #[cfg(all(feature = "rdma", feature = "test-support"))]
            shared_callbacks: Default::default(),
            #[cfg(all(feature = "rdma", feature = "test-support"))]
            shared_submissions: Default::default(),
            tx,
            calls: slots::Calls::new(ID_ALIGN).unwrap(),
            deadlines: Default::default(),
        });
        (link, pool)
    }

    #[tokio::test]
    async fn only_an_outstanding_published_call_sends_cancel_on_timeout() {
        let (tx, _stream, _socket, mut reader) = crate::managed::stream::test_sender();
        let (link, _pool) = test_link(tx);
        for deliver in [false, true] {
            let ticket = link.reserve().unwrap();
            let id = ticket.id();
            let deadline = Instant::now() + Duration::from_millis(50);
            let mut exchange = pin!(link.exchange(
                &ticket,
                None,
                Op(Descriptor::Submit {
                    template: 0,
                    request: Submission {
                        service_level: 0,
                        traffic_class: 0,
                        metadata: Default::default(),
                        id,
                        shared: None,
                        memory: None,
                        connect_by: Deadline::new(deadline).0,
                        parent_deadline: None
                    }
                }),
                RingBody::Inline(Vec::new()),
                deadline
            ));
            assert!(futures_util::poll!(exchange.as_mut()).is_pending());
            let mut input = bytes::BytesMut::new();
            reader.read(&mut input, ring::CAPACITY).unwrap();
            let (control, _) = ruapc_wire::ipc::decode_frame::<Control>(&mut input)
                .unwrap()
                .unwrap();
            assert!(matches!(control, Op(Descriptor::Submit { request, .. }) if request.id == id));
            if deliver {
                link.calls.complete(
                    id,
                    Ok(reply::Response::Inline(READ_ACK, crate::Payload::empty())),
                );
            }
            tokio::time::sleep_until(deadline.into()).await;
            assert_eq!(exchange.await.err().unwrap().kind, ErrorKind::Timeout);
            assert!(!link.calls.contains_key(&id));
            reader.read(&mut input, ring::CAPACITY).unwrap();
            if !deliver {
                let (control, _) = ruapc_wire::ipc::decode_frame::<Control>(&mut input)
                    .unwrap()
                    .unwrap();
                assert!(
                    matches!(control, Op(Descriptor::Cancel { id: cancelled }) if cancelled == id)
                );
            }
            assert!(input.is_empty());
        }
    }

    fn test_manager(link: Arc<Link>) -> Manager {
        test_manager_with_lanes(Box::new([link]), Vec::new())
    }

    fn test_manager_with_lanes(links: Box<[Arc<Link>]>, streams: Vec<Stream>) -> Manager {
        Manager {
            watchdog: None,
            rotation: LaneRotation::new(links.len()),
            links,
            streams: Mutex::new(streams),
            slots: Admission::default(),
            stop: CancellationToken::new(),
            growth: UnixStream::pair().unwrap().0,
        }
    }

    pub(in crate::managed) fn callback_manager(tx: Sender) -> Manager {
        test_manager(test_link(tx).0)
    }

    pub(in crate::managed) fn callback_route(token: u64) -> CallbackRoute {
        CallbackRoute { lane: 0, token }
    }

    #[tokio::test]
    async fn callback_encoding_failure_returns_one_bounded_framework_error() {
        struct Unencodable;
        impl Serialize for Unencodable {
            fn serialize<S: serde::Serializer>(
                &self,
                _: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("界".repeat(512)))
            }
        }
        let (tx, _stream, _socket, mut reader) = crate::managed::stream::test_sender();
        let (link, _pool) = test_link(tx);
        let mgr = test_manager(link);
        for format in [PayloadFormat::MessagePack, PayloadFormat::Json] {
            let header = ReplyHeader::new(format, ReplyKind::Application);
            let by = Instant::now() + Duration::from_secs(5);
            let error = mgr
                .respond(
                    CallbackRoute { lane: 0, token: 79 },
                    header,
                    &Unencodable,
                    by,
                )
                .await
                .unwrap_err();
            let mut input = bytes::BytesMut::new();
            reader.read(&mut input, ring::CAPACITY).unwrap();
            let (control, data) = ruapc_wire::ipc::decode_frame::<Control>(&mut input)
                .unwrap()
                .unwrap();
            assert!(
                matches!(control, Control::Respond { token: 79, header } if header == ReplyHeader::new(format, ReplyKind::FrameworkError))
            );
            let sent = ruapc_wire::deserialize_payload::<Result<()>>(&data, format)
                .unwrap()
                .unwrap_err();
            assert_eq!(sent.kind, error.kind);
            assert!(!sent.msg.is_empty() && sent.msg.len() <= 256);
            assert!(error.msg.starts_with(&sent.msg));
            assert!(input.is_empty());
        }
    }

    #[tokio::test]
    async fn dropping_the_manager_interrupts_a_stalled_staging_exchange() {
        use rustix::net::{RecvFlags, recv};
        let (tx, _stream, _socket, _reader) = crate::managed::stream::test_sender();
        let (mut link, _pool) = test_link(tx);
        let (growth, peer) = UnixStream::pair().unwrap();
        let (_app, pool) =
            BufferPool::managed_with_staging(growth.try_clone().unwrap(), 0, 4 << 20);
        let staging = Staging::new(pool);
        Arc::get_mut(&mut link).unwrap().staging = staging.clone();
        let mut mgr = test_manager(link);
        mgr.growth = growth;
        staging.warm(4 << 20, 1);
        // Keep the peer connected without sending a registration response.
        let peer = tokio::task::spawn_blocking(move || {
            peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            assert_eq!(recv(&peer, &mut [0_u8; 1], RecvFlags::PEEK).unwrap().1, 1);
            peer
        })
        .await
        .unwrap();
        drop(mgr);
        tokio::time::timeout(Duration::from_secs(5), staging.wait_for_maintenance())
            .await
            .unwrap();
        drop(peer);
    }

    #[tokio::test]
    async fn full_ticket_table_rejects_a_shared_callback_reply_without_waiting() {
        use ruapc_bufpool::managed::ArenaServer;
        let (tx, _stream, _socket, mut reader) = crate::managed::stream::test_sender();
        let (mut link, _pool) = test_link(tx);
        let (grow, peer) = UnixStream::pair().unwrap();
        let arenas = ArenaServer::new(Vec::new());
        let growth = std::thread::spawn(move || arenas.serve(peer));
        let staging = BufferPool::managed(grow, 16 << 20);
        drop(staging.allocate(16 << 20).unwrap());
        Arc::get_mut(&mut link).unwrap().staging = Staging::new(staging);
        let mgr = test_manager(link);
        let tickets: Vec<_> = (0..MAX_CALLS)
            .map(|_| mgr.links[0].reserve().unwrap())
            .collect();
        let route = CallbackRoute { lane: 0, token: 12 };
        let by = Instant::now() + Duration::from_secs(5);
        let error = mgr
            .respond(route, READ_ACK, &"a".repeat(5 << 20), by)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Overloaded);
        let mut data = bytes::BytesMut::new();
        reader.read(&mut data, ring::CAPACITY).unwrap();
        let (control, _) = ruapc_wire::ipc::decode_frame::<Control>(&mut data)
            .unwrap()
            .unwrap();
        assert!(matches!(control, Control::CallbackOverloaded { token: 12 }));
        drop(tickets);
        drop(mgr);
        growth.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_full_probe_queue_never_confirms_on_timeout_or_cancellation() {
        use std::time::Duration;
        let (tx, _stream, _socket, mut reader) = crate::managed::stream::test_sender();
        let (link, _pool) = test_link(tx);
        let ticket = link.reserve().unwrap();
        let id = ticket.id();
        let (sender, rx) = mpsc::channel(1);
        ticket.insert(Pending {
            source: Some(sender),
        });
        let route = |token, end| {
            let probe = Descriptor::Probe {
                id,
                token,
                by: Deadline::new(end).0,
            };
            link.receive(&Weak::new(), Op(probe), Bytes::new()).unwrap();
        };
        let by = Instant::now() + Duration::from_secs(5);
        route(1, by);
        route(2, Instant::now());
        route(3, by);
        let mut buf = bytes::BytesMut::new();
        let mut refused = Vec::new();
        let mut collect = || {
            reader.read(&mut buf, ring::CAPACITY).unwrap();
            while let Some((control, _)) = ruapc_wire::ipc::decode_frame(&mut buf).unwrap() {
                let Op(Descriptor::Confirm { token, ok: false }) = control else {
                    panic!("no borrower polled");
                };
                refused.push(token);
            }
            refused.len()
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while collect() == 0 {
                tokio::task::yield_now().await;
            }
            assert_eq!(rx.len(), 1);
            drop(rx);
            while collect() < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(refused[0], 2);
        refused.sort_unstable();
        assert_eq!(refused, [1, 2, 3]);
    }

    #[tokio::test]
    async fn late_and_unread_rx_replies_both_return_their_storage() {
        let (tx, _stream, _socket, _reader) = crate::managed::stream::test_sender();
        let (link, pool) = test_link(tx);
        for cancel_first in [true, false] {
            let ticket = link.reserve().unwrap();
            let id = ticket.id();
            ticket.insert(Pending { source: None });
            let reply = pool.publish(pool.allocate(8192).unwrap()).unwrap();
            let (generation, slot, len) = reply.descriptor();
            reply.commit();
            if cancel_first {
                assert!(link.calls.cancel(id));
            }
            link.receive(
                &Weak::new(),
                Op(Descriptor::RxReply {
                    id,
                    header: ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                    generation,
                    slot,
                    len,
                }),
                Bytes::new(),
            )
            .unwrap();
            assert_eq!(pool.release_idle(), cancel_first);
            drop(ticket);
            if !cancel_first {
                assert!(pool.release_idle());
            }
            assert_eq!(pool.allocated_memory(), 0);
        }
    }

    #[test]
    fn concurrent_handshakes_share_one_nonce_and_child_refreshes_it() {
        let seed = [const { AtomicU64::new(0) }; 4];
        let original = std::thread::scope(|s| {
            let joins: Vec<_> = (0..8)
                .map(|_| s.spawn(|| nonce_for(&seed, 21, 7).unwrap()))
                .collect();
            let current = nonce_for(&seed, 21, 7).unwrap();
            for join in joins {
                assert_eq!(join.join().unwrap(), current);
            }
            current
        });
        assert_ne!(nonce_for(&seed, 21, 8).unwrap(), original);
        assert_ne!(nonce_for(&seed, 22, 7).unwrap(), original);
        assert_ne!(nonce_for(&seed, 21, 7).unwrap(), original);
    }

    #[test]
    fn full_listen_queue_refuses_another_sdk_before_handshake() {
        let listener = net::socket(AddressFamily::UNIX, SocketType::STREAM, None).unwrap();
        net::bind(&listener, &SocketAddrUnix::new_unnamed()).unwrap();
        net::listen(&listener, 0).unwrap();
        let addr = net::getsockname(&listener).unwrap().try_into().unwrap();
        let _pending = connect_control(&addr).unwrap();
        assert_eq!(
            connect_control(&addr).unwrap_err().kind,
            ErrorKind::Overloaded
        );
    }

    #[test]
    fn refusal_before_hello_survives_the_daemon_closing_first() {
        let (client, daemon) = UnixStream::pair().unwrap();
        ruapc_bufpool::managed::refuse_stream(&daemon).unwrap();
        drop(daemon);
        assert_eq!(
            open_growth(&client).unwrap_err().kind,
            ErrorKind::Overloaded
        );
    }

    #[test]
    fn stalled_preallocation_reports_a_creation_timeout() {
        let (client, _daemon) = UnixStream::pair().unwrap();
        let result = preallocate_pools(
            client,
            1 << 20,
            0,
            ArenaOptions::default(),
            Duration::from_millis(20),
        );
        assert!(matches!(result, Err(error) if error.kind == ErrorKind::Timeout));
    }

    #[test]
    fn preallocation_restores_blocking_growth_for_live_pools() {
        use ruapc_bufpool::managed::ArenaServer;
        let (client, daemon) = UnixStream::pair().unwrap();
        let observer = client.try_clone().unwrap();
        let worker = std::thread::spawn(move || ArenaServer::new(vec![]).serve(daemon));
        let pools =
            preallocate_pools(client, 1 << 20, 0, ArenaOptions::default(), HANDSHAKE).unwrap();
        assert_eq!(observer.read_timeout().unwrap(), None);
        assert_eq!(observer.write_timeout().unwrap(), None);
        drop((pools, observer));
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn early_handshake_eof_identifies_the_expected_protocol() {
        let (client, mut daemon) = UnixStream::pair().unwrap();
        let reject = std::thread::spawn(move || {
            let mut hello = [0; HELLO.len()];
            daemon.read_exact(&mut hello).unwrap();
            assert_eq!(&hello, HELLO);
        });
        let err = open_growth(&client).unwrap_err();
        reject.join().unwrap();
        assert_eq!(err.kind, ErrorKind::ConnectionClosed);
        assert!(err.msg.contains(std::str::from_utf8(HELLO).unwrap()));
    }

    #[tokio::test]
    async fn dormant_lane_readers_exit_on_eof_or_manager_drop() {
        use crate::managed::stream::test_sender;

        let metrics = tokio::runtime::Handle::current().metrics();
        let baseline = metrics.num_alive_tasks();
        let mut peers = Vec::new();
        let mut streams = Vec::new();
        let links = (0..ring::MAX_LANES)
            .map(|lane| {
                let (tx, stream, peer, _) = test_sender();
                streams.push(stream);
                peers.push(peer);
                test_link_at(lane, tx).0
            })
            .collect();
        let manager = test_manager_with_lanes(links, streams);
        // The test links already own grant reclamation tasks.
        let before_readers = metrics.num_alive_tasks();
        // No live State, so EOF ends only the affected reader in this test.
        manager.start(Weak::new()).unwrap();
        assert_eq!(metrics.num_alive_tasks(), before_readers + peers.len());
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::task::yield_now().await;
            while peers.len() > ring::MAX_LANES / 2 {
                drop(peers.pop().unwrap());
                let link = &manager.links[peers.len()];
                while Arc::strong_count(link) != 1 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(metrics.num_alive_tasks(), before_readers + peers.len());
            }
            // The remaining peers stay connected throughout shutdown.
            drop(manager);
            while metrics.num_alive_tasks() != baseline {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn mixed_submissions_rotate_once_per_active_lane_count() {
        let lanes = |limit, occupied, pattern: &[u8]| {
            let rotation = LaneRotation::new(limit);
            pattern
                .iter()
                .map(|&op| rotation.next(occupied, op == b'R'))
                .collect::<Vec<_>>()
        };

        // Reads cycle over three or four lanes while writes cycle over two.
        assert_eq!(lanes(4, 8, b"RWWRWWRWW"), [0, 0, 1, 1, 0, 1, 2, 0, 1]);
        assert_eq!(lanes(4, 15, b"RRWWRRWW"), [0, 1, 0, 1, 2, 3, 0, 1]);
        assert_eq!(lanes(4, 15, b"RWRWRWRW"), [0, 0, 1, 1, 2, 0, 3, 1]);
        // When both hit the same cap they share a single rotation.
        assert_eq!(lanes(2, 15, b"RWRW"), [0, 1, 0, 1]);
        assert_eq!(lanes(1, 15, b"RWRW"), [0, 0, 0, 0]);
    }

    #[test]
    fn submission_width_follows_current_admission_pressure() {
        for limit in 1..=ring::MAX_LANES {
            assert_eq!(active_lanes(limit, 3, true), 1);
            assert_eq!(active_lanes(limit, 4, true), limit.min(2));
            assert_eq!(active_lanes(limit, 15, true), limit.min(4));
            assert_eq!(active_lanes(limit, MAX_CALLS, true), limit);
            assert_eq!(active_lanes(limit, 0, false), 1);
            assert_eq!(active_lanes(limit, 7, false), 1);
            assert_eq!(active_lanes(limit, 8, false), limit.min(2));
            assert_eq!(active_lanes(limit, 63, false), limit.min(8));
            assert_eq!(active_lanes(limit, MAX_CALLS, false), limit);
            assert_eq!(active_lanes(limit, 1, false), 1);
        }
    }
}
