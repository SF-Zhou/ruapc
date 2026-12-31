//! Execute an SDK operation through the RPC client. The attachment route
//! stays bound to the original SDK request across network attempts.

use std::{
    fmt,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

#[cfg(test)]
use bytes::Bytes;
use dashmap::DashMap;
use ruapc_bufpool::{RemoteBufferInfo, managed::Region};
use ruapc_memory::SpaceLayout;
use ruapc_rdma::ReadHandle;
use ruapc_wire::{RdmaBinding, ipc::Memory};
use thin_vec::ThinVec;
use tokio::sync::oneshot;

use super::{
    Callback, CallbackReply, Completion, Peer,
    reply::CallbackBody,
    submit::{Operation, PendingRequest, Resume},
};
use crate::{
    Buffer, Client, Context, CopyOp, Error, ErrorKind, MsgMeta, Payload, ReplyHeader, Result,
    Transport,
    client::AttemptFailure,
    core::ContextEndpoint,
    managed::{
        Permit, Reservation,
        protocol::{Call, Control, Deadline, Descriptor, Op, READ_ACK, Route, Submission, invalid},
    },
    rdma::{ManagedTraffic, RdmaSocket},
    task::next_conn_id,
};

impl Peer {
    pub(super) async fn execute(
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
            Operation::Read {
                token,
                regions,
                ops,
            } => self
                .read(token, &regions, &ops)
                .await
                .map(|()| Completion::Inline {
                    header: READ_ACK,
                    payload: Payload::empty(),
                }),
        };
        drop(slot);
        self.respond(id, result);
    }

    async fn read(&self, token: u64, regions: &[Region], ops: &[CopyOp]) -> Result<()> {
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
        drop(ctx.remote_read(ops, local).await?);
        Ok(())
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
            metadata,
            id,
            connect_by,
            shared,
            memory,
            ..
        } = request;
        let Memory {
            body,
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
        let (failed, resume_by) = match resume {
            Resume::Fresh => (None, None),
            Resume::Deferred(by) => (None, Some(by)),
            Resume::Failed(failure) => {
                let by = failure.reroute_deadline();
                (Some(failure), by)
            }
        };
        if let Some(by) = resume_by {
            ctx.deadline = Some(ctx.deadline.map_or(by, |d| d.min(by)));
        }
        if let Some(by) = plan.parent {
            ctx.deadline = Some(ctx.deadline.map_or(by, |d| d.min(by)));
        }
        let client = Client {
            middleware: (),
            rdma_qos: plan.rdma_qos,
            connect_timeout: Deadline(connect_by).remaining(),
            timeout,
            max_retries,
            use_msgpack,
        };
        // Deferred and rerouted submissions already acquired a connection.
        // A zero connect budget still allows reuse under the response deadline.
        if ctx.is_expired() || (client.connect_timeout.is_zero() && resume_by.is_none()) {
            return Err(ErrorKind::Timeout.into());
        }
        let source_len = layout(&read)?.map_or(0, |layout| layout.total());
        let writes = layout(&write)?.filter(|layout| layout.total() != 0);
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
            metadata,
            blocks: body,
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
    // IPC grants preserve every member, including zero-length buffers.
    // Only a missing region list can skip the checked prefix sums.
    if regions.is_empty() {
        return Ok(None);
    }
    Ok(Some(SpaceLayout::from_lens(regions.iter().map(|r| r.len))?))
}

pub(crate) struct Forward {
    pub(crate) traffic: ManagedTraffic,
    pub(crate) metadata: crate::Metadata,
    demand: Option<(u64, u64)>,
    blocks: Vec<Region>,
    pub(crate) failed: Option<AttemptFailure>,
    pub(crate) attachments: Arc<Attachments>,
    pub(crate) payload: Payload,
    pub(crate) charge: u64,
}

impl Forward {
    pub(crate) async fn schedule(
        &self,
        path: &RdmaSocket,
        binding: RdmaBinding,
        by: Instant,
    ) -> crate::sockets::SubmitResult<Option<Box<Reservation>>> {
        let peer = &self.attachments.peer;
        let Some((send, receive)) = self.demand else {
            return Ok(None);
        };
        let Some((device, account)) = peer.slots.device(path.device_index()) else {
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

    pub(crate) fn claim_blocks(&self) -> Result<Option<Vec<Buffer>>> {
        if self.blocks.is_empty() {
            return Ok(None);
        }
        self.attachments
            .peer
            .arenas
            .claim(&self.blocks)
            .map(Some)
            .map_err(invalid)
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
    pub(super) scheduled: bool,
    pub(super) request: Option<Region>,
    id: u64,
    pub(super) peer: Arc<Peer>,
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

impl Drop for Attachments {
    fn drop(&mut self) {
        if !self.has_writes() {
            return;
        }
        // No further READ can be registered for this route. Retire settled
        // handles here instead of accumulating a second of writes per sweep.
        // A cancelled call can still need CloseRead until its batch settles.
        let mut observation = None;
        self.peer.reads.remove_if(&self.id, |_, (_, handle)| {
            observation = handle.observe();
            !observation.as_ref().is_some_and(|batch| batch.is_pending())
        });
        // The last observation can wake a waiter. Release it outside the shard.
        drop(observation);
    }
}

struct Remove<'a, T>(&'a DashMap<u64, T>, u64);
impl<T> Drop for Remove<'_, T> {
    fn drop(&mut self) {
        self.0.remove(&self.1);
    }
}

impl Attachments {
    pub(super) fn submitted(peer: &Arc<Peer>, id: u64, request: Option<Region>) -> Arc<Self> {
        Arc::new(Self {
            first: false.into(),
            scheduled: false,
            id,
            request,
            peer: peer.clone(),
            read: Vec::new(),
            write: Vec::new(),
            source_len: 0,
            writes: None,
        })
    }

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
        self.peer
            .worker
            .clone()
            .callback(self, ctx, CallbackBody::Inline(payload));
    }

    pub(super) async fn reverse(&self, ctx: &Context, payload: CallbackBody) -> Result<()> {
        let ContextEndpoint::RdmaSession(ingress) = &ctx.endpoint else {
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
        let mut meta = ctx.msg_meta().clone();
        for region in &mut meta.read_regions {
            region.addr = 0;
            region.key = Default::default();
        }
        let exchange = async {
            let (payload, shared, publication) = match payload {
                CallbackBody::Inline(p) => (p, None, None),
                CallbackBody::Shared {
                    mut publication, ..
                } => {
                    let (generation, _, _) = publication.descriptor();
                    let parts = publication
                        .take_group_descriptor()
                        .expect("multi-block callback");
                    (
                        Payload::empty(),
                        Some(crate::managed::protocol::RxGroup { generation, parts }),
                        Some(publication),
                    )
                }
            };
            self.peer.tx.send_received(
                Control::Callback {
                    id: self.id,
                    token,
                    meta,
                    by: Deadline::new(deadline),
                    shared,
                },
                payload,
            )?;
            if let Some(publication) = publication {
                publication.commit();
            }
            rx.await
                .map_err(|_| Error::kind(ErrorKind::ConnectionClosed))?
        };
        let reply = tokio::select! {
            biased;
            () = self.peer.stop.cancelled() => return Err(ErrorKind::ConnectionClosed.into()),
            result = tokio::time::timeout_at(deadline.into(), exchange) => {
                result.map_err(|_| ErrorKind::Timeout)??
            }
        };
        match reply {
            CallbackReply::Inline(header, data) => {
                let mut meta = callback_meta(ctx.msg_meta(), header)?;
                ingress
                    .session
                    .respond(&ingress.path, &mut meta, &data, &ctx.state, Some(deadline))
                    .await
            }
            CallbackReply::Shared { id, header, blocks } => {
                let result = async {
                    let mut meta = callback_meta(ctx.msg_meta(), header)?;
                    ingress
                        .session
                        .respond_shared(&ingress.path, &mut meta, &ctx.state, deadline, || {
                            self.peer.arenas.claim(&blocks).map_err(invalid)
                        })
                        .await
                }
                .await;
                self.peer.tx.notify(match &result {
                    Ok(()) => Op(Descriptor::Reply {
                        id,
                        header: READ_ACK,
                    }),
                    Err(error) => Control::Failed {
                        id,
                        error: error.for_failed_reply(),
                    },
                });
                result
            }
        }
    }
}

// Forward the SDK's bytes verbatim. Only the original request controls routing.
fn callback_meta(incoming: &MsgMeta, result: ReplyHeader) -> Result<MsgMeta> {
    if result.payload_format() != incoming.payload_format() {
        return Err(invalid("callback reply codec mismatch"));
    }
    Ok(incoming.response_to(result.kind()))
}

#[cfg(test)]
pub(super) fn route(peer: &Arc<Peer>, id: u64) -> Arc<Attachments> {
    // Simulate a worker route before its first network attempt.
    let route = Attachments::submitted(peer, id, None);
    route.first.store(true, Ordering::Relaxed);
    route
}

#[cfg(test)]
mod tests {
    use super::super::{Completions, submit::RequestPlan, tests::test_peer};
    use super::*;
    use crate::{
        Endpoint, MAX_REGIONS, Router, Server, Socket,
        managed::{protocol::MAX_CALLS, stream::test_sender},
        rdma::test_utils::{RdmaConnection, small_rdma_config},
    };
    use crate::{Message, PayloadFormat, ReplyKind};
    use ruapc_bufpool::managed::ring;
    use ruapc_wire::ipc::decode_frame;
    use std::{num::NonZeroU64, time::Duration};

    #[test]
    fn callbacks_keep_the_original_ingress_and_codec() {
        let mut incoming = MsgMeta::request(Default::default(), 42, PayloadFormat::MessagePack);
        incoming.set_prefer_rdma_ingress(true);
        let json = ReplyHeader::new(PayloadFormat::Json, ReplyKind::FrameworkError);
        assert_eq!(
            callback_meta(&incoming, json).unwrap_err().kind,
            ErrorKind::InvalidArgument
        );

        let mut sdk = MsgMeta::response(0, PayloadFormat::MessagePack, ReplyKind::FrameworkError);
        sdk.set_rdma_binding(RdmaBinding::Path);
        let meta = callback_meta(&incoming, sdk.reply_header().unwrap()).unwrap();
        assert_eq!(meta.msgid, incoming.msgid);
        assert!(meta.prefer_rdma_ingress());
        assert_eq!(meta.rdma_binding(), RdmaBinding::Session);
        assert!(meta.is_framework_error());
        assert_eq!(meta.payload_format(), PayloadFormat::MessagePack);
    }

    #[tokio::test]
    async fn managed_validation_forwards_without_polling_the_guard_and_isolates_retries() {
        use crate::remote_memory::serve_managed_source;

        let base = Context::create(&crate::SocketPoolConfig::stream_only()).unwrap();
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx);
        let owner = route(&peer, 7);
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut next_probe = || {
            let mut buf = bytes::BytesMut::new();
            reader.read(&mut buf, ring::CAPACITY).unwrap();
            let (Op(Descriptor::Probe { id, token, .. }), _) =
                decode_frame(&mut buf).unwrap().expect("missing SDK probe")
            else {
                panic!("expected SDK probe");
            };
            assert_eq!(id, owner.id());
            assert!(peer.probes.contains_key(&token));
            token
        };
        let confirm = |token| {
            peer.receive(
                &base,
                Op(Descriptor::Confirm { token, ok: true }),
                Bytes::new(),
            )
            .unwrap();
        };

        // Only poll validation. The request future that owns the guard is idle.
        let (attempt, guard) = serve_managed_source(owner.clone(), 1);
        let mut first = Box::pin(attempt.validate(deadline));
        assert!(futures_util::poll!(&mut first).is_pending());
        let stale = next_probe();
        drop(guard);
        let std::task::Poll::Ready(Err(error)) = futures_util::poll!(&mut first) else {
            panic!("retiring the attempt must cancel its probe immediately");
        };
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(peer.probes.is_empty());

        // A retry shares the SDK request ID but needs its own confirmation.
        let (retry, _guard) = serve_managed_source(owner.clone(), 1);
        let mut second = Box::pin(retry.validate(deadline));
        assert!(futures_util::poll!(&mut second).is_pending());
        let fresh = next_probe();
        assert_ne!(fresh, stale);
        confirm(stale);
        assert!(futures_util::poll!(&mut second).is_pending());
        confirm(fresh);
        second.await.unwrap();
        assert!(peer.probes.is_empty());
        base.state.socket_pool.stop();
        base.state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn managed_write_registration_is_deferred_only_while_the_target_is_live() {
        use crate::remote_memory::WriteTarget;

        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let mut owner = route(&peer, 1);
        Arc::get_mut(&mut owner).unwrap().writes = Some(SpaceLayout::from_lens([2, 0, 3]).unwrap());
        let target = WriteTarget::managed(owner);

        // A replacement QP can forward the length before the daemon claims the grant.
        assert_eq!(target.write_len(), 5);
        target.check_registration(1).unwrap();
        assert!(target.seal_now().is_none());
        assert_eq!(
            target.check_registration(1).unwrap_err().kind,
            ErrorKind::BuffersInUse
        );
    }

    #[tokio::test]
    async fn retiring_a_write_route_only_removes_settled_reads() {
        use crate::remote_memory::WriteTarget;
        use ruapc_memory::BufferSet;

        let connection = RdmaConnection::establish().await;
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        for (id, settled, observed) in [(1, true, false), (2, true, true), (3, false, false)] {
            let mut dest = connection.context.state.buffer_pool.allocate(1).unwrap();
            dest.set_len(1);
            let target = WriteTarget::new(BufferSet::new(vec![dest]));
            let posting = connection.hold(&target);
            let handle = posting.handle();
            // A settled batch can still be alive during a concurrent observation.
            let observation = observed.then(|| handle.observe().unwrap());
            let mut owner = route(&peer, id);
            Arc::get_mut(&mut owner).unwrap().writes = Some(SpaceLayout::from_lens([1]).unwrap());
            owner.track_read(Arc::downgrade(&connection.socket), handle);
            if settled {
                drop(posting);
            }
            drop(owner);
            assert_eq!(peer.reads.contains_key(&id), !settled);
            if let Some(batch) = observation {
                assert!(!batch.is_pending());
            }
        }
        connection.shutdown().await;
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
            vec![region(0); MAX_REGIONS + 1],
        ] {
            assert_eq!(layout(&invalid).unwrap_err().kind, ErrorKind::InvalidCopyOp);
        }
    }

    const REROUTED_QOS: crate::RdmaQos = crate::RdmaQos {
        service_level: 3,
        traffic_class: 104,
    };

    fn rerouted_member(
        id: u64,
        endpoint: Endpoint,
        connect_by: Instant,
        end: Instant,
        max_retries: u32,
    ) -> PendingRequest {
        let request = Submission {
            service_level: REROUTED_QOS.service_level,
            traffic_class: REROUTED_QOS.traffic_class,
            metadata: Default::default(),
            id,
            connect_by: Deadline::new(connect_by).0,
            parent_deadline: None,
            shared: None,
            memory: None,
        };
        PendingRequest {
            plan: RequestPlan::new(&request, 1, false).unwrap(),
            call: Call {
                request,
                route: Route::Peer(endpoint),
                method: "Group/check".into(),
                timeout: Duration::from_secs(30),
                max_retries,
                use_msgpack: true,
            },
            payload: Bytes::from_static(&[0xc0]).into(),
            resume: Resume::Failed(AttemptFailure::submission(
                crate::sockets::SubmitError::Yielded,
                None,
                end,
            )),
        }
    }

    #[tokio::test]
    async fn rerouted_group_member_with_zero_retries_stops_before_reacquisition() {
        // The group rolled back all of its tickets. An exhausted attempt
        // budget must reach the caller before any new connection is opened.
        let connection = RdmaConnection::establish().await;
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let end = Instant::now() + Duration::from_secs(5);
        let id = connection.context.state.waiter.reserve_ids().unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, ["127.0.0.1:0".parse().unwrap()]).unwrap();
        let pending = rerouted_member(id, endpoint, end, end, 0);
        let mut slot = Some(peer.reserve(1, false).unwrap());
        let Err(error) = peer.request(&connection.context, pending, &mut slot).await else {
            panic!("a rerouted group member consumed its only attempt");
        };
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(slot.is_some());
        assert_eq!(connection.context.state.waiter.pending_count(), 0);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn rerouted_group_member_reuses_a_connection_after_connect_by() {
        let config = small_rdma_config();
        let mut router = Router::default();
        let (tx, mut received) = tokio::sync::mpsc::unbounded_channel();
        router.add_method::<(), ()>(
            "Group/check",
            Box::new(move |ctx, _| {
                tx.send(ctx).unwrap();
                Ok(())
            }),
        );
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let base = Context::create(&config).unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        // The retry can only use this pre-existing, non-default session.
        let Socket::RDMA(path) = base
            .state
            .socket_pool
            .acquire_with_options(
                &endpoint,
                crate::sockets::AcquireOptions {
                    rdma_qos: Some(REROUTED_QOS),
                    ..Default::default()
                },
                &base.state,
            )
            .await
            .unwrap()
            .socket
        else {
            panic!("expected RDMA");
        };
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = test_peer(tx);
        let waiter = &base.state.waiter;
        let id = waiter.reserve_ids().unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        let pending = rerouted_member(
            id,
            endpoint,
            Instant::now() - Duration::from_millis(1),
            end,
            1,
        );
        let mut slot = Some(peer.reserve(1, false).unwrap());
        let send = async {
            let result = peer.request(&base, pending, &mut slot).await.unwrap();
            assert!(matches!(result, Some(Completion::Inline { .. })));
        };
        let reply = async {
            let mut ctx = received.recv().await.unwrap();
            let wire_id = ctx.msg_meta().msgid;
            assert_ne!(wire_id, id);
            assert_eq!(
                waiter.deadline_on_connection(wire_id, path.session.conn_id),
                Some(end)
            );
            ctx.send_rsp(Ok::<_, Error>(())).await;
        };
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(send, reply) })
            .await
            .unwrap();
        assert_eq!(waiter.pending_count(), 0);
        drop(path);
        base.state.socket_pool.stop();
        server.stop();
        tokio::join!(base.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn reverse_calls_preserve_the_earlier_of_parent_and_wire_deadlines() {
        let connection = RdmaConnection::establish().await;
        let state = &connection.context.state;
        let (tx, _stream, _socket, mut reader) = test_sender();
        let peer = test_peer(tx);
        let parent = state.waiter.reserve_ids().unwrap();
        assert_ne!(parent, 0);
        let deadline = Instant::now() + Duration::from_secs(30);
        state
            .waiter
            .completions
            .get_or_init(Completions::default)
            .prepare(parent, connection.socket.session.conn_id, deadline, &peer)
            .unwrap()
            .commit(peer.slots.acquire(1).unwrap(), Default::default());

        let confirmed = deadline - Duration::from_secs(5);
        for (timeout_ms, read_deadline) in [
            (0, None),
            (60_000, None),
            (10_000, None),
            (59_000, Some(confirmed)),
        ] {
            let mut meta = MsgMeta::request(
                "Reverse/test".into(),
                u64::from(timeout_ms) + 1,
                PayloadFormat::Json,
            )
            .with_timeout_ms(timeout_ms);
            meta.parent_msgid = NonZeroU64::new(parent);
            let wire = Duration::from_millis(u64::from(timeout_ms));
            let earliest = (Instant::now() + wire).min(deadline);
            if let Some(read_deadline) = read_deadline {
                // The shared body was validated earlier. Its absolute deadline
                // is earlier than both the parent and a freshly started wire budget.
                let conn = connection.socket.session.conn_id;
                let (route, _) = state.waiter.managed_route(parent, conn).unwrap();
                let bytes = 2 * ruapc_wire::BODY_CHUNK_SIZE;
                let (buffers, destination) = route
                    .read_destination(bytes, bytes, read_deadline, || true)
                    .await
                    .unwrap();
                let by = destination
                    .callback_deadline(state, &meta, conn, read_deadline)
                    .unwrap();
                destination
                    .deliver_callback(&connection.socket, state, meta, by, buffers)
                    .unwrap();
            } else {
                state
                    .handle_recv(
                        &Socket::RDMA(connection.socket.clone()),
                        Message::new(meta, Payload::empty()),
                    )
                    .unwrap();
            }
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
            let (Control::Callback { token, by, .. }, _) = decode_frame(&mut buf).unwrap().unwrap()
            else {
                panic!("missing callback");
            };
            // The daemon's token governs nested RPCs. The SDK gets the
            // same absolute limit, including any time already spent in IPC.
            let actual = peer.callbacks.get(&token).unwrap().ctx.deadline().unwrap();
            if let Some(confirmed) = read_deadline {
                assert_eq!(actual, confirmed);
            } else {
                assert!((earliest..=latest).contains(&actual));
            }
            assert!(by.instant() <= actual);
        }
        state.waiter.cancel_managed(&peer, None);
        peer.stop.cancel();
        connection.shutdown().await;
    }
}
