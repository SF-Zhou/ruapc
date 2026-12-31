//! Immutable endpoint and reusable metadata for a lane's request template.
use std::{sync::Arc, time::Instant, vec::Drain};

use super::{Completions, Peer};
use crate::{
    Buffer, Context, CopyOp, ErrorKind, MsgMeta, PayloadFormat, RdmaQos, Result, Socket,
    client::{AttemptFailure, wire_timeout_ms},
    managed::{
        Permit,
        ids::Issued,
        protocol::{
            Call, Control, Deadline, Descriptor, Op, Route, SHARE_AT, SLOT_BYTES, Submission,
            Template, invalid, request_headroom, request_len,
        },
    },
    rdma::{ManagedTraffic, RdmaSocket},
    sockets::{AcquireOptions, SubmitError, SubmitResult, TrySubmit},
};
#[cfg(test)]
use bytes::Bytes;
use ruapc_bufpool::managed::Region;
use ruapc_memory::SpaceLayout;
use ruapc_wire::{
    RdmaBinding,
    frame::{append_message, prepend_message},
};

type Pending<'a> = Drain<'a, (Control, crate::Payload)>;

// Keep the first frame inline. A group needs a heap allocation only
// after a second shared frame has been claimed and bound to a waiter.
#[derive(Default)]
struct Gather {
    first: Option<Buffer>,
    frames: Vec<Buffer>,
    bytes: usize,
}

impl Gather {
    fn push(&mut self, buffer: Buffer, capacity: usize) {
        self.bytes += buffer.len();
        if let Some(first) = self.first.take() {
            self.frames.reserve_exact(capacity);
            self.frames.push(first);
        } else if self.frames.is_empty() {
            self.first = Some(buffer);
            return;
        }
        self.frames.push(buffer);
    }

    fn submit(self, path: &RdmaSocket, meta: &MsgMeta, end: Instant) -> SubmitResult<TrySubmit> {
        match self.first {
            Some(buffer) => path.try_submit_frames(meta, buffer, end),
            None => path.try_submit_gather(meta, self.frames.into_boxed_slice(), end),
        }
    }
}

// Validate the descriptor once, before the first admission decision. A queue
// miss changes how we execute the call, never its origin or traffic charge.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Packed,
    Gather,
    Worker,
}

#[derive(Clone, Copy)]
pub(super) struct RequestPlan {
    pub len: usize,
    pub parent: Option<Instant>,
    pub progress: bool,
    mode: Mode,
    pub traffic: ManagedTraffic,
    pub rdma_qos: Option<RdmaQos>,
}

impl RequestPlan {
    #[inline]
    pub(super) fn new(request: &Submission, inline: usize, callback: bool) -> Result<Self> {
        let blocks = request
            .memory
            .as_ref()
            .map_or(&[][..], |memory| &memory.body);
        let shared = request
            .shared
            .as_ref()
            .map(|region| (region, &request.metadata));
        let len = request_len(shared, blocks, inline)?;
        // A full MessagePack call bypasses the fixed descriptor decoder.
        if let Some(memory) = &request.memory
            && (memory.read.len() > crate::MAX_REGIONS || memory.write.len() > crate::MAX_REGIONS)
        {
            return Err(ErrorKind::InvalidCopyOp.into());
        }
        let parent = request.parent_deadline.map(|d| Deadline(d).instant());
        let mode = match request.shared {
            _ if callback || request.memory.is_some() => Mode::Worker,
            None if len < SHARE_AT && request.metadata.encoded_len() < SHARE_AT - len => {
                Mode::Packed
            }
            Some(_) if inline == 0 && len <= SLOT_BYTES => Mode::Gather,
            _ => Mode::Worker,
        };
        let traffic = match request.memory.as_deref() {
            Some(m) if !m.write.is_empty() => ManagedTraffic::WriteTarget,
            Some(m) if !m.read.is_empty() => ManagedTraffic::ReadSource,
            _ => ManagedTraffic::Request,
        };
        Ok(Self {
            traffic,
            rdma_qos: (!callback).then_some(RdmaQos {
                service_level: request.service_level,
                traffic_class: request.traffic_class,
            }),
            len,
            parent,
            progress: callback || parent.is_some(),
            mode,
        })
    }

    pub(super) fn demand(
        self,
        source: u64,
        writes: Option<&SpaceLayout>,
        charge: u64,
    ) -> Option<(u64, u64)> {
        // A parent may need nested work to finish. It must not hold the
        // device's window while the child waits on that same window.
        if self.progress
            || (self.len <= SLOT_BYTES
                && matches!(self.traffic, ManagedTraffic::Request)
                && charge == 0)
        {
            return None;
        }
        Some((
            (self.len as u64).saturating_add(source.max(charge)),
            writes.map_or(0, SpaceLayout::total),
        ))
    }
}

pub(super) enum Resume {
    Fresh,
    // The queue did not accept this attempt. Its timeout is already running.
    Deferred(Instant),
    // Preserve retry accounting and NIC placement when handing off to a worker.
    Failed(AttemptFailure),
}

pub(super) struct PendingRequest {
    pub call: Call,
    pub plan: RequestPlan,
    pub payload: crate::Payload,
    pub resume: Resume,
}

pub(super) enum Operation {
    Request(Box<PendingRequest>),
    Read {
        token: u64,
        regions: Vec<Region>,
        ops: Vec<CopyOp>,
    },
}

pub(super) struct Prepared {
    spec: Template,
    meta: MsgMeta,
    session: bool,
}

impl Prepared {
    pub(super) fn new(spec: Template) -> Self {
        let mut meta = MsgMeta::request(
            spec.method.clone(),
            0,
            PayloadFormat::from_use_msgpack(spec.use_msgpack),
        );
        meta.set_rdma_binding(RdmaBinding::Session);
        Self {
            session: RdmaSocket::application_binding(&spec.method) == RdmaBinding::Session,
            spec,
            meta,
        }
    }

    /// Consume a ready prefix or hand exactly one call to normal admission.
    /// Never wait for another descriptor or look past a control operation.
    pub(super) fn submit(
        &mut self,
        base: &Context,
        peer: &Arc<Peer>,
        ids: &mut Issued,
        pending: &mut Pending<'_>,
    ) -> Result<()> {
        let (control, data) = &pending.as_slice()[0];
        let Op(Descriptor::Submit { request, .. }) = control else {
            unreachable!()
        };
        let id = request.id;
        let plan = RequestPlan::new(request, data.len(), false)?;
        if plan.mode != Mode::Worker
            && self.session
            && let Some(Ok(crate::sockets::Acquired {
                socket: Socket::RDMA(path),
                activity,
            })) = base.state.socket_pool.try_acquire(
                &self.spec.endpoint,
                AcquireOptions {
                    rdma_qos: plan.rdma_qos,
                    ..Default::default()
                },
            )
            && self.submit_ready(base, peer, ids, pending, (&path, activity), plan)?
        {
            return Ok(());
        }
        ids.accept(id)?;
        let frame = pending.next().unwrap();
        let Some(permit) = peer.admit(id, plan.len, plan.progress) else {
            return Ok(());
        };
        self.forward(base, peer, frame, permit, plan, Resume::Fresh)
    }

    fn submit_ready(
        &mut self,
        base: &Context,
        peer: &Arc<Peer>,
        ids: &mut Issued,
        pending: &mut Pending<'_>,
        (path, activity): (&RdmaSocket, crate::rdma::SessionUse),
        first: RequestPlan,
    ) -> Result<bool> {
        const MAX_FRAMES: usize = 16;
        let Op(Descriptor::Submit { template, request }) = &pending.as_slice()[0].0 else {
            unreachable!()
        };
        let key = (*template, request.service_level, request.traffic_class);
        let preferred = path.session.managed_path(path, first.traffic);
        // Each template is reused, including after mixed traffic stops.
        self.meta.set_prefer_rdma_ingress(
            preferred.is_some() || path.session.has_unconfirmed_retirement(),
        );
        let path = preferred.as_deref().unwrap_or(path);
        let direct = first.mode == Mode::Gather;
        let limit = SHARE_AT.min(path.max_msg_size);
        let mut packed = if direct {
            None
        } else {
            let Ok(mut buffer) = path.rdmabuf_pool.allocate(limit) else {
                return Ok(false);
            };
            buffer.set_len(0);
            Some(buffer)
        };
        let mut gather = Gather::default();
        let table = base
            .state
            .waiter
            .completions
            .get_or_init(Completions::default);
        let conn = path.rpc_id(RdmaBinding::Session);
        let now = Instant::now();
        let end = now
            .checked_add(self.spec.timeout)
            .ok_or_else(|| invalid("template timeout overflow"))?;
        let end = first.parent.map_or(end, |d| d.min(end));
        if end <= now {
            return Ok(false);
        }
        self.meta.timeout_ms = wire_timeout_ms(end.saturating_duration_since(now));
        // A nested call has its own parent's budget. Send it alone.
        let aggregate = base
            .state
            .socket_pool
            .rdma_pool()
            .is_some_and(|p| p.config.connection.msg_aggregation);
        let max = if first.progress || !aggregate {
            1
        } else if direct {
            MAX_FRAMES.min(path.gather_limit())
        } else {
            MAX_FRAMES
        };
        let mut ready = [const { None }; MAX_FRAMES];
        let mut count = 0;
        let mut last_ready = 0;
        // Keep the template clear of per-call fields. If this batch includes
        // tagged calls, clone its shared method name just once for all of them.
        let mut tagged = None;
        for (control, data) in pending.as_slice().iter().take(max) {
            let Op(Descriptor::Submit { template, request }) = control else {
                break;
            };
            let plan = if count == 0 {
                first
            } else {
                // Let the next prefix compute its own request plan once.
                if (*template, request.service_level, request.traffic_class) != key {
                    break;
                }
                let plan = RequestPlan::new(request, data.len(), false)?;
                if plan.mode != first.mode || plan.progress {
                    break;
                }
                plan
            };
            if Deadline(request.connect_by).remaining().is_zero() {
                break;
            }
            let id = request.id;
            // A single shared frame can use the full RQ. Aggregates share
            // the poller's 64 KiB cap to bound head-of-line blocking.
            let room = match &packed {
                Some(buffer) => limit - buffer.len(),
                None if count == 0 => path.max_msg_size,
                None => path
                    .max_msg_size
                    .min(SLOT_BYTES)
                    .saturating_sub(gather.bytes),
            };
            // Reject a suffix that cannot possibly fit before reserving
            // credit or claiming its grant. The encoder checks the full frame.
            let metadata_len = request.metadata.encoded_len();
            if plan.len >= room || metadata_len >= room - plan.len {
                break;
            }
            let consume = ids.validate(id)?;
            let Ok(permit) = peer.reserve(plan.len, plan.progress) else {
                break;
            };
            let meta = if metadata_len == 0 {
                &mut self.meta
            } else {
                let meta = tagged.get_or_insert_with(|| self.meta.clone());
                meta.metadata.clone_from(&request.metadata);
                meta
            };
            meta.msgid = id;
            let ticket = if let Some(region) = request.shared {
                let Some(buffer) = Self::direct_frame(meta, peer, region, room) else {
                    break;
                };
                let Some(ticket) = table.prepare_shared(id, conn, end, peer, region) else {
                    break;
                };
                gather.push(buffer, max.min(pending.len()));
                ticket
            } else {
                let buffer = packed.as_mut().unwrap();
                let start = buffer.len();
                if append_message(buffer, meta, data).is_err() || buffer.len() > limit {
                    buffer.set_len(start);
                    break;
                }
                let Some(ticket) = table.prepare(id, conn, end, peer) else {
                    buffer.set_len(start);
                    break;
                };
                ticket
            };
            consume();
            last_ready = id;
            ready[count] = Some((ticket, permit, plan));
            count += 1;
        }
        if count == 0 {
            return Ok(false);
        }
        // A later frame can fail after overwriting the template ID. The
        // quiet-request hint must name a frame in the admitted prefix.
        self.meta.msgid = last_ready;
        // One SEND or queue acceptance covers every ID. Until that point
        // dropping the tickets withdraws even racing completions.
        let sent = match packed {
            Some(buffer) => path.try_submit_frames(&self.meta, buffer, end),
            None => gather.submit(path, &self.meta, end),
        };
        // The local use protects all submissions through acceptance, even
        // if a response races the SEND. Only accepted members need their
        // own use. Move the original into the last entry (often the only one).
        let ready = ready[..count].iter_mut().map(|entry| entry.take().unwrap());
        if matches!(sent, Ok(TrySubmit::Accepted)) {
            let mut activity = activity;
            for (i, (ticket, permit, _)) in ready.enumerate() {
                let _frame = pending.next().unwrap();
                let member = if i + 1 == count {
                    std::mem::take(&mut activity)
                } else {
                    activity.clone()
                };
                ticket.commit(permit, member);
            }
            #[cfg(feature = "metrics")]
            {
                peer.metrics.submitted(count);
                if let Some(traffic) = peer.traffic.get() {
                    traffic.accepted.increment(count as u64);
                }
            }
            return Ok(true);
        }
        // Nothing was accepted. Release this route before reporting a
        // failure or forwarding a call that will acquire its own route.
        drop(activity);
        for (ticket, permit, plan) in ready {
            let frame = pending.next().unwrap();
            drop(ticket);
            if Instant::now() >= end {
                let Op(Descriptor::Submit { request, .. }) = frame.0 else {
                    unreachable!()
                };
                drop(permit);
                peer.respond(request.id, Err(ErrorKind::Timeout.into()));
                continue;
            }
            let resume = match &sent {
                Ok(TrySubmit::Deferred) => Resume::Deferred(end),
                Err(SubmitError::Terminal(error)) => {
                    let Op(Descriptor::Submit { request, .. }) = frame.0 else {
                        unreachable!()
                    };
                    drop(permit);
                    peer.respond(request.id, Err(error.clone()));
                    continue;
                }
                Err(failure) => Resume::Failed(AttemptFailure::submission(
                    failure.clone(),
                    Some(&path.path.remote.device),
                    end,
                )),
                Ok(TrySubmit::Accepted) => unreachable!(),
            };
            self.forward(base, peer, frame, permit, plan, resume)?;
        }
        Ok(true)
    }

    // The scratch prefix is the only writable part of an unaccepted
    // attempt. Every miss drops the complete claim before worker fallback.
    fn direct_frame(meta: &MsgMeta, peer: &Peer, region: Region, room: usize) -> Option<Buffer> {
        let mut buffer = peer.arenas.claim(&[region]).ok()?.pop()?;
        let skip = prepend_message(meta, &mut buffer, request_headroom(&meta.metadata)).ok()??;
        buffer.trim_imported_prefix(skip).ok()?;
        (buffer.len() <= room).then_some(buffer)
    }

    fn forward(
        &self,
        base: &Context,
        peer: &Arc<Peer>,
        (control, payload): (Control, crate::Payload),
        permit: Permit,
        plan: RequestPlan,
        resume: Resume,
    ) -> Result<()> {
        let Op(Descriptor::Submit { request, .. }) = control else {
            unreachable!()
        };
        let id = request.id;
        let spec = &self.spec;
        let call = Call {
            request,
            route: Route::Peer(spec.endpoint.clone()),
            method: spec.method.clone(),
            timeout: spec.timeout,
            max_retries: spec.max_retries,
            use_msgpack: spec.use_msgpack,
        };
        peer.forward(
            base,
            id,
            Operation::Request(Box::new(PendingRequest {
                call,
                plan,
                payload,
                resume,
            })),
            permit,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::{tests::test_peer, worker::Worker};
    use super::*;
    use crate::{
        BufferPool, Message, ReplyKind, Transport, Waiter,
        managed::{
            admission::{Admission, Shared},
            protocol::{HEADROOM, MAX_CALLS},
            stream::{Sender, test_sender},
        },
    };
    use ruapc_bufpool::managed::{ArenaServer, WriteGrant, ring};
    use std::{os::unix::net::UnixStream, time::Duration};
    use tokio_util::sync::CancellationToken;

    #[test]
    fn plans_classify_wire_storage_separately_from_process_and_device_admission() {
        let mut request = Submission {
            service_level: 3,
            traffic_class: 104,
            metadata: Default::default(),
            id: 42,
            connect_by: Deadline::new(Instant::now() + Duration::from_secs(10)).0,
            parent_deadline: None,
            shared: None,
            memory: None,
        };
        let plan = |req: &Submission, n| RequestPlan::new(req, n, false).unwrap();
        let small = plan(&request, SHARE_AT - 1);
        assert_eq!(
            small.rdma_qos,
            Some(RdmaQos {
                service_level: 3,
                traffic_class: 104
            })
        );
        assert_eq!(small.mode, Mode::Packed);
        assert!(!small.progress);
        assert!(small.demand(0, None, 0).is_none());
        request.metadata.insert("trace", "abc").unwrap();
        let remaining = SHARE_AT - request.metadata.encoded_len();
        assert_eq!(plan(&request, remaining - 1).mode, Mode::Packed);
        assert_eq!(plan(&request, remaining).mode, Mode::Worker);
        request.metadata = Default::default();
        let large = plan(&request, SLOT_BYTES + 1);
        assert_eq!(large.mode, Mode::Worker);
        assert_eq!(large.demand(0, None, 0), Some((SLOT_BYTES as u64 + 1, 0)));
        let callback = RequestPlan::new(&request, SLOT_BYTES + 1, true).unwrap();
        assert_eq!(callback.rdma_qos, None);
        assert!(callback.progress && callback.demand(0, None, 0).is_none());
        let region = Region {
            arena: 1,
            offset: 0,
            len: (SHARE_AT + HEADROOM) as u64,
            grant: 1,
        };
        request.shared = Some(region);
        assert_eq!(plan(&request, 0).mode, Mode::Gather);
        request.memory = Some(Box::new(ruapc_wire::ipc::Memory {
            read: vec![region],
            write: vec![region],
            body: vec![],
            charge: 6000,
        }));
        let memory = plan(&request, 0);
        assert_eq!(memory.mode, Mode::Worker);
        assert!(matches!(memory.traffic, ManagedTraffic::WriteTarget));
        let writes = SpaceLayout::from_lens([region.len]).unwrap();
        assert_eq!(
            memory.demand(4096, Some(&writes), 6000),
            Some((SHARE_AT as u64 + 6000, region.len))
        );
        request.parent_deadline = Some(request.connect_by);
        assert!(plan(&request, 0).demand(4096, None, 6000).is_none());
        let limit = crate::MAX_REGIONS;
        for (reads, writes, valid) in [
            (limit, limit, true),
            (limit + 1, limit, false),
            (limit, limit + 1, false),
        ] {
            let spaces = request.memory.as_mut().unwrap();
            spaces.read.resize(reads, region);
            spaces.write.resize(writes, region);
            assert_eq!(RequestPlan::new(&request, 0, false).is_ok(), valid);
        }
    }

    fn peer_with_arenas(tx: Sender, arenas: Arc<ArenaServer>) -> Arc<Peer> {
        Peer::new(
            Worker::test(),
            CancellationToken::new(),
            tx,
            arenas,
            Admission::default(),
            crate::managed::daemon::reply::pair().0,
            #[cfg(feature = "metrics")]
            crate::metrics::Metrics::default().managed(),
        )
    }

    fn staging(arenas: &Arc<ArenaServer>) -> Arc<BufferPool> {
        let (local, remote) = UnixStream::pair().unwrap();
        let server = arenas.clone();
        std::thread::spawn(move || server.serve(remote).unwrap());
        BufferPool::managed(local, 4 << 20)
    }

    fn request(pool: &Arc<BufferPool>, tag: u8, metadata: &crate::Metadata) -> WriteGrant {
        let size = request_headroom(metadata) + SHARE_AT;
        let mut buffer = pool.allocate(size).unwrap();
        buffer.set_len(size);
        buffer.fill(tag);
        WriteGrant::new(vec![buffer]).unwrap()
    }

    #[tokio::test]
    async fn ready_prefix_rolls_back_on_replay_and_stops_at_control_or_qos_changes() {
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
        let mut ids = Issued::new(start);
        let frame = |n| {
            (
                Op(Descriptor::Submit {
                    template: 0,
                    request: Submission {
                        service_level: 0,
                        traffic_class: 0,
                        metadata: Default::default(),
                        id: start + n,
                        shared: None,
                        memory: None,
                        connect_by: Deadline::new(Instant::now() + Duration::from_secs(10)).0,
                        parent_deadline: None,
                    },
                }),
                Bytes::from_static(&[0xc0]).into(),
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

        let cancel = (
            Op(Descriptor::Cancel { id: start + 2 }),
            crate::Payload::empty(),
        );
        let mut other = frame(5);
        let Op(Descriptor::Submit { request, .. }) = &mut other.0 else {
            unreachable!()
        };
        request.traffic_class = 104;
        let mut good = vec![frame(2), frame(3), cancel, frame(4), other];
        let mut pending = good.drain(..);
        spec.submit(&base, &peer, &mut ids, &mut pending).unwrap();
        assert!(matches!(
            pending.next(),
            Some((Op(Descriptor::Cancel { .. }), _))
        ));
        // The adjacent calls have identical template IDs and payloads.
        // Leave the second for a separate acquisition on its own session.
        assert_eq!(pending.len(), 2);
        spec.submit(&base, &peer, &mut ids, &mut pending).unwrap();
        assert_eq!(pending.len(), 1);
        ids.accept(start + 5).unwrap();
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
    async fn inherited_deadlines_allow_nested_work_through_the_soft_reserve() {
        let connection = crate::rdma::test_utils::RdmaConnection::establish().await;
        let base = &connection.context;
        let (tx, _stream, _socket, _reader) = test_sender();
        let mut peer = peer_with_arenas(tx, ArenaServer::new(vec![]));
        let pool = Shared::new(1);
        Arc::get_mut(&mut peer).unwrap().slots = pool.client();
        let other = pool.client();
        let _held = peer.slots.acquire(MAX_CALLS as u32 - 4).unwrap();
        let _low = other.acquire(1).unwrap();
        let start = base.state.waiter.reserve_ids().unwrap();
        let mut ids = Issued::new(start);
        let endpoint =
            crate::Endpoint::rdma(Transport::TCP, ["127.0.0.1:1".parse().unwrap()]).unwrap();
        let mut spec = Prepared::new(Template {
            endpoint: endpoint.clone(),
            method: "Nested/check".into(),
            timeout: Duration::from_secs(5),
            max_retries: 1,
            use_msgpack: true,
        });
        let by = Deadline::new(Instant::now() + Duration::from_secs(5));
        // No worker task runs until this thread yields, so queued IDs are
        // visible immediately. Ordinary roots must fail on all three paths.
        for nested in [false, true] {
            let deadline = nested.then_some(by);
            let id = start + u64::from(nested) * 3;
            let request = |id, memory| Submission {
                service_level: 0,
                traffic_class: 0,
                metadata: Default::default(),
                id,
                memory,
                shared: None,
                connect_by: by.0,
                parent_deadline: deadline.map(|d| d.0),
            };
            let frame = |id, memory| {
                (
                    Op(Descriptor::Submit {
                        template: 0,
                        request: request(id, memory),
                    }),
                    crate::Payload::empty(),
                )
            };
            let mut ready = vec![frame(id, None)];
            let accepted = spec
                .submit_ready(
                    base,
                    &peer,
                    &mut ids,
                    &mut ready.drain(..),
                    (
                        &connection.socket,
                        connection.socket.session.try_use().unwrap(),
                    ),
                    RequestPlan::new(&request(id, None), 0, false).unwrap(),
                )
                .unwrap();
            assert_eq!(accepted, nested);
            let mut fallback = vec![frame(id + 1, Some(Box::default()))];
            spec.submit(base, &peer, &mut ids, &mut fallback.drain(..))
                .unwrap();
            assert_eq!(peer.calls.contains_key(&(id + 1)), nested);
            let plain = Control::Call(Call {
                request: request(id + 2, None),
                route: Route::Peer(endpoint.clone()),
                method: spec.spec.method.clone(),
                timeout: spec.spec.timeout,
                max_retries: 1,
                use_msgpack: true,
            });
            peer.receive(base, plain, Bytes::new()).unwrap();
            assert_eq!(peer.calls.contains_key(&(id + 2)), nested);
        }
        assert!(peer.slots.progress(1).is_err());
        peer.stop.cancel();
        base.state.waiter.cancel_managed(&peer, None);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn shared_prefix_rolls_back_every_claim_and_preserves_each_request() {
        let mut config = crate::rdma::test_utils::small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.connection.qp.max_send_sge = 2;
        rdma.connection.msg_aggregation = true;
        let mut router = crate::Router::default();
        let (tx, mut received) = tokio::sync::mpsc::unbounded_channel();
        router.add_method::<(), ()>(
            "Shared/check",
            Box::new(move |ctx, payload| {
                tx.send((
                    ctx.msg_meta().msgid,
                    ctx.metadata().clone(),
                    payload.into_bytes().to_vec(),
                ))
                .unwrap();
                Ok(())
            }),
        );
        let server = crate::Server::create(router, &config).unwrap();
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
            method: "Shared/check".into(),
            timeout: Duration::from_secs(u64::from(u32::MAX)),
            max_retries: 0,
            use_msgpack: true,
        });
        let registrars = base
            .state
            .rdma_devices
            .iter()
            .map(|d| d.registrar())
            .collect();
        let arenas = ArenaServer::new(registrars);
        let pool = staging(&arenas);
        let plain = crate::Metadata::new();
        let mut tagged = crate::Metadata::new();
        tagged.insert("trace", [0x55; 512]).unwrap();
        let mut grants = [request(&pool, 1, &plain), request(&pool, 2, &tagged)];
        let [first, second] = grants.each_ref().map(|g| g.regions()[0]);
        let (tx, _stream, _socket, _reader) = test_sender();
        let peer = peer_with_arenas(tx.clone(), arenas.clone());
        let foreign = peer_with_arenas(tx, ArenaServer::new(vec![]));
        assert!(Prepared::direct_frame(&spec.meta, &foreign, first, SLOT_BYTES).is_none());
        assert!(Prepared::direct_frame(&spec.meta, &peer, first, SHARE_AT).is_none());
        spec.meta.method = "x".repeat(HEADROOM).into();
        assert!(Prepared::direct_frame(&spec.meta, &peer, first, SLOT_BYTES).is_none());
        spec.meta.method = spec.spec.method.clone();

        let waiter = &base.state.waiter;
        let start = waiter.reserve_ids().unwrap();
        let mut ids = Issued::new(start);
        let frame = |n, region| {
            (
                Op(Descriptor::Submit {
                    template: 0,
                    request: Submission {
                        service_level: 0,
                        traffic_class: 0,
                        metadata: if region == second {
                            tagged.clone()
                        } else {
                            plain.clone()
                        },
                        id: start + n,
                        shared: Some(region),
                        memory: None,
                        connect_by: Deadline::new(Instant::now() + Duration::from_secs(5)).0,
                        parent_deadline: None,
                    },
                }),
                crate::Payload::empty(),
            )
        };
        let mut bad = vec![frame(0, first), frame(0, second)];
        let err = spec
            .submit(&base, &peer, &mut ids, &mut bad.drain(..))
            .unwrap_err();
        assert!(err.msg.contains("replayed request ID"));
        assert!(!waiter.contains_message_id(start));
        assert_eq!(peer.slots.available(), MAX_CALLS);
        assert!(arenas.claim(&[first]).is_ok());

        let mut good = vec![frame(1, first), frame(2, second), frame(3, first)];
        let mut pending = good.drain(..);
        spec.submit(&base, &peer, &mut ids, &mut pending).unwrap();
        assert_eq!(pending.len(), 1);
        ids.accept(start + 3).unwrap();
        assert_eq!(peer.slots.available(), MAX_CALLS - 2);
        assert!(peer.calls.is_empty());
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut arrived = [
                received.recv().await.unwrap(),
                received.recv().await.unwrap(),
            ];
            arrived.sort_by_key(|(id, _, _)| *id);
            for (tag, (id, metadata, body)) in [1, 2].into_iter().zip(arrived) {
                assert_eq!(&metadata, if tag == 2 { &tagged } else { &plain });
                assert_eq!(id, start + u64::from(tag));
                assert_eq!(body, vec![tag; SHARE_AT]);
                waiter.cancel_managed(&peer, Some(id));
            }
            for grant in &mut grants {
                while grant.try_recover().is_none() {
                    tokio::task::yield_now().await;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(peer.slots.available(), MAX_CALLS);
        assert!(Prepared::direct_frame(&spec.meta, &peer, first, SLOT_BYTES).is_none());

        // The second claim fails while the first still owns this region.
        let mut third = request(&pool, 3, &plain);
        let region = third.regions()[0];
        let mut partial = vec![frame(4, region), frame(5, region)];
        let mut pending = partial.drain(..);
        spec.submit(&base, &peer, &mut ids, &mut pending).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(spec.meta.msgid, start + 4);
        tokio::time::timeout(Duration::from_secs(5), async {
            let (id, metadata, body) = received.recv().await.unwrap();
            assert!(metadata.is_empty());
            assert_eq!(id, start + 4);
            assert_eq!(body, vec![3; SHARE_AT]);
            waiter.cancel_managed(&peer, Some(id));
            while third.try_recover().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(peer.slots.available(), MAX_CALLS);
        base.state.socket_pool.stop();
        server.stop();
        tokio::join!(base.state.socket_pool.join(), server.join());
    }

    #[tokio::test]
    async fn only_a_settled_matching_request_can_back_a_medium_send_reply() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let arenas = ArenaServer::new(vec![]);
        let pool = staging(&arenas);
        let peer = peer_with_arenas(tx, arenas.clone());
        let waiter = Waiter::default();
        let table = waiter.completions.get_or_init(Completions::default);
        let start = waiter.reserve_ids().unwrap();
        let end = Instant::now() + Duration::from_secs(5);

        for n in 0..4 {
            let id = start + n;
            let mut grant = request(&pool, 1, &crate::Metadata::new());
            let region = grant.regions()[0];

            let hold = (n == 0).then(|| arenas.claim(&[region]).unwrap());
            let len = if n == 1 {
                SHARE_AT - 1
            } else if n == 2 {
                region.len as usize + 1
            } else {
                SHARE_AT
            };
            let ticket = table.prepare_shared(id, 7, end, &peer, region).unwrap();
            assert!(waiter.managed_route(id, 8).is_none());
            let (route, _) = waiter.managed_route(id, 7).unwrap();
            assert_eq!(route.request, Some(region));
            let reply = Bytes::from(vec![9; len]);
            // A network reply can race transport acceptance.
            waiter.post(
                id,
                Some(7),
                Message::new(
                    MsgMeta::response(id, PayloadFormat::Json, ReplyKind::Application),
                    reply.clone().into(),
                ),
            );
            ticket.commit(peer.slots.acquire(1).unwrap(), Default::default());
            let mut buf = bytes::BytesMut::new();
            reader.read(&mut buf, ring::CAPACITY).unwrap();
            let (control, data) = ruapc_wire::ipc::decode_frame::<Control>(&mut buf)
                .unwrap()
                .unwrap();
            assert!(buf.is_empty());
            drop(hold);
            let recovered = grant.try_recover().unwrap().pop().unwrap();
            if n == 3 {
                assert!(
                    matches!(control, Op(Descriptor::SharedReply { id: actual, grant, len, .. })
                if actual == id && grant == region.grant && len as usize == SHARE_AT)
                );
                assert!(data.is_empty());
                assert_eq!(&recovered[..len], &reply[..]);
                assert!(recovered[len..].iter().all(|&b| b == 1));
            } else {
                assert!(
                    matches!(control, Op(Descriptor::Reply { id: actual, .. }) if actual == id)
                );
                assert_eq!(data, reply);
                assert!(recovered.iter().all(|&b| b == 1));
            }
        }
    }
}
