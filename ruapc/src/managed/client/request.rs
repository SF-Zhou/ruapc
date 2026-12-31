//! Serialize once. A small request stays inline. For a larger request the
//! serializer writes into the client's mapped, daemon-registered allocation.
//! On pool pressure continue in ordinary IPC storage without replaying serde.
use std::{
    io::{self, Write},
    sync::Arc,
    time::Instant,
};

use bytes::Bytes;
use ruapc_bufpool::managed::WriteGrant;
use ruapc_wire::{BODY_CHUNK_SIZE, EncodePayload, MAX_BODY_BYTES};
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use super::{Reclaimer, Staging};
use crate::{
    Buffer, BufferPool, ErrorKind, Payload, PayloadFormat, Result,
    managed::{
        Grant,
        protocol::{
            HEADROOM, MIN_SPLIT, SHARE_AT, Submission, invalid, request_headroom, tail_limit,
        },
        stream::RingBody,
    },
};

/// Both calls and callback replies can publish their whole body by one route.
pub(super) enum WholeBody {
    Ring(RingBody),
    SharedBlocks(Grant),
}

/// An ordinary request can also leave header space in a single shared buffer
/// and carry its short suffix in the ring. Only this form supports reply reuse.
pub(super) enum RequestBody {
    Whole(WholeBody),
    SharedPrefix { grant: Grant, tail: Vec<u8> },
}

impl RequestBody {
    /// Install the wire descriptors. The caller retains the grant across the
    /// exchange; only the remaining bytes are submitted to the ring.
    pub(super) fn attach(self, request: &mut Submission) -> (RingBody, Option<Grant>) {
        match self {
            Self::Whole(WholeBody::Ring(data)) => (data, None),
            Self::SharedPrefix { grant, tail } => {
                request.shared = Some(grant.regions()[0]);
                (RingBody::Inline(tail), Some(grant))
            }
            Self::Whole(WholeBody::SharedBlocks(grant)) => {
                request.memory.get_or_insert_default().body = grant.regions().to_vec();
                (RingBody::Inline(Vec::new()), Some(grant))
            }
        }
    }
}

pub(super) fn encode(
    value: &impl Serialize,
    format: PayloadFormat,
    metadata: &crate::Metadata,
    pool: &Arc<Staging>,
    reclaimer: &Reclaimer,
    budget: &Arc<Semaphore>,
    deadline: Instant,
) -> Result<(usize, RequestBody)> {
    let mut writer = Writer::new(Some(pool), budget, deadline);
    writer.headroom = request_headroom(metadata);
    writer.encode(value, format)?;
    let len = writer.len as usize;
    Ok((len, writer.finish_staged(reclaimer)?))
}

pub(super) fn encode_callback(
    value: &impl Serialize,
    format: PayloadFormat,
    pool: &Arc<Staging>,
    reclaimer: &Reclaimer,
    budget: &Arc<Semaphore>,
    deadline: Instant,
) -> Result<WholeBody> {
    let mut writer = Writer::new(Some(pool), budget, deadline);
    writer.next_prefix = usize::MAX;
    writer.encode(value, format)?;
    writer.finish_whole(reclaimer)
}

struct Writer<'a> {
    pool: Option<&'a Arc<Staging>>,
    // Reconsider a missed prefix once serialization reaches another size class.
    next_prefix: usize,
    headroom: usize,
    inline: Vec<u8>,
    shared: Option<Buffer>,
    // Both representations have full blocks followed by at most one short tail.
    // If staging fills, the completed shared blocks become FIFO byte owners.
    registered: Vec<Buffer>,
    len: u64,
    chunks: Vec<Vec<u8>>,
    budget: &'a Arc<Semaphore>,
    permit: Option<OwnedSemaphorePermit>,
    deadline: Instant,
    // Wire codecs preserve writer diagnostics as strings. Keep the RPC category
    // here so capacity failures reach callers as Overloaded or ConnectionClosed.
    refusal: Option<ErrorKind>,
}

impl Write for Writer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() as u64 > MAX_BODY_BYTES.min(usize::MAX as u64) - self.len {
            self.refusal = Some(ErrorKind::SerializeFailed);
            return Err(io::Error::other("serialized request exceeds 4 GiB"));
        }
        let end = self.len + bytes.len() as u64;
        if end > BODY_CHUNK_SIZE as u64 {
            self.reserve_chunks(end.div_ceil(BODY_CHUNK_SIZE as u64) as usize)?;
            self.append_chunks(bytes)?;
            self.len = end;
            return Ok(());
        }
        self.len = end;
        if let Some(buffer) = &mut self.shared
            && self.inline.is_empty()
            && bytes.len() <= buffer.capacity() - buffer.len()
        {
            return buffer.extend_from_slice(bytes);
        }
        let end = end as usize;
        if end >= self.next_prefix
            && let Some(pool) = self.pool
        {
            return self.append_shared(pool, end, bytes);
        }
        self.append_inline(bytes);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> Writer<'a> {
    fn new(pool: Option<&'a Arc<Staging>>, budget: &'a Arc<Semaphore>, deadline: Instant) -> Self {
        Self {
            pool,
            next_prefix: SHARE_AT,
            headroom: HEADROOM,
            inline: Vec::new(),
            shared: None,
            registered: Vec::new(),
            len: 0,
            chunks: Vec::new(),
            budget,
            permit: None,
            deadline,
            refusal: None,
        }
    }

    fn encode(&mut self, value: &impl Serialize, format: PayloadFormat) -> Result<()> {
        if Instant::now() >= self.deadline {
            return Err(ErrorKind::Timeout.into());
        }
        let staging = self.pool;
        let allow_prefix = self.next_prefix != usize::MAX;
        let result = value.encode_patchable(format, self);
        if let Some(refusal) = self.refusal.take() {
            return Err(refusal.into());
        }
        result?;
        if Instant::now() >= self.deadline {
            return Err(ErrorKind::Timeout.into());
        }
        if self.len >= SHARE_AT as u64
            && let Some(staging) = staging
        {
            let len = self.len as usize;
            if len > BODY_CHUNK_SIZE {
                if self.pool.is_none() {
                    staging.warm(BODY_CHUNK_SIZE, len.div_ceil(BODY_CHUNK_SIZE));
                }
            } else if allow_prefix && self.shared.is_none() {
                staging.warm(prefix_size(len, self.headroom), 1);
            }
        }
        Ok(())
    }

    // A single Serde write can span the entire body. Check at growth boundaries
    // as well as before/after user serialization, without reading the clock per byte.
    fn check_growth(&mut self) -> io::Result<()> {
        if Instant::now() >= self.deadline {
            self.refusal = Some(ErrorKind::Timeout);
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "IPC encoding deadline expired",
            ));
        }
        Ok(())
    }

    // Charge the full allocation before growing storage, including the first
    // block when crossing from the inline or shared representation.
    fn reserve_chunks(&mut self, chunks: usize) -> io::Result<()> {
        let held = self
            .permit
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits);
        if chunks > held {
            self.check_growth()?;
            let extra = self
                .budget
                .clone()
                .try_acquire_many_owned((chunks - held) as u32)
                .map_err(|error| {
                    self.refusal = Some(match error {
                        TryAcquireError::Closed => ErrorKind::ConnectionClosed,
                        TryAcquireError::NoPermits => ErrorKind::Overloaded,
                    });
                    io::Error::other(error)
                })?;
            match &mut self.permit {
                Some(permit) => permit.merge(extra),
                None => self.permit = Some(extra),
            }
        }
        Ok(())
    }

    fn append_inline(&mut self, bytes: &[u8]) {
        let capacity = self.inline.capacity();
        if capacity == 0 && !bytes.is_empty() {
            self.inline = RingBody::take_spare();
        } else if capacity > BODY_CHUNK_SIZE / 2 && bytes.len() > capacity - self.inline.len() {
            // Doubling here would retain an oversized allocation as the first
            // FIFO block, whose charge covers exactly BODY_CHUNK_SIZE.
            self.inline
                .reserve_exact(BODY_CHUNK_SIZE - self.inline.len());
        }
        self.inline.extend_from_slice(bytes);
    }

    fn append_chunks(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        if let Some(pool) = self.pool {
            while !bytes.is_empty() {
                if self
                    .registered
                    .last()
                    .is_none_or(|last| last.len() == BODY_CHUNK_SIZE)
                {
                    self.check_growth()?;
                    let Some(mut block) = pool.ready(BODY_CHUNK_SIZE) else {
                        // Keep completed blocks writable until serde has filled
                        // any open container headers. They move into the FIFO
                        // by ownership when encoding finishes.
                        self.pool = None;
                        break;
                    };
                    block.set_len(0);
                    if self.registered.is_empty() {
                        if let Some(prefix) = self.shared.take() {
                            block.extend_from_slice(&prefix[self.headroom..])?;
                        }
                        block.extend_from_slice(&self.inline)?;
                        self.inline.clear();
                    }
                    self.registered.push(block);
                }
                let block = self.registered.last_mut().expect("allocated body block");
                let take = (BODY_CHUNK_SIZE - block.len()).min(bytes.len());
                block.extend_from_slice(&bytes[..take])?;
                bytes = &bytes[take..];
            }
            if bytes.is_empty() {
                return Ok(());
            }
        }
        if let Some(shared) = self.shared.take() {
            self.check_growth()?;
            let mut first = Vec::with_capacity(BODY_CHUNK_SIZE);
            first.extend_from_slice(&shared[self.headroom..]);
            first.append(&mut self.inline);
            self.inline = first;
        }
        while !bytes.is_empty() {
            if self.inline.capacity() < BODY_CHUNK_SIZE {
                self.check_growth()?;
                self.inline
                    .reserve_exact(BODY_CHUNK_SIZE - self.inline.len());
            }
            let take = bytes.len().min(BODY_CHUNK_SIZE - self.inline.len());
            self.inline.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.inline.len() == BODY_CHUNK_SIZE {
                self.chunks.push(std::mem::take(&mut self.inline));
            }
        }
        Ok(())
    }

    fn finish_staged(mut self, reclaimer: &Reclaimer) -> Result<RequestBody> {
        if let Some(prefix) = self.shared.take() {
            let grant = WriteGrant::new(vec![prefix]).map_err(|(error, _)| invalid(error))?;
            return Ok(RequestBody::SharedPrefix {
                grant: reclaimer.track(grant),
                tail: self.inline,
            });
        }
        self.finish_whole(reclaimer).map(RequestBody::Whole)
    }

    fn finish_whole(self, reclaimer: &Reclaimer) -> Result<WholeBody> {
        if self.pool.is_some() && !self.registered.is_empty() {
            let grant = WriteGrant::new(self.registered).map_err(|(error, _)| invalid(error))?;
            return Ok(WholeBody::SharedBlocks(reclaimer.track(grant)));
        }
        Ok(WholeBody::Ring(self.finish_body()))
    }

    fn finish_body(mut self) -> RingBody {
        let Some(permit) = self.permit else {
            return RingBody::Inline(self.inline);
        };
        if !self.inline.is_empty() {
            self.chunks.push(self.inline);
        }
        RingBody::Segmented {
            payload: Payload::from_segments(
                self.registered
                    .into_iter()
                    .map(Bytes::from_owner)
                    .chain(self.chunks.into_iter().map(Bytes::from))
                    .collect(),
            ),
            permit,
        }
    }

    fn append_shared(&mut self, pool: &Arc<Staging>, end: usize, bytes: &[u8]) -> io::Result<()> {
        // The allocation contains the prefix, then inline holds any short
        // suffix. Once the suffix grows past its limit, promote both together.
        let size = prefix_size(end, self.headroom);
        if self
            .shared
            .as_ref()
            .is_none_or(|buffer| buffer.capacity() < size)
        {
            self.check_growth()?;
            let old = self.shared.take();
            let allocation = pool.ready(size);
            match allocation {
                Some(mut next) => {
                    next.set_len(self.headroom);
                    if let Some(buffer) = old {
                        next.extend_from_slice(&buffer[self.headroom..])?;
                    }
                    next.extend_from_slice(&self.inline)?;
                    self.inline.clear();
                    self.shared = Some(next);
                }
                None => {
                    // A later size class (especially a full 4 MiB block)
                    // may already be warm even if this prefix class is empty.
                    let capacity = BufferPool::allocation_capacity(size)?;
                    self.next_prefix = capacity - self.headroom
                        + 1
                        + if capacity >= MIN_SPLIT {
                            tail_limit(self.headroom)
                        } else {
                            0
                        };
                    if let Some(buffer) = old {
                        let mut prefix = Vec::with_capacity(end);
                        prefix.extend_from_slice(&buffer[self.headroom..]);
                        prefix.append(&mut self.inline);
                        self.inline = prefix;
                    }
                    self.append_inline(bytes);
                    return Ok(());
                }
            }
        }
        let buffer = self.shared.as_mut().expect("allocated shared buffer");
        let take = (buffer.capacity() - buffer.len()).min(bytes.len());
        buffer.extend_from_slice(&bytes[..take])?;
        self.inline.extend_from_slice(&bytes[take..]);
        Ok(())
    }
}

fn prefix_size(len: usize, headroom: usize) -> usize {
    let required = len + headroom;
    if required > MIN_SPLIT {
        required - tail_limit(headroom)
    } else {
        required
    }
}

impl ruapc_wire::PatchablePayload for Writer<'_> {
    fn position(&self) -> usize {
        // write_all enforces both the wire and the local address-space limit.
        self.len as usize
    }

    fn chunk_mut_at(&mut self, offset: usize) -> Option<&mut [u8]> {
        if self.len <= BODY_CHUNK_SIZE as u64 {
            let prefix = self
                .shared
                .as_mut()
                .map_or(&mut [][..], |b| &mut b[self.headroom..]);
            return if offset < prefix.len() {
                Some(&mut prefix[offset..])
            } else {
                self.inline.get_mut(offset - prefix.len()..)
            };
        }
        let block = offset / BODY_CHUNK_SIZE;
        let rest = offset % BODY_CHUNK_SIZE;
        if block < self.registered.len() {
            return self.registered[block].get_mut(rest..);
        }
        let heap_block = block - self.registered.len();
        if heap_block == self.chunks.len() {
            self.inline.get_mut(rest..)
        } else {
            self.chunks.get_mut(heap_block)?.get_mut(rest..)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruapc_bufpool::managed::ArenaServer;
    use std::{os::unix::net::UnixStream, thread, time::Duration};

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    fn pair(bytes: usize) -> (Arc<BufferPool>, Arc<Staging>, Arc<ArenaServer>) {
        let (client, daemon) = UnixStream::pair().unwrap();
        let pool = BufferPool::managed(client, bytes);
        let server = ArenaServer::new(Vec::new());
        let worker = server.clone();
        thread::spawn(move || worker.serve(daemon).unwrap());
        let staging = Staging::new(pool.clone());
        (pool, staging, server)
    }

    #[tokio::test]
    async fn cold_staging_never_blocks_the_request_or_its_runtime() {
        use ruapc_bufpool::managed::ArenaBudget;
        use rustix::net::{RecvFlags, recv};

        let (client, peer) = UnixStream::pair().unwrap();
        let limit = 16 << 20;
        let (app, backing) = BufferPool::managed_with_staging(client, 0, limit);
        let staging = Staging::new(backing);
        let arenas = ArenaServer::new(vec![]);
        let (growth_started, pending) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let server = arenas.clone();
        let worker = thread::spawn(move || {
            peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let (_, bytes) = recv(&peer, &mut [0_u8; 1], RecvFlags::PEEK).unwrap();
            assert_eq!(bytes, 1);
            growth_started.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(5))
                .expect("runtime blocked on staging");
            peer.set_read_timeout(None).unwrap();
            server
                .serve_with_staging(peer, ArenaBudget::new(limit))
                .unwrap();
        });

        let value = "x".repeat(BODY_CHUNK_SIZE + 16);
        let budget = Arc::new(Semaphore::new(2));
        let reclaimer = Reclaimer::new();
        let format = PayloadFormat::MessagePack;
        let encode = || {
            super::encode(
                &value,
                format,
                &Default::default(),
                &staging,
                &reclaimer,
                &budget,
                deadline(),
            )
            .unwrap()
        };
        // The first and concurrent submissions fall back while registration is held.
        assert!(matches!(encode().1, RequestBody::Whole(WholeBody::Ring(_))));
        pending.await.unwrap();
        assert!(matches!(encode().1, RequestBody::Whole(WholeBody::Ring(_))));
        tokio::time::sleep(Duration::from_millis(1)).await;
        release.send(()).unwrap();
        staging.wait_for_maintenance().await;
        assert_eq!(budget.available_permits(), 2);
        let (_, RequestBody::Whole(WholeBody::SharedBlocks(grant))) = encode() else {
            panic!("warm submission must use registered blocks")
        };
        let blocks = arenas.claim(grant.regions()).unwrap();
        assert_eq!(
            ruapc_wire::deserialize_payload_segments::<String>(&blocks, format).unwrap(),
            value
        );
        drop((blocks, grant, staging, app));
        worker.join().unwrap();
    }

    fn submission() -> Submission {
        Submission {
            service_level: 0,
            traffic_class: 0,
            metadata: Default::default(),
            id: 1,
            connect_by: 0,
            parent_deadline: None,
            shared: None,
            memory: None,
        }
    }

    #[tokio::test]
    async fn request_and_callback_reuse_storage_without_borrowing_it_across_serde() {
        use crate::managed::{
            protocol::{Control, Descriptor, Op},
            stream::test_sender,
        };
        use ruapc_wire::ipc;

        struct Nested;
        impl Serialize for Nested {
            fn serialize<S: serde::Serializer>(
                &self,
                s: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                // The outer tuple has already written its opening delimiter.
                let budget = Arc::new(Semaphore::new(0));
                let mut inner = Writer::new(None, &budget, deadline());
                inner.encode(&"inner", PayloadFormat::Json).unwrap();
                assert_eq!(inner.inline, br#""inner""#);
                s.serialize_u8(7)
            }
        }

        let (tx, _stream, _socket, mut reader) = test_sender();
        let (_backing, pool, _server) = pair(4 << 20);
        let reclaimer = Reclaimer::new();
        let budget = tx.body_budget();
        let value = "request".repeat(33);
        let format = PayloadFormat::MessagePack;
        let (_, body) = encode(
            &value,
            format,
            &Default::default(),
            &pool,
            &reclaimer,
            budget,
            deadline(),
        )
        .unwrap();
        let mut request = submission();
        let (RingBody::Inline(bytes), None) = body.attach(&mut request) else {
            panic!("expected inline request")
        };
        let ptr = bytes.as_ptr();
        let control = Op(Descriptor::Submit {
            template: 1,
            request,
        });
        assert!(
            tx.try_encoded(control, RingBody::Inline(bytes), deadline())
                .unwrap()
                .is_none()
        );

        let reply = encode_callback(
            &("reply", Nested),
            PayloadFormat::Json,
            &pool,
            &reclaimer,
            budget,
            deadline(),
        )
        .unwrap();
        let WholeBody::Ring(RingBody::Inline(bytes)) = reply else {
            panic!("expected inline reply")
        };
        assert_eq!(bytes.as_ptr(), ptr);
        assert_eq!(bytes, br#"["reply",7]"#);
        let mut buf = bytes::BytesMut::new();
        reader.read(&mut buf, usize::MAX).unwrap();
        let (_, body) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
        assert_eq!(
            ruapc_wire::deserialize_payload::<String>(&body, format).unwrap(),
            value
        );
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn small_calls_skip_growth_and_large_calls_expose_only_the_encoded_body() {
        let (backing, pool, server) = pair(4 << 20);
        for format in [PayloadFormat::Json, PayloadFormat::MessagePack] {
            for size in [12, 64, SHARE_AT, MIN_SPLIT, 1 << 20] {
                let value = "q".repeat(size);
                let expected = crate::managed::protocol::payload(&value, format).unwrap();
                if size >= SHARE_AT {
                    drop(
                        backing
                            .allocate(prefix_size(expected.len(), HEADROOM))
                            .unwrap(),
                    );
                }
                let budget = Arc::new(Semaphore::new(0));
                let (len, body) = encode(
                    &value,
                    format,
                    &Default::default(),
                    &pool,
                    &Reclaimer::new(),
                    &budget,
                    deadline(),
                )
                .unwrap();
                let mut request = submission();
                let (data, grant) = body.attach(&mut request);
                let RingBody::Inline(tail) = data else {
                    panic!("expected inline tail")
                };
                assert_eq!(len, expected.len());
                assert_eq!(
                    crate::managed::protocol::request_len(
                        request.shared.as_ref().map(|r| (r, &request.metadata)),
                        &[],
                        tail.len()
                    )
                    .unwrap(),
                    len
                );
                assert!(request.memory.is_none());
                if size < SHARE_AT {
                    assert!(grant.is_none());
                    assert_eq!(tail.as_slice(), expected);
                    continue;
                }
                let grant = grant.unwrap();
                let region = request.shared.unwrap();
                assert_eq!(grant.regions(), &[region]);
                let view = server.claim(&[region]).unwrap();
                let body = &view[0][HEADROOM..];
                assert_eq!(body, &expected[..body.len()]);
                assert_eq!(tail.as_slice(), &expected[body.len()..]);
                if size >= MIN_SPLIT {
                    assert_eq!(view[0].len(), size);
                    assert!(tail.len() <= tail_limit(HEADROOM));
                } else {
                    assert!(tail.is_empty());
                }
            }
        }
    }

    #[tokio::test]
    async fn full_metadata_preserves_slab_boundaries_and_split_bytes_on_the_ring() {
        use crate::managed::{
            protocol::{Control, Descriptor, Op, request_len},
            stream::test_sender,
        };
        let (tx, _stream, _socket, mut reader) = test_sender();
        let (backing, pool, server) = pair(16 << 20);
        let format = PayloadFormat::MessagePack;
        for size in [SHARE_AT, MIN_SPLIT, 1 << 20, BODY_CHUNK_SIZE - 5] {
            let mut request = submission();
            request.metadata = crate::managed::full_metadata();
            let prefix = request_headroom(&request.metadata);
            let value = "x".repeat(size);
            let expected = crate::managed::protocol::payload(&value, format).unwrap();
            let want = prefix_size(expected.len(), HEADROOM);
            let reserve = prefix_size(expected.len(), prefix);
            assert_eq!(
                BufferPool::allocation_capacity(reserve).unwrap(),
                BufferPool::allocation_capacity(want).unwrap()
            );
            drop(backing.allocate(reserve).unwrap());
            let (len, body) = encode(
                &value,
                format,
                &request.metadata,
                &pool,
                &Reclaimer::new(),
                tx.body_budget(),
                deadline(),
            )
            .unwrap();
            let (data, grant) = body.attach(&mut request);
            let grant = grant.unwrap();
            let control = Op(Descriptor::Submit {
                template: 42,
                request,
            });
            assert!(tx.try_encoded(control, data, deadline()).unwrap().is_none());
            let mut input = bytes::BytesMut::new();
            reader.read(&mut input, usize::MAX).unwrap();
            let (Op(Descriptor::Submit { request, .. }), tail) =
                ruapc_wire::ipc::decode_frame::<Control>(&mut input)
                    .unwrap()
                    .unwrap()
            else {
                panic!("expected a submission")
            };
            let region = request.shared.unwrap();
            assert_eq!(
                request_len(Some((&region, &request.metadata)), &[], tail.len()).unwrap(),
                len
            );
            assert_eq!(len, expected.len());
            assert_eq!(grant.regions(), &[region]);
            let view = server.claim(&[region]).unwrap();
            let body = &view[0][prefix..];
            assert_eq!(body, &expected[..body.len()]);
            assert_eq!(tail, &expected[body.len()..]);
            if size >= MIN_SPLIT {
                assert!(tail.len() > 4096);
            } else {
                assert!(tail.is_empty());
            }
            assert!(input.is_empty());
        }
    }

    #[tokio::test]
    async fn shared_vector_is_descriptor_only_and_partial_staging_exhaustion_keeps_every_byte() {
        let block = BODY_CHUNK_SIZE;
        let bytes: Vec<_> = (0..2 * block + 19).map(|i| (i % 251) as u8).collect();
        for (capacity, warm, prefix) in [
            (32 << 20, 16 << 20, 0),
            (4 << 20, block, 0),
            (32 << 20, 16 << 20, MIN_SPLIT),
            (8 << 20, block, MIN_SPLIT),
            (4 << 20, 0, MIN_SPLIT),
        ] {
            let expect_shared = warm >= 3 * block;
            let (backing, pool, server) = pair(capacity);
            if warm != 0 {
                drop(backing.allocate(warm).unwrap());
            }
            let budget = Arc::new(Semaphore::new(3));
            let mut writer = Writer::new(Some(&pool), &budget, deadline());
            let mut request = submission();
            if prefix != 0 {
                // Exhaust staging before or after transferring a split prefix
                // and its inline tail into the first body block.
                drop(backing.allocate(prefix).unwrap());
                request.metadata = crate::managed::full_metadata();
                writer.headroom = request_headroom(&request.metadata);
                writer.write_all(&bytes[..prefix]).unwrap();
                assert!(writer.shared.is_some());
                assert_eq!(writer.inline.len(), writer.headroom);
            }
            let spare = writer.inline.capacity();
            writer.write_all(&bytes[prefix..]).unwrap();
            if expect_shared {
                assert!(writer.inline.is_empty());
                assert_eq!(writer.inline.capacity(), spare);
            }
            let body = writer.finish_staged(&Reclaimer::new()).unwrap();
            // A serialized body and application attachment metadata coexist.
            request.memory = Some(Box::new(ruapc_wire::ipc::Memory {
                charge: 11,
                ..Default::default()
            }));
            let (data, grant) = body.attach(&mut request);
            let memory = request.memory.unwrap();
            assert_eq!(memory.charge, 11);
            assert!(request.shared.is_none());
            if expect_shared {
                assert!(matches!(data, RingBody::Inline(ref tail) if tail.is_empty()));
                let grant = grant.unwrap();
                let regions = memory.body;
                assert_eq!(grant.regions(), regions);
                assert_eq!(
                    crate::managed::protocol::request_len(None, &regions, 0).unwrap(),
                    bytes.len()
                );
                let claim = server.claim(&regions).unwrap();
                assert_eq!(regions.len(), 3);
                drop(grant);
                for (buffer, expected) in claim.iter().zip(bytes.chunks(block)) {
                    assert_eq!(buffer.as_slice(), expected);
                }
                drop(claim);
                assert!(server.claim(&regions).is_err());
            } else {
                assert!(grant.is_none());
                assert!(memory.body.is_empty());
                let RingBody::Segmented { payload, permit } = data else {
                    panic!("partial staging must fall back to the extended ring");
                };
                assert_eq!(payload.len(), bytes.len());
                assert!(payload.segments().eq(bytes.chunks(block)));
                assert_eq!(permit.num_permits(), 3);
            }
            assert_eq!(budget.available_permits(), 3);
        }
    }

    #[test]
    fn incremental_growth_and_exhaustion_preserve_prefix_and_tail_in_order() {
        let (backing, pool, _) = pair(1 << 20);
        let budget = Arc::new(Semaphore::new(0));
        let mut writer = Writer::new(Some(&pool), &budget, deadline());
        let mut expected = Vec::new();
        for (index, n) in [17, MIN_SPLIT, 11, tail_limit(HEADROOM), 42]
            .into_iter()
            .enumerate()
        {
            let data = vec![index as u8; n];
            expected.extend_from_slice(&data);
            if index == 1 {
                drop(backing.allocate(MIN_SPLIT).unwrap());
            }
            writer.write_all(&data).unwrap();
            if index == 0 {
                assert_eq!(backing.allocated_memory(), 0);
            }
            if index == 2 {
                assert_eq!(writer.shared.as_ref().unwrap().len(), MIN_SPLIT);
                assert!(!writer.inline.is_empty());
            }
        }
        // A new 1 MiB allocation cannot fit beside the current shared slot.
        assert!(writer.shared.is_none());
        assert_eq!(writer.inline, expected);
    }

    #[tokio::test]
    async fn patching_a_split_container_count_survives_staging_fallback() {
        #[derive(Serialize, serde::Deserialize, Debug, PartialEq)]
        struct Flat {
            #[serde(flatten)]
            fields: std::collections::BTreeMap<String, u8>,
        }
        let value = (
            "x".repeat(BODY_CHUNK_SIZE - 9),
            Flat {
                fields: std::collections::BTreeMap::from([("ok".into(), 9)]),
            },
        );
        for (capacity, shared) in [(4 << 20, false), (16 << 20, true)] {
            let (backing, pool, server) = pair(capacity);
            drop(backing.allocate(capacity.min(16 << 20)).unwrap());
            let budget = Arc::new(Semaphore::new(2));
            let format = PayloadFormat::MessagePack;
            let body = encode_callback(
                &value,
                format,
                &pool,
                &Reclaimer::new(),
                &budget,
                deadline(),
            )
            .unwrap();
            assert_eq!(matches!(body, WholeBody::SharedBlocks(_)), shared);
            let decoded = match body {
                WholeBody::SharedBlocks(grant) => {
                    let claim = server.claim(grant.regions()).unwrap();
                    ruapc_wire::deserialize_payload_segments(&claim, format).unwrap()
                }
                WholeBody::Ring(RingBody::Segmented { payload, .. }) => {
                    ruapc_wire::deserialize_payload_segments(&payload.into_segments(), format)
                        .unwrap()
                }
                _ => panic!("expected a multi-block reply"),
            };
            assert_eq!(value, decoded);
        }
    }

    #[test]
    fn expiry_stops_heap_and_registered_body_growth_and_releases_credit() {
        let (backing, pool, _server) = pair(16 << 20);
        drop(backing.allocate(16 << 20).unwrap());
        let block = vec![0x61; BODY_CHUNK_SIZE];
        for staging in [None, Some(&pool)] {
            let budget = Arc::new(Semaphore::new(3));
            let mut writer = Writer::new(staging, &budget, deadline());
            writer.write_all(&block).unwrap();
            writer.write_all(&block).unwrap();
            assert_eq!(budget.available_permits(), 1);
            // A large write can admit many blocks before growing the first.
            // Even with the next permit in hand, the allocation loop must stop.
            writer.reserve_chunks(3).unwrap();
            writer.deadline = Instant::now();
            let error = writer.write_all(&block).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            assert_eq!(writer.refusal, Some(ErrorKind::Timeout));
            assert_eq!(writer.len, (BODY_CHUNK_SIZE * 2) as u64);
            assert_eq!(writer.chunks.len() + writer.registered.len(), 2);
            assert_eq!(budget.available_permits(), 0);
            drop(writer);
            assert_eq!(budget.available_permits(), 3);
        }
    }

    #[test]
    fn a_cold_prefix_grows_within_the_first_ring_block_charge() {
        let budget = Arc::new(Semaphore::new(2));
        let mut writer = Writer::new(None, &budget, deadline());
        writer.write_all(&vec![1; 3 << 20]).unwrap();
        writer.write_all(&vec![2; 512 << 10]).unwrap();
        assert!(writer.inline.capacity() <= BODY_CHUNK_SIZE);
        writer.write_all(&vec![3; 1 << 20]).unwrap();
        assert_eq!(writer.chunks[0].capacity(), BODY_CHUNK_SIZE);
        assert_eq!(budget.available_permits(), 0);
    }

    #[test]
    fn growing_segmented_body_charges_before_each_growth_and_transfers_its_permit() {
        let (backing, pool, _server) = pair(2 << 20);
        drop(backing.allocate(MIN_SPLIT).unwrap());
        let budget = Arc::new(Semaphore::new(3));
        let block = vec![0x5a; BODY_CHUNK_SIZE];
        let mut writer = Writer::new(Some(&pool), &budget, deadline());
        // First keep a prefix in the mapped pool, then exhaust it and continue
        // in ordinary memory. Neither path needs segmented body credit yet.
        writer.write_all(&block[..MIN_SPLIT]).unwrap();
        assert!(writer.shared.is_some());
        writer.write_all(&block[MIN_SPLIT..]).unwrap();
        assert!(writer.shared.is_none());
        assert_eq!(budget.available_permits(), 3);
        writer.write_all(b"b").unwrap();
        assert_eq!(budget.available_permits(), 1);
        writer.write_all(&block[1..]).unwrap();
        assert_eq!(budget.available_permits(), 1);
        writer.write_all(b"c").unwrap();
        assert_eq!(budget.available_permits(), 0);
        let RingBody::Segmented { payload, permit } = writer.finish_body() else {
            panic!("expected segmented body");
        };
        assert_eq!(permit.num_permits(), 3);
        let mut parts = payload.segments();
        assert_eq!(parts.next().unwrap(), &block[..]);
        let second = parts.next().unwrap();
        assert_eq!(second[0], b'b');
        assert_eq!(&second[1..], &block[1..]);
        assert_eq!(parts.next(), Some(b"c".as_slice()));
        assert!(parts.next().is_none());
        drop(permit);
        assert_eq!(budget.available_permits(), 3);
    }

    #[tokio::test]
    async fn encoding_refuses_storage_before_growth_with_either_codec() {
        let (_backing, pool, _server) = pair(8 << 20);
        let budget = Arc::new(Semaphore::new(1));
        let value = "x".repeat(BODY_CHUNK_SIZE);
        for format in [PayloadFormat::MessagePack, PayloadFormat::Json] {
            let err = encode(
                &value,
                format,
                &Default::default(),
                &pool,
                &Reclaimer::new(),
                &budget,
                deadline(),
            )
            .err()
            .unwrap();
            assert_eq!(err.kind, ErrorKind::Overloaded);
            let err = encode_callback(
                &value,
                format,
                &pool,
                &Reclaimer::new(),
                &budget,
                deadline(),
            )
            .err()
            .unwrap();
            assert_eq!(err.kind, ErrorKind::Overloaded);
            assert_eq!(budget.available_permits(), 1);
        }

        // Serialization can also fail on a later write after earlier blocks
        // were admitted. The writer has not grown into the refused block.
        let budget = Arc::new(Semaphore::new(2));
        let mut writer = Writer::new(None, &budget, deadline());
        writer.write_all(value.as_bytes()).unwrap();
        writer.write_all(value.as_bytes()).unwrap();
        assert_eq!(budget.available_permits(), 0);
        assert!(writer.write_all(b"!").is_err());
        assert!(writer.inline.is_empty());
        assert_eq!(writer.chunks.len(), 2);
        drop(writer);
        assert_eq!(budget.available_permits(), 2);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn last_permitted_byte_completes_the_body_and_one_more_is_refused() {
        let budget = Arc::new(Semaphore::new(1024));
        let mut writer = Writer::new(None, &budget, deadline());
        // Omit the settled prefix, which the final append never touches.
        // The live 4 GiB integration also verifies the complete payload.
        writer.inline = vec![0; BODY_CHUNK_SIZE - 1];
        writer.len = MAX_BODY_BYTES - 1;
        writer.permit = Some(budget.clone().try_acquire_many_owned(1024).unwrap());
        writer.write_all(b"x").unwrap();
        assert!(writer.write_all(b"y").is_err());
        assert_eq!(writer.len, MAX_BODY_BYTES);
        assert_eq!(writer.chunks.last().unwrap().len(), BODY_CHUNK_SIZE);
        drop(writer);
        assert_eq!(budget.available_permits(), 1024);
    }

    #[tokio::test]
    async fn cancellation_seals_immediately_but_cannot_recycle_a_claimed_payload() {
        let (backing, pool, server) = pair(1 << 20);
        drop(backing.allocate(1 << 20).unwrap());
        let (_, body) = encode(
            &"x".repeat(512 << 10),
            PayloadFormat::MessagePack,
            &Default::default(),
            &pool,
            &Reclaimer::new(),
            &Arc::new(Semaphore::new(0)),
            deadline(),
        )
        .unwrap();
        let RequestBody::SharedPrefix { grant, .. } = body else {
            panic!("expected a granted prefix")
        };
        let region = grant.regions()[0];
        let claim = server.claim(&[region]).unwrap();
        drop(grant);
        assert!(backing.allocate(1 << 20).is_err());
        drop(claim);
        assert!(server.claim(&[region]).is_err());
        let recovered =
            tokio::time::timeout(Duration::from_secs(3), backing.async_allocate(1 << 20))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(recovered.managed_region().unwrap().offset, region.offset);
    }
}
