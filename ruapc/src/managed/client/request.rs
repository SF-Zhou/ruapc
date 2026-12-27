//! Serialize once. A small request stays inline. For a larger request the
//! serializer writes into the client's mapped, daemon-registered allocation.
//! On pool pressure continue in ordinary IPC storage without replaying serde.
use std::{
    io::{self, Write},
    sync::Arc,
};

use bytes::Bytes;
use ruapc_bufpool::managed::WriteGrant;
use ruapc_wire::{BODY_CHUNK_SIZE, EncodePayload, MAX_BODY_BYTES};
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use super::Reclaimer;
use crate::{
    Buffer, BufferPool, ErrorKind, Payload, PayloadFormat, Result,
    managed::{
        Grant,
        protocol::{HEADROOM, MAX_TAIL, MIN_SPLIT, SHARE_AT, invalid},
    },
};

pub(in crate::managed) enum EncodedBody {
    Inline(Bytes),
    Segmented {
        payload: Payload,
        permit: OwnedSemaphorePermit,
    },
}

impl EncodedBody {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Segmented { payload, .. } => payload.len(),
        }
    }
}

pub(super) fn encode(
    value: &impl Serialize,
    format: PayloadFormat,
    pool: &Arc<BufferPool>,
    reclaimer: &Reclaimer,
    budget: &Arc<Semaphore>,
) -> Result<(EncodedBody, Option<Grant>)> {
    let mut writer = Writer::new(Some(pool), budget);
    writer.encode(value, format)?;
    let grant = match writer.shared.take() {
        Some(buffer) => {
            let grant = WriteGrant::new(vec![buffer]).map_err(|(error, _)| invalid(error))?;
            Some(reclaimer.track(grant))
        }
        None => None,
    };
    Ok((writer.finish_body(), grant))
}

pub(in crate::managed) fn callback_body(
    value: &impl Serialize,
    format: PayloadFormat,
    budget: &Arc<Semaphore>,
) -> Result<EncodedBody> {
    let mut writer = Writer::new(None, budget);
    writer.encode(value, format)?;
    Ok(writer.finish_body())
}

struct Writer<'a> {
    pool: Option<&'a Arc<BufferPool>>,
    inline: Vec<u8>,
    shared: Option<Buffer>,
    // Full 4 MiB blocks. Once the body crosses this threshold, inline is the
    // final partial block and the smaller shared staging allocation is released.
    len: u64,
    chunks: Vec<Vec<u8>>,
    budget: &'a Arc<Semaphore>,
    permit: Option<OwnedSemaphorePermit>,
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
        if end >= SHARE_AT
            && let Some(pool) = self.pool
        {
            return self.append_shared(pool, end, bytes);
        }
        self.inline.extend_from_slice(bytes);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> Writer<'a> {
    fn new(pool: Option<&'a Arc<BufferPool>>, budget: &'a Arc<Semaphore>) -> Self {
        Self {
            pool,
            inline: Vec::with_capacity(if pool.is_some() { 64 } else { 0 }),
            shared: None,
            len: 0,
            chunks: Vec::new(),
            budget,
            permit: None,
            refusal: None,
        }
    }

    fn encode(&mut self, value: &impl Serialize, format: PayloadFormat) -> Result<()> {
        let result = value.encode_patchable(format, self);
        if let Some(refusal) = self.refusal.take() {
            return Err(refusal.into());
        }
        Ok(result?)
    }

    // Charge the full allocation before growing storage, including the first
    // block when crossing from the inline or shared representation.
    fn reserve_chunks(&mut self, chunks: usize) -> io::Result<()> {
        let held = self
            .permit
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits);
        if chunks > held {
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

    fn append_chunks(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        if let Some(shared) = self.shared.take() {
            let mut first = Vec::with_capacity(BODY_CHUNK_SIZE);
            first.extend_from_slice(&shared[HEADROOM..]);
            first.append(&mut self.inline);
            self.inline = first;
        }
        while !bytes.is_empty() {
            self.inline
                .reserve_exact(BODY_CHUNK_SIZE - self.inline.len());
            let take = bytes.len().min(BODY_CHUNK_SIZE - self.inline.len());
            self.inline.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.inline.len() == BODY_CHUNK_SIZE {
                self.chunks.push(std::mem::take(&mut self.inline));
            }
        }
        Ok(())
    }

    fn finish_body(mut self) -> EncodedBody {
        let Some(permit) = self.permit else {
            return EncodedBody::Inline(Bytes::from(self.inline));
        };
        if !self.inline.is_empty() {
            self.chunks.push(self.inline);
        }
        EncodedBody::Segmented {
            payload: Payload::from_segments(self.chunks.into_iter().map(Bytes::from).collect()),
            permit,
        }
    }

    fn append_shared(
        &mut self,
        pool: &Arc<BufferPool>,
        end: usize,
        bytes: &[u8],
    ) -> io::Result<()> {
        // The allocation contains the prefix, then inline holds any short
        // suffix. Once the suffix grows past MAX_TAIL, promote both together.
        let required = end + HEADROOM;
        let size = if required > MIN_SPLIT {
            required - MAX_TAIL
        } else {
            required
        };
        if self
            .shared
            .as_ref()
            .is_none_or(|buffer| buffer.capacity() < size)
        {
            let old = self.shared.take();
            match pool.allocate(size) {
                Ok(mut next) => {
                    next.set_len(HEADROOM);
                    if let Some(buffer) = old {
                        next.extend_from_slice(&buffer[HEADROOM..])?;
                    }
                    next.extend_from_slice(&self.inline)?;
                    self.inline.clear();
                    self.shared = Some(next);
                }
                Err(_) => {
                    // Avoid retrying registration for each serializer write.
                    self.pool = None;
                    if let Some(buffer) = old {
                        let mut prefix = Vec::with_capacity(end);
                        prefix.extend_from_slice(&buffer[HEADROOM..]);
                        prefix.append(&mut self.inline);
                        self.inline = prefix;
                    }
                    self.inline.extend_from_slice(bytes);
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
                .map_or(&mut [][..], |b| &mut b[HEADROOM..]);
            return if offset < prefix.len() {
                Some(&mut prefix[offset..])
            } else {
                self.inline.get_mut(offset - prefix.len()..)
            };
        }
        let block = offset / BODY_CHUNK_SIZE;
        let rest = offset % BODY_CHUNK_SIZE;
        if block == self.chunks.len() {
            self.inline.get_mut(rest..)
        } else {
            self.chunks.get_mut(block)?.get_mut(rest..)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruapc_bufpool::managed::ArenaServer;
    use std::{os::unix::net::UnixStream, thread, time::Duration};

    fn pair(bytes: usize) -> (Arc<BufferPool>, Arc<ArenaServer>) {
        let (client, daemon) = UnixStream::pair().unwrap();
        let pool = BufferPool::managed(client, bytes);
        let server = ArenaServer::new(Vec::new());
        let worker = server.clone();
        thread::spawn(move || worker.serve(daemon).unwrap());
        (pool, server)
    }

    #[tokio::test]
    async fn small_calls_skip_growth_and_large_calls_expose_only_the_encoded_body() {
        let (pool, server) = pair(4 << 20);
        for format in [PayloadFormat::Json, PayloadFormat::MessagePack] {
            for size in [12, SHARE_AT, MIN_SPLIT, 1 << 20] {
                let value = "q".repeat(size);
                let expected = crate::managed::protocol::payload(&value, format).unwrap();
                let budget = Arc::new(Semaphore::new(0));
                let (body, grant) =
                    encode(&value, format, &pool, &Reclaimer::new(), &budget).unwrap();
                let EncodedBody::Inline(tail) = body else {
                    panic!("expected inline tail")
                };
                if size < SHARE_AT {
                    assert!(grant.is_none());
                    assert_eq!(tail.as_ref(), expected);
                    continue;
                }
                let grant = grant.unwrap();
                let view = server.claim(grant.regions()).unwrap();
                let body = &view[0][HEADROOM..];
                assert_eq!(body, &expected[..body.len()]);
                assert_eq!(tail.as_ref(), &expected[body.len()..]);
                if size >= MIN_SPLIT {
                    assert_eq!(view[0].len(), size);
                    assert!(tail.len() <= MAX_TAIL);
                } else {
                    assert!(tail.is_empty());
                }
            }
        }
    }

    #[test]
    fn incremental_growth_and_exhaustion_preserve_prefix_and_tail_in_order() {
        let (pool, _) = pair(1 << 20);
        let budget = Arc::new(Semaphore::new(0));
        let mut writer = Writer::new(Some(&pool), &budget);
        let mut expected = Vec::new();
        for (index, n) in [17, MIN_SPLIT, 11, MAX_TAIL, 42].into_iter().enumerate() {
            let data = vec![index as u8; n];
            expected.extend_from_slice(&data);
            writer.write_all(&data).unwrap();
            if index == 0 {
                assert_eq!(pool.allocated_memory(), 0);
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
        let (pool, _server) = pair(4 << 20);
        let budget = Arc::new(Semaphore::new(2));
        let format = PayloadFormat::MessagePack;
        let (body, grant) = encode(&value, format, &pool, &Reclaimer::new(), &budget).unwrap();
        assert!(grant.is_none());
        let EncodedBody::Segmented { payload, .. } = body else {
            panic!("expected ring blocks")
        };
        let decoded =
            ruapc_wire::deserialize_payload_segments(&payload.into_segments(), format).unwrap();
        assert_eq!(value, decoded);
    }

    #[test]
    fn growing_segmented_body_charges_before_each_growth_and_transfers_its_permit() {
        let (pool, _server) = pair(2 << 20);
        let budget = Arc::new(Semaphore::new(3));
        let block = vec![0x5a; BODY_CHUNK_SIZE];
        let mut writer = Writer::new(Some(&pool), &budget);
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
        let EncodedBody::Segmented { payload, permit } = writer.finish_body() else {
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
        let (pool, _server) = pair(8 << 20);
        let budget = Arc::new(Semaphore::new(1));
        let value = "x".repeat(BODY_CHUNK_SIZE);
        for format in [PayloadFormat::MessagePack, PayloadFormat::Json] {
            let err = encode(&value, format, &pool, &Reclaimer::new(), &budget)
                .err()
                .unwrap();
            assert_eq!(err.kind, ErrorKind::Overloaded);
            let err = callback_body(&value, format, &budget).err().unwrap();
            assert_eq!(err.kind, ErrorKind::Overloaded);
            assert_eq!(budget.available_permits(), 1);
        }

        // Serialization can also fail on a later write after earlier blocks
        // were admitted. The writer has not grown into the refused block.
        let budget = Arc::new(Semaphore::new(2));
        let mut writer = Writer::new(None, &budget);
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
        let mut writer = Writer::new(None, &budget);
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
        let (pool, server) = pair(1 << 20);
        let (_, grant) = encode(
            &"x".repeat(512 << 10),
            PayloadFormat::MessagePack,
            &pool,
            &Reclaimer::new(),
            &Arc::new(Semaphore::new(0)),
        )
        .unwrap();
        let grant = grant.unwrap();
        let region = grant.regions()[0];
        let claim = server.claim(&[region]).unwrap();
        drop(grant);
        assert!(pool.allocate(1 << 20).is_err());
        drop(claim);
        assert!(server.claim(&[region]).is_err());
        let recovered = tokio::time::timeout(Duration::from_secs(3), pool.async_allocate(1 << 20))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.managed_region().unwrap().offset, region.offset);
    }
}
