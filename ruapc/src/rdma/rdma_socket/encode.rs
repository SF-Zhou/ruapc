//! Each send attempt serializes once, directly into registered storage.
//!
//! Inline messages grow one contiguous buffer up to the inline limit. Past it,
//! only the encoded payload is exported. Its full 4 MiB segments go directly
//! into registered storage. An incomplete tail is bounded by one segment and
//! takes its final pool size class once serialization finishes.

use std::{
    io::{Read, Write},
    sync::Arc,
    time::Instant,
};

use ruapc_wire::{
    BODY_CHUNK_SIZE, RdmaBinding,
    frame::{HEADER_LEN, encode_header},
};
#[cfg(test)]
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

#[cfg(target_os = "linux")]
use crate::managed::request_headroom;
#[cfg(target_os = "linux")]
use ruapc_wire::{EncodedPayload, frame::prepend_message};

use super::RdmaSocket;
use crate::{
    Buffer, BufferPool, Error, ErrorKind, MsgMeta, Result,
    msg::SendMsg,
    sockets::{SubmitError, SubmitResult},
};

/// Tokio accepts a u32 per acquisition, while a body and its byte budget can
/// reach 4 GiB. Failure drops all parts of this non-blocking reservation.
pub(super) fn reserve_bytes(
    budget: &Arc<Semaphore>,
    bytes: usize,
) -> std::result::Result<OwnedSemaphorePermit, TryAcquireError> {
    let first = bytes.min(u32::MAX as usize);
    let mut permit = budget.clone().try_acquire_many_owned(first as u32)?;
    let mut rest = bytes - first;
    while rest != 0 {
        let part = rest.min(u32::MAX as usize);
        permit.merge(budget.clone().try_acquire_many_owned(part as u32)?);
        rest -= part;
    }
    Ok(permit)
}

/// All preceding blocks are full. The final block uses the ordinary pool
/// size class for its actual length.
pub(super) fn body_capacity(len: usize) -> std::io::Result<usize> {
    let tail = len % BODY_CHUNK_SIZE;
    if tail == 0 {
        return Ok(len);
    }
    (len - tail)
        .checked_add(BufferPool::allocation_capacity(tail)?)
        .ok_or_else(|| std::io::Error::other("RDMA body capacity overflow"))
}

pub(in crate::rdma) enum Encoded {
    Inline(InlineFrame),
    Remote(RemoteBody),
}

pub(in crate::rdma) struct InlineFrame {
    pub(super) buffer: Buffer,
    payload_offset: usize,
}

/// Registered views contain payload bytes only. The byte reservation covers
/// the backing allocations, including unused space in imported SDK grants.
#[derive(Debug)]
pub(in crate::rdma) struct RemoteBody {
    pub(super) blocks: Vec<Buffer>,
    pub(super) permit: OwnedSemaphorePermit,
}

impl RemoteBody {
    pub(super) fn len(&self) -> usize {
        self.blocks.iter().map(Buffer::len).sum()
    }
}

impl InlineFrame {
    /// Refresh the remaining budget after queue admission without invoking
    /// user serialization again. Only timeout_ms changes, and its encoding
    /// can only shrink as the remaining request budget decreases.
    pub(super) fn refresh_timeout(&mut self, meta: &MsgMeta) -> Result<()> {
        #[cfg(target_os = "linux")]
        if self.buffer.is_imported() {
            // Leave the payload at its original offset for a possible retry.
            let skip = prepend_message(meta, &mut self.buffer, self.payload_offset)?
                .ok_or(ErrorKind::SerializeFailed)?;
            self.buffer.trim_imported_prefix(skip)?;
            self.payload_offset -= skip;
            return Ok(());
        }
        // The old header is an upper bound. Encode only once, including
        // when a large application map needs more than the inline scratch.
        let mut scratch =
            smallvec::SmallVec::<[u8; 256]>::with_capacity(self.payload_offset - HEADER_LEN - 4);
        meta.encode_to(&mut scratch)?;
        let metadata = scratch.as_slice();
        let payload_offset = HEADER_LEN + 4 + metadata.len();
        if payload_offset > self.payload_offset {
            return Err(Error::new(
                ErrorKind::SerializeFailed,
                "RDMA timeout refresh grew message metadata".into(),
            ));
        }
        if payload_offset < self.payload_offset {
            // Only a narrower integer encoding shifts the payload.
            let len = self.buffer.len();
            self.buffer
                .copy_within(self.payload_offset..len, payload_offset);
            self.buffer
                .set_len(len - (self.payload_offset - payload_offset));
            let meta_len = u32::try_from(metadata.len())?;
            self.buffer[HEADER_LEN..HEADER_LEN + 4].copy_from_slice(&meta_len.to_be_bytes());
            let header = encode_header(self.buffer.len() - HEADER_LEN)?;
            self.buffer[..HEADER_LEN].copy_from_slice(&header);
            self.payload_offset = payload_offset;
        }
        self.buffer[HEADER_LEN + 4..payload_offset].copy_from_slice(metadata);
        Ok(())
    }
}

struct GrowingMessage<'a> {
    encoded: Encoded,
    binding: RdmaBinding,
    pool: &'a Arc<BufferPool>,
    budget: &'a Arc<Semaphore>,
    route: Option<&'a RdmaSocket>,
    // A codec can erase the I/O error or run more user code before returning.
    // Preserve the admission outcome, including whether a retry is allowed.
    admission_error: Option<SubmitError>,
    // Serde implementations can ignore an element error and call end().
    failure: Option<String>,
    inline_limit: usize,
    // Control frames must fit inline even when normal payloads use rendezvous.
    body_limit: usize,
    deadline: Option<Instant>,
    /// Serialized suffix until its final size class is known. Full blocks
    /// are appended directly to the remote body.
    tail: Vec<u8>,
    metadata: bool,
    /// Bytes the fast path may append to the current chunk without growth,
    /// budget or limit checks. Recomputed by the slow path.
    room: usize,
}

impl RdmaSocket {
    /// IPC has already checked the canonical block geometry and claimed the
    /// whole vector. Keep the imported mappings as the network READ source.
    #[cfg(target_os = "linux")]
    pub(in crate::rdma) fn frame_body_blocks(
        &self,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        blocks: Vec<Buffer>,
        deadline: Option<Instant>,
    ) -> SubmitResult<Encoded> {
        let len = blocks.iter().map(Buffer::len).sum::<usize>();
        if len <= self.max_msg_size {
            return self.serialize_msg(
                binding,
                meta,
                ruapc_wire::EncodedSegments(&blocks),
                deadline,
            );
        }
        if len > self.max_body_bytes {
            return Err(Error::new(
                ErrorKind::SerializeFailed,
                "message exceeds negotiated RDMA body limit".into(),
            )
            .into());
        }
        // Staging allocates a full block for the writer's final partial region.
        let capacity = blocks
            .len()
            .checked_mul(BODY_CHUNK_SIZE)
            .ok_or(ErrorKind::Overloaded)?;
        let permit =
            reserve_bytes(&self.large().send_bytes, capacity).map_err(|error| match error {
                TryAcquireError::Closed => SubmitError::closed(),
                TryAcquireError::NoPermits => SubmitError::Terminal(ErrorKind::Overloaded.into()),
            })?;
        meta.set_rdma_binding(binding);
        Ok(Encoded::Remote(RemoteBody { blocks, permit }))
    }

    #[cfg(target_os = "linux")]
    pub(super) fn frame_shared(
        &self,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        mut buffer: Buffer,
        tail: &[u8],
        deadline: Option<Instant>,
    ) -> SubmitResult<Encoded> {
        meta.set_rdma_binding(binding);
        let headroom = request_headroom(&meta.metadata);
        let copy = |meta: &mut MsgMeta, storage: &[u8]| {
            self.serialize_msg(
                binding,
                meta,
                [EncodedPayload(&storage[headroom..]), EncodedPayload(tail)],
                deadline,
            )
        };
        let body_len = buffer
            .len()
            .checked_sub(headroom)
            .and_then(|n| n.checked_add(tail.len()))
            .ok_or(ErrorKind::SerializeFailed)?;
        if body_len > BODY_CHUNK_SIZE {
            return copy(meta, &buffer);
        }
        if body_len <= self.max_msg_size {
            let Some(skip) = prepend_message(meta, &mut buffer, headroom)? else {
                // A long method name or attachment list can exceed the reservation.
                return copy(meta, &buffer);
            };
            if buffer.len() - skip + tail.len() <= self.max_msg_size {
                if !tail.is_empty() {
                    // This QP's inline limit exceeds the SDK split point.
                    return copy(meta, &buffer);
                }
                buffer.trim_imported_prefix(skip)?;
                return Ok(Encoded::Inline(InlineFrame {
                    buffer,
                    payload_offset: headroom - skip,
                }));
            }
        }
        if body_len > self.max_body_bytes {
            return Err(Error::new(
                ErrorKind::SerializeFailed,
                "message exceeds negotiated RDMA message limit".into(),
            )
            .into());
        }
        // Charge the allocation class, including the unused prefix. A
        // normal chunked encoding may still fit a tight connection budget.
        let mut bytes = BufferPool::allocation_capacity(buffer.len())?;
        if !tail.is_empty() {
            bytes += BufferPool::allocation_capacity(tail.len())?;
        }
        let permit = match reserve_bytes(&self.large().send_bytes, bytes) {
            Ok(permit) => permit,
            Err(TryAcquireError::Closed) => return Err(SubmitError::closed()),
            Err(TryAcquireError::NoPermits) => return copy(meta, &buffer),
        };
        buffer.trim_imported_prefix(headroom)?;
        let mut blocks = Vec::with_capacity(if tail.is_empty() { 1 } else { 2 });
        blocks.push(buffer);
        if !tail.is_empty() {
            let mut chunk = self.rdmabuf_pool.allocate(tail.len())?;
            chunk.set_len(tail.len());
            chunk.copy_from_slice(tail);
            blocks.push(chunk);
        }
        Ok(Encoded::Remote(RemoteBody { blocks, permit }))
    }

    pub(in crate::rdma) fn serialize_msg(
        &self,
        binding: RdmaBinding,
        meta: &mut MsgMeta,
        payload: impl ruapc_wire::EncodePayload + Copy,
        deadline: Option<Instant>,
    ) -> SubmitResult<Encoded> {
        meta.set_rdma_binding(binding);
        let mut message = GrowingMessage {
            binding,
            encoded: Encoded::Inline(InlineFrame {
                buffer: self.rdmabuf_pool.allocate(4096.min(self.max_msg_size))?,
                payload_offset: 0,
            }),
            pool: &self.rdmabuf_pool,
            budget: &self.large().send_bytes,
            route: Some(self),
            admission_error: None,
            failure: None,
            inline_limit: self.max_msg_size,
            body_limit: self.max_body_bytes,
            deadline,
            tail: Vec::new(),
            metadata: false,
            room: 0,
        };
        message.encode(meta, payload)?;
        Ok(message.encoded)
    }
}

impl Write for GrowingMessage<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.write_all(bytes)?;
        Ok(bytes.len())
    }

    #[inline]
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if bytes.len() <= self.room {
            self.room -= bytes.len();
            return match &mut self.encoded {
                Encoded::Inline(frame) => frame.buffer.extend_from_slice(bytes),
                Encoded::Remote(_) => {
                    self.tail.extend_from_slice(bytes);
                    Ok(())
                }
            };
        }
        if let Some(failure) = &self.failure {
            return Err(std::io::Error::other(failure.clone()));
        }
        self.write_slow(bytes).inspect_err(|error| {
            self.room = 0;
            if error.kind() == std::io::ErrorKind::TimedOut {
                self.admission_error = Some(SubmitError::Terminal(ErrorKind::Timeout.into()));
            }
            self.failure = Some(error.to_string());
        })
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn check_deadline(deadline: Option<Instant>) -> std::io::Result<()> {
    if deadline.is_some_and(|by| Instant::now() >= by) {
        return Err(std::io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

impl GrowingMessage<'_> {
    fn encode(
        &mut self,
        meta: &MsgMeta,
        payload: impl ruapc_wire::EncodePayload,
    ) -> SubmitResult<()> {
        meta.serialize_to(payload, self).map_err(|error| {
            if let Some(failure) = self.admission_error.take() {
                return failure;
            }
            let error = self.failure.take().map_or(error, |reason| {
                Error::new(ErrorKind::SerializeFailed, reason)
            });
            SubmitError::Terminal(error)
        })
    }

    fn reserve_budget(&mut self, bytes: usize) -> std::io::Result<OwnedSemaphorePermit> {
        if let Some(path) = self.route
            && let Err(failure) = path.check_route(self.binding)
        {
            self.admission_error = Some(failure);
            return Err(std::io::Error::other(
                "RDMA path withdrawn during serialization",
            ));
        }
        reserve_bytes(self.budget, bytes).map_err(|error| {
            std::io::Error::other(match error {
                TryAcquireError::Closed => {
                    self.admission_error = Some(SubmitError::closed());
                    "RDMA connection closed during serialization"
                }
                TryAcquireError::NoPermits => {
                    self.admission_error =
                        Some(SubmitError::Terminal(ErrorKind::Overloaded.into()));
                    "RDMA large-message send byte budget exhausted"
                }
            })
        })
    }

    // Keep growth and byte-budget admission out of the small-message writer.
    // Every failure leaves the encoded bytes, chunks and budget unchanged.
    #[cold]
    fn write_slow(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if let Encoded::Inline(frame) = &mut self.encoded {
            let end = frame
                .buffer
                .len()
                .checked_add(bytes.len())
                .ok_or_else(|| std::io::Error::other("RDMA frame length overflow"))?;
            if end <= self.inline_limit {
                let capacity = frame.buffer.capacity();
                if end > capacity {
                    check_deadline(self.deadline)?;
                    let size = end.max(capacity.saturating_mul(4)).min(self.inline_limit);
                    let mut replacement = self.pool.allocate(size)?;
                    replacement.set_len(0);
                    replacement.extend_from_slice(&frame.buffer)?;
                    frame.buffer = replacement;
                }
                frame.buffer.extend_from_slice(bytes)?;
                self.room = self.inline_limit.min(frame.buffer.capacity()) - end;
                return Ok(());
            }
            if self.metadata {
                return Err(std::io::Error::other(
                    "RDMA metadata exceeds the inline limit",
                ));
            }
        }

        check_deadline(self.deadline)?;
        let limit = self.body_limit;
        let (full, pending, held) = match &self.encoded {
            Encoded::Inline(frame) => (0, frame.buffer.len() - frame.payload_offset, 0),
            Encoded::Remote(body) => (
                body.blocks.len() * BODY_CHUNK_SIZE,
                self.tail.len(),
                body.permit.num_permits(),
            ),
        };
        let len = full
            .checked_add(pending)
            .and_then(|n| n.checked_add(bytes.len()))
            .filter(|n| *n <= limit)
            .ok_or_else(|| std::io::Error::other("message exceeds negotiated RDMA body limit"))?;
        let capacity = body_capacity(len)?;
        let permit = self.reserve_budget(capacity - held)?;
        let prefix = match &self.encoded {
            Encoded::Inline(frame) => &frame.buffer[frame.payload_offset..],
            Encoded::Remote(_) => self.tail.as_slice(),
        };
        let new_blocks = (len - full) / BODY_CHUNK_SIZE;
        let tail_len = len % BODY_CHUNK_SIZE;
        let tail_capacity = capacity - (full + new_blocks * BODY_CHUNK_SIZE);
        let mut blocks = Vec::with_capacity(new_blocks);
        if new_blocks != 0 {
            let mut source = prefix.chain(bytes);
            for _ in 0..new_blocks {
                check_deadline(self.deadline)?;
                let mut buffer = self.pool.allocate(BODY_CHUNK_SIZE)?;
                buffer.set_len(BODY_CHUNK_SIZE);
                source.read_exact(&mut buffer)?;
                blocks.push(buffer);
            }
            let (prefix, suffix) = source.into_inner();
            let remaining = prefix.len();
            // A previous partial block is always consumed by the first full
            // block. Only an inline buffer larger than one block can leave
            // prefix bytes here. Release excess scratch before resizing.
            self.tail.clear();
            if self.tail.capacity() > tail_capacity {
                self.tail = Vec::new();
            }
            self.tail.reserve_exact(tail_capacity);
            if let Encoded::Inline(frame) = &self.encoded {
                self.tail
                    .extend_from_slice(&frame.buffer[frame.buffer.len() - remaining..]);
            }
            self.tail.extend_from_slice(suffix);
        } else {
            self.tail.reserve_exact(tail_capacity - self.tail.len());
            if let Encoded::Inline(frame) = &self.encoded {
                self.tail
                    .extend_from_slice(&frame.buffer[frame.payload_offset..]);
            }
            self.tail.extend_from_slice(bytes);
        }
        match &mut self.encoded {
            Encoded::Inline(_) => self.encoded = Encoded::Remote(RemoteBody { blocks, permit }),
            Encoded::Remote(body) => {
                body.blocks.extend(blocks);
                body.permit.merge(permit);
            }
        }
        // Keep the final byte of each full block on the slow path so that
        // it is sealed before another write begins.
        self.room = (capacity - len)
            .min(limit - len)
            .min((BODY_CHUNK_SIZE - 1).saturating_sub(tail_len));
        Ok(())
    }

    fn seal(&mut self) -> Result<()> {
        match &mut self.encoded {
            Encoded::Inline(frame) => {
                let header = encode_header(frame.buffer.len() - HEADER_LEN)?;
                frame.buffer[..HEADER_LEN].copy_from_slice(&header);
            }
            Encoded::Remote(body) => {
                check_deadline(self.deadline).map_err(|_| ErrorKind::Timeout)?;
                if !self.tail.is_empty() {
                    let mut last = self.pool.allocate(self.tail.len())?;
                    check_deadline(self.deadline).map_err(|_| ErrorKind::Timeout)?;
                    last.set_len(self.tail.len());
                    last.copy_from_slice(&self.tail);
                    body.blocks.push(last);
                    self.tail.clear();
                }
            }
        }
        Ok(())
    }
}

impl SendMsg for GrowingMessage<'_> {
    type Error = Error;

    fn size(&self) -> usize {
        match &self.encoded {
            Encoded::Inline(frame) => frame.buffer.len(),
            Encoded::Remote(body) => body.len() + self.tail.len(),
        }
    }

    fn prepare(&mut self) -> Result<()> {
        let capacity = match &mut self.encoded {
            Encoded::Inline(frame) => {
                frame.buffer.set_len(0);
                frame.payload_offset = 0;
                frame.buffer.capacity()
            }
            Encoded::Remote(body) => {
                let mut buffer = match body.blocks.pop() {
                    Some(block) => block,
                    None => self.pool.allocate(HEADER_LEN)?,
                };
                buffer.set_len(0);
                let capacity = buffer.capacity();
                self.encoded = Encoded::Inline(InlineFrame {
                    buffer,
                    payload_offset: 0,
                });
                capacity
            }
        };
        self.admission_error = None;
        self.failure = None;
        self.tail.clear();
        self.room = self.inline_limit.min(capacity);
        self.metadata = true;
        self.write_all(&[0; HEADER_LEN])?;
        Ok(())
    }

    fn begin_payload(&mut self, meta_offset: usize, payload_offset: usize) -> Result<()> {
        if meta_offset != HEADER_LEN {
            return Err(ErrorKind::InvalidArgument.into());
        }
        let Encoded::Inline(frame) = &mut self.encoded else {
            return Err(ErrorKind::InvalidArgument.into());
        };
        frame.buffer.finish(meta_offset, payload_offset)?;
        frame.payload_offset = payload_offset;
        self.metadata = false;
        Ok(())
    }

    fn finish(&mut self, _meta_offset: usize, _payload_offset: usize) -> Result<()> {
        if let Some(failure) = self.failure.take() {
            return Err(Error::new(ErrorKind::SerializeFailed, failure));
        }
        self.seal()
    }

    fn writer(&mut self) -> impl Write {
        self
    }

    fn write_payload(
        &mut self,
        payload: impl ruapc_wire::EncodePayload,
        format: ruapc_wire::PayloadFormat,
    ) -> ruapc_wire::CodecResult<()> {
        payload.encode_patchable(format, self)
    }
}

impl ruapc_wire::PatchablePayload for GrowingMessage<'_> {
    fn position(&self) -> usize {
        match &self.encoded {
            Encoded::Inline(frame) => frame.buffer.len() - frame.payload_offset,
            Encoded::Remote(body) => body.blocks.len() * BODY_CHUNK_SIZE + self.tail.len(),
        }
    }

    fn chunk_mut_at(&mut self, offset: usize) -> Option<&mut [u8]> {
        match &mut self.encoded {
            Encoded::Inline(frame) => frame.buffer[frame.payload_offset..].get_mut(offset..),
            Encoded::Remote(body) => {
                let block = offset / BODY_CHUNK_SIZE;
                let rest = offset % BODY_CHUNK_SIZE;
                if block == body.blocks.len() {
                    self.tail.get_mut(rest..)
                } else {
                    body.blocks.get_mut(block)?.get_mut(rest..)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use ruapc_wire::frame;
    use serde::{Serializer, ser::SerializeSeq};

    use crate::{Message, PayloadFormat, ReplyKind, rdma::test_utils::RdmaConnection};

    const INLINE: usize = 16 * 1024;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn shared_attempts_preserve_body_address_and_match_the_normal_wire_format() {
        use ruapc_bufpool::managed::{ArenaServer, WriteGrant};
        use std::os::unix::net::UnixStream;

        let connection = RdmaConnection::establish().await;
        let socket = &connection.socket;
        let (client, daemon) = UnixStream::pair().unwrap();
        let pool = BufferPool::managed(client, 4 << 20);
        let server = ArenaServer::new(Vec::new());
        let worker = server.clone();
        std::thread::spawn(move || worker.serve(daemon).unwrap());
        let mut meta = MsgMeta::request("test/echo".into(), 0, PayloadFormat::MessagePack)
            .with_timeout_ms(u32::MAX);
        let budget = &socket.large().send_bytes;
        let available = budget.available_permits();
        for (size, tagged) in [
            (8192, false),
            (65533, false),
            (1 << 20, false),
            (4096, true),
            (65533, true),
            (1 << 20, true),
        ] {
            if tagged {
                meta.metadata = crate::managed::full_metadata();
            }
            let headroom = request_headroom(&meta.metadata);
            let value = "r".repeat(size);
            let mut bytes = Vec::new();
            ruapc_wire::EncodePayload::encode_payload(&value, meta.payload_format(), &mut bytes)
                .unwrap();
            let first = bytes.len().min((1 << 20) - headroom);
            let mut original = pool.allocate(headroom + first).unwrap();
            original.set_len(headroom);
            original.extend_from_slice(&bytes[..first]).unwrap();
            let mut grant = WriteGrant::new(vec![original]).unwrap();
            let claim = || server.claim(grant.regions()).unwrap().pop().unwrap();
            let attempt = |mut meta: MsgMeta| {
                let view = claim();
                let addr = view.as_ptr().wrapping_add(headroom);
                let encoded = socket
                    .frame_shared(RdmaBinding::Session, &mut meta, view, &bytes[first..], None)
                    .unwrap();
                let (first, offset) = match &encoded {
                    Encoded::Inline(frame) => {
                        assert_eq!(
                            frame.buffer.as_ref(),
                            frame::encode(&meta, &value).unwrap().as_ref()
                        );
                        (&frame.buffer, frame.payload_offset)
                    }
                    Encoded::Remote(body) => {
                        assert_eq!(concatenated(body), bytes);
                        (&body.blocks[0], 0)
                    }
                };
                if first.is_imported() {
                    assert_eq!(first.as_ptr().wrapping_add(offset), addr);
                }
                encoded
            };
            meta.timeout_ms = u32::MAX;
            let mut encoded = attempt(meta.clone());
            assert!(first_block(&encoded).is_imported());
            if size <= 8192 {
                let frame = inline(&mut encoded);
                let addr = frame.buffer.as_ptr().wrapping_add(frame.payload_offset);
                meta.timeout_ms = 1;
                frame.refresh_timeout(&meta).unwrap();
                assert_eq!(
                    frame.buffer.as_ptr().wrapping_add(frame.payload_offset),
                    addr
                );
                assert_eq!(
                    frame.buffer.as_ref(),
                    frame::encode(&meta, &value).unwrap().as_ref()
                );
            } else {
                let tail_capacity = remote(&encoded).blocks[1..]
                    .iter()
                    .map(Buffer::capacity)
                    .sum::<usize>();
                let cost =
                    BufferPool::allocation_capacity(headroom + first).unwrap() + tail_capacity;
                assert_eq!(available - budget.available_permits(), cost);
            }
            drop(encoded);
            assert_eq!(budget.available_permits(), available);
            meta.msgid = u64::MAX;
            assert!(first_block(&attempt(meta.clone())).is_imported());
            let mut long = meta.clone();
            long.method = "m".repeat(257).into();
            // A definitely remote body needs none of the grant's headroom.
            assert_eq!(
                first_block(&attempt(long)).is_imported(),
                bytes.len() > socket.max_msg_size
            );
            if size == 65533 {
                // The compact, body-only copy fits even when the imported
                // allocation's unused headroom rounds it up another class.
                let held = reserve_bytes(budget, available - (128 << 10)).unwrap();
                assert!(!first_block(&attempt(meta.clone())).is_imported());
                drop(held);
            }
            assert!(grant.try_recover().is_some());
        }
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn draining_a_path_only_reclassifies_its_storage_failure() {
        struct Reject;

        impl Serialize for Reject {
            fn serialize<S: Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("application rejected payload"))
            }
        }

        let connection = RdmaConnection::establish().await;
        let socket = &connection.socket;
        let budget = &socket.large().send_bytes;
        let permits = reserve_bytes(budget, budget.available_permits()).unwrap();
        let mut meta = MsgMeta::response(0, PayloadFormat::MessagePack, ReplyKind::Application);
        struct DrainAfterWrite<'a>(&'a RdmaSocket, &'a str);

        impl Serialize for DrainAfterWrite<'_> {
            fn serialize<S: Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                let result = serializer.serialize_str(self.1);
                self.0.mark_draining();
                result
            }
        }

        let large = "x".repeat(socket.max_msg_size * 2);
        // Exhaust the storage budget on a live QP. A subsequent drain must
        // not turn this failure into permission to run the serializer again.
        let failure = socket
            .serialize_msg(
                RdmaBinding::Session,
                &mut meta,
                &DrainAfterWrite(socket, &large),
                None,
            )
            .err()
            .unwrap();
        assert!(matches!(failure, SubmitError::Terminal(_)));
        assert_eq!(failure.into_error().kind, ErrorKind::Overloaded);
        assert_eq!(
            socket
                .serialize_msg(RdmaBinding::Session, &mut meta, &large, None)
                .err()
                .unwrap()
                .into_error()
                .kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(
            socket
                .serialize_msg(RdmaBinding::Session, &mut meta, &Reject, None)
                .err()
                .unwrap()
                .into_error()
                .kind,
            ErrorKind::SerializeFailed
        );
        assert_eq!(
            socket
                .serialize_msg(RdmaBinding::Path, &mut meta, &large, None)
                .err()
                .unwrap()
                .into_error()
                .kind,
            ErrorKind::Overloaded
        );
        drop(permits);
        connection.shutdown().await;
    }

    fn remote(encoded: &Encoded) -> &RemoteBody {
        let Encoded::Remote(body) = encoded else {
            panic!("expected a remote body")
        };
        body
    }

    fn inline(encoded: &mut Encoded) -> &mut InlineFrame {
        let Encoded::Inline(frame) = encoded else {
            panic!("expected an inline frame")
        };
        frame
    }

    #[cfg(target_os = "linux")]
    fn first_block(encoded: &Encoded) -> &Buffer {
        match encoded {
            Encoded::Inline(frame) => &frame.buffer,
            Encoded::Remote(body) => &body.blocks[0],
        }
    }

    fn concatenated(body: &RemoteBody) -> Vec<u8> {
        body.blocks.iter().flat_map(|b| b.iter().copied()).collect()
    }

    fn held_capacity(body: &RemoteBody) -> usize {
        body.blocks.iter().map(Buffer::capacity).sum()
    }

    fn pool() -> Arc<BufferPool> {
        ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build()
    }

    fn message<'a>(
        pool: &'a Arc<BufferPool>,
        budget: &'a Arc<Semaphore>,
        inline_limit: usize,
        limit: usize,
    ) -> GrowingMessage<'a> {
        let mut buffer = pool.allocate(64).unwrap();
        buffer.set_len(0);
        GrowingMessage {
            binding: RdmaBinding::Session,
            encoded: Encoded::Inline(InlineFrame {
                buffer,
                payload_offset: 0,
            }),
            pool,
            budget,
            route: None,
            admission_error: None,
            failure: None,
            inline_limit,
            body_limit: limit,
            deadline: None,
            tail: Vec::new(),
            metadata: false,
            room: 0,
        }
    }

    struct CountedPayload<'a> {
        calls: &'a AtomicUsize,
        chunks: &'a [String],
    }

    impl Serialize for CountedPayload<'_> {
        fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut sequence = serializer.serialize_seq(Some(self.chunks.len()))?;
            for chunk in self.chunks {
                sequence.serialize_element(chunk)?;
            }
            sequence.end()
        }
    }

    #[test]
    fn begin_payload_rejects_invalid_metadata_without_mutating_encoded_state() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(128 * 1024));
        for bytes in [&[][..], &[42; 16][..]] {
            let mut message = message(&pool, &budget, INLINE, 256 * 1024);
            message.write_all(bytes).unwrap();
            inline(&mut message.encoded).payload_offset = 11;

            for (meta_offset, payload_offset) in [
                (4, 7),
                (4, 8),
                (HEADER_LEN, HEADER_LEN + 3),
                (HEADER_LEN, HEADER_LEN + 4),
                (8, 4),
                (4, bytes.len() + 1),
                (usize::MAX, usize::MAX),
            ] {
                assert_eq!(
                    message
                        .begin_payload(meta_offset, payload_offset)
                        .unwrap_err()
                        .kind,
                    ErrorKind::InvalidArgument,
                    "offsets ({meta_offset}, {payload_offset}) in {} bytes",
                    bytes.len(),
                );
                assert_eq!(&inline(&mut message.encoded).buffer[..], bytes);
                assert_eq!(inline(&mut message.encoded).payload_offset, 11);
            }
        }
    }

    #[test]
    fn ignoring_a_serde_element_error_cannot_submit_a_partial_body() {
        struct IgnoreError(String);

        impl Serialize for IgnoreError {
            fn serialize<S: Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                let mut seq = serializer.serialize_seq(Some(1))?;
                let _ = seq.serialize_element(&self.0);
                seq.end()
            }
        }

        let pool = pool();
        let budget = Arc::new(Semaphore::new(64 << 10));
        let value = IgnoreError("x".repeat((64 << 10) + 1));
        for format in [PayloadFormat::MessagePack, PayloadFormat::Json] {
            let meta = MsgMeta::request("test/ignore".into(), 1, format);
            let mut message = message(&pool, &budget, INLINE, 64 << 10);
            let error = message.encode(&meta, &value).unwrap_err().into_error();
            assert_eq!(error.kind, ErrorKind::SerializeFailed);
            assert!(error.msg.contains("body limit"));
        }
    }

    #[test]
    fn large_messages_append_chunks_without_serializing_user_value_again() {
        let pool = pool();
        for use_msgpack in [true, false] {
            let budget = Arc::new(Semaphore::new(512 * 1024));
            let mut message = message(&pool, &budget, 16 * 1024, 256 * 1024);
            let calls = AtomicUsize::new(0);
            let chunks: Vec<_> = (0..256)
                .map(|index| format!("{index}:\"\\\n{}", "payload".repeat(64)))
                .collect();
            let value = CountedPayload {
                calls: &calls,
                chunks: &chunks,
            };
            let meta = MsgMeta::request(
                "LargePayload/test".into(),
                19,
                PayloadFormat::from_use_msgpack(use_msgpack),
            )
            .with_timeout_ms(1234);
            meta.serialize_to(&value, &mut message).unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            let body = remote(&message.encoded);
            let framed = frame::encode(&meta, &chunks).unwrap();
            let expected = Message::parse(framed.slice(HEADER_LEN..)).unwrap();
            let bytes = concatenated(body);
            assert_eq!(bytes.as_slice(), expected.payload.contiguous().unwrap());
            assert_eq!(bytes.len(), body.len());
            let held = held_capacity(body);
            assert_eq!(body.permit.num_permits(), held);
            assert_eq!(budget.available_permits() + held, 512 * 1024);
            drop(message);
            assert_eq!(budget.available_permits(), 512 * 1024);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_single_write_stops_between_blocks_when_registration_exhausts_its_deadline() {
        use ruapc_bufpool::managed::ArenaServer;
        use std::{os::unix::net::UnixStream, time::Duration};

        let (local, peer) = UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        let peer = tokio::net::UnixStream::from_std(peer).unwrap();
        let (started, deadline) = tokio::sync::oneshot::channel();
        let writing = tokio::task::spawn_blocking(move || {
            let ordinary = pool();
            let cold = BufferPool::managed(local, 16 << 20);
            let len = 2 * BODY_CHUNK_SIZE;
            let budget = Arc::new(Semaphore::new(len));
            let bytes = vec![0; len];
            let mut writer = message(&ordinary, &budget, 16 << 10, len);
            writer.pool = &cold;
            let by = Instant::now() + Duration::from_millis(500);
            writer.deadline = Some(by);
            started.send(by).unwrap();
            let result = writer.write_all(&bytes);
            assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
            assert!(matches!(writer.encoded, Encoded::Inline(_)));
            assert_eq!(budget.available_permits(), len);
        });
        let by = deadline.await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), peer.readable())
            .await
            .unwrap()
            .unwrap();
        // Hold the first cold registration past the deadline. The same
        // write call must abort before allocating the second 4 MiB block.
        tokio::time::sleep_until(by.into()).await;
        let peer = peer.into_std().unwrap();
        peer.set_nonblocking(false).unwrap();
        let serving = tokio::task::spawn_blocking(move || ArenaServer::new(vec![]).serve(peer));
        writing.await.unwrap();
        serving.await.unwrap().unwrap();
    }

    #[test]
    fn exact_inline_limit_keeps_fast_path_and_next_byte_starts_a_chunk() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(128 * 1024));
        let mut message = message(&pool, &budget, INLINE, 256 * 1024);
        message.write_all(&[17; INLINE]).unwrap();
        assert_eq!(inline(&mut message.encoded).buffer.len(), INLINE);
        assert_eq!(budget.available_permits(), 128 * 1024);

        message.write_all(&[18]).unwrap();
        assert!(matches!(message.encoded, Encoded::Remote(_)));
        message.write_all(&[19; 100]).unwrap();
        message.seal().unwrap();
        let body = remote(&message.encoded);
        assert_eq!(body.len(), INLINE + 101);
        assert_eq!(body.blocks[0][INLINE], 18);
        assert_eq!(body.permit.num_permits(), held_capacity(body));
    }

    #[test]
    fn preparing_a_new_frame_releases_the_previous_remote_body_budget() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(8 << 20));
        let mut message = message(&pool, &budget, INLINE, 8 << 20);
        let meta = MsgMeta::request("test/reset".into(), 1, PayloadFormat::MessagePack);
        for len in [INLINE + 1, BODY_CHUNK_SIZE] {
            message
                .encode(&meta, ruapc_wire::EncodedPayload(&vec![17; len]))
                .unwrap();
            assert!(budget.available_permits() < 8 << 20);
            message.prepare().unwrap();
            assert_eq!(inline(&mut message.encoded).buffer.len(), HEADER_LEN);
            assert_eq!(budget.available_permits(), 8 << 20);
        }
    }

    #[test]
    fn flattened_map_count_can_span_registered_blocks() {
        #[derive(Serialize, serde::Deserialize, Debug, PartialEq)]
        struct Flat {
            #[serde(flatten)]
            fields: std::collections::BTreeMap<String, u32>,
        }
        // One array marker and five string-header bytes put the map32 header
        // three bytes before the end of the first block.
        let value = (
            "x".repeat(BODY_CHUNK_SIZE - 9),
            Flat {
                fields: std::collections::BTreeMap::from([("a".into(), 27)]),
            },
        );
        let pool = pool();
        let budget = Arc::new(Semaphore::new(8 << 20));
        let mut writer = message(&pool, &budget, INLINE, 8 << 20);
        let meta = MsgMeta::request("test/flat".into(), 1, PayloadFormat::MessagePack);
        writer.encode(&meta, &value).unwrap();
        let parts = &remote(&writer.encoded).blocks;
        assert_eq!(parts[0].len(), BODY_CHUNK_SIZE);
        assert_eq!(
            ruapc_wire::deserialize_payload_segments::<(String, Flat)>(
                parts,
                meta.payload_format()
            )
            .unwrap(),
            value
        );
    }

    #[test]
    fn one_large_write_produces_full_chunks_and_a_rounded_tail() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(32 * 1024 * 1024));
        let mut message = message(&pool, &budget, INLINE, 6 * 1024 * 1024);
        let payload = vec![0x5a; 5 * 1024 * 1024];
        message.write_all(&payload).unwrap();
        message.seal().unwrap();
        let body = remote(&message.encoded);
        assert_eq!(body.blocks.len(), 2);
        assert_eq!(body.blocks[0].len(), BODY_CHUNK_SIZE);
        assert_eq!(body.blocks[1].len(), 1 << 20);
        assert_eq!(body.blocks[1].capacity(), 1 << 20);
        assert_eq!(concatenated(body), payload);
        let held = held_capacity(body);
        assert_eq!(body.permit.num_permits(), held);
        assert_eq!(budget.available_permits() + held, 32 * 1024 * 1024);
        drop(message);
        assert_eq!(budget.available_permits(), 32 * 1024 * 1024);
    }

    #[test]
    fn a_full_block_resets_tail_capacity_and_preserves_any_inline_suffix() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(16 << 20));
        let first = vec![0x42; 3 << 20];
        let second = vec![0x67; (1 << 20) + 512];
        for inline in [INLINE, BODY_CHUNK_SIZE + 511] {
            let mut message = message(&pool, &budget, inline, 8 << 20);
            message.write_all(&first).unwrap();
            if inline == INLINE {
                assert_eq!(message.tail.capacity(), BODY_CHUNK_SIZE);
                message.write_all(&second).unwrap();
            } else {
                message.write_all(&second[..second.len() - 1]).unwrap();
                message.write_all(&second[second.len() - 1..]).unwrap();
            }
            assert_eq!(message.tail, vec![0x67; 512]);
            assert_eq!(
                message.tail.capacity(),
                BufferPool::allocation_capacity(512).unwrap()
            );
            message.seal().unwrap();
            let block = &remote(&message.encoded).blocks[0];
            assert_eq!(&block[..first.len()], first.as_slice());
            assert_eq!(&block[first.len()..], &second[..1 << 20]);
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn four_gib_body_charges_every_byte_and_rolls_back_a_failed_reservation() {
        let len = ruapc_wire::MAX_BODY_BYTES as usize;
        assert_eq!(len.div_ceil(BODY_CHUNK_SIZE), 1024);
        assert_eq!(body_capacity(len).unwrap(), len);
        let budget = Arc::new(Semaphore::new(len));
        let one = budget.try_acquire().unwrap();
        assert!(reserve_bytes(&budget, len).is_err());
        assert_eq!(budget.available_permits(), len - 1);
        drop(one);
        let all = reserve_bytes(&budget, len).unwrap();
        assert_eq!(all.num_permits(), len);
        assert_eq!(budget.available_permits(), 0);
        drop(all);
        assert_eq!(budget.available_permits(), len);
    }

    #[test]
    fn later_large_writes_merge_into_the_held_reservation() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(4 * 1024 * 1024));
        let mut message = message(&pool, &budget, INLINE, 4 * 1024 * 1024);
        message.write_all(&[1; INLINE]).unwrap();
        // The rounded capacity of the unfinished last block grows with it.
        for _ in 0..3 {
            message.write_all(&[2; 64 * 1024]).unwrap();
        }
        message.seal().unwrap();
        let body = remote(&message.encoded);
        assert_eq!(body.len(), INLINE + 3 * 64 * 1024);
        assert_eq!(body.blocks.len(), 1);
        let held = held_capacity(body);
        assert_eq!(body.permit.num_permits(), held);
        assert_eq!(budget.available_permits() + held, 4 * 1024 * 1024);
        assert_eq!(concatenated(body).len(), INLINE + 3 * 64 * 1024);
        drop(message);
        assert_eq!(budget.available_permits(), 4 * 1024 * 1024);
    }

    #[test]
    fn exact_negotiated_limit_is_accepted_and_overflow_does_not_change_message() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(128 * 1024));
        let mut message = message(&pool, &budget, INLINE, 64 * 1024);
        message.write_all(&[73; 64 * 1024]).unwrap();
        let held = remote(&message.encoded).permit.num_permits();
        assert!(message.write_all(&[74]).is_err());
        message.seal().unwrap();
        assert_eq!(concatenated(remote(&message.encoded)), vec![73; 64 * 1024]);
        assert_eq!(budget.available_permits(), 128 * 1024 - held);
        drop(message);
        assert_eq!(budget.available_permits(), 128 * 1024);
    }

    #[test]
    fn peer_without_rendezvous_capability_cannot_exceed_inline_limit() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(128 * 1024));
        let mut message = message(&pool, &budget, INLINE, INLINE);
        message.write_all(&[29; INLINE]).unwrap();
        assert!(message.write_all(&[30]).is_err());
        assert_eq!(&inline(&mut message.encoded).buffer[..], &[29; INLINE]);
        assert_eq!(budget.available_permits(), 128 * 1024);
    }

    #[test]
    fn failed_chunk_reservation_preserves_existing_bytes_and_budget() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(64 << 10));
        let mut message = message(&pool, &budget, INLINE, 256 * 1024);
        message.write_all(&[43; INLINE]).unwrap();
        message.write_all(&[44]).unwrap();
        assert_eq!(budget.available_permits(), 0);
        assert!(message.write_all(&[45; 64 << 10]).is_err());
        message.seal().unwrap();
        let mut expected = vec![43; INLINE];
        expected.push(44);
        assert_eq!(concatenated(remote(&message.encoded)), expected);
        assert_eq!(remote(&message.encoded).blocks.len(), 1);
        assert_eq!(budget.available_permits(), 0);
        drop(message);
        assert_eq!(budget.available_permits(), 64 << 10);
    }

    #[test]
    fn first_large_allocation_failure_does_not_hold_partial_budget() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(INLINE));
        let mut message = message(&pool, &budget, INLINE, 256 * 1024);
        message.write_all(&[11; INLINE]).unwrap();
        assert!(message.write_all(&[12]).is_err());
        assert_eq!(inline(&mut message.encoded).buffer.len(), INLINE);
        assert_eq!(budget.available_permits(), INLINE);
    }

    #[test]
    fn refreshing_timeout_preserves_payload_across_messagepack_integer_widths() {
        let pool = pool();
        for use_msgpack in [true, false] {
            let budget = Arc::new(Semaphore::new(128 * 1024));
            let mut message = message(&pool, &budget, INLINE, 256 * 1024);
            let calls = AtomicUsize::new(0);
            let chunks = vec!["payload with \"quotes\", \\slashes and \nnewlines".repeat(16)];
            let value = CountedPayload {
                calls: &calls,
                chunks: &chunks,
            };
            let mut meta = MsgMeta::request(
                "Timeout/test".into(),
                27,
                PayloadFormat::from_use_msgpack(use_msgpack),
            )
            .with_timeout_ms(u32::MAX);
            if use_msgpack {
                meta.metadata.insert("large", [0xff; 4096]).unwrap();
            }
            meta.serialize_to(&value, &mut message).unwrap();
            let frame = inline(&mut message.encoded);
            let original_payload = frame.buffer[frame.payload_offset..].to_vec();

            for timeout in [u32::MAX - 1, 65536, 65535, 256, 255, 128, 127, 1, 0] {
                meta.timeout_ms = timeout;
                frame.refresh_timeout(&meta).unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                let buffer = &frame.buffer;
                assert_eq!(&buffer[frame.payload_offset..], original_payload.as_slice());
                assert_eq!(
                    u32::from_be_bytes(buffer[4..HEADER_LEN].try_into().unwrap()) as usize,
                    buffer.len() - HEADER_LEN
                );
                assert_eq!(&buffer[..4], &frame::MAGIC_NUM.to_be_bytes());
                assert_eq!(
                    buffer.as_ref(),
                    frame::encode(&meta, &chunks).unwrap().as_ref()
                );
                let meta_len =
                    u32::from_be_bytes(buffer[HEADER_LEN..HEADER_LEN + 4].try_into().unwrap())
                        as usize;
                assert_eq!(frame.payload_offset, HEADER_LEN + 4 + meta_len);
                let decoded =
                    Message::parse(Bytes::copy_from_slice(&buffer[HEADER_LEN..])).unwrap();
                assert_eq!(decoded.meta, meta);
                assert_eq!(
                    decoded.payload.deserialize::<Vec<String>>(&meta).unwrap(),
                    chunks
                );
            }
            assert_eq!(budget.available_permits(), 128 * 1024);
        }
    }

    #[test]
    fn metadata_growth_during_timeout_refresh_preserves_encoded_message() {
        let pool = pool();
        let budget = Arc::new(Semaphore::new(128 * 1024));
        let mut message = message(&pool, &budget, INLINE, 256 * 1024);
        let mut meta =
            MsgMeta::request(Default::default(), 0, PayloadFormat::MessagePack).with_timeout_ms(1);
        meta.serialize_to(&"payload", &mut message).unwrap();
        let frame = inline(&mut message.encoded);
        let original = frame.buffer.to_vec();
        let payload_offset = frame.payload_offset;
        meta.timeout_ms = u32::MAX;
        assert_eq!(
            frame.refresh_timeout(&meta).unwrap_err().kind,
            ErrorKind::SerializeFailed
        );
        assert_eq!(&frame.buffer[..], original.as_slice());
        assert_eq!(frame.payload_offset, payload_offset);
    }
}
