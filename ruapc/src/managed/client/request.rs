//! Serialize once. A small request stays inline. For a larger request the
//! serializer writes into the client's mapped, daemon-registered allocation.
//! On pool pressure continue in ordinary IPC storage without replaying serde.
use std::{
    io::{self, Write},
    sync::Arc,
};

use bytes::Bytes;
use ruapc_bufpool::managed::WriteGrant;
use ruapc_wire::{EncodePayload, frame::MAX_MSG_SIZE};
use serde::Serialize;

use super::Reclaimer;
use crate::{
    Buffer, BufferPool, PayloadFormat, Result,
    managed::{
        Grant,
        protocol::{HEADROOM, MAX_TAIL, MIN_SPLIT, SHARE_AT, invalid},
    },
};

pub(super) fn encode(
    value: &impl Serialize,
    format: PayloadFormat,
    pool: &Arc<BufferPool>,
    reclaimer: &Reclaimer,
) -> Result<(Bytes, Option<Grant>)> {
    let mut writer = Writer {
        pool: Some(pool),
        inline: Vec::with_capacity(64),
        shared: None,
    };
    value.encode_payload(format, &mut writer)?;
    match writer.shared {
        Some(buffer) => {
            let grant = WriteGrant::new(vec![buffer]).map_err(|(error, _)| invalid(error))?;
            Ok((writer.inline.into(), Some(reclaimer.track(grant))))
        }
        None => Ok((writer.inline.into(), None)),
    }
}

struct Writer<'a> {
    pool: Option<&'a Arc<BufferPool>>,
    inline: Vec<u8>,
    shared: Option<Buffer>,
}

impl Write for Writer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        let len = match &mut self.shared {
            Some(buffer) if bytes.len() <= buffer.capacity() - buffer.len() => {
                return buffer.extend_from_slice(bytes);
            }
            Some(buffer) => buffer.len() - HEADROOM + self.inline.len(),
            None => self.inline.len(),
        };
        if bytes.len() > MAX_MSG_SIZE - len {
            return Err(io::Error::other("serialized request exceeds IPC limit"));
        }
        let end = len + bytes.len();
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

impl Writer<'_> {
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
                let (tail, grant) = encode(&value, format, &pool, &Reclaimer::new()).unwrap();
                if size < SHARE_AT {
                    assert!(grant.is_none());
                    assert_eq!(tail, expected);
                    continue;
                }
                let grant = grant.unwrap();
                let view = server.claim(grant.regions()).unwrap();
                let body = &view[0][HEADROOM..];
                assert_eq!(body, &expected[..body.len()]);
                assert_eq!(tail, &expected[body.len()..]);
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
        let mut writer = Writer {
            pool: Some(&pool),
            inline: Vec::new(),
            shared: None,
        };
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
    async fn cancellation_seals_immediately_but_cannot_recycle_a_claimed_payload() {
        let (pool, server) = pair(1 << 20);
        let (_, grant) = encode(
            &"x".repeat(512 << 10),
            PayloadFormat::MessagePack,
            &pool,
            &Reclaimer::new(),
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
