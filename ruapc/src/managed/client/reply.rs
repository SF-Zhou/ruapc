//! IPC replies carry bytes, own a daemon RX view, or reuse the caller's
//! request grant after the final transport claim is released.
use super::Link;
use crate::{
    ReplyHeader, Result,
    managed::{
        Grant,
        protocol::{READ_ACK, STAGING_IDLE, invalid},
    },
};
use bytes::Bytes;
use std::sync::atomic::Ordering;

pub(super) enum Response {
    Inline(ReplyHeader, crate::Payload),
    Rx(ReplyHeader, Bytes),
    Reused {
        header: ReplyHeader,
        generation: u64,
        len: usize,
    },
}

impl Response {
    pub(super) fn check_read_ack(self) -> Result<()> {
        match self {
            Self::Inline(READ_ACK, data) if data.is_empty() => Ok(()),
            _ => Err(invalid("expected empty callback READ acknowledgement")),
        }
    }
}

pub(super) fn recover(grant: Option<Grant>, generation: u64, len: usize) -> Result<Bytes> {
    let mut grant = grant.ok_or_else(|| invalid("missing reply grant"))?;
    let region = grant.regions()[0];
    if generation != region.grant || len == 0 || len as u64 > region.len {
        return Err(invalid("invalid shared reply"));
    }
    let mut buffers = grant
        .try_recover()
        .ok_or_else(|| invalid("reply still in use"))?;
    let mut buffer = buffers.pop().expect("one reply buffer");
    buffer.set_len(len);
    Ok(Bytes::from_owner(buffer))
}

impl Link {
    // One timer per state, independent of application traffic. Detach and
    // deregister on a blocking worker, at most one exchange in flight.
    pub(super) async fn reclaim_staging(&self) {
        loop {
            tokio::time::sleep(STAGING_IDLE).await;
            if !self.staging_used.swap(false, Ordering::Relaxed)
                && self.staging.allocated_memory() != 0
            {
                let pool = self.staging.clone();
                match tokio::task::spawn_blocking(move || pool.release_idle_staging()).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => tracing::warn!(%error, "staging release failed"),
                    Err(error) => tracing::warn!(%error, "staging worker failed"),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BufferPool, PayloadFormat, ReplyKind,
        managed::{grant::Reclaimer, protocol::SHARE_AT},
    };
    use ruapc_bufpool::managed::{ArenaServer, WriteGrant};
    use std::sync::Arc;
    use std::{os::unix::net::UnixStream, thread, time::Duration};

    const LIMIT: usize = 1 << 20;

    #[test]
    fn callback_read_requires_an_empty_inline_success() {
        Response::Inline(READ_ACK, Bytes::new().into())
            .check_read_ack()
            .unwrap();
        let error = ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::FrameworkError);
        let json = ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application);
        for other in [
            Response::Inline(error, Bytes::new().into()),
            Response::Inline(json, Bytes::new().into()),
            Response::Inline(READ_ACK, Bytes::from_static(b"unexpected").into()),
            Response::Rx(READ_ACK, Bytes::new()),
            Response::Reused {
                header: READ_ACK,
                generation: 1,
                len: 0,
            },
        ] {
            assert!(other.check_read_ack().is_err());
        }
    }

    fn pair() -> (Arc<BufferPool>, Arc<ArenaServer>) {
        let (client, daemon) = UnixStream::pair().unwrap();
        let pool = BufferPool::managed(client, LIMIT);
        let server = ArenaServer::new(Vec::new());
        let worker = server.clone();
        thread::spawn(move || worker.serve(daemon).unwrap());
        (pool, server)
    }

    fn grant(pool: &Arc<BufferPool>) -> Grant {
        let mut buffer = pool.allocate(LIMIT).unwrap();
        buffer.set_len(LIMIT);
        Reclaimer::new().track(WriteGrant::new(vec![buffer]).unwrap())
    }

    #[tokio::test]
    async fn recovered_bytes_retain_the_original_buffer_until_the_last_slice_drops() {
        let (pool, server) = pair();
        let mut original = pool.allocate(LIMIT).unwrap();
        original.set_len(LIMIT);
        let ptr = original.as_ptr();
        let grant = Reclaimer::new().track(WriteGrant::new(vec![original]).unwrap());
        let region = grant.regions()[0];
        let mut views = server.claim(&[region]).unwrap();
        views[0][..SHARE_AT].fill(0x6f);
        drop(views);

        let bytes = recover(Some(grant), region.grant, SHARE_AT).unwrap();
        assert_eq!(bytes.as_ptr(), ptr);
        assert_eq!(bytes.len(), SHARE_AT);
        assert!(bytes.iter().all(|&b| b == 0x6f));
        assert!(server.claim(&[region]).is_err());
        let view = bytes.slice(1..);
        drop(bytes);
        assert!(pool.allocate(LIMIT).is_err());
        drop(view);
        assert_eq!(pool.allocate(LIMIT).unwrap().as_ptr(), ptr);
    }

    #[tokio::test]
    async fn malformed_or_premature_receipts_never_publish_bytes() {
        let (pool, server) = pair();
        assert!(recover(None, 4, SHARE_AT).is_err());
        assert_eq!(pool.allocated_memory(), 0);
        for (delta, len) in [(4, SHARE_AT), (0, 0), (0, LIMIT + 1)] {
            let grant = grant(&pool);
            let region = grant.regions()[0];
            assert!(recover(Some(grant), region.grant + delta, len).is_err());
            assert!(server.claim(&[region]).is_err());
        }
        let grant = grant(&pool);
        let region = grant.regions()[0];
        let dma = server.claim(&[region]).unwrap();
        assert!(recover(Some(grant), region.grant, LIMIT).is_err());
        assert!(pool.allocate(LIMIT).is_err());
        drop(dma);
        assert!(server.claim(&[region]).is_err());
        tokio::time::timeout(Duration::from_secs(3), pool.async_allocate(LIMIT))
            .await
            .unwrap()
            .unwrap();
    }
}
