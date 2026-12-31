//! RX storage belongs to a single SDK connection. READs land in a registered
//! buffer. The final Bytes owner in the SDK returns it to the daemon.
use super::{Attachments, Completion, Peer};
use crate::{
    Buffer, BufferPool, MsgMeta, Payload, ReplyHeader, Waiter,
    managed::protocol::{Control, Descriptor, Op, SHARE_AT, SHARE_SEND_REPLY_AT, invalid},
};
use crate::{Context, Socket, State, rdma::RdmaSocket};
use ruapc_bufpool::managed::rx;
use ruapc_wire::BODY_CHUNK_SIZE;
use std::{
    convert::identity,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{
    sync::{Mutex, OwnedMutexGuard},
    task::{JoinHandle, spawn_blocking},
};

#[derive(Debug)]
pub(crate) enum Receipt {
    Reused { grant: u64, len: u32 },
    Rx(rx::Publication),
}

// A failed registration or an exhausted aggregate budget must not cause
// a blocking job per reply. Existing allocations and smaller roots can
// still serve traffic while this size class backs off.
type Refusal = Option<(usize, Instant)>;

pub(super) struct Replies {
    pub pool: Arc<rx::Pool>,
    limit: usize,
    used: AtomicBool,
    maintenance: Arc<Mutex<Refusal>>,
}

impl Replies {
    pub(super) fn new(pool: Arc<rx::Pool>, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            pool,
            limit,
            used: false.into(),
            maintenance: Default::default(),
        })
    }

    fn ready(&self, len: usize) -> Option<Buffer> {
        if !self.used.load(Ordering::Relaxed) {
            self.used.store(true, Ordering::Relaxed);
        }
        self.pool.try_allocate(len)
    }

    fn grow<T: Send + 'static>(
        &self,
        mut guard: OwnedMutexGuard<Refusal>,
        len: usize,
        capacity: usize,
        finish: impl FnOnce(Option<Buffer>) -> T + Send + 'static,
    ) -> Option<JoinHandle<T>> {
        if self.pool.allocated_memory() >= self.limit
            || capacity > self.limit
            || guard.is_some_and(|(size, by)| capacity >= size && Instant::now() < by)
        {
            return None;
        }
        let pool = self.pool.clone();
        Some(spawn_blocking(move || {
            let buffer = pool.allocate(len).ok();
            if buffer.is_none() {
                *guard = Some((capacity, Instant::now() + Duration::from_millis(50)));
            }
            finish(buffer)
        }))
    }

    async fn read_group(
        self: &Arc<Self>,
        len: usize,
        capacity: usize,
        deadline: Instant,
        wanted: impl Fn() -> bool + Send + 'static,
    ) -> Option<Vec<Buffer>> {
        let sizes = (0..len)
            .step_by(BODY_CHUNK_SIZE)
            .map(move |start| (len - start).min(BODY_CHUNK_SIZE));
        // Reuse a complete group even during unrelated registration or retirement.
        // A miss drops the partial group before waiting for the growth lock.
        let mut buffers = Vec::with_capacity(sizes.len());
        for size in sizes.clone() {
            if Instant::now() >= deadline {
                return None;
            }
            let Some(buffer) = self.ready(size) else {
                break;
            };
            buffers.push(buffer);
        }
        if buffers.len() == sizes.len() {
            return Some(buffers);
        }
        buffers.clear();
        let wanted = move || Instant::now() < deadline && wanted();
        let acquire = async {
            let mut guard = self.maintenance.clone().lock_owned().await;
            if !wanted() {
                return None;
            }
            let rx = self.clone();
            let cancel = tokio_util::sync::CancellationToken::new();
            let _cancel_on_drop = cancel.clone().drop_guard();
            spawn_blocking(move || {
                for size in sizes {
                    if cancel.is_cancelled() || !wanted() {
                        return None;
                    }
                    if let Some(b) = rx.ready(size) {
                        buffers.push(b);
                    } else {
                        if guard.is_some_and(|(n, by)| capacity >= n && Instant::now() < by) {
                            return None;
                        }
                        let Ok(b) = rx.pool.allocate(size) else {
                            *guard = Some((capacity, Instant::now() + Duration::from_millis(50)));
                            return None;
                        };
                        buffers.push(b);
                    }
                }
                Some(buffers)
            })
            .await
            .ok()
            .flatten()
        };
        tokio::time::timeout_at(deadline.into(), acquire)
            .await
            .ok()?
    }

    pub(super) fn retire_idle(&self) {
        if !self.used.swap(false, Ordering::Relaxed)
            && self.pool.allocated_memory() > 0
            && let Ok(mut guard) = self.maintenance.clone().try_lock_owned()
        {
            let pool = self.pool.clone();
            spawn_blocking(move || {
                if pool.release_idle() {
                    *guard = None;
                }
            });
        }
    }

    fn warm(&self, len: usize) -> Option<JoinHandle<()>> {
        let guard = self.maintenance.clone().try_lock_owned().ok()?;
        let capacity = BufferPool::allocation_capacity(len).ok()?;
        // A detached task can retain its output after unlocking maintenance.
        // Return the warmup buffer to the pool while the guard is still held.
        self.grow(guard, len, capacity, drop)
    }

    fn copy(&self, bytes: &[u8]) -> Option<Receipt> {
        if bytes.len() < SHARE_SEND_REPLY_AT || bytes.len() > self.limit {
            return None;
        }
        let Some(mut buffer) = self.ready(bytes.len()) else {
            // Deliver cold SENDs on the ring. Never wait for registration
            // while dispatching CQ completions.
            drop(self.warm(bytes.len()));
            return None;
        };
        buffer.copy_from_slice(bytes);
        self.pool.publish(buffer).ok().map(Receipt::Rx)
    }
}

pub(super) enum CallbackBody {
    Inline(Payload),
    Shared {
        bytes: usize,
        publication: rx::Publication,
    },
}

impl CallbackBody {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Inline(p) => p.len(),
            Self::Shared { bytes, .. } => *bytes,
        }
    }
}

pub(crate) struct Destination(Arc<Attachments>);
impl Destination {
    /// A reply matches its waiter. A multi-block reverse request belongs
    /// to its parent only when no daemon service implements that method.
    pub(crate) fn route(
        state: &State,
        meta: &MsgMeta,
        conn: u64,
        len: usize,
    ) -> Option<(u64, Arc<Attachments>, Instant)> {
        let id = if meta.is_rsp() {
            meta.msgid
        } else if len > ruapc_wire::BODY_CHUNK_SIZE
            && meta.is_req()
            && let Some(parent) = meta.parent_msgid
            && !state.router.has_method(&meta.method)
        {
            parent.get()
        } else {
            return None;
        };
        state
            .waiter
            .managed_route(id, conn)
            .map(|(route, by)| (id, route, by))
    }

    // Recheck the original owner after confirmation, before publishing anything.
    pub(crate) fn callback_deadline(
        &self,
        state: &State,
        meta: &MsgMeta,
        conn: u64,
        deadline: Instant,
    ) -> Option<Instant> {
        let (owner, by) = state.waiter.managed_route(meta.parent_msgid?.get(), conn)?;
        Arc::ptr_eq(&owner, &self.0).then_some(deadline.min(by))
    }

    pub(crate) fn deliver_callback(
        self,
        socket: &Arc<RdmaSocket>,
        state: &Arc<State>,
        meta: MsgMeta,
        by: Instant,
        buffers: Vec<Buffer>,
    ) -> crate::Result<()> {
        let Some(ctx) = Context::server_ctx_until(state, &Socket::RDMA(socket.clone()), meta, by)
        else {
            return Ok(());
        };
        let bytes = buffers.iter().map(|b| b.len()).sum();
        let publication = self
            .0
            .peer
            .replies
            .pool
            .publish_group(buffers)
            .map_err(invalid)?;
        self.0.peer.worker.clone().callback(
            self.0,
            ctx,
            CallbackBody::Shared { bytes, publication },
        );
        Ok(())
    }

    // Called only after the owned READ has settled and validation succeeded.
    pub(crate) fn deliver(
        self,
        waiter: &Waiter,
        conn_id: u64,
        meta: MsgMeta,
        buffers: Vec<Buffer>,
    ) {
        let receipt = self
            .0
            .peer
            .replies
            .pool
            .publish_group(buffers)
            .map(Receipt::Rx)
            .map_err(invalid);
        waiter.post_managed(conn_id, meta, &self.0, receipt);
    }
}

impl Attachments {
    // Reuse a settled TX grant only if it is still claimable. A rendezvous
    // never waits on that grant or depends on a predicted reply size.
    pub(super) fn place(&self, completion: Completion) -> Completion {
        if let Completion::Inline { header, payload } = &completion
            && let Some(request) = self.request
            && payload.len() >= SHARE_AT
            && payload.len() as u64 <= request.len
            && let Ok(mut buffers) = self.peer.arenas.claim(&[request])
        {
            let len = payload.len();
            let mut offset = 0;
            for part in payload.segments() {
                buffers[0][offset..offset + part.len()].copy_from_slice(part);
                offset += part.len();
            }
            return Completion::Shared {
                header: *header,
                receipt: Receipt::Reused {
                    grant: request.grant,
                    len: len as u32,
                },
            };
        }
        completion
    }

    pub(crate) async fn read_destination(
        self: &Arc<Self>,
        len: usize,
        capacity: usize,
        deadline: Instant,
        wanted: impl Fn() -> bool + Send + 'static,
    ) -> Option<(Vec<Buffer>, Destination)> {
        let rx = &self.peer.replies;
        if len < SHARE_AT || capacity > rx.limit || Instant::now() >= deadline {
            return None;
        }
        if len > BODY_CHUNK_SIZE {
            let buffers = rx.read_group(len, capacity, deadline, wanted).await?;
            return Some((buffers, Destination(self.clone())));
        }
        let buffer = match rx.ready(len) {
            Some(b) => b,
            None => {
                let grow = async {
                    let guard = rx.maintenance.clone().lock_owned().await;
                    if Instant::now() >= deadline || !wanted() {
                        return None;
                    }
                    if let Some(b) = rx.ready(len) {
                        return Some(b);
                    }
                    rx.grow(guard, len, capacity, identity)?
                        .await
                        .ok()
                        .flatten()
                };
                tokio::time::timeout_at(deadline.into(), grow)
                    .await
                    .ok()??
            }
        };
        Some((vec![buffer], Destination(self.clone())))
    }
}

impl Peer {
    pub(super) fn respond(&self, id: u64, result: crate::Result<Completion>) {
        let (control, body, published) = match result {
            Ok(Completion::Inline { header, payload }) => {
                if let Some(receipt) = payload
                    .contiguous()
                    .and_then(|bytes| self.replies.copy(bytes))
                {
                    receipt.frame(id, header)
                } else {
                    (Op(Descriptor::Reply { id, header }), payload, None)
                }
            }
            Ok(Completion::Shared { header, receipt }) => receipt.frame(id, header),
            Err(error) => (Control::Failed { id, error }, Payload::empty(), None),
        };
        match self.tx.send_received(control, body) {
            Ok(()) => {
                if let Some(p) = published {
                    p.commit();
                }
            }
            // The RPC may have executed. Use the reserved control path for errors.
            Err(error) => self.tx.notify(Control::Failed { id, error }),
        }
    }
}

impl Receipt {
    fn frame(self, id: u64, header: ReplyHeader) -> (Control, Payload, Option<rx::Publication>) {
        match self {
            Self::Reused { grant, len } => (
                Op(Descriptor::SharedReply {
                    id,
                    header,
                    grant,
                    len,
                }),
                Payload::empty(),
                None,
            ),
            Self::Rx(mut p) => {
                let (generation, slot, len) = p.descriptor();
                let descriptor = match p.take_group_descriptor() {
                    Some(parts) => Descriptor::RxGroup {
                        id,
                        header,
                        generation,
                        parts,
                    },
                    None => Descriptor::RxReply {
                        id,
                        header,
                        generation,
                        slot,
                        len,
                    },
                };
                (Op(descriptor), Payload::empty(), Some(p))
            }
        }
    }
}
#[cfg(test)]
pub(super) fn pair() -> (Arc<Replies>, rx::Reader) {
    use ruapc_bufpool::managed::ArenaBudget;
    use std::os::unix::net::UnixStream;
    let (a, b) = UnixStream::pair().unwrap();
    let reader = std::thread::spawn(move || rx::Reader::accept(&b).unwrap());
    let limit = 2 * BODY_CHUNK_SIZE;
    let pool = rx::Pool::offer(&a, vec![], limit, ArenaBudget::new(limit)).unwrap();
    (Replies::new(pool, limit), reader.join().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cold_send_warms_once_and_idle_retirement_waits_for_last_sdk_slice() {
        let (replies, reader) = pair();
        let data = vec![0x4a; SHARE_SEND_REPLY_AT];
        assert!(replies.copy(&data).is_none());
        drop(replies.maintenance.lock().await);
        let Some(Receipt::Rx(publication)) = replies.copy(&data) else {
            panic!("expected a warm RX copy")
        };
        let (generation, slot, len) = publication.descriptor();
        publication.commit();
        let bytes = reader.take(generation, slot, len).unwrap();
        assert_eq!(bytes.as_ref(), data);
        let view = bytes.slice(10..);
        drop(bytes);
        replies.retire_idle();
        replies.retire_idle();
        drop(replies.maintenance.lock().await);
        assert_ne!(replies.pool.allocated_memory(), 0);
        assert_eq!(view.as_ref(), &data[10..]);
        drop(view);
        replies.retire_idle();
        drop(replies.maintenance.lock().await);
        assert_eq!(replies.pool.allocated_memory(), 0);
    }

    #[tokio::test]
    async fn warmup_returns_the_buffer_before_unlocking_maintenance() {
        let (replies, _reader) = pair();
        let warmup = replies.warm(SHARE_SEND_REPLY_AT).unwrap();
        // Keep the task result alive until retirement has inspected the pool.
        drop(replies.maintenance.lock().await);
        assert_ne!(replies.pool.allocated_memory(), 0);
        assert!(replies.pool.release_idle());
        warmup.await.unwrap();
    }

    #[tokio::test]
    async fn warm_groups_bypass_maintenance_and_partial_groups_release_their_prefix() {
        use futures_util::{FutureExt, poll};
        let (rx, _reader) = pair();
        let capacity = 2 * BODY_CHUNK_SIZE;
        let len = BODY_CHUNK_SIZE + 1;
        let by = Instant::now() + Duration::from_secs(30);
        let first = rx.pool.allocate(BODY_CHUNK_SIZE).unwrap();
        let tail = rx.pool.allocate(1).unwrap();
        drop((first, tail));

        let _maintenance = rx.maintenance.lock().await;
        let mut group = rx
            .read_group(len, capacity, by, || true)
            .now_or_never()
            .unwrap()
            .unwrap();
        assert_eq!(group[0].len(), BODY_CHUNK_SIZE);
        assert_eq!(group[1].len(), 1);
        drop(group.remove(0));
        // Hold the tail's root. A two-full-block request has just one warm block.
        let mut cold = std::pin::pin!(rx.read_group(capacity, capacity, by, || true));
        assert!(poll!(&mut cold).is_pending());
        assert!(rx.ready(BODY_CHUNK_SIZE).is_some());
    }

    #[tokio::test]
    async fn cancelled_group_skips_cold_growth_and_releases_partial_blocks() {
        use futures_util::poll;
        let (rx, _reader) = pair();
        let size = 2 * BODY_CHUNK_SIZE;
        let by = Instant::now() + Duration::from_secs(10);
        let guard = rx.maintenance.lock().await;
        let live = Arc::new(AtomicBool::new(true));
        let want = live.clone();
        let mut waiting =
            std::pin::pin!(rx.read_group(size, size, by, move || want.load(Ordering::Acquire)));
        assert!(poll!(&mut waiting).is_pending());
        live.store(false, Ordering::Release);
        drop(guard);
        // The waiter disappeared while blocked on maintenance. Skip even
        // queueing a growth worker once the lock is ours.
        assert!(matches!(poll!(&mut waiting), std::task::Poll::Ready(None)));
        assert_eq!(rx.pool.allocated_memory(), 0);

        // Revoke interest after the first root is installed. The request
        // stops before registering its second root and returns the partial group.
        let pool = rx.pool.clone();
        let partial = rx
            .read_group(size, size, by, move || pool.allocated_memory() == 0)
            .await;
        assert!(partial.is_none());
        assert_eq!(rx.pool.allocated_memory(), BODY_CHUNK_SIZE);
        assert!(rx.ready(BODY_CHUNK_SIZE).is_some());
        let complete = rx.read_group(size, size, by, || true).await.unwrap();
        assert_eq!(complete.len(), 2);
    }

    #[tokio::test]
    async fn growth_backoff_leaves_smaller_allocations_available() {
        let (replies, _reader) = pair();
        let lock = || replies.maintenance.clone().lock_owned();
        let grow = |guard, len| replies.grow(guard, len, len, identity);
        *lock().await = Some((1 << 20, Instant::now() + Duration::from_secs(20)));
        assert!(grow(lock().await, 1 << 20).is_none());
        let small = grow(lock().await, SHARE_SEND_REPLY_AT)
            .unwrap()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(small.len(), SHARE_SEND_REPLY_AT);
        drop(small);
        assert!(replies.ready(SHARE_SEND_REPLY_AT).is_some());
    }
}
