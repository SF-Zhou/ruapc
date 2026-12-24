//! Hard failure hands the session the two software queues, never an SQ
//! buffer. Decode here so normal admission and the CQ loop need neither
//! per-request tracking nor knowledge of packed daemon frame boundaries.

use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
};

use bytes::Bytes;
use futures_util::{FutureExt, Stream, StreamExt, stream};
use ruapc_wire::{EncodedPayload, RdmaBinding, frame::decode_owned_frames};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use super::RdmaSession;
use crate::{
    Buffer, ErrorKind, Message, Result, State,
    rdma::{RdmaBandwidthLimiter, RdmaSocket},
    sockets::SendRequest,
};

impl RdmaSession {
    /// Called by the sole consumer after the path has stopped accepting
    /// work. Close before counting: a previously granted permit can still
    /// publish, including the suffix of an already accepted gather.
    pub(crate) fn recover_pending(
        self: &Arc<Self>,
        state: &Arc<State>,
        failed: &RdmaSocket,
        staged: VecDeque<Buffer>,
        mut ingress: mpsc::Receiver<Buffer>,
    ) {
        ingress.close();
        let count = staged.len() + ingress.max_capacity() - ingress.capacity();
        // Closure may still be between set_error and detach. A sibling
        // can join until the last detach actually closes the session.
        if count == 0 || self.members.load().all.is_empty() {
            return;
        }
        // Message IDs are local to a waiter. Only the owner may recover this queue.
        if !std::ptr::eq(self.waiter.as_ptr(), Arc::as_ptr(&state.waiter)) {
            return;
        }
        // At most one full two-stage backlog may wait for activation,
        // pacing or target queue capacity across all failed members.
        let capacity = self
            .recovery
            .get_or_init(|| Arc::new(Semaphore::new(2 * ingress.max_capacity())))
            .clone()
            .try_acquire_many_owned(count as u32)
            .ok();
        let supervisor = state.socket_pool.task_supervisor_handle();
        let recovery = Recovery {
            session: self.clone(),
            state: state.clone(),
            device: failed.queue_pair.device_index,
            port: failed.bandwidth_limiter.clone(),
        };
        let path_id = failed.conn_id;
        supervisor.try_spawn(async move {
            let admitted = capacity.is_some();
            let frames = recovery_buffers(staged, ingress, capacity)
                .flat_map(|buffer| stream::iter(session_messages(buffer)));
            // A blocked attachment export must not serialize the entire
            // backlog. Bound concurrent work without spawning per request.
            let mut results = std::pin::pin!(
                frames
                    .map(|message| recovery.submit(message, admitted))
                    .buffer_unordered(16)
            );
            let mut moved = 0;
            let mut replies = 0;
            let mut rejected = 0;
            while let Some(result) = results.next().await {
                match result {
                    Outcome::Request => moved += 1,
                    Outcome::Reply => replies += 1,
                    Outcome::Skipped => {}
                    Outcome::Rejected => rejected += 1,
                }
                tokio::task::consume_budget().await;
            }
            tracing::info!(
                session_id = recovery.session.conn_id,
                path_id,
                moved,
                replies,
                rejected,
                "RDMA session recovered unposted requests"
            );
        });
    }
}

// Bind each slot to the same owner as the imported grant and packed payload
// slices. Even when messages finish out of order the last one frees the slot.
struct RecoveryBuffer {
    buffer: Buffer,
    _slot: Option<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for RecoveryBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.buffer
    }
}

fn recovery_buffers(
    staged: VecDeque<Buffer>,
    ingress: mpsc::Receiver<Buffer>,
    capacity: Option<OwnedSemaphorePermit>,
) -> impl Stream<Item = RecoveryBuffer> {
    stream::unfold(
        (staged, ingress, capacity),
        |(mut staged, mut rx, mut remaining)| async move {
            let buffer = match staged.pop_front() {
                Some(buffer) => buffer,
                // End of ingress releases unused slots from cancelled producers,
                // even if earlier messages are still waiting for admission.
                None => rx.recv().await?,
            };
            let slot = remaining
                .as_mut()
                .map(|slots| slots.split(1).expect("closed queue was fully reserved"));
            Some((
                RecoveryBuffer {
                    buffer,
                    _slot: slot,
                },
                (staged, rx, remaining),
            ))
        },
    )
}

fn session_messages(buffer: RecoveryBuffer) -> Vec<Message> {
    let mut messages = Vec::new();
    let result: Result<()> = decode_owned_frames(Bytes::from_owner(buffer), |bytes| {
        let message = Message::parse(bytes)?;
        let meta = &message.meta;
        if meta.rdma_binding() != RdmaBinding::Session {
            return Ok(());
        }
        if meta.is_req() {
            RdmaSocket::validate_request_binding(&meta.method, RdmaBinding::Session)?;
            messages.push(message);
        } else if meta.is_rsp() && meta.read_regions.is_empty() && meta.write_len == 0 {
            messages.push(message);
        }
        Ok(())
    });
    if let Err(error) = result {
        tracing::warn!(%error, "invalid queued RDMA frame");
    }
    messages
}

enum Outcome {
    Request,
    Reply,
    Skipped,
    Rejected,
}

/// Keep the registration and accounting identity, not the failed QP.
struct Recovery {
    session: Arc<RdmaSession>,
    state: Arc<State>,
    device: usize,
    port: Arc<RdmaBandwidthLimiter>,
}

impl Recovery {
    async fn submit(&self, mut message: Message, admitted: bool) -> Outcome {
        if !message.meta.is_req() {
            // Replies carry a peer ID, never a local waiter or a recoverable
            // deadline. Only take immediately available capacity. Dropping a
            // pending send before admission cannot publish a second reply.
            if admitted
                && self
                    .session
                    .respond(
                        &Weak::new(),
                        &mut message.meta,
                        EncodedPayload(message.payload.as_slice()),
                        &self.state,
                        None,
                    )
                    .now_or_never()
                    .is_some_and(|result| result.is_ok())
            {
                return Outcome::Reply;
            }
            return Outcome::Rejected;
        }
        let id = message.meta.msgid;
        let conn = self.session.conn_id;
        let waiter = &self.state.waiter;
        let Some(request) = SendRequest::resume(waiter, conn, id) else {
            return Outcome::Skipped;
        };
        let result = if admitted {
            self.route(&message, &request).await
        } else {
            Err(ErrorKind::Overloaded.into())
        };
        if let Err(error) = result {
            tracing::debug!(session_id = conn, msgid = id, %error, "failed to move unposted request");
            waiter.fail_unposted(id, conn, error);
            return Outcome::Rejected;
        }
        Outcome::Request
    }

    async fn route(&self, message: &Message, request: &SendRequest<'_>) -> Result<()> {
        let deadline = request.deadline().expect("request waiter");
        let waiter = &self.state.waiter;
        let conn = self.session.conn_id;
        let id = message.meta.msgid;
        #[cfg(target_os = "linux")]
        let device_bound = waiter
            .completions
            .get()
            .is_some_and(|slots| slots.device_bound(id, conn));
        #[cfg(not(target_os = "linux"))]
        let device_bound = false;
        loop {
            request.check()?;
            let path = self.session.acquire(Some(deadline)).await?;
            let path = if device_bound && path.queue_pair.device_index != self.device {
                self.session
                    .select_where(0, |s| {
                        s.queue_pair.device_index == self.device
                            && !s.should_reroute(RdmaBinding::Session)
                    })
                    .ok_or(ErrorKind::ConnectionClosed)?
            } else {
                path
            };
            let mut meta = message.meta.clone();
            // The ingress hint on the receiver will name this new port.
            // A READ must not use a key or bandwidth grant from another one.
            if !meta.read_regions.is_empty()
                && (self.device != path.queue_pair.device_index
                    || !Arc::ptr_eq(&self.port, &path.bandwidth_limiter))
            {
                let (source, _) = waiter.read_source(id, conn).ok_or(ErrorKind::Timeout)?;
                let export = source.regions(
                    path.queue_pair.device_index,
                    &path.bandwidth_limiter,
                    deadline,
                    false,
                );
                let regions = tokio::select! {
                    biased;
                    () = path.send_closed(RdmaBinding::Session) => continue,
                    result = export => result?,
                };
                meta.read_regions = regions.into_iter().collect();
            }
            // The write length stays valid on every path. The local READ
            // destinations still need registration on the replacement device.
            if meta.write_len != 0 && self.device != path.queue_pair.device_index {
                waiter
                    .write_target(id, conn)
                    .ok_or(ErrorKind::Timeout)?
                    .check_registration(path.queue_pair.device_index)?;
            }
            match path
                .resume_unposted(&mut meta, message.payload.as_slice(), request)
                .await
            {
                Err(error) if path.can_move_submission(RdmaBinding::Session, &error) => continue,
                result => return result,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        MsgFlags, MsgMeta, rdma::test_utils::RdmaConnection, remote_memory::WriteTarget,
        task::MemoryRoutes,
    };
    use ruapc_bufpool::BufferPoolBuilder;
    use ruapc_memory::BufferSet;
    use ruapc_wire::frame::append_message;
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn unregistered_write_target_fails_before_resubmission() {
        let connection = RdmaConnection::establish().await;
        let path = &connection.socket;
        let state = &connection.context.state;
        // Start at the recovery boundary. Only the replacement QP needs
        // to exist, so a single RXE device can exercise the NIC change.
        let recovery = Recovery {
            session: path.session.clone(),
            state: state.clone(),
            device: path.queue_pair.device_index + 1,
            port: path.bandwidth_limiter.clone(),
        };
        let pool = BufferPoolBuilder::new(Vec::new()).build();
        let mut buffer = pool.allocate(4).unwrap();
        buffer.set_len(4);
        buffer.copy_from_slice(b"keep");
        let target = WriteTarget::new(BufferSet::new(vec![buffer]));
        let (msgid, reply) = state.waiter.alloc_until(
            Instant::now() + Duration::from_secs(5),
            MemoryRoutes {
                write_target: Some(target.clone()),
                ..Default::default()
            },
        );
        state.waiter.bind_connection(msgid, path.session.conn_id);
        let message = Message {
            meta: MsgMeta {
                msgid,
                flags: MsgFlags::IsReq,
                method: "Echo/run".into(),
                write_len: target.write_len(),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(matches!(
            recovery.submit(message, true).await,
            Outcome::Rejected
        ));
        let error = reply.recv().await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        let recovered = target.seal_now().unwrap();
        assert_eq!(recovered[0].as_slice(), b"keep");
        let missing = recovered[0]
            .memory_key(path.queue_pair.device_index)
            .unwrap_err();
        assert_eq!(error.msg, missing.to_string());
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn packed_messages_share_a_recovery_slot_until_the_last_one_finishes() {
        let pool = BufferPoolBuilder::new(Vec::new()).build();
        let mut packed = pool.allocate(512).unwrap();
        packed.set_len(0);
        for msgid in [1, 2] {
            let meta = MsgMeta {
                msgid,
                flags: MsgFlags::IsReq,
                method: "Echo/run".into(),
                ..Default::default()
            };
            // Even a payload with no bytes must keep its slot during routing.
            append_message(&mut packed, &meta, EncodedPayload(&[])).unwrap();
        }
        let (tx, mut rx) = mpsc::channel(2);
        let late = tx.try_reserve().unwrap();
        let cancelled = tx.try_reserve().unwrap();
        rx.close();
        let slots = Arc::new(Semaphore::new(3));
        let capacity = slots.clone().try_acquire_many_owned(3).unwrap();
        let mut frames = std::pin::pin!(recovery_buffers([packed].into(), rx, Some(capacity)));
        let mut messages = session_messages(frames.next().await.unwrap());
        assert_eq!(messages.len(), 2);
        drop(messages.pop().unwrap());
        assert_eq!(slots.available_permits(), 0);

        // A discarded buffer and a cancelled producer release their own
        // slots even while a message from the staged FIFO is still live.
        let mut malformed = pool.allocate(1).unwrap();
        malformed.set_len(1);
        late.send(malformed);
        assert!(session_messages(frames.next().await.unwrap()).is_empty());
        assert_eq!(slots.available_permits(), 1);
        drop(cancelled);
        assert!(frames.next().await.is_none());
        assert_eq!(slots.available_permits(), 2);
        drop(messages);
        assert_eq!(slots.available_permits(), 3);
    }

    #[test]
    fn queued_physical_controls_and_replies_never_enter_session_recovery() {
        let pool = BufferPoolBuilder::new(Vec::new()).build();
        let mut buffer = pool.allocate(4096).unwrap();
        buffer.set_len(0);
        for (binding, flags, method, write_len) in [
            (RdmaBinding::Path, MsgFlags::IsReq, "RdmaService/offer", 0),
            (RdmaBinding::Path, MsgFlags::IsRsp, "", 0),
            (RdmaBinding::Session, MsgFlags::IsReq, "Echo/run", 64),
            (RdmaBinding::Session, MsgFlags::IsRsp, "", 64),
            (RdmaBinding::Session, MsgFlags::IsRsp, "", 0),
        ] {
            // The same numeric ID can belong to a reply in the opposite
            // direction. Only the binding and flags identify its role.
            let mut meta = MsgMeta {
                msgid: 7,
                flags,
                method: method.into(),
                write_len,
                ..Default::default()
            };
            meta.set_rdma_binding(binding);
            append_message(&mut buffer, &meta, EncodedPayload(&[0xff, 0])).unwrap();
        }
        let messages = session_messages(RecoveryBuffer {
            buffer,
            _slot: None,
        });
        assert_eq!(messages.len(), 2);
        assert!(messages[0].meta.is_req());
        assert_eq!(messages[0].meta.write_len, 64);
        assert!(messages[1].meta.is_rsp());
        assert_eq!(messages[1].meta.write_len, 0);
        for message in messages {
            assert_eq!(message.meta.msgid, 7);
            assert!(message.meta.rdma_binding() == RdmaBinding::Session);
            assert_eq!(message.payload.as_slice(), [0xff, 0]);
        }
    }
}
