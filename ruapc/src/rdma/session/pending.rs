//! Hard failure hands the session the two software queues, never an SQ
//! buffer. Decode here so normal admission and the CQ loop need neither
//! per-request tracking nor knowledge of packed daemon frame boundaries.

use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
};

use bytes::Bytes;
use futures_util::{FutureExt, StreamExt, stream};
use ruapc_wire::{EncodedPayload, RdmaBinding, frame::decode_frames};
use tokio::sync::{Semaphore, mpsc};

use super::RdmaSession;
use crate::{
    Buffer, ErrorKind, Message, Result, Socket, State,
    rdma::{RdmaBandwidthLimiter, RdmaSocket},
    sockets::SendRequest,
};

impl RdmaSession {
    /// Called by the sole consumer after the path has stopped accepting
    /// work. Close before counting: a previously granted permit can still
    /// publish, including the suffix of an already accepted gather.
    pub(crate) fn recover_pending(
        self: &Arc<Self>,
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
        let Some(state) = self.state.upgrade() else {
            return;
        };
        // At most one full two-stage backlog may wait for activation,
        // pacing or target queue capacity across all failed members.
        let capacity = self
            .recovery
            .get_or_init(|| Arc::new(Semaphore::new(2 * ingress.max_capacity())))
            .clone()
            .try_acquire_many_owned(count as u32);
        let supervisor = state.socket_pool.task_supervisor_handle();
        let recovery = Recovery {
            session: self.clone(),
            state,
            device: failed.queue_pair.device_index,
            port: failed.bandwidth_limiter.clone(),
        };
        let path_id = failed.conn_id;
        supervisor.try_spawn(async move {
            let frames = stream::iter(staged)
                .chain(stream::unfold(ingress, |mut rx| async move {
                    rx.recv().await.map(|frame| (frame, rx))
                }))
                .flat_map(|buffer| stream::iter(session_messages(buffer)));
            // A blocked attachment export must not serialize the entire
            // backlog. Bound concurrent work without spawning per request.
            let mut results = std::pin::pin!(
                frames
                    .map(|message| recovery.submit(message, capacity.is_ok()))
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

/// Each queued buffer is either one frame or a packed run of independent
/// daemon calls. The payload slices retain the original buffer (and any
/// imported grant) until the last local copy finishes.
fn session_messages(buffer: Buffer) -> Vec<Message> {
    let mut messages = Vec::new();
    let result: Result<()> = decode_frames(&Bytes::from_owner(buffer), |bytes| {
        let message = Message::parse(bytes)?;
        let meta = &message.meta;
        if meta.rdma_binding() != RdmaBinding::Session {
            return Ok(());
        }
        if meta.is_req() {
            RdmaSocket::validate_request_binding(&meta.method, RdmaBinding::Session)?;
            messages.push(message);
        } else if meta.is_rsp() && meta.read_regions.is_empty() && meta.write_regions.is_empty() {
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
                    .select_where(|s| {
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
            if !meta.write_regions.is_empty() && self.device != path.queue_pair.device_index {
                meta.write_regions = waiter
                    .write_target(id, conn)
                    .ok_or(ErrorKind::Timeout)?
                    .export_regions(&Socket::RDMA(path.clone()))?;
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
    use crate::{MsgFlags, MsgMeta};
    use ruapc_bufpool::BufferPoolBuilder;
    use ruapc_wire::frame::append_message;

    #[test]
    fn queued_physical_controls_and_replies_never_enter_session_recovery() {
        let pool = BufferPoolBuilder::new(Vec::new()).build();
        let mut buffer = pool.allocate(4096).unwrap();
        buffer.set_len(0);
        for (binding, flags, method) in [
            (RdmaBinding::Path, MsgFlags::IsReq, "RdmaService/offer"),
            (RdmaBinding::Path, MsgFlags::IsRsp, ""),
            (RdmaBinding::Session, MsgFlags::IsReq, "Echo/run"),
            (RdmaBinding::Session, MsgFlags::IsRsp, ""),
        ] {
            // The same numeric ID can belong to a reply in the opposite
            // direction. Only the binding and flags identify its role.
            let mut meta = MsgMeta {
                msgid: 7,
                flags,
                method: method.into(),
                ..Default::default()
            };
            meta.set_rdma_binding(binding);
            append_message(&mut buffer, &meta, EncodedPayload(&[0xff, 0])).unwrap();
        }
        let messages = session_messages(buffer);
        assert_eq!(messages.len(), 2);
        assert!(messages[0].meta.is_req());
        assert!(messages[1].meta.is_rsp());
        for message in messages {
            assert_eq!(message.meta.msgid, 7);
            assert!(message.meta.rdma_binding() == RdmaBinding::Session);
            assert_eq!(message.payload.as_slice(), [0xff, 0]);
        }
    }
}
