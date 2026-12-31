//! Physical-QP delivery service for serialized RPC requests and responses.
//! A validated READ allows dispatch. Only the delivery receipt, a pre-READ
//! rejection or provider QP destruction releases the sender's owned body.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[cfg(test)]
use bytes::Bytes;
#[cfg(test)]
use ruapc_wire::frame::encode_delivery_terminal;
use ruapc_wire::{
    BODY_CHUNK_SIZE,
    frame::{DeliveryRequest, DeliveryRpc, PayloadReject, bind_delivery, prepare_delivery},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use super::{
    RdmaSocket,
    encode::{RemoteBody, body_capacity, reserve_bytes},
};
use crate::{
    Buffer, Error, ErrorKind, Message, MsgMeta, Payload, Result, Socket, State,
    rdma::RdmaConnDirection,
    sockets::{SendRequest, SubmitError, SubmitResult, reserve_send},
};

// Cleanup is independent of the business deadline. A peer that disappears
// forces connection retirement, never a TTL-based release of DMA sources.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_TRANSFERS: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SourcePhase {
    Published,
    Validated { valid: bool },
}

#[derive(Clone, Copy)]
enum Receipt {
    Rejected,
    Discarded,
    Delivered,
}

#[derive(Debug)]
struct Source {
    phase: SourcePhase,
    /// Every chunk the delivery request's regions point into.
    _body: RemoteBody,
    request_id: Option<(u64, u64)>,
    deadline: Option<Instant>,
    cleanup_at: Instant,
}

#[derive(Debug, Default)]
struct Sources {
    next: u64,
    active: HashMap<u64, Source>,
    // Only housekeeping advances these samples. Delivery IDs are nonzero,
    // monotonic and never reused on this physical path.
    sampled: u64,
    quiet: u64,
}

impl Sources {
    /// A younger delivery can finish between every pair of sweeps. Follow
    /// the oldest one until its receipt arrives, even after its RPC ends.
    fn sample_delivery(&mut self, oldest: u64) -> bool {
        let previous = std::mem::replace(&mut self.sampled, oldest);
        if oldest != previous || self.quiet == oldest {
            return false;
        }
        self.quiet = oldest;
        true
    }

    fn quiet_delivery(&self) -> Option<u64> {
        self.active.contains_key(&self.quiet).then_some(self.quiet)
    }
}

/// Compressed, permanent replay rejection. Concurrent dispatch can observe
/// deliveries out of order, so a single high-water mark would reject valid deliveries.
/// Sequential traffic collapses into one interval; excessive disorder closes
/// the connection rather than growing memory without bound.
#[derive(Debug, Default)]
struct Seen {
    ranges: BTreeMap<u64, u64>,
}

impl Seen {
    fn insert(&mut self, id: u64) -> Result<()> {
        if id == 0 {
            return Err(protocol_error("zero transfer ID"));
        }
        let left = self.ranges.range(..=id).next_back().map(|(&a, &b)| (a, b));
        if left.is_some_and(|(_, end)| id <= end) {
            return Err(protocol_error("replayed large-payload delivery"));
        }
        let right = self.ranges.range(id..).next().map(|(&a, &b)| (a, b));
        let mut start = id;
        let mut end = id;
        if let Some((a, b)) = left
            && b.checked_add(1) == Some(id)
        {
            start = a;
            self.ranges.remove(&a);
        }
        if let Some((a, b)) = right
            && id.checked_add(1) == Some(a)
        {
            end = b;
            self.ranges.remove(&a);
        }
        self.ranges.insert(start, end);
        if self.ranges.len() > MAX_TRANSFERS {
            return Err(protocol_error(
                "too many out-of-order large-payload deliveries",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
enum ValidationError {
    Revoked,
    Control(Error),
}

impl From<Error> for ValidationError {
    fn from(error: Error) -> Self {
        Self::Control(error)
    }
}

#[derive(Debug)]
enum ReceivePhase {
    Reading,
    Validating(oneshot::Sender<bool>),
    Validated,
}

#[derive(Debug, Default)]
struct Receivers {
    seen: Seen,
    // A validation can only settle a transfer after its READ has completed.
    active: HashMap<u64, ReceivePhase>,
}

#[cfg(test)]
type HeldValidation = oneshot::Sender<(oneshot::Sender<bool>, bool)>;

#[derive(Debug)]
pub(super) struct LargeTransfers {
    pub(super) send_bytes: Arc<Semaphore>,
    recv_bytes: Arc<Semaphore>,
    // Held by the worker until it exits, including jobs queued after cancellation.
    descriptor_registrations: Arc<Semaphore>,
    destination_registrations: Arc<Semaphore>,
    sources: Mutex<Sources>,
    receivers: Mutex<Receivers>,
    #[cfg(test)]
    hold_validation: Mutex<Option<HeldValidation>>,
    #[cfg(test)]
    pub(super) hold_partial_read: Mutex<Option<oneshot::Sender<oneshot::Sender<()>>>>,
    // A failed READ may still own its destination in the QP. These byte
    // reservations are retired after provider destruction along with sources.
    failed_receives: Mutex<Vec<OwnedSemaphorePermit>>,
}

impl LargeTransfers {
    pub(super) fn new(byte_limit: usize) -> Self {
        Self {
            send_bytes: Arc::new(Semaphore::new(byte_limit)),
            recv_bytes: Arc::new(Semaphore::new(byte_limit)),
            descriptor_registrations: Arc::new(Semaphore::new(MAX_TRANSFERS)),
            destination_registrations: Arc::new(Semaphore::new(MAX_TRANSFERS)),
            sources: Mutex::default(),
            receivers: Mutex::default(),
            #[cfg(test)]
            hold_validation: Mutex::default(),
            #[cfg(test)]
            hold_partial_read: Mutex::default(),
            failed_receives: Mutex::default(),
        }
    }

    pub(super) fn close(&self) {
        self.send_bytes.close();
        self.recv_bytes.close();
        self.descriptor_registrations.close();
        self.destination_registrations.close();
        self.receivers.lock().unwrap().active.clear();
        // Sources stay immutable and owned until the QP is destroyed.
    }

    /// Validation is a fresh proof after the peer's READ. The buffers stay
    /// owned while the peer routes (or discards) the inner message.
    fn validate_source(&self, id: u64, state: &State, healthy: bool) -> Result<bool> {
        let mut sources = self.sources.lock().unwrap();
        let source = sources
            .active
            .get_mut(&id)
            .ok_or_else(|| protocol_error("unknown delivery source"))?;
        if source.phase != SourcePhase::Published {
            return Err(protocol_error("duplicate delivery validation"));
        }
        let valid = healthy
            && source
                .deadline
                .is_none_or(|deadline| Instant::now() < deadline)
            && source
                .request_id
                .is_none_or(|(msgid, binding)| state.waiter.pending_on_connection(msgid, binding));
        source.phase = SourcePhase::Validated { valid };
        Ok(valid)
    }

    /// Wrong-stage receipts cannot free memory. A refusal guarantees no READ
    /// was posted. Either final receipt follows the complete READ and validation.
    fn settle_source(&self, id: u64, receipt: Receipt) -> Result<Source> {
        let mut sources = self.sources.lock().unwrap();
        let std::collections::hash_map::Entry::Occupied(source) = sources.active.entry(id) else {
            return Err(protocol_error("unknown delivery source"));
        };
        if !matches!(
            (source.get().phase, receipt),
            (SourcePhase::Published, Receipt::Rejected)
                | (SourcePhase::Validated { .. }, Receipt::Discarded)
                | (SourcePhase::Validated { valid: true }, Receipt::Delivered)
        ) {
            return Err(protocol_error("unexpected delivery receipt"));
        }
        Ok(source.remove())
    }
}

fn protocol_error(message: &str) -> Error {
    Error::new(ErrorKind::RdmaRecvFailed, message.into())
}

fn cleanup_timeout(read_timeout: Option<Duration>, wire_time: Duration) -> Duration {
    read_timeout
        .unwrap_or_default()
        .max(wire_time)
        .saturating_add(CONTROL_TIMEOUT)
}

impl RdmaSocket {
    pub(super) async fn deliver(
        self: &Arc<Self>,
        meta: &mut MsgMeta,
        body: RemoteBody,
        request: &SendRequest<'_>,
        business_deadline: Option<Instant>,
        reservations: &mut crate::rdma::SendReservations,
    ) -> SubmitResult<()> {
        let payload_len = body.len();
        let binding = meta.rdma_binding();
        self.reserve_send_bandwidth(payload_len as u64, business_deadline, binding, reservations)
            .await?;
        self.check_route(binding)?;
        // Reserve a queue slot before preparing the delivery. Ownership installation
        // and publication below are a single synchronous transaction.
        let transfer_timeout = self.transfer_timeout(payload_len as u64);
        let cleanup_deadline = Instant::now() + transfer_timeout;
        let queue_deadline =
            business_deadline.map_or(cleanup_deadline, |deadline| deadline.min(cleanup_deadline));
        let slot = reserve_send(&self.pending_sender, Some(queue_deadline), || {
            self.send_closed(binding)
        })
        .await?;
        if !self.state.is_ok() {
            return Err(SubmitError::closed());
        }
        request.refresh(meta)?;
        let mut regions = Vec::with_capacity(body.blocks.len());
        for block in &body.blocks {
            regions.push(block.remote_buffer_info(self.device_index())?);
        }
        // Cold pool growth may block in the registrar. Keep it and all
        // variable-size work outside the source table shared with the CQ sweep.
        let old_timeout = meta.timeout_ms;
        let mut frame = prepare_delivery(meta, payload_len as u64, &regions, self.max_msg_size)?;
        let mut descriptor = match self.rdmabuf_pool.try_allocate_spare(frame.len()) {
            Some(descriptor) => descriptor,
            None => {
                self.allocate_descriptor(frame.len(), binding, queue_deadline)
                    .await?
            }
        };
        request.refresh(meta)?;
        if meta.timeout_ms != old_timeout {
            // A refreshed request budget can only shrink its wire encoding.
            frame = prepare_delivery(meta, payload_len as u64, &regions, self.max_msg_size)?;
        }
        descriptor.set_len(frame.len());
        descriptor.copy_from_slice(&frame);
        {
            let _submission = self.begin_submission(binding)?;
            let mut sources = self.large().sources.lock().unwrap();
            self.check_route(binding)?;
            request.check_before_send(business_deadline)?;
            if sources.active.len() >= MAX_TRANSFERS {
                return Err(ErrorKind::Overloaded.into());
            }
            let id = sources
                .next
                .checked_add(1)
                .ok_or_else(|| SubmitError::Unaccepted(protocol_error("transfer IDs exhausted")))?;
            bind_delivery(&mut descriptor, id)?;
            sources.next = id;
            sources.active.insert(
                id,
                Source {
                    phase: SourcePhase::Published,
                    _body: body,
                    request_id: meta.is_req().then_some((meta.msgid, self.rpc_id(binding))),
                    deadline: business_deadline,
                    cleanup_at: Instant::now() + transfer_timeout,
                },
            );
            slot.send(descriptor);
        }
        Ok(())
    }

    // Only the cold descriptor allocation goes to the blocking pool. The
    // caller retains the unpublished body, its byte credits and queue slot.
    #[cold]
    async fn allocate_descriptor(
        &self,
        size: usize,
        binding: ruapc_wire::RdmaBinding,
        by: Instant,
    ) -> SubmitResult<Buffer> {
        let permit = self
            .large()
            .descriptor_registrations
            .clone()
            .try_acquire_owned()
            .map_err(|error| match error {
                tokio::sync::TryAcquireError::NoPermits => {
                    SubmitError::Terminal(ErrorKind::Overloaded.into())
                }
                tokio::sync::TryAcquireError::Closed => SubmitError::closed(),
            })?;
        let (tx, rx) = oneshot::channel();
        let pool = Arc::downgrade(&self.rdmabuf_pool);
        tokio::task::spawn_blocking(move || {
            let _registration = permit;
            if !tx.is_closed()
                && let Some(pool) = pool.upgrade()
            {
                let result = if Instant::now() < by {
                    pool.allocate(size).map_err(Into::into)
                } else {
                    Err(ErrorKind::Timeout.into())
                };
                let _ = tx.send(result);
            }
        });
        tokio::select! {
            biased;
            failure = self.send_closed(binding) => Err(failure),
            () = tokio::time::sleep_until(by.into()) => Err(ErrorKind::Timeout.into()),
            result = rx => result.map_err(|_| ErrorKind::RdmaSendFailed)?,
        }
    }

    pub(crate) fn handle_delivery_rpc(
        self: &Arc<Self>,
        control: DeliveryRpc,
        state: &Arc<State>,
        began: Instant,
    ) -> Result<()> {
        let result = self.handle_delivery_inner(control, state, began);
        if result.is_err() {
            self.set_error();
        }
        result
    }

    fn handle_delivery_inner(
        self: &Arc<Self>,
        control: DeliveryRpc,
        state: &Arc<State>,
        began: Instant,
    ) -> Result<()> {
        self.check_large_connection()?;
        match control {
            DeliveryRpc::Deliver(delivery) => self.start_delivery(delivery, state, began),
            DeliveryRpc::Validate { delivery_id } => {
                let valid = self
                    .large()
                    .validate_source(delivery_id, state, self.state.is_ok())?;
                self.queue_delivery_terminal(&DeliveryRpc::Validated { delivery_id, valid })
            }
            DeliveryRpc::Validated { delivery_id, valid } => {
                let validation = {
                    let mut receivers = self.large().receivers.lock().unwrap();
                    let phase = receivers
                        .active
                        .get_mut(&delivery_id)
                        .ok_or_else(|| protocol_error("unknown delivery validation"))?;
                    match std::mem::replace(phase, ReceivePhase::Validated) {
                        ReceivePhase::Validating(tx) => tx,
                        previous => {
                            *phase = previous;
                            return Err(protocol_error("unexpected delivery validation reply"));
                        }
                    }
                };
                #[cfg(test)]
                if let Some(gate) = self.large().hold_validation.lock().unwrap().take() {
                    return gate
                        .send((validation, valid))
                        .map_err(|_| protocol_error("validation gate dropped"));
                }
                validation
                    .send(valid)
                    .map_err(|_| protocol_error("payload receiver abandoned its validation"))
            }
            DeliveryRpc::Delivered { delivery_id } => {
                self.large()
                    .settle_source(delivery_id, Receipt::Delivered)?;
                Ok(())
            }
            DeliveryRpc::Discarded { delivery_id } => {
                let source = self
                    .large()
                    .settle_source(delivery_id, Receipt::Discarded)?;
                if let Some((id, binding)) = source.request_id {
                    state
                        .waiter
                        .fail_on_connection(id, binding, ErrorKind::Timeout.into());
                }
                Ok(())
            }
            DeliveryRpc::Rejected {
                delivery_id,
                reason,
            } => {
                let request = self
                    .large()
                    .settle_source(delivery_id, Receipt::Rejected)?
                    .request_id;
                if let Some((id, binding)) = request {
                    state
                        .waiter
                        .fail_on_connection(id, binding, reject_error(reason));
                }
                Ok(())
            }
        }
    }

    fn start_delivery(
        self: &Arc<Self>,
        delivery: DeliveryRequest,
        state: &Arc<State>,
        began: Instant,
    ) -> Result<()> {
        // The wire decoder checked the body geometry and inner metadata.
        // The activated QP supplies the negotiated length and binding.
        if delivery.payload_len > self.max_body_bytes as u64 {
            return Err(protocol_error("delivery exceeds the negotiated body limit"));
        }
        self.validate_received_binding(&delivery.meta)?;
        let mut receivers = self.large().receivers.lock().unwrap();
        // Record an incoming delivery even when refusing it. A replay after rejection
        // must never start a READ against a source the peer has retired.
        receivers.seen.insert(delivery.delivery_id)?;
        if receivers.active.len() >= MAX_TRANSFERS {
            drop(receivers);
            return self.reject_delivery(&delivery, state, PayloadReject::Overloaded);
        }
        // Reserve a reverse request's session before the receive task can
        // be delayed. Dispatch takes its own use before we return.
        let Ok(activity) = self.session.callback_use(&delivery.meta) else {
            drop(receivers);
            return self.reject_delivery(&delivery, state, PayloadReject::Overloaded);
        };
        receivers
            .active
            .insert(delivery.delivery_id, ReceivePhase::Reading);
        drop(receivers);
        let guard = ReceiveGuard {
            socket: self.clone(),
            id: delivery.delivery_id,
            settled: false,
        };
        let state = state.clone();
        let supervisor = state.socket_pool.task_supervisor_handle();
        let transfer_timeout = self.transfer_timeout(delivery.payload_len);
        // READ and confirmation use transfer admission, outside application handlers.
        supervisor
            .try_spawn(async move {
                let mut guard = guard;
                let result = tokio::time::timeout(
                    transfer_timeout,
                    guard
                        .socket
                        .receive_delivery(delivery, &state, began, activity),
                )
                .await;
                match result {
                    Ok(Ok(())) => guard.settled = true,
                    Ok(Err(error)) => tracing::warn!(%error, "RDMA large-payload receive failed"),
                    Err(_) => tracing::warn!("RDMA large-payload confirmation timed out"),
                }
            })
            .ok_or_else(|| Error::kind(ErrorKind::ConnectionClosed))?;
        Ok(())
    }

    fn reject_delivery(
        &self,
        delivery: &DeliveryRequest,
        state: &State,
        reason: PayloadReject,
    ) -> Result<()> {
        if delivery.meta.is_rsp() {
            state.waiter.fail_on_connection(
                delivery.meta.msgid,
                self.rpc_id(delivery.meta.rdma_binding()),
                reject_error(reason),
            );
        }
        self.queue_delivery_terminal(&DeliveryRpc::Rejected {
            delivery_id: delivery.delivery_id,
            reason,
        })
    }

    // Reserve a separate control round trip after the estimated payload work.
    // Each peer applies its own READ watchdog and latest local link speed.
    fn transfer_timeout(&self, bytes: u64) -> Duration {
        cleanup_timeout(self.read_timeout, self.bandwidth_limiter.link_time(bytes))
    }

    pub(in crate::rdma) fn check_large_connection(&self) -> Result<()> {
        if self.accept_lease_id().is_some() {
            return Err(protocol_error("large payload on an unactivated RDMA path"));
        }
        if self.max_body_bytes == 0 {
            return Err(protocol_error("large payloads were not negotiated"));
        }
        if !self.state.is_ok() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        Ok(())
    }

    async fn receive_delivery(
        self: &Arc<Self>,
        delivery: DeliveryRequest,
        state: &Arc<State>,
        began: Instant,
        mut activity: Option<crate::rdma::SessionUse>,
    ) -> Result<()> {
        let delivery_id = delivery.delivery_id;
        let deadline = if delivery.meta.is_req() {
            crate::Context::received_deadline(&delivery.meta, began)
        } else if let Some(by) = state.waiter.deadline_on_connection(
            delivery.meta.msgid,
            self.rpc_id(delivery.meta.rdma_binding()),
        ) {
            by
        } else {
            return self.reject_delivery(&delivery, state, PayloadReject::Expired);
        };
        #[cfg(target_os = "linux")]
        let deadline = if activity.is_some()
            && let Some(parent) = delivery.meta.parent_msgid
            && !state.router.has_method(&delivery.meta.method)
            && let Some((_, parent_by)) = state
                .waiter
                .managed_route(parent.get(), self.session.conn_id)
        {
            deadline.min(parent_by)
        } else {
            deadline
        };
        let mut read = std::pin::pin!(self.read_confirmed(delivery, state, deadline));
        let confirmed = if activity.is_some() {
            match tokio::time::timeout_at(deadline.into(), &mut read).await {
                Ok(result) => result,
                Err(_) => {
                    // Expiry releases only the callback's QoS reservation.
                    // Keep polling the same READ and validation through the
                    // receipt or the independent physical transfer timeout.
                    drop(activity.take());
                    read.await
                }
            }
        } else {
            read.await
        };
        if let Some(delivery) = confirmed? {
            delivery.dispatch(self, state)?;
            self.queue_delivery_terminal(&DeliveryRpc::Delivered { delivery_id })?;
        }
        Ok(())
    }

    async fn read_confirmed(
        self: &Arc<Self>,
        mut delivery: DeliveryRequest,
        state: &Arc<State>,
        deadline: Instant,
    ) -> Result<Option<ConfirmedDelivery>> {
        let allocation = tokio::select! {
            result = self.prepare_payload_read(&delivery, state, deadline) => result,
            () = self.read_credits().closed() => return Err(ErrorKind::ConnectionClosed.into()),
        };
        let mut read = match allocation {
            Ok(Some(read)) => read,
            Ok(None) => {
                self.reject_delivery(&delivery, state, PayloadReject::Expired)?;
                return Ok(None);
            }
            Err(error) if error.kind == ErrorKind::Overloaded => {
                self.reject_delivery(&delivery, state, PayloadReject::Overloaded)?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut budget = DestinationBudget {
            socket: self.clone(),
            permit: Some(read.permit),
        };
        let completed = match self
            .read_payload(&delivery.regions, read.buffers, Some(deadline))
            .await
        {
            Ok(completed) => completed,
            Err(super::read::PayloadReadFailure::Unposted(reason)) => {
                // The posting cursor returned the complete destination before any DMA.
                drop(budget.permit.take());
                self.reject_delivery(&delivery, state, reason)?;
                return Ok(None);
            }
            Err(super::read::PayloadReadFailure::Failed(error)) => return Err(error),
        };
        // All READs settled. The buffers now hold their own budget through
        // confirmation and delivery. An interrupted READ leaves it on the QP.
        read.permit = budget.permit.take().expect("destination byte reservation");
        let verified = completed
            .validate(self.validate_delivery_read(delivery.delivery_id))
            .await;
        let expired = if delivery.meta.is_req() {
            delivery.meta.timeout_ms = remaining_ms(deadline);
            delivery.meta.timeout_ms == 0
        } else {
            !state.waiter.pending_on_connection(
                delivery.meta.msgid,
                self.rpc_id(delivery.meta.rdma_binding()),
            )
        };
        read.buffers = match verified {
            Ok(buffers) if !expired => buffers,
            Err((ValidationError::Control(error), _)) => return Err(error),
            Ok(_) | Err((ValidationError::Revoked, _)) => {
                if delivery.meta.is_rsp() {
                    state.waiter.fail_on_connection(
                        delivery.meta.msgid,
                        self.rpc_id(delivery.meta.rdma_binding()),
                        ErrorKind::Timeout.into(),
                    );
                }
                self.queue_delivery_terminal(&DeliveryRpc::Discarded {
                    delivery_id: delivery.delivery_id,
                })?;
                return Ok(None);
            }
        };
        Ok(Some(ConfirmedDelivery {
            meta: delivery.meta,
            read,
            deadline,
        }))
    }

    async fn prepare_payload_read(
        &self,
        delivery: &DeliveryRequest,
        state: &State,
        deadline: Instant,
    ) -> Result<Option<PayloadRead>> {
        let meta = &delivery.meta;
        let rpc_id = self.rpc_id(meta.rdma_binding());
        if deadline <= Instant::now() {
            return Ok(None);
        }
        let len = usize::try_from(delivery.payload_len)?;
        let capacity = body_capacity(len)?;
        let permit = reserve_bytes(&self.large().recv_bytes, capacity)
            .map_err(|_| Error::kind(ErrorKind::Overloaded))?;
        let registrations = &self.large().destination_registrations;
        #[cfg(target_os = "linux")]
        if let Some((owner_id, route, by)) =
            crate::managed::ReplyDestination::route(state, meta, rpc_id, len)
        {
            let deadline = deadline.min(by);
            let waiter = state.waiter.clone();
            let original = route.clone();
            let wanted = move || {
                waiter
                    .managed_route(owner_id, rpc_id)
                    .is_some_and(|(current, _)| Arc::ptr_eq(&current, &original))
            };
            let shared = route
                .read_destination(len, capacity, deadline, wanted.clone())
                .await;
            if Instant::now() >= deadline || !wanted() {
                return Ok(None);
            }
            if let Some((buffers, destination)) = shared {
                return Ok(Some(PayloadRead {
                    buffers,
                    permit,
                    managed: Some(destination),
                }));
            }
            // A reverse request routed to an SDK still needs its original parent
            // while allocating ordinary blocks after a shared-pool miss.
            return PayloadRead::allocate(
                &self.rdmabuf_pool,
                registrations,
                len,
                permit,
                deadline,
                wanted,
            )
            .await;
        }
        let waiter = meta.is_rsp().then(|| (state.waiter.clone(), meta.msgid));
        let wanted = move || {
            waiter
                .as_ref()
                .is_none_or(|(waiter, id)| waiter.pending_on_connection(*id, rpc_id))
        };
        PayloadRead::allocate(
            &self.rdmabuf_pool,
            registrations,
            len,
            permit,
            deadline,
            wanted,
        )
        .await
    }

    async fn validate_delivery_read(
        &self,
        delivery_id: u64,
    ) -> std::result::Result<(), ValidationError> {
        let (tx, rx) = oneshot::channel();
        {
            let mut receivers = self.large().receivers.lock().unwrap();
            let phase = receivers
                .active
                .get_mut(&delivery_id)
                .ok_or_else(|| Error::kind(ErrorKind::ConnectionClosed))?;
            if !matches!(phase, ReceivePhase::Reading) {
                return Err(protocol_error("duplicate delivery validation request").into());
            }
            *phase = ReceivePhase::Validating(tx);
        }
        self.queue_delivery_terminal(&DeliveryRpc::Validate { delivery_id })?;
        if rx
            .await
            .map_err(|_| Error::kind(ErrorKind::ConnectionClosed))?
        {
            Ok(())
        } else {
            Err(ValidationError::Revoked)
        }
    }

    pub(in crate::rdma) fn quiet_delivery(&self) -> Option<u64> {
        self.large().sources.lock().unwrap().quiet_delivery()
    }

    pub(crate) fn sweep_large_transfers(&self, now: Instant) {
        let mut sources = self.large().sources.lock().unwrap();
        if sources.active.is_empty() {
            return;
        }
        let mut oldest = u64::MAX;
        for (&id, source) in &sources.active {
            if now >= source.cleanup_at {
                drop(sources);
                self.set_error();
                return;
            }
            oldest = oldest.min(id);
        }
        if self.direction == RdmaConnDirection::Outbound
            && self.progress.checks_membership()
            && self.is_active()
            && !self.state.is_stalled()
            && sources.sample_delivery(oldest)
        {
            drop(sources);
            self.state.stall_changed().notify_waiters();
        }
    }
}

fn remaining_ms(deadline: Instant) -> u32 {
    u32::try_from(
        deadline
            .saturating_duration_since(Instant::now())
            .as_millis(),
    )
    .unwrap_or(u32::MAX)
}

fn reject_error(reason: PayloadReject) -> Error {
    match reason {
        PayloadReject::Overloaded => ErrorKind::Overloaded.into(),
        PayloadReject::Expired => ErrorKind::Timeout.into(),
    }
}

struct PayloadRead {
    buffers: Vec<Buffer>,
    permit: OwnedSemaphorePermit,
    #[cfg(target_os = "linux")]
    managed: Option<crate::managed::ReplyDestination>,
}

impl PayloadRead {
    async fn allocate(
        pool: &Arc<crate::BufferPool>,
        registrations: &Arc<Semaphore>,
        len: usize,
        permit: OwnedSemaphorePermit,
        deadline: Instant,
        wanted: impl Fn() -> bool + Send + 'static,
    ) -> Result<Option<Self>> {
        let wanted = move || Instant::now() < deadline && wanted();
        let mut read = Self {
            buffers: Vec::with_capacity(len.div_ceil(BODY_CHUNK_SIZE)),
            permit,
            #[cfg(target_os = "linux")]
            managed: None,
        };
        let mut sizes = (0..len)
            .step_by(BODY_CHUNK_SIZE)
            .map(move |start| (len - start).min(BODY_CHUNK_SIZE));
        while let Some(size) = sizes.next() {
            if !wanted() {
                return Ok(None);
            }
            if let Some(mut b) = pool.try_allocate_spare(size) {
                b.set_len(size);
                read.buffers.push(b);
                continue;
            }
            // A timed-out receive releases its active transfer slot before a
            // queued or blocked worker exits. Bound such jobs separately.
            let registration = registrations
                .clone()
                .try_acquire_owned()
                .map_err(|e| match e {
                    tokio::sync::TryAcquireError::NoPermits => ErrorKind::Overloaded,
                    tokio::sync::TryAcquireError::Closed => ErrorKind::ConnectionClosed,
                })?;
            let pool = pool.clone();
            let cancelled = tokio_util::sync::CancellationToken::new();
            let _cancel_on_drop = cancelled.clone().drop_guard();
            let job = tokio::task::spawn_blocking(move || {
                let _registration = registration;
                for n in std::iter::once(size).chain(sizes) {
                    if cancelled.is_cancelled() || !wanted() {
                        return Ok(None);
                    }
                    let mut block = pool
                        .allocate(n)
                        .map_err(|e| Error::new(ErrorKind::Overloaded, e.to_string()))?;
                    block.set_len(n);
                    read.buffers.push(block);
                }
                Ok(wanted().then_some(read))
            });
            return match tokio::time::timeout_at(deadline.into(), job).await {
                Ok(Ok(filled)) => filled,
                Ok(Err(error)) => Err(Error::new(ErrorKind::ConnectionClosed, error.to_string())),
                Err(_) => Ok(None),
            };
        }
        Ok(Some(read))
    }
}

struct ConfirmedDelivery {
    meta: MsgMeta,
    read: PayloadRead,
    deadline: Instant,
}

impl ConfirmedDelivery {
    fn dispatch(self, socket: &Arc<RdmaSocket>, state: &Arc<State>) -> Result<()> {
        let Self {
            meta,
            read,
            deadline,
        } = self;
        #[cfg(target_os = "linux")]
        if let Some(destination) = read.managed {
            socket.validate_received_binding(&meta)?;
            let conn = socket.rpc_id(meta.rdma_binding());
            if meta.is_rsp() {
                drop(read.permit);
                destination.deliver(&state.waiter, conn, meta, read.buffers);
                return Ok(());
            }
            if let Some(by) = destination.callback_deadline(state, &meta, conn, deadline) {
                drop(read.permit);
                return destination.deliver_callback(socket, state, meta, by, read.buffers);
            }
            // The parent went away. Keep the buffers private and route this
            // request through the ordinary unknown-method path.
        }
        let payload = Payload::from_reserved_segments(read.buffers, read.permit, Buffer::capacity);
        let message = Message::new(meta, payload);
        state.handle_confirmed(&Socket::RDMA(socket.clone()), message, deadline)
    }
}

struct DestinationBudget {
    socket: Arc<RdmaSocket>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for DestinationBudget {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            self.socket.set_error();
            self.socket
                .large()
                .failed_receives
                .lock()
                .unwrap()
                .push(permit);
        }
    }
}

struct ReceiveGuard {
    socket: Arc<RdmaSocket>,
    id: u64,
    settled: bool,
}
impl Drop for ReceiveGuard {
    fn drop(&mut self) {
        self.socket
            .large()
            .receivers
            .lock()
            .unwrap()
            .active
            .remove(&self.id);
        if !self.settled {
            self.socket.set_error();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{Context, SocketPoolConfig};

    const SOURCE_ID: u64 = 7;
    const CONNECTION_ID: u64 = 41;
    const BYTE_LIMIT: usize = 16 * 1024;

    impl RdmaSocket {
        pub(in crate::rdma) fn install_test_delivery(&self, state: &State, id: u64) {
            install_source(self.large(), state, id, None, None);
        }

        pub(in crate::rdma) fn remove_test_delivery(&self, id: u64) {
            self.large().settle_source(id, Receipt::Rejected).unwrap();
        }
    }

    fn context() -> Context {
        Context::create(&SocketPoolConfig {
            rdma: None,
            ..Default::default()
        })
        .unwrap()
    }

    fn install_source(
        large: &LargeTransfers,
        state: &State,
        id: u64,
        request_id: Option<u64>,
        deadline: Option<Instant>,
    ) {
        let mut buffer = state.buffer_pool.allocate(BYTE_LIMIT).unwrap();
        assert_eq!(buffer.capacity(), BYTE_LIMIT);
        buffer.set_len(6);
        buffer.copy_from_slice(b"source");
        let permit = large
            .send_bytes
            .clone()
            .try_acquire_many_owned(BYTE_LIMIT as u32)
            .unwrap();
        assert!(
            large
                .sources
                .lock()
                .unwrap()
                .active
                .insert(
                    id,
                    Source {
                        phase: SourcePhase::Published,
                        _body: RemoteBody {
                            blocks: vec![buffer],
                            permit
                        },
                        request_id: request_id.map(|id| (id, CONNECTION_ID)),
                        deadline,
                        cleanup_at: Instant::now() + CONTROL_TIMEOUT,
                    },
                )
                .is_none()
        );
    }

    #[tokio::test]
    async fn quiet_delivery_requires_a_repeated_id_and_an_outstanding_receipt() {
        let ctx = context();
        let transfers = LargeTransfers::new(BYTE_LIMIT);
        install_source(&transfers, &ctx.state, 1, None, None);
        assert!(!transfers.sources.lock().unwrap().sample_delivery(1));
        transfers.settle_source(1, Receipt::Rejected).unwrap();

        install_source(&transfers, &ctx.state, 2, None, None);
        {
            let mut sources = transfers.sources.lock().unwrap();
            assert!(!sources.sample_delivery(2));
            assert_eq!(sources.quiet_delivery(), None);
            assert!(sources.sample_delivery(2));
            assert!(!sources.sample_delivery(2));
            assert_eq!(sources.quiet_delivery(), Some(2));
        }
        assert!(transfers.validate_source(2, &ctx.state, true).unwrap());
        assert_eq!(transfers.sources.lock().unwrap().quiet_delivery(), Some(2));
        assert_eq!(transfers.send_bytes.available_permits(), 0);
        transfers.settle_source(2, Receipt::Delivered).unwrap();
        assert_eq!(transfers.sources.lock().unwrap().quiet_delivery(), None);
        assert_eq!(transfers.send_bytes.available_permits(), BYTE_LIMIT);
    }

    #[tokio::test]
    async fn validation_holds_the_source_until_the_matching_receipt() {
        let ctx = context();
        let large = LargeTransfers::new(BYTE_LIMIT);
        let (msgid, receiver) = ctx.state.waiter.alloc(Duration::from_secs(30));
        ctx.state.waiter.bind_connection(msgid, CONNECTION_ID);
        install_source(
            &large,
            &ctx.state,
            SOURCE_ID,
            Some(msgid),
            Some(Instant::now() + Duration::from_secs(30)),
        );
        assert_eq!(large.send_bytes.available_permits(), 0);
        assert!(large.settle_source(SOURCE_ID, Receipt::Delivered).is_err());
        assert!(large.validate_source(SOURCE_ID, &ctx.state, true).unwrap());
        assert_eq!(large.send_bytes.available_permits(), 0);
        assert!(large.validate_source(SOURCE_ID, &ctx.state, true).is_err());
        assert!(large.settle_source(SOURCE_ID, Receipt::Rejected).is_err());
        large.settle_source(SOURCE_ID, Receipt::Delivered).unwrap();
        assert!(large.settle_source(SOURCE_ID, Receipt::Delivered).is_err());
        assert_eq!(large.send_bytes.available_permits(), BYTE_LIMIT);
        assert!(large.sources.lock().unwrap().active.is_empty());
        drop(receiver);
        assert!(large.validate_source(SOURCE_ID, &ctx.state, true).is_err());
        assert_eq!(large.send_bytes.available_permits(), BYTE_LIMIT);
    }

    #[tokio::test]
    async fn cancelled_request_keeps_source_until_peer_finishes_reading() {
        let ctx = context();
        let large = LargeTransfers::new(BYTE_LIMIT);
        let (msgid, receiver) = ctx.state.waiter.alloc(Duration::from_secs(30));
        ctx.state.waiter.bind_connection(msgid, CONNECTION_ID);
        install_source(&large, &ctx.state, SOURCE_ID, Some(msgid), None);
        drop(receiver);

        assert!(!ctx.state.waiter.pending_on_connection(msgid, CONNECTION_ID));
        assert_eq!(large.send_bytes.available_permits(), 0);
        assert_eq!(
            &large.sources.lock().unwrap().active[&SOURCE_ID]
                ._body
                .blocks[0][..],
            b"source"
        );
        assert!(!large.validate_source(SOURCE_ID, &ctx.state, true).unwrap());
        assert_eq!(large.send_bytes.available_permits(), 0);
        assert!(large.settle_source(SOURCE_ID, Receipt::Delivered).is_err());
        large.settle_source(SOURCE_ID, Receipt::Discarded).unwrap();
        assert_eq!(large.send_bytes.available_permits(), BYTE_LIMIT);
        assert!(large.validate_source(SOURCE_ID, &ctx.state, true).is_err());
        assert_eq!(large.send_bytes.available_permits(), BYTE_LIMIT);
    }

    #[tokio::test]
    async fn source_deadline_and_unswept_waiter_deadline_both_reject_expired_payloads() {
        let ctx = context();
        for source_expired in [true, false] {
            let large = LargeTransfers::new(BYTE_LIMIT);
            let waiter_timeout = if source_expired {
                Duration::from_secs(30)
            } else {
                Duration::ZERO
            };
            let (msgid, receiver) = ctx.state.waiter.alloc(waiter_timeout);
            ctx.state.waiter.bind_connection(msgid, CONNECTION_ID);
            let deadline = if source_expired {
                Instant::now() - Duration::from_secs(1)
            } else {
                Instant::now() + Duration::from_secs(30)
            };
            install_source(&large, &ctx.state, SOURCE_ID, Some(msgid), Some(deadline));

            // Expiry only invalidates acceptance. It is never completion evidence
            // for the source buffer, even before the periodic waiter sweep runs.
            assert_eq!(large.send_bytes.available_permits(), 0);
            assert_eq!(large.sources.lock().unwrap().active.len(), 1);
            assert!(!large.validate_source(SOURCE_ID, &ctx.state, true).unwrap());
            assert_eq!(large.send_bytes.available_permits(), 0);
            assert!(large.settle_source(SOURCE_ID, Receipt::Delivered).is_err());
            large.settle_source(SOURCE_ID, Receipt::Discarded).unwrap();
            assert_eq!(large.send_bytes.available_permits(), BYTE_LIMIT);
            drop(receiver);
        }
    }

    #[tokio::test]
    async fn source_confirmation_requires_matching_waiter_connection_and_health() {
        let ctx = context();
        for (connection_id, healthy) in [(CONNECTION_ID + 1, true), (CONNECTION_ID, false)] {
            let large = LargeTransfers::new(BYTE_LIMIT);
            let (msgid, receiver) = ctx.state.waiter.alloc(Duration::from_secs(30));
            ctx.state.waiter.bind_connection(msgid, connection_id);
            install_source(&large, &ctx.state, SOURCE_ID, Some(msgid), None);
            assert!(
                !large
                    .validate_source(SOURCE_ID, &ctx.state, healthy)
                    .unwrap()
            );
            assert_eq!(large.send_bytes.available_permits(), 0);
            assert!(large.settle_source(SOURCE_ID, Receipt::Delivered).is_err());
            large.settle_source(SOURCE_ID, Receipt::Discarded).unwrap();
            assert_eq!(large.send_bytes.available_permits(), BYTE_LIMIT);
            assert!(ctx.state.waiter.pending_on_connection(msgid, connection_id));
            drop(receiver);
        }
    }

    #[tokio::test]
    async fn response_sources_do_not_require_a_request_waiter_and_unknown_ids_do_not_release_them()
    {
        let ctx = context();
        let large = LargeTransfers::new(BYTE_LIMIT);
        install_source(&large, &ctx.state, SOURCE_ID, None, None);
        assert!(
            large
                .validate_source(SOURCE_ID + 1, &ctx.state, true)
                .is_err()
        );
        assert_eq!(large.send_bytes.available_permits(), 0);
        assert!(large.validate_source(SOURCE_ID, &ctx.state, true).unwrap());
        large.settle_source(SOURCE_ID, Receipt::Delivered).unwrap();
        assert_eq!(large.send_bytes.available_permits(), BYTE_LIMIT);
    }

    #[tokio::test]
    async fn connection_close_clears_receivers_but_preserves_unconfirmed_sources() {
        let ctx = context();
        let large = LargeTransfers::new(BYTE_LIMIT);
        let send_budget = large.send_bytes.clone();
        install_source(&large, &ctx.state, SOURCE_ID, None, None);
        large
            .receivers
            .lock()
            .unwrap()
            .active
            .insert(11, ReceivePhase::Reading);
        large
            .receivers
            .lock()
            .unwrap()
            .active
            .insert(12, ReceivePhase::Reading);

        large.close();
        large.close();
        assert!(large.send_bytes.is_closed());
        assert!(large.recv_bytes.is_closed());
        assert!(large.receivers.lock().unwrap().active.is_empty());
        assert_eq!(send_budget.available_permits(), 0);
        assert_eq!(
            &large.sources.lock().unwrap().active[&SOURCE_ID]
                ._body
                .blocks[0][..],
            b"source"
        );

        // The socket drops this owner only after destroying its provider QP.
        drop(large);
        assert_eq!(send_budget.available_permits(), BYTE_LIMIT);
    }

    #[test]
    fn seen_merges_disordered_ids_and_permanently_rejects_replays() {
        let mut seen = Seen::default();
        for id in [4, 2, 7, 3, 1, 6, 5] {
            seen.insert(id).unwrap();
        }
        assert_eq!(seen.ranges, BTreeMap::from([(1, 7)]));
        for id in 1..=7 {
            let error = seen.insert(id).unwrap_err();
            assert_eq!(error.kind, ErrorKind::RdmaRecvFailed);
        }
        assert_eq!(seen.ranges, BTreeMap::from([(1, 7)]));
        assert!(seen.insert(0).is_err());
    }

    #[test]
    fn seen_handles_maximum_id_without_wraparound() {
        let mut seen = Seen::default();
        seen.insert(u64::MAX).unwrap();
        seen.insert(1).unwrap();
        seen.insert(u64::MAX - 2).unwrap();
        seen.insert(u64::MAX - 1).unwrap();
        assert_eq!(
            seen.ranges,
            BTreeMap::from([(1, 1), (u64::MAX - 2, u64::MAX)])
        );
        assert!(seen.insert(u64::MAX).is_err());
        assert!(seen.insert(0).is_err());
    }

    #[test]
    fn seen_bounds_disorder_without_limiting_sequential_transfers() {
        let mut disordered = Seen::default();
        for id in (1..).step_by(2).take(MAX_TRANSFERS) {
            disordered.insert(id).unwrap();
        }
        assert!(disordered.insert((MAX_TRANSFERS * 2 + 1) as u64).is_err());

        let mut ordered = Seen::default();
        for id in 1..=(MAX_TRANSFERS * 10) as u64 {
            ordered.insert(id).unwrap();
        }
        assert_eq!(ordered.ranges.len(), 1);
        assert!(ordered.insert(1).is_err());
    }

    #[test]
    fn cleanup_allows_read_time_and_a_separate_control_round_trip() {
        let read = Duration::from_secs(90);
        let link = Duration::from_secs(40);
        assert_eq!(cleanup_timeout(None, Duration::ZERO), CONTROL_TIMEOUT);
        assert_eq!(cleanup_timeout(None, link), link + CONTROL_TIMEOUT);
        assert_eq!(cleanup_timeout(Some(read), link), read + CONTROL_TIMEOUT);
    }

    #[tokio::test]
    async fn cancelled_cold_allocation_holds_its_budget_until_the_worker_stops() {
        let caller = std::thread::current().id();
        let pool = crate::BufferPool::new(vec![]);
        let budget = Arc::new(Semaphore::new(1));
        let registrations = Arc::new(Semaphore::new(1));
        let (entered, cold) = oneshot::channel();
        let (resume, gate) = std::sync::mpsc::channel();
        let first = Mutex::new(Some((entered, gate)));
        let by = Instant::now() + Duration::from_secs(10);
        let mut allocating = Box::pin(PayloadRead::allocate(
            &pool,
            &registrations,
            2 * BODY_CHUNK_SIZE,
            budget.clone().try_acquire_owned().unwrap(),
            by,
            move || {
                if std::thread::current().id() != caller
                    && let Some((entered, gate)) = first.lock().unwrap().take()
                {
                    entered.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(5)).unwrap();
                }
                true
            },
        ));
        tokio::select! {
            _ = &mut allocating => panic!("a cold allocation must leave the runtime worker"),
            ready = cold => ready.unwrap(),
        }
        drop(allocating);
        assert_eq!(budget.available_permits(), 0);
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while budget.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // One allocation can already be inside the provider during cancellation.
        // Its returned block should now be obtainable on this same runtime thread.
        let warm = PayloadRead::allocate(
            &pool,
            &registrations,
            BODY_CHUNK_SIZE,
            budget.clone().try_acquire_owned().unwrap(),
            by,
            move || std::thread::current().id() == caller,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(warm.buffers[0].len(), BODY_CHUNK_SIZE);
    }

    #[test]
    fn timed_out_cold_receives_keep_registration_slots_until_their_workers_exit() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (release, gate) = std::sync::mpsc::channel();
            let (started, running) = oneshot::channel();
            let busy = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(10)).unwrap();
            });
            running.await.unwrap();
            let pool = crate::BufferPool::new(vec![]);
            let jobs = Arc::new(Semaphore::new(2));
            let bytes = Arc::new(Semaphore::new(3 * BODY_CHUNK_SIZE));
            let allocate = |deadline| {
                PayloadRead::allocate(
                    &pool,
                    &jobs,
                    BODY_CHUNK_SIZE,
                    reserve_bytes(&bytes, BODY_CHUNK_SIZE).unwrap(),
                    deadline,
                    || true,
                )
            };

            for held in 1..=2 {
                let by = Instant::now() + Duration::from_millis(100);
                let mut attempt = std::pin::pin!(allocate(by));
                assert!(futures_util::poll!(&mut attempt).is_pending());
                assert!(attempt.await.unwrap().is_none());
                assert_eq!(jobs.available_permits(), 2 - held);
                assert_eq!(bytes.available_permits(), (3 - held) * BODY_CHUNK_SIZE);
            }
            let by = Instant::now() + Duration::from_secs(5);
            assert!(matches!(allocate(by).await, Err(e) if e.kind == ErrorKind::Overloaded));
            // A warm block needs no worker, even with both job slots occupied.
            drop(pool.allocate(BODY_CHUNK_SIZE).unwrap());
            assert!(allocate(by).await.unwrap().is_some());

            release.send(()).unwrap();
            busy.await.unwrap();
            let all_bytes = u32::try_from(3 * BODY_CHUNK_SIZE).unwrap();
            tokio::time::timeout_at(by.into(), async {
                let _jobs = jobs.acquire_many(2).await.unwrap();
                let _bytes = bytes.acquire_many(all_bytes).await.unwrap();
            })
            .await
            .unwrap();
        });
    }

    #[tokio::test]
    async fn confirmed_blocks_return_their_rounded_capacity_after_the_last_view() {
        let ctx = context();
        let capacity = BODY_CHUNK_SIZE + BYTE_LIMIT;
        let large = LargeTransfers::new(capacity);
        let full = ctx.state.buffer_pool.allocate(BODY_CHUNK_SIZE).unwrap();
        let mut tail = ctx.state.buffer_pool.allocate(7).unwrap();
        tail.set_len(7);
        tail.copy_from_slice(b"payload");
        let permit = reserve_bytes(&large.recv_bytes, capacity).unwrap();
        let mut payload =
            Payload::from_reserved_segments(vec![full, tail], permit, Buffer::capacity);
        assert_eq!(large.recv_bytes.available_permits(), 0);
        payload.advance(BODY_CHUNK_SIZE);
        assert_eq!(large.recv_bytes.available_permits(), BODY_CHUNK_SIZE);
        let bytes = payload.into_bytes();
        let slice = bytes.slice(1..4);
        drop(bytes);
        large.close();
        assert_eq!(large.recv_bytes.available_permits(), BODY_CHUNK_SIZE);
        assert_eq!(&slice[..], b"ayl");
        drop(slice);
        assert_eq!(large.recv_bytes.available_permits(), capacity);
    }
}

#[cfg(test)]
mod lifecycle_tests {
    //! Provider-QP ownership tests and large-response admission regression coverage.
    //!
    //! The fixture reserves a live CQ and creates a registered-memory pool, but
    //! never registers its socket with the poller. Large sends still cross the
    //! normal transport-acceptance boundary; their descriptors remain in the
    //! owned pending queue instead of being posted on the unconnected QP.

    use ruapc_wire::{
        RdmaBinding,
        frame::{decode_delivery_rpc, decode_owned_frames},
        parse_body,
    };

    use super::*;
    use crate::{
        Client, Context, Endpoint, Payload, PayloadFormat, Receiver, ReplyKind, Router, Server,
        SocketPoolConfig, Transport,
        core::spawn_handler,
        rdma::{
            DevicePollers, PollerConfig, RdmaBandwidthLimiter, RdmaConnectionConfig, RdmaNicInfo,
            RdmaPathInfo, RdmaQueuePairConfig, RdmaSocketConfig, SendPermit,
            test_utils::{make_rdma_devices, small_rdma_config},
        },
    };
    use ruapc_rdma::{CompletionQueue, QueuePair};
    use std::sync::atomic::Ordering;

    #[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    struct EchoBody(String);

    #[crate::service]
    trait BodyService {
        async fn echo(&self, ctx: &Context, value: &EchoBody) -> Result<String>;
    }

    struct CapturePath(tokio::sync::mpsc::UnboundedSender<Arc<RdmaSocket>>);
    impl BodyService for CapturePath {
        async fn echo(&self, ctx: &Context, value: &EchoBody) -> Result<String> {
            self.0.send(ctx.rdma_ingress().unwrap()).unwrap();
            Ok(value.0.clone())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn expired_callback_releases_qos_while_delivery_still_needs_confirmation() {
        let mut config = small_rdma_config();
        config.rdma.as_mut().unwrap().peers.preconnect_max_per_peer = 1;
        let service = || {
            let (paths, received) = tokio::sync::mpsc::unbounded_channel();
            let mut router = Router::default();
            BodyService::ruapc_export(Arc::new(CapturePath(paths)), &mut router);
            (router, received)
        };
        let (router, mut requests) = service();
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let (router, mut callbacks) = service();
        let ctx = Context::create_with_router(router, &config)
            .unwrap()
            .with_endpoint(endpoint.clone());
        let Socket::RDMA(reader) = ctx
            .state
            .socket_pool
            .acquire(&endpoint, &ctx.state)
            .await
            .unwrap()
        else {
            panic!("expected RDMA");
        };
        let client = Client::default();
        let ping = EchoBody("ping".into());
        assert_eq!(client.echo(&ctx, &ping).await.unwrap(), ping.0);
        let source = requests.recv().await.unwrap();
        let parent = Context::server_ctx(
            server.state(),
            Socket::RDMA(source.clone()),
            MsgMeta::default().with_timeout_ms(30_000),
        );
        let send_budget = source.large().send_bytes.available_permits();
        let recv_budget = reader.large().recv_bytes.available_permits();
        let (gate, held) = oneshot::channel();
        *reader.large().hold_validation.lock().unwrap() = Some(gate);
        let body = EchoBody("x".repeat(64 << 10));
        let callback = client.echo(&parent, &body);
        tokio::pin!(callback);
        let (validation, valid) = tokio::select! {
            result = &mut callback => panic!("callback finished before validation: {result:?}"),
            gate = tokio::time::timeout(Duration::from_secs(5), held) => gate.unwrap().unwrap(),
        };
        assert!(valid);
        let qos = crate::RdmaQos {
            service_level: 1,
            traffic_class: 0,
        };
        let other = client.with_rdma_qos(qos);
        let switch = || other.echo(&ctx, &ping);
        assert_eq!(switch().await.unwrap_err().kind, ErrorKind::Overloaded);
        assert_eq!(callback.await.unwrap_err().kind, ErrorKind::Timeout);

        // The relative wire timeout starts on arrival. Wait for the
        // receiver's deadline too, without releasing the validation reply.
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Err(error) = switch().await {
                assert_eq!(error.kind, ErrorKind::Overloaded);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("expired callback still occupies the only QoS slot");
        assert_eq!(requests.try_recv().unwrap().session.qos, qos);
        assert!(!reader.is_active());
        assert!(source.large().send_bytes.available_permits() < send_budget);
        assert!(reader.large().recv_bytes.available_permits() < recv_budget);
        validation.send(valid).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while source.large().send_bytes.available_permits() != send_budget
                || reader.large().recv_bytes.available_permits() != recv_budget
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Discarded must settle both budgets on the draining path");
        assert!(source.state.is_ok() && reader.state.is_ok());
        assert!(callbacks.try_recv().is_err());
        drop((source, reader));
        ctx.state.socket_pool.stop();
        server.stop();
        tokio::join!(ctx.state.socket_pool.join(), server.join());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn full_application_slots_and_rejected_bodies_leave_the_path_usable() {
        let mut config = small_rdma_config();
        config.max_inflight_requests = 1;
        let mut router = Router::default();
        let (paths, mut received_paths) = tokio::sync::mpsc::unbounded_channel();
        BodyService::ruapc_export(Arc::new(CapturePath(paths)), &mut router);
        let server = Server::create(router, &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [address]).unwrap();
        let ctx = Context::create(&config)
            .unwrap()
            .with_endpoint(endpoint.clone());
        let Socket::RDMA(client_path) = ctx
            .state
            .socket_pool
            .acquire(&endpoint, &ctx.state)
            .await
            .unwrap()
        else {
            panic!("expected RDMA");
        };
        let client = Client {
            max_retries: 0,
            ..Default::default()
        };
        let small = EchoBody("ping".into());
        let large = EchoBody("x".repeat(64 << 10));
        assert_eq!(client.echo(&ctx, &small).await.unwrap(), small.0);
        let server_path = received_paths.recv().await.unwrap();

        // The client must receive the reply and validate the request even
        // while another handler occupies its only application slot.
        let (release, held) = oneshot::channel::<()>();
        spawn_handler(
            ctx.clone(),
            "Test/hold",
            Payload::empty(),
            move |_, _| async move {
                let _ = held.await;
            },
        );
        assert_eq!(ctx.state.server_inflight.load(Ordering::Relaxed), 1);
        // Intercept the actual validation after the complete response READ.
        // The application waiter must still be pending until the verdict arrives.
        let (gate, held) = oneshot::channel();
        *client_path.large().hold_validation.lock().unwrap() = Some(gate);
        let reply = client.echo(&ctx, &large);
        tokio::pin!(reply);
        let (validation, valid) = tokio::select! {
            result = &mut reply => panic!("response dispatched before validation: {:?}", result.map(drop)),
            gate = tokio::time::timeout(Duration::from_secs(5), held) => gate.unwrap().unwrap(),
        };
        assert!(valid);
        assert!(futures_util::poll!(&mut reply).is_pending());
        validation.send(valid).unwrap();
        assert_eq!(reply.await.unwrap(), large.0);

        assert!(Arc::ptr_eq(
            &server_path,
            &received_paths.recv().await.unwrap()
        ));

        // Cancel M after all response READs have settled but before the local
        // validation reply is consumed. D must discard the delivery and free
        // the server's response body without disturbing the same physical QP.
        let (gate, decided) = oneshot::channel();
        *client_path.large().hold_validation.lock().unwrap() = Some(gate);
        let mut cancelled = Box::pin(client.echo(&ctx, &large));
        let (validation, valid) = tokio::select! {
            result = &mut cancelled => panic!("unexpected early reply: {:?}", result.map(drop)),
            gate = tokio::time::timeout(Duration::from_secs(5), decided) => gate.unwrap().unwrap(),
        };
        assert!(valid);
        assert!(
            !server_path
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        drop(cancelled);
        validation.send(valid).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !server_path
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .is_empty()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("discarded response must release its delivery source");
        assert!(server_path.state.is_ok());
        assert!(Arc::ptr_eq(
            &server_path,
            &received_paths.recv().await.unwrap()
        ));

        // Reject the request on the server before any READ. The client must
        // see the exact call's error, and the handler must not run.
        let take_budget = |s: &Arc<RdmaSocket>| {
            let bytes = &s.large().recv_bytes;
            reserve_bytes(bytes, bytes.available_permits()).unwrap()
        };
        let budget = take_budget(&server_path);
        assert_eq!(
            client.echo(&ctx, &large).await.unwrap_err().kind,
            ErrorKind::Overloaded
        );
        assert!(received_paths.try_recv().is_err());
        drop(budget);

        // Reject just the response on the client. The server already ran
        // the handler and releases the response buffers after the rejection.
        let budget = take_budget(&client_path);
        assert_eq!(
            client.echo(&ctx, &large).await.unwrap_err().kind,
            ErrorKind::Overloaded
        );
        assert!(Arc::ptr_eq(
            &server_path,
            &received_paths.recv().await.unwrap()
        ));
        drop(budget);
        assert_eq!(client.echo(&ctx, &large).await.unwrap(), large.0);
        assert!(Arc::ptr_eq(
            &server_path,
            &received_paths.recv().await.unwrap()
        ));
        assert!(client_path.state.is_ok());
        release.send(()).unwrap();
        drop(client_path);
        drop(server_path);
        ctx.state.socket_pool.stop();
        ctx.state.socket_pool.join().await;
        server.stop();
        server.join().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_request_during_a_partly_posted_body_read_keeps_its_sources() {
        let (paths, mut dispatched) = tokio::sync::mpsc::unbounded_channel();
        let mut router = Router::default();
        BodyService::ruapc_export(Arc::new(CapturePath(paths)), &mut router);
        let connection = crate::rdma::test_utils::RdmaConnection::with_router(router).await;
        let source = &connection.socket;
        let ctx = Context::server_ctx(
            &connection.context.state,
            Socket::RDMA(source.clone()),
            MsgMeta::default().with_timeout_ms(30_000),
        );
        let client = Client {
            timeout: Duration::from_secs(30),
            max_retries: 0,
            ..Default::default()
        };
        let small = EchoBody("ping".into());
        assert_eq!(client.echo(&ctx, &small).await.unwrap(), small.0);
        let reader = dispatched.recv().await.unwrap();

        let send_budget = source.large().send_bytes.available_permits();
        let recv_budget = reader.large().recv_bytes.available_permits();
        let sq = &reader.read_credits().sq;
        let held = sq
            .try_acquire_many((sq.available_permits() - 1) as u32)
            .unwrap();
        let (gate, posted) = oneshot::channel();
        *reader.large().hold_partial_read.lock().unwrap() = Some(gate);
        let (gate, validation) = oneshot::channel();
        *reader.large().hold_validation.lock().unwrap() = Some(gate);
        let body = EchoBody("x".repeat(BODY_CHUNK_SIZE + 1));
        let mut call = Box::pin(client.echo(&ctx, &body));
        let by = tokio::time::Instant::now() + Duration::from_secs(10);
        let resume = tokio::select! {
            result = &mut call => panic!("business call finished before its READ: {:?}", result.map(drop)),
            gate = tokio::time::timeout_at(by, posted) => gate.unwrap().unwrap(),
        };
        // At least one real WR was accepted, and another WR in this batch
        // cannot post until we resume it. Cancellation must only revoke M.
        drop(call);
        {
            let sources = source.large().sources.lock().unwrap();
            assert_eq!(sources.active.len(), 1);
            let body = sources.active.values().next().unwrap();
            let (id, binding) = body.request_id.unwrap();
            assert!(!ctx.state.waiter.pending_on_connection(id, binding));
            assert_eq!(body.phase, SourcePhase::Published);
            assert_eq!(body._body.blocks.len(), 2);
            assert_eq!(
                send_budget - source.large().send_bytes.available_permits(),
                body._body.permit.num_permits()
            );
        }
        assert!(reader.large().recv_bytes.available_permits() < recv_budget);
        assert!(dispatched.try_recv().is_err());

        drop(held);
        resume.send(()).unwrap();
        let (deliver_verdict, valid) = tokio::time::timeout_at(by, validation)
            .await
            .unwrap()
            .unwrap();
        assert!(!valid);
        assert!(source.large().send_bytes.available_permits() < send_budget);
        deliver_verdict.send(valid).unwrap();
        tokio::time::timeout_at(by, async {
            while source.large().send_bytes.available_permits() != send_budget
                || reader.large().recv_bytes.available_permits() != recv_budget
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Discarded must settle both budgets");
        assert!(source.state.is_ok() && reader.state.is_ok());
        assert!(dispatched.try_recv().is_err());
        assert_eq!(client.echo(&ctx, &small).await.unwrap(), small.0);
        assert!(Arc::ptr_eq(&reader, &dispatched.recv().await.unwrap()));
        drop(reader);
        drop(ctx);
        connection.shutdown().await;
    }

    const INLINE_BYTES: usize = 16 * 1024;
    const LARGE_BYTES: usize = 1024 * 1024;
    const BYTE_BUDGET: usize = 4 * 1024 * 1024;

    fn decode_delivery(descriptor: Buffer) -> DeliveryRequest {
        let mut delivery = None;
        decode_owned_frames(Bytes::from_owner(descriptor), |bytes| -> Result<()> {
            let (meta, payload) = parse_body(&bytes)?;
            let DeliveryRpc::Deliver(body) = decode_delivery_rpc(meta, &bytes[payload..])? else {
                panic!("expected a delivery request");
            };
            assert!(delivery.replace(body).is_none());
            Ok(())
        })
        .unwrap();
        delivery.unwrap()
    }

    struct Fixture {
        socket: Arc<RdmaSocket>,
        pending: tokio::sync::mpsc::Receiver<Buffer>,
        cq: Arc<CompletionQueue>,
        _pollers: DevicePollers,
        state: Arc<State>,
        _stop: tokio_util::sync::DropGuard,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_pool(|pool| pool)
        }

        fn with_pool(
            select: impl FnOnce(Arc<crate::BufferPool>) -> Arc<crate::BufferPool>,
        ) -> Self {
            let devices = make_rdma_devices();
            let device = &devices[0];
            let pool = ruapc_bufpool::BufferPoolBuilder::new(
                devices.iter().map(|device| device.registrar()).collect(),
            )
            .build();
            let connection = RdmaConnectionConfig {
                qp: RdmaQueuePairConfig {
                    max_send_wr: 4,
                    max_recv_wr: 4,
                    max_send_sge: 1,
                    max_recv_sge: 1,
                    max_inline_data: 0,
                },
                recv_queue_len: 2,
                max_msg_size: INLINE_BYTES as u32,
                max_body_bytes: LARGE_BYTES as u64,
                traffic_class: 0,
                service_level: 0,
            };
            let pollers = DevicePollers::default();
            let (poller, reservation) = pollers
                .reserve(
                    device,
                    PollerConfig {
                        cq_len: 64,
                        read_limit: 2,
                        spin_us: 0,
                        dispatch_workers: 1,
                        dispatch_spin_us: 0,
                    },
                    1,
                    &connection,
                )
                .unwrap();
            let mut attrs = ruapc_rdma::ibv_qp_init_attr {
                qp_type: ruapc_rdma::ibv_qp_type::IBV_QPT_RC,
                cap: ruapc_rdma::ibv_qp_cap {
                    max_send_wr: 4,
                    max_recv_wr: 4,
                    max_send_sge: 1,
                    max_recv_sge: 1,
                    ..Default::default()
                },
                ..Default::default()
            };
            let qp =
                QueuePair::create(device.pd(), poller.cq(), &mut attrs, device.index()).unwrap();
            let nic = RdmaNicInfo {
                device: device.info().name.clone(),
                port_num: device.info().ports[0].port_num,
                gid_index: 0,
                ip: None,
            };
            let (pending_sender, pending) = tokio::sync::mpsc::channel(4);
            let socket = RdmaSocket::new(
                reservation.bind(qp),
                select(pool),
                pending_sender,
                RdmaSocketConfig {
                    remote_domain: 1,
                    remote_bandwidth_bps: None,
                    accepted_id: None,
                    failure: None,
                    session: crate::rdma::RdmaSession::isolated(),
                    max_msg_size: INLINE_BYTES,
                    max_body_bytes: LARGE_BYTES,
                    max_inflight_large_bytes: BYTE_BUDGET,
                    send_window: 1,
                    path: RdmaPathInfo {
                        local: nic.clone(),
                        remote: nic.clone(),
                        same_connectivity_domain: true,
                    },
                    read_timeout: None,
                    read_permits: Arc::new(Semaphore::new(2)),
                    bandwidth_limiter: Arc::new(RdmaBandwidthLimiter::new(
                        nic.device,
                        nic.port_num,
                        0,
                        Duration::ZERO,
                        Duration::ZERO,
                    )),
                    sq_read_cap: 2,
                    progress: Default::default(),
                },
            );
            crate::rdma::RdmaSession::attach(&socket).unwrap();
            socket.mark_active();
            let (state, stop) = State::create(
                Router::default(),
                &SocketPoolConfig {
                    rdma: None,
                    ..Default::default()
                },
            )
            .unwrap();
            Self {
                socket,
                pending,
                cq: poller.cq().clone(),
                _pollers: pollers,
                state,
                _stop: stop,
            }
        }

        async fn publish_request(&mut self, msgid: u64) -> (DeliveryRequest, usize) {
            let mut meta =
                MsgMeta::request("Lifecycle/large".into(), msgid, PayloadFormat::MessagePack)
                    .with_timeout_ms(30_000);
            let payload = "x".repeat(64 * 1024);
            Socket::RDMA(self.socket.clone())
                .send(&mut meta, &payload, &self.state)
                .await
                .unwrap();
            let descriptor = self
                .pending
                .try_recv()
                .expect("accepted delivery is queued");
            let delivery = decode_delivery(descriptor);
            assert_eq!(delivery.meta.msgid, msgid);
            assert_eq!(delivery.meta.rdma_binding(), RdmaBinding::Session);
            assert_eq!(delivery.meta.payload_format(), PayloadFormat::MessagePack);
            assert!(
                self.state
                    .waiter
                    .pending_on_connection(msgid, self.socket.session.conn_id)
            );
            let capacity = self.socket.large().sources.lock().unwrap().active
                [&delivery.delivery_id]
                ._body
                .blocks
                .iter()
                .map(Buffer::capacity)
                .sum::<usize>();
            (delivery, capacity)
        }

        fn block_inline_queue(&self) {
            // Exhaust the software window without posting on the fixture's
            // unconnected QP, then fill every pending queue slot.
            assert!(matches!(
                self.socket.state.try_acquire(),
                SendPermit::Granted { .. }
            ));
            for _ in 0..4 {
                let mut queued = self.socket.rdmabuf_pool.allocate(1).unwrap();
                queued.set_len(0);
                self.socket.pending_sender.try_send(queued).unwrap();
            }
        }
    }

    #[test]
    fn cancelled_cold_deliveries_bound_queued_work_until_the_blocking_worker_runs() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let fixture = Fixture::new();
            let path = &fixture.socket;
            let quota = &path.large().descriptor_registrations;
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let (started, running) = oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = wait.recv();
            });
            running.await.unwrap();
            let by = Instant::now() + Duration::from_secs(30);
            for _ in 0..MAX_TRANSFERS {
                let mut allocating =
                    Box::pin(path.allocate_descriptor(32, RdmaBinding::Session, by));
                assert!(futures_util::poll!(&mut allocating).is_pending());
                drop(allocating);
            }
            assert_eq!(quota.available_permits(), 0);
            let error = path
                .allocate_descriptor(32, RdmaBinding::Session, by)
                .await
                .unwrap_err();
            assert_eq!(error.into_error().kind, ErrorKind::Overloaded);

            drop(release);
            worker.await.unwrap();
            let recovered = tokio::time::timeout(
                Duration::from_secs(5),
                quota.acquire_many(MAX_TRANSFERS as u32),
            )
            .await
            .unwrap()
            .unwrap();
            drop(recovered);
            assert!(
                path.allocate_descriptor(32, RdmaBinding::Session, by)
                    .await
                    .is_ok()
            );
            assert!(path.state.is_ok());
            let state = fixture.state.clone();
            drop(fixture);
            state.socket_pool.join().await;
        });
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocked_descriptor_registration_leaves_source_sweeps_available() {
        use ruapc_bufpool::managed::ArenaServer;
        use std::os::unix::net::UnixStream;

        let (local, peer) = UnixStream::pair().unwrap();
        peer.set_nonblocking(true).unwrap();
        let peer = tokio::net::UnixStream::from_std(peer).unwrap();
        let mut payload_pool = None;
        let mut fixture = Fixture::with_pool(|pool| {
            payload_pool = Some(pool);
            crate::BufferPool::managed(local, 16 << 20)
        });
        let path = fixture.socket.clone();
        let state = fixture.state.clone();
        let size = 64 << 10;
        let mut body = payload_pool.unwrap().allocate(size).unwrap();
        body.set_len(size);
        let encoded = RemoteBody {
            blocks: vec![body],
            permit: reserve_bytes(&path.large().send_bytes, size).unwrap(),
        };
        let (id, response) = fixture.state.waiter.alloc(Duration::from_secs(2));
        let mut sending = tokio::spawn(async move {
            let mut meta =
                MsgMeta::request("Lifecycle/large".into(), id, PayloadFormat::MessagePack);
            let request =
                SendRequest::bind(&mut meta, &state.waiter, path.session.conn_id).unwrap();
            path.deliver(
                &mut meta,
                encoded,
                &request,
                request.deadline(),
                &mut Default::default(),
            )
            .await
        });
        // The source was prepared separately. This growth request can only
        // come from the delivery descriptor. Hold it pending at the registrar.
        tokio::time::timeout(Duration::from_secs(5), peer.readable())
            .await
            .unwrap()
            .unwrap();
        let can_sweep = fixture.socket.large().sources.try_lock().is_ok();
        // Expiry releases the unpublished body and queue slot while the
        // blocking worker is still in registration.
        let deadline_result = tokio::time::timeout(Duration::from_secs(5), &mut sending).await;
        let slots_while_blocked = fixture
            .socket
            .large()
            .descriptor_registrations
            .available_permits();
        let peer = peer.into_std().unwrap();
        peer.set_nonblocking(false).unwrap();
        let serving = tokio::task::spawn_blocking(move || ArenaServer::new(vec![]).serve(peer));
        assert_eq!(
            deadline_result
                .unwrap()
                .unwrap()
                .unwrap_err()
                .into_error()
                .kind,
            ErrorKind::Timeout
        );
        assert!(
            can_sweep,
            "a cold descriptor must not block the shared CQ sweep"
        );
        assert_eq!(slots_while_blocked, MAX_TRANSFERS - 1);
        assert_eq!(fixture.socket.large().sources.lock().unwrap().next, 0);
        assert!(fixture.pending.try_recv().is_err());
        assert_eq!(
            fixture.socket.large().send_bytes.available_permits(),
            BYTE_BUDGET
        );
        assert_eq!(fixture.socket.pending_sender.capacity(), 4);
        drop(response);
        let state = fixture.state.clone();
        drop(fixture);
        serving.await.unwrap().unwrap();
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn valid_delivery_cannot_exceed_this_qps_negotiated_limit() {
        let fixture = Fixture::new();
        let path = &fixture.socket;
        let mut body = path.rdmabuf_pool.allocate(LARGE_BYTES + 1).unwrap();
        body.set_len(LARGE_BYTES + 1);
        let meta = MsgMeta::request("BodyService/echo".into(), 42, PayloadFormat::MessagePack);
        let regions = vec![body.remote_buffer_info(path.device_index()).unwrap()];
        let payload_len = body.len() as u64;
        prepare_delivery(&meta, payload_len, &regions, INLINE_BYTES).unwrap();
        let delivery = DeliveryRpc::Deliver(DeliveryRequest {
            delivery_id: 1,
            meta,
            payload_len,
            regions,
        });
        assert!(
            path.handle_delivery_rpc(delivery, &fixture.state, Instant::now())
                .unwrap_err()
                .msg
                .contains("negotiated body limit")
        );
        assert!(path.large().receivers.lock().unwrap().active.is_empty());
        let state = fixture.state.clone();
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn validation_reply_is_bound_to_a_completed_read_and_its_physical_connection() {
        let fixture = Fixture::new();
        let id = 7;
        fixture
            .socket
            .large()
            .receivers
            .lock()
            .unwrap()
            .active
            .insert(id, ReceivePhase::Reading);
        let validation = DeliveryRpc::Validated {
            delivery_id: id,
            valid: true,
        };
        // An early validation can never authorize a later READ.
        assert!(
            fixture
                .socket
                .handle_delivery_inner(validation.clone(), &fixture.state, Instant::now())
                .is_err()
        );
        let mut waiting = Box::pin(fixture.socket.validate_delivery_read(id));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        fixture
            .socket
            .handle_delivery_rpc(validation, &fixture.state, Instant::now())
            .unwrap();
        waiting.await.unwrap();
        let state = fixture.state.clone();
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn delivery_receipt_is_qp_scoped_and_can_follow_the_business_reply() {
        let mut fixture = Fixture::new();
        let other = Fixture::new();
        let state = fixture.state.clone();
        let other_state = other.state.clone();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        let (delivery, capacity) = fixture.publish_request(msgid).await;
        let budget = fixture.socket.large().send_bytes.clone();

        let done = DeliveryRpc::Validate {
            delivery_id: delivery.delivery_id,
        };
        assert!(
            other
                .socket
                .handle_delivery_rpc(done.clone(), &other_state, Instant::now())
                .is_err()
        );
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().active.len(),
            1
        );
        assert_eq!(budget.available_permits(), BYTE_BUDGET - capacity);
        fixture
            .socket
            .handle_delivery_rpc(done, &state, Instant::now())
            .unwrap();
        // Ordinary dispatch resolves M without waiting for the receipt for D.
        let reply = Message::new(
            delivery.meta.response_to(ReplyKind::Application),
            Payload::empty(),
        );
        state
            .handle_recv(&Socket::RDMA(fixture.socket.clone()), reply)
            .unwrap();
        assert_eq!(response.recv().await.unwrap().meta.msgid, msgid);
        assert!(!state.waiter.contains_message_id(msgid));
        assert_eq!(budget.available_permits(), BYTE_BUDGET - capacity);
        fixture
            .socket
            .handle_delivery_rpc(
                DeliveryRpc::Delivered {
                    delivery_id: delivery.delivery_id,
                },
                &state,
                Instant::now(),
            )
            .unwrap();
        assert_eq!(budget.available_permits(), BYTE_BUDGET);

        drop(fixture);
        drop(other);
        state.socket_pool.join().await;
        other_state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn confirmed_request_keeps_its_deadline_across_dispatch() {
        let fixture = Fixture::new();
        let path = &fixture.socket;
        let mut router = Router::default();
        let (report, mut received) = tokio::sync::mpsc::unbounded_channel();
        router.add_method::<(), ()>(
            "Large/check",
            Box::new(move |ctx, _| {
                report
                    .send((ctx.deadline(), ctx.is_expired(), ctx.msg_meta().timeout_ms))
                    .unwrap();
                Ok(())
            }),
        );
        let (state, _stop) = State::create(router, &SocketPoolConfig::stream_only()).unwrap();
        // The remaining whole milliseconds reported at confirmation were positive.
        // Dispatch was delayed long enough for the actual deadline to pass.
        let deadline = Instant::now() - Duration::from_millis(1);
        let mut meta = MsgMeta::request("Large/check".into(), 7, PayloadFormat::MessagePack)
            .with_timeout_ms(300);
        meta.set_rdma_binding(RdmaBinding::Session);
        let buffer = path.rdmabuf_pool.allocate(64 << 10).unwrap();
        let read = PayloadRead {
            permit: reserve_bytes(&path.large().recv_bytes, buffer.capacity()).unwrap(),
            buffers: vec![buffer],
            #[cfg(target_os = "linux")]
            managed: None,
        };
        ConfirmedDelivery {
            meta,
            read,
            deadline,
        }
        .dispatch(path, &state)
        .unwrap();
        assert_eq!(received.try_recv().unwrap(), (Some(deadline), true, 300));
        assert_eq!(path.large().recv_bytes.available_permits(), BYTE_BUDGET);
    }

    #[tokio::test]
    async fn confirmed_response_after_its_local_deadline_returns_timeout_and_capacity() {
        let fixture = Fixture::new();
        let path = &fixture.socket;
        let state = &fixture.state;
        let (id, waiting) = state.waiter.alloc(Duration::ZERO);
        state.waiter.bind_connection(id, path.session.conn_id);
        let mut meta = MsgMeta::response(id, PayloadFormat::MessagePack, ReplyKind::Application);
        meta.set_rdma_binding(RdmaBinding::Session);
        let buffer = path.rdmabuf_pool.allocate(64 << 10).unwrap();
        let budget = &path.large().recv_bytes;
        let read = PayloadRead {
            permit: reserve_bytes(budget, buffer.capacity()).unwrap(),
            buffers: vec![buffer],
            #[cfg(target_os = "linux")]
            managed: None,
        };
        // No await (or expiry sweep) between registering the waiter and
        // delivering the settled READ with a positive transfer validation.
        ConfirmedDelivery {
            meta,
            read,
            deadline: Instant::now(),
        }
        .dispatch(path, state)
        .unwrap();
        assert_eq!(waiting.recv().await.unwrap_err().kind, ErrorKind::Timeout);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        assert!(path.state.is_ok());
        let state = state.clone();
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn response_waiting_for_first_read_credit_obeys_its_bound_deadline() {
        let mut fixture = Fixture::new();
        let state = fixture.state.clone();
        let (id, waiting) = state.waiter.alloc(Duration::from_millis(600));
        let (mut delivery, _) = fixture.publish_request(id).await;
        delivery.meta = delivery.meta.response_to(ReplyKind::Application);
        let path = &fixture.socket;
        let blocked = path.read_credits().hold_device_capacity();
        let budget = path.large().recv_bytes.available_permits();
        assert!(path.read_timeout.is_none());
        let mut reading = Box::pin(path.receive_delivery(delivery, &state, Instant::now(), None));
        assert!(futures_util::poll!(&mut reading).is_pending());
        assert!(path.large().recv_bytes.available_permits() < budget);
        tokio::time::timeout(Duration::from_secs(3), reading)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(waiting.recv().await.unwrap_err().kind, ErrorKind::Timeout);
        assert_eq!(path.large().recv_bytes.available_permits(), budget);
        assert!(path.state.is_ok());
        drop(blocked);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn rejected_delivery_releases_its_source_and_fails_only_the_bound_call() {
        let mut fixture = Fixture::new();
        let state = fixture.state.clone();
        let (first, dropped) = state.waiter.alloc(Duration::from_secs(30));
        let (second, live) = state.waiter.alloc(Duration::from_secs(30));
        let (a, _) = fixture.publish_request(first).await;
        let (b, charge) = fixture.publish_request(second).await;
        fixture
            .socket
            .handle_delivery_rpc(
                DeliveryRpc::Rejected {
                    delivery_id: a.delivery_id,
                    reason: PayloadReject::Overloaded,
                },
                &state,
                Instant::now(),
            )
            .unwrap();
        assert_eq!(
            dropped.recv().await.unwrap_err().kind,
            ErrorKind::Overloaded
        );
        assert!(
            state
                .waiter
                .pending_on_connection(second, fixture.socket.session.conn_id)
        );
        assert_eq!(
            fixture.socket.large().send_bytes.available_permits(),
            BYTE_BUDGET - charge
        );
        assert!(
            fixture
                .socket
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .contains_key(&b.delivery_id)
        );
        assert!(fixture.socket.state.is_ok());
        drop(live);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn accepted_sources_survive_waiter_cancellation_expiry_and_socket_error() {
        let mut fixture = Fixture::new();
        let state = fixture.state.clone();
        let budget = fixture.socket.large().send_bytes.clone();
        let cq = fixture.cq.clone();
        let socket = Arc::downgrade(&fixture.socket);
        let (cancelled_id, cancelled) = state.waiter.alloc(Duration::from_secs(30));
        let (_, first_capacity) = fixture.publish_request(cancelled_id).await;
        let (expired_id, expired) = state.waiter.alloc(Duration::from_secs(30));
        let (second, second_capacity) = fixture.publish_request(expired_id).await;
        // The second source is already validated. Losing its delivery receipt
        // must keep it pinned even after the original waiter and QP fail.
        fixture
            .socket
            .handle_delivery_rpc(
                DeliveryRpc::Validate {
                    delivery_id: second.delivery_id,
                },
                &state,
                Instant::now(),
            )
            .unwrap();
        let retained = BYTE_BUDGET - first_capacity - second_capacity;
        assert_eq!(budget.available_permits(), retained);

        drop(cancelled);
        assert!(!state.waiter.contains_message_id(cancelled_id));
        state
            .waiter
            .expire(Instant::now() + Duration::from_secs(60));
        assert!(!state.waiter.contains_message_id(expired_id));
        assert_eq!(budget.available_permits(), retained);
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().active.len(),
            2
        );

        fixture.socket.set_error();
        assert!(!fixture.socket.state.is_ok());
        assert!(budget.is_closed());
        assert_eq!(budget.available_permits(), retained);
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().active.len(),
            2
        );
        assert_eq!(cq.qp_registry_stats().active, 1);

        drop(expired);
        drop(fixture);
        assert!(socket.upgrade().is_none());
        assert_eq!(cq.qp_registry_stats().active, 0);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn abandoning_a_receive_closes_the_qp_without_releasing_accepted_sources() {
        let mut fixture = Fixture::new();
        let state = fixture.state.clone();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        let (_, capacity) = fixture.publish_request(msgid).await;
        let budget = fixture.socket.large().send_bytes.clone();
        let cq = fixture.cq.clone();
        let delivery_id = 71;
        fixture
            .socket
            .large()
            .receivers
            .lock()
            .unwrap()
            .active
            .insert(delivery_id, ReceivePhase::Reading);

        drop(ReceiveGuard {
            socket: fixture.socket.clone(),
            id: delivery_id,
            settled: false,
        });
        assert!(!fixture.socket.state.is_ok());
        assert!(
            fixture
                .socket
                .large()
                .receivers
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().active.len(),
            1
        );
        assert_eq!(budget.available_permits(), BYTE_BUDGET - capacity);
        assert_eq!(cq.qp_registry_stats().active, 1);

        drop(response);
        drop(fixture);
        assert_eq!(cq.qp_registry_stats().active, 0);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn a_replayed_delivery_cannot_start_a_second_receiver() {
        let mut fixture = Fixture::new();
        let state = fixture.state.clone();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        let (mut delivery, capacity) = fixture.publish_request(msgid).await;
        let budget = fixture.socket.large().send_bytes.clone();
        // The spawned receiver will skip READ because no waiter wants this
        // response. This allows receive admission on an unconnected QP.
        delivery.meta = delivery.meta.response_to(ReplyKind::Application);
        delivery.meta.msgid = u64::MAX;
        fixture
            .socket
            .handle_delivery_rpc(
                DeliveryRpc::Deliver(delivery.clone()),
                &state,
                Instant::now(),
            )
            .unwrap();
        let owners = Arc::strong_count(&fixture.socket);
        let error = fixture
            .socket
            .handle_delivery_rpc(DeliveryRpc::Deliver(delivery), &state, Instant::now())
            .unwrap_err();
        assert!(error.msg.contains("replayed"), "{error}");
        assert_eq!(Arc::strong_count(&fixture.socket), owners);
        assert!(!fixture.socket.state.is_ok());
        assert!(
            fixture
                .socket
                .large()
                .receivers
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().active.len(),
            1
        );
        assert_eq!(budget.available_permits(), BYTE_BUDGET - capacity);
        assert_eq!(
            fixture.socket.large().recv_bytes.available_permits(),
            BYTE_BUDGET
        );

        // Cancel and join the one supervised receiver before dropping its socket.
        state.socket_pool.stop();
        state.socket_pool.join().await;
        assert_eq!(Arc::strong_count(&fixture.socket), 1);
        assert!(!fixture.socket.state.is_ok());
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().active.len(),
            1
        );
        assert_eq!(budget.available_permits(), BYTE_BUDGET - capacity);
        let cq = fixture.cq.clone();
        drop(response);
        drop(fixture);
        assert_eq!(cq.qp_registry_stats().active, 0);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
    }

    #[tokio::test]
    async fn full_receive_table_rejects_before_read_and_permanently_remembers_the_delivery() {
        let mut fixture = Fixture::new();
        let state = fixture.state.clone();
        let path = fixture.socket.clone();
        let (id, waiter) = state.waiter.alloc(Duration::from_secs(30));
        let (delivery, _) = fixture.publish_request(id).await;
        {
            let mut receivers = path.large().receivers.lock().unwrap();
            for prior in 1..=MAX_TRANSFERS as u64 {
                let id = delivery.delivery_id + prior;
                receivers.seen.insert(id).unwrap();
                receivers.active.insert(id, ReceivePhase::Reading);
            }
        }
        let delivery_id = delivery.delivery_id;
        let control = DeliveryRpc::Deliver(delivery);
        path.handle_delivery_rpc(control.clone(), &state, Instant::now())
            .unwrap();
        assert!(path.state.is_ok());
        assert!(path.payload_controls.ready());
        assert_eq!(path.large().recv_bytes.available_permits(), BYTE_BUDGET);
        {
            let active = path.large().receivers.lock().unwrap();
            assert_eq!(active.active.len(), MAX_TRANSFERS);
            assert!(!active.active.contains_key(&delivery_id));
        }
        let mut frame = path.rdmabuf_pool.allocate(INLINE_BYTES).unwrap();
        path.payload_controls
            .pack(&mut frame, INLINE_BYTES)
            .unwrap();
        let expected = encode_delivery_terminal(&DeliveryRpc::Rejected {
            delivery_id,
            reason: PayloadReject::Overloaded,
        })
        .unwrap();
        assert_eq!(frame.as_slice(), expected.as_ref());
        assert!(!path.payload_controls.ready());
        let error = path
            .handle_delivery_rpc(control, &state, Instant::now())
            .unwrap_err();
        assert!(error.msg.contains("replayed"));
        assert!(!path.payload_controls.ready());
        assert!(!path.state.is_ok());
        drop(waiter);
        drop(path);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn excessive_delivery_disorder_closes_connection_and_bounds_replay_tracking() {
        let mut fixture = Fixture::new();
        let state = fixture.state.clone();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        let (mut delivery, capacity) = fixture.publish_request(msgid).await;
        let budget = fixture.socket.large().send_bytes.clone();
        {
            let mut receivers = fixture.socket.large().receivers.lock().unwrap();
            for id in (1..).step_by(2).take(MAX_TRANSFERS) {
                receivers.seen.insert(id).unwrap();
            }
        }
        delivery.delivery_id = (2 * MAX_TRANSFERS + 1) as u64;
        let error = fixture
            .socket
            .handle_delivery_rpc(
                DeliveryRpc::Deliver(delivery.clone()),
                &state,
                Instant::now(),
            )
            .unwrap_err();
        assert!(error.msg.contains("too many out-of-order"), "{error}");
        assert!(!fixture.socket.state.is_ok());
        assert!(
            fixture
                .socket
                .large()
                .receivers
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        let ranges = fixture
            .socket
            .large()
            .receivers
            .lock()
            .unwrap()
            .seen
            .ranges
            .len();
        assert_eq!(ranges, MAX_TRANSFERS + 1);

        // A peer ignoring the protocol error cannot keep growing the interval map.
        for _ in 0..4 {
            delivery.delivery_id += 2;
            let error = fixture
                .socket
                .handle_delivery_rpc(
                    DeliveryRpc::Deliver(delivery.clone()),
                    &state,
                    Instant::now(),
                )
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::ConnectionClosed);
            assert_eq!(
                fixture
                    .socket
                    .large()
                    .receivers
                    .lock()
                    .unwrap()
                    .seen
                    .ranges
                    .len(),
                ranges
            );
        }
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().active.len(),
            1
        );
        assert_eq!(budget.available_permits(), BYTE_BUDGET - capacity);
        let cq = fixture.cq.clone();
        assert_eq!(cq.qp_registry_stats().active, 1);

        drop(response);
        drop(fixture);
        assert_eq!(cq.qp_registry_stats().active, 0);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn abandoned_destination_budget_is_held_until_provider_qp_destruction() {
        let fixture = Fixture::new();
        let state = fixture.state.clone();
        let budget = fixture.socket.large().recv_bytes.clone();
        let cq = fixture.cq.clone();
        let permit = budget
            .clone()
            .try_acquire_many_owned(LARGE_BYTES as u32)
            .unwrap();
        drop(DestinationBudget {
            socket: fixture.socket.clone(),
            permit: Some(permit),
        });

        assert!(!fixture.socket.state.is_ok());
        assert!(budget.is_closed());
        assert_eq!(
            fixture.socket.large().failed_receives.lock().unwrap().len(),
            1
        );
        assert_eq!(budget.available_permits(), BYTE_BUDGET - LARGE_BYTES);
        assert_eq!(cq.qp_registry_stats().active, 1);
        // Repeated closure must not reclaim permits for an unobserved READ.
        fixture.socket.set_error();
        assert_eq!(budget.available_permits(), BYTE_BUDGET - LARGE_BYTES);

        drop(fixture);
        assert_eq!(cq.qp_registry_stats().active, 0);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn exhausted_delivery_ids_reject_before_acceptance_without_wrapping() {
        let fixture = Fixture::new();
        let state = fixture.state.clone();
        let budget = fixture.socket.large().send_bytes.clone();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        fixture.socket.large().sources.lock().unwrap().next = u64::MAX;
        let mut meta =
            MsgMeta::request("Lifecycle/large".into(), msgid, PayloadFormat::MessagePack)
                .with_timeout_ms(30_000);

        let error = fixture
            .socket
            .send(&mut meta, &"x".repeat(64 * 1024), &state)
            .await
            .unwrap_err();
        assert!(error.msg.contains("transfer IDs exhausted"), "{error}");
        assert_eq!(
            fixture.socket.large().sources.lock().unwrap().next,
            u64::MAX
        );
        assert!(
            fixture
                .socket
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        assert!(fixture.pending.is_empty());
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        assert!(fixture.socket.state.is_ok());

        drop(response);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn cancelling_a_queue_blocked_send_releases_unpublished_source_and_budget() {
        let fixture = Fixture::new();
        let state = fixture.state.clone();
        let budget = fixture.socket.large().send_bytes.clone();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        for _ in 0..4 {
            let mut queued = fixture.socket.rdmabuf_pool.allocate(1).unwrap();
            queued.set_len(0);
            fixture.socket.pending_sender.try_send(queued).unwrap();
        }
        let mut meta =
            MsgMeta::request("Lifecycle/large".into(), msgid, PayloadFormat::MessagePack)
                .with_timeout_ms(30_000);
        let payload = "x".repeat(64 * 1024);
        let mut sending = Box::pin(fixture.socket.send(&mut meta, &payload, &state));
        assert!(futures_util::poll!(sending.as_mut()).is_pending());
        assert!(budget.available_permits() < BYTE_BUDGET);
        assert!(
            fixture
                .socket
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        assert_eq!(fixture.socket.large().sources.lock().unwrap().next, 0);
        assert_eq!(fixture.pending.len(), 4);

        drop(sending);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        assert!(
            fixture
                .socket
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        assert_eq!(fixture.pending.len(), 4);
        assert!(fixture.socket.state.is_ok());

        drop(response);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn queue_blocked_send_obeys_business_deadline_without_publishing_source() {
        let fixture = Fixture::new();
        let state = fixture.state.clone();
        let budget = fixture.socket.large().send_bytes.clone();
        for _ in 0..4 {
            let mut queued = fixture.socket.rdmabuf_pool.allocate(1).unwrap();
            queued.set_len(0);
            fixture.socket.pending_sender.try_send(queued).unwrap();
        }
        let payload = "x".repeat(64 * 1024);
        // Start the business deadline after device setup, registration, and queue
        // preparation, so only the blocked send consumes this short budget.
        let (msgid, response) = state.waiter.alloc(Duration::from_millis(100));
        let mut meta =
            MsgMeta::request("Lifecycle/large".into(), msgid, PayloadFormat::MessagePack)
                .with_timeout_ms(100);
        let mut sending = Box::pin(fixture.socket.send(&mut meta, &payload, &state));
        assert!(futures_util::poll!(sending.as_mut()).is_pending());
        assert!(budget.available_permits() < BYTE_BUDGET);
        assert!(
            fixture
                .socket
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        assert_eq!(fixture.socket.large().sources.lock().unwrap().next, 0);
        assert_eq!(fixture.pending.len(), 4);

        let error = tokio::time::timeout(Duration::from_secs(2), sending.as_mut())
            .await
            .expect("queue admission must finish within the request's short deadline")
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        drop(sending);
        assert!(
            fixture
                .socket
                .large()
                .sources
                .lock()
                .unwrap()
                .active
                .is_empty()
        );
        assert_eq!(fixture.socket.large().sources.lock().unwrap().next, 0);
        assert_eq!(budget.available_permits(), BYTE_BUDGET);
        assert_eq!(fixture.pending.len(), 4);
        assert!(fixture.socket.state.is_ok());

        drop(response);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn inline_queue_blocked_send_times_out_without_accepting_a_message() {
        let fixture = Fixture::new();
        let state = fixture.state.clone();
        fixture.block_inline_queue();
        let (msgid, response) = state.waiter.alloc(Duration::from_millis(100));
        let mut meta = MsgMeta::request(Default::default(), msgid, PayloadFormat::MessagePack)
            .with_timeout_ms(100);
        let mut sending = Box::pin(fixture.socket.send(&mut meta, &27, &state));
        assert!(futures_util::poll!(sending.as_mut()).is_pending());
        let error = tokio::time::timeout(Duration::from_secs(2), sending.as_mut())
            .await
            .expect("inline pending admission must honor the request deadline")
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        drop(sending);
        assert_eq!(fixture.pending.len(), 4);
        assert!(fixture.socket.state.is_ok());
        assert_eq!(
            fixture.socket.large().send_bytes.available_permits(),
            BYTE_BUDGET
        );

        drop(response);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn inline_queue_blocked_send_wakes_when_connection_closes() {
        let fixture = Fixture::new();
        let state = fixture.state.clone();
        fixture.block_inline_queue();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        let mut meta = MsgMeta::request(Default::default(), msgid, PayloadFormat::MessagePack)
            .with_timeout_ms(30_000);
        let mut sending = Box::pin(fixture.socket.send(&mut meta, &27, &state));
        assert!(futures_util::poll!(sending.as_mut()).is_pending());
        fixture.socket.set_error();
        let error = tokio::time::timeout(Duration::from_secs(2), sending.as_mut())
            .await
            .expect("connection closure must wake blocked inline admission")
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        drop(sending);
        assert_eq!(fixture.pending.len(), 4);

        drop(response);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn full_window_preserves_binding_error_order_when_deadline_and_close_race() {
        use crate::rdma::rdma_socket::encode::Encoded;

        for full_queue in [false, true] {
            for (binding, expected) in [
                (RdmaBinding::Path, ErrorKind::Timeout),
                (RdmaBinding::Session, ErrorKind::ConnectionClosed),
            ] {
                let fixture = Fixture::new();
                let state = fixture.state.clone();
                if full_queue {
                    fixture.block_inline_queue();
                } else {
                    assert!(matches!(
                        fixture.socket.state.try_acquire(),
                        SendPermit::Granted { .. }
                    ));
                }
                let mut meta =
                    MsgMeta::response(81, PayloadFormat::MessagePack, ReplyKind::Application);
                let Encoded::Inline(frame) = fixture
                    .socket
                    .serialize_msg(binding, &mut meta, &27, None)
                    .unwrap()
                else {
                    panic!("expected an inline frame");
                };
                let request =
                    SendRequest::bind(&mut meta, &state.waiter, fixture.socket.rpc_id(binding))
                        .unwrap();
                // Both events occur after encoding and before final admission.
                fixture.socket.set_error();
                let error = fixture
                    .socket
                    .send_buffer(&mut meta, frame, &request, Some(Instant::now()))
                    .await
                    .unwrap_err();
                assert_eq!(error.into_error().kind, expected);
                assert_eq!(fixture.pending.len(), if full_queue { 4 } else { 0 });
                drop(fixture);
                state.socket_pool.join().await;
            }
        }
    }

    #[tokio::test]
    async fn expired_inline_request_does_not_consume_a_direct_send_credit() {
        let fixture = Fixture::new();
        let state = fixture.state.clone();
        let (msgid, response) = state.waiter.alloc(Duration::ZERO);
        let mut meta = MsgMeta::request(Default::default(), msgid, PayloadFormat::MessagePack);
        let error = fixture
            .socket
            .send(&mut meta, &27, &state)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(fixture.pending.is_empty());
        assert_eq!(
            fixture.socket.state.try_acquire(),
            SendPermit::Granted { window_tail: true }
        );
        assert!(fixture.socket.state.is_ok());

        drop(response);
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn request_and_response_deadlines_apply_during_encoding_and_at_inline_post() {
        struct Late<'a> {
            by: Instant,
            text: &'a str,
            wrote: std::cell::Cell<Option<bool>>,
        }

        impl serde::Serialize for Late<'_> {
            fn serialize<S: serde::Serializer>(
                &self,
                s: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                std::thread::sleep(self.by.saturating_duration_since(Instant::now()));
                let result = s.serialize_str(self.text);
                self.wrote.set(Some(result.is_ok()));
                result
            }
        }

        let fixture = Fixture::new();
        let state = &fixture.state;
        let text = "x".repeat(INLINE_BYTES * 2);
        for (is_response, is_large) in [(false, true), (true, true), (true, false)] {
            let by = Instant::now() + Duration::from_millis(100);
            let (id, _waiting) = state.waiter.alloc_until(by, Default::default());
            let mut meta = if is_response {
                MsgMeta::response(id, PayloadFormat::MessagePack, ReplyKind::Application)
            } else {
                MsgMeta::request("Lifecycle/large".into(), id, PayloadFormat::MessagePack)
            };
            let value = Late {
                by,
                text: if is_large { &text } else { "reply" },
                wrote: Default::default(),
            };
            let err = fixture
                .socket
                .send_on_path(
                    RdmaBinding::Session,
                    &mut meta,
                    &value,
                    state,
                    is_response.then_some(by),
                    &mut Default::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(err.into_error().kind, ErrorKind::Timeout);
            // A large write stops inside Serde. A small value can finish
            // encoding but its direct submission must still reject it.
            assert_eq!(value.wrote.get(), Some(!is_large));
            assert!(fixture.pending.is_empty());
            assert_eq!(
                fixture.socket.large().send_bytes.available_permits(),
                BYTE_BUDGET
            );
        }
        assert!(fixture.socket.state.is_ok());
        assert_eq!(
            fixture.socket.state.try_acquire(),
            SendPermit::Granted { window_tail: true }
        );
        let state = state.clone();
        drop(fixture);
        state.socket_pool.join().await;
    }

    #[tokio::test]
    async fn inline_request_cancelled_during_serialization_keeps_direct_send_credit() {
        struct CancelRequest<'a> {
            response: std::cell::RefCell<Option<Receiver<'a>>>,
            serializations: std::cell::Cell<usize>,
        }

        impl serde::Serialize for CancelRequest<'_> {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                self.serializations.set(self.serializations.get() + 1);
                drop(self.response.borrow_mut().take());
                serializer.serialize_u32(27)
            }
        }

        let fixture = Fixture::new();
        let state = fixture.state.clone();
        let (msgid, response) = state.waiter.alloc(Duration::from_secs(30));
        let payload = CancelRequest {
            response: std::cell::RefCell::new(Some(response)),
            serializations: std::cell::Cell::new(0),
        };
        let mut meta = MsgMeta::request(Default::default(), msgid, PayloadFormat::MessagePack)
            .with_timeout_ms(30_000);

        let error = fixture
            .socket
            .send(&mut meta, &payload, &state)
            .await
            .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Timeout);
        assert_eq!(payload.serializations.get(), 1);
        assert!(!state.waiter.contains_message_id(msgid));
        assert!(fixture.pending.is_empty());
        assert_eq!(
            fixture.socket.state.try_acquire(),
            SendPermit::Granted { window_tail: true }
        );
        assert!(fixture.socket.state.is_ok());

        drop(payload);
        drop(fixture);
        state.socket_pool.join().await;
    }
}
