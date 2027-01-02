//! READ planning in logical buffer coordinates. The verbs crate owns posted
//! destinations and validates their local ranges before exposing them to DMA.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use ruapc_bufpool::RemoteBufferInfo;
use ruapc_memory::{BufferSet, CopyBatch, SpaceLayout};
use ruapc_rdma::{ReadFailure, ReadPosting, ReadRequest, ReadSegment};
use ruapc_wire::{RdmaBinding, frame::PayloadReject};

#[cfg(feature = "metrics")]
use crate::rdma::read_metrics::Wait;

mod credits;
mod pending;
pub(super) use credits::ReadCredits;
pub(super) use pending::PendingReads;

use super::RdmaSocket;
use crate::{
    Buffer, Client, Context, CopyOp, Error, ErrorKind, RemoteIoError, RemoteSpace, Result,
    core::RdmaIngress,
    rdma::{
        RecvReservations,
        rdma_service::{AcquireReadCreditRequest, ReadRegionsRequest},
    },
    remote_memory::{
        MemoryService, ValidateSourceRequest, WriteTarget,
        transfer::{PreparedRead, ReadRoute},
    },
    sockets::{SubmitError, SubmitResult},
};

fn build_planned_reads(
    source: &RemoteSpace<'_>,
    dst_layout: &SpaceLayout,
    ops: &CopyBatch<'_>,
    max_sge: usize,
) -> Result<Vec<ReadRequest>> {
    ops.plan_chunks(source.layout(), dst_layout, max_sge.max(1))?
        .into_iter()
        .map(|chunk| {
            let region = &source.regions()[chunk.seg];
            let segments = chunk
                .dst
                .into_iter()
                .map(|slice| {
                    Ok(ReadSegment {
                        buffer: slice.seg,
                        offset: usize::try_from(slice.off)
                            .map_err(|_| Error::kind(ErrorKind::InvalidCopyOp))?,
                        len: usize::try_from(slice.len)
                            .map_err(|_| Error::kind(ErrorKind::InvalidCopyOp))?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(ReadRequest {
                remote_addr: region
                    .addr
                    .checked_add(chunk.off)
                    .ok_or_else(|| Error::kind(ErrorKind::InvalidCopyOp))?,
                rkey: region.key.rkey,
                segments,
            })
        })
        .collect()
}

fn plan_error(error: ruapc_rdma::Error) -> Error {
    if error.kind == ruapc_rdma::ErrorKind::InvalidReadPlan {
        Error::new(ErrorKind::InvalidCopyOp, error.to_string())
    } else {
        error.into()
    }
}

fn read_failure_error(reason: ReadFailure) -> Error {
    match reason {
        ReadFailure::Timeout => Error::new(
            ErrorKind::RdmaReadTimeout,
            "RDMA READ exceeded rdma.remote_memory.read_timeout".into(),
        ),
        ReadFailure::RequestTimeout => Error::new(
            ErrorKind::Timeout,
            "request deadline expired during RDMA READ".into(),
        ),
        ReadFailure::ConnectionClosed => Error::new(
            ErrorKind::ConnectionClosed,
            "RDMA connection closed with reads in flight".into(),
        ),
        ReadFailure::Completion | ReadFailure::Cancelled => Error::new(
            ErrorKind::RdmaSendFailed,
            "RDMA READ batch failed or was abandoned".into(),
        ),
    }
}

fn read_closed_error() -> Error {
    Error::new(
        ErrorKind::ConnectionClosed,
        "RDMA connection closed before READ posting".into(),
    )
}

#[derive(Clone, Copy)]
struct ReadDeadline {
    at: Instant,
    reason: ReadFailure,
}

impl ReadDeadline {
    fn earliest(read: Option<Instant>, request: Option<Instant>) -> Option<Self> {
        let (at, reason) = match (read, request) {
            (Some(read), Some(request)) if read < request => (read, ReadFailure::Timeout),
            (_, Some(request)) => (request, ReadFailure::RequestTimeout),
            (Some(read), None) => (read, ReadFailure::Timeout),
            (None, None) => return None,
        };
        Some(Self { at, reason })
    }

    fn check(deadline: Option<Self>) -> Result<()> {
        if let Some(deadline) = deadline
            && Instant::now() >= deadline.at
        {
            return Err(read_failure_error(deadline.reason));
        }
        Ok(())
    }

    async fn wait_for_control<T>(
        self,
        control: impl Future<Output = SubmitResult<T>>,
    ) -> SubmitResult<T> {
        match tokio::time::timeout_at(self.at.into(), control).await {
            // The control waiter or send queue can observe our deadline before
            // timeout_at does. Preserve a source's own earlier Timeout.
            Ok(Err(SubmitError::Terminal(error)))
                if error.kind == ErrorKind::Timeout && Instant::now() >= self.at =>
            {
                Err(SubmitError::Terminal(read_failure_error(self.reason)))
            }
            Ok(result) => result,
            Err(_) => Err(SubmitError::Terminal(read_failure_error(self.reason))),
        }
    }
}

/// When the source requires credits, each nonempty application READ batch
/// gets its own grant. Its registration domain and port survive a failed QP
/// without keeping that QP alive.
struct ReadCredit<'a> {
    ctx: &'a Context,
    grant: Option<(u64, Arc<RdmaIngress>)>,
}

impl ReadCredit<'_> {
    fn id(&self) -> Option<u64> {
        self.grant.as_ref().map(|(id, _)| *id)
    }

    async fn acquire(
        &mut self,
        path: &Arc<RdmaSocket>,
        bytes: u64,
        deadline: Option<ReadDeadline>,
    ) -> SubmitResult<()> {
        if let Some((_, ingress)) = &self.grant
            && path.same_source_port(ingress)
        {
            return Ok(());
        }
        // Only an unposted batch can move. Transfer its previous grant to
        // the new source port instead of waiting for a second source slot.
        let request = AcquireReadCreditRequest {
            request_id: self.ctx.msg_meta().msgid,
            bytes,
            previous_credit_id: self.id(),
            read_timeout_limited: deadline.is_some_and(|d| d.reason == ReadFailure::Timeout),
        };
        #[cfg(feature = "metrics")]
        let _timer = Wait::start(&path.bandwidth_limiter.metrics.credit_rpc);
        let id = Box::pin(path.read_control(
            self.ctx,
            deadline,
            &request,
            crate::__method_name!("RdmaService/acquire_read_credit"),
        ))
        .await?;
        self.grant = Some((id, path.ingress.clone()));
        Ok(())
    }
}

/// One READ keeps these absolute deadlines and per-port RECV grants across every
/// pre-post path change. Request expiry does not disarm the independent watchdog.
struct ReadAdmission {
    watchdog: Option<Instant>,
    request: Option<Instant>,
    deadline: Option<ReadDeadline>,
    binding: RdmaBinding,
    ports: RecvReservations,
    largest_wr: u64,
}

impl ReadAdmission {
    fn new(read_timeout: Option<Duration>, request: Option<Instant>, binding: RdmaBinding) -> Self {
        let watchdog = read_timeout.map(|budget| Instant::now() + budget);
        Self {
            watchdog,
            request,
            deadline: ReadDeadline::earliest(watchdog, request),
            binding,
            ports: RecvReservations::default(),
            largest_wr: 0,
        }
    }

    fn expires(&self) -> Option<Instant> {
        self.deadline.map(|d| d.at)
    }

    fn timeout(&self, error: Error) -> Error {
        if error.kind == ErrorKind::Timeout
            && let Some(deadline) = self.deadline
        {
            read_failure_error(deadline.reason)
        } else {
            error
        }
    }

    fn can_move(&self, failure: &SubmitError) -> bool {
        self.binding == RdmaBinding::Session && failure.can_move()
    }
}

// A caller can move a READ only with both an explicit route withdrawal and
// ownership of the entire destination vector returned by the posting cursor.
type ReadAttempt = std::result::Result<CompletedRead, (SubmitError, Option<Vec<Buffer>>)>;

/// The provider has settled every WR in this batch. Only a successful
/// post-READ source probe turns these destinations into a valid RPC result.
pub(super) struct CompletedRead(Vec<Buffer>);

impl CompletedRead {
    pub(super) async fn validate<E>(
        self,
        probe: impl Future<Output = std::result::Result<(), E>>,
    ) -> std::result::Result<Vec<Buffer>, (E, Vec<Buffer>)> {
        match probe.await {
            Ok(()) => Ok(self.0),
            Err(error) => Err((error, self.0)),
        }
    }
}

pub(super) enum PayloadReadFailure {
    /// No WR was posted and all local buffers were returned by the posting cursor.
    Unposted(PayloadReject),
    Failed(Error),
}

impl RdmaSocket {
    /// Transport and application memory use the same owned plans and completion evidence.
    pub(super) async fn read_payload(
        self: &Arc<Self>,
        regions: &[RemoteBufferInfo],
        buffers: Vec<Buffer>,
        request_deadline: Option<Instant>,
    ) -> std::result::Result<CompletedRead, PayloadReadFailure> {
        let plan = || -> Result<_> {
            let src = RemoteSpace::new(regions)?;
            let dst = SpaceLayout::from_buffers(&buffers);
            let ops = [CopyOp::new(0, 0, dst.total())];
            let batch = CopyBatch::new(&ops)?;
            build_planned_reads(&src, &dst, &batch, self.gather_limit())
        };
        let reads = plan().map_err(PayloadReadFailure::Failed)?;
        self.execute_reads(
            reads,
            buffers,
            &mut ReadAdmission::new(self.read_timeout, request_deadline, RdmaBinding::Path),
            None,
        )
        .await
        .map_err(|(failure, buffers)| {
            let error = failure.into_error();
            if buffers.is_some() {
                match error.kind {
                    ErrorKind::Timeout | ErrorKind::RdmaReadTimeout => {
                        return PayloadReadFailure::Unposted(PayloadReject::Expired);
                    }
                    ErrorKind::Overloaded | ErrorKind::RdmaRateLimited => {
                        return PayloadReadFailure::Unposted(PayloadReject::Overloaded);
                    }
                    _ => {}
                }
            }
            PayloadReadFailure::Failed(error)
        })
    }

    /// Preparation takes real buffer ownership; local addresses and keys never
    /// cross this layer's interface. Failed/cancelled batches stay in the QP
    /// until all posted requests complete or it is successfully destroyed.
    async fn execute_reads(
        self: &Arc<Self>,
        reads: Vec<ReadRequest>,
        local: Vec<Buffer>,
        admission: &mut ReadAdmission,
        credit: Option<&mut ReadCredit<'_>>,
    ) -> ReadAttempt {
        let bytes = match self.admit_reads(&reads, admission).await {
            Ok(bytes) => bytes,
            Err(error) => return Err((error, Some(local))),
        };
        // Reserve local bandwidth first. No SQ or NIC WR permit is held
        // while the source waits for its own bandwidth and concurrency.
        if let Some(credit) = credit
            && let Err(error) = credit.acquire(self, bytes, admission.deadline).await
        {
            return Err((error, Some(local)));
        }
        let _load = self
            .session
            .has_multiple_members()
            .then(|| self.state.estimate_read(bytes));
        let (mut posting, receiver) =
            self.qp()
                .prepare_reads(local, reads)
                .map_err(|(error, buffers)| {
                    (SubmitError::Terminal(plan_error(error)), Some(buffers))
                })?;
        if let Err(error) = self.post_reads(&mut posting, admission).await {
            // The cursor returns buffers only before the first post;
            // otherwise it accounts the suffix and preserves posted DMA.
            return Err((error, posting.cancel()));
        }
        let result = self.finish_reads(receiver, bytes).await;
        // Retain the posting owner's Arc until notification so the runtime
        // task, rather than the CQ poller, normally destroys the batch.
        drop(posting);
        result
            .map(CompletedRead)
            .map_err(|error| (SubmitError::Terminal(error), None))
    }

    /// Count bytes once when the owner observes a successful whole READ plan.
    async fn finish_reads<T>(
        &self,
        receiver: impl Future<Output = std::result::Result<T, ReadFailure>>,
        _bytes: u64,
    ) -> Result<T> {
        #[cfg(feature = "metrics")]
        let _timer = Wait::start(&self.bandwidth_limiter.metrics.completion);
        let result = self.await_read_batch(receiver).await;
        #[cfg(feature = "metrics")]
        if result.is_ok() {
            self.bandwidth_limiter.metrics.bytes.increment(_bytes);
        }
        result
    }

    /// Reserves receive bandwidth for a plan before any buffer changes hands.
    async fn admit_reads(
        &self,
        reads: &[ReadRequest],
        admission: &mut ReadAdmission,
    ) -> SubmitResult<u64> {
        let mut bytes = 0;
        admission.largest_wr = 0;
        for read in reads {
            let len = read
                .segments
                .iter()
                .map(|segment| segment.len as u64)
                .sum::<u64>();
            admission.largest_wr = admission.largest_wr.max(len);
            bytes += len;
        }
        self.check_route(admission.binding)?;
        let ready = admission
            .ports
            .reserve(&self.bandwidth_limiter, bytes, admission.expires())
            .map_err(|error| SubmitError::Terminal(admission.timeout(error)))?;
        if ready > Instant::now() {
            #[cfg(feature = "metrics")]
            let _timer = Wait::start(&self.bandwidth_limiter.metrics.bandwidth);
            tokio::select! {
                biased;
                failure = self.send_closed(admission.binding) => return Err(failure),
                () = self.bandwidth_limiter.wait_recv_until(ready) => {}
            }
        }
        ReadDeadline::check(admission.deadline)?;
        Ok(bytes)
    }

    async fn post_reads(
        &self,
        posting: &mut ReadPosting,
        admission: &ReadAdmission,
    ) -> SubmitResult<()> {
        let mut registered = false;
        while posting.remaining() != 0 {
            let before = posting.remaining();
            let result = self
                .post_read(
                    posting,
                    admission.deadline,
                    if registered {
                        RdmaBinding::Path
                    } else {
                        admission.binding
                    },
                )
                .await;
            let accepted = before - posting.remaining();
            if !registered && accepted != 0 {
                // Publish after the first provider-accepted WR and before the
                // next await, including admission for a later WR, and also
                // when a chain was only partly accepted. Cancellation cannot
                // skip registration while leaving posted DMA behind.
                self.register_read_batch(
                    posting,
                    admission.largest_wr,
                    admission.watchdog,
                    admission.request,
                );
                registered = true;
            }
            // Make the plan's size observable before arming the stall clock.
            if accepted != 0 {
                self.progress.read(self, accepted);
            }
            #[cfg(test)]
            if accepted != 0 && posting.remaining() != 0 && admission.binding == RdmaBinding::Path {
                let gate = self.large().hold_partial_read.lock().unwrap().take();
                if let Some(gate) = gate {
                    let (resume, wait) = tokio::sync::oneshot::channel();
                    if gate.send(resume).is_ok() {
                        let _ = wait.await;
                    }
                }
            }
            if let Err(error) = result {
                // Waiting for admission does not prove a QP failure. The
                // poller still applies the independent READ watchdog to any
                // outstanding work after this caller's deadline has expired.
                if !registered {
                    return Err(error);
                }
                // This includes partial chains and indeterminate provider
                // acceptance. The plan is pinned even when a later post fails.
                let error = error.into_error();
                if !matches!(error.kind, ErrorKind::Timeout | ErrorKind::RdmaReadTimeout) {
                    self.set_error();
                }
                return Err(SubmitError::Terminal(error));
            }
        }
        Ok(())
    }

    /// Waits after posting finishes or its unposted suffix has been cancelled.
    pub(crate) async fn await_read_batch<T>(
        &self,
        receiver: impl Future<Output = std::result::Result<T, ReadFailure>>,
    ) -> Result<T> {
        // A task may pass its final health check, then record its READ only
        // after shutdown has scanned the pending list. Recheck only once per
        // batch, after posting, so that late work receives a failure even when
        // no poller remains. If shutdown scans after publication instead, the
        // registered batch fails there. Registration follows the first
        // provider-accepted post and precedes this recheck, so one of the two
        // observers always sees the batch. Failure notification leaves the DMA
        // holds in the QP.
        if !self.state.is_ok() {
            self.fail_read_batches();
        }
        receiver.await.map_err(read_failure_error)
    }

    async fn post_read(
        &self,
        posting: &mut ReadPosting,
        deadline: Option<ReadDeadline>,
        binding: RdmaBinding,
    ) -> SubmitResult<()> {
        let first = self
            .read_credits()
            .acquire_while(
                deadline,
                self.send_closed(binding),
                #[cfg(feature = "metrics")]
                Some(&self.bandwidth_limiter.metrics),
            )
            .await?;
        // Without waiting again, take whatever further credits are free so
        // the run posts as one WR chain (one provider lock and doorbell).
        let mut permits = vec![first];
        let wanted = posting.remaining().min(ruapc_rdma::MAX_READ_CHAIN);
        while permits.len() < wanted {
            let Some(pair) = self.read_credits().try_acquire() else {
                break;
            };
            permits.push(pair);
        }
        if !self.state.is_ok() {
            return Err(SubmitError::PathLost(read_closed_error()));
        }
        // Covers uncontended admission and credits becoming ready together
        // with expiry, without creating a timer for the fast path.
        ReadDeadline::check(deadline)?;
        // The held SQ permits keep the completion route registered even if
        // closing the connection races this final check and the actual post.
        let _submission = self.begin_submission(binding)?;
        let (accepted, result) = self.qp().post_reads(posting, permits.len());
        // Accepted WRs keep their permits until completion; the rest return.
        for (sq_permit, device_permit) in permits.drain(..accepted) {
            sq_permit.forget();
            device_permit.forget();
        }
        #[cfg(feature = "metrics")]
        self.bandwidth_limiter
            .metrics
            .posted
            .increment(accepted as u64);
        result.map_err(|error| SubmitError::Terminal(plan_error(error)))
    }

    #[cfg(test)]
    pub(crate) async fn read_into_target(
        self: &Arc<Self>,
        source: &RemoteSpace<'_>,
        ops: &CopyBatch<'_>,
        target: Arc<WriteTarget>,
        request_deadline: Option<Instant>,
    ) -> Result<()> {
        self.read_target_attempt(
            source,
            ops,
            &target,
            &mut ReadAdmission::new(self.read_timeout, request_deadline, RdmaBinding::Path),
        )
        .await
        .map_err(SubmitError::into_error)
    }

    /// READs `source` into the attached destinations of an original call.
    ///
    /// The whole destination set moves into the plan. DMA settlement returns
    /// it to the target or releases its managed claim, whether this transfer
    /// succeeds, fails or its handler is cancelled.
    async fn read_target_attempt(
        self: &Arc<Self>,
        source: &RemoteSpace<'_>,
        ops: &CopyBatch<'_>,
        target: &WriteTarget,
        admission: &mut ReadAdmission,
    ) -> SubmitResult<()> {
        ops.check_bounds(source.total_len(), target.write_len())
            .map_err(Error::from)?;
        if ops.byte_count() == 0 {
            return Ok(());
        }
        // Validate the layout before admission. Destination ownership is
        // checked at checkout afterwards. No await separates checkout from
        // the plan that owns their way back.
        let reads = target
            .plan_read(|layout| build_planned_reads(source, layout, ops, self.gather_limit()))?;
        let bytes = self.admit_reads(&reads, admission).await?;
        let _load = self
            .session
            .has_multiple_members()
            .then(|| self.state.estimate_read(bytes));
        let (mut posting, status) = target.start_read(Arc::downgrade(self), |destinations| {
            self.qp()
                .prepare_recoverable_reads(destinations, reads)
                .map_err(|(error, buffers)| (plan_error(error), buffers))
        })?;
        self.post_reads(&mut posting, admission).await?;
        let result = self.finish_reads(status, bytes).await;
        drop(posting);
        result.map_err(SubmitError::Terminal)
    }

    fn same_source_port(&self, ingress: &RdmaIngress) -> bool {
        ingress.remote_domain == self.remote_domain
            && ingress.remote_port == self.path.remote.port_num
    }

    /// A control request follows the selected physical QP and shares the
    /// original READ budget. Only a local refusal before acceptance can move.
    async fn read_control<Req: serde::Serialize, Rsp: serde::de::DeserializeOwned>(
        self: &Arc<Self>,
        ctx: &Context,
        deadline: Option<ReadDeadline>,
        request: &Req,
        method: crate::MethodName,
    ) -> SubmitResult<Rsp> {
        let expires = deadline.map(|d| d.at);
        let path_ctx = self.control_context(ctx.state.clone(), expires);
        let mut client = Client {
            max_retries: 0,
            ..Client::default()
        };
        if let Some(at) = expires {
            client.timeout = at.saturating_duration_since(Instant::now());
        }
        let control = client.read_control(&path_ctx, request, method);
        // The control waiter's sweep may run after the absolute READ deadline.
        match deadline {
            Some(d) => d.wait_for_control(control).await,
            None => control.await,
        }
    }

    async fn refresh_read_regions(
        self: &Arc<Self>,
        ctx: &Context,
        deadline: Option<ReadDeadline>,
    ) -> SubmitResult<Vec<RemoteBufferInfo>> {
        let request = ReadRegionsRequest {
            request_id: ctx.msg_meta().msgid,
            read_timeout_limited: deadline.is_some_and(|d| d.reason == ReadFailure::Timeout),
        };
        self.read_control(
            ctx,
            deadline,
            &request,
            crate::__method_name!("RdmaService/read_regions"),
        )
        .await
    }
}

impl ReadRoute<'_> {
    fn admission(self, ctx: &Context) -> ReadAdmission {
        let (budget, binding) = match self {
            Self::Control(path) => (path.read_timeout, RdmaBinding::Path),
            Self::Session { .. } => {
                let budget = ctx
                    .state
                    .socket_pool
                    .rdma_pool()
                    .and_then(|pool| pool.config.remote_memory.read_timeout());
                (budget, RdmaBinding::Session)
            }
        };
        ReadAdmission::new(budget, ctx.deadline, binding)
    }

    /// Preferred keys came from the peer's registration slot on the ingress
    /// QP. Bootstrap identifies the PD and physical sender port on both ends.
    /// A new port needs SEND admission even if it shares that PD's keys.
    async fn source_path(
        self,
        ctx: &Context,
        source: &RemoteSpace<'_>,
        admission: &ReadAdmission,
    ) -> Result<(Arc<RdmaSocket>, Option<Vec<RemoteBufferInfo>>)> {
        loop {
            ReadDeadline::check(admission.deadline)?;
            let (session, ingress) = match self {
                Self::Control(path) => return Ok((path.clone(), None)),
                Self::Session { session, ingress } => (session, ingress),
            };
            if let Some(path) = ingress.path.upgrade()
                && path.state.is_ok()
                && !path.state.is_suspect()
                && path.is_active()
            {
                return Ok((path, None));
            }
            let path = session
                .acquire(admission.expires())
                .await
                .map_err(|e| admission.timeout(e))?;
            if path.same_source_port(ingress) {
                return Ok((path, None));
            }
            // A normal READ carries only a pointer-sized slot for this RPC.
            // Allocate its future when a different domain or port needs it.
            let result = Box::pin(path.refresh_read_regions(ctx, admission.deadline)).await;
            let regions = match result {
                Ok(regions) => regions,
                Err(failure) if admission.can_move(&failure) => continue,
                Err(failure) => return Err(failure.into_error()),
            };
            if !regions
                .iter()
                .map(|r| r.len)
                .eq(source.regions().iter().map(|r| r.len))
            {
                return Err(Error::new(
                    ErrorKind::InvalidCopyOp,
                    "read space changed across RDMA paths".into(),
                ));
            }
            return Ok((path, Some(regions)));
        }
    }

    pub(crate) async fn read_target(
        self,
        ctx: &Context,
        source: &RemoteSpace<'_>,
        ops: &CopyBatch<'_>,
        target: Arc<WriteTarget>,
    ) -> Result<()> {
        if ops.byte_count() == 0 {
            return Ok(());
        }
        let mut admission = self.admission(ctx);
        loop {
            let (path, regions) = self.source_path(ctx, source, &admission).await?;
            let refreshed = regions.as_deref().map(RemoteSpace::new).transpose()?;
            let source = refreshed.as_ref().unwrap_or(source);
            match path
                .read_target_attempt(source, ops, &target, &mut admission)
                .await
            {
                Err(error) if admission.can_move(&error) => {
                    continue;
                }
                result => return result.map_err(SubmitError::into_error),
            }
        }
    }

    pub(crate) async fn read_remote(
        self,
        transfer: PreparedRead<'_, '_>,
    ) -> std::result::Result<Vec<Buffer>, RemoteIoError> {
        let ctx = transfer.ctx;
        let mut local = transfer.local;
        let mut admission = self.admission(ctx);
        let mut credit = ctx
            .msg_meta()
            .requires_read_credit()
            .then_some(ReadCredit { ctx, grant: None });
        let local = loop {
            let plan = self
                .source_path(ctx, &transfer.remote, &admission)
                .await
                .and_then(|(path, regions)| {
                    let refreshed = regions.as_deref().map(RemoteSpace::new).transpose()?;
                    let remote = refreshed.as_ref().unwrap_or(&transfer.remote);
                    let reads = build_planned_reads(
                        remote,
                        local.layout(),
                        &transfer.ops,
                        path.gather_limit(),
                    )?;
                    Ok((path, reads))
                });
            let (path, reads) = match plan {
                Ok(plan) => plan,
                Err(error) => return Err(RemoteIoError::new(error, Some(local.into_buffers()))),
            };
            match path
                .execute_reads(reads, local.into_buffers(), &mut admission, credit.as_mut())
                .await
            {
                Ok(buffers) => break buffers,
                Err((failure, Some(buffers))) if admission.can_move(&failure) => {
                    local = BufferSet::new(buffers);
                }
                Err((failure, buffers)) => {
                    return Err(RemoteIoError::new(failure.into_error(), buffers));
                }
            }
        };
        let request = ValidateSourceRequest {
            request_id: ctx.msg_meta().msgid,
            credit_id: credit.as_ref().and_then(ReadCredit::id),
        };
        local
            .validate(Client::default().validate_read_source(ctx, &request))
            .await
            .map_err(|(error, buffers)| RemoteIoError::new(error, Some(buffers)))
    }
}

#[cfg(test)]
mod timeout_tests {
    //! Public server-side remote I/O must return when admission outlives its
    //! request, even with the independent READ watchdog and peer probes disabled.

    use std::{
        sync::{Arc, Mutex, Weak},
        time::Duration,
    };

    use tokio::sync::{OwnedSemaphorePermit, mpsc};

    use super::super::RdmaSocket;
    use crate::{
        Buffer, Client, Context, CopyOp, Endpoint, ErrorKind, Result, ResultBufferReply, Router,
        Server, SocketPoolConfig, Transport,
        rdma::test_utils::small_rdma_config,
        remote_memory::{ReadIntoTargetRequest, WriteTarget},
        service,
    };

    const READ_PERMITS: u32 = 1;
    const REQUEST_TIMEOUT: Duration = Duration::from_millis(500);
    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn read_control_distinguishes_source_loss_from_an_expired_local_waiter() {
        let now = std::time::Instant::now();
        let timeout = || std::future::ready(Err::<(), _>(ErrorKind::Timeout.into()));
        let watchdog = |at| super::ReadDeadline {
            at,
            reason: ruapc_rdma::ReadFailure::Timeout,
        };
        assert_eq!(
            watchdog(now + TEST_TIMEOUT)
                .wait_for_control(timeout())
                .await
                .unwrap_err()
                .into_error()
                .kind,
            ErrorKind::Timeout
        );
        // Tokio polls an already-ready control result before its timer.
        assert_eq!(
            watchdog(now)
                .wait_for_control(timeout())
                .await
                .unwrap_err()
                .into_error()
                .kind,
            ErrorKind::RdmaReadTimeout
        );
    }

    #[tokio::test]
    async fn key_refresh_preserves_local_refusal_and_remote_source_loss() {
        use super::{ReadRegionsRequest, RemoteBufferInfo, SubmitError};
        let connection = crate::rdma::test_utils::RdmaConnection::establish().await;
        let ctx = connection
            .socket
            .control_context(connection.context.state.clone(), None);
        let client = Client {
            max_retries: 0,
            timeout: TEST_TIMEOUT,
            ..Client::default()
        };
        let request = ReadRegionsRequest {
            request_id: u64::MAX,
            read_timeout_limited: false,
        };
        let refresh = || {
            client.read_control::<_, Vec<RemoteBufferInfo>>(
                &ctx,
                &request,
                crate::__method_name!("RdmaService/read_regions"),
            )
        };
        let missing = refresh().await.unwrap_err();
        assert!(matches!(missing, SubmitError::Terminal(_)));
        assert_eq!(missing.into_error().kind, ErrorKind::Timeout);

        connection.socket.set_error();
        assert!(matches!(refresh().await, Err(SubmitError::PathLost(_))));
        drop(ctx);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn drain_after_key_refresh_acceptance_preserves_the_peer_error() {
        use super::SubmitError;
        use crate::rdma::test_utils::RdmaConnection;

        let (accepted, mut requests) = mpsc::unbounded_channel();
        let mut router = Router::default();
        router.wrap_method("RdmaService/read_regions", move |_| {
            Box::new(move |ctx, _| {
                accepted
                    .send(ctx)
                    .map_err(|_| ErrorKind::ConnectionClosed.into())
            })
        });
        let connection = RdmaConnection::with_router(router).await;
        let path = &connection.socket;
        let ctx = path.control_context(connection.context.state.clone(), None);
        let (result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(path.refresh_read_regions(&ctx, None), async {
                let mut request = requests.recv().await.unwrap();
                assert!(path.mark_draining());
                request.send_err_rsp(ErrorKind::InvalidCopyOp.into()).await;
            })
        })
        .await
        .unwrap();
        let failure = result.unwrap_err();
        assert!(matches!(failure, SubmitError::Terminal(_)), "{failure:?}");
        assert_eq!(failure.into_error().kind, ErrorKind::InvalidCopyOp);
        assert!(requests.try_recv().is_err());
        drop(ctx);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn read_credit_follows_the_source_port_across_unposted_attempts() {
        use super::{AcquireReadCreditRequest, RdmaIngress, ReadCredit};
        use crate::{Error, MsgMeta, PayloadFormat, Socket, rdma::test_utils::RdmaConnection};

        let (sent, mut requests) = mpsc::unbounded_channel();
        let mut router = Router::default();
        router.wrap_method("RdmaService/acquire_read_credit", move |_| {
            Box::new(move |mut ctx, payload| {
                assert!(ctx.rdma_control_path().is_some());
                let request: AcquireReadCreditRequest = payload.deserialize(ctx.msg_meta())?;
                let id = ctx.msg_meta().msgid;
                sent.send((request, id)).unwrap();
                tokio::spawn(async move { ctx.send_rsp(Ok::<_, Error>(id)).await });
                Ok(())
            })
        });
        let connection = RdmaConnection::with_router(router).await;
        let path = &connection.socket;
        let ctx = Context::server_ctx(
            &connection.context.state,
            Socket::RDMA(path.clone()),
            MsgMeta::request(Default::default(), 37, PayloadFormat::MessagePack),
        );
        let mut credit = ReadCredit {
            ctx: &ctx,
            grant: None,
        };
        let domain = path.remote_domain;
        let port = path.path.remote.port_num;
        let mut previous = None;
        // Simulate the evidence left by the previous path after its QP dies.
        // Either a different port on that device or a change of domain needs
        // a new grant, while a sibling on the same port needs no new RPC.
        for (old_domain, old_port) in [(domain, port), (domain, port ^ 1), (domain ^ 1, port)] {
            if let Some(id) = previous {
                credit.grant = Some((
                    id,
                    Arc::new(RdmaIngress {
                        session: path.session.clone(),
                        path: Weak::new(),
                        remote_domain: old_domain,
                        remote_port: old_port,
                    }),
                ));
            }
            credit.acquire(path, 123, None).await.unwrap();
            let (request, id) = requests.try_recv().unwrap();
            assert_eq!(request.request_id, 37);
            assert_eq!(request.bytes, 123);
            assert_eq!(request.previous_credit_id, previous);
            assert!(!request.read_timeout_limited);
            assert_eq!(credit.id(), Some(id));
            assert_ne!(previous, Some(id));
            previous = Some(id);
            credit.acquire(path, 123, None).await.unwrap();
            assert!(requests.try_recv().is_err());
            #[cfg(feature = "metrics")]
            crate::rdma::test_utils::assert_waits(&connection.recorder, &["credit_rpc"]);
        }
        drop(ctx);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn stalled_read_credit_expires_at_the_read_watchdog() {
        use super::{AcquireReadCreditRequest, ReadCredit, ReadDeadline, SubmitError};
        use crate::rdma::test_utils::RdmaConnection;

        let (sent, mut requests) = mpsc::unbounded_channel();
        let mut router = Router::default();
        router.wrap_method("RdmaService/acquire_read_credit", move |_| {
            Box::new(move |ctx, payload| {
                let request: AcquireReadCreditRequest = payload.deserialize(ctx.msg_meta())?;
                assert!(request.read_timeout_limited);
                sent.send(ctx)
                    .map_err(|_| ErrorKind::ConnectionClosed.into())
            })
        });
        let connection = RdmaConnection::with_router(router).await;
        let path = &connection.socket;
        let mut credit = ReadCredit {
            ctx: &connection.context,
            grant: None,
        };
        let deadline = ReadDeadline {
            at: std::time::Instant::now() + REQUEST_TIMEOUT,
            reason: ruapc_rdma::ReadFailure::Timeout,
        };
        let error = tokio::time::timeout(TEST_TIMEOUT, credit.acquire(path, 1, Some(deadline)))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, SubmitError::Terminal(_)));
        assert_eq!(error.into_error().kind, ErrorKind::RdmaReadTimeout);
        assert_eq!(credit.id(), None);
        drop(requests.try_recv().expect("the control was accepted"));
        assert!(requests.try_recv().is_err());
        #[cfg(feature = "metrics")]
        crate::rdma::test_utils::assert_waits(&connection.recorder, &["credit_rpc"]);
        connection.shutdown().await;
    }

    struct BlockedAdmission {
        socket: Arc<RdmaSocket>,
        _permit: OwnedSemaphorePermit,
    }

    type AdmissionBlock = Arc<Mutex<Option<BlockedAdmission>>>;

    fn connected_socket(ctx: &Context) -> Arc<RdmaSocket> {
        ctx.rdma_ingress()
            .expect("the RDMA connection executing this handler")
    }

    fn block_admission(ctx: &Context, blocked: &AdmissionBlock) {
        let socket = connected_socket(ctx);
        assert!(socket.read_timeout.is_none());
        assert!(ctx.deadline().is_some());
        // Client and server can use the same physical NIC with different State
        // instances. Take the semaphore of this exact receiving connection.
        let permit = socket
            .read_credits()
            .device
            .clone()
            .try_acquire_many_owned(READ_PERMITS)
            .expect("the fixture starts with idle READ admission");
        assert!(
            blocked
                .lock()
                .unwrap()
                .replace(BlockedAdmission {
                    socket,
                    _permit: permit,
                })
                .is_none()
        );
    }

    struct Completion {
        kind: ErrorKind,
        recovered: Option<Vec<Buffer>>,
    }

    struct TimeoutService {
        blocked: AdmissionBlock,
        completed: mpsc::UnboundedSender<Completion>,
    }

    #[service]
    trait AdmissionTimeoutRpc {
        async fn ping(&self, ctx: &Context, req: &()) -> Result<u64>;
        async fn read(&self, ctx: &Context, req: &()) -> Result<()>;
        async fn write(&self, ctx: &Context, req: &()) -> ResultBufferReply<()>;
    }

    impl AdmissionTimeoutRpc for TimeoutService {
        async fn ping(&self, ctx: &Context, _: &()) -> Result<u64> {
            Ok(connected_socket(ctx).conn_id)
        }

        async fn read(&self, ctx: &Context, _: &()) -> Result<()> {
            block_admission(ctx, &self.blocked);
            let mut destination = ctx.state.buffer_pool.allocate(64).unwrap();
            destination.set_len(64);
            destination.fill(0xa5);
            let ops = [CopyOp::new(0, 0, 64)];
            let reading = ctx.remote_read(&ops, vec![destination]);
            tokio::pin!(reading);
            assert!(
                futures_util::poll!(&mut reading).is_pending(),
                "the handler must enter READ admission before its deadline"
            );
            let error = reading
                .await
                .expect_err("the NIC permit stays held until this call has returned");
            let (error, recovered) = error.into_parts();
            self.completed
                .send(Completion {
                    kind: error.kind.clone(),
                    recovered,
                })
                .unwrap();
            Err(error)
        }

        async fn write(&self, ctx: &Context, _: &()) -> ResultBufferReply<()> {
            let mut source = ctx.state.buffer_pool.allocate(64).unwrap();
            source.set_len(64);
            source.fill(0x5a);
            let error = ctx
                .remote_write(&[CopyOp::new(0, 0, 64)], std::slice::from_ref(&source))
                .await
                .expect_err("the client cannot admit the reverse READ before its deadline");
            assert_eq!(source.as_slice(), &[0x5a; 64]);
            self.completed
                .send(Completion {
                    kind: error.kind.clone(),
                    recovered: None,
                })
                .unwrap();
            Err(error)
        }
    }

    struct Fixture {
        server: Server,
        context: Context,
        server_conn_id: u64,
        completed: mpsc::UnboundedReceiver<Completion>,
    }

    impl Fixture {
        async fn new(client_router: Router, blocked: AdmissionBlock) -> Self {
            let mut config: SocketPoolConfig = small_rdma_config();
            let rdma = config.rdma.as_mut().unwrap();
            rdma.remote_memory.read_timeout_ms = 0;
            rdma.remote_memory.max_inflight_read_wrs = READ_PERMITS;
            rdma.remote_memory.bandwidth_limit_ratio = 0.0;
            rdma.peers.connections_per_peer = 1;
            rdma.peers.preconnect_max_per_peer = 1;
            assert_eq!(rdma.peers.connections_per_remote_nic, 0);
            assert_eq!(rdma.maintenance.interval_ms, 0);
            assert_eq!(rdma.probe.interval_ms, 0);
            let (completed, receiver) = mpsc::unbounded_channel();
            let mut router = Router::default();
            AdmissionTimeoutRpc::ruapc_export(
                Arc::new(TimeoutService { blocked, completed }),
                &mut router,
            );
            let server = Server::create(router, &config).unwrap();
            let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let context = Context::create_with_router(client_router, &config)
                .unwrap()
                .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
            // Bootstrap and activation do not consume the short transfer budget.
            let server_conn_id = Client::default().ping(&context, &()).await.unwrap();
            Self {
                server,
                context,
                server_conn_id,
                completed: receiver,
            }
        }

        async fn handler_completed(&mut self) -> Completion {
            tokio::time::timeout(TEST_TIMEOUT, self.completed.recv())
                .await
                .expect("the server's remote I/O call itself must return")
                .expect("the server handler must report its result")
        }

        async fn shutdown(self) {
            self.context.state.socket_pool.stop();
            self.server.stop();
            tokio::time::timeout(TEST_TIMEOUT, async {
                tokio::join!(self.context.state.socket_pool.join(), self.server.join());
            })
            .await
            .expect("the fixture must shut down after fault injection is released");
        }
    }

    fn assert_admission_still_blocked(blocked: &AdmissionBlock) {
        let held = blocked.lock().unwrap();
        let held = held
            .as_ref()
            .expect("the real RDMA handler entered admission");
        assert_eq!(held.socket.read_credits().device.available_permits(), 0);
        assert_eq!(held.socket.qp().pending_read_count(), 0);
        assert!(held.socket.state.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_remote_read_returns_when_nic_admission_exceeds_parent_deadline() {
        let blocked = AdmissionBlock::default();
        let mut fixture = Fixture::new(Router::default(), blocked.clone()).await;
        let context = fixture.context.clone();
        let caller = tokio::spawn(async move {
            let client = Client {
                timeout: REQUEST_TIMEOUT,
                max_retries: 0,
                ..Default::default()
            };
            let mut source = context.state.buffer_pool.allocate(64).unwrap();
            source.set_len(64);
            source.fill(0x5a);
            client.with_read_buffer(&source).read(&context, &()).await
        });

        // The outer client's own Timeout is not evidence that its handler exited.
        // Keep the NIC fault installed until the handler reports remote_read's result.
        let completed = fixture.handler_completed().await;
        assert_eq!(completed.kind, ErrorKind::Timeout);
        let recovered = completed.recovered.expect("no destination reached DMA");
        assert_eq!(recovered[0].as_slice(), &[0xa5; 64]);
        assert_admission_still_blocked(&blocked);
        let result = tokio::time::timeout(TEST_TIMEOUT, caller)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);
        assert_eq!(
            Client::default().ping(&fixture.context, &()).await.unwrap(),
            fixture.server_conn_id,
            "request expiry must leave the established connection usable"
        );
        drop(recovered);
        drop(blocked.lock().unwrap().take());
        fixture.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_remote_write_and_client_read_handler_return_at_parent_deadline() {
        check_remote_write_admission_timeout(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waiting_client_recovers_destinations_after_read_admission_timeout() {
        check_remote_write_admission_timeout(true).await;
    }

    async fn check_remote_write_admission_timeout(wait_for_buffers: bool) {
        let blocked = AdmissionBlock::default();
        let observed_target: Arc<Mutex<Option<Weak<WriteTarget>>>> = Arc::default();
        let mut router = Router::default();
        let gate = blocked.clone();
        let target_observer = observed_target.clone();
        router.wrap_method("MemoryService/read_into_target", move |original| {
            Box::new(move |ctx, payload| {
                let request: ReadIntoTargetRequest = payload.deserialize(ctx.msg_meta())?;
                let target = ctx
                    .state
                    .waiter
                    .write_target(request.request_id, ctx.conn_id().unwrap())
                    .expect("the reverse READ arrives while its original request is live");
                *target_observer.lock().unwrap() = Some(Arc::downgrade(&target));
                drop(target);
                block_admission(&ctx, &gate);
                original(ctx, payload)
            })
        });
        let mut fixture = Fixture::new(router, blocked.clone()).await;
        let context = fixture.context.clone();
        let caller = tokio::spawn(async move {
            let client = Client {
                timeout: REQUEST_TIMEOUT,
                max_retries: 0,
                ..Default::default()
            };
            let mut destination = context.state.buffer_pool.allocate(64).unwrap();
            destination.set_len(64);
            destination.fill(0xa5);
            let pointer = destination.as_ptr() as usize;
            let wrapper = client.with_write_buffers(vec![destination]);
            let wrapper = if wait_for_buffers {
                wrapper.wait_for_write_buffers(Duration::from_secs(1))
            } else {
                wrapper
            };
            let result = wrapper.write(&context, &()).await;
            if wait_for_buffers {
                let recovered = wrapper
                    .take_write_buffers()
                    .into_available()
                    .expect("strict recovery must preserve a cancelled, never-posted plan");
                assert_eq!(recovered[0].as_ptr() as usize, pointer);
                assert_eq!(recovered[0].as_slice(), &[0xa5; 64]);
            }
            result
        });

        // Prove that the actual reverse handler checked out its destination,
        // rather than merely timing out before it was dispatched.
        tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                let target = observed_target
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(Weak::upgrade);
                if let Some(target) = target
                    && let Some(held) = blocked.lock().unwrap().as_ref()
                    && target
                        .check_registration(held.socket.device_index())
                        .is_err_and(|e| e.kind == ErrorKind::BuffersInUse)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the client reverse handler must actually reach READ admission");
        let completed = fixture.handler_completed().await;
        assert_eq!(completed.kind, ErrorKind::Timeout);
        assert_admission_still_blocked(&blocked);
        let result = tokio::time::timeout(TEST_TIMEOUT, caller)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);

        // A server-side reverse-RPC timeout alone could hide a stranded client
        // handler. Its target must also be released while NIC admission stays full.
        let target = observed_target.lock().unwrap().clone().unwrap();
        tokio::time::timeout(TEST_TIMEOUT, async {
            while target.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the client READ handler must exit and release its target independently");
        assert_admission_still_blocked(&blocked);
        assert_eq!(
            Client::default().ping(&fixture.context, &()).await.unwrap(),
            fixture.server_conn_id
        );
        drop(completed);
        drop(blocked.lock().unwrap().take());
        fixture.shutdown().await;
    }
}

#[cfg(test)]
mod borrowed_source_tests {
    use std::{sync::Arc, time::Duration};

    use tokio::sync::{Barrier, Notify, mpsc};

    use crate::{
        Buffer, Client, Context, CopyOp, Endpoint, ErrorKind, RemoteIoError, Result, Router,
        Server, Transport, rdma::test_utils::small_rdma_config,
        remote_memory::ValidateSourceRequest,
    };

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);
    const CONTENTS: &[u8] = b"borrowed RDMA source";

    fn test_client() -> Client {
        Client {
            timeout: TEST_TIMEOUT,
            ..Default::default()
        }
    }

    fn source_buffer(context: &Context) -> Buffer {
        let mut source = context.state.buffer_pool.allocate(CONTENTS.len()).unwrap();
        source.set_len(CONTENTS.len());
        source.copy_from_slice(CONTENTS);
        source
    }

    #[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    struct ReadByte {
        session: u64,
        request_id: u64,
        byte: u8,
    }

    #[crate::service]
    trait BorrowedReadRpc {
        async fn ping(&self, ctx: &Context, req: &()) -> Result<()>;
        async fn read_byte(&self, ctx: &Context, req: &()) -> Result<ReadByte>;
        async fn read_pair(&self, ctx: &Context, req: &()) -> Result<()>;
        async fn read_and_report(&self, ctx: &Context, propagate: &bool) -> Result<()>;
    }

    struct CompletedRead {
        destination: usize,
        result: std::result::Result<Vec<Buffer>, RemoteIoError>,
    }

    struct ReadService {
        both_ready: Barrier,
        completed: mpsc::UnboundedSender<CompletedRead>,
    }

    impl BorrowedReadRpc for ReadService {
        async fn ping(&self, _ctx: &Context, _req: &()) -> Result<()> {
            Ok(())
        }

        async fn read_byte(&self, ctx: &Context, _req: &()) -> Result<ReadByte> {
            assert!(!ctx.msg_meta().requires_read_credit());
            let cloned = ctx.clone();
            // Both sources must be live before either handler starts its READ.
            self.both_ready.wait().await;
            let bytes = cloned.remote_read_all().await?;
            Ok(ReadByte {
                session: ctx.rdma_session().unwrap().conn_id,
                request_id: ctx.msg_meta().msgid,
                byte: bytes[0][0],
            })
        }

        async fn read_pair(&self, ctx: &Context, _: &()) -> Result<()> {
            assert!(ctx.msg_meta().requires_read_credit());
            let (a, b) = tokio::try_join!(ctx.remote_read_all(), ctx.remote_read_all())?;
            for buffers in [a, b] {
                assert_eq!(buffers[0].as_slice(), CONTENTS);
            }
            Ok(())
        }

        async fn read_and_report(&self, ctx: &Context, propagate: &bool) -> Result<()> {
            assert!(ctx.rdma_ingress().is_some());
            let mut destination = ctx.state.buffer_pool.allocate(CONTENTS.len()).unwrap();
            destination.set_len(CONTENTS.len());
            let pointer = destination.as_ptr() as usize;
            let result = ctx
                .remote_read(
                    &[CopyOp::new(0, 0, CONTENTS.len() as u64)],
                    vec![destination],
                )
                .await;
            let outcome = result.as_ref().map(|_| ()).map_err(|e| e.error.clone());
            self.completed
                .send(CompletedRead {
                    destination: pointer,
                    result,
                })
                .unwrap_or_else(|_| panic!("test must observe the remote READ result"));
            if *propagate { outcome } else { Ok(()) }
        }
    }

    async fn setup(
        client_router: Router,
        peer_reads: u32,
    ) -> (Server, Context, mpsc::UnboundedReceiver<CompletedRead>) {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.remote_memory.bandwidth_limit_ratio = 0.0;
        rdma.peers.connections_per_peer = 1;
        rdma.peers.preconnect_max_per_peer = 1;
        let (completed, completion) = mpsc::unbounded_channel();
        let mut router = Router::default();
        Arc::new(ReadService {
            both_ready: Barrier::new(2),
            completed,
        })
        .ruapc_export(&mut router);
        let server = Server::create(router, &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        assert_eq!(memory.max_inflight_peer_reads, 0);
        memory.max_inflight_peer_reads = peer_reads;
        let context = Context::create_with_router(client_router, &config)
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
        Client::default().ping(&context, &()).await.unwrap();
        (server, context, completion)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_reads_validate_their_own_sources_on_one_session() {
        let (validated, mut probes) = mpsc::unbounded_channel();
        let mut router = Router::default();
        let (requested, mut requests) = mpsc::unbounded_channel();
        router.wrap_method("RdmaService/acquire_read_credit", move |original| {
            Box::new(move |ctx, payload| {
                requested.send(()).unwrap();
                original(ctx, payload)
            })
        });
        router.wrap_method("MemoryService/validate_read_source", move |original| {
            Box::new(move |ctx, payload| {
                let request: ValidateSourceRequest = payload.deserialize(ctx.msg_meta())?;
                assert_eq!(ctx.msg_meta().parent_msgid(), None);
                assert!(request.credit_id.is_none());
                let session = ctx.rdma_session().unwrap().conn_id;
                assert!(
                    ctx.state
                        .waiter
                        .read_source(request.request_id, session)
                        .is_some()
                );
                validated.send(request.request_id).unwrap();
                original(ctx, payload)
            })
        });
        let (server, context, _) = setup(router, 0).await;
        let client = test_client();
        let sources = [1, 2].map(|byte| {
            let mut source = context.state.buffer_pool.allocate(1).unwrap();
            source.set_len(1);
            source[0] = byte;
            source
        });
        let a = client.with_read_buffer(&sources[0]);
        let b = client.with_read_buffer(&sources[1]);
        let (first, second) =
            tokio::try_join!(a.read_byte(&context, &()), b.read_byte(&context, &())).unwrap();
        assert_eq!(first.session, second.session);
        assert_ne!(first.request_id, second.request_id);
        assert_eq!((first.byte, second.byte), (1, 2));
        assert!(requests.try_recv().is_err());
        let probes = [probes.try_recv().unwrap(), probes.try_recv().unwrap()];
        for id in [first.request_id, second.request_id] {
            assert!(probes.contains(&id));
        }
        server.stop();
        server.join().await;
    }

    /// Pause after the server completed the READ and before its validation
    /// can release the client credit. Keep the actual reverse handler intact.
    fn hold_validations(
        router: &mut Router,
    ) -> mpsc::UnboundedReceiver<(Context, impl FnOnce(Context) -> Result<()> + use<>)> {
        let (arrived, pending) = mpsc::unbounded_channel();
        router.wrap_method("MemoryService/validate_read_source", move |original| {
            let original = Arc::new(original);
            Box::new(move |ctx, payload| {
                let request: ValidateSourceRequest = payload.deserialize(ctx.msg_meta())?;
                assert!(request.credit_id.is_some());
                let original = original.clone();
                arrived
                    .send((ctx, move |ctx| original(ctx, payload)))
                    .map_err(|_| ErrorKind::ConnectionClosed.into())
            })
        });
        pending
    }

    #[tokio::test]
    async fn concurrent_reads_of_one_source_share_one_credit_until_validation() {
        let mut router = Router::default();
        let mut probes = hold_validations(&mut router);
        let (arrived, mut requests) = mpsc::unbounded_channel();
        router.wrap_method("RdmaService/acquire_read_credit", move |original| {
            Box::new(move |ctx, payload| {
                let path = ctx.rdma_control_path().unwrap();
                arrived
                    .send(
                        path.bandwidth_limiter
                            .source_slots
                            .peer_reads
                            .clone()
                            .unwrap(),
                    )
                    .unwrap();
                original(ctx, payload)
            })
        });
        let (server, context, _) = setup(router, 1).await;
        let source = source_buffer(&context);
        let client = test_client();
        let attached = client.with_read_buffer(&source);
        let check = async {
            let credits = requests.recv().await.unwrap();
            assert!(Arc::ptr_eq(&credits, &requests.recv().await.unwrap()));
            // Both requests reached the same NIC. Waiting for its only slot
            // must leave the source mailbox free to answer the first probe.
            for _ in 0..2 {
                let (ctx, resume) = probes.recv().await.unwrap();
                assert_eq!(credits.available_permits(), 0);
                assert!(probes.try_recv().is_err());
                resume(ctx).unwrap();
            }
            credits
        };
        let (result, credits) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(attached.read_pair(&context, &()), check)
        })
        .await
        .expect("validation must release the first credit before the original call returns");
        result.unwrap();
        assert_eq!(credits.available_permits(), 1);
        assert!(requests.try_recv().is_err());
        server.stop();
        server.join().await;
    }

    #[tokio::test]
    async fn unvalidated_read_credit_returns_when_the_call_ends_or_is_dropped() {
        let mut router = Router::default();
        let mut probes = hold_validations(&mut router);
        let (server, context, mut completion) = setup(router, 1).await;
        let source = source_buffer(&context);
        let client = test_client();
        let attached = client.with_read_buffer(&source);
        for (cancel, propagate) in [(false, false), (false, true), (true, false)] {
            let mut call = Box::pin(attached.read_and_report(&context, &propagate));
            let (mut ctx, resume) = tokio::select! {
                result = &mut call => panic!("call ended before validation: {result:?}"),
                probe = tokio::time::timeout(TEST_TIMEOUT, probes.recv()) => probe.unwrap().unwrap(),
            };
            let path = ctx.rdma_ingress().unwrap();
            let credits = path
                .bandwidth_limiter
                .source_slots
                .peer_reads
                .as_ref()
                .unwrap();
            assert_eq!(credits.available_permits(), 0);
            if cancel {
                drop(call);
                assert_eq!(credits.available_permits(), 1);
                resume(ctx).unwrap();
            } else {
                // Reject the probe without dispatching validation. The handler
                // may either swallow the READ failure or return it to the caller.
                ctx.send_err_rsp(ErrorKind::Overloaded.into()).await;
                if propagate {
                    assert_eq!(call.await.unwrap_err().kind, ErrorKind::Overloaded);
                } else {
                    call.await.unwrap();
                }
                assert_eq!(credits.available_permits(), 1);
            }
            let report = tokio::time::timeout(TEST_TIMEOUT, completion.recv())
                .await
                .unwrap()
                .unwrap();
            let error = report.result.unwrap_err();
            assert_eq!(
                error.error.kind,
                if cancel {
                    ErrorKind::Timeout
                } else {
                    ErrorKind::Overloaded
                }
            );
            assert_eq!(error.recovered_buffers().unwrap()[0].as_slice(), CONTENTS);
        }
        server.stop();
        server.join().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn forgotten_borrowed_call_cannot_validate_a_completed_rdma_read() {
        let (arrived, mut arrival) = mpsc::unbounded_channel();
        let (released, mut release) = mpsc::unbounded_channel();
        let resume = Arc::new(Notify::new());
        let gate = resume.clone();
        let mut router = Router::default();
        router.wrap_method("MemoryService/validate_read_source", move |original| {
            let original = Arc::new(original);
            Box::new(move |ctx, payload| {
                let request: ValidateSourceRequest = payload.deserialize(ctx.msg_meta())?;
                assert!(ctx.rdma_ingress().is_some());
                let conn_id = ctx.conn_id().unwrap();
                arrived.send(request.request_id).unwrap();
                let original = original.clone();
                let gate = gate.clone();
                let released = released.clone();
                tokio::spawn(async move {
                    gate.notified().await;
                    // Prove this exercises a live stale waiter, rather than a
                    // request that was already removed or expired before dispatch.
                    let pending = ctx
                        .state
                        .waiter
                        .pending_on_connection(request.request_id, conn_id);
                    let probe_has_time = ctx
                        .remaining_time()
                        .is_some_and(|remaining| remaining > Duration::from_millis(100));
                    released.send((pending, probe_has_time)).unwrap();
                    original(ctx, payload).expect("validation handler dispatch succeeds");
                });
                Ok(())
            })
        });
        let (server, context, mut completion) = setup(router, 0).await;
        let client = Client {
            timeout: Duration::from_secs(3),
            max_retries: 0,
            ..Default::default()
        };
        let mut source = source_buffer(&context);
        let attached = client.with_read_buffer(&source);
        let mut call = Box::pin(attached.read_and_report(&context, &false));
        let request_id = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::select! {
                result = &mut call => panic!("call finished before validation was gated: {result:?}"),
                request_id = arrival.recv() => request_id.expect("READ must reach post-validation"),
            }
        })
        .await
        .expect("real READ must complete and send its validation request");

        // Forget the owning allocation, not a Pin<&mut _> handle. Safe Rust can
        // now end both borrows, mutate the original bytes, and release the buffer.
        std::mem::forget(call);
        drop(attached);
        source.fill(0xa5);
        drop(source);
        assert!(context.state.waiter.contains_message_id(request_id));
        resume.notify_one();
        let (pending, probe_has_time) = tokio::time::timeout(TEST_TIMEOUT, release.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            pending,
            "original waiter must remain live at probe dispatch"
        );
        assert!(probe_has_time, "probe must be released before its deadline");

        let completed = tokio::time::timeout(TEST_TIMEOUT, completion.recv())
            .await
            .expect("unpolled source validation must terminate at its deadline")
            .expect("server must report the READ outcome independently of its caller");
        let mut error = completed
            .result
            .expect_err("waiter membership cannot validate a forgotten source borrow");
        assert_eq!(error.error.kind, ErrorKind::Timeout);
        let mut destinations = error
            .take_recovered_buffers()
            .expect("completed READ destinations must remain recoverable");
        assert_eq!(destinations.len(), 1);
        assert_eq!(destinations[0].as_ptr() as usize, completed.destination);
        assert_eq!(destinations[0].as_slice(), CONTENTS);
        destinations[0].fill(0x5a);
        drop(destinations);

        // Explicit shutdown also covers the deliberately leaked caller future.
        context.state.socket_pool.stop();
        server.stop();
        tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(context.state.socket_pool.join(), server.join());
        })
        .await
        .expect("both RDMA pools must stop after validation failure");
    }
}

#[cfg(test)]
mod recoverable_write_tests {
    use std::{sync::Arc, time::Duration};

    use crate::{
        Buffer, Client, Context, CopyOp, Endpoint, Result, ResultBufferReply, Router, Server,
        Transport, rdma::test_utils::small_rdma_config,
    };

    const CONTENTS: &[u8] = b"whole-vector";
    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    #[crate::service]
    trait RecoverableWriteRpc {
        async fn ping(&self, ctx: &Context, req: &()) -> Result<u64>;
        async fn write_twice(&self, ctx: &Context, req: &()) -> ResultBufferReply<u64>;
    }

    struct Writer;

    fn connection(ctx: &Context) -> u64 {
        ctx.rdma_ingress()
            .expect("this test exercises RDMA completion and recovery")
            .conn_id
    }

    impl RecoverableWriteRpc for Writer {
        async fn ping(&self, ctx: &Context, _: &()) -> Result<u64> {
            Ok(connection(ctx))
        }

        async fn write_twice(&self, ctx: &Context, _: &()) -> ResultBufferReply<u64> {
            // Different source/destination boundaries force several READ WRs.
            // A second transfer proves successful replies restore the target
            // before a following reverse RPC can check it out again.
            let mut first = ctx.state.buffer_pool.allocate(CONTENTS.len()).unwrap();
            first.set_len(CONTENTS.len());
            first.fill(0xa5);
            ctx.remote_write_all(&[first]).await?;

            let source = [&CONTENTS[..5], &CONTENTS[5..]].map(|bytes| {
                let mut buffer = ctx.state.buffer_pool.allocate(bytes.len()).unwrap();
                buffer.set_len(bytes.len());
                buffer.copy_from_slice(bytes);
                buffer
            });
            let receipt = ctx
                .remote_write(&[CopyOp::new(0, 0, CONTENTS.len() as u64)], &source)
                .await?;
            Ok(receipt.into_reply(connection(ctx)))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn strict_remote_writes_return_the_original_segmented_destinations() {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.remote_memory.bandwidth_limit_ratio = 0.0;
        rdma.peers.connections_per_peer = 1;
        rdma.peers.preconnect_max_per_peer = 1;
        let mut router = Router::default();
        Arc::new(Writer).ruapc_export(&mut router);
        let server = Server::create(router, &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let context = Context::create(&config)
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
        let client = Client::default();
        let connection = client.ping(&context, &()).await.unwrap();
        let mut destinations = [3, 5, 4]
            .into_iter()
            .map(|len| {
                let mut buffer = context.state.buffer_pool.allocate(len).unwrap();
                buffer.set_len(len);
                buffer.fill(0);
                buffer
            })
            .collect::<Vec<Buffer>>();
        let addresses = destinations
            .iter()
            .map(|buffer| buffer.as_ptr() as usize)
            .collect::<Vec<_>>();

        for _ in 0..3 {
            let attached = client
                .with_write_buffers(destinations)
                .wait_for_write_buffers(Duration::ZERO);
            let (reply, availability) =
                tokio::time::timeout(TEST_TIMEOUT, attached.write_twice(&context, &()))
                    .await
                    .expect("strict recovery must complete after successful READ CQEs")
                    .unwrap()
                    .into_parts();
            assert_eq!(reply, connection);
            destinations = availability
                .into_available()
                .expect("strict success always returns the attached destinations");
            assert_eq!(
                destinations
                    .iter()
                    .map(|buffer| buffer.as_ptr() as usize)
                    .collect::<Vec<_>>(),
                addresses,
            );
            assert_eq!(
                destinations
                    .iter()
                    .flat_map(|buffer| buffer.as_slice())
                    .copied()
                    .collect::<Vec<_>>(),
                CONTENTS,
            );
        }
        assert_eq!(client.ping(&context, &()).await.unwrap(), connection);
        drop(destinations);
        context.state.socket_pool.stop();
        server.stop();
        tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(context.state.socket_pool.join(), server.join());
        })
        .await
        .expect("both RDMA pools must stop after buffer recovery");
    }
}
