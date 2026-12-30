use std::{os::raw::c_int, ptr, sync::Arc};

mod read;
pub use read::{
    ReadCompletion, ReadFailure, ReadHandle, ReadObservation, ReadPosting, ReadRecovery,
    ReadRequest, ReadSegment, ReadStatus,
};

#[cfg(feature = "bench-internals")]
pub use read::bench_support as read_bench_support;

use ruapc_bufpool::Buffer;

use super::{
    completion_queue::{Completion, CompletionIdentity, CompletionQueue, IdentityLease},
    protection_domain::ProtectionDomain,
    wr_slots::WrSlots,
};
use crate::{
    Error, ErrorKind, QpConnectionConfig, Result, WRType, ibv_qp, ibv_qp_attr, ibv_qp_attr_mask,
    ibv_qp_init_attr, ibv_qp_type, ibv_recv_wr, ibv_send_flags, ibv_send_wr,
    ibv_send_wr__bindgen_ty_1, ibv_sge, ibv_wc, ibv_wr_opcode, ruapc_ibv_create_qp,
    ruapc_ibv_destroy_qp, ruapc_ibv_modify_qp, ruapc_ibv_post_recv, ruapc_ibv_post_send,
};

/// Maximum gather-list length accepted by [`QueuePair::send_gather`];
/// bounds its stack-allocated SGE array.
pub const MAX_GATHER_SGE: usize = 32;

/// Buffers owned by one in-flight receive or send work request.
/// Owned RDMA READ destinations are tracked separately in the QP's read state.
#[derive(Debug)]
pub enum WrBuffers {
    One(Buffer),
    Many(Box<[Buffer]>),
}

impl WrBuffers {
    /// Returns the buffer of a single-buffer work request; `None` for a
    /// gather list.
    pub fn into_single(self) -> Option<Buffer> {
        match self {
            Self::One(buffer) => Some(buffer),
            Self::Many(_) => None,
        }
    }
}

impl From<Buffer> for WrBuffers {
    fn from(buffer: Buffer) -> Self {
        Self::One(buffer)
    }
}

/// Progress of the selective SEND sweep for one QP. Keep one cursor per
/// completion consumer; it avoids rescanning IDs already covered by a CQE.
/// The cursor provides no reclamation authority without a completion proof.
#[derive(Debug, Default)]
pub struct CompletionCursor {
    sq_swept: u64,
}

impl CompletionCursor {
    #[inline]
    pub(crate) fn sweep_to(&mut self, first_sequence: u64, completed: u64) -> std::ops::Range<u64> {
        let start = self.sq_swept.max(first_sequence);
        self.sq_swept = self.sq_swept.max(completed + 1);
        start..completed
    }
}

/// Metadata and owned buffers released by a verified completion.
#[derive(Debug)]
pub struct CompletedWork<'a> {
    pub wc: &'a ibv_wc,
    pub buffer: Option<WrBuffers>,
    /// Earlier data SENDs reclaimed under RC's ordered SQ completion rule.
    pub swept_sends: usize,
}

/// One local scatter segment resolved from an owned READ plan, stored in the
/// provider's layout so a posted chain points straight into the plan.
type ReadSge = ibv_sge;

/// Longest READ chain posted by one [`QueuePair::post_reads`] call: one
/// provider lock and doorbell cover the whole chain.
pub const MAX_READ_CHAIN: usize = 16;

/// Longest receive chain posted by one provider call in [`QueuePair::recv_many`].
pub const MAX_RECV_CHAIN: usize = 32;

/// Signaling is explicit at each entry point: window-tail and backlog sends
/// must complete independently; ordinary data sends may share a later CQE.
#[derive(Clone, Copy)]
enum SendSignaling {
    Selective,
    Always,
    Explicit,
}

impl SendSignaling {
    #[inline]
    fn flags(self, id: u64, interval: u64, flags: ibv_send_flags) -> ibv_send_flags {
        let signaled = ibv_send_flags::IBV_SEND_SIGNALED;
        match self {
            Self::Explicit => flags,
            Self::Selective if interval > 1 && !id.is_multiple_of(interval) => {
                ibv_send_flags(flags.0 & !signaled.0)
            }
            Self::Selective | Self::Always => flags | signaled,
        }
    }
}

pub struct QueuePair {
    ptr: *mut ibv_qp,
    _pd: Arc<ProtectionDomain>,
    /// CQ-owned QPN identity and both sequence streams. One lease covers SEND,
    /// RECV and READ because this QP posts to a single completion queue.
    identity: IdentityLease,
    /// In-flight SEND buffers; READs share the identity's SQ sequence counter.
    send_wrs: WrSlots,
    /// In-flight buffers of receive-queue work requests.
    recv_wrs: WrSlots,
    /// Ownership of destinations is internal to this QP through completion.
    read_state: read::ReadState,
    /// Selective signaling interval for data sends posted via [`send`].
    ///
    /// `0` or `1` signals every work request. With interval `N > 1`, only
    /// data sends whose SQ sequence offset from this QP's first sequence is
    /// a multiple of `N` carry
    /// `IBV_SEND_SIGNALED`; completions of the unsignaled ones are inferred
    /// from later signaled completions (RC SQs complete in order) and their
    /// buffers are reclaimed by [`complete`](Self::complete).
    ///
    /// [`send`]: Self::send
    send_signal_interval: u64,
    /// Negotiated gather-list capability (`init_attr.cap.max_send_sge`
    /// after creation).
    max_send_sge: usize,
    /// Provider-granted inline capacity (`init_attr.cap.max_inline_data`
    /// after creation). SENDs whose total length fits are posted with
    /// `IBV_SEND_INLINE`: the CPU copies the payload into the WQE, sparing
    /// the NIC a PCIe read. Their buffers stay owned until completion anyway.
    max_inline_data: u32,
    /// Position of this QP's registrar in the buffers' pool. This is not a pool
    /// identity or a protection-domain compatibility check.
    pub device_index: usize,
}

/// Setup leases the QPN after the provider assigns it. Drop must destroy the
/// provider QP before Rust releases that lease.
struct CreatingQueuePair {
    ptr: *mut ibv_qp,
    identity: Option<IdentityLease>,
}

impl CreatingQueuePair {
    fn register_identity(&mut self, cq: &Arc<CompletionQueue>) -> Result<()> {
        let qp_num = unsafe { (*self.ptr).qp_num };
        self.identity = Some(cq.register_qp(qp_num)?);
        Ok(())
    }
}

impl Drop for CreatingQueuePair {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            destroy_provider_qp(self.ptr);
        }
    }
}

fn destroy_provider_qp(ptr: *mut ibv_qp) {
    if unsafe { ruapc_ibv_destroy_qp(ptr) } != 0 {
        std::process::abort();
    }
}

impl QueuePair {
    /// Creates a queue pair that posts SEND, RECV and READ work to `cq` and
    /// receives every completion from it.
    ///
    /// `device_index` selects the registration associated with `pd` in each
    /// submitted buffer's pool. Pools used with this QP must preserve that order.
    pub fn create(
        pd: &Arc<ProtectionDomain>,
        cq: &Arc<CompletionQueue>,
        init_attr: &mut ibv_qp_init_attr,
        device_index: usize,
    ) -> Result<Self> {
        // Completion of a later SQ request only authorizes the selective
        // SEND sweep for reliable-connected queue pairs.
        if init_attr.qp_type != ibv_qp_type::IBV_QPT_RC
            || !init_attr.srq.is_null()
            || !init_attr.qp_context.is_null()
            || !Arc::ptr_eq(pd.context(), cq.context())
        {
            return Err(ErrorKind::InvalidQueuePairConfig.into());
        }
        init_attr.send_cq = cq.as_ptr();
        init_attr.recv_cq = cq.as_ptr();
        let ptr = unsafe { ruapc_ibv_create_qp(pd.as_ptr(), init_attr) };
        if ptr.is_null() {
            let source = std::io::Error::last_os_error();
            return Err(Error::new(
                ErrorKind::IBCreateQueuePairFail,
                format!(
                    "ibv_create_qp failed: type={:?}, requested_cap={:?}: {source}",
                    init_attr.qp_type, init_attr.cap,
                ),
            ));
        }
        // QPN identity can only be claimed after the provider assigns it.
        // The guard destroys this QP if the lease is rejected.
        let mut creating = CreatingQueuePair {
            ptr,
            identity: None,
        };
        creating.register_identity(cq)?;
        // `ibv_create_qp` updates `init_attr.cap` with the actual (possibly
        // larger) queue depths; size the slot arrays from those.
        let send_wrs = WrSlots::new(init_attr.cap.max_send_wr);
        let recv_wrs = WrSlots::new(init_attr.cap.max_recv_wr);
        let read_state = read::ReadState::new(init_attr.cap.max_send_wr);
        let qp = Self {
            ptr,
            _pd: Arc::clone(pd),
            identity: creating.identity.take().unwrap(),
            send_wrs,
            recv_wrs,
            read_state,
            max_send_sge: init_attr.cap.max_send_sge as usize,
            max_inline_data: init_attr.cap.max_inline_data,
            send_signal_interval: 1,
            device_index,
        };
        creating.ptr = ptr::null_mut();
        Ok(qp)
    }

    /// This QP's completion identity, registered after provider creation.
    #[inline]
    pub fn identity(&self) -> CompletionIdentity {
        self.identity.identity()
    }

    /// The completion queue this QP posts to and completes on.
    pub fn cq(&self) -> &Arc<CompletionQueue> {
        self.identity.cq()
    }

    /// Sets the selective signaling interval for data sends.
    ///
    /// The interval is clamped to `max(1, max_send_wr / 2)` so that the send
    /// queue can always be reclaimed by polling a signaled completion.
    pub fn set_send_signal_interval(&mut self, interval: u32, max_send_wr: u32) {
        let limit = (max_send_wr / 2).max(1);
        self.send_signal_interval = u64::from(interval.clamp(1, limit));
    }

    fn lkey(&self, buffer: &Buffer) -> Result<u32> {
        buffer
            .memory_key(self.device_index)
            .map(|k| k.lkey)
            .map_err(|e| Error::new(ErrorKind::IBRegMemoryRegionFail, e.to_string()))
    }

    pub fn as_ptr(&self) -> *mut ibv_qp {
        self.ptr
    }

    pub fn qp_num(&self) -> u32 {
        unsafe { (*self.ptr).qp_num }
    }

    /// Posts a data send and returns its send-queue id.
    ///
    /// Subject to the selective signaling policy: the completion of an
    /// unsignaled send is only observed (and its send-window slot only
    /// released) when a *later* signaled work request completes. Callers
    /// posting a send that may be the last one for a while — in particular
    /// one that consumes the tail of the send window — must use
    /// [`send_signaled`](Self::send_signaled) instead, or the window slots
    /// stay stranded until an unrelated signaled WR (e.g. a keepalive ACK)
    /// happens to sweep them.
    pub fn send(&self, buffer: Buffer, flags: ibv_send_flags) -> Result<u64> {
        self.send_with_status(buffer, flags).map(|(id, _)| id)
    }

    /// Posts like [`send`](Self::send) and reports whether the accepted WR
    /// requested its own completion. This is a progress hint only. The CQ
    /// still supplies the sole evidence for settling the WR.
    pub fn send_with_status(&self, buffer: Buffer, flags: ibv_send_flags) -> Result<(u64, bool)> {
        self.send_with_signal_if(buffer, flags, || false)
    }

    /// Applies selective signaling unless `force` requests a completion.
    /// The predicate runs in SQ posting order, before installing the buffer.
    /// It must be nonblocking and must not reenter the QP. This lets a
    /// concurrent sender recheck window exhaustion after reserving a credit.
    pub fn send_with_signal_if(
        &self,
        buffer: Buffer,
        flags: ibv_send_flags,
        force: impl FnOnce() -> bool,
    ) -> Result<(u64, bool)> {
        self.send_buffer(buffer, None, flags, || {
            if force() {
                SendSignaling::Always
            } else {
                SendSignaling::Selective
            }
        })
    }

    /// Posts a data send with `IBV_SEND_SIGNALED` enforced, bypassing the
    /// selective signaling policy.
    pub fn send_signaled(&self, buffer: Buffer, flags: ibv_send_flags) -> Result<u64> {
        self.send_buffer(buffer, None, flags, || SendSignaling::Always)
            .map(|(id, _)| id)
    }

    /// Builds the one-buffer SGE before transferring ownership to the SQ.
    #[inline]
    fn send_buffer(
        &self,
        buffer: Buffer,
        imm: Option<u32>,
        flags: ibv_send_flags,
        signaling: impl FnOnce() -> SendSignaling,
    ) -> Result<(u64, bool)> {
        let mut sge = [ibv_sge {
            addr: buffer.as_ptr() as u64,
            length: buffer.len() as u32,
            lkey: self.lkey(&buffer)?,
        }];
        self.post_send_buffers(Some(buffer.into()), &mut sge, imm, flags, signaling)
    }

    /// Longest gather list this QP can post (negotiated `max_send_sge`,
    /// bounded by [`MAX_GATHER_SGE`]).
    pub fn gather_limit(&self) -> usize {
        self.max_send_sge.min(MAX_GATHER_SGE)
    }

    /// Posts one data send gathering several framed buffers into a single
    /// wire message (zero-copy aggregation) and returns its send-queue id.
    ///
    /// The receiver sees the plain concatenation of the buffers, exactly
    /// as if they had been copied into one; the gather list is purely a
    /// local property of the send WQE. With `imm` the send carries the
    /// value as immediate data (piggybacked ACK) and is posted as an
    /// immediate work request.
    ///
    /// Always posted signaled, bypassing selective signaling: gather
    /// aggregates are flushed from backlogs and may be the last WR for a
    /// while, so their completion (and the buffers it releases) must not
    /// wait for an unrelated signaled send.
    pub fn send_gather(&self, buffers: Box<[Buffer]>, imm: Option<u32>) -> Result<u64> {
        if buffers.is_empty() || buffers.len() > self.gather_limit() {
            return Err(Error::new(
                ErrorKind::IBPostSendFail,
                format!(
                    "invalid gather list length {} (limit {})",
                    buffers.len(),
                    self.gather_limit()
                ),
            ));
        }
        let mut sges = [ibv_sge::default(); MAX_GATHER_SGE];
        for (sge, buffer) in sges.iter_mut().zip(buffers.iter()) {
            *sge = ibv_sge {
                addr: buffer.as_ptr() as u64,
                length: buffer.len() as u32,
                lkey: self.lkey(buffer)?,
            };
        }
        let count = buffers.len();
        self.post_send_buffers(
            Some(WrBuffers::Many(buffers)),
            &mut sges[..count],
            imm,
            ibv_send_flags::IBV_SEND_SIGNALED,
            || SendSignaling::Always,
        )
        .map(|(id, _)| id)
    }

    /// Posts a send with immediate data and returns its send-queue id.
    pub fn send_imm(&self, buffer: Buffer, imm: u32, flags: ibv_send_flags) -> Result<u64> {
        self.send_buffer(buffer, Some(imm), flags, || SendSignaling::Explicit)
            .map(|(id, _)| id)
    }

    pub fn send_imm_only(&self, imm: u32, flags: ibv_send_flags) -> Result<()> {
        self.post_send_buffers(None, &mut [], Some(imm), flags, || SendSignaling::Explicit)
            .map(|_| ())
    }

    /// The common SEND transaction: allocate an SQ id in hardware post order,
    /// install the memory hold before posting, and undo it on post failure.
    ///
    /// READs use a separate transaction because their memory belongs to a batch,
    /// while a standalone ACK intentionally reserves an id without a buffer.
    #[inline]
    fn post_send_buffers(
        &self,
        buffers: Option<WrBuffers>,
        sges: &mut [ibv_sge],
        imm: Option<u32>,
        flags: ibv_send_flags,
        signaling: impl FnOnce() -> SendSignaling,
    ) -> Result<(u64, bool)> {
        // The sequence guard serializes allocation, ownership registration
        // and provider posting. SQ IDs must follow hardware post order for
        // the selective completion sweep to be safe.
        let posting = self.identity.lock_send()?;
        let signaling = signaling();
        let id = posting.sequence();
        let route = self.identity();
        let (wr_id, opcode, imm_data) = match imm {
            Some(imm) => (
                route.encode(WRType::SendImm, id),
                ibv_wr_opcode::IBV_WR_SEND_WITH_IMM,
                imm.to_be(),
            ),
            None => (
                route.encode(WRType::SendData, id),
                ibv_wr_opcode::IBV_WR_SEND,
                0,
            ),
        };
        if let Some(buffers) = buffers {
            self.send_wrs
                .insert(id, buffers)
                .map_err(|_| ErrorKind::WorkRequestSlotsExhausted)?;
        }
        let flags = self.inline_flags(sges, flags);
        let mut wr = ibv_send_wr {
            wr_id,
            sg_list: if sges.is_empty() {
                ptr::null_mut()
            } else {
                sges.as_mut_ptr()
            },
            num_sge: sges.len() as c_int,
            opcode,
            // Signaling cadence starts with this QP, independently of the
            // QPN's previous incarnations and their receive-queue traffic.
            send_flags: signaling
                .flags(
                    id - self.identity().first_sequence(),
                    self.send_signal_interval,
                    flags,
                )
                .0,
            __bindgen_anon_1: ibv_send_wr__bindgen_ty_1 { imm_data },
            ..Default::default()
        };
        // SAFETY: the slot table owns every SGE's buffer before the NIC can
        // observe the WR. The stack-allocated descriptor is consumed by post.
        unsafe { self.post_send(&mut wr) }.map_err(|(_, err)| {
            self.send_wrs.take(id);
            err
        })?;
        Ok((id, wr.send_flags & ibv_send_flags::IBV_SEND_SIGNALED.0 != 0))
    }

    /// Adds `IBV_SEND_INLINE` when the gathered payload fits the granted
    /// inline capacity. Inline posting never changes buffer ownership.
    #[inline]
    fn inline_flags(&self, sges: &[ibv_sge], flags: ibv_send_flags) -> ibv_send_flags {
        let len = sges.iter().map(|sge| u64::from(sge.length)).sum::<u64>();
        if len != 0 && len <= u64::from(self.max_inline_data) {
            flags | ibv_send_flags::IBV_SEND_INLINE
        } else {
            flags
        }
    }

    /// Provider-granted inline capacity in bytes; zero disables inline SENDs.
    pub fn max_inline_data(&self) -> u32 {
        self.max_inline_data
    }

    pub fn recv(&self, buffer: Buffer) -> Result<()> {
        let addr = buffer.as_ptr() as u64;
        let len = buffer.capacity() as u32;
        let lkey = self.lkey(&buffer)?;
        let id = self.identity.alloc_recv()?;
        let wr_id = self.identity().encode(WRType::Recv, id);
        self.recv_wrs
            .insert(id, buffer.into())
            .map_err(|_| ErrorKind::WorkRequestSlotsExhausted)?;
        let mut sge = ibv_sge {
            addr,
            length: len,
            lkey,
        };
        let mut wr = ibv_recv_wr {
            wr_id,
            sg_list: &mut sge,
            num_sge: 1,
            ..Default::default()
        };
        unsafe { self.post_recv(&mut wr) }.map_err(|(_, err)| {
            self.recv_wrs.take(id);
            err
        })
    }

    /// Posts every buffer in `buffers` as receives, chaining up to
    /// [`MAX_RECV_CHAIN`] per provider call. Returns the number posted; on
    /// error the buffers not yet posted are dropped (their slots rolled back)
    /// and the error is returned. Each WR's ownership is recorded first.
    pub fn recv_many(&self, buffers: &mut Vec<Buffer>) -> (usize, Result<()>) {
        let mut posted = 0;
        while !buffers.is_empty() {
            let count = buffers.len().min(MAX_RECV_CHAIN);
            let mut sges = [ibv_sge::default(); MAX_RECV_CHAIN];
            let mut wrs = [ibv_recv_wr::default(); MAX_RECV_CHAIN];
            let mut ids = [0u64; MAX_RECV_CHAIN];
            let mut prepared = 0;
            let mut failure = None;
            for buffer in buffers.drain(..count) {
                let lkey = match self.lkey(&buffer) {
                    Ok(lkey) => lkey,
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                };
                let id = match self.identity.alloc_recv() {
                    Ok(id) => id,
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                };
                sges[prepared] = ibv_sge {
                    addr: buffer.as_ptr() as u64,
                    length: buffer.capacity() as u32,
                    lkey,
                };
                if self.recv_wrs.insert(id, buffer.into()).is_err() {
                    failure = Some(ErrorKind::WorkRequestSlotsExhausted.into());
                    break;
                }
                ids[prepared] = id;
                wrs[prepared] = ibv_recv_wr {
                    wr_id: self.identity().encode(WRType::Recv, id),
                    num_sge: 1,
                    ..Default::default()
                };
                prepared += 1;
            }
            if failure.is_some() {
                // Drop the rest of the batch with the failed buffer.
                buffers.clear();
            }
            if prepared != 0 {
                let base = wrs.as_mut_ptr();
                for index in 0..prepared {
                    // SAFETY: indices are within the stack arrays.
                    unsafe {
                        (*base.add(index)).sg_list = sges.as_mut_ptr().add(index);
                        if index + 1 < prepared {
                            (*base.add(index)).next = base.add(index + 1);
                        }
                    }
                }
                // SAFETY: the slot table owns every buffer before the NIC can
                // observe its WR; the stack descriptors outlive the call.
                if let Err((bad, error)) = unsafe { self.post_recv(base) } {
                    // An unidentifiable bad_wr keeps every buffer posted:
                    // memory-safe, but the connection must then be destroyed
                    // because no completion can settle an unposted slot.
                    let accepted = posted_prefix(base, bad, prepared);
                    for id in &ids[accepted..prepared] {
                        self.recv_wrs.take(*id);
                    }
                    buffers.clear();
                    return (posted + accepted, Err(error));
                }
                posted += prepared;
            }
            if let Some(error) = failure {
                return (posted, Err(error));
            }
        }
        (posted, Ok(()))
    }

    /// Consumes a CQ-issued completion proof and releases the completed memory.
    ///
    /// Validates the CQ, QP number and incarnation's sequence floor before
    /// accessing any ownership table. For SQ completions, RC ordering also proves
    /// that preceding unsignaled data SENDs no longer access their buffers.
    /// READ ownership is settled here; callers receive only completion metadata.
    #[inline]
    pub fn complete<'a>(
        &self,
        completion: Completion<'a>,
        cursor: &mut CompletionCursor,
    ) -> Result<CompletedWork<'a>> {
        let wc = completion.info();
        let identity = self.identity();
        if !completion.belongs_to(self.cq(), self.qp_num(), identity) {
            return Err(ErrorKind::InvalidCompletion.into());
        }
        let id = completion.sequence();
        let mut swept_sends = 0;
        let buffer = if wc.is_recv() {
            self.recv_wrs.take(id)
        } else {
            // A replacement QP can start far above zero. Never scan the
            // sequence space preceding this QPN incarnation.
            for swept in cursor.sweep_to(identity.first_sequence(), id) {
                if self.send_wrs.take(swept).is_some() {
                    swept_sends += 1;
                }
            }
            if wc.wr_id.get_type() == WRType::Read {
                self.complete_read(wc.wr_id, wc.succ());
            }
            self.send_wrs.take(id)
        };
        Ok(CompletedWork {
            wc,
            buffer,
            swept_sends,
        })
    }

    /// Applies raw QP attributes, preserving the provider's returned errno.
    pub fn modify(&self, attr: &mut ibv_qp_attr, attr_mask: c_int) -> Result<()> {
        let ret = unsafe { ruapc_ibv_modify_qp(self.ptr, attr, attr_mask) };
        if ret != 0 {
            return Err(modify_error(self.qp_num(), attr, attr_mask, ret));
        }
        Ok(())
    }

    /// Connects a freshly created reliable-connected QP: RESET → INIT → RTR → RTS.
    ///
    /// All parameters are validated before the first transition. A provider
    /// failure leaves the QP at the last successful stage; callers must discard
    /// it instead of retrying this method on the same QP. Receive buffers must
    /// be posted before the peer is allowed to send application traffic.
    pub fn connect(&self, config: &QpConnectionConfig) -> Result<()> {
        config.validate()?;
        for (transition, (mut attr, mask)) in [
            ("RESET -> INIT", config.init_attributes()),
            ("INIT -> RTR", config.receive_attributes()),
            ("RTR -> RTS", config.send_attributes()),
        ] {
            self.modify(&mut attr, mask.0 as _).map_err(|error| {
                Error::new(
                    error.kind,
                    format!("{transition}: {}; connection={config:?}", error.msg),
                )
            })?;
        }
        Ok(())
    }

    /// Exercise the real RESET -> INIT transition before an injected RTR
    /// failure. The caller must discard this QP without connecting it.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn init_for_rtr_fault(&self, config: &QpConnectionConfig) -> Result<()> {
        config.validate()?;
        let (mut attr, mask) = config.init_attributes();
        self.modify(&mut attr, mask.0 as _)
    }

    /// Posts a raw send work request chain.
    ///
    /// On failure returns the offending work request (`bad_wr`) alongside
    /// the error.
    ///
    /// # Safety
    ///
    /// `wr` must point to a valid, properly linked `ibv_send_wr` chain
    /// whose SG lists reference registered memory that stays alive until
    /// the corresponding completions are observed.
    pub(crate) unsafe fn post_send(
        &self,
        wr: *mut ibv_send_wr,
    ) -> std::result::Result<(), (*mut ibv_send_wr, Error)> {
        let mut bad_wr: *mut ibv_send_wr = ptr::null_mut();
        let ret = unsafe { ruapc_ibv_post_send(self.ptr, wr, &mut bad_wr) };
        if ret != 0 {
            return Err((bad_wr, ErrorKind::IBPostSendFail.with_errno()));
        }
        Ok(())
    }

    /// Posts a raw receive work request chain.
    ///
    /// On failure returns the offending work request (`bad_wr`) alongside
    /// the error.
    ///
    /// # Safety
    ///
    /// `wr` must point to a valid, properly linked `ibv_recv_wr` chain
    /// whose SG lists reference registered memory that stays alive until
    /// the corresponding completions are observed.
    pub(crate) unsafe fn post_recv(
        &self,
        wr: *mut ibv_recv_wr,
    ) -> std::result::Result<(), (*mut ibv_recv_wr, Error)> {
        let mut bad_wr: *mut ibv_recv_wr = ptr::null_mut();
        let ret = unsafe { ruapc_ibv_post_recv(self.ptr, wr, &mut bad_wr) };
        if ret != 0 {
            return Err((bad_wr, ErrorKind::IBPostRecvFail.with_errno()));
        }
        Ok(())
    }
}

/// Number of leading WRs a provider accepted from a posted chain.
///
/// `ibv_post_send`/`ibv_post_recv` post every WR before `bad_wr` and none from
/// it onward. A null or out-of-range `bad_wr` cannot be attributed to this
/// chain, so treating the whole chain as posted keeps every ownership entry:
/// memory-safe, but the caller must treat the post error as fatal because a
/// ledger entry for a WR that was never posted can never be settled.
pub(crate) fn posted_prefix<T>(base: *const T, bad: *const T, count: usize) -> usize {
    debug_assert!(std::mem::size_of::<T>() != 0);
    if bad.is_null() || count == 0 {
        return count;
    }
    let offset = (bad as usize).wrapping_sub(base as usize) / std::mem::size_of::<T>().max(1);
    if offset < count { offset } else { count }
}

// ibv_modify_qp returns an errno value directly; last_os_error() can be stale.
fn modify_error(qp_num: u32, attr: &ibv_qp_attr, attr_mask: c_int, errno: c_int) -> Error {
    let target = if attr_mask & ibv_qp_attr_mask::IBV_QP_STATE.0 as c_int != 0 {
        format!("{:?}", attr.qp_state)
    } else {
        "unchanged".to_owned()
    };
    Error::new(
        ErrorKind::IBModifyQueuePairFail,
        format!(
            "ibv_modify_qp failed: qp_num={qp_num}, target_state={target}, \
             attr_mask={attr_mask:#x}, errno={errno}: {}",
            std::io::Error::from_raw_os_error(errno),
        ),
    )
}

impl Drop for QueuePair {
    fn drop(&mut self) {
        // Field destruction releases SEND/RECV buffers, READ destinations and
        // their PD/MR ownership. If the provider cannot destroy the QP, DMA may
        // still access them; unwinding would release those holds as well.
        destroy_provider_qp(self.ptr);
    }
}
impl std::fmt::Debug for QueuePair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueuePair")
            .field("ptr", &self.ptr)
            .field("qp_num", &self.qp_num())
            .finish()
    }
}
unsafe impl Send for QueuePair {}
unsafe impl Sync for QueuePair {}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{ibv_qp_cap, ibv_qp_state, test_utils::open_device};

    #[test]
    fn posted_prefix_attributes_the_provider_failing_wr() {
        let chain = [ibv_send_wr::default(); 4];
        let base = chain.as_ptr();
        // SAFETY: every `add` stays within the array or one past its end; the
        // out-of-chain pointer uses `wrapping_add` and is never dereferenced.
        unsafe {
            assert_eq!(posted_prefix(base, std::ptr::null(), 4), 4);
            assert_eq!(posted_prefix(base, base, 4), 0);
            assert_eq!(posted_prefix(base, base.add(2), 4), 2);
            assert_eq!(posted_prefix(base, base.add(4), 4), 4);
            // An out-of-chain pointer keeps every ownership entry.
            assert_eq!(posted_prefix(base, base.wrapping_add(9), 4), 4);
            assert_eq!(posted_prefix(base, std::ptr::null(), 0), 0);
        }
    }

    #[test]
    fn selective_sweep_skips_previous_incarnations_and_already_completed_work() {
        let first = 1 << 47;
        let mut cursor = CompletionCursor::default();
        assert_eq!(cursor.sweep_to(first, first + 2), first..first + 2);
        assert_eq!(cursor.sweep_to(first, first + 4), first + 3..first + 4);
        // A CQ batch may be consumed out of order. Its old token must neither
        // rewind the cursor nor make a subsequent completion scan old IDs.
        assert!(cursor.sweep_to(first, first + 1).is_empty());
        assert_eq!(cursor.sweep_to(first, first + 7), first + 5..first + 7);
    }

    fn init_attr() -> ibv_qp_init_attr {
        ibv_qp_init_attr {
            qp_type: ibv_qp_type::IBV_QPT_RC,
            cap: ibv_qp_cap {
                max_send_wr: 4,
                max_recv_wr: 4,
                max_send_sge: 1,
                max_recv_sge: 1,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn qp_identity_is_registered_after_creation_and_retires_after_destruction() {
        let device = open_device();
        let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
        let qp = QueuePair::create(device.pd(), &cq, &mut init_attr(), 0).unwrap();
        let identity = qp.identity();
        assert_eq!(identity.qp_num(), qp.qp_num());
        assert!(Arc::ptr_eq(qp.cq(), &cq));
        assert_eq!(cq.qp_registry_stats().active, 1);
        for _ in 0..300 {
            qp.identity.lock_send().unwrap().sequence();
        }
        qp.identity.alloc_recv().unwrap();
        drop(qp);
        assert_eq!(cq.qp_registry_stats().active, 0);
        assert_eq!(cq.qp_registry_stats().next_sequence_floor, 300);
        let replacement = QueuePair::create(device.pd(), &cq, &mut init_attr(), 0).unwrap();
        assert_eq!(replacement.identity().first_sequence(), 300);
        assert_eq!(replacement.identity.lock_send().unwrap().sequence(), 300);
        assert_eq!(replacement.identity.alloc_recv().unwrap(), 300);
    }

    #[test]
    fn cq_capacity_does_not_limit_qps_with_no_posted_work() {
        let device = open_device();
        let cq = CompletionQueue::create(device.context(), 1, None).unwrap();
        let qps: Vec<_> = (0..cq.capacity() + 2)
            .map(|_| QueuePair::create(device.pd(), &cq, &mut init_attr(), 0).unwrap())
            .collect();
        assert!(qps.len() > cq.capacity() as usize);
        assert_eq!(cq.qp_registry_stats().active, qps.len());
        assert!(qps.iter().all(|qp| qp.identity().first_sequence() == 0));
        drop(qps);
        assert_eq!(cq.qp_registry_stats().active, 0);
        assert_eq!(cq.qp_registry_stats().next_sequence_floor, 1);
    }

    #[test]
    fn failed_identity_registration_destroys_the_provider_qp() {
        let device = open_device();
        let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
        let mut attrs = init_attr();
        attrs.send_cq = cq.as_ptr();
        attrs.recv_cq = cq.as_ptr();
        let ptr = unsafe { ruapc_ibv_create_qp(device.pd().as_ptr(), &mut attrs) };
        assert!(!ptr.is_null());
        let qp_num = unsafe { (*ptr).qp_num };
        let mut creating = CreatingQueuePair {
            ptr,
            identity: None,
        };
        // Model provider QPN reuse before the previous Rust lease was released.
        let old = cq.register_qp(qp_num).unwrap();
        assert_eq!(
            creating.register_identity(&cq).unwrap_err().kind,
            ErrorKind::CompletionIdentityInUse
        );
        assert_eq!(cq.qp_registry_stats().active, 1);
        drop(creating); // Its Drop destroys the provider QP before its lease.
        assert_eq!(cq.qp_registry_stats().active, 1);
        assert_eq!(cq.qp_registry_stats().next_sequence_floor, 0);
        assert_eq!(old.lock_send().unwrap().sequence(), 0);
        drop(old);
        assert_eq!(cq.qp_registry_stats().next_sequence_floor, 1);
    }

    #[test]
    fn qp_creation_rejects_unowned_resources_and_foreign_contexts() {
        let device = open_device();
        let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
        let mut attrs = init_attr();
        attrs.srq = ptr::dangling_mut();
        assert_eq!(
            QueuePair::create(device.pd(), &cq, &mut attrs, 0)
                .unwrap_err()
                .kind,
            ErrorKind::InvalidQueuePairConfig
        );
        attrs.srq = ptr::null_mut();
        attrs.qp_context = ptr::dangling_mut();
        assert!(QueuePair::create(device.pd(), &cq, &mut attrs, 0).is_err());
        let foreign = open_device();
        let foreign_cq = CompletionQueue::create(foreign.context(), 16, None).unwrap();
        assert_eq!(
            QueuePair::create(device.pd(), &foreign_cq, &mut init_attr(), 0)
                .unwrap_err()
                .kind,
            ErrorKind::InvalidQueuePairConfig
        );
    }

    #[test]
    fn signaling_preserves_flags_and_forces_window_tail_completion() {
        use ibv_send_flags as Flags;
        let flags = Flags::IBV_SEND_INLINE | Flags::IBV_SEND_SIGNALED;
        for id in 0..16 {
            let selective = SendSignaling::Selective.flags(id, 4, flags);
            assert_eq!(
                selective.0 & Flags::IBV_SEND_INLINE.0,
                Flags::IBV_SEND_INLINE.0
            );
            assert_eq!(selective.0 & Flags::IBV_SEND_SIGNALED.0 != 0, id % 4 == 0);
            assert_eq!(SendSignaling::Always.flags(id, 4, flags).0, flags.0);
            assert_eq!(SendSignaling::Selective.flags(id, 1, flags).0, flags.0);
        }
        assert_eq!(
            SendSignaling::Explicit
                .flags(0, 4, Flags::IBV_SEND_INLINE)
                .0,
            Flags::IBV_SEND_INLINE.0
        );
        assert_eq!(
            SendSignaling::Always.flags(1, 4, Flags::IBV_SEND_INLINE).0,
            flags.0
        );
    }

    #[test]
    fn modify_error_reports_provider_errno_and_target_state() {
        let attr = ibv_qp_attr {
            qp_state: ibv_qp_state::IBV_QPS_ERR,
            ..Default::default()
        };
        let error = modify_error(
            42,
            &attr,
            ibv_qp_attr_mask::IBV_QP_STATE.0 as _,
            libc::EINVAL,
        );
        assert_eq!(error.kind, ErrorKind::IBModifyQueuePairFail);
        assert!(error.msg.contains("qp_num=42"));
        assert!(error.msg.contains("target_state=IBV_QPS_ERR"));
        assert!(error.msg.contains(&format!("errno={}", libc::EINVAL)));
        assert!(
            error
                .msg
                .contains(&std::io::Error::from_raw_os_error(libc::EINVAL).to_string())
        );
    }
}

#[cfg(test)]
mod completion_tests {
    //! Hardware-backed regression for mixed SEND/READ ownership retirement.

    use std::{
        sync::Arc,
        time::{Duration, Instant},
    };

    use ruapc_bufpool::{AlignedMemory, BufferPoolBuilder};

    use super::*;
    use crate::{
        CompletionBatch, GidType, MemoryRegion, ibv_access_flags, ibv_qp_cap, ibv_qp_init_attr,
        ibv_qp_state, ibv_qp_type, ibv_send_flags, test_utils::open_device,
    };

    fn create_qp(
        device: &Arc<crate::ActiveDevice>,
        cq: &Arc<CompletionQueue>,
        max_send_wr: u32,
        max_recv_wr: u32,
    ) -> QueuePair {
        QueuePair::create(
            device.pd(),
            cq,
            &mut ibv_qp_init_attr {
                qp_type: ibv_qp_type::IBV_QPT_RC,
                cap: ibv_qp_cap {
                    max_send_wr,
                    max_recv_wr,
                    max_send_sge: 1,
                    max_recv_sge: 1,
                    ..Default::default()
                },
                ..Default::default()
            },
            0,
        )
        .unwrap()
    }

    #[test]
    fn recoverable_read_requires_real_completion_or_provider_destruction_after_error() {
        for poll_completion in [true, false] {
            let device = Arc::new(open_device());
            let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
            // Sources outlive both QPs on success and assertion unwinding.
            let mut source = pool.allocate(64).unwrap();
            source.set_len(64);
            source.fill(0x5a);
            let remote = source.remote_buffer_info(0).unwrap();
            let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
            let create = || {
                QueuePair::create(
                    device.pd(),
                    &cq,
                    &mut ibv_qp_init_attr {
                        qp_type: ibv_qp_type::IBV_QPT_RC,
                        cap: ibv_qp_cap {
                            max_send_wr: 4,
                            max_recv_wr: 4,
                            max_send_sge: 1,
                            max_recv_sge: 1,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    0,
                )
                .unwrap()
            };
            let reader = create();
            let peer = create();
            let port = device.info().ports.iter().find(|p| p.is_usable()).unwrap();
            let gid = port
                .gids
                .iter()
                .find(|g| g.gid_type == GidType::RoCEv2)
                .or_else(|| port.gids.first())
                .unwrap();
            let config = |remote: &QueuePair| QpConnectionConfig {
                local_port_num: port.port_num,
                local_gid_index: gid.index,
                pkey_index: 0,
                link_layer: port.port_attr.link_layer,
                path_mtu: port.port_attr.active_mtu,
                remote_qp_num: remote.qp_num(),
                remote_gid: gid.gid,
                remote_lid: port.port_attr.lid,
                local_psn: 7,
                remote_psn: 7,
                max_rd_atomic: 1,
                max_dest_rd_atomic: 1,
                traffic_class: 0,
                service_level: 0,
                ack_timeout: QpConnectionConfig::DEFAULT_ACK_TIMEOUT,
                retry_count: QpConnectionConfig::DEFAULT_RETRY_COUNT,
            };
            reader.connect(&config(&peer)).unwrap();
            peer.connect(&config(&reader)).unwrap();
            let mut destination = pool.allocate(64).unwrap();
            destination.set_len(64);
            let address = destination.as_ptr();
            let (mut posting, mut status, mut recovery) = reader
                .prepare_recoverable_reads(
                    vec![destination],
                    vec![ReadRequest {
                        remote_addr: remote.addr,
                        rkey: remote.key.rkey,
                        segments: vec![ReadSegment {
                            buffer: 0,
                            offset: 0,
                            len: 64,
                        }],
                    }],
                )
                .unwrap();
            reader.post_read(&mut posting).unwrap();
            posting.handle().fail(ReadFailure::RequestTimeout);
            assert_eq!(status.try_recv(), Some(Err(ReadFailure::RequestTimeout)));
            reader
                .modify(
                    &mut ibv_qp_attr {
                        qp_state: ibv_qp_state::IBV_QPS_ERR,
                        ..Default::default()
                    },
                    ibv_qp_attr_mask::IBV_QP_STATE.0 as _,
                )
                .unwrap();
            assert!(
                recovery.try_recv().is_none(),
                "ERR is not completion evidence"
            );
            drop(posting);
            assert!(recovery.try_recv().is_none());

            if poll_completion {
                let mut cursor = CompletionCursor::default();
                let mut completions = CompletionBatch::<8>::new();
                let deadline = Instant::now() + Duration::from_secs(5);
                while reader.pending_read_count() != 0 {
                    assert!(Instant::now() < deadline, "closed QP must settle its READ");
                    for completion in cq.poll_batch(&mut completions).unwrap() {
                        assert_eq!(completion.qp_num(), reader.qp_num());
                        let completed = reader.complete(completion, &mut cursor).unwrap();
                        assert_eq!(completed.wc.wr_id.get_type(), WRType::Read);
                    }
                    std::thread::yield_now();
                }
            } else {
                // No CQE is consumed in this branch: only successful provider
                // destruction can release the ledger's ownership reference.
                drop(reader);
            }
            let returned = recovery.try_recv().expect("settled destinations recover");
            assert_eq!(returned[0].as_ptr(), address);
            assert_eq!(returned[0].len(), 64);
        }
    }

    #[test]
    fn chained_reads_post_once_and_complete_every_request() {
        let device = Arc::new(open_device());
        let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
        let mut source = pool.allocate(4096).unwrap();
        source.set_len(4096);
        for (index, byte) in source.as_mut_slice().iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        let remote = source.remote_buffer_info(0).unwrap();
        let cq = CompletionQueue::create(device.context(), 64, None).unwrap();
        let create = || {
            QueuePair::create(
                device.pd(),
                &cq,
                &mut ibv_qp_init_attr {
                    qp_type: ibv_qp_type::IBV_QPT_RC,
                    cap: ibv_qp_cap {
                        max_send_wr: 16,
                        max_recv_wr: 4,
                        max_send_sge: 2,
                        max_recv_sge: 1,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                0,
            )
            .unwrap()
        };
        let reader = create();
        let peer = create();
        let port = device.info().ports.iter().find(|p| p.is_usable()).unwrap();
        let gid = port
            .gids
            .iter()
            .find(|g| g.gid_type == GidType::RoCEv2)
            .or_else(|| port.gids.first())
            .unwrap();
        let config = |remote: &QueuePair| QpConnectionConfig {
            local_port_num: port.port_num,
            local_gid_index: gid.index,
            pkey_index: 0,
            link_layer: port.port_attr.link_layer,
            path_mtu: port.port_attr.active_mtu,
            remote_qp_num: remote.qp_num(),
            remote_gid: gid.gid,
            remote_lid: port.port_attr.lid,
            local_psn: 7,
            remote_psn: 7,
            max_rd_atomic: 4,
            max_dest_rd_atomic: 4,
            traffic_class: 0,
            service_level: 0,
            ack_timeout: QpConnectionConfig::DEFAULT_ACK_TIMEOUT,
            retry_count: QpConnectionConfig::DEFAULT_RETRY_COUNT,
        };
        reader.connect(&config(&peer)).unwrap();
        peer.connect(&config(&reader)).unwrap();
        let mut destination = pool.allocate(4096).unwrap();
        destination.set_len(4096);
        // Five 1 KiB-ish requests, the second scattered into two segments.
        let requests = (0..4)
            .map(|index| ReadRequest {
                remote_addr: remote.addr + index * 1024,
                rkey: remote.key.rkey,
                segments: if index == 1 {
                    vec![
                        ReadSegment {
                            buffer: 0,
                            offset: 1024,
                            len: 512,
                        },
                        ReadSegment {
                            buffer: 0,
                            offset: 1536,
                            len: 512,
                        },
                    ]
                } else {
                    vec![ReadSegment {
                        buffer: 0,
                        offset: index as usize * 1024,
                        len: 1024,
                    }]
                },
            })
            .collect();
        let (mut posting, mut result) = reader.prepare_reads(vec![destination], requests).unwrap();
        let (accepted, posted) = reader.post_reads(&mut posting, 3);
        posted.unwrap();
        assert_eq!(accepted, 3);
        assert_eq!(posting.remaining(), 1);
        let (accepted, posted) = reader.post_reads(&mut posting, MAX_READ_CHAIN);
        posted.unwrap();
        assert_eq!(accepted, 1);
        assert!(reader.post_reads(&mut posting, 1).1.is_err());
        let mut cursor = CompletionCursor::default();
        let mut batch = CompletionBatch::<8>::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut completed = 0;
        while completed < 4 {
            assert!(Instant::now() < deadline, "chained READs did not complete");
            for completion in cq.poll_batch(&mut batch).unwrap() {
                let work = reader.complete(completion, &mut cursor).unwrap();
                assert!(work.wc.succ());
                completed += 1;
            }
        }
        assert_eq!(reader.pending_read_count(), 0);
        drop(posting);
        let buffers = result.try_recv().unwrap().unwrap();
        assert_eq!(buffers[0].as_slice(), source.as_slice());
    }

    #[test]
    fn read_completion_sweeps_unsignaled_send_and_settles_read_batch() {
        for success in [true, false] {
            let device = Arc::new(open_device());
            let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
            // The remote source must outlive both provider QPs even on assertion
            // failure. Its declaration precedes the QPs for unwinding drop order.
            let mut source = pool.allocate(64).unwrap();
            source.set_len(64);
            source.as_mut_slice().fill(0x5a);
            let remote = source.remote_buffer_info(0).unwrap();
            // Use an actual MR without remote READ permission for the error case;
            // no numeric rkey value is assumed to be universally invalid. Declare
            // both the MR and its backing before the QPs so panic cleanup destroys
            // the provider QPs before deregistering or freeing this source too.
            let denied_source = (!success).then(|| Arc::new(AlignedMemory::new(64).unwrap()));
            let denied_region = denied_source.as_ref().map(|memory| {
                MemoryRegion::register(
                    device.pd(),
                    memory,
                    ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0 as _,
                )
                .unwrap()
            });
            let (remote_addr, rkey) = denied_region
                .as_ref()
                .map_or((remote.addr, remote.key.rkey), |region| {
                    (region.addr() as u64, region.rkey())
                });
            let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
            let create = || {
                QueuePair::create(
                    device.pd(),
                    &cq,
                    &mut ibv_qp_init_attr {
                        qp_type: ibv_qp_type::IBV_QPT_RC,
                        cap: ibv_qp_cap {
                            max_send_wr: 8,
                            max_recv_wr: 8,
                            max_send_sge: 1,
                            max_recv_sge: 1,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    0,
                )
                .unwrap()
            };
            let mut sender = create();
            let receiver = create();
            let port = device.info().ports.iter().find(|p| p.is_usable()).unwrap();
            let gid = port
                .gids
                .iter()
                .find(|g| g.gid_type == GidType::RoCEv2)
                .or_else(|| port.gids.first())
                .unwrap();
            let config = |remote: &QueuePair| QpConnectionConfig {
                local_port_num: port.port_num,
                local_gid_index: gid.index,
                pkey_index: 0,
                link_layer: port.port_attr.link_layer,
                path_mtu: port.port_attr.active_mtu,
                remote_qp_num: remote.qp_num(),
                remote_gid: gid.gid,
                remote_lid: port.port_attr.lid,
                local_psn: 7,
                remote_psn: 7,
                max_rd_atomic: 1,
                max_dest_rd_atomic: 1,
                traffic_class: 0,
                service_level: 0,
                ack_timeout: QpConnectionConfig::DEFAULT_ACK_TIMEOUT,
                retry_count: QpConnectionConfig::DEFAULT_RETRY_COUNT,
            };
            sender.connect(&config(&receiver)).unwrap();
            receiver.connect(&config(&sender)).unwrap();
            sender.set_send_signal_interval(8, 8);
            // Model a failed post's consumed sequence: the following data SEND
            // is offset 1 and therefore unsignaled, leaving the READ to sweep it.
            drop(sender.identity.lock_send().unwrap());
            let make_buffer = || {
                let mut buffer = pool.allocate(64).unwrap();
                buffer.set_len(64);
                buffer
            };
            receiver.recv(make_buffer()).unwrap();
            let mut sent = make_buffer();
            sent.as_mut_slice().fill(0x3c);
            let (send_id, signaled) = sender.send_with_status(sent, ibv_send_flags(0)).unwrap();
            assert!(!signaled);
            let (mut posting, mut result) = sender
                .prepare_reads(
                    vec![make_buffer()],
                    vec![ReadRequest {
                        remote_addr,
                        // Error CQEs must dispatch ownership using WRID: their opcode
                        // need not be meaningful even for this known READ request.
                        rkey,
                        segments: vec![ReadSegment {
                            buffer: 0,
                            offset: 0,
                            len: 64,
                        }],
                    }],
                )
                .unwrap();
            sender.post_read(&mut posting).unwrap();
            assert_eq!(sender.pending_read_count(), 1);
            let mut send_cursor = CompletionCursor::default();
            let mut recv_cursor = CompletionCursor::default();
            let mut batch = CompletionBatch::<8>::new();
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut received = false;
            let mut read = false;
            while !received || !read {
                assert!(
                    Instant::now() < deadline,
                    "mixed SEND/READ did not complete"
                );
                for completion in cq.poll_batch(&mut batch).unwrap() {
                    if completion.qp_num() == receiver.qp_num() {
                        let completed = receiver.complete(completion, &mut recv_cursor).unwrap();
                        assert!(completed.wc.succ());
                        let buffer = completed.buffer.unwrap().into_single().unwrap();
                        assert_eq!(buffer.as_slice(), &[0x3c; 64]);
                        received = true;
                    } else {
                        let completed = sender.complete(completion, &mut send_cursor).unwrap();
                        assert_eq!(completed.wc.wr_id.get_type(), WRType::Read);
                        assert_eq!(completed.wc.succ(), success);
                        assert_eq!(completed.swept_sends, 1);
                        assert!(completed.buffer.is_none());
                        assert!(sender.send_wrs.take(send_id).is_none());
                        assert_eq!(sender.pending_read_count(), 0);
                        read = true;
                    }
                }
                std::thread::yield_now();
            }
            if success {
                let buffers = result.try_recv().unwrap().unwrap();
                assert_eq!(buffers[0].as_slice(), &[0x5a; 64]);
            } else {
                assert_eq!(
                    result.try_recv().unwrap().unwrap_err(),
                    ReadFailure::Completion
                );
            }
            // A single in-flight READ leaves its slot vacant, so this path must
            // never report fallback-map use.
            assert_eq!(sender.read_slot_spills(), 0);
        }
    }

    #[test]
    fn recv_many_posts_a_chain_and_releases_every_completed_buffer() {
        let device = Arc::new(open_device());
        let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
        let cq = CompletionQueue::create(device.context(), 32, None).unwrap();
        let create = || {
            QueuePair::create(
                device.pd(),
                &cq,
                &mut ibv_qp_init_attr {
                    qp_type: ibv_qp_type::IBV_QPT_RC,
                    cap: ibv_qp_cap {
                        max_send_wr: 8,
                        max_recv_wr: 4,
                        max_send_sge: 1,
                        max_recv_sge: 1,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                0,
            )
            .unwrap()
        };
        let receiver = create();
        let mut sender = create();
        sender.set_send_signal_interval(4, 8);
        let port = device.info().ports.iter().find(|p| p.is_usable()).unwrap();
        let gid = port
            .gids
            .iter()
            .find(|g| g.gid_type == GidType::RoCEv2)
            .or_else(|| port.gids.first())
            .unwrap();
        let config = |remote: &QueuePair| QpConnectionConfig {
            local_port_num: port.port_num,
            local_gid_index: gid.index,
            pkey_index: 0,
            link_layer: port.port_attr.link_layer,
            path_mtu: port.port_attr.active_mtu,
            remote_qp_num: remote.qp_num(),
            remote_gid: gid.gid,
            remote_lid: port.port_attr.lid,
            local_psn: 7,
            remote_psn: 7,
            max_rd_atomic: 1,
            max_dest_rd_atomic: 1,
            traffic_class: 0,
            service_level: 0,
            ack_timeout: QpConnectionConfig::DEFAULT_ACK_TIMEOUT,
            retry_count: QpConnectionConfig::DEFAULT_RETRY_COUNT,
        };
        receiver.connect(&config(&sender)).unwrap();
        sender.connect(&config(&receiver)).unwrap();

        let mut posted: Vec<_> = (0..2)
            .map(|_| {
                let mut buffer = pool.allocate(64).unwrap();
                buffer.set_len(64);
                buffer
            })
            .collect();
        let (count, result) = receiver.recv_many(&mut posted);
        result.unwrap();
        assert_eq!(count, 2);
        assert!(
            posted.is_empty(),
            "posted buffers moved into the slot table"
        );

        for fill in [0x11u8, 0x22] {
            let mut buffer = pool.allocate(64).unwrap();
            buffer.set_len(64);
            buffer.as_mut_slice().fill(fill);
            // The second WR would normally be unsignaled. A window
            // recheck in posting order must force a real CQE for it.
            let (_, tracked) = sender
                .send_with_signal_if(buffer, ibv_send_flags(0), || fill == 0x22)
                .unwrap();
            assert!(tracked);
        }

        let mut recv_cursor = CompletionCursor::default();
        let mut send_cursor = CompletionCursor::default();
        let mut batch = CompletionBatch::<16>::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut received = 0;
        let mut sent = 0;
        // Providers differ in whether the local SEND completions arrive before
        // or after the peer's receive completions, so wait for both.
        while received < 2 || sent < 2 {
            assert!(
                Instant::now() < deadline,
                "chained send/receive completions did not arrive"
            );
            for completion in cq.poll_batch(&mut batch).unwrap() {
                let is_recv = completion.info().is_recv();
                let work = if is_recv {
                    receiver.complete(completion, &mut recv_cursor).unwrap()
                } else {
                    sender.complete(completion, &mut send_cursor).unwrap()
                };
                assert!(work.wc.succ());
                if is_recv {
                    received += 1;
                    let buffer = work
                        .buffer
                        .and_then(WrBuffers::into_single)
                        .expect("a receive completion returns its posted buffer");
                    assert_eq!(work.wc.byte_len as usize, 64);
                    assert_eq!(buffer.len(), 64);
                    assert!(
                        buffer
                            .as_slice()
                            .iter()
                            .all(|byte| *byte == 0x11 || *byte == 0x22),
                        "receive completed into the wrong posted buffer"
                    );
                } else {
                    sent += 1;
                }
            }
            std::thread::yield_now();
        }
        assert_eq!(received, 2);
        assert_eq!(sent, 2);
        assert_eq!(receiver.recv_wrs.len(), 0);
    }

    #[test]
    fn recv_many_rejects_a_buffer_without_an_lkey() {
        let device = Arc::new(open_device());
        let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
        let unregistered = BufferPoolBuilder::new(Vec::new()).build();
        let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
        let receiver = create_qp(&device, &cq, 4, 4);

        let mut buffers = vec![
            unregistered.allocate(64).unwrap(),
            pool.allocate(64).unwrap(),
        ];
        let (posted, result) = receiver.recv_many(&mut buffers);
        assert_eq!(posted, 0);
        assert!(
            result.is_err(),
            "a buffer without a key for this device cannot be posted"
        );
        assert!(
            buffers.is_empty(),
            "the rest of the batch is dropped with the failed buffer"
        );
        assert_eq!(receiver.recv_wrs.len(), 0);
    }

    #[test]
    fn recv_many_rejected_chain_keeps_only_the_accepted_prefix() {
        let device = Arc::new(open_device());
        let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
        let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
        let receiver = create_qp(&device, &cq, 4, 2);

        // More receives than the queue can hold: the provider rejects the
        // chain and only the prefix it accepted keeps its slot ownership.
        let mut buffers: Vec<_> = (0..8).map(|_| pool.allocate(64).unwrap()).collect();
        let (accepted, result) = receiver.recv_many(&mut buffers);
        assert!(
            result.is_err(),
            "posting past the receive queue depth must fail"
        );
        // An identifiable bad_wr keeps only the accepted prefix; an
        // unidentifiable one keeps every entry. Both are memory-safe.
        assert_eq!(receiver.recv_wrs.len(), accepted);
        assert!(buffers.is_empty());
    }

    #[test]
    fn post_reads_rejects_a_plan_owned_by_another_queue_pair() {
        let device = Arc::new(open_device());
        let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
        let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
        let owner = create_qp(&device, &cq, 4, 4);
        let other = create_qp(&device, &cq, 4, 4);

        let mut destination = pool.allocate(64).unwrap();
        destination.set_len(64);
        let source = pool.allocate(64).unwrap();
        let remote = source.remote_buffer_info(0).unwrap();
        let (mut posting, _completion) = owner
            .prepare_reads(
                vec![destination],
                vec![ReadRequest {
                    remote_addr: remote.addr,
                    rkey: remote.key.rkey,
                    segments: vec![ReadSegment {
                        buffer: 0,
                        offset: 0,
                        len: 64,
                    }],
                }],
            )
            .unwrap();

        let (accepted, result) = other.post_reads(&mut posting, 1);
        assert_eq!(accepted, 0);
        assert!(result.is_err(), "another QP cannot post this plan");
        // The single-request wrapper reports the same rejection.
        assert!(other.post_read(&mut posting).is_err());
    }

    #[test]
    fn post_reads_rejected_chain_rolls_back_the_suffix() {
        let device = Arc::new(open_device());
        let pool = BufferPoolBuilder::new(vec![device.clone()]).build();
        let cq = CompletionQueue::create(device.context(), 16, None).unwrap();
        // A send queue shallower than the plan forces a provider rejection.
        let qp = create_qp(&device, &cq, 2, 4);

        let mut destination = pool.allocate(256).unwrap();
        destination.set_len(256);
        let source = pool.allocate(256).unwrap();
        let remote = source.remote_buffer_info(0).unwrap();
        let requests: Vec<_> = (0..4)
            .map(|index| ReadRequest {
                remote_addr: remote.addr + index * 64,
                rkey: remote.key.rkey,
                segments: vec![ReadSegment {
                    buffer: 0,
                    offset: index as usize * 64,
                    len: 64,
                }],
            })
            .collect();
        let (mut posting, _completion) = qp.prepare_reads(vec![destination], requests).unwrap();
        let (accepted, result) = qp.post_reads(&mut posting, MAX_READ_CHAIN);
        assert!(result.is_err(), "a chain longer than the SQ must fail");
        assert_eq!(posting.remaining(), 4 - accepted);
    }
}
