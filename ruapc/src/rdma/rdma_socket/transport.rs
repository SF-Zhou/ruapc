//! Resources whose release depends on destruction of one provider QP.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

use ruapc_rdma::{QueuePair, ReadPosting};

use super::{RdmaSocket, RdmaSocketConfig, ReadCredits, large::LargeTransfers, read::PendingReads};
use crate::rdma::{
    poller::{DevicePoller, ReservedQueuePair},
    rdma_state::RouteLoad,
};

/// One owner for the lifetime of the QP. Fields drop in declaration order.
/// Destroy the provider QP and retire its CQ reservation before releasing
/// unconfirmed large transfers and refunding unpolled READs.
#[derive(Debug)]
pub(super) struct QpTransport {
    pair: ReservedQueuePair,
    large: LargeTransfers,
    read_credits: ReadCredits,
    pending_reads: PendingReads,
    /// Coalesce maintenance wakes for this QP until the poller consumes one.
    maintenance_queued: AtomicBool,
}

impl QpTransport {
    pub(super) fn new(pair: ReservedQueuePair, config: &RdmaSocketConfig) -> (Self, RouteLoad) {
        let large = LargeTransfers::new(config.max_inflight_large_bytes);
        let read_credits = ReadCredits::new(config.read_permits.clone(), config.sq_read_cap);
        let load = RouteLoad {
            send_bytes: large.send_bytes.clone(),
            send_limit: config.max_inflight_large_bytes,
            read_device: config.read_permits.clone(),
            read_sq: read_credits.sq.clone(),
            read_limit: config.sq_read_cap.max(1) as usize,
            remote_rate: config.remote_bandwidth_bps.unwrap_or(0) / 8,
        };
        let transport = Self {
            pair,
            large,
            read_credits,
            pending_reads: PendingReads::default(),
            maintenance_queued: AtomicBool::new(false),
        };
        (transport, load)
    }

    /// Notify waiters even if no flush CQEs arrive. Posted buffers and
    /// credits stay held until completion processing or QP destruction.
    pub(super) fn close(&self) {
        self.read_credits.close();
        self.pending_reads.fail();
        self.large.close();
    }
}

impl Drop for QpTransport {
    fn drop(&mut self) {
        // No post or completion can still run. A poster may have reserved
        // SQ space without posting, so count only outstanding WRs in the QP.
        // ReadCredits refunds them after the provider has ended DMA.
        self.read_credits
            .record_unpolled(self.pair.verbs().pending_read_count());
    }
}

impl RdmaSocket {
    pub(crate) fn device_index(&self) -> usize {
        self.qp().device_index
    }

    pub(crate) fn gather_limit(&self) -> usize {
        self.qp().gather_limit()
    }

    pub(in crate::rdma) fn qp_num(&self) -> u32 {
        self.qp().qp_num()
    }

    pub(in crate::rdma) fn belongs_to(&self, poller: &DevicePoller) -> bool {
        self.transport.pair.belongs_to(poller)
    }

    pub(in crate::rdma) fn qp(&self) -> &QueuePair {
        self.transport.pair.verbs()
    }

    /// Schedules poll-thread maintenance of this connection. Use after any
    /// change that produces no completion: pending sends or errors.
    pub(in crate::rdma) fn wake_poller(&self) {
        self.transport
            .pair
            .wake_poller(&self.transport.maintenance_queued);
    }

    /// Clear before maintenance so a concurrent wake can queue another pass.
    pub(in crate::rdma) fn clear_maintenance_wake(&self) {
        self.transport
            .maintenance_queued
            .swap(false, Ordering::AcqRel);
    }

    pub(in crate::rdma) fn fail_read_batches(&self) {
        self.transport.pending_reads.fail();
    }

    pub(in crate::rdma) fn expire_read_batches(&self, now: Instant) -> bool {
        // Every posted READ keeps its SQ permit until completion processing.
        // A new post after the idle check is covered by the next sweep.
        !self.read_credits().is_idle() && self.transport.pending_reads.expire(now)
    }

    pub(in crate::rdma) fn largest_in_flight_read(&self) -> u64 {
        self.transport.pending_reads.largest_in_flight()
    }

    pub(in crate::rdma) fn register_read_batch(
        &self,
        posting: &ReadPosting,
        largest_wr: u64,
        read_deadline: Option<Instant>,
        request_deadline: Option<Instant>,
    ) {
        self.transport.pending_reads.register(
            posting.handle(),
            largest_wr,
            read_deadline,
            request_deadline,
        );
    }

    pub(in crate::rdma) fn complete_reads(&self, count: usize) {
        self.transport.read_credits.complete(count);
    }

    /// Admission must close and all SQ permits must return before the poller
    /// can unregister this QP, including permits held by a paused poster.
    pub(in crate::rdma) fn reads_settled(&self) -> bool {
        let credits = &self.transport.read_credits;
        credits.is_closed() && credits.is_idle() && !self.qp().has_pending_reads()
    }

    pub(super) fn large(&self) -> &LargeTransfers {
        &self.transport.large
    }

    pub(in crate::rdma) fn read_credits(&self) -> &ReadCredits {
        &self.transport.read_credits
    }
}
