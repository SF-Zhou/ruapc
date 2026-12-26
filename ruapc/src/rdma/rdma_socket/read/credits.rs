//! READ admission and completion credits, independent of buffer ownership.

use std::sync::Arc;

use tokio::sync::{Notify, Semaphore, SemaphorePermit};

use super::{ReadDeadline, read_closed_error, read_failure_error};
use crate::sockets::{SubmitError, SubmitResult};

/// Owns this QP's READ admission and its share of the NIC-wide limit.
///
/// The poller returns both permits for each processed completion. After QP
/// destruction, this owner refunds only the NIC permits for unpolled WRs.
#[derive(Debug)]
pub(in crate::rdma) struct ReadCredits {
    pub(super) device: Arc<Semaphore>,
    pub(in crate::rdma::rdma_socket) sq: Arc<Semaphore>,
    cap: usize,
    closed: Notify,
    /// Captured from the QP during exclusive transport destruction. SQ occupancy
    /// is insufficient: an unposted task may hold SQ capacity while awaiting
    /// the NIC, and forgetting that future need not keep the socket alive.
    unpolled_on_drop: usize,
}

async fn wait_for<'a>(
    semaphore: &'a Semaphore,
    #[cfg(feature = "metrics")] histogram: Option<&metrics::Histogram>,
) -> SubmitResult<SemaphorePermit<'a>> {
    #[cfg(feature = "metrics")]
    let _wait = if let Ok(permit) = semaphore.try_acquire() {
        return Ok(permit);
    } else {
        histogram.map(super::Wait::start)
    };
    semaphore
        .acquire()
        .await
        .map_err(|_| SubmitError::PathLost(read_closed_error()))
}

impl ReadCredits {
    pub(in crate::rdma::rdma_socket) fn new(device: Arc<Semaphore>, cap: u32) -> Self {
        let cap = cap.max(1) as usize;
        Self {
            device,
            sq: Arc::new(Semaphore::new(cap)),
            cap,
            closed: Notify::new(),
            unpolled_on_drop: 0,
        }
    }

    #[cfg(test)]
    pub(in crate::rdma) fn hold_device_capacity(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.device
            .clone()
            .try_acquire_many_owned(self.device.available_permits() as u32)
            .unwrap()
    }

    #[cfg(test)]
    pub(super) async fn acquire(
        &self,
        deadline: Option<ReadDeadline>,
    ) -> crate::Result<(SemaphorePermit<'_>, SemaphorePermit<'_>)> {
        self.acquire_while(
            deadline,
            async {
                self.closed().await;
                SubmitError::PathLost(read_closed_error())
            },
            #[cfg(feature = "metrics")]
            None,
        )
        .await
        .map_err(SubmitError::into_error)
    }

    /// Closure of a logical route also cancels admission for the first WR.
    /// Subsequent WRs use only the executing QP's closure notification.
    pub(super) async fn acquire_while(
        &self,
        deadline: Option<ReadDeadline>,
        closed: impl Future<Output = SubmitError>,
        #[cfg(feature = "metrics")] metrics: Option<&crate::rdma::read_metrics::ReadMetrics>,
    ) -> SubmitResult<(SemaphorePermit<'_>, SemaphorePermit<'_>)> {
        if self.is_closed() {
            return Err(SubmitError::PathLost(read_closed_error()));
        }
        // Only contended admission registers a closure waiter and timer.
        if let Ok(sq) = self.sq.try_acquire()
            && let Ok(device) = self.device.try_acquire()
        {
            return Ok((sq, device));
        }
        tokio::select! {
            biased;
            failure = closed => Err(failure),
            error = async {
                match deadline {
                    Some(deadline) => {
                        tokio::time::sleep_until(deadline.at.into()).await;
                        read_failure_error(deadline.reason)
                    }
                    None => std::future::pending().await,
                }
            } => Err(SubmitError::Terminal(error)),
            permits = async {
                // A congested connection must not reserve the whole NIC's capacity.
                let sq = wait_for(&self.sq,
                    #[cfg(feature = "metrics")]
                    metrics.map(|m| &m.sq),
                ).await?;
                let device = wait_for(&self.device,
                    #[cfg(feature = "metrics")]
                    metrics.map(|m| &m.nic),
                ).await?;
                Ok((sq, device))
            } => permits,
        }
    }

    /// Takes one more SQ and NIC permit pair if both are free right now.
    pub(super) fn try_acquire(&self) -> Option<(SemaphorePermit<'_>, SemaphorePermit<'_>)> {
        let sq = self.sq.try_acquire().ok()?;
        let device = self.device.try_acquire().ok()?;
        Some((sq, device))
    }

    /// Returns the permits of `count` authentic READ completions, including
    /// errors. The poll thread batches a drain's completions per connection.
    pub(in crate::rdma::rdma_socket) fn complete(&self, count: usize) {
        if count != 0 {
            self.device.add_permits(count);
            self.sq.add_permits(count);
        }
    }

    pub(in crate::rdma::rdma_socket) fn close(&self) {
        self.sq.close();
        self.closed.notify_waiters();
    }

    pub(in crate::rdma) fn is_closed(&self) -> bool {
        self.sq.is_closed()
    }

    pub(in crate::rdma::rdma_socket) async fn closed(&self) {
        let notified = self.closed.notified();
        tokio::pin!(notified);
        // Register before checking the persistent close state so a close
        // cannot be lost before this future first waits for notification.
        notified.as_mut().enable();
        if !self.is_closed() {
            notified.await;
        }
    }

    /// Record the outstanding WR count during exclusive transport destruction.
    /// Returning those credits is deferred until this owner drops after the QP.
    pub(in crate::rdma::rdma_socket) fn record_unpolled(&mut self, count: usize) {
        self.unpolled_on_drop = count;
    }

    #[cfg(all(test, target_os = "linux"))]
    fn sq_exhausted(&self) -> bool {
        self.sq.available_permits() == 0
    }

    #[cfg(target_os = "linux")]
    pub(in crate::rdma::rdma_socket) fn device_exhausted(&self) -> bool {
        self.device.available_permits() == 0
    }

    pub(in crate::rdma) fn is_idle(&self) -> bool {
        self.sq.available_permits() == self.cap
    }
}

impl Drop for ReadCredits {
    fn drop(&mut self) {
        // The QP's successful destruction has ended DMA. Forgotten unposted
        // futures may leak their own permits, but must never invent NIC credit.
        if self.unpolled_on_drop != 0 {
            self.device.add_permits(self.unpolled_on_drop);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    use crate::ErrorKind;

    async fn retain_posted_credits(credits: &ReadCredits) {
        let (sq, device) = credits.acquire(None).await.unwrap();
        sq.forget();
        device.forget();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn local_queue_pressure_and_shared_device_pressure_are_independent() {
        let device = Arc::new(Semaphore::new(2));
        let first = ReadCredits::new(device.clone(), 1);
        let sibling = ReadCredits::new(device, 2);
        let held = first.acquire(None).await.unwrap();
        assert!(first.sq_exhausted());
        assert!(!first.device_exhausted());
        assert!(!sibling.sq_exhausted());
        let other = sibling.acquire(None).await.unwrap();
        assert!(first.device_exhausted() && sibling.device_exhausted());
        assert!(!sibling.sq_exhausted());
        drop((held, other));
        assert!(!first.sq_exhausted() && !first.device_exhausted());
    }

    #[tokio::test]
    async fn deadline_wakes_sq_admission_without_reserving_nic_capacity() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 1);
        let outstanding = credits.sq.acquire().await.unwrap();
        let deadline =
            ReadDeadline::earliest(Some(Instant::now() + Duration::from_millis(10)), None);
        let acquiring = credits.acquire(deadline);
        tokio::pin!(acquiring);
        assert!(futures_util::poll!(&mut acquiring).is_pending());
        assert_eq!(device.available_permits(), 2);

        let error = tokio::time::timeout(Duration::from_secs(1), acquiring)
            .await
            .expect("SQ admission must observe the READ deadline")
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::RdmaReadTimeout);
        assert!(!credits.is_closed());
        assert_eq!(device.available_permits(), 2);
        drop(outstanding);
        assert_eq!(credits.sq.available_permits(), 1);
    }

    #[tokio::test]
    async fn batched_completion_returns_every_counted_pair() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 2);
        retain_posted_credits(&credits).await;
        retain_posted_credits(&credits).await;
        assert_eq!(device.available_permits(), 0);
        assert!(!credits.is_idle());

        // One maintenance pass settles both CQEs without a per-CQE lock.
        credits.complete(2);
        assert_eq!(device.available_permits(), 2);
        assert!(credits.is_idle());
        drop(credits);
        assert_eq!(device.available_permits(), 2);
    }

    #[tokio::test]
    async fn try_acquire_needs_both_permits_free_right_now() {
        let device = Arc::new(Semaphore::new(1));
        let credits = ReadCredits::new(device.clone(), 1);
        let (sq, nic) = credits.try_acquire().expect("both permits are free");
        assert!(credits.try_acquire().is_none());
        drop(nic);
        // SQ capacity alone does not admit another READ.
        assert!(credits.try_acquire().is_none());
        drop(sq);
        let admitted = credits.try_acquire().expect("both permits are free again");
        assert_eq!(device.available_permits(), 0);
        drop(admitted);
        assert_eq!(device.available_permits(), 1);
    }

    #[tokio::test]
    async fn completion_before_post_returns_does_not_double_return_credits() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 2);
        let (sq_permit, device_permit) = credits.acquire(None).await.unwrap();
        assert_eq!(device.available_permits(), 1);
        assert_eq!(credits.sq.available_permits(), 1);

        // A poll thread can process the CQE while the posting thread still
        // holds both permits, before the provider call returns to post_read.
        credits.complete(1);
        assert_eq!(device.available_permits(), 2);
        assert_eq!(credits.sq.available_permits(), 2);
        sq_permit.forget();
        device_permit.forget();
        assert!(credits.is_idle());
        assert_eq!(device.available_permits(), 2);
        drop(credits);
        assert_eq!(device.available_permits(), 2);
    }

    #[tokio::test]
    async fn completion_after_closing_admission_returns_both_credits_once() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 2);
        retain_posted_credits(&credits).await;
        assert_eq!(device.available_permits(), 1);
        assert!(!credits.is_idle());

        credits.close();
        assert!(credits.is_closed());
        credits.complete(1);
        assert!(credits.is_idle());
        assert_eq!(device.available_permits(), 2);
        drop(credits);
        assert_eq!(device.available_permits(), 2);
    }

    #[tokio::test]
    async fn destruction_refunds_only_unpolled_reads_and_preserves_other_qp_usage() {
        let device = Arc::new(Semaphore::new(4));
        let other_qp_read = device.acquire().await.unwrap();
        let mut credits = ReadCredits::new(device.clone(), 2);
        retain_posted_credits(&credits).await;
        retain_posted_credits(&credits).await;
        assert_eq!(device.available_permits(), 1);

        credits.complete(1);
        assert_eq!(device.available_permits(), 2);
        // Model the exclusive QP snapshot: one of the two posted WRs still
        // lacks a processed CQE. Merely recording it must not refund anything.
        credits.record_unpolled(1);
        assert_eq!(device.available_permits(), 2);
        drop(credits);
        assert_eq!(device.available_permits(), 3);
        drop(other_qp_read);
        assert_eq!(device.available_permits(), 4);
    }

    #[tokio::test]
    async fn forgetting_an_unposted_nic_waiter_does_not_invent_credit() {
        let device = Arc::new(Semaphore::new(1));
        let other_qp_read = device.acquire().await.unwrap();
        let credits = ReadCredits::new(device.clone(), 2);
        let mut acquiring = Box::pin(credits.acquire(None));
        assert!(futures_util::poll!(&mut acquiring).is_pending());
        assert_eq!(credits.sq.available_permits(), 1);
        assert_eq!(device.available_permits(), 0);

        // Forgetting ends the borrow without releasing the held SQ permit.
        // No READ was posted, so the QP's final pending count remains zero.
        std::mem::forget(acquiring);
        drop(credits);
        assert_eq!(device.available_permits(), 0);
        // Prevent the intentionally leaked waiter from taking the unrelated
        // read's returned permit. Leaking a future may retain resources, but
        // must not make more NIC credit available than was originally issued.
        device.close();
        drop(other_qp_read);
        assert_eq!(device.available_permits(), 1);
    }

    #[tokio::test]
    async fn closing_read_admission_wakes_a_task_waiting_for_sq_capacity() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 1);
        let outstanding = credits.sq.acquire().await.unwrap();
        let acquiring = credits.acquire(None);
        tokio::pin!(acquiring);
        assert!(futures_util::poll!(&mut acquiring).is_pending());
        assert_eq!(device.available_permits(), 2);

        credits.close();
        assert_eq!(
            acquiring.await.unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(credits.sq.available_permits(), 0);
        drop(outstanding);
        assert_eq!(credits.sq.available_permits(), 1);
        assert_eq!(device.available_permits(), 2);
    }

    #[tokio::test]
    async fn closing_read_admission_releases_sq_capacity_while_device_is_full() {
        let device = Arc::new(Semaphore::new(1));
        let credits = ReadCredits::new(device.clone(), 2);
        let unrelated_read = device.acquire().await.unwrap();
        let acquiring = credits.acquire(None);
        tokio::pin!(acquiring);
        assert!(futures_util::poll!(&mut acquiring).is_pending());
        assert_eq!(credits.sq.available_permits(), 1);

        credits.close();
        assert_eq!(
            acquiring.await.unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(credits.sq.available_permits(), 2);
        assert_eq!(device.available_permits(), 0);
        assert!(!device.is_closed());
        drop(unrelated_read);
        assert_eq!(device.available_permits(), 1);
    }

    #[tokio::test]
    async fn closure_before_registering_a_waiter_rejects_without_taking_permits() {
        let device = Arc::new(Semaphore::new(2));
        let credits = ReadCredits::new(device.clone(), 2);
        credits.close();

        assert_eq!(
            credits.acquire(None).await.unwrap_err().kind,
            ErrorKind::ConnectionClosed
        );
        assert_eq!(credits.sq.available_permits(), 2);
        assert_eq!(device.available_permits(), 2);
    }
}
