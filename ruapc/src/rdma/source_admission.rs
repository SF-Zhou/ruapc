//! Source-side admission for peers reading one request's attachments.
//! The request waiter owns source slots. A reverse RPC can wait for one without
//! occupying the borrowing future's mailbox or keeping a finished call alive.

use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use smallvec::SmallVec;
use tokio::sync::{Notify, OwnedSemaphorePermit};

#[cfg(feature = "metrics")]
use super::read_metrics::Wait;
use super::{RdmaBandwidthLimiter, SendReservations, rdma_service::AcquireReadCreditRequest};
use crate::{ErrorKind, Result};

/// Only the request waiter can keep source permits alive.
#[derive(Debug)]
pub(crate) enum SourceGuard {
    PeerReads(PeerReadOwner),
    RemoteWrite(WriteOwner),
}

#[derive(Debug)]
pub(crate) struct WriteOwner(Arc<WriteSlots>);

impl SourceGuard {
    pub(crate) fn remote_write(
        slot: OwnedSemaphorePermit,
        ports: &SendReservations,
        bytes: u64,
    ) -> Self {
        Self::RemoteWrite(WriteOwner(Arc::new(WriteSlots {
            state: Mutex::new(Some(WriteState {
                held: smallvec::smallvec![slot],
                ports: ports.clone(),
                bytes,
            })),
            changed: Notify::new(),
        })))
    }
}

impl Drop for WriteOwner {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().take();
        self.0.changed.notify_waiters();
    }
}

#[derive(Debug)]
struct WriteState {
    held: SmallVec<[OwnedSemaphorePermit; 1]>,
    ports: SendReservations,
    bytes: u64,
}

#[derive(Debug)]
pub(crate) struct WriteSlots {
    state: Mutex<Option<WriteState>>,
    changed: Notify,
}

impl WriteSlots {
    /// Even after a refresh the peer may use the old keys. Retain one
    /// permit per exposed NIC and charge each port only once.
    fn reserve(
        &self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<Option<Instant>> {
        let mut active = self.state.lock().unwrap();
        let state = active.as_mut().ok_or(ErrorKind::Timeout)?;
        let target = &port.source_slots.remote_writes;
        let new_slot = if state
            .held
            .iter()
            .any(|slot| Arc::ptr_eq(slot.semaphore(), target))
        {
            None
        } else {
            let Some(slot) = permit.or_else(|| target.clone().try_acquire_owned().ok()) else {
                return Ok(None);
            };
            Some(slot)
        };
        // reserve_source checks the deadline again before spending bandwidth.
        let ready =
            state
                .ports
                .reserve_source(port, state.bytes, deadline, read_timeout_limited)?;
        if let Some(slot) = new_slot {
            state.held.push(slot);
            drop(active);
            self.changed.notify_waiters();
        }
        Ok(Some(ready))
    }

    /// A concurrent refresh may acquire the only slot on this NIC. Wake
    /// its siblings so they share it instead of queuing behind this write.
    async fn wait(
        &self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<()> {
        let mut permit = None;
        loop {
            // Subscribe before checking the state to cover concurrent grants
            // and waiter cleanup. No lock is held over either wait.
            let changed = self.changed.notified();
            if let Some(ready) =
                self.reserve(port, deadline, read_timeout_limited, permit.take())?
            {
                if ready <= Instant::now() {
                    return Ok(());
                }
                tokio::select! {
                    () = changed => continue,
                    () = port.wait_send_until(ready) => return Ok(()),
                }
            }
            #[cfg(feature = "metrics")]
            let _timer = Wait::start(&port.metrics.remote_write_slot);
            tokio::select! {
                () = changed => continue,
                slot = port.source_slots.remote_writes.clone().acquire_owned() => {
                    permit = Some(slot.map_err(|_| ErrorKind::ConnectionClosed)?);
                }
            }
        }
    }
}

pub(crate) enum SourceAdmission {
    /// Each READ batch reserves its own bandwidth on its actual path.
    PerRead,
    Read {
        ports: SendReservations,
        bytes: u64,
    },
    Write(Arc<WriteSlots>),
}

/// The control handler waits outside the source mailbox, then requests a
/// fresh export from the actively polled borrowing future.
#[derive(Debug)]
pub(crate) enum SourceWait {
    Bandwidth(Instant),
    Write(Arc<WriteSlots>),
}

impl SourceAdmission {
    pub(crate) fn new(ports: &SendReservations, bytes: u64, guard: Option<&SourceGuard>) -> Self {
        match guard {
            Some(SourceGuard::PeerReads(_)) => Self::PerRead,
            Some(SourceGuard::RemoteWrite(owner)) => Self::Write(owner.0.clone()),
            None => Self::Read {
                ports: ports.clone(),
                bytes,
            },
        }
    }

    pub(crate) fn reserve(
        &mut self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<Option<SourceWait>> {
        match self {
            Self::PerRead => Ok(None),
            Self::Read { ports, bytes } => {
                let ready = ports.reserve_source(port, *bytes, deadline, read_timeout_limited)?;
                Ok((ready > Instant::now()).then_some(SourceWait::Bandwidth(ready)))
            }
            Self::Write(slots) => {
                let ready = slots.reserve(port, deadline, read_timeout_limited, None)?;
                Ok(ready
                    .is_none_or(|at| at > Instant::now())
                    .then(|| SourceWait::Write(slots.clone())))
            }
        }
    }
}

impl SourceWait {
    pub(crate) async fn wait(
        self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<()> {
        match self {
            Self::Bandwidth(ready) => port.wait_send_until(ready).await,
            Self::Write(slots) => {
                tokio::time::timeout_at(
                    deadline.into(),
                    slots.wait(port, deadline, read_timeout_limited),
                )
                .await
                .map_err(|_| ErrorKind::Timeout)??;
            }
        }
        if Instant::now() >= deadline {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(())
    }
}

/// Closing the waiter seals the table even while an acquisition is queued.
#[derive(Debug, Default)]
pub(crate) struct PeerReadOwner(Arc<PeerReadGrants>);

impl PeerReadOwner {
    pub(crate) fn release(&self, id: u64) -> Result<()> {
        self.0.take(id, None).map(drop)
    }

    pub(crate) fn handle(&self) -> Arc<PeerReadGrants> {
        self.0.clone()
    }
}

impl Drop for PeerReadOwner {
    fn drop(&mut self) {
        self.0.grants.lock().unwrap().take();
        self.0.closed.notify_waiters();
    }
}

#[derive(Debug)]
struct Grant {
    id: u64,
    bytes: u64,
    permit: OwnedSemaphorePermit,
    ports: SendReservations,
}

#[derive(Debug)]
pub(crate) struct PeerReadGrants {
    // One allocation per opted-in request, including its first grant.
    // None seals the table even if a reverse RPC still has a handle.
    grants: Mutex<Option<SmallVec<[Grant; 1]>>>,
    closed: Notify,
}

impl Default for PeerReadGrants {
    fn default() -> Self {
        Self {
            grants: Mutex::new(Some(SmallVec::new())),
            closed: Notify::new(),
        }
    }
}

impl PeerReadGrants {
    fn take(&self, id: u64, bytes: Option<u64>) -> Result<Grant> {
        let mut table = self.grants.lock().unwrap();
        let grants = table.as_mut().ok_or(ErrorKind::Timeout)?;
        let index = grants
            .iter()
            .position(|grant| grant.id == id && bytes.is_none_or(|bytes| bytes == grant.bytes))
            .ok_or(ErrorKind::InvalidArgument)?;
        Ok(grants.swap_remove(index))
    }

    /// Only contended admission needs a timer and a cleanup notification.
    async fn wait<T>(&self, deadline: Instant, work: impl Future<Output = T>) -> Result<T> {
        // notify_waiters covers every future created before the table closes.
        let closed = self.closed.notified();
        if self.grants.lock().unwrap().is_none() {
            return Err(ErrorKind::Timeout.into());
        }
        tokio::select! {
            biased;
            () = closed => Err(ErrorKind::Timeout.into()),
            result = tokio::time::timeout_at(deadline.into(), work) =>
                result.map_err(|_| ErrorKind::Timeout.into()),
        }
    }

    pub(crate) async fn acquire(
        &self,
        id: u64,
        request: &AcquireReadCreditRequest,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        can_wait: bool,
    ) -> Result<u64> {
        if request.bytes == 0 || request.previous_credit_id == Some(id) {
            return Err(ErrorKind::InvalidArgument.into());
        }
        if Instant::now() >= deadline {
            return Err(ErrorKind::Timeout.into());
        }

        let slots = port
            .source_slots
            .peer_reads
            .as_ref()
            .ok_or(ErrorKind::InvalidArgument)?;
        let (mut ports, slot) = if let Some(previous) = request.previous_credit_id {
            // Only unposted work migrates. Reuse prior bandwidth charges,
            // but never wait for another NIC while holding the first one.
            let grant = self.take(previous, Some(request.bytes))?;
            let same_nic = Arc::ptr_eq(grant.permit.semaphore(), slots);
            (grant.ports, same_nic.then_some(grant.permit))
        } else {
            (SendReservations::default(), None)
        };
        let permit = match slot.or_else(|| slots.clone().try_acquire_owned().ok()) {
            Some(slot) => slot,
            None if !can_wait => return Err(ErrorKind::Overloaded.into()),
            None => {
                #[cfg(feature = "metrics")]
                let _timer = Wait::start(&port.metrics.peer_read_slot);
                self.wait(deadline, slots.clone().acquire_owned())
                    .await?
                    .map_err(|_| ErrorKind::ConnectionClosed)?
            }
        };
        loop {
            // Serialize the irreversible bandwidth charge and publication
            // with waiter cleanup. Returning after a delay reuses the same
            // reservation, and no lock is held across an await.
            let ready = {
                let mut table = self.grants.lock().unwrap();
                let grants = table.as_mut().ok_or(ErrorKind::Timeout)?;
                if grants.iter().any(|existing| existing.id == id) {
                    return Err(ErrorKind::InvalidArgument.into());
                }
                let ready = ports.reserve_source(
                    port,
                    request.bytes,
                    deadline,
                    request.read_timeout_limited,
                )?;
                if ready <= Instant::now() {
                    grants.push(Grant {
                        id,
                        bytes: request.bytes,
                        permit,
                        ports,
                    });
                    return Ok(id);
                }
                ready
            };
            self.wait(deadline, port.wait_send_until(ready)).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{pin::pin, time::Duration};

    use futures_util::FutureExt;
    use ruapc_memory::ReadSource;

    use super::*;
    use crate::{Waiter, remote_memory::serve_read_source, task::MemoryRoutes};

    fn port(rate: u64) -> Arc<RdmaBandwidthLimiter> {
        Arc::new(RdmaBandwidthLimiter::new(
            "test".into(),
            1,
            rate,
            Duration::ZERO,
            Duration::ZERO,
        ))
    }

    fn slots(port: &RdmaBandwidthLimiter) -> &tokio::sync::Semaphore {
        port.source_slots.peer_reads.as_ref().unwrap()
    }

    fn batch(previous_credit_id: Option<u64>) -> AcquireReadCreditRequest {
        AcquireReadCreditRequest {
            request_id: 1,
            bytes: 1024,
            previous_credit_id,
            read_timeout_limited: false,
        }
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn peer_slot_wait_ends_before_send_pacing_and_cancellation() {
        use crate::{rdma::test_utils::assert_waits, test_utils::TestRecorder};

        let recorder = TestRecorder::new();
        let port = metrics::with_local_recorder(&recorder, || {
            Arc::new(RdmaBandwidthLimiter::new(
                "test".into(),
                1,
                1024,
                Duration::ZERO,
                Duration::from_secs(3),
            ))
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        let owner = PeerReadOwner::default();
        let grants = owner.handle();
        let request = batch(None);
        grants
            .acquire(1, &request, &port, deadline, true)
            .await
            .unwrap();
        let err = grants
            .acquire(2, &request, &port, deadline, false)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Overloaded);
        assert_waits(&recorder, &[]);

        let mut pending = Box::pin(grants.acquire(3, &request, &port, deadline, true));
        assert!(pending.as_mut().now_or_never().is_none());
        assert_waits(&recorder, &[]);
        owner.release(1).unwrap();
        // The slot is free, but the first batch spent one second of SEND.
        assert!(pending.as_mut().now_or_never().is_none());
        assert_waits(&recorder, &["peer_read_slot"]);
        drop(pending);
        assert_waits(&recorder, &["send_bandwidth"]);
        assert_eq!(slots(&port).available_permits(), 1);
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn write_refresh_counts_only_pending_waits_on_the_replacement() {
        use crate::{rdma::test_utils::assert_waits, test_utils::TestRecorder};

        let recorder = TestRecorder::new();
        let replacement = metrics::with_local_recorder(&recorder, || port(0));
        let deadline = Instant::now() + Duration::from_secs(5);
        // The mailbox took longer than the SEND delay.
        SourceWait::Bandwidth(Instant::now())
            .wait(&replacement, deadline, false)
            .await
            .unwrap();
        assert_waits(&recorder, &[]);

        let slot = port(0)
            .source_slots
            .remote_writes
            .clone()
            .try_acquire_owned()
            .unwrap();
        let ports = SendReservations::default();
        let guard = SourceGuard::remote_write(slot, &ports, 1024);
        let mut admission = SourceAdmission::new(&ports, 1024, Some(&guard));
        let busy = replacement
            .source_slots
            .remote_writes
            .try_acquire()
            .unwrap();
        let wait = admission
            .reserve(&replacement, deadline, false)
            .unwrap()
            .unwrap();
        let mut pending = pin!(wait.wait(&replacement, deadline, false));
        assert!(pending.as_mut().now_or_never().is_none());
        drop(busy);
        pending.await.unwrap();
        assert!(
            admission
                .reserve(&replacement, deadline, false)
                .unwrap()
                .is_none()
        );
        assert_waits(&recorder, &["remote_write_slot"]);
    }

    #[tokio::test]
    async fn migration_releases_before_waiting_and_reuses_the_original_bandwidth() {
        let owner = PeerReadOwner::default();
        let credits = owner.handle();
        let a = port(1);
        let b = port(1);
        let deadline = Instant::now() + Duration::from_secs(3);
        let first = credits
            .acquire(0, &batch(None), &a, deadline, true)
            .await
            .unwrap();
        assert_eq!(first, 0);
        let busy = slots(&b).try_acquire().unwrap();
        let move_request = batch(Some(first));
        let mut moving = pin!(credits.acquire(12, &move_request, &b, deadline, true));
        assert!(moving.as_mut().now_or_never().is_none());
        assert_eq!(slots(&a).available_permits(), 1);
        drop(busy);
        let second = moving.await.unwrap();
        assert!(owner.release(first).is_err());
        assert_eq!(slots(&b).available_permits(), 0);
        let third = credits
            .acquire(13, &batch(Some(second)), &a, deadline, true)
            .await
            .unwrap();
        assert_eq!(slots(&b).available_permits(), 1);
        assert_eq!(slots(&a).available_permits(), 0);
        owner.release(third).unwrap();
        // Another batch needs new bandwidth even after the credit returns.
        let err = credits
            .acquire(14, &batch(None), &a, deadline, true)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::RdmaRateLimited);
        assert_eq!(slots(&a).available_permits(), 1);
    }

    #[tokio::test]
    async fn closed_routes_cannot_charge_and_the_last_handler_cannot_park() {
        let port = port(1);
        let request = batch(None);
        let deadline = Instant::now() + Duration::from_secs(3);
        let stale = PeerReadOwner::default().handle();
        let err = stale
            .acquire(11, &request, &port, deadline, true)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Timeout);
        let owner = PeerReadOwner::default();
        let live = owner.handle();
        live.acquire(12, &request, &port, deadline, false)
            .await
            .unwrap();
        let err = live
            .acquire(13, &request, &port, deadline, false)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Overloaded);
        owner.release(12).unwrap();
    }

    #[tokio::test]
    async fn validation_binds_session_request_and_batch_and_expiry_wakes_waiters() {
        let waiter = Waiter::default();
        let source = ReadSource::new(&[]);
        let (route, _service) = serve_read_source(&source);
        let deadline = Instant::now() + Duration::from_secs(5);
        let (id, _receiver) = waiter.alloc_until(
            deadline,
            MemoryRoutes {
                read_source: Some(route),
                source_guard: Some(SourceGuard::PeerReads(PeerReadOwner::default())),
                ..Default::default()
            },
        );
        waiter.bind_connection(id, 7);
        assert!(waiter.peer_read_grants(id, 8).is_none());
        let (credits, _) = waiter.peer_read_grants(id, 7).unwrap();
        let port = port(0);
        let request = batch(None);
        credits
            .acquire(0, &request, &port, deadline, true)
            .await
            .unwrap();
        for (msg, conn, token) in [
            (id, 8, Some(0)),
            (id + 1, 7, Some(0)),
            (id, 7, None),
            (id, 7, Some(12)),
        ] {
            assert!(waiter.validation_source(msg, conn, token).is_none());
            assert_eq!(slots(&port).available_permits(), 0);
        }
        assert!(waiter.validation_source(id, 7, Some(0)).is_some());
        credits
            .acquire(12, &request, &port, deadline, true)
            .await
            .unwrap();
        assert!(waiter.validation_source(id, 7, Some(0)).is_none());
        let mut blocked = pin!(credits.acquire(13, &request, &port, deadline, true));
        assert!(blocked.as_mut().now_or_never().is_none());
        // Keep both receiver and mailbox alive while the waiter sweep runs.
        waiter.expire(deadline);
        assert_eq!(blocked.await.unwrap_err().kind, ErrorKind::Timeout);
        assert_eq!(slots(&port).available_permits(), 1);
        assert!(waiter.peer_read_grants(id, 7).is_none());
    }
}
