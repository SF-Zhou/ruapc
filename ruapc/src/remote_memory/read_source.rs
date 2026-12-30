//! Route source access to the request future that still borrows its buffers.
//!
//! A live mailbox is not evidence that its source remains borrowed: safe code
//! can forget the driving future. Only that future's active polling can answer
//! a post-READ probe, export fresh keys or gather inline bytes. Queued requests contain no borrowed
//! source memory, and every reply belongs to one operation.

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    time::Instant,
};

use bytes::BytesMut;
#[cfg(feature = "rdma")]
use ruapc_bufpool::RemoteBufferInfo;
use ruapc_memory::{RangeCursor, ReadSource};
use tokio::{
    sync::{OwnedSemaphorePermit, mpsc, oneshot},
    time::timeout_at,
};

#[cfg(all(target_os = "linux", feature = "rdma"))]
use crate::managed::Attachments;
#[cfg(feature = "rdma")]
use crate::rdma::{
    RdmaBandwidthLimiter, SendReservations, SourceAdmission, SourceGuard, SourceWait,
};
use crate::{Error, ErrorKind, Result, msg::frame::MAX_DATA_LEN};

const SOURCE_REQUEST_CAPACITY: usize = 32;

/// Most bytes the owner copies for one request: the raw bytes of one data
/// frame. Source ranges may overlap, so without this bound a peer could make
/// one poll of the borrowing future copy far more than the source holds.
const MAX_GATHER_BYTES: u64 = MAX_DATA_LEN as u64;

type ReservedFrame = (BytesMut, OwnedSemaphorePermit);

/// The handler owns the slot until its source claims the frame. A stale mailbox
/// carries only a weak handle; an active copy owns both storage and permits.
#[derive(Debug)]
struct GatherWork {
    frame: Mutex<Option<ReservedFrame>>,
}

/// Only the caller's process owns the borrow. The daemon can authorize a
/// round trip to that process, but cannot confirm the borrow itself.
enum Source<'a> {
    Borrowed(&'a ReadSource<'a>),
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    Managed(Arc<Attachments>),
}

#[cfg(feature = "rdma")]
#[derive(Debug)]
enum RegionExport {
    Ready(Vec<RemoteBufferInfo>),
    Wait(SourceWait),
    #[cfg(target_os = "linux")]
    Forward(Arc<Attachments>),
}

#[derive(Debug)]
enum SourceRequest {
    #[cfg(feature = "rdma")]
    Regions {
        device: usize,
        port: Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
        reply: oneshot::Sender<Result<RegionExport>>,
    },
    Validate {
        deadline: Instant,
        reply: oneshot::Sender<()>,
    },
    Gather {
        deadline: Instant,
        ranges: RangeCursor,
        work: Weak<GatherWork>,
        reply: oneshot::Sender<Result<ReservedFrame>>,
    },
}

impl SourceRequest {
    fn handle(self, service: &mut ReadSourceService<'_>) {
        match self {
            #[cfg(feature = "rdma")]
            Self::Regions {
                device,
                port,
                deadline,
                read_timeout_limited,
                reply,
            } => {
                if Instant::now() < deadline && !reply.is_closed() {
                    let _ = reply.send(service.export_regions(
                        device,
                        port,
                        deadline,
                        read_timeout_limited,
                    ));
                }
            }
            Self::Validate { deadline, reply } => {
                if matches!(service.source, Source::Borrowed(_)) && Instant::now() < deadline {
                    let _ = reply.send(());
                }
            }
            Self::Gather {
                deadline,
                ranges,
                work,
                reply,
            } => {
                if Instant::now() < deadline
                    && !reply.is_closed()
                    && let Some((frame, permit)) = work
                        .upgrade()
                        .and_then(|work| work.frame.lock().unwrap().take())
                {
                    let result = match &service.source {
                        Source::Borrowed(source) => append(source, ranges, frame),
                        #[cfg(all(target_os = "linux", feature = "rdma"))]
                        Source::Managed(_) => Err(source_unavailable()),
                    }
                    .map(|bytes| (bytes, permit));
                    let _ = reply.send(result);
                }
            }
        }
    }
}

/// Fill the already-reserved frame while the source owner is active.
fn append(
    source: &ReadSource<'_>,
    mut ranges: RangeCursor,
    mut into: BytesMut,
) -> Result<BytesMut> {
    while let Some((offset, len)) = ranges.next_span(u64::MAX) {
        source.for_each_slice(offset, len, |slice| into.extend_from_slice(slice))?;
    }
    Ok(into)
}

/// A background handler can enqueue work, but cannot access the borrowed source.
#[derive(Clone, Debug)]
pub(crate) struct ReadSourceSender {
    requests: mpsc::Sender<SourceRequest>,
    // The daemon can forward a probe straight to the borrowing SDK. A
    // retry can reuse this route, but never the attempt's mailbox.
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    managed: Option<Weak<Attachments>>,
    /// Logical length of the source, which its borrow keeps fixed.
    source_len: u64,
}

/// The borrowed source of one request attempt together with its mailbox.
/// Only the original request future drives it, so source requests are answered
/// exactly while that future is polled with its borrow.
pub(crate) struct ReadSourceService<'a> {
    source: Source<'a>,
    requests: mpsc::Receiver<SourceRequest>,
    #[cfg(feature = "rdma")]
    admission: Option<SourceAdmission>,
}

/// Opens the route to `source` for one request attempt.
pub(crate) fn serve_read_source<'a>(
    source: &'a ReadSource<'a>,
) -> (ReadSourceSender, ReadSourceService<'a>) {
    serve_source(Source::Borrowed(source), source.layout().total())
}

/// Device admission stays with the network request. The original borrowing
/// future in the client must still answer every validation and key refresh.
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub(crate) fn serve_managed_source(
    attachments: Arc<Attachments>,
    source_len: u64,
) -> (ReadSourceSender, ReadSourceService<'static>) {
    serve_source(Source::Managed(attachments), source_len)
}

fn serve_source(source: Source<'_>, source_len: u64) -> (ReadSourceSender, ReadSourceService<'_>) {
    let (sender, requests) = mpsc::channel(SOURCE_REQUEST_CAPACITY);
    (
        ReadSourceSender {
            requests: sender,
            #[cfg(all(target_os = "linux", feature = "rdma"))]
            managed: match &source {
                Source::Borrowed(_) => None,
                Source::Managed(route) => Some(Arc::downgrade(route)),
            },
            source_len,
        },
        ReadSourceService {
            source,
            requests,
            #[cfg(feature = "rdma")]
            admission: None,
        },
    )
}

fn source_unavailable() -> Error {
    Error::new(
        ErrorKind::Timeout,
        "read source request expired or its owner stopped polling".into(),
    )
}

impl ReadSourceSender {
    #[cfg(test)]
    pub(crate) fn is_closed(&self) -> bool {
        self.requests.is_closed()
    }

    /// Re-export the live borrow for a different session path. This reply
    /// authorizes no use of READ results: validation still follows completion.
    #[cfg(feature = "rdma")]
    pub(crate) async fn regions(
        &self,
        device: usize,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<Vec<RemoteBufferInfo>> {
        loop {
            let (reply, response) = oneshot::channel();
            let export = self
                .request(
                    SourceRequest::Regions {
                        device,
                        port: port.clone(),
                        deadline,
                        read_timeout_limited,
                        reply,
                    },
                    response,
                    deadline,
                )
                .await??;
            if Instant::now() >= deadline {
                return Err(source_unavailable());
            }
            match export {
                RegionExport::Ready(regions) => return Ok(regions),
                #[cfg(target_os = "linux")]
                RegionExport::Forward(route) => {
                    return self
                        .forward(deadline, route.regions(device, deadline))
                        .await;
                }
                // Keep the source free to answer other probes or finish its
                // business call. Only a fresh poll after admission exports keys.
                RegionExport::Wait(wait) => tokio::select! {
                    () = self.requests.closed() => return Err(source_unavailable()),
                    result = wait.wait(port, deadline, read_timeout_limited) => result?,
                },
            }
        }
    }

    /// A fresh reply validates only READs completed before this probe was sent.
    pub(crate) async fn validate(&self, deadline: Instant) -> Result<()> {
        #[cfg(all(target_os = "linux", feature = "rdma"))]
        if let Some(route) = &self.managed {
            let route = route.upgrade().ok_or_else(source_unavailable)?;
            return self.forward(deadline, route.validate(deadline)).await;
        }
        let (reply, response) = oneshot::channel();
        self.request(
            SourceRequest::Validate { deadline, reply },
            response,
            deadline,
        )
        .await
    }

    /// Wait outside the daemon mailbox so another reverse operation can make
    /// progress. A retry or a completed call closes this attempt's mailbox.
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    async fn forward<T>(
        &self,
        deadline: Instant,
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        if Instant::now() >= deadline {
            return Err(source_unavailable());
        }
        tokio::select! {
            biased;
            () = self.requests.closed() => Err(source_unavailable()),
            result = timeout_at(deadline.into(), request) => match result {
                Ok(result) if !self.requests.is_closed() && Instant::now() < deadline => result,
                _ => Err(source_unavailable()),
            }
        }
    }

    /// Logical length of the source space. Lets a handler reject a batch
    /// before it asks the owner for any byte.
    pub(crate) fn source_len(&self) -> u64 {
        self.source_len
    }

    /// Copies a checked piece while the owner is actively polling its source.
    /// Queued requests hold a weak handle to the budgeted frame.
    pub(crate) async fn gather_reserved(
        &self,
        ranges: RangeCursor,
        into: BytesMut,
        deadline: Instant,
        permit: OwnedSemaphorePermit,
    ) -> Result<ReservedFrame> {
        if ranges.remaining() > MAX_GATHER_BYTES {
            return Err(Error::new(
                ErrorKind::InvalidCopyOp,
                format!("inline read piece exceeds the {MAX_GATHER_BYTES} bytes of a data frame"),
            ));
        }
        let size = usize::try_from(ranges.remaining()).expect("one bounded data frame");
        let mut frame = BytesMut::with_capacity(into.len() + size);
        frame.extend_from_slice(&into);
        let work = Arc::new(GatherWork {
            frame: Mutex::new(Some((frame, permit))),
        });
        let (reply, response) = oneshot::channel();
        self.request(
            SourceRequest::Gather {
                deadline,
                ranges,
                work: Arc::downgrade(&work),
                reply,
            },
            response,
            deadline,
        )
        .await?
    }

    #[cfg(test)]
    pub(crate) async fn gather(
        &self,
        ranges: RangeCursor,
        into: BytesMut,
        deadline: Instant,
    ) -> Result<BytesMut> {
        let capacity = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = capacity.try_acquire_owned().unwrap();
        let (bytes, _) = self.gather_reserved(ranges, into, deadline, permit).await?;
        Ok(bytes)
    }

    async fn request<T>(
        &self,
        request: SourceRequest,
        response: oneshot::Receiver<T>,
        deadline: Instant,
    ) -> Result<T> {
        if Instant::now() >= deadline {
            return Err(source_unavailable());
        }
        timeout_at(deadline.into(), async {
            self.requests
                .send(request)
                .await
                .map_err(|_| source_unavailable())?;
            response.await.map_err(|_| source_unavailable())
        })
        .await
        .map_err(|_| source_unavailable())?
    }
}

impl ReadSourceService<'_> {
    #[cfg(feature = "rdma")]
    pub(crate) fn set_admission(
        &mut self,
        ports: &SendReservations,
        bytes: u64,
        guard: Option<&SourceGuard>,
    ) {
        self.admission = Some(SourceAdmission::new(ports, bytes, guard));
    }

    #[cfg(feature = "rdma")]
    fn export_regions(
        &mut self,
        device: usize,
        port: Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<RegionExport> {
        let admission = self
            .admission
            .as_mut()
            .ok_or_else(|| Error::kind(ErrorKind::InvalidArgument))?;
        if let Some(wait) = admission.reserve(&port, deadline, read_timeout_limited)? {
            return Ok(RegionExport::Wait(wait));
        }
        if Instant::now() >= deadline {
            return Err(source_unavailable());
        }
        let source = match &self.source {
            Source::Borrowed(source) => source,
            #[cfg(target_os = "linux")]
            Source::Managed(route) => return Ok(RegionExport::Forward(route.clone())),
        };
        let buffers = source.buffers();
        let mut regions = Vec::with_capacity(buffers.len());
        for buffer in buffers {
            let region = buffer
                .remote_buffer_info(device)
                .map_err(|error| Error::new(ErrorKind::InvalidArgument, error.to_string()))?;
            regions.push(region);
        }
        Ok(RegionExport::Ready(regions))
    }

    /// Drives both the business operation and source requests without allowing
    /// references to escape into independently running tasks. The same service
    /// may cover successive send and response phases of one immutable source.
    pub(crate) async fn drive<F: Future>(&mut self, future: F) -> F::Output {
        tokio::pin!(future);
        loop {
            // Poll business completion first, and yield between bounded batches
            // so a busy source mailbox cannot monopolize the executor.
            for _ in 0..SOURCE_REQUEST_CAPACITY {
                tokio::select! {
                    biased;
                    output = &mut future => return output,
                    request = self.requests.recv() => match request {
                        Some(request) => request.handle(self),
                        None => return future.await,
                    },
                }
            }
            tokio::task::yield_now().await;
        }
    }

    /// Awaits `future`, answering source requests if the attempt has a source.
    pub(crate) async fn drive_optional<F: Future>(
        service: Option<&mut Self>,
        future: Pin<&mut F>,
    ) -> F::Output {
        match service {
            Some(service) => service.drive(future).await,
            None => future.await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::{pending, ready},
        pin::pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
        time::Duration,
    };

    use crate::{Buffer, BufferPool};

    use super::*;

    fn buffers() -> Vec<Buffer> {
        let pool = BufferPool::new(Vec::new());
        [b"abcd", b"efgh"]
            .into_iter()
            .map(|bytes| {
                let mut buffer = pool.allocate(bytes.len()).unwrap();
                buffer.set_len(bytes.len());
                buffer.copy_from_slice(bytes);
                buffer
            })
            .collect()
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(1)
    }

    #[cfg(feature = "rdma")]
    fn test_port(number: u8) -> Arc<RdmaBandwidthLimiter> {
        Arc::new(RdmaBandwidthLimiter::new(
            "test".into(),
            number,
            1,
            Duration::from_secs(3000),
            Duration::from_secs(1200),
        ))
    }

    #[cfg(feature = "rdma")]
    fn serve_write(
        service: &mut ReadSourceService<'_>,
        port: &Arc<RdmaBandwidthLimiter>,
        ports: &SendReservations,
        bytes: u64,
    ) -> SourceGuard {
        let slot = port
            .source_slots
            .remote_writes
            .clone()
            .try_acquire_owned()
            .unwrap();
        let guard = SourceGuard::remote_write(slot, ports, bytes);
        service.set_admission(ports, bytes, Some(&guard));
        guard
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn remote_write_waits_for_one_replacement_slot_without_blocking_validation() {
        let initial = test_port(1);
        let replacement = test_port(2);
        let first = &initial.source_slots.remote_writes;
        let second = &replacement.source_slots.remote_writes;
        let source = ReadSource::new(&[]);
        let (sender, mut service) = serve_read_source(&source);
        // The port has room for exactly one charge within the deadline.
        let guard = serve_write(&mut service, &initial, &SendReservations::default(), 3000);
        let busy = second.try_acquire().unwrap();

        // Both refreshes share a single permit even when they race for the
        // last slot. Neither may block the owner from validating other reads.
        let mut exports = Box::pin(async {
            tokio::try_join!(
                sender.regions(0, &replacement, deadline(), false),
                sender.regions(0, &replacement, deadline(), false),
            )
        });
        service
            .drive(async {
                assert!(
                    tokio::time::timeout(Duration::from_millis(20), &mut exports)
                        .await
                        .is_err()
                );
                sender.validate(deadline()).await.unwrap();
                drop(busy);
                let (a, b) = exports.await.unwrap();
                assert!(a.is_empty() && b.is_empty());
            })
            .await;
        assert_eq!(first.available_permits(), 0);
        assert_eq!(second.available_permits(), 0);
        drop(guard);
        assert_eq!(first.available_permits(), 1);
        assert_eq!(second.available_permits(), 1);
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn remote_write_waits_until_the_refresh_deadline_without_charging_a_busy_port() {
        let initial = test_port(1);
        let replacement = test_port(2);
        let source = ReadSource::new(&[]);
        let (sender, mut service) = serve_read_source(&source);
        let _guard = serve_write(&mut service, &initial, &SendReservations::default(), 3000);
        let busy = replacement
            .source_slots
            .remote_writes
            .try_acquire()
            .unwrap();
        let limit = Instant::now() + Duration::from_millis(25);
        let err = service
            .drive(sender.regions(0, &replacement, limit, false))
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Timeout);
        assert!(Instant::now() >= limit);
        drop(busy);
        assert_eq!(
            replacement.source_slots.remote_writes.available_permits(),
            1
        );
        assert_eq!(
            replacement.reserve_send_delay(3000, deadline()).unwrap(),
            Duration::ZERO
        );
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn remote_write_cleanup_interrupts_queued_slot_and_bandwidth_waits() {
        let initial = test_port(1);
        let full = test_port(2);
        let slow = test_port(3);
        let source = ReadSource::new(&[]);
        let (sender, mut service) = serve_read_source(&source);
        let guard = serve_write(&mut service, &initial, &SendReservations::default(), 8);
        let busy = full.source_slots.remote_writes.try_acquire().unwrap();
        let limit = Instant::now() + Duration::from_secs(30);
        slow.reserve_send_delay(3000, limit).unwrap();
        let mut slot = Box::pin(sender.regions(0, &full, limit, false));
        let mut bandwidth = Box::pin(sender.regions(0, &slow, limit, false));
        assert!(futures_util::poll!(&mut slot).is_pending());
        assert!(futures_util::poll!(&mut bandwidth).is_pending());
        for _ in 0..2 {
            service.requests.try_recv().unwrap().handle(&mut service);
        }
        assert!(futures_util::poll!(&mut slot).is_pending());
        assert!(futures_util::poll!(&mut bandwidth).is_pending());
        assert_eq!(slow.source_slots.remote_writes.available_permits(), 0);
        // Keep the mailbox open, as with a forgotten borrowing future.
        drop(guard);
        for wait in [slot, bandwidth] {
            let err = tokio::time::timeout(Duration::from_secs(1), wait)
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::Timeout);
        }
        drop(busy);
        for port in [initial, full, slow] {
            assert_eq!(port.source_slots.remote_writes.available_permits(), 1);
        }
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn remote_write_releases_all_exposed_nics_on_expiry_even_if_source_stops_polling() {
        let initial = test_port(1);
        let other_port = Arc::new(RdmaBandwidthLimiter::for_device(
            "test".into(),
            2,
            0,
            Duration::ZERO,
            Duration::ZERO,
            initial.source_slots.clone(),
        ));
        let replacement = test_port(1);
        let waiter = crate::Waiter::default();
        let source = ReadSource::new(&[]);
        let (sender, mut service) = serve_read_source(&source);
        let guard = serve_write(&mut service, &initial, &SendReservations::default(), 8);
        let expires = deadline();
        let (id, _receiver) = waiter.alloc_until(
            expires,
            crate::task::MemoryRoutes {
                read_source: Some(sender),
                source_guard: Some(guard),
                ..Default::default()
            },
        );
        waiter.bind_connection(id, 7);
        assert!(waiter.validation_source(id, 7, None).is_none());
        let admission = service.admission.as_mut().unwrap();
        for port in [&other_port, &replacement, &initial, &replacement] {
            assert!(
                admission
                    .reserve(port, deadline(), false)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(initial.source_slots.remote_writes.available_permits(), 0);
        assert_eq!(
            replacement.source_slots.remote_writes.available_permits(),
            0
        );
        waiter.expire(expires);
        assert_eq!(
            admission
                .reserve(&replacement, deadline(), false)
                .unwrap_err()
                .kind,
            ErrorKind::Timeout
        );
        assert_eq!(initial.source_slots.remote_writes.available_permits(), 1);
        assert_eq!(
            replacement.source_slots.remote_writes.available_permits(),
            1
        );
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn missing_registration_on_a_replacement_device_is_invalid_argument() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, mut service) = serve_read_source(&source);
        service.set_admission(&SendReservations::default(), sender.source_len(), None);
        let error = service
            .drive(sender.regions(1, &test_port(2), deadline(), false))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert_eq!(
            error.msg,
            buffers[0].remote_buffer_info(1).unwrap_err().to_string()
        );
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn concurrent_and_cancelled_exports_share_the_partial_write_charge_on_each_port() {
        let pool = BufferPool::new(Vec::new());
        let mut buffer = pool.allocate(16_384).unwrap();
        buffer.set_len(16_384);
        let buffers = [buffer];
        let source = ReadSource::new(&buffers);
        let (sender, mut service) = serve_read_source(&source);
        let initial = test_port(1);
        let replacement = test_port(2);
        let deadline = Instant::now() + Duration::from_secs(4000);
        // Only 1,024 of the 16,384 advertised bytes are in the write plan.
        let mut ports = SendReservations::default();
        ports.reserve(&initial, 1024, Some(deadline)).unwrap();
        let guard = serve_write(&mut service, &initial, &ports, 1024);
        // A transfer on the replacement port already filled its burst allowance.
        // Charging 1,024 bytes can wait within its 1,200-second admission limit.
        // Charging the entire attachment, or charging twice, exceeds that limit.
        replacement.reserve_send_delay(3001, deadline).unwrap();
        let mut first = Box::pin(sender.regions(0, &replacement, deadline, false));
        let mut second = Box::pin(sender.regions(0, &replacement, deadline, false));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        for _ in 0..2 {
            service.requests.try_recv().unwrap().handle(&mut service);
        }
        assert!(futures_util::poll!(&mut first).is_pending());
        drop(first);
        assert!(futures_util::poll!(&mut second).is_pending());
        // A caller with a shorter deadline cannot use that pending reservation.
        let short = Instant::now() + Duration::from_secs(1);
        let error = service
            .drive(sender.regions(0, &replacement, short, false))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        let error = service
            .drive(sender.regions(0, &replacement, short, true))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::RdmaReadTimeout);
        // One more byte can still be reserved. This checks the port's real
        // debt, independently of the source owner's bookkeeping.
        let delay = replacement.reserve_send_delay(1, deadline).unwrap();
        assert!(delay > Duration::from_secs(900) && delay < Duration::from_secs(1100));
        drop(guard);
        drop(service);
        assert_eq!(initial.source_slots.remote_writes.available_permits(), 1);
        assert_eq!(
            replacement.source_slots.remote_writes.available_permits(),
            1
        );
        assert_eq!(second.await.unwrap_err().kind, ErrorKind::Timeout);
    }

    #[tokio::test]
    async fn forgetting_the_driver_allows_source_reuse_but_no_new_confirmation() {
        let mut buffers = buffers();
        let completed_read = buffers[0].to_vec();
        let sender;
        let completed_probe = {
            let source = ReadSource::new(&buffers);
            let mut service;
            (sender, service) = serve_read_source(&source);
            // The request future owns its service.
            let mut driver = Box::pin(async move { service.drive(pending::<()>()).await });

            // Model a completed READ followed by its own fresh probe.
            let mut probe = Box::pin(sender.validate(deadline()));
            assert!(futures_util::poll!(probe.as_mut()).is_pending());
            assert!(futures_util::poll!(driver.as_mut()).is_pending());

            // Forget skips cleanup and leaves the mailbox open, but Rust
            // permits ending the borrow and changing the buffers afterward.
            std::mem::forget(driver);
            probe
        };
        buffers[0].fill(b'x');
        assert_eq!(completed_read, b"abcd");
        completed_probe.await.unwrap();

        let error = sender
            .validate(Instant::now() + Duration::from_millis(10))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        #[cfg(feature = "rdma")]
        {
            // A sibling QP cannot obtain new keys through a forgotten owner.
            let error = sender
                .regions(
                    0,
                    &test_port(0),
                    Instant::now() + Duration::from_millis(10),
                    false,
                )
                .await
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::Timeout);
        }
        assert!(!sender.requests.is_closed());
    }

    #[tokio::test]
    async fn gather_appends_owned_bytes_and_checks_ranges_first() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, mut service) = serve_read_source(&source);
        assert_eq!(sender.source_len(), 8);
        let work = async {
            // The bytes follow whatever the storage already holds.
            let frame = sender
                .gather(
                    RangeCursor::new(vec![(2, 4)], 8).unwrap(),
                    BytesMut::from("head:"),
                    deadline(),
                )
                .await
                .unwrap();
            assert_eq!(&frame[..], b"head:cdef");
            // Source ranges may overlap; the storage gets each operation's bytes.
            let frame = sender
                .gather(
                    RangeCursor::new(vec![(0, 4), (0, 4)], 8).unwrap(),
                    BytesMut::new(),
                    deadline(),
                )
                .await
                .unwrap();
            assert_eq!(&frame[..], b"abcdabcd");
            // Even a piece prepared for a larger space is checked against
            // the actual borrowed buffers before it can return bytes.
            let piece = RangeCursor::new(vec![(0, 4), (8, 1)], 9).unwrap();
            let error = sender
                .gather(piece, BytesMut::new(), deadline())
                .await
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::InvalidCopyOp);
        };
        service.drive(work).await;
    }

    #[tokio::test]
    async fn only_an_active_copy_or_its_result_keeps_reserved_bytes_after_cancellation() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, mut service) = serve_read_source(&source);
        let capacity = Arc::new(tokio::sync::Semaphore::new(4));

        for poll_source in [false, true] {
            let held = capacity.clone().try_acquire_many_owned(4).unwrap();
            let mut copying = Box::pin(sender.gather_reserved(
                RangeCursor::new(vec![(0, 4)], 8).unwrap(),
                BytesMut::new(),
                deadline(),
                held,
            ));
            assert!(futures_util::poll!(copying.as_mut()).is_pending());
            if poll_source {
                service.requests.try_recv().unwrap().handle(&mut service);
            }
            assert_eq!(capacity.available_permits(), 0);
            drop(copying);
            assert_eq!(capacity.available_permits(), 4);
            if !poll_source {
                service.requests.try_recv().unwrap().handle(&mut service);
            }
        }

        let held = capacity.clone().try_acquire_many_owned(4).unwrap();
        let mut copying = Box::pin(sender.gather_reserved(
            RangeCursor::new(vec![(0, 4)], 8).unwrap(),
            BytesMut::new(),
            deadline(),
            held,
        ));
        assert!(futures_util::poll!(copying.as_mut()).is_pending());
        let SourceRequest::Gather { work, .. } = service.requests.try_recv().unwrap() else {
            panic!("expected gather request")
        };
        let frame = work
            .upgrade()
            .unwrap()
            .frame
            .lock()
            .unwrap()
            .take()
            .unwrap();
        drop(copying);
        assert_eq!(capacity.available_permits(), 0);
        drop(frame);
        assert_eq!(capacity.available_permits(), 4);
    }

    #[tokio::test]
    async fn oversized_gather_work_is_rejected_before_reaching_the_owner() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, service) = serve_read_source(&source);
        // Nobody drives the service: every rejection precedes the mailbox.
        let ranges =
            RangeCursor::new(vec![(0, MAX_GATHER_BYTES), (0, 1)], MAX_GATHER_BYTES).unwrap();
        let result = sender.gather(ranges, BytesMut::new(), deadline()).await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidCopyOp);
        assert_eq!(service.requests.len(), 0);
    }

    #[tokio::test]
    async fn business_completion_stops_confirmation_until_the_next_phase() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, mut service) = serve_read_source(&source);
        let mut probe = Box::pin(sender.validate(deadline()));
        assert!(futures_util::poll!(probe.as_mut()).is_pending());

        assert_eq!(service.drive(ready(17)).await, 17);
        assert!(futures_util::poll!(probe.as_mut()).is_pending());

        // A send phase may end while a probe waits for the response phase.
        service.drive(probe).await.unwrap();
    }

    #[tokio::test]
    async fn dropping_the_service_fails_queued_and_new_requests() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, service) = serve_read_source(&source);
        let mut queued = Box::pin(sender.validate(deadline()));
        assert!(futures_util::poll!(queued.as_mut()).is_pending());
        drop(service);
        assert_eq!(queued.await.unwrap_err().kind, ErrorKind::Timeout);
        assert_eq!(
            sender.validate(deadline()).await.unwrap_err().kind,
            ErrorKind::Timeout
        );
        assert_eq!(
            sender
                .gather(RangeCursor::default(), BytesMut::new(), deadline())
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Timeout
        );
    }

    #[cfg(all(target_os = "linux", feature = "rdma"))]
    #[tokio::test]
    async fn forwarded_probes_require_a_live_attempt_and_a_fresh_borrower_reply() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        // Model IPC with a second mailbox driven only by the SDK owner.
        let (sdk, mut owner) = serve_read_source(&source);
        let (attempt, guard) = serve_read_source(&source);
        let by = deadline();
        let mut first = Box::pin(attempt.forward(by, sdk.validate(by)));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert_eq!(owner.requests.len(), 1);
        owner.drive(first).await.unwrap();

        // A new probe cannot use the previous confirmation. Even if the
        // SDK has just replied, retiring this attempt wins the race.
        let mut second = Box::pin(attempt.forward(by, sdk.validate(by)));
        assert!(futures_util::poll!(&mut second).is_pending());
        owner.requests.try_recv().unwrap().handle(&mut owner);
        drop(guard);
        assert_eq!(second.await.unwrap_err().kind, ErrorKind::Timeout);

        let (retry, _guard) = serve_read_source(&source);
        for (sender, end) in [(&attempt, by), (&retry, Instant::now())] {
            let error = sender.forward(end, sdk.validate(by)).await.unwrap_err();
            assert_eq!(error.kind, ErrorKind::Timeout);
            assert!(owner.requests.is_empty());
        }
        owner
            .drive(retry.forward(by, sdk.validate(by)))
            .await
            .unwrap();
    }

    #[cfg(all(target_os = "linux", feature = "rdma"))]
    #[tokio::test]
    async fn a_forwarded_reply_cannot_outlive_its_attempt_during_the_final_poll() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (attempt, guard) = serve_read_source(&source);
        // Closure races after the select's first check but before the
        // reply future returns success in the very same poll.
        let reply = async move {
            drop(guard);
            Ok(())
        };
        let error = attempt.forward(deadline(), reply).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
    }

    #[tokio::test]
    async fn queue_admission_and_unpolled_replies_share_the_deadline() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, service) = serve_read_source(&source);
        let mut queued = Vec::new();
        for _ in 0..SOURCE_REQUEST_CAPACITY {
            let mut probe = Box::pin(sender.validate(deadline()));
            assert!(futures_util::poll!(probe.as_mut()).is_pending());
            queued.push(probe);
        }
        assert_eq!(service.requests.len(), SOURCE_REQUEST_CAPACITY);
        assert_eq!(
            sender
                .validate(Instant::now() + Duration::from_millis(10))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Timeout
        );
        assert_eq!(service.requests.len(), SOURCE_REQUEST_CAPACITY);
    }

    #[tokio::test]
    async fn expired_queued_work_cannot_be_answered_when_polling_resumes() {
        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        let (sender, mut service) = serve_read_source(&source);
        let expired = Instant::now();
        let (validate_reply, validate_response) = oneshot::channel();
        let (inline_reply, inline_response) = oneshot::channel();
        sender
            .requests
            .try_send(SourceRequest::Validate {
                deadline: expired,
                reply: validate_reply,
            })
            .unwrap();
        sender
            .requests
            .try_send(SourceRequest::Gather {
                work: Weak::new(),
                deadline: expired,
                ranges: RangeCursor::new(vec![(0, 4)], 8).unwrap(),
                reply: inline_reply,
            })
            .unwrap();
        service
            .drive(async {
                assert!(validate_response.await.is_err());
                assert!(inline_response.await.is_err());
            })
            .await;
    }

    #[tokio::test]
    async fn an_idle_or_closed_mailbox_does_not_spin_or_wake_itself() {
        struct WakeCount(AtomicUsize);
        impl Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let buffers = buffers();
        let source = ReadSource::new(&buffers);
        for closed in [false, true] {
            let (sender, mut service) = serve_read_source(&source);
            let sender = (!closed).then_some(sender);
            let wake_count = Arc::new(WakeCount(AtomicUsize::new(0)));
            let waker = Waker::from(wake_count.clone());
            let mut driver = pin!(service.drive(pending::<()>()));
            assert!(matches!(
                driver.as_mut().poll(&mut Context::from_waker(&waker)),
                Poll::Pending
            ));
            assert_eq!(wake_count.0.load(Ordering::Relaxed), 0);
            drop(sender);
        }
    }
}
