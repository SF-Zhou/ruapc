//! A fixed set of Tokio tasks drives all daemon-side lanes. A worker owns
//! both the FIFO reader and its suspended submissions, so a handoff and
//! the next Cancel can never execute concurrently.
use std::{
    future::poll_fn,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::ready,
    time::{Duration, Instant},
};

use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use super::{Attachments, Peer, serve_lane, submit::Operation};
use crate::{
    Context, Error, ErrorKind, Result,
    managed::{
        Permit,
        protocol::{MAX_CALLS, invalid, request_slots},
        stream::Stream,
        watchdog::daemon as watchdog,
    },
};

pub(super) fn worker_count(
    requested: usize,
    lanes: usize,
    threads: usize,
    qps: u32,
) -> Result<usize> {
    match requested {
        // Allow independent SDKs to share a QP without serializing all
        // of their submissions on a single worker. No worker owns a QP.
        0 => Ok(lanes
            .min(threads)
            .min(qps.saturating_mul(2) as usize)
            .max(1)),
        n @ 1..=64 => Ok(n),
        _ => Err(invalid("rdma_manager_workers must be between 0 and 64")),
    }
}

pub(super) struct Workers {
    workers: Vec<Worker>,
    next: AtomicUsize,
}

impl Workers {
    pub(super) fn start(count: usize, tasks: &mut JoinSet<Result<()>>) -> Self {
        let errors = Arc::new(Semaphore::new(MAX_CALLS));
        let workers = (0..count)
            .map(|_| {
                let (tx, rx) = mpsc::unbounded_channel();
                tasks.spawn(drive(rx));
                Worker {
                    tx,
                    errors: errors.clone(),
                }
            })
            .collect();
        Self {
            workers,
            next: AtomicUsize::new(0),
        }
    }

    // Probe all workers once per round across the entire daemon. An idle
    // worker wakes through its normal inbox. A blocked network request or
    // an SDK with a full return ring can park without delaying the probe.
    pub(super) fn watchdog(
        &self,
        timeout_ms: u32,
        tasks: &mut JoinSet<Result<()>>,
    ) -> Option<watchdog::Heartbeats> {
        if timeout_ms == 0 {
            return None;
        }
        let workers = self.workers.clone();
        let (beats, ticks) = watch::channel(None);
        tasks.spawn(async move {
            let timeout = Duration::from_millis(timeout_ms.into());
            let period = timeout / 3;
            let mut pending = Vec::with_capacity(workers.len());
            loop {
                // One common deadline keeps the bound independent of worker count.
                let by = tokio::time::Instant::now() + (timeout - period);
                for worker in &workers {
                    let (tx, rx) = oneshot::channel();
                    worker.enqueue(Work::Heartbeat(tx))?;
                    pending.push(rx);
                }
                for (index, rx) in pending.drain(..).enumerate() {
                    tokio::time::timeout_at(by, rx)
                        .await
                        .map_err(|_| {
                            Error::new(
                                ErrorKind::Timeout,
                                format!(
                                    "ruapcd watchdog timed out waiting for data worker {index}"
                                ),
                            )
                        })?
                        .map_err(|_| ErrorKind::ConnectionClosed)?;
                }
                beats.send_replace(Some(Instant::now()));
                tokio::time::sleep(period).await;
            }
        });
        Some(watchdog::Heartbeats { timeout_ms, ticks })
    }

    pub(super) fn len(&self) -> usize {
        self.workers.len()
    }

    // A quiet SDK uses lane zero. Rotate that lane even when the lane
    // count happens to be an exact multiple of the number of workers.
    pub(super) fn assign(&self, lanes: usize) -> Vec<Worker> {
        let first = self.next.fetch_add(1, Ordering::Relaxed) % self.len();
        (first..first + lanes)
            .map(|i| self.workers[i % self.workers.len()].clone())
            .collect()
    }
}

#[derive(Clone)]
pub(super) struct Worker {
    // Registration is once per negotiated lane. Every queued operation
    // already holds admission, including a separate reserve for errors.
    // The ring reader and network dispatch must never await this queue.
    tx: mpsc::UnboundedSender<Work>,
    errors: Arc<Semaphore>,
}

use super::reply::CallbackBody;

enum Work {
    Heartbeat(oneshot::Sender<()>),
    Lane {
        peer: Arc<Peer>,
        base: Context,
        stream: Stream,
        start: u64,
        // A closing State can still own lanes queued behind other work.
        client: Arc<OwnedSemaphorePermit>,
    },
    Forward {
        call: Pending,
        base: Context,
        operation: Operation,
        slot: Permit,
    },
    Callback {
        route: Arc<Attachments>,
        ctx: Context,
        payload: CallbackBody,
        slot: Permit,
    },
    Reject {
        ctx: Context,
        error: Error,
        reserve: OwnedSemaphorePermit,
    },
}

// Register before another control can be decoded, even if this operation
// has not yet been polled. Dropping the inbox also rolls back the entry.
struct Pending {
    peer: Arc<Peer>,
    id: u64,
    cancel: CancellationToken,
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.peer.calls.remove(&self.id);
    }
}

impl Worker {
    #[cfg(test)]
    pub(super) fn test() -> Self {
        let (tx, inbox) = mpsc::unbounded_channel();
        tokio::spawn(drive(inbox));
        Self {
            tx,
            errors: Arc::new(Semaphore::new(MAX_CALLS)),
        }
    }

    fn enqueue(&self, work: Work) -> Result<()> {
        self.tx
            .send(work)
            .map_err(|_| ErrorKind::ConnectionClosed.into())
    }

    pub(super) fn callback(&self, route: Arc<Attachments>, ctx: Context, payload: CallbackBody) {
        match route.peer.slots.progress(request_slots(payload.len())) {
            Ok(slot) => {
                let _ = self.enqueue(Work::Callback {
                    route,
                    ctx,
                    payload,
                    slot,
                });
            }
            Err(error) => self.reject(ctx, error),
        }
    }

    // A blocked error response must not retain a receive buffer, the
    // SDK's arenas or any of the regular admission budget.
    fn reject(&self, ctx: Context, error: Error) {
        if ctx.is_expired() {
            return;
        }
        let Ok(reserve) = self.errors.clone().try_acquire_owned() else {
            tracing::warn!("ruapcd callback rejection backlog full");
            return;
        };
        let _ = self.enqueue(Work::Reject {
            ctx,
            error,
            reserve,
        });
    }
}

impl Peer {
    pub(super) fn register(
        self: &Arc<Self>,
        base: Context,
        stream: Stream,
        start: u64,
        client: Arc<OwnedSemaphorePermit>,
    ) -> Result<()> {
        self.worker.enqueue(Work::Lane {
            peer: self.clone(),
            base,
            stream,
            start,
            client,
        })
    }

    pub(super) fn forward(
        self: &Arc<Self>,
        base: &Context,
        id: u64,
        operation: Operation,
        slot: Permit,
    ) -> Result<()> {
        #[cfg(feature = "metrics")]
        {
            self.metrics.forwarded();
            if let Some(traffic) = self.traffic.get() {
                traffic.accepted.increment(1);
            }
        }
        let cancel = self.stop.child_token();
        match self.calls.entry(id) {
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(cancel.clone());
            }
            dashmap::mapref::entry::Entry::Occupied(_) => {
                return Err(invalid("duplicate local request"));
            }
        }
        let call = Pending {
            peer: self.clone(),
            id,
            cancel,
        };
        self.worker.enqueue(Work::Forward {
            call,
            base: base.clone(),
            operation,
            slot,
        })
    }
}

impl Work {
    async fn run(self) {
        match self {
            Self::Heartbeat(ack) => {
                let _ = ack.send(());
            }
            Self::Lane {
                peer,
                base,
                stream,
                start,
                client: _client,
            } => {
                if let Err(error) = serve_lane(peer, base, stream, start).await {
                    tracing::debug!(%error, "ruapcd lane closed");
                }
            }
            Self::Forward {
                call,
                base,
                operation,
                slot,
            } => {
                tokio::select! {
                    biased;
                    () = call.cancel.cancelled() => {},
                    () = Box::pin(call.peer.execute(&base, call.id, operation, slot)) => {},
                }
            }
            Self::Callback {
                route,
                ctx,
                payload,
                slot,
            } => {
                let result = Box::pin(route.reverse(&ctx, payload)).await;
                drop(slot);
                if let Err(error) = result {
                    route.peer.worker.reject(ctx, error.for_failed_reply());
                } else {
                    ctx.finish_callback();
                }
            }
            Self::Reject {
                mut ctx,
                error,
                reserve,
            } => {
                Box::pin(ctx.send_err_rsp(error)).await;
                drop(reserve);
            }
        }
    }

    async fn isolated(self) {
        let stop = match &self {
            Self::Lane { peer, .. } => Some(peer.stop.clone()),
            Self::Forward { call, .. } => Some(call.peer.stop.clone()),
            Self::Callback { route, .. } => Some(route.peer.stop.clone()),
            Self::Reject { .. } | Self::Heartbeat(_) => None,
        };
        // One poll of the ready queue can visit many children that all
        // return Pending. Charge their polls too, including empty spins.
        let work = AssertUnwindSafe(self.run()).catch_unwind();
        tokio::pin!(work);
        let result = poll_fn(|cx| {
            ready!(tokio::task::coop::poll_proceed(cx)).made_progress();
            work.as_mut().poll(cx)
        })
        .await;
        if result.is_err() {
            tracing::error!("ruapcd operation panicked");
            if let Some(stop) = stop {
                stop.cancel();
            }
        }
    }
}

async fn drive(mut inbox: mpsc::UnboundedReceiver<Work>) -> Result<()> {
    // The ready queue coalesces each child's wakes. Idle readers, blocked
    // writes and suspended calls are not scanned. A hot reader yields after
    // one bounded batch, so other lanes and callbacks get their turn.
    let mut ready = FuturesUnordered::new();
    loop {
        for _ in 0..32 {
            tokio::select! {
                work = inbox.recv() => {
                    let work = work.ok_or(ErrorKind::ConnectionClosed)?;
                    ready.push(work.isolated());
                }
                _ = ready.next(), if !ready.is_empty() => {}
            }
        }
        // A backlog of immediately completing commands must not starve
        // the socket driver, deadline timers or unrelated runtime tasks.
        tokio::task::yield_now().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SocketPoolConfig,
        managed::{admission::Admission, protocol::Control, stream::test_sender},
    };
    use bytes::Bytes;
    use ruapc_bufpool::managed::ArenaServer;

    #[tokio::test]
    async fn heartbeat_requires_progress_from_every_worker() {
        let mut tasks = JoinSet::new();
        let mut workers = Workers::start(1, &mut tasks);
        assert!(workers.watchdog(0, &mut tasks).is_none());
        assert_eq!(tasks.len(), 1);

        // The first worker drives its regular, otherwise idle inbox. Keep
        // the second alive but stop scheduling it after its first probe.
        let (tx, mut inbox) = mpsc::unbounded_channel();
        workers.workers.push(Worker {
            tx,
            errors: Arc::new(Semaphore::new(MAX_CALLS)),
        });
        let mut ticks = workers.watchdog(600, &mut tasks).unwrap().ticks;
        tokio::time::timeout(Duration::from_secs(3), async {
            let probe = inbox.recv().await.unwrap();
            assert!(!ticks.has_changed().unwrap());
            assert!(ticks.borrow().is_none());
            probe.isolated().await;
            ticks.changed().await.unwrap();
            assert!(ticks.borrow().is_some());
            let _stalled = inbox.recv().await.unwrap();
            let error = tasks.join_next().await.unwrap().unwrap().unwrap_err();
            assert_eq!(error.kind, ErrorKind::Timeout);
            assert!(error.msg.contains("worker 1"));
            assert!(ticks.changed().await.is_err());
        })
        .await
        .expect("the watchdog must fail the daemon when a worker stalls");
        tasks.shutdown().await;
    }

    #[tokio::test]
    async fn placement_stripes_lanes_and_rotates_quiet_clients_without_spawning_more_tasks() {
        assert_eq!(worker_count(0, 1, 8, 4).unwrap(), 1);
        assert_eq!(worker_count(0, 12, 1, 4).unwrap(), 1);
        assert_eq!(worker_count(0, 12, 16, 4).unwrap(), 8);
        assert_eq!(worker_count(0, 12, 16, u32::MAX).unwrap(), 12);
        assert_eq!(worker_count(4, 12, 16, 4).unwrap(), 4);
        assert_eq!(worker_count(64, 1, 1, 1).unwrap(), 64);
        assert!(worker_count(65, 1, 1, 1).is_err());

        let mut tasks = JoinSet::new();
        let workers = Workers::start(3, &mut tasks);
        for sdk in 0..64 {
            let lanes = workers.assign(12);
            for (i, lane) in lanes.iter().enumerate() {
                assert!(lane.tx.same_channel(&workers.workers[(i + sdk) % 3].tx));
            }
        }
        assert_eq!(tasks.len(), 3);
        tasks.shutdown().await;
    }

    #[tokio::test]
    async fn registered_lanes_share_tasks_and_eof_retires_only_the_affected_sdk() {
        let base = Context::create(&SocketPoolConfig {
            rdma: None,
            ..Default::default()
        })
        .unwrap();
        let metrics = tokio::runtime::Handle::current().metrics();
        let initial = metrics.num_alive_tasks();
        let mut tasks = JoinSet::new();
        let workers = Workers::start(2, &mut tasks);
        let read = |peer: &Arc<Peer>, id| {
            peer.receive(
                &base,
                Control::Read {
                    id,
                    token: 0,
                    regions: vec![],
                    ops: vec![],
                },
                Bytes::new(),
            )
            .unwrap();
        };
        let register = |placement: Vec<Worker>| {
            let stop = CancellationToken::new();
            let mut clients = Vec::new();
            let mut lanes = Vec::new();
            for worker in placement {
                let (tx, stream, socket, reader) = test_sender();
                let peer = Peer::new(
                    worker,
                    stop.clone(),
                    tx,
                    ArenaServer::new(vec![]),
                    Admission::default(),
                    crate::managed::daemon::reply::pair().0,
                    #[cfg(feature = "metrics")]
                    base.state.metrics.managed(),
                );
                let id = base.state.waiter.reserve_ids().unwrap();
                let client = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
                peer.register(base.clone(), stream, id, Arc::new(client))
                    .unwrap();
                // An unknown callback READ must finish with NotConnected. Use it
                // as a marker behind registration in the worker inbox.
                read(&peer, id);
                lanes.push(peer);
                clients.push((socket, reader));
            }
            (lanes, clients)
        };
        let (first, mut a) = register(workers.assign(12));
        let (other, _b) = register(workers.assign(12));
        tokio::time::timeout(Duration::from_secs(3), async {
            while first.iter().chain(&other).any(|p| !p.calls.is_empty()) {
                tokio::task::yield_now().await;
            }
            assert_eq!(metrics.num_alive_tasks(), initial + 2);
            drop(a.pop().unwrap());
            while first.iter().any(|p| Arc::strong_count(p) != 1) {
                tokio::task::yield_now().await;
            }
            assert!(first.iter().all(|p| p.stop.is_cancelled()));
            assert!(other.iter().all(|p| !p.stop.is_cancelled()));
        })
        .await
        .unwrap();
        // Shut down before the last operation's first poll. Dropping
        // the inbox must remove its cancellation token and return credit.
        let peer = &other[0];
        read(peer, base.state.waiter.reserve_ids().unwrap());
        assert_eq!(peer.calls.len(), 1);
        assert_eq!(peer.slots.available(), MAX_CALLS - 1);
        tasks.shutdown().await;
        assert!(peer.calls.is_empty());
        assert_eq!(peer.slots.available(), MAX_CALLS);
        assert!(other.iter().all(|p| p.stop.is_cancelled()));
        assert!(other.iter().all(|p| Arc::strong_count(p) == 1));
    }
}
