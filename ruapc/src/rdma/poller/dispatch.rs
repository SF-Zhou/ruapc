//! Dispatch-worker machinery: hands received buffers from the poll
//! threads to a fixed pool of long-lived dispatch worker tasks that walk
//! and parse the frames on tokio worker threads.

use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use bytes::Bytes;
use ruapc_wire::frame::decode_owned_frames;
use tokio::sync::mpsc::error::TryRecvError;

use crate::{Socket, State};

/// One received buffer awaiting dispatch: the connection's shared state,
/// the socket it arrived on and the shared `frame.rs` frames.
type DispatchItem = (Arc<State>, Socket, Bytes);

/// Received buffers dispatched together to amortize queueing and worker wakeups.
pub(super) type DispatchBatch = Vec<DispatchItem>;

/// Flush threshold for a dispatch batch (bounds latency and memory).
pub(super) const MAX_DISPATCH_BATCH: usize = 256;

/// Fall back to spawning when every worker reaches this backlog. This is a
/// routing threshold, not a hard limit: pollers can enqueue concurrently.
const MAX_WORKER_BACKLOG: usize = 32;

/// Bound consecutive nonblocking receives, even on a continuously busy CQ.
const BATCHES_PER_TURN: usize = 8;

/// Bound synchronous polling between yields, independently of the spin window.
const SPINS_PER_YIELD: usize = 64;

/// One worker's mpsc queue and unfinished-batch count, shared by the pollers.
struct DispatchWorker {
    tx: tokio::sync::mpsc::UnboundedSender<DispatchBatch>,
    /// Counts queued batches and the one currently being dispatched.
    /// Concurrent pollers can observe the same idle worker.
    backlog: Arc<std::sync::atomic::AtomicUsize>,
}

/// Hands received buffers to a fixed pool of Tokio tasks for parsing and
/// dispatch, keeping that work off the CQ poll threads.
///
/// Prefer an idle worker. At saturation use the least loaded worker below
/// [`MAX_WORKER_BACKLOG`] or spawn a one-shot task. Queue sends never block.
pub(crate) struct Dispatcher {
    workers: Arc<[DispatchWorker]>,
    /// Start of the poller's fallback scan. Spilling does not change it.
    home: usize,
    /// Assigns clone homes round-robin; homes repeat after `workers.len()`.
    next_home: Arc<std::sync::atomic::AtomicUsize>,
}

impl Clone for Dispatcher {
    fn clone(&self) -> Self {
        Self {
            workers: self.workers.clone(),
            home: self.next_home.fetch_add(1, Ordering::Relaxed) % self.workers.len(),
            next_home: self.next_home.clone(),
        }
    }
}

impl Dispatcher {
    /// Spawns `workers` long-lived dispatch worker tasks. Must be called
    /// from within a tokio runtime. The workers exit once every
    /// `Dispatcher` clone (one per poll thread, plus the owning pool's)
    /// has been dropped.
    ///
    /// After each batch a worker keeps checking its queue for `spin`,
    /// yielding to the runtime between short bursts, before it parks. A parked
    /// worker must be woken from the poll thread, which on many-core hosts
    /// costs a futex wake plus several microseconds of thread wake-up per
    /// direction. While the worker polls with `try_recv`, no receiver waker is
    /// registered, so sends from the poll thread wake nothing. Yielding lets
    /// handlers and callers woken by the batch run on this thread in between.
    pub fn start(workers: u32, spin: Duration) -> Self {
        debug_assert!(workers > 0);
        let workers: Arc<[DispatchWorker]> = (0..workers)
            .map(|_| {
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<DispatchBatch>();
                let backlog = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                tokio::spawn(run_worker(rx, backlog.clone(), spin));
                DispatchWorker { tx, backlog }
            })
            .collect();
        Self {
            workers,
            home: 0,
            next_home: Arc::new(std::sync::atomic::AtomicUsize::new(1)),
        }
    }

    /// Enqueues the accumulated buffers of one CQ drain for parsing.
    /// Called from the poll threads; never blocks.
    pub(super) fn flush(&mut self, batch: &mut DispatchBatch) {
        if batch.is_empty() {
            return;
        }
        // A serial caller can rotate through several CQs in one session.
        // Keep its wakeups on the same idle worker without parsing frames
        // or directing a mixed batch to any one session.
        let session = match batch.as_slice() {
            [(_, Socket::RDMA(path), _)] => Some(path.session.conn_id),
            _ => None,
        };
        // Keep the next drain from regrowing its batch from zero capacity.
        let capacity = batch.len().next_power_of_two().min(MAX_DISPATCH_BATCH);
        let batch = std::mem::replace(batch, Vec::with_capacity(capacity));

        let Some(worker) = self.next_worker(session) else {
            tokio::spawn(async move { DispatchScratch::default().run(batch) });
            return;
        };
        worker.backlog.fetch_add(1, Ordering::AcqRel);
        if let Err(e) = worker.tx.send(batch) {
            worker.backlog.fetch_sub(1, Ordering::AcqRel);
            tracing::debug!("dispatch worker gone; dropping {} buffer(s)", e.0.len());
        }
    }

    // A batch may contain many RPCs. Avoid queuing behind it when a
    // worker is free. Keep the best fallback in the same pass.
    fn next_worker(&self, session: Option<u64>) -> Option<&DispatchWorker> {
        if let Some(id) = session {
            let preferred = &self.workers[id as usize % self.workers.len()];
            if preferred.backlog.load(Ordering::Acquire) == 0 {
                return Some(preferred);
            }
        }
        let (before, from_home) = self.workers.split_at(self.home);
        let mut best = None;
        let mut lowest = MAX_WORKER_BACKLOG;
        for worker in from_home.iter().chain(before) {
            let pending = worker.backlog.load(Ordering::Acquire);
            if pending == 0 {
                return Some(worker);
            }
            if pending < lowest {
                lowest = pending;
                best = Some(worker);
            }
        }
        best
    }
}

/// One dispatch worker: drains its queue, spinning briefly before parking.
async fn run_worker(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<DispatchBatch>,
    backlog: Arc<std::sync::atomic::AtomicUsize>,
    spin: Duration,
) {
    let mut scratch = DispatchScratch::default();
    let mut spin_until = Instant::now();
    let mut batches = 0;
    loop {
        let batch = match rx.try_recv() {
            Ok(batch) => batch,
            Err(TryRecvError::Disconnected) => return,
            Err(TryRecvError::Empty) if Instant::now() < spin_until => {
                batches = 0;
                // First let this batch's caller or handler run. If still
                // spinning, sample the queue without a scheduler round trip
                // per check. Only try_recv/recv decide delivery or closure.
                tokio::task::yield_now().await;
                if Instant::now() < spin_until {
                    for _ in 0..SPINS_PER_YIELD {
                        if !rx.is_empty() {
                            break;
                        }
                        std::hint::spin_loop();
                    }
                }
                continue;
            }
            Err(TryRecvError::Empty) => {
                batches = 0;
                let Some(batch) = rx.recv().await else { return };
                batch
            }
        };
        scratch.run(batch);
        backlog.fetch_sub(1, Ordering::Release);
        if !spin.is_zero() {
            spin_until = Instant::now() + spin;
        }
        // try_recv bypasses Tokio's cooperative budget. A perpetually
        // nonempty queue can otherwise strand other dispatch workers or
        // freshly woken handlers on this runtime thread for seconds.
        batches += 1;
        if batches == BATCHES_PER_TURN {
            batches = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// Only the dispatcher holds parsed replies. Keep batching outside the
/// CQ poller and flush before returning to the runtime.
#[derive(Default)]
struct DispatchScratch {
    #[cfg(target_os = "linux")]
    replies: crate::managed::ReplyBatch,
}

impl DispatchScratch {
    fn run(&mut self, batch: DispatchBatch) {
        for item in batch {
            self.dispatch_item(item);
        }
        #[cfg(target_os = "linux")]
        self.replies.flush();
    }

    fn dispatch_item(&mut self, (state, socket, frames): DispatchItem) {
        let result = decode_owned_frames(frames, |body| {
            state.handle_frame_in_batch(
                &socket,
                body,
                #[cfg(target_os = "linux")]
                Some(&mut self.replies),
            )
        });
        if let Err(error) = result {
            tracing::warn!(%error, "invalid RDMA message frame");
            if let Socket::RDMA(socket) = socket {
                socket.set_error();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{Error, ErrorKind};
    use bytes::Bytes;
    use ruapc_wire::frame::decode_owned_frames;

    #[tokio::test]
    async fn dispatch_prefers_idle_workers_then_the_shortest_queue_from_home() {
        use super::{Dispatcher, Duration, MAX_WORKER_BACKLOG, Ordering};

        let dispatcher = Dispatcher::start(3, Duration::ZERO).clone();
        assert_eq!(dispatcher.home, 1);
        let choose = |session, counts: [usize; 3]| {
            for (worker, count) in dispatcher.workers.iter().zip(counts) {
                worker.backlog.store(count, Ordering::Release);
            }
            dispatcher.next_worker(session).map(|chosen| {
                dispatcher
                    .workers
                    .iter()
                    .position(|w| std::ptr::eq(w, chosen))
                    .unwrap()
            })
        };
        assert_eq!(choose(Some(5), [0, 0, 0]), Some(2));
        assert_eq!(choose(Some(5), [0, 0, 1]), Some(1));
        assert_eq!(choose(Some(5), [1, 2, 3]), Some(0));
        assert_eq!(choose(Some(5), [MAX_WORKER_BACKLOG; 3]), None);
        let choose = |counts| choose(None, counts);
        assert_eq!(choose([0, 0, 0]), Some(1));
        assert_eq!(choose([0, 1, 0]), Some(2));
        assert_eq!(choose([0, 1, 1]), Some(0));
        assert_eq!(choose([2, 3, 2]), Some(2));
        assert_eq!(choose([1, 3, 2]), Some(0));
        assert_eq!(choose([MAX_WORKER_BACKLOG - 1; 3]), Some(1));
        assert_eq!(choose([MAX_WORKER_BACKLOG; 3]), None);
    }

    #[tokio::test]
    async fn spinning_worker_yields_before_rechecking_and_observes_shutdown() {
        use super::{Arc, Duration, Ordering, run_worker};
        use std::sync::atomic::AtomicUsize;

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = Arc::new(AtomicUsize::new(1));
        tx.send(Vec::new()).unwrap();
        let worker = run_worker(rx, backlog.clone(), Duration::from_secs(5));
        tokio::pin!(worker);
        assert!(futures_util::poll!(&mut worker).is_pending());
        assert_eq!(backlog.load(Ordering::Acquire), 0);
        assert!(futures_util::poll!(&mut worker).is_pending());
        backlog.fetch_add(1, Ordering::Relaxed);
        tx.send(Vec::new()).unwrap();
        drop(tx);
        assert!(futures_util::poll!(&mut worker).is_ready());
        assert_eq!(backlog.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn hot_dispatch_yields_with_ready_batches_still_queued() {
        use super::{Arc, BATCHES_PER_TURN, Duration, Ordering, run_worker};
        use std::sync::atomic::AtomicUsize;

        let count = BATCHES_PER_TURN + 1;
        let backlog = Arc::new(AtomicUsize::new(count));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        for _ in 0..count {
            tx.send(Vec::new()).unwrap();
        }
        drop(tx);
        let worker = run_worker(rx, backlog.clone(), Duration::ZERO);
        tokio::pin!(worker);
        assert!(futures_util::poll!(&mut worker).is_pending());
        assert_eq!(backlog.load(Ordering::Acquire), 1);
        worker.await;
        assert_eq!(backlog.load(Ordering::Acquire), 0);
    }

    #[test]
    fn callback_preserves_typed_rdma_error_and_stops_before_the_next_frame() {
        let frames = Bytes::from_static(b"RUA!\0\0\0\x01aRUA!\0\0\0\x01b");
        let expected_kind = ErrorKind::RdmaError(ruapc_rdma::ErrorKind::InvalidCompletion);
        let mut failure = Some(Error::new(
            expected_kind.clone(),
            "callback rejected completion identity".into(),
        ));
        let expected_message_pointer = failure.as_ref().unwrap().msg.as_ptr();
        let mut calls = 0;

        let error = decode_owned_frames(frames, |message| {
            calls += 1;
            assert_eq!(message.as_ref(), b"a");
            Err(failure.take().expect("callback runs only once"))
        })
        .unwrap_err();

        assert_eq!(calls, 1);
        assert_eq!(error.kind, expected_kind);
        assert_eq!(error.msg, "callback rejected completion identity");
        assert_eq!(error.msg.as_ptr(), expected_message_pointer);
    }
}
