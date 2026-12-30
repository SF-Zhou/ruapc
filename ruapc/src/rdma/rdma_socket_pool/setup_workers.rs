//! Per-device executors for synchronous QP setup. A worker never waits for
//! a network reply or polls a future. In particular two candidates driven
//! by the same peer controller can make progress independently.

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Instant,
};

use tokio::sync::{Semaphore, oneshot};

use super::{RdmaSocket, RdmaSocketPool};
use crate::{Error, ErrorKind, Result, State, TaskSupervisor};

type Job = Box<dyn FnOnce() + Send>;

pub(super) struct DeviceWorkers {
    index: usize,
    count: u32,
    slots: Arc<Semaphore>,
    sender: Mutex<Option<mpsc::Sender<Job>>>,
}

impl DeviceWorkers {
    pub(super) fn new(index: usize, count: u32) -> Self {
        Self {
            index,
            count,
            slots: Arc::new(Semaphore::new(count as usize)),
            sender: Mutex::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn reserve_for_test(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.slots.try_acquire().unwrap()
    }

    pub(super) fn available(&self) -> bool {
        self.slots.available_permits() != 0
    }

    /// Once all supervised jobs have returned no new submissions can start.
    pub(super) fn close(&self) {
        self.sender.lock().unwrap().take();
    }

    fn start(&self) -> Result<mpsc::Sender<Job>> {
        let (tx, rx) = mpsc::channel::<Job>();
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..self.count {
            let rx = rx.clone();
            thread::Builder::new()
                .name(format!("ruapc-qp-{}-{i}", self.index))
                .spawn(move || {
                    loop {
                        // Release the receiver lock before entering any provider call.
                        let job = rx.lock().unwrap().recv();
                        let Ok(job) = job else { break };
                        if catch_unwind(AssertUnwindSafe(job)).is_err() {
                            tracing::error!("RDMA setup worker caught a panic");
                        }
                    }
                })
                .map_err(|e| {
                    Error::new(
                        ErrorKind::Overloaded,
                        format!("cannot start RDMA setup thread: {e}"),
                    )
                })?;
        }
        // Idle workers own only the receiver. Closing the last sender wakes
        // them, even if construction failed after spawning a subset.
        Ok(tx)
    }

    async fn run<T: Send + 'static>(
        &self,
        supervisor: &TaskSupervisor,
        deadline: Instant,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let submit = async {
            // Reserve a worker asynchronously. Cancellation here removes the
            // waiting job and drops its inputs without waiting for a hung NIC.
            let slot = self.slots.clone().acquire_owned().await.unwrap();
            let guard = supervisor
                .try_start_async_task()
                .ok_or(ErrorKind::ConnectionClosed)?;
            let (reply, response) = oneshot::channel();
            let runtime = tokio::runtime::Handle::current();
            let span = tracing::Span::current();
            let job = Box::new(move || {
                let _guard = guard;
                let _slot = slot;
                let _runtime = runtime.enter();
                let _span = span.enter();
                if reply.is_closed() {
                    drop(work);
                    return;
                }
                let result = if Instant::now() >= deadline {
                    drop(work);
                    Err(ErrorKind::Timeout.into())
                } else {
                    work()
                };
                let _ = reply.send(result);
            });
            {
                let mut sender = self.sender.lock().unwrap();
                if sender.is_none() {
                    *sender = Some(self.start()?);
                }
                sender
                    .as_ref()
                    .unwrap()
                    .send(job)
                    .map_err(|_| ErrorKind::ConnectionClosed)?;
            }
            let result = response.await.map_err(|_| ErrorKind::ConnectionClosed)?;
            if Instant::now() >= deadline {
                return Err(ErrorKind::Timeout.into());
            }
            result
        };
        tokio::select! {
            biased;
            () = supervisor.stopped() => Err(ErrorKind::ConnectionClosed.into()),
            () = tokio::time::sleep_until(deadline.into()) => Err(ErrorKind::Timeout.into()),
            result = submit => result,
        }
    }
}

impl RdmaSocketPool {
    pub(super) async fn on_device<T: Send + 'static>(
        &self,
        index: usize,
        state: &Arc<State>,
        deadline: Instant,
        work: impl FnOnce(&Self, &Arc<State>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let workers = self
            .setup_workers
            .get(index)
            .ok_or(ErrorKind::InvalidArgument)?;
        let state = state.clone();
        workers
            .run(&self.task_supervisor, deadline, move || {
                let pool = state
                    .socket_pool
                    .rdma_pool()
                    .ok_or(ErrorKind::ConnectionClosed)?;
                work(pool, &state)
            })
            .await
    }
}

/// Until the async owner resumes and arms rollback or issues the lease,
/// cancellation must close a registered QP, including a late worker reply.
pub(super) struct Registered(Option<Arc<RdmaSocket>>);

impl Registered {
    pub(super) fn new(socket: Arc<RdmaSocket>) -> Self {
        Self(Some(socket))
    }

    pub(super) fn take(mut self) -> Arc<RdmaSocket> {
        self.0.take().unwrap()
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        if let Some(socket) = &self.0 {
            socket.set_error();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    #[tokio::test]
    async fn cancelled_setup_keeps_its_device_slot_until_the_provider_returns() {
        let slow = Arc::new(DeviceWorkers::new(0, 1));
        let other = DeviceWorkers::new(1, 1);
        let supervisor = Arc::new(TaskSupervisor::create());
        let (entered, started) = oneshot::channel();
        let (release, blocked) = mpsc::channel();
        let caller = {
            let slow = slow.clone();
            let supervisor = supervisor.clone();
            tokio::spawn(async move {
                slow.run(&supervisor, deadline(), move || {
                    entered.send(()).unwrap();
                    blocked.recv_timeout(Duration::from_secs(10)).unwrap();
                    Ok(())
                })
                .await
            })
        };
        started.await.unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert_eq!(slow.slots.available_permits(), 0);
        let queued = slow.run(
            &supervisor,
            Instant::now() + Duration::from_millis(5),
            || -> Result<()> {
                panic!("cancelled work must not reach the provider");
            },
        );
        let independent = other.run(&supervisor, deadline(), || Ok(thread::current().id()));
        let (timed_out, id) = tokio::join!(queued, independent);
        assert_eq!(timed_out.unwrap_err().kind, ErrorKind::Timeout);
        assert_ne!(id.unwrap(), thread::current().id());
        assert_eq!(slow.slots.available_permits(), 0);
        release.send(()).unwrap();
        slow.run(&supervisor, deadline(), || Ok(())).await.unwrap();
        supervisor.stop();
        supervisor.all_stopped().await;
    }

    #[tokio::test]
    async fn stop_rejects_waiters_and_join_tracks_a_running_provider_call() {
        let workers = DeviceWorkers::new(0, 1);
        let supervisor = TaskSupervisor::create();
        let (entered, started) = oneshot::channel();
        let (release, blocked) = mpsc::channel();
        let active = workers.run(&supervisor, deadline(), move || {
            entered.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(())
        });
        let stop = async {
            started.await.unwrap();
            supervisor.stop();
            let result = workers.run(&supervisor, deadline(), || Ok(())).await;
            assert_eq!(result.unwrap_err().kind, ErrorKind::ConnectionClosed);
            assert!(
                tokio::time::timeout(Duration::from_millis(5), supervisor.all_stopped())
                    .await
                    .is_err()
            );
            release.send(()).unwrap();
        };
        let (outcome, ()) = tokio::join!(active, stop);
        assert_eq!(outcome.unwrap_err().kind, ErrorKind::ConnectionClosed);
        supervisor.all_stopped().await;
    }
}
