//! A state shares one recovery task across lanes and both managed pools.
//! Only sealed grants with outstanding daemon claims reach the task.
use std::time::Duration;

use ruapc_bufpool::managed::{Region, WriteGrant};
use tokio::{
    sync::{mpsc, oneshot},
    time,
};

use crate::Buffer;

const RECHECK: Duration = Duration::from_millis(1);

#[derive(Debug, Clone)]
pub(super) struct Reclaimer(mpsc::UnboundedSender<Pending>);

// Hand an unsettled grant back to a live waiter if the state's runtime
// shuts down. An abandoned grant falls back to WriteGrant's safe leak.
type Recovery = Result<Vec<Buffer>, WriteGrant>;

struct Pending {
    grant: Option<WriteGrant>,
    waiter: Option<oneshot::Sender<Recovery>>,
}

impl Pending {
    fn unsettled(&mut self) -> bool {
        let Some(buffers) = self.grant.as_mut().unwrap().try_recover() else {
            return true;
        };
        if let Some(waiter) = self.waiter.take() {
            let _ = waiter.send(Ok(buffers));
        }
        false
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter.take() {
            let _ = waiter.send(Err(self.grant.take().unwrap()));
        }
    }
}

impl Reclaimer {
    pub(super) fn new() -> Self {
        // Drop must never wait or reject a grant. Each entry owns at least
        // one distinct allocation, so the pool budgets bound this queue.
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut pending = Vec::new();
            loop {
                if pending.is_empty() && rx.recv_many(&mut pending, 256).await == 0 {
                    break;
                }
                // Park while idle. During recovery check the whole batch on
                // one timer, even after the manager and all lanes have gone.
                time::sleep(RECHECK).await;
                for _ in 0..rx.len() {
                    let Ok(item) = rx.try_recv() else { break };
                    pending.push(item);
                }
                pending.retain_mut(Pending::unsettled);
            }
        });
        Self(tx)
    }

    pub(super) fn track(&self, grant: WriteGrant) -> Grant {
        Grant {
            grant: Some(grant),
            reclaimer: self.clone(),
        }
    }

    fn defer(&self, grant: WriteGrant, waiter: Option<oneshot::Sender<Recovery>>) {
        let _ = self.0.send(Pending {
            grant: Some(grant),
            waiter,
        });
    }
}

#[derive(Debug)]
pub(crate) struct Grant {
    grant: Option<WriteGrant>,
    reclaimer: Reclaimer,
}

impl Grant {
    pub(super) fn regions(&self) -> &[Region] {
        self.grant.as_ref().expect("active grant").regions()
    }

    pub(crate) fn try_recover(&mut self) -> Option<Vec<Buffer>> {
        let buffers = self.grant.as_mut()?.try_recover()?;
        self.grant.take();
        Some(buffers)
    }

    pub(crate) async fn recover(mut self) -> Vec<Buffer> {
        if let Some(buffers) = self.try_recover() {
            return buffers;
        }
        let (tx, rx) = oneshot::channel();
        self.reclaimer.defer(self.grant.take().unwrap(), Some(tx));
        match rx.await.expect("the worker returns ownership on shutdown") {
            Ok(buffers) => buffers,
            Err(mut grant) => {
                // The waiting call can outlive the manager's runtime.
                loop {
                    if let Some(buffers) = grant.try_recover() {
                        return buffers;
                    }
                    time::sleep(RECHECK).await;
                }
            }
        }
    }
}

impl Drop for Grant {
    fn drop(&mut self) {
        // Seal synchronously, including when cancellation runs outside Tokio.
        if let Some(mut grant) = self.grant.take()
            && grant.try_recover().is_none()
        {
            self.reclaimer.defer(grant, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{os::unix::net::UnixStream, sync::Arc, thread};

    use ruapc_bufpool::managed::ArenaServer;
    use tokio::runtime::{Builder, Handle};

    use super::*;
    use crate::BufferPool;

    fn pair() -> (Arc<BufferPool>, Arc<ArenaServer>) {
        let (client, daemon) = UnixStream::pair().unwrap();
        let pool = BufferPool::managed(client, 64 << 20);
        let server = ArenaServer::new(Vec::new(), 64 << 20);
        let worker = server.clone();
        thread::spawn(move || worker.serve(daemon).unwrap());
        (pool, server)
    }

    fn claimed(
        reclaimer: &Reclaimer,
        pool: &Arc<BufferPool>,
        server: &Arc<ArenaServer>,
    ) -> (Grant, Vec<Buffer>) {
        let mut buffer = pool.allocate(1 << 20).unwrap();
        buffer.set_len(1);
        let grant = reclaimer.track(WriteGrant::new(vec![buffer]).unwrap());
        let claim = server.claim(grant.regions()).unwrap();
        (grant, claim)
    }

    #[tokio::test]
    async fn one_worker_drains_out_of_order_claims_even_after_shutdown() {
        let metrics = Handle::current().metrics();
        let initial = metrics.num_alive_tasks();
        let (pool, server) = pair();
        let reclaimer = Reclaimer::new();
        let (grants, claims): (Vec<_>, Vec<_>) =
            (0..32).map(|_| claimed(&reclaimer, &pool, &server)).unzip();
        let (waiting, mut claim) = claimed(&reclaimer, &pool, &server);
        thread::spawn(move || drop(grants)).join().unwrap();
        let mut waiting = Box::pin(waiting.recover());
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert_eq!(metrics.num_alive_tasks(), initial + 1);
        claim[0][0] = 9;
        drop(claim);
        let recovered = time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap();
        assert_eq!(recovered[0].as_slice(), &[9]);
        drop(recovered);
        drop(reclaimer);
        let retained = Arc::downgrade(&pool);
        drop(pool);
        assert!(retained.upgrade().is_some());
        drop(claims);
        time::timeout(Duration::from_secs(2), async {
            while retained.upgrade().is_some() || metrics.num_alive_tasks() != initial {
                time::sleep(RECHECK).await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn a_live_waiter_survives_worker_runtime_shutdown() {
        let (pool, server) = pair();
        let runtime = Builder::new_current_thread().enable_time().build().unwrap();
        let (grant, mut claim) =
            runtime.block_on(async { claimed(&Reclaimer::new(), &pool, &server) });
        let region = grant.regions()[0];
        let mut waiting = Box::pin(grant.recover());
        runtime.block_on(async { assert!(futures_util::poll!(&mut waiting).is_pending()) });
        drop(runtime);
        let next = Builder::new_current_thread().enable_time().build().unwrap();
        next.block_on(async {
            assert!(futures_util::poll!(&mut waiting).is_pending());
            claim[0][0] = 12;
            drop(claim);
            assert!(server.claim(&[region]).is_err());
            let recovered = time::timeout(Duration::from_secs(2), waiting)
                .await
                .unwrap();
            assert_eq!(recovered[0].as_slice(), &[12]);
        });
    }
}
