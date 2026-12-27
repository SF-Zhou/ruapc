//! SDK request staging is optional. The calling task only takes ready buffers.
//! One blocking worker per SDK state can prepare space for a later submission
//! or return idle mappings to the daemon.
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{sync::Mutex, task::spawn_blocking};

use super::super::protocol::STAGING_IDLE;
use crate::{Buffer, BufferPool};

pub(super) struct Staging {
    pool: Arc<BufferPool>,
    used: AtomicBool,
    // A refused amount can be retried after a brief pause. Smaller requests
    // may still fit and don't need to wait for this backoff.
    maintenance: Arc<Mutex<Option<(usize, Instant)>>>,
}

impl Staging {
    pub(super) fn new(pool: Arc<BufferPool>) -> Arc<Self> {
        Arc::new(Self {
            pool,
            used: AtomicBool::new(false),
            maintenance: Default::default(),
        })
    }

    pub(super) fn ready(&self, size: usize) -> Option<Buffer> {
        let ready = self.pool.try_allocate_spare(size)?;
        self.touch();
        Some(ready)
    }

    fn touch(&self) {
        if !self.used.load(Ordering::Relaxed) {
            self.used.store(true, Ordering::Relaxed);
        }
    }

    // Prepare a complete group. Holding the buffers together prevents each
    // allocation from simply recycling the one just returned. The calling
    // RPC continues on the ring and never lends this worker application data.
    pub(super) fn warm(self: &Arc<Self>, size: usize, count: usize) {
        let Ok(capacity) = BufferPool::allocation_capacity(size) else {
            return;
        };
        let Some(total) = capacity.checked_mul(count) else {
            return;
        };
        if total > self.pool.max_memory() {
            return;
        }
        let Ok(mut guard) = self.maintenance.clone().try_lock_owned() else {
            return;
        };
        if guard.is_some_and(|(refused, by)| total >= refused && Instant::now() < by) {
            return;
        }
        self.touch();
        let owner = Arc::downgrade(self);
        let pool = self.pool.clone();
        spawn_blocking(move || {
            let mut buffers = Vec::with_capacity(count);
            for _ in 0..count {
                if owner.strong_count() == 0 {
                    break;
                }
                match pool.allocate(size) {
                    Ok(buffer) => buffers.push(buffer),
                    Err(_) => {
                        *guard = Some((total, Instant::now() + Duration::from_millis(50)));
                        break;
                    }
                }
            }
            // Make the capacity reusable before admitting another warmup.
            drop(buffers);
            drop(guard);
        });
    }

    #[cfg(any(test, all(feature = "rdma", feature = "test-support")))]
    pub(super) async fn wait_for_maintenance(&self) {
        drop(self.maintenance.lock().await);
    }

    pub(super) async fn reclaim_idle(&self) {
        loop {
            tokio::time::sleep(STAGING_IDLE).await;
            if !self.used.swap(false, Ordering::Relaxed)
                && self.pool.allocated_memory() != 0
                && let Ok(mut guard) = self.maintenance.clone().try_lock_owned()
            {
                let pool = self.pool.clone();
                if let Err(error) = spawn_blocking(move || match pool.release_idle_staging() {
                    Ok(n) if n > 0 => *guard = None,
                    Ok(_) => {}
                    Err(error) => tracing::warn!(%error, "staging release failed"),
                })
                .await
                {
                    tracing::warn!(%error, "staging worker failed");
                }
            }
        }
    }
}
