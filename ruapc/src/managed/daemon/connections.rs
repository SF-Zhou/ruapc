//! SDK admission happens before starting any per-State work. An accepted
//! socket is either refused immediately or owns both permits during setup.
use super::{SocketPoolConfig, invalid};
use crate::Result;
use rustix::process::{Resource, getrlimit};
use std::{fs, io, sync::Arc, time::Duration};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

const RETRY: Duration = Duration::from_millis(100);
// Leave room for the next accept, diagnostics, arena growth and path repair.
const FD_RESERVE: usize = 16;

pub(super) struct Connections {
    clients: Arc<Semaphore>,
    handshakes: Arc<Semaphore>,
    max_handshakes: usize,
    retry_at: Option<Instant>,
    last_warning: Option<Instant>,
}

pub(super) struct Opening {
    pub client: Arc<OwnedSemaphorePermit>,
    pub handshake: OwnedSemaphorePermit,
    pending: usize,
}

impl Connections {
    pub fn new(config: &SocketPoolConfig) -> Result<Self> {
        fn limit(name: &str, value: usize) -> Result<Arc<Semaphore>> {
            if !(1..=Semaphore::MAX_PERMITS).contains(&value) {
                return Err(invalid(format!(
                    "{name} must be in 1..={}",
                    Semaphore::MAX_PERMITS
                )));
            }
            Ok(Arc::new(Semaphore::new(value)))
        }
        Ok(Self {
            clients: limit("rdma_manager_max_clients", config.rdma_manager_max_clients)?,
            handshakes: limit(
                "rdma_manager_max_handshakes",
                config.rdma_manager_max_handshakes,
            )?,
            max_handshakes: config.rdma_manager_max_handshakes,
            retry_at: None,
            last_warning: None,
        })
    }

    // Keep the backoff across cancellation by the main select loop. Worker
    // failures and shutdown signals must remain observable during pressure.
    pub async fn accept(&mut self, listener: &UnixListener) -> io::Result<UnixStream> {
        loop {
            if let Some(by) = self.retry_at {
                tokio::time::sleep_until(by).await;
                self.retry_at = None;
            }
            match listener.accept().await {
                Ok((socket, _)) => return Ok(socket),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                    ) =>
                {
                    continue;
                }
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
                    ) =>
                {
                    let now = Instant::now();
                    self.retry_at = Some(now + RETRY);
                    if self
                        .last_warning
                        .is_none_or(|last| now - last >= Duration::from_secs(1))
                    {
                        tracing::warn!(%e, "ruapcd temporarily unable to accept SDK connections");
                        self.last_warning = Some(now);
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub fn try_open(&self) -> Option<Opening> {
        let client = self.clients.clone().try_acquire_owned().ok()?;
        let handshake = self.handshakes.clone().try_acquire_owned().ok()?;
        Some(Opening {
            client: Arc::new(client),
            handshake,
            pending: self.max_handshakes - self.handshakes.available_permits(),
        })
    }
}

impl Opening {
    // Run on the arena thread. Count live descriptors, including any opened
    // by the embedding application. Earlier handshakes may still need their
    // full peak. The accepted socket and the directory FD are already counted.
    pub fn has_headroom(&self, lanes: usize) -> bool {
        let Some(limit) = getrlimit(Resource::Nofile).current else {
            return true;
        };
        let open = match fs::read_dir("/proc/self/fd") {
            Ok(fds) => fds.count(),
            // Some containers run without procfs. The State and handshake
            // limits and accept backoff still apply there.
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) =>
            {
                return true;
            }
            Err(_) => return false,
        };
        // Two growth endpoints, watchdog, lane sockets and one transient
        // peer endpoint or memfd. Saturate even for extreme configured caps.
        let required = self
            .pending
            .saturating_mul(lanes + 4)
            .saturating_add(FD_RESERVE);
        limit.saturating_sub(open as u64) >= required as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_limits_before_creating_semaphores() {
        for invalid in [0, usize::MAX] {
            for (clients, handshakes) in [(invalid, 1), (1, invalid)] {
                let config = SocketPoolConfig {
                    rdma_manager_max_clients: clients,
                    rdma_manager_max_handshakes: handshakes,
                    ..Default::default()
                };
                assert!(Connections::new(&config).is_err());
            }
        }
    }
}
