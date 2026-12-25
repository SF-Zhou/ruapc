//! Optional read-only diagnostics for the bundled daemon. The private socket
//! serves one JSON snapshot per connection. It never accepts SDK messages.
#[cfg(feature = "metrics")]
mod recorder;

use std::{
    collections::BTreeMap,
    io::Write,
    path::PathBuf,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[cfg(feature = "metrics")]
pub(super) use recorder::Handles;
use ruapc_bufpool::managed::{ArenaBudget, ArenaServer, ArenaUsage};
use tokio::io::AsyncWriteExt;

use super::BoundSocket;
#[cfg(feature = "metrics")]
use super::Peer;
use crate::{
    Error, Result, State,
    managed::{
        admin::{ClientLoad, MAX_REPORT, Snapshot},
        admission::Admission,
        protocol::invalid,
        watchdog::daemon as watchdog,
    },
    task::next_conn_id,
};

pub struct Config {
    path: PathBuf,
    #[cfg(feature = "metrics")]
    recorder: recorder::Diagnostics,
}

impl Config {
    /// Return the local diagnostics recorder without installing it.
    #[cfg(feature = "metrics")]
    pub fn with_recorder(path: PathBuf) -> (Self, impl metrics::Recorder + Sync + 'static) {
        Self::with_exporter(path, metrics::NoopRecorder)
    }

    /// Keep the same local snapshot while forwarding all metrics to the exporter.
    #[cfg(feature = "metrics")]
    pub fn with_exporter(
        path: PathBuf,
        exporter: impl metrics::Recorder + Sync + 'static,
    ) -> (Self, impl metrics::Recorder + Sync + 'static) {
        let recorder = recorder::Diagnostics::default();
        let combined = recorder::AdminRecorder {
            local: recorder.clone(),
            exporter,
        };
        (Self { path, recorder }, combined)
    }

    /// Called once at binary startup, before the first device is opened.
    pub fn install(path: PathBuf) -> Result<Self> {
        #[cfg(feature = "metrics")]
        {
            let (config, recorder) = Self::with_recorder(path);
            metrics::set_global_recorder(recorder).map_err(invalid)?;
            Ok(config)
        }
        #[cfg(not(feature = "metrics"))]
        Ok(Self { path })
    }
}

#[derive(Default, Clone)]
pub(super) struct Clients(Arc<Mutex<BTreeMap<u64, Arc<Entry>>>>);

struct Entry {
    id: u64,
    account: u64,
    pid: Option<i32>,
    slots: Arc<AtomicUsize>,
    arenas: Weak<ArenaServer>,
    rx: Weak<ruapc_bufpool::managed::rx::Pool>,
    #[cfg(feature = "metrics")]
    traffic: recorder::Traffic,
}

pub(super) struct Connected {
    clients: Clients,
    entry: Arc<Entry>,
}

impl Drop for Connected {
    fn drop(&mut self) {
        self.clients.0.lock().unwrap().remove(&self.entry.id);
    }
}

impl Connected {
    #[cfg(feature = "metrics")]
    pub(super) fn attach(&self, peer: &Peer) {
        let _ = peer.traffic.set(self.entry.traffic.handles());
    }
}

impl Clients {
    pub(super) fn register(
        self,
        pid: Option<i32>,
        slots: &mut Admission,
        arenas: &Arc<ArenaServer>,
        rx: &Arc<ruapc_bufpool::managed::rx::Pool>,
    ) -> Connected {
        let entry = Arc::new(Entry {
            id: next_conn_id(),
            account: slots.id(),
            pid,
            slots: slots.observe(),
            arenas: Arc::downgrade(arenas),
            rx: Arc::downgrade(rx),
            #[cfg(feature = "metrics")]
            traffic: recorder::Traffic::default(),
        });
        self.0.lock().unwrap().insert(entry.id, entry.clone());
        Connected {
            clients: self,
            entry,
        }
    }

    fn snapshot(&self) -> Vec<ClientLoad> {
        // Never hold a registry lock across an arena lookup or socket I/O.
        let clients: Vec<_> = self.0.lock().unwrap().values().cloned().collect();
        clients
            .into_iter()
            .filter_map(|entry| {
                let (application_bytes, staging_bytes) = entry.arenas.upgrade()?.mapped_bytes();
                #[cfg(feature = "metrics")]
                let (admitted, rejected) = {
                    let (ok, rejected) = entry.traffic.counts();
                    (Some(ok), Some(rejected))
                };
                #[cfg(not(feature = "metrics"))]
                let (admitted, rejected) = (None, None);
                Some(ClientLoad {
                    id: entry.id,
                    account: entry.account,
                    pid: entry.pid,
                    slots: entry.slots.load(Ordering::Relaxed),
                    application_bytes,
                    staging_bytes,
                    rx_bytes: entry.rx.upgrade()?.allocated_memory(),
                    admitted,
                    rejected,
                })
            })
            .collect()
    }
}

struct Limited(Vec<u8>);
impl Write for Limited {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_REPORT as usize - self.0.len() {
            return Err(std::io::Error::other("admin report exceeds size limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) struct Server {
    pub clients: Clients,
    pub state: Arc<State>,
    pub application: Arc<ArenaUsage>,
    pub staging: Arc<ArenaBudget>,
    pub rx_budget: Arc<ArenaBudget>,
    pub lanes: usize,
    pub workers: usize,
    pub heartbeat: Option<watchdog::Heartbeats>,
}

impl Server {
    pub(super) fn start(
        self,
        config: Config,
        tasks: &mut tokio::task::JoinSet<Result<()>>,
    ) -> Result<BoundSocket> {
        let (listener, guard) = BoundSocket::bind(&config.path)?;
        let instance = getrandom::u64().map_err(invalid)?;
        let since = Instant::now();
        tasks.spawn(async move {
            // One writer and one bounded lifetime, even if an operator never
            // reads the response. No per-query tasks, QPs or admission slots.
            loop {
                let (mut socket, _) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::warn!(%error, "admin accept failed");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                };
                let write = async {
                    let last = self.heartbeat.as_ref().and_then(|h| *h.ticks.borrow());
                    let report = Snapshot {
                        pid: std::process::id(),
                        instance,
                        uptime_ns: since.elapsed().as_nanos() as u64,
                        lanes: self.lanes,
                        workers: self.workers,
                        watchdog_ms: self.heartbeat.as_ref().map_or(0, |h| h.timeout_ms),
                        last_worker_probe_age_ms: last.map(|t| t.elapsed().as_millis() as u64),
                        application_bytes: self.application.allocated_memory(),
                        staging_bytes: self.staging.allocated_memory(),
                        rx_bytes: self.rx_budget.allocated_memory(),
                        transport_bytes: self.state.buffer_pool.allocated_memory(),
                        clients: self.clients.snapshot(),
                        rdma: self.state.rdma_path_report().await?,
                        #[cfg(feature = "metrics")]
                        metrics: config.recorder.snapshot(),
                        #[cfg(not(feature = "metrics"))]
                        metrics: Vec::new(),
                    };
                    let mut data = Limited(Vec::new());
                    serde_json::to_writer(&mut data, &report).map_err(invalid)?;
                    socket.write_all(&data.0).await?;
                    Ok::<_, Error>(())
                };
                if let Ok(Err(error)) = tokio::time::timeout(Duration::from_secs(2), write).await {
                    tracing::debug!(%error, "admin snapshot failed");
                }
            }
        });
        Ok(guard)
    }
}
