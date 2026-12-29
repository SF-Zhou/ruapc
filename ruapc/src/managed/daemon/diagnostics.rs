//! Read-only diagnostics on the daemon's RPC router.
#[cfg(feature = "metrics")]
mod recorder;

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

#[cfg(feature = "metrics")]
pub(super) use recorder::Handles;
use ruapc_bufpool::managed::ArenaServer;

use super::Daemon;
#[cfg(feature = "metrics")]
use super::Peer;
use crate::{
    Context, Result,
    managed::{
        admission::Admission,
        diagnostics::{ClientLoad, RuapcdService, Series, Snapshot},
    },
    task::next_conn_id,
};

/// Supplies metrics for the daemon's diagnostics service. The default leaves
/// the application's global recorder untouched and reports no metric series.
#[derive(Default)]
pub struct Config {
    #[cfg(feature = "metrics")]
    recorder: recorder::Diagnostics,
}

impl Config {
    /// Return the local diagnostics recorder without installing it.
    #[cfg(feature = "metrics")]
    pub fn with_recorder() -> (Self, impl metrics::Recorder + Sync + 'static) {
        Self::with_exporter(metrics::NoopRecorder)
    }

    /// Keep the same local snapshot while forwarding all metrics to the exporter.
    #[cfg(feature = "metrics")]
    pub fn with_exporter(
        exporter: impl metrics::Recorder + Sync + 'static,
    ) -> (Self, impl metrics::Recorder + Sync + 'static) {
        let recorder = recorder::Diagnostics::default();
        let combined = recorder::DiagnosticsRecorder {
            local: recorder.clone(),
            exporter,
        };
        (Self { recorder }, combined)
    }

    /// Called once at binary startup, before the first device is opened.
    pub fn install() -> Result<Self> {
        #[cfg(feature = "metrics")]
        {
            let (config, recorder) = Self::with_recorder();
            metrics::set_global_recorder(recorder).map_err(super::invalid)?;
            Ok(config)
        }
        #[cfg(not(feature = "metrics"))]
        Ok(Self::default())
    }

    fn metrics(&self) -> Vec<Series> {
        #[cfg(feature = "metrics")]
        return self.recorder.snapshot();
        #[cfg(not(feature = "metrics"))]
        Vec::new()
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

impl RuapcdService for Daemon {
    async fn snapshot(&self, ctx: &Context, _: &()) -> Result<Snapshot> {
        let rdma = ctx.state.rdma_path_report().await?;
        let last = self.heartbeat.as_ref().and_then(|h| *h.ticks.borrow());
        Ok(Snapshot {
            pid: std::process::id(),
            instance: self.instance,
            uptime_ns: self.since.elapsed().as_nanos() as u64,
            lanes: self.lanes,
            workers: self.workers.len(),
            watchdog_ms: self.heartbeat.as_ref().map_or(0, |h| h.timeout_ms),
            last_worker_probe_age_ms: last.map(|t| t.elapsed().as_millis() as u64),
            application_bytes: self.application.allocated_memory(),
            staging_bytes: self.staging.allocated_memory(),
            rx_bytes: self.rx_budget.allocated_memory(),
            transport_bytes: ctx.state.buffer_pool.allocated_memory(),
            clients: self.clients.snapshot(),
            rdma,
            metrics: self.diagnostics.metrics(),
        })
    }
}
