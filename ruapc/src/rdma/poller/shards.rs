//! CQ shard selection: lazily started poll threads per device and admission.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use foldhash::fast::RandomState;

use super::{ConnReservation, DevicePoller, Dispatcher, PollerConfig, budget::Demand};
use crate::{
    Error, Result,
    rdma::{RdmaConnectionConfig, RdmaCqLoad, RdmaDevice, RdmaPollingConfig},
};

/// Lazily-created CQ/poll-thread shards, keyed by device name. Connections
/// reserve completion credits on the least utilized shard that can admit
/// them, before QP creation or peer negotiation. All shards share one fixed
/// dispatcher worker pool; the configured thread count bounds CPU usage.
#[derive(Default)]
pub struct DevicePollers {
    inner: Mutex<PollersInner>,
    #[cfg(target_os = "linux")]
    locality: Vec<Option<crate::rdma::numa::Locality>>,
}

#[derive(Default)]
struct PollersInner {
    devices: std::collections::HashMap<String, DeviceShards, RandomState>,
    dispatcher: Option<Dispatcher>,
}

#[derive(Default)]
pub(super) struct DeviceShards {
    // Serializes lazy creation for this NIC. Never wait for it under the pool lock.
    startup: Arc<Mutex<()>>,
    pub(super) shards: Vec<Arc<DevicePoller>>,
    next: usize,
}

impl DevicePollers {
    pub(crate) fn new(_devices: &[RdmaDevice], _polling: &RdmaPollingConfig) -> Self {
        Self {
            inner: Mutex::default(),
            #[cfg(target_os = "linux")]
            locality: crate::rdma::numa::poller_locality(_devices, _polling),
        }
    }

    /// Select and reserve as one setup operation. Creating each configured
    /// shard lazily spreads even a small number of connections across cores.
    pub(crate) fn reserve(
        &self,
        device: &RdmaDevice,
        config: PollerConfig,
        shard_count: u32,
        connection: &RdmaConnectionConfig,
    ) -> Result<(Arc<DevicePoller>, ConnReservation)> {
        let info = device.info();
        let name = info.name.as_str();
        self.reserve_with(
            name,
            config,
            shard_count as usize,
            Demand::connection(connection),
            |index, dispatcher| {
                DevicePoller::start(
                    device.context(),
                    &format!("{name}.{index}"),
                    config,
                    dispatcher,
                    #[cfg(target_os = "linux")]
                    self.locality.get(device.index()).copied().flatten(),
                )
            },
        )
    }

    fn reserve_with(
        &self,
        name: &str,
        config: PollerConfig,
        shard_count: usize,
        demand: Demand,
        start: impl FnOnce(usize, Dispatcher) -> Result<DevicePoller>,
    ) -> Result<(Arc<DevicePoller>, ConnReservation)> {
        let admit = |entry: &mut DeviceShards| {
            entry
                .reserve(demand)
                .map_err(|err| Error::new(err.kind, format!("RDMA device {name}: {}", err.msg)))
        };
        let mut inner = self.inner.lock().unwrap();
        let dispatcher = inner
            .dispatcher
            .get_or_insert_with(|| {
                Dispatcher::start(
                    config.dispatch_workers,
                    Duration::from_micros(config.dispatch_spin_us),
                )
            })
            .clone();
        let entry = inner.devices.entry(name.to_owned()).or_default();
        if entry.shards.len() >= shard_count {
            return admit(entry);
        }
        let startup = entry.startup.clone();
        drop(inner);

        // A provider can block in channel creation, device query or CQ creation.
        // Other devices and reports only need the published shards. Entries
        // live for the pool's lifetime, and another starter may have filled
        // the last slot while we waited.
        let _starting = startup.lock().unwrap();
        let index = self.inner.lock().unwrap().devices[name].shards.len();
        let started = (index < shard_count).then(|| start(index, dispatcher));
        let mut inner = self.inner.lock().unwrap();
        let entry = inner.devices.get_mut(name).unwrap();
        if let Some(result) = started {
            match result {
                Ok(poller) => {
                    tracing::info!(
                        device = name,
                        shard = index,
                        capacity = poller.cq_capacity,
                        "started RDMA CQ shard"
                    );
                    entry.shards.push(Arc::new(poller));
                }
                Err(error) if !entry.shards.is_empty() => {
                    // An optional new thread/CQ is not required if an existing
                    // shard has room (e.g. provider CQ resources exhausted).
                    return entry.reserve(demand).map_err(|admission| {
                        Error::new(
                            admission.kind,
                            format!(
                                "RDMA device {name}: {}; new shard failed: {error}",
                                admission.msg
                            ),
                        )
                    });
                }
                Err(error) => return Err(error),
            }
        }
        admit(entry)
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn hold_capacity(&self, paths: &[Arc<super::RdmaSocket>]) -> Result<super::CqHold> {
        // Serialize the snapshot, reservation and counter baseline with admissions.
        let inner = self.inner.lock().unwrap();
        let poller = inner
            .devices
            .values()
            .flat_map(|device| &device.shards)
            .find(|poller| paths.iter().all(|path| path.belongs_to(poller)))
            .ok_or(crate::ErrorKind::ConnectionClosed)?;
        let budget = &poller.shared.budget;
        let spare = budget
            .spare(paths.len())?
            .map(|demand| poller.reserve(demand))
            .transpose()?;
        Ok(super::CqHold {
            _spare: spare,
            shared: poller.shared.clone(),
            baseline: budget.rejections(),
        })
    }

    pub(crate) fn report(&self) -> Vec<RdmaCqLoad> {
        let inner = self.inner.lock().unwrap();
        let mut result = Vec::new();
        for (device, entry) in &inner.devices {
            for (shard, poller) in entry.shards.iter().enumerate() {
                let (reserved, connections) = poller.shared.budget.snapshot();
                let registry = poller.cq.qp_registry_stats();
                result.push(RdmaCqLoad {
                    device: device.clone(),
                    shard,
                    capacity: poller.cq_capacity,
                    reserved,
                    connections,
                    registered_qps: registry.active,
                    next_sequence_floor: registry.next_sequence_floor,
                    sequence_bits: ruapc_rdma::WRID::SEQUENCE_BITS,
                });
            }
        }
        result.sort_by(|a, b| (&a.device, a.shard).cmp(&(&b.device, b.shard)));
        result
    }
}

impl DeviceShards {
    pub(super) fn reserve(
        &mut self,
        demand: Demand,
    ) -> Result<(Arc<DevicePoller>, ConnReservation)> {
        let count = self.shards.len();
        let start = self.next % count;
        self.next = self.next.wrapping_add(1);
        let mut candidates: Vec<_> = (0..count).map(|offset| (start + offset) % count).collect();
        // Stable sort rotates equally utilized shards. Recheck admission
        // under each budget's mutex; a reclamation can race these snapshots.
        let loads: Vec<_> = self
            .shards
            .iter()
            .map(|p| p.shared.budget.snapshot().0)
            .collect();
        candidates.sort_by(|&a, &b| {
            (u64::from(loads[a]) * u64::from(self.shards[b].cq_capacity))
                .cmp(&(u64::from(loads[b]) * u64::from(self.shards[a].cq_capacity)))
        });
        let mut error = None;
        for index in candidates {
            let poller = &self.shards[index];
            match poller.reserve(demand) {
                Ok(reservation) => return Ok((poller.clone(), reservation)),
                Err(err) => error = Some(err),
            }
        }
        let error = error.expect("at least one configured CQ shard");
        Err(Error::new(
            error.kind,
            format!(
                "all {count} RDMA CQ shards unavailable: {}; raise rdma.polling.device_cq_len or poll_threads_per_device",
                error.msg
            ),
        ))
    }
}

impl std::fmt::Debug for DevicePollers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DevicePollers").finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;

    #[tokio::test]
    async fn blocked_cq_creation_allows_reports_and_another_device_to_start() {
        let pollers = Arc::new(DevicePollers::default());
        let config = PollerConfig {
            cq_len: 63,
            read_limit: 1,
            spin_us: 0,
            dispatch_workers: 1,
            dispatch_spin_us: 0,
        };
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let blocked = pollers.clone();
        let task = tokio::task::spawn_blocking(move || {
            blocked
                .reserve_with("a", config, 1, Demand::default(), |index, _| {
                    assert_eq!(index, 0);
                    entered.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(5))
                        .expect("device b must reach CQ creation while device a is blocked");
                    Err(ErrorKind::RdmaSendFailed.into())
                })
                .is_err()
        });
        ready.await.unwrap();
        assert!(pollers.report().is_empty());
        // Stop both attempts at the provider boundary without requiring hardware.
        let result = pollers.reserve_with("b", config, 1, Demand::default(), |index, _| {
            assert_eq!(index, 0);
            release.send(()).unwrap();
            Err(ErrorKind::RdmaSendFailed.into())
        });
        assert!(result.is_err());
        assert!(task.await.unwrap());
        assert!(pollers.report().is_empty());
    }
}
