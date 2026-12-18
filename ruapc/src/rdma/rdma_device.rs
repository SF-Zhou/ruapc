use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use arc_swap::ArcSwap;
use ruapc_bufpool::MemoryRegistrar;
use ruapc_rdma::{ActiveDevice, Context, DeviceInfo, Port, ProtectionDomain};
use tokio::sync::Semaphore;

use super::{RdmaBandwidthLimiter, RdmaDeviceLoad, RdmaRemoteMemoryConfig};
use crate::{Error, ErrorKind, Result, task::next_conn_id};

#[derive(Clone, Copy, Debug, PartialEq)]
struct ReadPolicy {
    read_wrs: u32,
    ratio: f64,
    burst: Duration,
    max_wait: Duration,
}

impl ReadPolicy {
    // Partition the device's bandwidth by active link. Never multiply a
    // physical port's rate by its number of GIDs, QPs or CQ shards.
    fn rate(self, port: &Port) -> Option<u64> {
        if !port.is_usable() {
            return None;
        }
        if self.ratio == 0.0 {
            return Some(0);
        }
        let bps = port.bandwidth_bps()?;
        Some(((bps as f64 * self.ratio / 8.0) as u64).max(1))
    }
}

struct Admission {
    policy: ReadPolicy,
    read_permits: Arc<Semaphore>,
    ports: BTreeMap<u8, Arc<RdmaBandwidthLimiter>>,
}

/// One configured RDMA device and its shared runtime resources.
pub struct RdmaDevice {
    index: usize,
    /// Process-unique identity of this device's PD and registration slot.
    pub(super) registration_domain: u64,
    inner: Arc<ActiveDevice>,
    info: ArcSwap<DeviceInfo>,
    // Only setup, reporting and link refresh lock this. QPs retain the
    // original semaphore and port limiter throughout their lifetime.
    admission: Mutex<Option<Admission>>,
    // A shared outage may stall many peers at once. Bound the extra health
    // checks across all ports and both connection directions on this device.
    pub(super) recovery_probes: Arc<Semaphore>,
}

impl RdmaDevice {
    pub(crate) fn new(index: usize, inner: ActiveDevice) -> Self {
        let info = Arc::new(inner.info().clone());
        Self {
            index,
            registration_domain: next_conn_id(),
            inner: Arc::new(inner),
            info: ArcSwap::from(info),
            admission: Mutex::new(None),
            recovery_probes: Arc::new(Semaphore::new(4)),
        }
    }

    /// Position in the State's device list and buffer-pool registration list.
    pub fn index(&self) -> usize {
        self.index
    }

    pub(crate) fn registrar(&self) -> Arc<dyn MemoryRegistrar> {
        self.inner.clone()
    }

    pub fn context(&self) -> &Arc<Context> {
        self.inner.context()
    }

    pub fn pd(&self) -> &Arc<ProtectionDomain> {
        self.inner.pd()
    }

    pub fn info(&self) -> Arc<DeviceInfo> {
        self.info.load_full()
    }

    pub(super) fn configure_admission(&self, config: &RdmaRemoteMemoryConfig) -> Result<()> {
        let policy = ReadPolicy {
            read_wrs: config.max_inflight_read_wrs,
            ratio: config.bandwidth_limit_ratio,
            burst: Duration::from_millis(config.bandwidth_limit_burst_ms),
            max_wait: Duration::from_millis(config.bandwidth_limit_max_wait_ms),
        };
        let mut guard = self.admission.lock().unwrap();
        let existing = guard.get_or_insert_with(|| Admission {
            policy,
            read_permits: Arc::new(Semaphore::new(policy.read_wrs as usize)),
            ports: BTreeMap::new(),
        });
        if existing.policy != policy {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA device admission is already configured differently".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn admission(
        &self,
        port_num: u8,
    ) -> Result<(Arc<Semaphore>, Arc<RdmaBandwidthLimiter>)> {
        let mut guard = self.admission.lock().unwrap();
        let admission = guard.as_mut().ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                "RDMA device admission is not configured".into(),
            )
        })?;
        let policy = admission.policy;
        let info = self.info();
        let port = info
            .ports
            .iter()
            .find(|port| port.port_num == port_num)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidArgument,
                    format!("RDMA device {} has no port {port_num}", info.name),
                )
            })?;
        let rate = policy.rate(port).ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "cannot determine active bandwidth of RDMA device {} port {port_num} (active_width={}, active_speed={})",
                    info.name,
                    port.port_attr.active_width,
                    port.port_attr.active_speed_raw(),
                ),
            )
        })?;
        let limiter = admission.ports.entry(port_num).or_insert_with(|| {
            Arc::new(RdmaBandwidthLimiter::new(
                info.name.clone(),
                port_num,
                rate,
                policy.burst,
                policy.max_wait,
            ))
        });
        Ok((admission.read_permits.clone(), limiter.clone()))
    }

    pub(super) fn load(&self, connections: usize) -> RdmaDeviceLoad {
        let guard = self.admission.lock().unwrap();
        let admission = guard
            .as_ref()
            .expect("pool configures each device before use");
        let policy = admission.policy;
        let info = self.info();
        RdmaDeviceLoad {
            device: info.name.clone(),
            connections,
            read_wr_limit: policy.read_wrs,
            read_wrs_in_use: policy.read_wrs - admission.read_permits.available_permits() as u32,
            read_bytes_per_sec_limit: (policy.ratio != 0.0)
                .then(|| info.ports.iter().filter_map(|port| policy.rate(port)).sum()),
        }
    }

    fn install_info(&self, info: DeviceInfo) {
        // Serialize with QP setup so it can't cache a stale rate after a
        // refresh. Retain each limiter and its outstanding reservations.
        let guard = self.admission.lock().unwrap();
        if let Some(admission) = guard.as_ref() {
            for (&number, limiter) in &admission.ports {
                let rate = info
                    .ports
                    .iter()
                    .find(|p| p.port_num == number)
                    .and_then(|p| admission.policy.rate(p));
                limiter.update_rate(rate);
            }
        }
        self.info.store(Arc::new(info));
    }

    /// Refreshes the cached device info snapshot from the hardware.
    ///
    /// GID filtering (RoCE v2 loopback / link-local) happens at collection
    /// time inside [`ActiveDevice::query_device_info`].
    pub fn refresh_port_attrs(&self) -> ruapc_rdma::Result<()> {
        self.install_info(self.inner.query_device_info()?);
        Ok(())
    }
}

impl std::fmt::Debug for RdmaDevice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RdmaDevice")
            .field("index", &self.index)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use ruapc_rdma::{LinkLayer, ibv_port_attr, ibv_port_state};

    use super::*;
    use crate::rdma::test_utils::open_rdma_device;

    #[test]
    fn test_rdma_device_debug_format() {
        let rdma = RdmaDevice::new(3, open_rdma_device());
        let debug = format!("{rdma:?}");
        assert!(debug.contains("RdmaDevice"));
    }

    #[test]
    fn test_rdma_device_index_and_inner() {
        let rdma = RdmaDevice::new(42, open_rdma_device());
        assert_eq!(rdma.index(), 42);
        // context() and pd() should not panic.
        let _ = rdma.context();
        let _ = rdma.pd();
    }

    fn port(port_num: u8, active_width: u8, active_speed: u8) -> Port {
        Port {
            port_num,
            port_attr: ibv_port_attr {
                state: ibv_port_state::IBV_PORT_ACTIVE,
                link_layer: LinkLayer::Ethernet,
                active_width,
                active_speed,
                ..Default::default()
            },
            gids: Vec::new(),
        }
    }

    #[test]
    fn link_changes_reprice_existing_qps_without_creating_new_credits() {
        let rdma = RdmaDevice::new(0, open_rdma_device());
        rdma.configure_admission(&RdmaRemoteMemoryConfig::default())
            .unwrap();
        let mut info = DeviceInfo {
            ports: vec![port(1, 2, 64), port(2, 1, 32)], // 200 and 25 Gb/s
            ..Default::default()
        };
        rdma.install_info(info.clone());
        let (credits, a) = rdma.admission(1).unwrap();
        let (other, b) = rdma.admission(2).unwrap();
        assert!(Arc::ptr_eq(&credits, &other));
        assert_eq!(a.rate(), Some(23_750_000_000));
        assert_eq!(b.rate(), Some(2_968_750_000));
        assert_eq!(rdma.load(0).read_bytes_per_sec_limit, Some(26_718_750_000));

        let _busy = credits.try_acquire_many(32).unwrap();
        info.ports[0].port_attr.state = ibv_port_state::IBV_PORT_DOWN;
        rdma.install_info(info.clone());
        assert!(rdma.admission(1).is_err());
        assert_eq!(a.rate(), None);
        assert_eq!(rdma.load(0).read_bytes_per_sec_limit, b.rate());

        info.ports = vec![port(1, 1, 0)];
        rdma.install_info(info.clone());
        assert!(rdma.admission(1).is_err());
        assert_eq!(a.rate(), None);
        assert_eq!(b.rate(), None);
        assert_eq!(rdma.load(0).read_bytes_per_sec_limit, Some(0));

        info.ports[0] = port(1, 2, 32); // 100 Gb/s
        rdma.install_info(info);
        let (same, updated) = rdma.admission(1).unwrap();
        assert_eq!(same.available_permits(), 0);
        assert!(Arc::ptr_eq(&a, &updated));
        assert_eq!(a.rate(), Some(11_875_000_000));
        assert_eq!(rdma.load(0).read_bytes_per_sec_limit, a.rate());
    }

    #[test]
    fn disabled_shaping_still_bounds_reads_with_unknown_link_speed() {
        let rdma = RdmaDevice::new(0, open_rdma_device());
        rdma.configure_admission(&RdmaRemoteMemoryConfig {
            max_inflight_read_wrs: 7,
            bandwidth_limit_ratio: 0.0,
            ..Default::default()
        })
        .unwrap();
        rdma.install_info(DeviceInfo {
            ports: vec![port(1, 1, 0)],
            ..Default::default()
        });
        let (credits, limiter) = rdma.admission(1).unwrap();
        assert_eq!(credits.available_permits(), 7);
        assert_eq!(limiter.rate(), Some(0));
        assert_eq!(rdma.load(0).read_bytes_per_sec_limit, None);
    }

    #[test]
    fn shared_device_never_reissues_its_read_budget() {
        let rdma = RdmaDevice::new(0, open_rdma_device());
        let config = RdmaRemoteMemoryConfig::default();
        assert!(rdma.admission(1).is_err());
        rdma.configure_admission(&config).unwrap();
        rdma.install_info(DeviceInfo {
            ports: vec![port(1, 2, 64)],
            ..Default::default()
        });
        let (first, a) = rdma.admission(1).unwrap();
        let held = first.try_acquire_many(32).unwrap();
        rdma.configure_admission(&config).unwrap();
        let (second, b) = rdma.admission(1).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert!(Arc::ptr_eq(&first, &second));
        assert!(second.try_acquire().is_err());
        assert_eq!(rdma.load(0).read_wrs_in_use, 32);
        drop(held);
        assert_eq!(second.available_permits(), 32);

        let mut different = config.clone();
        different.bandwidth_limit_ratio = 0.5;
        assert!(rdma.configure_admission(&different).is_err());
        different = config;
        different.max_inflight_read_wrs = 64;
        assert!(rdma.configure_admission(&different).is_err());
        assert_eq!(rdma.load(0).read_wr_limit, 32);
    }
}
