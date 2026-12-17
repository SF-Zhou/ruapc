//! Best-effort Linux CPU placement. Discovery runs only during startup.
//! Keep the kernel free to balance threads across a node's eligible CPUs.

use std::{fs, path::Path, thread};

use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};

use super::{RdmaDevice, RdmaPollingConfig, RdmaSocketPoolConfig};

fn cpu_list(list: &str) -> Option<CpuSet> {
    let mut set = CpuSet::new();
    for range in list.trim().split(',') {
        let (first, last) = range.split_once('-').unwrap_or((range, range));
        let first = first.parse::<usize>().ok()?;
        let last = last.parse::<usize>().ok()?;
        if first > last || last >= CpuSet::MAX_CPU {
            return None;
        }
        for cpu in first..=last {
            set.set(cpu);
        }
    }
    Some(set)
}

fn local_cpus(device: &Path) -> Option<CpuSet> {
    // A negative node number means "unknown". In particular, don't
    // accidentally map a software NIC to node zero.
    let node = fs::read_to_string(device.join("device/numa_node")).ok()?;
    let node = node.trim().parse::<u32>().ok()?;
    let list = fs::read_to_string(format!("/sys/devices/system/node/node{node}/cpulist")).ok()?;
    cpu_list(&list)
}

/// A CPU mask can span multiple devices. Leave headroom for runtime work
/// on top of all CQ threads that may need these CPUs.
#[derive(Clone, Copy)]
pub(super) struct Locality {
    cpus: CpuSet,
    pollers: usize,
}

impl Locality {
    fn eligible(&self, inherited: CpuSet, workers: usize) -> Option<CpuSet> {
        let mut mask = self.cpus;
        for cpu in 0..CpuSet::MAX_CPU {
            if !inherited.is_set(cpu) {
                mask.unset(cpu);
            }
        }
        (mask.count() as usize >= self.pollers.saturating_add(workers)).then_some(mask)
    }

    pub(super) fn apply(self, workers: usize) {
        // A runtime thread may have a more restrictive mask than the
        // startup thread. Always intersect in the thread being placed.
        let Ok(inherited) = sched_getaffinity(None) else {
            return;
        };
        let Some(mask) = self.eligible(inherited, workers) else {
            return;
        };
        if mask != inherited {
            match sched_setaffinity(None, &mask) {
                Ok(()) => tracing::info!(
                    cpus = mask.count(),
                    pollers = self.pollers,
                    "applied RDMA NUMA affinity"
                ),
                Err(error) => tracing::debug!(%error, "keeping inherited CPU affinity"),
            }
        }
    }
}

pub(super) fn poller_locality(
    devices: &[RdmaDevice],
    config: &RdmaPollingConfig,
) -> Vec<Option<Locality>> {
    if !config.numa_affinity {
        return Vec::new();
    }
    let nodes: Vec<_> = devices
        .iter()
        .map(|device| local_cpus(&device.info().ibdev_path))
        .collect();
    per_device(&nodes, config.poll_threads_per_device as usize)
}

fn per_device(nodes: &[Option<CpuSet>], per_nic: usize) -> Vec<Option<Locality>> {
    nodes
        .iter()
        .map(|node| {
            node.map(|cpus| Locality {
                cpus,
                pollers: nodes
                    .iter()
                    .filter(|other| *other == node)
                    .count()
                    .saturating_mul(per_nic),
            })
        })
        .collect()
}

// Before opening the runtime, only count devices that could actually
// participate. Avoid opening a second verbs context and PD for discovery.
// Failure to read sysfs abandons the hint, not normal RDMA discovery.
fn candidate(device: &Path, allow_down: bool) -> Option<bool> {
    for port in fs::read_dir(device.join("ports")).ok()? {
        let port = port.ok()?.path();
        let state = fs::read_to_string(port.join("state")).ok()?;
        match state.trim().split_once(':')?.1.trim() {
            "DOWN" if allow_down => return Some(true),
            "ACTIVE" | "ACTIVE_DEFER" => {
                let layer = fs::read_to_string(port.join("link_layer")).ok()?;
                if matches!(layer.trim(), "Ethernet" | "InfiniBand") {
                    return Some(true);
                }
            }
            _ => {}
        }
    }
    Some(false)
}

fn daemon_locality(config: &RdmaSocketPoolConfig) -> Option<Locality> {
    let devices = ruapc_rdma::DeviceList::available().ok()?;
    let prefer_rxe = std::env::var("RUAPC_PREFER_RXE").is_ok();
    let mut nodes = Vec::new();
    for device in devices.iter() {
        if !config.path.allows_device_name(device.name(), prefer_rxe)
            || !candidate(device.ibdev_path(), config.path.allow_down_ports)?
        {
            continue;
        }
        nodes.push(local_cpus(device.ibdev_path())?);
    }
    combined(&nodes, config.polling.poll_threads_per_device as usize)
}

fn combined(nodes: &[CpuSet], per_nic: usize) -> Option<Locality> {
    let mut cpus = CpuSet::new();
    for local in nodes {
        for cpu in 0..CpuSet::MAX_CPU {
            if local.is_set(cpu) {
                cpus.set(cpu);
            }
        }
    }
    let pollers = nodes.len().saturating_mul(per_nic);
    (pollers > 0).then_some(Locality { cpus, pollers })
}

// Leave some scheduling slack for wakes, allocations and daemon control.
// Filling every eligible CPU with a poller or runtime worker hurts tails.
fn headroom(pollers: usize) -> usize {
    pollers.min(2)
}

fn runtime_workers(parallelism: usize, pollers: usize) -> usize {
    // CQ shards are lazy. Leave at least half of a small CPU quota for
    // dispatch, IPC and control tasks even if many devices are configured.
    let reserve = pollers.saturating_add(headroom(pollers));
    parallelism - reserve.min(parallelism / 2)
}

impl RdmaSocketPoolConfig {
    /// Prepare the standalone Linux daemon before constructing Tokio.
    /// This may narrow the calling thread's CPU affinity to the union
    /// of the selected NICs' NUMA nodes. New threads inherit that mask.
    /// The suggested worker count uses the resulting CPU budget even
    /// when the mask stays unchanged. Setting `TOKIO_WORKER_THREADS`,
    /// disabling spinning or disabling placement skips automatic sizing.
    /// Embedding `managed::serve` never calls this function.
    pub fn prepare_daemon_cpus(&self) -> Option<usize> {
        if !self.polling.numa_affinity {
            return None;
        }
        let placement = daemon_locality(self)?;
        let workers = std::env::var_os("TOKIO_WORKER_THREADS");
        let requested = workers
            .as_ref()
            .and_then(|n| n.to_str()?.parse::<usize>().ok())
            .unwrap_or(1);
        placement.apply(requested.saturating_add(headroom(placement.pollers)));
        if workers.is_some() || self.polling.poll_spin_us == 0 {
            return None;
        }
        let available = thread::available_parallelism().ok()?.get();
        let count = runtime_workers(available, placement.pollers);
        tracing::info!(
            available,
            workers = count,
            pollers = placement.pollers,
            "sized RDMA manager runtime"
        );
        Some(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_cpu_lists_are_bounded_by_the_affinity_abi() {
        let cpus = cpu_list("0-3,5,12-14\n").unwrap();
        assert_eq!(cpus.count(), 8);
        assert!(cpus.is_set(0) && cpus.is_set(5) && cpus.is_set(14));
        assert!(!cpus.is_set(4) && !cpus.is_set(15));
        for invalid in [
            "",
            "3-2",
            "1,2,",
            "1-2-3",
            "-1",
            "0-x",
            &CpuSet::MAX_CPU.to_string(),
        ] {
            assert!(cpu_list(invalid).is_none(), "{invalid:?}");
        }
    }

    #[test]
    fn pollers_account_for_sibling_nics_and_respect_each_parent_mask() {
        let a = cpu_list("0-7");
        let b = cpu_list("8-15");
        let placement = per_device(&[a, None, b, a], 2);
        assert!(placement[1].is_none());
        let first = placement[0].unwrap();
        assert_eq!(first.pollers, 4);
        assert_eq!(placement[3].unwrap().pollers, 4);
        assert_eq!(placement[2].unwrap().pollers, 2);
        let parent = cpu_list("1-4,6,8-10").unwrap();
        assert_eq!(first.eligible(parent, 1), cpu_list("1-4,6"));
        assert_eq!(placement[2].unwrap().eligible(parent, 1), cpu_list("8-10"));
        assert_eq!(first.eligible(parent, 2), None);
        assert_eq!(first.eligible(b.unwrap(), 1), None);
    }

    #[test]
    fn daemon_can_share_a_mask_across_multiple_nodes() {
        let a = cpu_list("0-7").unwrap();
        let b = cpu_list("16-23").unwrap();
        let plan = combined(&[a, a, b], 2).unwrap();
        assert_eq!(plan.pollers, 6);
        let inherited = cpu_list("2-21").unwrap();
        assert_eq!(plan.eligible(inherited, 6), cpu_list("2-7,16-21"));
        assert_eq!(plan.eligible(inherited, 7), None);
        assert!(combined(&[], 1).is_none());
    }

    #[test]
    fn automatic_workers_leave_room_for_pollers_without_starving_the_runtime() {
        assert_eq!(runtime_workers(20, 4), 14);
        assert_eq!(runtime_workers(8, 2), 4);
        assert_eq!(runtime_workers(8, 1), 6);
        assert_eq!(runtime_workers(3, 4), 2);
        assert_eq!(runtime_workers(2, 8), 1);
        assert_eq!(runtime_workers(1, 8), 1);
        let mut config: RdmaSocketPoolConfig = serde_json::from_str("{}").unwrap();
        assert!(config.polling.numa_affinity);
        config.polling.numa_affinity = false;
        assert!(config.prepare_daemon_cpus().is_none());
    }
}
