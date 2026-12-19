//! JSON exchanged over the local read-only admin socket.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[cfg(feature = "rdma")]
pub use super::daemon::admin::Config;
use crate::rdma_report::RdmaPathReport;

pub const MAX_REPORT: u64 = 8 << 20;

#[derive(Serialize, Deserialize)]
pub struct Snapshot {
    pub pid: u32,
    pub instance: u64,
    pub uptime_ns: u64,
    pub lanes: usize,
    pub workers: usize,
    pub watchdog_ms: u32,
    #[serde(default)]
    pub last_worker_probe_age_ms: Option<u64>,
    pub application_bytes: usize,
    pub staging_bytes: usize,
    pub rx_bytes: usize,
    pub transport_bytes: usize,
    pub clients: Vec<ClientLoad>,
    pub rdma: RdmaPathReport,
    pub metrics: Vec<Series>,
}

#[derive(Serialize, Deserialize)]
pub struct ClientLoad {
    pub id: u64,
    pub account: u64,
    pub pid: Option<i32>,
    pub slots: usize,
    pub application_bytes: usize,
    pub staging_bytes: usize,
    pub rx_bytes: usize,
    pub admitted: Option<u64>,
    pub rejected: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub struct Series {
    pub name: String,
    pub labels: BTreeMap<String, String>,
    /// Counter value or histogram sum. Time sums are in nanoseconds.
    pub value: u64,
    pub count: Option<u64>,
}
