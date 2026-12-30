//! Handles live on the local port limiter. A device label aggregates all
//! its ports, peers and CQ shards without a lookup on a posting path.
use metrics::{Counter, Histogram, counter, histogram};
use std::time::Instant;

#[derive(Debug)]
pub(super) struct ReadMetrics {
    pub posted: Counter,
    pub bytes: Counter,
    pub rate_limited: Counter,
    pub peer_read_slot: Histogram,
    pub remote_write_slot: Histogram,
    pub send_bandwidth: Histogram,
    pub credit_rpc: Histogram,
    pub bandwidth: Histogram,
    pub sq: Histogram,
    pub nic: Histogram,
    pub completion: Histogram,
}

impl ReadMetrics {
    pub(super) fn new(device: &str) -> Self {
        let stage = |stage: &'static str| histogram!("ruapc.rdma.read.wait.seconds", "device" => device.to_owned(), "stage" => stage);
        Self {
            posted: counter!("ruapc.rdma.read.posted.total", "device" => device.to_owned()),
            bytes: counter!("ruapc.rdma.read.bytes.total", "device" => device.to_owned()),
            rate_limited: counter!("ruapc.rdma.read.rate_limited.total", "device" => device.to_owned()),
            peer_read_slot: stage("peer_read_slot"),
            remote_write_slot: stage("remote_write_slot"),
            send_bandwidth: stage("send_bandwidth"),
            credit_rpc: stage("credit_rpc"),
            bandwidth: stage("bandwidth"),
            sq: stage("sq"),
            nic: stage("nic"),
            completion: stage("completion"),
        }
    }
}

/// Include elapsed waits when a deadline, cancellation or path closure
/// interrupts the operation. Dropping a timer releases no resource.
pub(super) struct Wait<'a>(&'a Histogram, Instant);

impl<'a> Wait<'a> {
    pub(super) fn start(histogram: &'a Histogram) -> Self {
        Self(histogram, Instant::now())
    }

    pub(super) fn if_pending(histogram: &'a Histogram, ready: Instant) -> Option<Self> {
        let now = Instant::now();
        (now < ready).then(|| Self(histogram, now))
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        self.0.record(self.1.elapsed().as_secs_f64());
    }
}
