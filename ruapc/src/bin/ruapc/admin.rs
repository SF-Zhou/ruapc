//! Read-only diagnostics over the local ruapcd control socket.

use std::{collections::HashMap, path::PathBuf, time::Duration};

use clap::ValueEnum;
use ruapc::managed::diagnostics::{self, Snapshot};
use tokio::time;

use super::Result;

#[derive(Clone, Copy, ValueEnum)]
enum Command {
    /// Show daemon totals, devices and clients.
    Stats,
    /// Fail on an unresponsive daemon or missing or expired worker probe.
    Health,
    /// Show QP counts, remote memory limits and throughput per device.
    Devices,
    /// Show each client's memory and admission counters. A1, A2, ... group clients by scheduling account.
    Clients,
    /// Show paths, stalls and requested QoS. S1, S2, ... group paths by session.
    Connections,
    /// Show the daemon's cumulative metrics.
    Metrics,
}

#[derive(clap::Parser)]
#[command(
    bin_name = "ruapc admin",
    about = "Inspect a local ruapcd through its control socket"
)]
#[command(after_help = "Try ruapc admin clients --ruapcd /run/ruapc/manager.sock --sample 1s")]
pub(super) struct Args {
    /// Control socket of a local ruapcd. Defaults to RUAPC_RUAPCD.
    #[arg(long, value_name = "PATH")]
    ruapcd: Option<PathBuf>,
    #[arg(value_enum, value_name = "VIEW", default_value_t = Command::Stats)]
    command: Command,
    /// Print JSON with daemon-local IDs. The stats view returns the complete snapshot.
    #[arg(long)]
    json: bool,
    /// Time between rate samples in text stats, clients and devices. Use 0s for a single snapshot.
    #[arg(
        long = "sample", conflicts_with = "json", value_name = "DURATION",
        default_value = "0s", value_parser = ruapc::units::milliseconds::<u64>
    )]
    sample_ms: u64,
}

impl Args {
    pub(super) async fn run(self) -> Result<()> {
        if self.sample_ms != 0
            && !matches!(
                self.command,
                Command::Stats | Command::Clients | Command::Devices
            )
        {
            return Err("--sample applies to stats, devices and clients".into());
        }
        let path = self
            .ruapcd
            .or_else(super::ruapcd_from_env)
            .ok_or("pass --ruapcd PATH or set RUAPC_RUAPCD")?;
        let snapshot = async || {
            diagnostics::snapshot(&path)
                .await
                .map_err(|err| format!("cannot query {}: {err}", path.display()))
        };
        let current = snapshot().await?;
        if matches!(self.command, Command::Health) {
            let ok = current.watchdog_ms == 0
                || current
                    .last_worker_probe_age_ms
                    .is_some_and(|age| age < u64::from(current.watchdog_ms));
            if self.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "responsive": ok, "watchdog_ms": current.watchdog_ms,
                        "last_worker_probe_age_ms": current.last_worker_probe_age_ms,
                    })
                );
            } else {
                println!(
                    "responsive={ok} watchdog_ms={} last_worker_probe_age_ms={}",
                    current.watchdog_ms,
                    show(current.last_worker_probe_age_ms)
                );
            }
            return if ok {
                Ok(())
            } else {
                Err("no recent worker probe".into())
            };
        }
        if self.json {
            let output = match self.command {
                Command::Stats | Command::Health => serde_json::to_string(&current),
                Command::Clients => serde_json::to_string(&current.clients),
                Command::Devices => serde_json::to_string(&current.rdma.devices),
                Command::Connections => serde_json::to_string(&current.rdma.paths),
                Command::Metrics => serde_json::to_string(&current.metrics),
            };
            println!("{}", output?);
            return Ok(());
        }
        let (previous, view) = if self.sample_ms != 0 {
            time::sleep(Duration::from_millis(self.sample_ms)).await;
            let next = snapshot().await?;
            if next.instance != current.instance || next.uptime_ns <= current.uptime_ns {
                return Err("manager changed between samples".into());
            }
            (Some(current), next)
        } else {
            (None, current)
        };
        let report = Report {
            view: &view,
            previous: previous.as_ref(),
        };
        match self.command {
            Command::Stats => {
                Report::summary(&view);
                report.devices();
                report.clients();
            }
            Command::Devices => report.devices(),
            Command::Clients => report.clients(),
            Command::Connections => Report::connections(&view),
            Command::Metrics => Report::metrics(&view),
            Command::Health => unreachable!("handled before sampling"),
        }
        Ok(())
    }
}

struct Report<'a> {
    view: &'a Snapshot,
    previous: Option<&'a Snapshot>,
}

// Text tables only need to show which rows belong together. Give each
// group a label in first-seen order, scoped to this table.
fn grouped_rows<T>(rows: &[T], key: impl Fn(&T) -> u64) -> impl Iterator<Item = (&T, usize)> {
    let mut groups = HashMap::new();
    rows.iter().map(move |row| {
        let next = groups.len() + 1;
        let number = *groups.entry(key(row)).or_insert(next);
        (row, number)
    })
}

impl Report<'_> {
    fn rate(&self, before: Option<u64>, after: Option<u64>, scale: f64) -> String {
        let delta = before.zip(after).and_then(|(a, b)| b.checked_sub(a));
        if let (Some(old), Some(delta)) = (self.previous, delta) {
            let secs = (self.view.uptime_ns - old.uptime_ns) as f64 / 1e9;
            format!("{:.2}", delta as f64 * scale / secs)
        } else {
            "-".into()
        }
    }

    fn summary(view: &Snapshot) {
        println!(
            "pid={} uptime_s={} clients={} workers={} lanes_per_sdk={} watchdog_ms={}",
            view.pid,
            view.uptime_ns / 1_000_000_000,
            view.clients.len(),
            view.workers,
            view.lanes,
            view.watchdog_ms
        );
        println!(
            "application_bytes={} staging_bytes={} rx_bytes={} transport_bytes={} paths={} cq_shards={}",
            view.application_bytes,
            view.staging_bytes,
            view.rx_bytes,
            view.transport_bytes,
            view.rdma.paths.len(),
            view.rdma.completion_queues.len()
        );
    }

    fn devices(&self) {
        println!(
            "DEVICE\tQP_COUNT\tREAD_WR\tREMOTE_WRITE\tPEER_READ\tLIMIT_B/s\tREAD_BYTES\tREAD_Gb/s\tRATE_LIMITED"
        );
        for d in &self.view.rdma.devices {
            let metric = |report: &Snapshot, name: &str| {
                report
                    .metrics
                    .iter()
                    .find(|s| s.name == name && s.labels.get("device") == Some(&d.device))
                    .map(|s| s.value)
            };
            let bytes = |report: &Snapshot| metric(report, "ruapc.rdma.read.bytes.total");
            let peer_reads = match d.peer_read_limit {
                0 => "off".into(),
                limit => format!("{}/{limit}", d.peer_reads_in_use),
            };
            println!(
                "{}\t{}\t{}/{}\t{}/{}\t{peer_reads}\t{}\t{}\t{}\t{}",
                d.device,
                d.connections,
                d.read_wrs_in_use,
                d.read_wr_limit,
                d.remote_writes_in_use,
                d.remote_write_limit,
                show(d.read_bytes_per_sec_limit),
                show(bytes(self.view)),
                self.rate(self.previous.and_then(bytes), bytes(self.view), 8e-9),
                show(metric(self.view, "ruapc.rdma.read.rate_limited.total"))
            );
        }
    }

    fn clients(&self) {
        println!(
            "ID\tACCOUNT\tPID\tSLOTS\tAPP_BYTES\tSTAGING_BYTES\tRX_BYTES\tADMITTED\tADMITTED/s\tREJECTED"
        );
        for (c, group) in grouped_rows(&self.view.clients, |c| c.account) {
            let before = self.previous.and_then(|s| {
                let index = s.clients.binary_search_by_key(&c.id, |row| row.id).ok()?;
                s.clients[index].admitted
            });
            println!(
                "{}\tA{group}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                c.id,
                show(c.pid),
                c.slots,
                c.application_bytes,
                c.staging_bytes,
                c.rx_bytes,
                show(c.admitted),
                self.rate(before, c.admitted, 1.0),
                show(c.rejected)
            );
        }
    }

    fn connections(view: &Snapshot) {
        println!(
            "SESSION\tQPN\tLOCAL\tREMOTE\tPHASE\tHEALTHY\tSUSPECT\tSTALLED\tSTALLS\tPEER\tSL\tTC"
        );
        for (p, group) in grouped_rows(&view.rdma.paths, |p| p.session_id) {
            println!(
                "S{group}\t{}\t{}/{}\t{}/{}\t{:?}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                p.qp_num,
                p.path.local.device,
                p.path.local.port_num,
                p.path.remote.device,
                p.path.remote.port_num,
                p.phase,
                p.healthy,
                p.suspect,
                p.stalled,
                p.stall_count,
                show(p.peer.as_ref()),
                p.qos.service_level,
                p.qos.traffic_class,
            );
        }
    }

    fn metrics(view: &Snapshot) {
        println!("METRIC\tLABELS\tVALUE_OR_SUM\tCOUNT");
        for row in &view.metrics {
            let labels = row
                .labels
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",");
            let value = if row.name.ends_with(".seconds") {
                format!("{:.9}", row.value as f64 / 1e9)
            } else {
                row.value.to_string()
            };
            println!("{}\t{}\t{}\t{}", row.name, labels, value, show(row.count));
        }
    }
}

fn show(value: Option<impl ToString>) -> String {
    value.map(|v| v.to_string()).unwrap_or_else(|| "-".into())
}

#[test]
fn sample_interval_requires_units_and_text_output() {
    use clap::Parser as _;

    let args = Args::try_parse_from(["admin", "--sample=1s"]).unwrap();
    assert_eq!(args.sample_ms, 1000);
    assert!(Args::try_parse_from(["admin", "--sample=1s", "--json"]).is_err());
    assert!(Args::try_parse_from(["admin", "--sample=1000"]).is_err());
}
