//! Offline-friendly, read-only client for the local daemon's admin socket.
#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("ruapcctl requires Linux");
    std::process::exit(1);
}

#[cfg(target_os = "linux")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use clap::Parser;
    linux::Args::parse().run().await
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{collections::HashMap, io, path::PathBuf, time::Duration};

    use clap::{Parser, ValueEnum};
    use ruapc::managed::admin::{MAX_REPORT, Snapshot};
    use tokio::{io::AsyncReadExt, net::UnixStream, time};

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

    #[derive(Clone, Copy, ValueEnum)]
    enum Command {
        Stats,
        /// Fail on an unresponsive daemon or missing or expired worker probe.
        Health,
        Devices,
        Clients,
        Connections,
        Metrics,
    }

    #[derive(Parser)]
    #[command(about = "Inspect a local ruapcd without starting an SDK or opening an RDMA device")]
    pub(super) struct Args {
        /// Path passed to ruapcd --admin-sock.
        #[arg(long)]
        sock: PathBuf,
        #[arg(value_enum, default_value_t = Command::Stats)]
        command: Command,
        /// Print JSON with daemon-local IDs. The stats view returns the complete snapshot.
        #[arg(long)]
        json: bool,
        /// Sample twice to display rates in the text stats, clients and devices views.
        #[arg(long, default_value_t = 0, conflicts_with = "json")]
        sample_ms: u64,
    }

    impl Args {
        async fn snapshot(&self) -> Result<Snapshot> {
            time::timeout(Duration::from_secs(3), async {
                let socket = UnixStream::connect(&self.sock).await?;
                let mut bytes = Vec::new();
                socket.take(MAX_REPORT + 1).read_to_end(&mut bytes).await?;
                if bytes.len() as u64 > MAX_REPORT {
                    return Err(io::Error::other("oversized admin snapshot").into());
                }
                Ok(serde_json::from_slice(&bytes)?)
            })
            .await?
        }

        pub(super) async fn run(self) -> Result<()> {
            if self.sample_ms != 0
                && !matches!(
                    self.command,
                    Command::Stats | Command::Clients | Command::Devices
                )
            {
                return Err("--sample-ms applies to stats, devices and clients".into());
            }
            let current = self.snapshot().await?;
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
                let next = self.snapshot().await?;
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
    fn group_numbers() -> impl FnMut(u64) -> usize {
        let mut groups = HashMap::new();
        move |key| {
            let next = groups.len() + 1;
            *groups.entry(key).or_insert(next)
        }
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
            println!("DEVICE\tQP_COUNT\tREAD_WR\tLIMIT_B/s\tREAD_BYTES\tREAD_Gb/s\tRATE_LIMITED");
            for d in &self.view.rdma.devices {
                let metric = |report: &Snapshot, name: &str| {
                    report
                        .metrics
                        .iter()
                        .find(|s| s.name == name && s.labels.get("device") == Some(&d.device))
                        .map(|s| s.value)
                };
                let bytes = |report: &Snapshot| metric(report, "ruapc.rdma.read.bytes.total");
                println!(
                    "{}\t{}\t{}/{}\t{}\t{}\t{}\t{}",
                    d.device,
                    d.connections,
                    d.read_wrs_in_use,
                    d.read_wr_limit,
                    show(d.read_bytes_per_sec_limit),
                    show(bytes(self.view)),
                    self.rate(self.previous.and_then(bytes), bytes(self.view), 8e-9),
                    show(metric(self.view, "ruapc.rdma.read.rate_limited.total"))
                );
            }
        }

        fn clients(&self) {
            let mut account = group_numbers();
            println!(
                "ID\tACCOUNT\tPID\tSLOTS\tAPP_BYTES\tSTAGING_BYTES\tRX_BYTES\tADMITTED\tADMITTED/s\tREJECTED"
            );
            for c in &self.view.clients {
                let before = self.previous.and_then(|s| {
                    let index = s.clients.binary_search_by_key(&c.id, |row| row.id).ok()?;
                    s.clients[index].admitted
                });
                println!(
                    "{}\tA{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                    c.id,
                    account(c.account),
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
            let mut session = group_numbers();
            println!("SESSION\tQPN\tLOCAL\tREMOTE\tPHASE\tHEALTHY\tSUSPECT\tSTALLED\tSTALLS\tPEER");
            for p in &view.rdma.paths {
                println!(
                    "S{}\t{}\t{}/{}\t{}/{}\t{:?}\t{}\t{}\t{}\t{}\t{}",
                    session(p.session_id),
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
                    show(p.peer.as_ref())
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
}
