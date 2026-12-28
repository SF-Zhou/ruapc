//! Keep the same client and server audit across all injections. Quiesce
//! between faults so residual work is observable independently of recovery.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    num::NonZeroU32,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use hdrhistogram::Histogram;
#[cfg(target_os = "linux")]
use ruapc::managed::test_utils::Daemon;
use ruapc::{Client, Context, Endpoint, ErrorKind, Transport};
use serde_json::json;
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};

use super::{
    Command, Fault, LIMIT, PATHS, Result, config,
    observation::View,
    receive, request,
    workload::{Ledger, Worker},
};

#[derive(clap::Args)]
pub(super) struct Options {
    #[arg(long)]
    device: String,
    /// Launch a private daemon and sample its read-only admin socket.
    #[cfg(target_os = "linux")]
    #[arg(long)]
    ruapcd: Option<String>,
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u16).range(4..=256))]
    workers: u16,
    #[arg(long, default_value_t = 1 << 20)]
    bytes: usize,
    #[arg(long, value_delimiter = ',', default_value = "one,all,restart,pause")]
    faults: Vec<Fault>,
    #[arg(long, default_value = "1")]
    cycles: NonZeroU32,
}

struct Owner {
    ctx: Context,
    // Drop the SDK before its daemon.
    #[cfg(target_os = "linux")]
    daemon: Option<Daemon>,
}

impl Owner {
    async fn sample(&self) -> Result<View> {
        #[cfg(target_os = "linux")]
        if let Some(daemon) = &self.daemon {
            return timeout(Duration::from_secs(3), View::managed(&daemon.sock)).await?;
        }
        View::local(&self.ctx.state).await
    }

    async fn idle(&self, baseline: Option<&Pair>) -> Result<Pair> {
        let start = Instant::now();
        loop {
            let local = self.sample().await?;
            let remote: View = request(Command::Status)?;
            if start.elapsed() > LIMIT {
                return Err(format!("resources did not settle: {local:?} {remote:?}").into());
            }
            if local.settled(baseline.map(|p| &p.local))
                && remote.settled(baseline.map(|p| &p.remote))
            {
                return Ok(Pair { local, remote });
            }
            sleep(Duration::from_millis(10)).await;
        }
    }
}

#[derive(serde::Serialize)]
struct Pair {
    local: View,
    remote: View,
}

#[derive(Default)]
struct Phase {
    injected: OnceLock<Fault>,
    acknowledged: AtomicBool,
    stop: AtomicBool,
}

impl Phase {
    fn tolerates(&self, kind: &ErrorKind) -> bool {
        match self.injected.get() {
            None => false,
            // Changing routes during admission costs a retry. With none
            // available, a stalled QP can yield ConnectionClosed. The final
            // audit also requires these calls to have no handler entry.
            Some(Fault::Pause) => *kind == ErrorKind::ConnectionClosed,
            Some(Fault::One | Fault::All | Fault::Restart) => matches!(
                kind,
                ErrorKind::Timeout
                    | ErrorKind::ConnectionClosed
                    | ErrorKind::TcpConnectFailed
                    | ErrorKind::TcpSendMsgFailed
                    | ErrorKind::TcpRecvMsgFailed
                    | ErrorKind::RdmaSessionGone
                    | ErrorKind::RdmaReadTimeout
                    | ErrorKind::RdmaSendFailed
                    | ErrorKind::RdmaRecvFailed
            ),
        }
    }
}

#[derive(Default)]
struct Progress {
    ready: AtomicBool,
    first_ok: OnceLock<Instant>,
}

#[derive(Default)]
struct Record {
    count: u64,
    failures: Vec<u64>,
    pause_failures: Vec<u64>,
}

struct Stats {
    name: &'static str,
    latency: Histogram<u64>,
    errors: BTreeMap<String, u64>,
}

async fn traffic(
    ctx: Context,
    mut worker: Worker,
    mut record: Record,
    phase: Arc<Phase>,
    progress: Arc<Progress>,
) -> Result<(Record, Stats)> {
    let client = Client {
        max_retries: 0,
        ..Default::default()
    };
    let mut stats = Stats {
        name: worker.name(),
        latency: Histogram::new(3)?,
        errors: BTreeMap::new(),
    };
    loop {
        // A request started after the controller observed complete recovery
        // must succeed on each worker, even if it succeeded on a survivor earlier.
        let final_check = phase.stop.load(Ordering::Acquire);
        let after = phase.acknowledged.load(Ordering::Acquire);
        let sent = Instant::now();
        let seq = record.count;
        record.count += 1;
        match worker.call(&client, &ctx, seq).await {
            Ok(()) => {
                let now = Instant::now();
                if after {
                    progress.first_ok.get_or_init(|| now);
                }
                progress.ready.store(true, Ordering::Release);
                stats.latency.record((now - sent).as_nanos() as u64)?;
                if final_check {
                    break;
                }
            }
            Err(e) if !final_check && phase.tolerates(&e.kind) => {
                if phase.injected.get() == Some(&Fault::Pause) {
                    record.pause_failures.push(seq);
                }
                record.failures.push(seq);
                *stats.errors.entry(format!("{:?}", e.kind)).or_default() += 1;
                sleep(Duration::from_millis(1)).await;
            }
            Err(e) => {
                return Err(format!(
                    "{} sequence {seq}, acknowledged={after}, final_check={final_check}: {e:?}",
                    worker.name()
                )
                .into());
            }
        }
    }
    Ok((record, stats))
}

fn summarize(stats: Vec<Stats>) -> Result<serde_json::Value> {
    let mut groups = BTreeMap::new();
    for stats in stats {
        // Merge histograms across workers before computing percentiles.
        let group = match groups.entry(stats.name) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(stats);
                continue;
            }
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        };
        group.latency.add(&stats.latency)?;
        for (kind, count) in stats.errors {
            *group.errors.entry(kind).or_default() += count;
        }
    }
    let mut report = serde_json::Map::new();
    for (name, group) in groups {
        let micros = |p| group.latency.value_at_quantile(p) as f64 / 1_000.;
        report.insert(
            name.into(),
            json!({"ok":group.latency.len(), "errors":group.errors,
            "p50_us":micros(0.50), "p99_us":micros(0.99), "p999_us":micros(0.999)}),
        );
    }
    Ok(report.into())
}

async fn exercise(
    owner: &Owner,
    bytes: usize,
    records: &mut [Record],
    baseline: &Pair,
    fault: Fault,
    cycle: u32,
    mode: &str,
) -> Result<Pair> {
    let phase = Arc::new(Phase::default());
    let mut progress = Vec::new();
    let mut tasks = JoinSet::new();
    for (id, record) in records.iter_mut().enumerate() {
        let worker = Worker::new(&owner.ctx, id, bytes)?;
        let state = Arc::new(Progress::default());
        let run = traffic(
            owner.ctx.clone(),
            worker,
            std::mem::take(record),
            phase.clone(),
            state.clone(),
        );
        tasks.spawn(async move { (id, run.await.map_err(|e| format!("worker {id}: {e}"))) });
        progress.push(state);
    }

    let warmup = Instant::now();
    let (before, remote) = loop {
        tokio::select! {
            Some(result) = tasks.join_next() => {
                result?.1?;
                return Err("worker stopped before injection".into());
            }
            () = sleep(Duration::from_millis(5)) => {}
        }
        if warmup.elapsed() > LIMIT {
            return Err("mixed workload never became ready".into());
        }
        if warmup.elapsed() < Duration::from_millis(250)
            || !progress.iter().all(|p| p.ready.load(Ordering::Acquire))
        {
            continue;
        }
        // Wait out transient suspicion under load, but do not hide a lost
        // member or a new session between the previous idle check and injection.
        let local = owner.sample().await?;
        let remote: View = request(Command::Status)?;
        if local.changed(&baseline.local) || remote.changed(&baseline.remote) {
            return Err(format!("paths changed during warmup: {local:?} {remote:?}").into());
        }
        if local.covered() && remote.covered() {
            break (local, remote);
        }
    };
    let start = Instant::now();
    phase.injected.set(fault).unwrap();
    let closed: usize = request(Command::Inject {
        fault,
        session: remote.session.unwrap(),
    })?;
    let ack = start.elapsed();
    let expected = match fault {
        Fault::Pause => 0,
        Fault::One => 1,
        Fault::All | Fault::Restart => PATHS,
    };
    if closed != expected {
        return Err(format!("unexpected number of faulted paths: {closed}").into());
    }
    phase.acknowledged.store(true, Ordering::Release);

    let mut suspect = None;
    let mut detected = None;
    let mut covered = None;
    let mut restored = false;
    loop {
        let view = owner.sample().await?;
        let elapsed = start.elapsed();
        if elapsed > LIMIT {
            break;
        }
        if fault == Fault::Pause && view.changed(&before) {
            return Err(format!("pause lost a path: {before:?} -> {view:?}").into());
        }
        // Routing can avoid a suspect path well before membership changes.
        if view.suspect != 0 {
            suspect.get_or_insert(elapsed);
        }
        if view.detected(&before, fault) {
            detected.get_or_insert(elapsed);
        }
        // A few outstanding calls may never fill a SEND window. In that
        // case a pause can preserve every QP without arming a stall clock.
        let resumed = progress.iter().all(|p| p.first_ok.get().is_some());
        if view.recovered(&before, fault) && (fault != Fault::Pause || resumed) {
            covered.get_or_insert(elapsed);
            if resumed {
                restored = true;
                break;
            }
        }
        if let Some(result) = tasks.try_join_next() {
            result?.1?;
            return Err("worker stopped during injection".into());
        }
        sleep(Duration::from_millis(5)).await;
    }
    // Drain and final verification cannot supply missing recovery milestones.
    let successes = progress
        .iter()
        .filter_map(|p| p.first_ok.get())
        .map(|t| *t - start)
        .filter(|elapsed| *elapsed <= LIMIT);
    let all = successes.clone().count() == progress.len();
    let first = successes.min();
    phase.stop.store(true, Ordering::Release);
    let mut stats = Vec::new();
    timeout(LIMIT, async {
        while let Some(result) = tasks.join_next().await {
            let (id, outcome) = result?;
            let (record, summary) = outcome?;
            records[id] = record;
            stats.push(summary);
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await??;
    let idle = owner.idle(Some(baseline)).await;
    let reclaimed = idle.as_ref().ok().map(|_| start.elapsed());
    let ms = |duration: Duration| duration.as_micros() as f64 / 1000.;
    println!(
        "{}",
        json!({
            "mode":mode, "fault":fault, "cycle":cycle, "fault_ms":0,
            "ack_ms":ms(ack), "suspect_ms":suspect.map(ms), "detection_ms":detected.map(ms),
            "first_success_ms":first.map(ms), "all_workers_recovered":all, "restored":restored,
            "coverage_ms":covered.map(ms), "reclaimed_ms":reclaimed.map(ms),
            "workloads":summarize(stats)?, "before":{"local":before, "remote":remote},
            "resources":idle.as_ref().ok(),
        })
    );
    let idle = idle?;
    if !restored
        || !all
        || (fault != Fault::Pause && detected.is_none())
        || covered.is_none()
        || !idle.local.recovered(&before, fault)
        || !idle.remote.recovered(&remote, fault)
    {
        return Err("failed to restore the expected session and path coverage".into());
    }
    Ok(idle)
}

pub(super) async fn run(opts: Options) -> Result<()> {
    let address: SocketAddr = receive()?;
    let network = config(opts.device);
    #[cfg(target_os = "linux")]
    let daemon = match &opts.ruapcd {
        Some(path) => Some(Daemon::with_admin(path, &network).await),
        None => None,
    };
    #[cfg(target_os = "linux")]
    let network = ruapc::SocketPoolConfig {
        rdma_manager_sock: daemon.as_ref().map(|d| d.sock.clone()),
        ..network
    };
    #[cfg(not(target_os = "linux"))]
    let mode = "direct";
    #[cfg(target_os = "linux")]
    let mode = if daemon.is_some() {
        "managed"
    } else {
        "direct"
    };
    let ctx = Context::create(&network)?.with_endpoint(Endpoint::rdma(Transport::TCP, [address])?);
    let owner = Owner {
        ctx,
        #[cfg(target_os = "linux")]
        daemon,
    };
    let mut records: Vec<_> = (0..opts.workers).map(|_| Record::default()).collect();
    let client = Client {
        max_retries: 0,
        ..Default::default()
    };
    Worker::new(&owner.ctx, 0, opts.bytes)?
        .call(&client, &owner.ctx, 0)
        .await?;
    records[0].count = 1;
    let mut baseline = owner.idle(None).await?;
    println!(
        "{}",
        json!({"mode":mode, "baseline":baseline, "workers":opts.workers,
        "bytes":opts.bytes, "max_retries":0})
    );
    for cycle in 1..=opts.cycles.get() {
        for &fault in &opts.faults {
            baseline = exercise(
                &owner,
                opts.bytes,
                &mut records,
                &baseline,
                fault,
                cycle,
                mode,
            )
            .await
            .map_err(|e| format!("{mode} cycle {cycle} {fault:?}: {e}"))?;
        }
    }

    let ledger: Ledger = request(Command::Finish)?;
    let issued = records.iter().map(|r| r.count).sum::<u64>();
    let failed = records.iter().map(|r| r.failures.len()).sum::<usize>();
    for (id, record) in records.iter().enumerate() {
        for &seq in &record.pause_failures {
            if ledger.entered(id, seq) {
                return Err(format!(
                    "worker {id} sequence {seq} failed after handler entry during a pause"
                )
                .into());
            }
        }
    }
    let results: Vec<_> = records.into_iter().map(|r| (r.count, r.failures)).collect();
    let entered = ledger.verify(&results)?;
    println!(
        "{}",
        json!({"mode":mode, "issued":issued, "failed":failed,
        "failed_after_entry":entered, "audit":"passed"})
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_allow_transport_failures_consistent_with_the_injection() {
        for fault in [Fault::One, Fault::All, Fault::Restart, Fault::Pause] {
            let phase = Phase::default();
            assert!(!phase.tolerates(&ErrorKind::ConnectionClosed));
            phase.injected.set(fault).unwrap();
            assert!(phase.tolerates(&ErrorKind::ConnectionClosed));
            assert_eq!(phase.tolerates(&ErrorKind::Timeout), fault != Fault::Pause);
            assert!(!phase.tolerates(&ErrorKind::InvalidArgument));
        }
    }
}
