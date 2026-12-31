//! Keep the same client and server audit across all injections. Quiesce
//! between faults so residual work is observable independently of recovery.

mod blocked;
mod capacity;
mod isolation;
mod rtr;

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
    observation::{CreditPeaks, Peers, View},
    receive, request,
    workload::{HEALTHY_WORKER, Ledger, Worker},
};

#[derive(clap::Args)]
pub(super) struct Options {
    #[arg(long)]
    device: String,
    /// Cold start with a second server NIC that cannot enter RTR.
    #[arg(long, conflicts_with_all = ["isolation", "faults", "cycles"])]
    rtr: Option<rtr::Mode>,
    /// Measure independent cold clients during a 1ms to 4s RTR block.
    #[arg(
        long = "rtr-block", value_name = "DURATION",
        requires = "rtr", conflicts_with_all = ["workers", "bytes"], value_parser = super::parse_rtr_block
    )]
    rtr_block_ms: Option<u64>,
    #[arg(long, requires = "rtr_block_ms", default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=2))]
    rtr_block_count: u32,
    /// Run a second, healthy echo peer on the same client.
    #[arg(long)]
    isolation: bool,
    /// Exercise a single peer-read credit and a single remote-write slot.
    #[arg(long, conflicts_with = "rtr")]
    source_credits: bool,
    /// Launch a private daemon and sample its diagnostics.
    #[cfg(target_os = "linux")]
    #[arg(long, value_name = "PATH")]
    ruapcd_bin: Option<String>,
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u16).range(4..=256))]
    workers: u16,
    /// Payload length per worker.
    #[arg(long, value_name = "SIZE", default_value = "1MiB", value_parser = ruapc::units::bytes::<usize>)]
    bytes: usize,
    #[arg(long, value_delimiter = ',', default_value = "one,all,restart,pause")]
    faults: Vec<Fault>,
    #[arg(long, default_value = "1")]
    cycles: NonZeroU32,
}

const PRIMARY: char = '>';
const HEALTHY: char = '@';

struct Owner {
    ctx: Context,
    peers: Peers,
    // Drop the SDK before its daemon.
    #[cfg(target_os = "linux")]
    daemon: Option<Daemon>,
}

impl Owner {
    async fn sample(&self) -> Result<View> {
        #[cfg(target_os = "linux")]
        if let Some(daemon) = &self.daemon {
            return timeout(
                Duration::from_secs(3),
                View::managed(&daemon.sock, &self.peers),
            )
            .await?;
        }
        View::local(&self.ctx.state, Some(&self.peers)).await
    }

    async fn snapshot(&self, baseline: Option<&Snapshot>) -> Result<Snapshot> {
        let local = self.sample().await?;
        let remote = request(PRIMARY, Command::Status)?;
        let healthy_remote = self
            .peers
            .healthy
            .as_ref()
            .map(|_| request(HEALTHY, Command::Status))
            .transpose()?;
        let current = Snapshot {
            local,
            remote,
            healthy_remote,
        };
        if let Some(old) = baseline {
            old.check_healthy(&current.local)?;
            if let (Some(previous), Some(now)) = (&old.healthy_remote, &current.healthy_remote)
                && !now.primary.stable_since(&previous.primary)
            {
                return Err(
                    format!("healthy server membership changed: {previous:?} -> {now:?}").into(),
                );
            }
        }
        Ok(current)
    }

    async fn idle(&self, baseline: Option<&Snapshot>) -> Result<Snapshot> {
        let start = Instant::now();
        loop {
            let current = self.snapshot(baseline).await?;
            if start.elapsed() > LIMIT {
                return Err(format!("resources did not settle: {current:?}").into());
            }
            if current.local.settled(baseline.map(|p| &p.local))
                && current.remote.settled(baseline.map(|p| &p.remote))
                && current.healthy_remote.as_ref().is_none_or(|view| {
                    view.settled(baseline.and_then(|p| p.healthy_remote.as_ref()))
                })
            {
                return Ok(current);
            }
            sleep(Duration::from_millis(10)).await;
        }
    }
}

#[derive(Debug, serde::Serialize)]
struct Snapshot {
    local: View,
    remote: View,
    #[serde(skip_serializing_if = "Option::is_none")]
    healthy_remote: Option<View>,
}

impl Snapshot {
    fn check_healthy(&self, local: &View) -> Result<()> {
        if let Some(old) = &self.local.healthy
            && !local
                .healthy
                .as_ref()
                .is_some_and(|now| now.stable_since(old))
        {
            return Err(format!(
                "healthy client membership changed: {old:?} -> {:?}",
                local.healthy
            )
            .into());
        }
        Ok(())
    }
}

#[derive(Default)]
struct Phase {
    baseline: OnceLock<Instant>,
    injected: OnceLock<(Fault, Instant)>,
    acknowledged: AtomicBool,
    cq_blocked: AtomicBool,
    stop: OnceLock<Instant>,
}

impl Phase {
    fn fault(&self) -> Option<Fault> {
        self.injected.get().map(|&(fault, _)| fault)
    }

    fn tolerates(&self, kind: &ErrorKind) -> bool {
        match self.fault() {
            None => false,
            // Changing routes during admission costs a retry. With none
            // available, a stalled QP can yield ConnectionClosed. The final
            // audit also requires these calls to have no handler entry.
            Some(Fault::Pause) => *kind == ErrorKind::ConnectionClosed,
            Some(Fault::One | Fault::Capacity | Fault::All | Fault::Restart) => matches!(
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
    survived: AtomicBool,
}

#[derive(Default)]
struct Record {
    count: u64,
    failures: Vec<u64>,
    pause_failures: Vec<u64>,
}

struct Attempts {
    primary: Vec<Record>,
    healthy: u64,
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
        let final_check = phase.stop.get().is_some();
        let after = phase.acknowledged.load(Ordering::Acquire);
        let blocked = phase.cq_blocked.load(Ordering::Acquire);
        let sent = Instant::now();
        let seq = record.count;
        record.count += 1;
        match worker.call(&client, &ctx, seq).await {
            Ok(()) => {
                let now = Instant::now();
                if after {
                    progress.first_ok.get_or_init(|| now);
                }
                if blocked {
                    progress.survived.store(true, Ordering::Release);
                }
                progress.ready.store(true, Ordering::Release);
                stats.latency.record((now - sent).as_nanos() as u64)?;
                if final_check {
                    break;
                }
            }
            Err(e) if !final_check && phase.tolerates(&e.kind) => {
                if phase.fault() == Some(Fault::Pause) {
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

type WorkerTasks = JoinSet<(usize, Result<(Record, Stats)>)>;

fn start_workers(
    owner: &Owner,
    bytes: usize,
    attempts: &mut Attempts,
    phase: &Arc<Phase>,
) -> Result<(WorkerTasks, Vec<Arc<Progress>>)> {
    let mut progress = Vec::new();
    let mut tasks = JoinSet::new();
    for (id, record) in attempts.primary.iter_mut().enumerate() {
        let worker = Worker::new(&owner.ctx, id, bytes)?;
        let state = Arc::new(Progress::default());
        let run = traffic(
            owner.ctx.clone(),
            worker,
            std::mem::take(record),
            phase.clone(),
            state.clone(),
        );
        tasks.spawn(async move {
            (
                id,
                run.await.map_err(|e| format!("worker {id}: {e}").into()),
            )
        });
        progress.push(state);
    }
    Ok((tasks, progress))
}

async fn drain_workers(mut tasks: WorkerTasks, attempts: &mut Attempts) -> Result<Vec<Stats>> {
    let mut stats = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (id, outcome) = result?;
        let (record, summary) = outcome?;
        attempts.primary[id] = record;
        stats.push(summary);
    }
    Ok(stats)
}

async fn exercise(
    owner: &Owner,
    opts: &Options,
    attempts: &mut Attempts,
    baseline: &Snapshot,
    fault: Fault,
    cycle: u32,
    mode: &str,
) -> Result<Snapshot> {
    let phase = Arc::new(Phase::default());
    let mut healthy = JoinSet::new();
    if let Some(endpoint) = &owner.peers.healthy {
        let ctx = owner.ctx.with_endpoint(endpoint.clone());
        healthy.spawn(isolation::traffic(ctx, attempts.healthy, phase.clone()));
    }
    let (mut tasks, progress) = start_workers(owner, opts.bytes, attempts, &phase)?;

    let mut warmup_credits = CreditPeaks::default();
    let warmup = Instant::now();
    let before = loop {
        tokio::select! {
            Some(result) = healthy.join_next() => {
                result??;
                return Err("healthy worker stopped before injection".into());
            }
            Some(result) = tasks.join_next() => {
                result?.1?;
                return Err("worker stopped before injection".into());
            }
            () = sleep(Duration::from_millis(5)) => {}
        }
        if warmup.elapsed() > LIMIT {
            return Err(format!("mixed workload never became ready: {warmup_credits:?}").into());
        }
        if warmup.elapsed() < Duration::from_millis(250)
            || !progress.iter().all(|p| p.ready.load(Ordering::Acquire))
        {
            continue;
        }
        if owner.peers.healthy.is_some() {
            // Compare the same mixed load immediately before each fault.
            let start = phase.baseline.get_or_init(Instant::now);
            if start.elapsed() < Duration::from_millis(500) {
                continue;
            }
        }
        // Wait out transient suspicion under load, but do not hide a lost
        // member or a new session between the previous idle check and injection.
        let current = owner.snapshot(Some(baseline)).await?;
        if current.local.primary.changed(&baseline.local.primary)
            || current.remote.primary.changed(&baseline.remote.primary)
        {
            return Err(format!("paths changed during warmup: {current:?}").into());
        }
        if current.local.primary.covered()
            && current.remote.primary.covered()
            && (!opts.source_credits || warmup_credits.observe(&current.local, &current.remote)?)
        {
            break current;
        }
    };
    let &(_, start) = phase.injected.get_or_init(|| (fault, Instant::now()));
    let closed: usize = request(
        PRIMARY,
        Command::Inject {
            fault,
            session: before.remote.primary.session.unwrap(),
        },
    )?;
    let ack = start.elapsed();
    let expected = match fault {
        Fault::Pause => 0,
        Fault::One | Fault::Capacity => 1,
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
    let mut recovered_credits = CreditPeaks::default();
    let mut pressure = (fault == Fault::Capacity).then(capacity::Check::default);
    loop {
        // A sample taken before the last worker resumed cannot show reuse
        // in the post-recovery window.
        let resumed = progress.iter().all(|p| p.first_ok.get().is_some());
        let sample = owner.sample().await?;
        before.check_healthy(&sample)?;
        let view = &sample.primary;
        let elapsed = start.elapsed();
        if elapsed > LIMIT {
            break;
        }
        if fault == Fault::Pause && view.changed(&before.local.primary) {
            return Err(format!("pause lost a path: {before:?} -> {view:?}").into());
        }
        // Routing can avoid a suspect path well before membership changes.
        if view.suspect != 0 {
            suspect.get_or_insert(elapsed);
        }
        if view.detected(&before.local.primary, fault) {
            detected.get_or_insert(elapsed);
        }
        if let Some(check) = &mut pressure {
            check.observe(&before, view, &phase, &progress, start)?;
        }
        // A few outstanding calls may never fill a SEND window. In that
        // case a pause can preserve every QP without arming a stall clock.
        if view.recovered(&before.local.primary, fault) && (fault != Fault::Pause || resumed) {
            covered.get_or_insert(elapsed);
            if resumed {
                restored = if opts.source_credits {
                    let remote: View = request(PRIMARY, Command::Status)?;
                    start.elapsed() <= LIMIT
                        && remote.primary.recovered(&before.remote.primary, fault)
                        && recovered_credits.observe(&sample, &remote)?
                } else {
                    true
                };
                if restored {
                    break;
                }
            }
        }
        if let Some(result) = healthy.try_join_next() {
            result??;
            return Err("healthy worker stopped during injection".into());
        }
        if let Some(result) = tasks.try_join_next() {
            result?.1?;
            return Err("worker stopped during injection".into());
        }
        sleep(Duration::from_millis(5)).await;
    }
    if let Some(check) = &pressure {
        check.finish()?;
    }
    // Drain and final verification cannot supply missing recovery milestones.
    let successes = progress
        .iter()
        .filter_map(|p| p.first_ok.get())
        .map(|t| *t - start)
        .filter(|elapsed| *elapsed <= LIMIT);
    let all = successes.clone().count() == progress.len();
    let first = successes.min();
    phase.stop.get_or_init(Instant::now);
    let stats = timeout(LIMIT, drain_workers(tasks, attempts)).await??;
    let isolation = if let Some(outcome) = timeout(LIMIT, healthy.join_next()).await? {
        let (issued, report) = outcome??;
        attempts.healthy = issued;
        Some(report)
    } else {
        None
    };
    let idle = owner.idle(Some(baseline)).await;
    let reclaimed = idle.as_ref().ok().map(|_| start.elapsed());
    let ms = |duration: Duration| duration.as_micros() as f64 / 1000.;
    let mut event = json!({
        "mode":mode, "fault":fault, "cycle":cycle, "fault_ms":0,
        "ack_ms":ms(ack), "suspect_ms":suspect.map(ms), "detection_ms":detected.map(ms),
        "first_success_ms":first.map(ms), "all_workers_recovered":all, "restored":restored,
        "coverage_ms":covered.map(ms), "reclaimed_ms":reclaimed.map(ms),
        "workloads":summarize(stats)?, "before":before,
        "resources":idle.as_ref().ok(),
    });
    if let Some(report) = isolation {
        event["isolation"] = report;
    }
    if let Some(check) = &pressure {
        event["capacity"] = json!(check);
    }
    if opts.source_credits {
        event["source_credits"] = json!({
            "before":warmup_credits, "after_coverage":recovered_credits,
        });
    }
    println!("{event}");
    let idle = idle?;
    if let Some(check) = pressure {
        check.verify(&idle)?;
    }
    if !restored
        || !all
        || (fault != Fault::Pause && detected.is_none())
        || covered.is_none()
        || !idle.local.primary.recovered(&before.local.primary, fault)
        || !idle.remote.primary.recovered(&before.remote.primary, fault)
    {
        return Err("failed to restore the expected session and path coverage".into());
    }
    Ok(idle)
}

async fn create_owner(opts: &Options, peers: Peers, rtr: Option<rtr::Mode>) -> Result<Owner> {
    let mut network = config(opts.device.clone());
    if opts.source_credits {
        let rdma = network.rdma.as_mut().unwrap();
        rdma.remote_memory.max_inflight_peer_reads = 1;
    }
    if let Some(rtr) = rtr {
        rtr.configure(&mut network);
    }
    #[cfg(target_os = "linux")]
    let daemon = match &opts.ruapcd_bin {
        Some(path) => Some(Daemon::start(path, &network).await),
        None => None,
    };
    #[cfg(target_os = "linux")]
    let network = ruapc::SocketPoolConfig {
        rdma_manager_sock: daemon.as_ref().map(|d| d.sock.clone()),
        ..network
    };
    let ctx = Context::create(&network)?.with_endpoint(peers.primary.clone());
    Ok(Owner {
        ctx,
        peers,
        #[cfg(target_os = "linux")]
        daemon,
    })
}

pub(super) async fn run(opts: Options) -> Result<()> {
    let endpoint =
        || -> Result<Endpoint> { Ok(Endpoint::rdma(Transport::TCP, [receive::<SocketAddr>()?])?) };
    let peers = Peers {
        primary: endpoint()?,
        healthy: opts.isolation.then(endpoint).transpose()?,
    };
    if peers.healthy.as_ref() == Some(&peers.primary) {
        return Err("isolation requires two distinct endpoints".into());
    }
    let owner = create_owner(&opts, peers, opts.rtr).await?;
    #[cfg(not(target_os = "linux"))]
    let mode = "direct";
    #[cfg(target_os = "linux")]
    let mode = if owner.daemon.is_some() {
        "managed"
    } else {
        "direct"
    };
    if let (Some(rtr), Some(ms)) = (opts.rtr, opts.rtr_block_ms) {
        return blocked::run(&owner, &opts, mode, rtr, ms).await;
    }
    let mut attempts = Attempts {
        primary: (0..opts.workers).map(|_| Record::default()).collect(),
        healthy: 0,
    };
    let client = Client {
        max_retries: 0,
        ..Default::default()
    };
    let mut echo = Worker::new(&owner.ctx, 0, opts.bytes)?;
    let start = Instant::now();
    echo.call(&client, &owner.ctx, 0).await?;
    attempts.primary[0].count = 1;
    if let Some(rtr) = opts.rtr {
        let first_rpc_ms = start.elapsed().as_micros() as f64 / 1000.;
        let report = rtr.exercise(&owner, opts.bytes, &mut attempts).await?;
        let mut result = finish(mode, attempts, false)?;
        result["rtr"] = json!(rtr);
        result["first_rpc_ms"] = json!(first_rpc_ms);
        result["max_retries"] = json!(client.max_retries);
        result["workers"] = json!(opts.workers);
        result["bytes"] = json!(opts.bytes);
        result["traffic"] = report;
        println!("{result}");
        return Ok(());
    }
    if let Some(endpoint) = &owner.peers.healthy {
        let ctx = owner.ctx.with_endpoint(endpoint.clone());
        Worker::new(&ctx, HEALTHY_WORKER, 16)?
            .call(&client, &ctx, 0)
            .await?;
        attempts.healthy = 1;
    }
    let mut baseline = owner.idle(None).await?;
    println!(
        "{}",
        json!({"mode":mode, "baseline":baseline, "workers":opts.workers,
        "bytes":opts.bytes, "max_retries":0})
    );
    for cycle in 1..=opts.cycles.get() {
        for &fault in &opts.faults {
            baseline = exercise(&owner, &opts, &mut attempts, &baseline, fault, cycle, mode)
                .await
                .map_err(|e| format!("{mode} cycle {cycle} {fault:?}: {e}"))?;
        }
    }

    println!("{}", finish(mode, attempts, opts.isolation)?);
    Ok(())
}

fn finish(mode: &str, attempts: Attempts, isolation: bool) -> Result<serde_json::Value> {
    let ledger: Ledger = request(PRIMARY, Command::Finish)?;
    let records = attempts.primary;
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
    let (empty, traced) = ledger.metadata_counts();
    let mut result = json!({"mode":mode, "issued":issued, "failed":failed,
        "failed_after_entry":entered, "metadata":{"empty":empty,"traced":traced}, "audit":"passed"});
    if isolation {
        let healthy: Ledger = request(HEALTHY, Command::Finish)?;
        healthy.verify_healthy(attempts.healthy)?;
        let (empty, traced) = healthy.metadata_counts();
        result["healthy"] = json!({"issued":attempts.healthy, "failed":0,
            "metadata":{"empty":empty,"traced":traced}, "audit":"passed"});
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_cli_parses_transfer_sizes_and_bounds_the_rtr_hold() {
        use crate::Role;
        use clap::Parser;

        let client = |args: &[&str]| {
            Role::try_parse_from(
                ["recovery", "client", "--device=dev"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
            .map(|role| match role {
                Role::Client(opts) => opts,
                _ => unreachable!(),
            })
        };
        assert_eq!(client(&["--bytes=64KiB"]).unwrap().bytes, 65536);
        assert_eq!(
            client(&["--rtr=serial", "--rtr-block=4s"])
                .unwrap()
                .rtr_block_ms,
            Some(4000)
        );
        for block in ["--rtr-block=0ms", "--rtr-block=4001ms", "--rtr-block=4000"] {
            assert!(client(&["--rtr=serial", block]).is_err());
        }
    }

    #[test]
    fn only_allow_transport_failures_consistent_with_the_injection() {
        for fault in [
            Fault::One,
            Fault::Capacity,
            Fault::All,
            Fault::Restart,
            Fault::Pause,
        ] {
            let phase = Phase::default();
            assert!(!phase.tolerates(&ErrorKind::ConnectionClosed));
            phase.injected.set((fault, Instant::now())).unwrap();
            assert!(phase.tolerates(&ErrorKind::ConnectionClosed));
            assert_eq!(phase.tolerates(&ErrorKind::Timeout), fault != Fault::Pause);
            assert!(!phase.tolerates(&ErrorKind::InvalidArgument));
        }
    }
}
