//! Cold acquisition has no healthy session to fall back to. Keep rejecting
//! the second server NIC for the lifetime of the client, including all fills.

use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use ruapc::SocketPoolConfig;
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use super::{
    Attempts, LIMIT, Owner, Phase, Result, Snapshot, drain_workers, start_workers, summarize,
};
use crate::observation::RtrStatus;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Mode {
    Serial,
    Parallel,
}

impl Mode {
    pub(super) fn configure(self, config: &mut SocketPoolConfig) {
        let peers = &mut config.rdma.as_mut().unwrap().peers;
        peers.connections_per_peer = 1;
        peers.connections_per_remote_nic = 1;
        // With a single slot and the rejected NIC advertised first, success
        // requires trying another route in the same foreground acquisition.
        peers.preconnect_max_per_peer = match self {
            Self::Serial => 1,
            Self::Parallel => 2,
        };
    }

    pub(super) async fn exercise(
        self,
        owner: &Owner,
        bytes: usize,
        attempts: &mut Attempts,
    ) -> Result<Value> {
        let before = idle(owner, None).await?;
        let initial = status(&before, None)?;

        // No injected phase on these workers: even a single RPC failure on
        // the healthy path must fail the run. Stop requests one last RPC.
        let phase = Arc::new(Phase::default());
        let (mut tasks, progress) = start_workers(owner, bytes, attempts, &phase)?;
        let start = Instant::now();
        loop {
            tokio::select! {
                Some(outcome) = tasks.join_next() => {
                    outcome?.1?;
                    return Err("RTR worker stopped early".into());
                }
                () = sleep(Duration::from_millis(25)) => {}
            }
            let now = owner.snapshot(None).await?;
            let counts = status(&now, Some(&before))?;
            if start.elapsed() > LIMIT {
                return Err(
                    format!("missing worker progress or background RTR retry: {now:?}").into(),
                );
            }
            if start.elapsed() >= Duration::from_secs(1)
                && progress.iter().all(|p| p.ready.load(Ordering::Acquire))
                && (self == Self::Serial || counts.joins > initial.joins)
            {
                break;
            }
        }
        phase.stop.get_or_init(Instant::now);
        let stats = timeout(LIMIT, drain_workers(tasks, attempts)).await??;
        let elapsed = start.elapsed();
        let after = idle(owner, Some(&before)).await?;
        Ok(json!({
            "duration_ms": elapsed.as_micros() as f64 / 1000.,
            "workloads": summarize(stats)?, "before":before, "resources":after,
        }))
    }
}

fn status<'a>(now: &'a Snapshot, baseline: Option<&Snapshot>) -> Result<&'a RtrStatus> {
    let counts = now
        .remote
        .rtr
        .as_ref()
        .ok_or("server did not arm RTR failure")?;
    if counts.failed == counts.healthy
        || !now.local.single_path_on(&counts.healthy)
        || !now.remote.single_path_on(&counts.healthy)
        || baseline.is_some_and(|old| {
            now.local.primary.changed(&old.local.primary)
                || now.remote.primary.changed(&old.remote.primary)
        })
    {
        return Err(format!("expected one stable path on the healthy server NIC: {now:?}").into());
    }
    Ok(counts)
}

async fn idle(owner: &Owner, baseline: Option<&Snapshot>) -> Result<Snapshot> {
    let start = Instant::now();
    loop {
        let now = owner.snapshot(None).await?;
        // The healthy sibling can reply before the failed open reaches INIT.
        let counts = status(&now, baseline)?;
        if counts.opens > 0
            && now.local.primary.suspect == 0
            && now.remote.primary.suspect == 0
            && now.local.resources_settled(1, baseline.map(|s| &s.local))
            && now.remote.resources_settled(1, baseline.map(|s| &s.remote))
        {
            return Ok(now);
        }
        if start.elapsed() > LIMIT {
            if counts.opens == 0 {
                return Err("first RPC did not exercise an RTR failure during session open".into());
            }
            return Err(format!("failed RTR attempts retained resources: {now:?}").into());
        }
        sleep(Duration::from_millis(10)).await;
    }
}
