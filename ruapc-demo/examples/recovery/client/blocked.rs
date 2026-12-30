//! Start independent cold clients only after the server confirms entry
//! into a blocking RTR. All control exchanges run on the same root task.

use std::time::{Duration, Instant};

use ruapc::Client;
use serde_json::{Value, json};
use tokio::time::sleep;

use super::{
    Attempts, Command, LIMIT, Options, Owner, PRIMARY, Peers, Record, Result, View, Worker,
    create_owner, finish, request, rtr::Mode,
};

fn ms(duration: Duration) -> f64 {
    duration.as_micros() as f64 / 1000.
}

// The server retains each transition's elapsed time and completion flag.
// Completed entries stay in the list so disjoint blocks cannot look concurrent.
fn block_status() -> Result<Vec<(Duration, bool)>> {
    request(PRIMARY, Command::RtrBlock)
}

fn held(status: &[(Duration, bool)], count: usize) -> bool {
    status.len() >= count && status.iter().all(|&(_, done)| !done)
}

async fn wait_for_block(count: usize, finished: bool) -> Result<Vec<(Duration, bool)>> {
    let start = Instant::now();
    loop {
        let status = block_status()?;
        if !finished && status.iter().any(|&(_, done)| done) {
            return Err(format!("missed simultaneous RTR blocks: {status:?}").into());
        }
        if (finished && status.len() == count && status.iter().all(|&(_, done)| done))
            || (!finished && held(&status, count))
        {
            return Ok(status);
        }
        if start.elapsed() > LIMIT {
            return Err(format!("timed out observing {count} RTR blocks: {status:?}").into());
        }
        sleep(Duration::from_millis(2)).await;
    }
}

struct Probe<'a> {
    name: &'static str,
    owner: &'a Owner,
    worker: Worker,
    record: Record,
    report: Value,
}

async fn first_rpc<'a>(
    name: &'static str,
    owner: &'a Owner,
    client: &Client,
    id: u16,
    wait_for: usize,
    mode: Mode,
) -> Result<Probe<'a>> {
    let mut worker = Worker::echo(id);
    let entered = if wait_for == 0 {
        None
    } else {
        let status = wait_for_block(wait_for, false).await?;
        Some((status[0].0, status.len()))
    };
    let start = Instant::now();
    let result = worker.call(client, &owner.ctx, 0).await;
    let latency = start.elapsed();
    // In parallel mode the healthy path can reply before the first hold starts.
    // For a single slot we need evidence of a stalled first attempt at reply
    // time. A hold starting later would not demonstrate delayed failover.
    let mut status = block_status()?;
    if mode == Mode::Parallel && status.is_empty() && result.is_ok() {
        status = wait_for_block(1, false).await?;
    }
    let mut record = Record {
        count: 2,
        ..Default::default()
    };
    let error = result.err().map(|error| {
        record.failures.push(0);
        error.to_string()
    });
    let mut report = json!({
        "first_rpc_ms":ms(latency),
        "error":error,
        "server_elapsed_ms":status.first().map(|&(elapsed, _)| ms(elapsed)),
        "blocked_after_reply":status.iter().filter(|(_, done)| !done).count(),
        "completed_while_blocked":error.is_none() && held(&status, wait_for.max(1)),
    });
    if let Some((elapsed, count)) = entered {
        report["start_after_entry_ms"] = json!(ms(elapsed));
        report["blocked_at_start"] = json!(count);
    }
    Ok(Probe {
        name,
        owner,
        worker,
        record,
        report,
    })
}

pub(super) async fn run(
    primary: &Owner,
    opts: &Options,
    mode: &str,
    rtr: Mode,
    delay_ms: u64,
) -> Result<()> {
    // Each client has independent state and its own daemon in managed mode.
    // Construct all of them before timing, without making a network call.
    let count = opts.rtr_block_count as usize;
    let peers = || Peers {
        primary: primary.peers.primary.clone(),
        healthy: None,
    };
    let observer = create_owner(opts, peers(), Some(Mode::Parallel)).await?;
    let secondary = if count == 2 {
        Some(create_owner(opts, peers(), Some(Mode::Parallel)).await?)
    } else {
        None
    };
    let client = Client {
        max_retries: 0,
        ..Default::default()
    };
    if !block_status()?.is_empty() {
        return Err("server blocked before the cold start".into());
    }

    // The secondary consumes the second setup thread on the faulty NIC.
    // The observer must open a fresh healthy path with all holds in effect.
    let (first, independent, extra) = tokio::try_join!(
        first_rpc("primary", primary, &client, 0, 0, rtr),
        first_rpc("observer", &observer, &client, 1, count, Mode::Parallel),
        async {
            match &secondary {
                Some(owner) => first_rpc("secondary", owner, &client, 2, 1, Mode::Parallel)
                    .await
                    .map(Some),
                None => Ok(None),
            }
        },
    )?;
    let mut probes = vec![first, independent];
    probes.extend(extra);
    let holds = wait_for_block(count, true).await?;
    if holds
        .iter()
        .any(|&(d, _)| d < Duration::from_millis(delay_ms))
    {
        return Err("RTR block ended too soon".into());
    }
    for probe in &mut probes {
        probe
            .worker
            .call(&client, &probe.owner.ctx, 1)
            .await
            .map_err(|e| format!("{} after release: {e:?}", probe.name))?;
    }

    let start = Instant::now();
    let resources = loop {
        let remote: View = request(PRIMARY, Command::Status)?;
        let fault = remote.rtr.as_ref().ok_or("missing server RTR counters")?;
        let mut settled = fault.opens >= count
            && remote.inbound_sessions(probes.len())
            && remote.resources_settled(probes.len(), None);
        let mut views = json!({"remote":remote});
        for probe in &probes {
            let view = probe.owner.sample().await?;
            if !view.single_path_on(&fault.healthy) {
                return Err(format!("{} lost its healthy path: {view:?}", probe.name).into());
            }
            settled &= view.resources_settled(1, None);
            views[probe.name] = json!(view);
        }
        if settled {
            break views;
        }
        if start.elapsed() > LIMIT {
            return Err(format!("blocked RTR resources did not settle: {views}").into());
        }
        sleep(Duration::from_millis(10)).await;
    };
    let attempts = Attempts {
        primary: probes
            .iter_mut()
            .map(|p| std::mem::take(&mut p.record))
            .collect(),
        healthy: 0,
    };
    let mut report = finish(mode, attempts, false)?;
    report["rtr"] = json!(rtr);
    report["block_ms"] = json!(ms(holds[0].0));
    report["blocks_ms"] = json!(holds.iter().map(|&(d, _)| ms(d)).collect::<Vec<_>>());
    report["max_retries"] = json!(client.max_retries);
    for probe in probes {
        report[probe.name] = probe.report;
    }
    report["resources"] = resources;
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturation_requires_simultaneous_holds() {
        let active = (Duration::from_millis(20), false);
        let finished = (Duration::from_millis(50), true);
        assert!(!held(&[], 1));
        assert!(!held(&[active], 2));
        // The primary cannot use the secondary's later hold as evidence.
        assert!(!held(&[finished, active], 1));
        assert!(!held(&[finished, active], 2));
        assert!(!held(&[active, finished], 2));
        assert!(held(&[active, active], 2));
    }
}
