//! One sequential echo worker on the healthy peer. Measure completed calls
//! on the client's clock so a slow call spanning injection remains visible.

use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use hdrhistogram::Histogram;
use ruapc::{Client, Context};
use serde_json::{Value, json};

use super::{HEALTHY_WORKER, Phase, Result, Worker};

// A successful reply after a long pause must not hide a service outage.
const MAX_GAP: Duration = Duration::from_millis(100);

struct Window {
    latency: Histogram<u64>,
    max_gap: Duration,
}

impl Window {
    fn new() -> Result<Self> {
        Ok(Self {
            latency: Histogram::new(3)?,
            max_gap: Duration::ZERO,
        })
    }

    // Attribute each completion to just one window. Any gap overlapping a
    // boundary counts in full, even when the next reply arrives after stop.
    fn record(
        &mut self,
        start: Instant,
        end: Option<Instant>,
        previous: Instant,
        sent: Instant,
        now: Instant,
    ) -> Result<()> {
        if now >= start && end.is_none_or(|end| previous < end) {
            self.max_gap = self.max_gap.max(now - previous);
            if end.is_none_or(|end| now < end) {
                self.latency.record((now - sent).as_nanos() as u64)?;
            }
        }
        Ok(())
    }

    fn report(&self, name: &str, start: Instant, end: Instant) -> Result<Value> {
        if self.latency.is_empty() || end <= start {
            return Err(format!("no healthy echo completed during {name}").into());
        }
        let gap = self.max_gap;
        if gap > MAX_GAP {
            return Err(
                format!("healthy echo gap during {name}: {gap:?} exceeds {MAX_GAP:?}").into(),
            );
        }
        let duration = (end - start).as_secs_f64();
        let micros = |q| self.latency.value_at_quantile(q) as f64 / 1000.;
        Ok(json!({
            "ok": self.latency.len(), "duration_ms": duration * 1000.,
            "rpc_per_sec": self.latency.len() as f64 / duration,
            "max_gap_us": gap.as_secs_f64() * 1e6,
            "p50_us": micros(0.50), "p99_us": micros(0.99), "p999_us": micros(0.999),
        }))
    }
}

pub(super) async fn traffic(ctx: Context, mut seq: u64, phase: Arc<Phase>) -> Result<(u64, Value)> {
    let client = Client {
        max_retries: 0,
        ..Default::default()
    };
    let mut worker = Worker::new(&ctx, HEALTHY_WORKER, 16)?;
    let mut baseline = Window::new()?;
    let mut recovery = Window::new()?;
    let mut previous = Instant::now();
    let mut after_ack = false;
    loop {
        let acknowledged = phase.acknowledged.load(Ordering::Acquire);
        let final_check = phase.stop.get().is_some();
        let sent = Instant::now();
        worker
            .call(&client, &ctx, seq)
            .await
            .map_err(|e| format!("healthy echo sequence {seq}: {e:?}"))?;
        let now = Instant::now();
        seq += 1;
        let end = phase.stop.get().copied();
        let injected = phase.injected.get().map(|&(_, start)| start);
        if let Some(&start) = phase.baseline.get() {
            baseline.record(start, injected, previous, sent, now)?;
        }
        if let Some(start) = injected {
            recovery.record(start, end, previous, sent, now)?;
            after_ack |= acknowledged && end.is_none_or(|end| now < end);
        }
        previous = now;
        if final_check {
            break;
        }
    }
    if !after_ack {
        return Err(
            "no healthy echo started after acknowledgement and completed before recovery".into(),
        );
    }
    let start = *phase.baseline.get().unwrap();
    let injected = phase.injected.get().unwrap().1;
    let end = *phase.stop.get().unwrap();
    Ok((
        seq,
        json!({
            "baseline": baseline.report("baseline", start, injected)?,
            "recovery": recovery.report("recovery", injected, end)?,
        }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gaps_cross_windows_but_completions_do_not() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut baseline = Window::new().unwrap();
        let mut recovery = Window::new().unwrap();
        assert!(recovery.report("empty", at(10), at(25)).is_err());
        for (a, b) in [(0, 8), (8, 10), (10, 18), (18, 30), (30, 200)] {
            baseline
                .record(start, Some(at(10)), at(a), at(a), at(b))
                .unwrap();
            recovery
                .record(at(10), Some(at(25)), at(a), at(a), at(b))
                .unwrap();
        }
        let before = baseline.report("baseline", start, at(10)).unwrap();
        assert_eq!(before["ok"], 1);
        assert_eq!(before["max_gap_us"], 8000.);
        let after = recovery.report("recovery", at(10), at(25)).unwrap();
        assert_eq!(after["ok"], 2);
        assert_eq!(after["max_gap_us"], 12000.);
    }

    #[test]
    fn injection_does_not_hide_a_long_gap() {
        let start = Instant::now();
        let injection = start + Duration::from_millis(75);
        let now = start + Duration::from_millis(150);
        let mut recovery = Window::new().unwrap();
        recovery.record(injection, None, start, start, now).unwrap();
        assert_eq!(recovery.latency.len(), 1);
        assert!(
            recovery
                .report("recovery", injection, now + Duration::from_millis(1))
                .is_err()
        );
    }
}
