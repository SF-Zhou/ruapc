//! Closed-loop JSON RPC benchmark. Each task has one outstanding call.

use std::{
    cell::RefCell,
    fmt,
    io::{self, Write},
    mem,
    num::{NonZeroU32, NonZeroU64},
    process::ExitCode,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use hdrhistogram::Histogram;
use serde::Serialize;
use thread_local::ThreadLocal;
use tokio::{
    sync::{Barrier, Notify},
    task::JoinSet,
    time,
};

use super::{PreparedRequest, Result, native::Peer};

#[derive(clap::Args)]
#[command(next_help_heading = "Load")]
pub(super) struct Options {
    /// Maximum concurrent calls across all threads.
    #[arg(short, long, value_name = "N", default_value = "1", value_parser = clap::value_parser!(u32).range(1..=4096))]
    concurrency: u32,
    /// Total measured calls instead of a timed run.
    #[arg(short = 'n', long, value_name = "N", conflicts_with = "duration")]
    requests: Option<NonZeroU64>,
    /// Measurement duration in whole seconds, e.g. 1m. Omit with --requests.
    #[arg(long, value_name = "DURATION", default_value = "5s", value_parser = parse_duration)]
    duration: NonZeroU32,
    /// Warmup traffic before measurement in whole seconds, e.g. 2s.
    #[arg(
        long = "warmup", value_name = "DURATION", default_value = "0s",
        value_parser = ruapc::units::seconds::<u32>
    )]
    warmup_secs: u32,
    /// Client runtime threads.
    #[arg(long = "threads", alias = "worker-threads", value_name = "N", default_value = "4", value_parser = clap::value_parser!(u32).range(1..=256))]
    pub(super) worker_threads: u32,
    /// Print each second's QPS, latency and failure count to stderr after warmup.
    #[arg(long, help_heading = "Output")]
    progress: bool,
    /// Print the final benchmark report as JSON.
    #[arg(long, help_heading = "Output")]
    json: bool,
}

fn parse_duration(value: &str) -> std::result::Result<NonZeroU32, String> {
    NonZeroU32::new(ruapc::units::seconds(value)?).ok_or_else(|| "duration must be positive".into())
}

struct Run {
    ready: Barrier,
    warmup: Duration,
    warmup_start: OnceLock<Instant>,
    start: OnceLock<Instant>,
    started: Notify,
    recorder: Recorder,
    duration: Duration,
    remaining: Option<AtomicU64>,
    peer: Peer,
    method: String,
    request: PreparedRequest,
}

impl Run {
    fn next_send(&self, start: Instant) -> Option<Instant> {
        if let Some(remaining) = &self.remaining {
            remaining
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .ok()?;
            Some(Instant::now())
        } else {
            let now = Instant::now();
            (now.duration_since(start) < self.duration).then_some(now)
        }
    }

    async fn worker(self: Arc<Self>) -> Result<Instant> {
        // Resolve the thread-local slot after every await. Tokio can move
        // a task between workers, but a slot is only written by its owner.
        match &self.recorder {
            Recorder::Final(slots) => {
                self.measure(|result, latency| {
                    slots.get_or_default().borrow_mut().record(result, latency)
                })
                .await
            }
            Recorder::Live(slots) => {
                self.measure(|result, latency| {
                    slots
                        .get_or_default()
                        .lock()
                        .unwrap()
                        .record(result, latency)
                })
                .await
            }
        }
    }

    async fn measure(
        &self,
        mut record: impl FnMut(Result<ruapc::JsonReply>, Option<Duration>) -> Result<()>,
    ) -> Result<Instant> {
        // Each send clones the wire name into its metadata. Prepare one
        // per task so threads don't contend on a single reference count.
        let method = ruapc::JsonMethod::new(&self.method)?;
        // Client already bounds connection and response waits. A second
        // Tokio timer per RPC makes workers contend on the timer queue.
        let call = || self.peer.call(&method, &self.request);
        if !self.warmup.is_zero() {
            self.ready.wait().await;
            let start = self.warmup_start.get_or_init(Instant::now);
            while start.elapsed() < self.warmup {
                record(call().await, None)?;
            }
        }
        // Drain every warmup call before starting any measured request.
        let ready = self.ready.wait().await;
        let start = *self.start.get_or_init(Instant::now);
        if ready.is_leader() {
            self.started.notify_one();
        }
        // Idle workers and histogram bookkeeping must not extend the run.
        let mut finished = start;
        while let Some(sent) = self.next_send(start) {
            let result = call().await;
            finished = Instant::now();
            record(result, Some(finished.duration_since(sent)))?;
        }
        Ok(finished)
    }

    async fn collect(self: &mut Arc<Self>, concurrency: u32) -> Result<(Samples, Duration)> {
        let mut tasks = JoinSet::new();
        for _ in 0..concurrency {
            tasks.spawn(self.clone().worker());
        }
        let mut total = Samples::default();
        let mut end = None;
        let mut progress = Progress::default();
        while !tasks.is_empty() {
            let task = match &self.recorder {
                Recorder::Final(_) => tasks.join_next().await,
                Recorder::Live(slots) => tokio::select! {
                    biased;
                    task = tasks.join_next() => task,
                    elapsed = progress.next_tick(&self.start, &self.started) => {
                        progress.flush(slots, &mut total, elapsed, io::stderr())?;
                        continue;
                    }
                },
            };
            end = end.max(Some(task.unwrap()??));
        }
        let start = *self.start.get().expect("at least one worker");
        let elapsed = end.unwrap().duration_since(start);
        // Only the joined tasks held clones of the run. The final-only
        // path can now reclaim every thread's samples without a lock.
        match &mut Arc::get_mut(self).expect("all workers joined").recorder {
            Recorder::Final(slots) => {
                for slot in slots.iter_mut() {
                    total.merge(slot.get_mut())?;
                }
            }
            Recorder::Live(slots) => {
                progress.flush(slots.iter(), &mut total, elapsed, io::stderr())?
            }
        }
        Ok((total, elapsed))
    }
}

// Histograms scale with the number of runtime threads. Live reporting
// only synchronizes each writer with the reporter.
enum Recorder {
    Final(ThreadLocal<RefCell<Samples>>),
    Live(ThreadLocal<Mutex<Samples>>),
}

struct Samples {
    latency: Histogram<u64>,
    failed: u64,
    warmup_failed: u64,
    first_error: Option<String>,
}

impl Default for Samples {
    fn default() -> Self {
        Self {
            latency: Histogram::new(3).expect("valid histogram precision"),
            failed: 0,
            warmup_failed: 0,
            first_error: None,
        }
    }
}

impl Samples {
    fn record(
        &mut self,
        result: Result<ruapc::JsonReply>,
        latency: Option<Duration>,
    ) -> Result<()> {
        let error = match result {
            Ok(reply) if reply.is_ok() => {
                if let Some(elapsed) = latency {
                    self.latency.record(elapsed.as_nanos() as u64)?;
                }
                return Ok(());
            }
            Ok(reply) => reply.body,
            Err(error) => error.to_string(),
        };
        if self.first_error.is_none() {
            self.first_error = Some(
                error[..error.floor_char_boundary(512)]
                    .escape_debug()
                    .to_string(),
            );
        }
        if latency.is_some() {
            self.failed += 1;
        } else {
            self.warmup_failed += 1;
        }
        Ok(())
    }

    fn merge(&mut self, other: &mut Self) -> Result<()> {
        self.latency.add(&other.latency)?;
        self.failed += other.failed;
        self.warmup_failed += other.warmup_failed;
        if self.first_error.is_none() {
            self.first_error = other.first_error.take();
        }
        Ok(())
    }

    fn latency_us(&self) -> Option<Latency> {
        let h = &self.latency;
        let micros = |ns: u64| ns as f64 / 1000.0;
        (!h.is_empty()).then(|| Latency {
            mean: h.mean() / 1000.0,
            p50: micros(h.value_at_quantile(0.50)),
            p95: micros(h.value_at_quantile(0.95)),
            p99: micros(h.value_at_quantile(0.99)),
            max: micros(h.max()),
        })
    }
}

#[derive(Serialize)]
struct Latency {
    mean: f64,
    p50: f64,
    p95: f64,
    p99: f64,
    max: f64,
}

impl fmt::Display for Latency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "mean {:.2}  p50 {:.2}  p95 {:.2}  p99 {:.2}  max {:.2}",
            self.mean, self.p50, self.p95, self.p99, self.max
        )
    }
}

#[derive(Default)]
struct Progress {
    previous: Duration,
    spare: Vec<Samples>,
}

impl Progress {
    // Anchor ticks to measurement start, including for stalled RPCs. If the
    // reporter falls behind, use the actual elapsed time and skip missed ticks.
    async fn next_tick(&self, start: &OnceLock<Instant>, started: &Notify) -> Duration {
        if start.get().is_none() {
            started.notified().await;
        }
        let start = *start.get().expect("measurement started");
        let next = start + Duration::from_secs(self.previous.as_secs() + 1);
        time::sleep_until(next.into()).await;
        start.elapsed()
    }

    fn flush<'a>(
        &mut self,
        slots: impl IntoIterator<Item = &'a Mutex<Samples>>,
        total: &mut Samples,
        elapsed: Duration,
        mut out: impl Write,
    ) -> Result<()> {
        // Rotate every active thread's histogram before merging any of
        // them. Allocation, merging and output never hold a writer's lock.
        for (i, slot) in slots.into_iter().enumerate() {
            if i == self.spare.len() {
                self.spare.push(Samples::default());
            }
            mem::swap(&mut self.spare[i], &mut *slot.lock().unwrap());
        }
        let mut window = Samples::default();
        for samples in &mut self.spare {
            window.merge(samples)?;
            samples.latency.reset();
            samples.failed = 0;
            samples.warmup_failed = 0;
            samples.first_error = None;
        }
        let previous = mem::replace(&mut self.previous, elapsed);
        // A timed run can finish just before the timer for its last second.
        // Always merge the tail, but print only when a second has passed.
        if elapsed.as_secs() > previous.as_secs() {
            let qps = window.latency.len() as f64 / (elapsed - previous).as_secs_f64();
            let latency = window
                .latency_us()
                .map_or_else(|| "n/a".to_owned(), |l| l.to_string());
            writeln!(
                out,
                "[{:.1}s]  QPS {qps:.1}  {} failed  Latency (µs)  {latency}",
                elapsed.as_secs_f64(),
                window.failed
            )?;
        }
        total.merge(&mut window)
    }
}

#[derive(Serialize)]
struct Report<'a> {
    method: &'a str,
    request_bytes: usize,
    concurrency: u32,
    worker_threads: u32,
    warmup_secs: u32,
    warmup_failed: u64,
    elapsed_secs: f64,
    requests: u64,
    ok: u64,
    failed: u64,
    rps: f64,
    latency_us: Option<Latency>,
}

impl Options {
    pub(super) async fn run(
        self,
        peer: Peer,
        method: String,
        request: PreparedRequest,
    ) -> Result<ExitCode> {
        let mut run = Arc::new(Run {
            ready: Barrier::new(self.concurrency as usize),
            warmup: Duration::from_secs(self.warmup_secs.into()),
            warmup_start: OnceLock::new(),
            start: OnceLock::new(),
            started: Notify::new(),
            recorder: if self.progress {
                Recorder::Live(ThreadLocal::new())
            } else {
                Recorder::Final(ThreadLocal::new())
            },
            duration: Duration::from_secs(self.duration.get().into()),
            remaining: self.requests.map(|n| AtomicU64::new(n.get())),
            peer,
            method,
            request,
        });
        let (total, elapsed) = run.collect(self.concurrency).await?;
        let elapsed_secs = elapsed.as_secs_f64();
        let ok = total.latency.len();
        let method = run.method.as_str();
        let request_bytes = run.request.body.get().len();
        let report = Report {
            method,
            request_bytes,
            concurrency: self.concurrency,
            worker_threads: self.worker_threads,
            warmup_secs: self.warmup_secs,
            warmup_failed: total.warmup_failed,
            elapsed_secs,
            requests: ok + total.failed,
            ok,
            failed: total.failed,
            rps: ok as f64 / elapsed_secs,
            latency_us: total.latency_us(),
        };
        let mut out = io::stdout().lock();
        if self.json {
            writeln!(out, "{}", serde_json::to_string(&report)?)?;
        } else {
            writeln!(
                out,
                "{method}  JSON {request_bytes} B  concurrency {}  elapsed {elapsed_secs:.3} s",
                self.concurrency
            )?;
            writeln!(
                out,
                "{} calls  {ok} ok  {} failed  {:.1} req/s",
                report.requests, report.failed, report.rps
            )?;
            if let Some(l) = report.latency_us {
                writeln!(out, "Latency (µs)  {l}")?;
            }
        }
        if let Some(error) = total.first_error {
            eprintln!(
                "ruapc: benchmark had failures ({} during warmup). Sample error: {error}",
                total.warmup_failed
            );
            return Ok(ExitCode::FAILURE);
        }
        Ok(ExitCode::SUCCESS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_windows_partition_completions_and_preserve_the_full_report() {
        let mut progress = Progress::default();
        let slots = [Mutex::<Samples>::default(), Mutex::default()];
        let success = || {
            Ok(ruapc::JsonReply {
                status: ruapc::Status::Success,
                body: String::new(),
            })
        };
        let record = |index: usize, result, elapsed| {
            slots[index]
                .lock()
                .unwrap()
                .record(result, elapsed)
                .unwrap();
        };
        let fast = Some(Duration::from_micros(1));
        let slow = Some(Duration::from_micros(250));

        record(0, success(), None);
        record(1, Err("warmup".into()), None);
        record(0, success(), fast);
        record(1, success(), slow);
        record(1, Err("rejected".into()), slow);
        let mut total = Samples::default();
        let mut flush = |to| {
            let mut output = Vec::new();
            progress
                .flush(&slots, &mut total, Duration::from_millis(to), &mut output)
                .unwrap();
            String::from_utf8(output).unwrap()
        };
        let first = flush(1250);
        assert!(first.contains("QPS 1.6  1 failed"), "{first}");
        assert!(first.contains("p50 1.00"), "{first}");

        record(0, Err("timeout".into()), slow);
        let second = flush(2250);
        assert!(
            second.contains("QPS 0.0  1 failed") && second.contains("n/a"),
            "{second}"
        );

        record(1, success(), fast);
        assert!(flush(2400).is_empty());
        assert_eq!(total.latency.len(), 3);
        assert_eq!(total.latency.count_at(1000), 2);
        assert_eq!(total.failed, 2);
        assert_eq!(total.warmup_failed, 1);
        assert_eq!(total.first_error.as_deref(), Some("warmup"));
    }
}
