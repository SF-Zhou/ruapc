use clap::Parser;
use hdrhistogram::Histogram;
use ruapc::{Buffer, Client, Context, Endpoint, Error, ErrorKind, Middleware, Result, units};
use ruapc_demo::{
    EchoService, GreetService, MemBenchService, ReadCrcReq, Request, WriteCrcReq,
    app::{PoolOptions, RuntimeOptions},
    crc32c_of, fill_pattern,
};
#[cfg(target_os = "linux")]
use std::path::PathBuf;
use std::{
    num::{NonZeroU64, NonZeroUsize},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser, Debug, Clone)]
#[command(
    version,
    about = "Call the demo services or run a verified RPC workload"
)]
struct Args {
    /// One server endpoint: scheme://address[,address...].
    #[arg(default_value = "tcp://127.0.0.1:8000")]
    endpoint: Endpoint,

    /// Request value (one-shot and stress echo).
    #[arg(short, long, default_value = "alice")]
    value: String,

    /// Use MessagePack instead of JSON.
    #[arg(long)]
    use_msgpack: bool,

    /// Retry transient failures before transport acceptance up to N times.
    #[arg(long, value_name = "N", default_value_t = Client::default().max_retries)]
    max_retries: u32,

    /// HTTP base path, matching the server (e.g. /api).
    #[arg(long, default_value = "")]
    http_base_path: String,

    /// Connect to the ruapcd control socket and share the application buffer pool.
    /// Only RDMA calls go through the daemon.
    #[cfg(target_os = "linux")]
    #[arg(long, value_name = "PATH")]
    ruapcd: Option<PathBuf>,

    /// Allocate and register the full application pool before the workload.
    #[cfg(target_os = "linux")]
    #[arg(long, requires = "ruapcd")]
    pool_preallocate: bool,

    /// Run a throughput workload with periodic progress.
    #[arg(long, conflicts_with = "bench")]
    stress: bool,

    /// Report throughput and latency percentiles; use --coroutines 1 for ping-pong.
    #[arg(long)]
    bench: bool,

    /// Select a statically composed MessagePack Echo benchmark.
    #[cfg(feature = "middleware-bench")]
    #[arg(long, value_enum, requires_all = ["bench", "use_msgpack"])]
    echo_middleware: Option<EchoMiddleware>,

    /// Time to issue calls including warmup (e.g. 2m). Use whole seconds.
    /// In-flight calls may finish later.
    #[arg(
        long = "duration", value_name = "DURATION",
        default_value = "1m", value_parser = parse_duration
    )]
    secs: NonZeroU64,

    /// Number of concurrent load workers.
    #[arg(long, default_value = "32")]
    coroutines: NonZeroUsize,

    /// Schedule this many arrivals per second across all benchmark workers.
    #[arg(long, requires = "bench", value_parser = clap::value_parser!(u64).range(1..=1_000_000_000))]
    offered_rps: Option<u64>,

    /// Echo payload sizes (e.g. 16B,4KiB), cycled per benchmark worker.
    #[arg(
        long, value_name = "SIZE", value_delimiter = ',',
        default_value = "1KiB", value_parser = units::bytes::<usize>
    )]
    payload_size: Vec<usize>,

    /// RPC to exercise; read/write verify CRC32C on every call.
    #[arg(long, value_enum, default_value_t = Rpc::Echo)]
    rpc: Rpc,

    /// Read/write buffer length per worker, from 0 to 64 MiB.
    #[arg(long, value_name = "SIZE", default_value = "1MiB", value_parser = units::bytes::<usize>)]
    buffer_size: usize,

    /// Initial time excluded from benchmark measurements. Use whole seconds.
    #[arg(
        long = "warmup", value_name = "DURATION",
        default_value = "3s", value_parser = units::seconds::<u64>
    )]
    warmup_secs: u64,

    #[command(flatten)]
    runtime: RuntimeOptions,

    #[command(flatten)]
    pool: PoolOptions,
}

fn parse_duration(value: &str) -> std::result::Result<NonZeroU64, String> {
    NonZeroU64::new(units::seconds(value)?).ok_or_else(|| "duration must be positive".into())
}

impl Args {
    fn validate(&self) -> Result<()> {
        #[cfg(feature = "middleware-bench")]
        if self.echo_middleware.is_some() && self.rpc != Rpc::Echo {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "--echo-middleware requires --rpc echo".into(),
            ));
        }
        let message = if self.bench && self.secs.get() <= self.warmup_secs {
            "--duration must be larger than --warmup in bench mode"
        } else if self
            .offered_rps
            .is_some_and(|r| self.secs.get().checked_mul(r).is_none())
        {
            "offered request count exceeds u64"
        } else if self.buffer_size > 64 * 1024 * 1024 {
            "--buffer-size must not exceed 64 MiB"
        } else {
            return Ok(());
        };
        Err(Error::new(ErrorKind::InvalidArgument, message.into()))
    }

    fn client(&self) -> Client {
        Client {
            use_msgpack: self.use_msgpack,
            max_retries: self.max_retries,
            ..Default::default()
        }
    }

    fn context(&self) -> Result<Context> {
        let enable_rdma = self.endpoint.transport() == ruapc::Transport::RDMA;
        let mut config = self.pool.config(enable_rdma);
        #[cfg(target_os = "linux")]
        {
            config.rdma_manager_sock.clone_from(&self.ruapcd);
            config.buffer_pool_preallocate = self.pool_preallocate;
        }
        config.http_base_path.clone_from(&self.http_base_path);
        Ok(Context::create(&config)?.with_endpoint(self.endpoint.clone()))
    }
}

#[cfg(feature = "middleware-bench")]
#[derive(clap::ValueEnum, Debug, Clone, Copy)]
enum EchoMiddleware {
    /// No middleware.
    Plain,
    /// Check the method and payload format once.
    One,
    /// Run two independent checks of the method and payload format.
    Two,
    /// Send a 16-byte trace-id. Start the server with --verify-echo-metadata.
    Metadata,
    /// Insert and retrieve a 16-byte value in the local extensions.
    Extensions,
}

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
enum Rpc {
    /// Plain payload echo.
    Echo,
    /// Server reads the client's buffers and returns their CRC32C.
    Read,
    /// Server writes into the client's buffers and returns their CRC32C.
    Write,
    /// Lend the write destination and check its address, length and CRC32C.
    WriteLent,
}

// Each worker owns one operation; prepared buffers are reused across calls.
// Read sources remain immutable, and failed writes recover buffers only
// after RuaPC has released their ownership.
struct Workload<'a, M> {
    client: &'a Client<M>,
    operation: Operation,
}

// Prepare strings before the start barrier. Stagger workers so that even
// the first batch can contain different sizes. Repeated sizes keep their weight.
struct EchoInputs {
    requests: Vec<Request>,
    index: usize,
}

impl EchoInputs {
    fn new(args: &Args, worker: usize) -> Self {
        let requests = if args.bench {
            args.payload_size
                .iter()
                .map(|&len| Request("x".repeat(len)))
                .collect()
        } else {
            vec![Request(args.value.clone())]
        };
        Self {
            index: worker % requests.len(),
            requests,
        }
    }

    fn next(&mut self) -> &Request {
        let request = &self.requests[self.index];
        self.index += 1;
        if self.index == self.requests.len() {
            self.index = 0;
        }
        request
    }
}

enum Operation {
    Echo(EchoInputs),
    Read {
        source: Buffer,
        expected_crc: u32,
    },
    Write {
        buffers: Option<Vec<Buffer>>,
        len: usize,
    },
    WriteLent(Buffer),
}

impl<'a, M: Middleware> Workload<'a, M> {
    fn create(client: &'a Client<M>, ctx: &Context, args: &Args, worker: usize) -> Result<Self> {
        let buffer_size = args.buffer_size;
        let operation = match args.rpc {
            Rpc::Echo => Operation::Echo(EchoInputs::new(args, worker)),
            Rpc::Read => {
                let mut buffer = allocate(ctx, buffer_size)?;
                fill_pattern(&mut buffer, worker as u64);
                let expected_crc = crc32c_of([&buffer]);
                Operation::Read {
                    source: buffer,
                    expected_crc,
                }
            }
            Rpc::Write => Operation::Write {
                buffers: Some(vec![allocate(ctx, buffer_size)?]),
                len: buffer_size,
            },
            Rpc::WriteLent => Operation::WriteLent(allocate(ctx, buffer_size)?),
        };
        Ok(Self { client, operation })
    }

    async fn call(&mut self, ctx: &Context) -> Result<()> {
        match &mut self.operation {
            Operation::Echo(inputs) => {
                let payload = inputs.next();
                let response = self.client.echo(ctx, payload).await?;
                if response != payload.0 {
                    return Err(Error::new(
                        ErrorKind::InvalidArgument,
                        "echo response does not match the request".into(),
                    ));
                }
                Ok(())
            }
            Operation::Read {
                source,
                expected_crc,
            } => {
                let crc = self
                    .client
                    .with_read_buffer(source)
                    .read_crc(ctx, &ReadCrcReq {})
                    .await?;
                verify_crc(crc, *expected_crc)
            }
            Operation::WriteLent(destination) => {
                let len = destination.len();
                let address = destination.as_ptr().addr();
                let response = self
                    .client
                    .with_write_buffer_mut(destination)
                    .write_crc(ctx, &WriteCrcReq { len })
                    .await;
                if destination.as_ptr().addr() != address || destination.len() != len {
                    return Err(Error::new(
                        ErrorKind::BuffersInUse,
                        "lent write did not restore the original destination".into(),
                    ));
                }
                verify_crc(crc32c_of([destination]), *response?.response())
            }
            Operation::Write { buffers, len } => {
                let destination = match buffers.take() {
                    Some(buffers) => buffers,
                    None => vec![allocate(ctx, *len)?],
                };
                let call = self.client.with_write_buffers(destination);
                match call.write_crc(ctx, &WriteCrcReq { len: *len }).await {
                    Ok(response) => {
                        let (expected_crc, returned) = response.into_parts();
                        let returned = returned.into_available().ok_or_else(|| {
                            Error::new(
                                ErrorKind::BuffersInUse,
                                "completed write destinations unavailable".into(),
                            )
                        })?;
                        let received_len: usize = returned.iter().map(|buffer| buffer.len()).sum();
                        let crc = crc32c_of(&returned);
                        *buffers = Some(returned);
                        if received_len != *len {
                            return Err(Error::new(
                                ErrorKind::InvalidArgument,
                                format!("write returned {received_len} bytes, expected {len}"),
                            ));
                        }
                        verify_crc(crc, expected_crc)
                    }
                    Err(error) => {
                        // A failed transfer may leave the target empty even
                        // after DMA settles. Allocate replacements if needed.
                        *buffers = call.take_write_buffers().into_available();
                        Err(error)
                    }
                }
            }
        }
    }
}

fn allocate(ctx: &Context, len: usize) -> Result<Buffer> {
    // Fail immediately if the pool cannot hold all workers' buffers. Waiting
    // for capacity here can deadlock workers at the load-test start barrier.
    let mut buffer = ctx
        .state
        .buffer_pool
        .allocate(len.max(1))
        .map_err(|error| Error::new(ErrorKind::InvalidArgument, error.to_string()))?;
    buffer.set_len(len);
    Ok(buffer)
}

fn verify_crc(actual: u32, expected: u32) -> Result<()> {
    if actual != expected {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!("crc32c mismatch: got {actual:#010x}, expect {expected:#010x}"),
        ));
    }
    Ok(())
}

#[derive(Default)]
struct Counters {
    total: AtomicU64,
    fails: AtomicU64,
}

fn histogram() -> Histogram<u64> {
    Histogram::new(3).expect("three significant digits is a valid histogram configuration")
}

/// Worker i owns arrivals i, i+stride, ... on the shared monotonic clock.
/// A busy worker takes only its latest due arrival. Missed slots remain
/// visible in the offered count without an unbounded queue or catch-up burst.
struct Schedule {
    next: u64,
    stride: u64,
    rate: u64,
}

impl Schedule {
    fn at(&self, ordinal: u64) -> Duration {
        Duration::from_nanos_u128((u128::from(ordinal) * 1_000_000_000).div_ceil(self.rate.into()))
    }

    fn take_due(&mut self, elapsed: Duration) -> Option<Duration> {
        let latest = (elapsed.as_nanos() * u128::from(self.rate) / 1_000_000_000) as u64;
        let skipped = latest.checked_sub(self.next)? / self.stride;
        let ordinal = self.next + skipped * self.stride;
        self.next = ordinal.saturating_add(self.stride);
        Some(self.at(ordinal))
    }

    async fn arrival(&mut self, start: Instant, duration: Duration) -> Option<Duration> {
        let target = self.at(self.next).min(duration);
        loop {
            let elapsed = start.elapsed();
            if elapsed >= duration {
                return None;
            }
            if let Some(due) = self.take_due(elapsed) {
                return Some(due);
            }
            // Tokio timers are millisecond-granularity. Yield near a deadline
            // so the runtime can keep polling other RPCs on the same worker.
            let remaining = target - elapsed;
            if remaining > Duration::from_millis(2) {
                tokio::time::sleep(remaining - Duration::from_millis(2)).await;
            } else {
                tokio::task::yield_now().await;
            }
        }
    }
}

async fn load_test<M: Middleware + Clone + 'static>(
    args: Args,
    ctx: Context,
    client: Client<M>,
) -> Result<()> {
    if args.bench && args.rpc == Rpc::Echo {
        tracing::info!("echo payload sizes (bytes): {:?}", args.payload_size);
    }
    let counters = Arc::new(Counters::default());
    let ready = Arc::new(tokio::sync::Barrier::new(args.coroutines.get()));
    let start = Arc::new(OnceLock::new());
    let warmup = Duration::from_secs(if args.bench { args.warmup_secs } else { 0 });
    let duration = Duration::from_secs(args.secs.get());
    let mut tasks = tokio::task::JoinSet::new();
    let mut finished = Instant::now();
    for seed in 0..args.coroutines.get() {
        let (ctx, args, counters, ready, start) = (
            ctx.clone(),
            args.clone(),
            counters.clone(),
            ready.clone(),
            start.clone(),
        );
        let client = client.clone();
        tasks.spawn(async move {
            let mut op = Workload::create(&client, &ctx, &args, seed)?;
            let mut latencies = args.bench.then(histogram);
            let mut schedule = args.offered_rps.map(|rate| Schedule {
                next: seed as u64,
                stride: args.coroutines.get() as u64,
                rate,
            });
            let mut delays = schedule.as_ref().map(|_| histogram());
            let mut first_error = None;
            ready.wait().await;
            // Start together after workload and histogram preparation.
            let start = *start.get_or_init(Instant::now);
            loop {
                let (sent, elapsed) = if let Some(schedule) = &mut schedule {
                    let Some(planned) = schedule.arrival(start, duration).await else {
                        break;
                    };
                    if planned >= warmup
                        && let Some(hist) = &mut delays
                    {
                        let ns = (start.elapsed() - planned).as_nanos().min(u64::MAX.into());
                        hist.record(ns as u64).map_err(std::io::Error::other)?;
                    }
                    (start + planned, planned)
                } else {
                    let sent = Instant::now();
                    let elapsed = sent.duration_since(start);
                    if elapsed >= duration {
                        break;
                    }
                    (sent, elapsed)
                };
                let result = op.call(&ctx).await;
                // Classify by arrival time and include full latency from arrival,
                // even when an in-flight request finishes after the stop time.
                if elapsed >= warmup {
                    counters.total.fetch_add(1, Ordering::Relaxed);
                    if result.is_err() {
                        counters.fails.fetch_add(1, Ordering::Relaxed);
                    } else if let Some(hist) = &mut latencies {
                        let nanos = sent.elapsed().as_nanos().clamp(1, u128::from(u64::MAX)) as u64;
                        hist.record(nanos).map_err(std::io::Error::other)?;
                    }
                }
                if let Err(error) = result {
                    first_error.get_or_insert(error);
                }
            }
            Ok::<_, Error>((latencies, delays, first_error, Instant::now()))
        });
    }

    let mut merged = histogram();
    let mut delays = histogram();
    let mut first_error = None;
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    let (mut previous_total, mut previous_fails, mut last_tick) = (0, 0, Instant::now());
    while !tasks.is_empty() {
        tokio::select! {
            Some(result) = tasks.join_next() => {
                // On preparation failure, dropping JoinSet aborts workers
                // still waiting at the barrier.
                let (hist, delay, error, end) = result.map_err(std::io::Error::other)??;
                finished = finished.max(end);
                if let Some(hist) = hist {
                    merged.add(hist).map_err(std::io::Error::other)?;
                }
                if let Some(delay) = delay {
                    delays.add(delay).map_err(std::io::Error::other)?;
                }
                first_error = first_error.or(error);
            }
            _ = interval.tick(), if args.stress => {
                if let Some(start) = start.get() {
                    let now = Instant::now();
                    let seconds = now.duration_since(last_tick.max(*start)).as_secs_f64();
                    let total = counters.total.load(Ordering::Relaxed);
                    let fails = counters.fails.load(Ordering::Relaxed);
                    tracing::info!("QPS: {:.0}/s, fails: {}", (total - previous_total) as f64 / seconds, fails - previous_fails);
                    (previous_total, previous_fails, last_tick) = (total, fails, now);
                }
            }
        }
    }
    let total = counters.total.load(Ordering::Relaxed);
    let fails = counters.fails.load(Ordering::Relaxed);
    let seconds = (finished.duration_since(*start.get().expect("workers have started")) - warmup)
        .as_secs_f64();
    let rate = (total - fails) as f64 / seconds;
    tracing::info!(
        "load: endpoint={} rpc={:?} coroutines={} duration={}s warmup={}s measured={seconds:.3}s",
        args.endpoint,
        args.rpc,
        args.coroutines,
        args.secs,
        warmup.as_secs(),
    );
    tracing::info!(
        "requests: {} ok, {fails} fails, {rate:.0} req/s",
        total - fails
    );
    if let Some(rps) = args.offered_rps {
        let offered = (duration - warmup).as_secs() * rps;
        tracing::info!(
            "arrivals: {offered} offered, {} unissued, dispatch delay p99_us={:.1}",
            offered - total,
            delays.value_at_quantile(0.99) as f64 / 1_000.0,
        );
    }
    if args.rpc != Rpc::Echo {
        tracing::info!(
            "throughput: {:.1} MiB/s",
            rate * args.buffer_size as f64 / (1024.0 * 1024.0)
        );
    }
    if !merged.is_empty() {
        let p = |q: f64| merged.value_at_quantile(q) as f64 / 1_000.0;
        tracing::info!(
            "latency(µs): mean={:.1} min={:.1} p50={:.1} p90={:.1} p99={:.1} p99.9={:.1} p99.99={:.1} max={:.1}",
            merged.mean() / 1_000.0,
            merged.min() as f64 / 1_000.0,
            p(0.50),
            p(0.90),
            p(0.99),
            p(0.999),
            p(0.9999),
            merged.max() as f64 / 1_000.0,
        );
    }
    // Warmup failures also fail the command, although excluded from measurements.
    first_error.map_or(Ok(()), Err)
}

fn main() -> Result<()> {
    let args = Args::parse();
    if args.runtime.print_build_features_if_requested() {
        return Ok(());
    }
    args.validate()?;
    args.runtime.run("ruapc-demo-client", async_main(args))
}

async fn async_main(args: Args) -> Result<()> {
    let ctx = args.context()?;
    let mut client = args.client();
    if args.bench || args.stress {
        client.timeout = Duration::from_secs(5);
        #[cfg(feature = "middleware-bench")]
        if let Some(mode) = args.echo_middleware {
            use ruapc_demo::middleware_bench::{attach_trace, check, extensions, probe};

            tracing::info!("Echo middleware: {mode:?}");
            probe(&client, &ctx, matches!(mode, EchoMiddleware::Metadata)).await?;
            // Specialize the worker loop once, outside the measured path.
            return match mode {
                EchoMiddleware::Plain => load_test(args, ctx, client).await,
                EchoMiddleware::One => load_test(args, ctx, client.with_middleware(check)).await,
                EchoMiddleware::Two => {
                    let client = client.with_middleware(check).with_middleware(check);
                    load_test(args, ctx, client).await
                }
                EchoMiddleware::Metadata => {
                    load_test(args, ctx, client.with_middleware(attach_trace)).await
                }
                EchoMiddleware::Extensions => {
                    load_test(args, ctx, client.with_middleware(extensions)).await
                }
            };
        }
        return load_test(args, ctx, client).await;
    }
    match args.rpc {
        Rpc::Echo => {
            let request = Request(args.value);
            let response = client.echo(&ctx, &request).await?;
            tracing::info!("echo rsp: {response:?}");
            let response = client.greet(&ctx, &request).await?;
            tracing::info!("greet rsp: {response:?}");
        }
        Rpc::Read | Rpc::Write | Rpc::WriteLent => {
            Workload::create(&client, &ctx, &args, 0)?
                .call(&ctx)
                .await?;
            tracing::info!(
                "{:?} of {} bytes: crc32c verified",
                args.rpc,
                args.buffer_size
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "rdma")]
    use ruapc::rdma::RdmaSubnetPolicy;

    #[test]
    fn client_retry_limit_applies_to_all_modes() {
        let retries = |args: &[&str]| Args::try_parse_from(args).unwrap().client().max_retries;
        assert_eq!(retries(&["client"]), Client::default().max_retries);
        assert_eq!(retries(&["client", "--max-retries", "1"]), 1);
        assert_eq!(retries(&["client", "--bench", "--max-retries=0"]), 0);
        assert_eq!(retries(&["client", "--stress", "--max-retries=0"]), 0);
    }

    #[test]
    fn echo_workers_cycle_prepared_inputs_independently() {
        let args = Args::try_parse_from(["client", "--bench", "--payload-size", "0B,64B,16B,64B"])
            .unwrap();
        let mut first = EchoInputs::new(&args, 0);
        let mut second = EchoInputs::new(&args, 5);
        let sequence =
            |inputs: &mut EchoInputs| std::array::from_fn::<_, 5, _>(|_| inputs.next().0.len());
        assert_eq!(sequence(&mut first), [0, 64, 16, 64, 0]);
        assert_eq!(sequence(&mut second), [64, 16, 64, 0, 64]);
        let single = Args::try_parse_from(["client", "--bench"]).unwrap();
        assert_eq!(sequence(&mut EchoInputs::new(&single, 3)), [1024; 5]);
        let stress = Args::try_parse_from(["client", "--stress", "--value", "abc"]).unwrap();
        assert_eq!(EchoInputs::new(&stress, 9).next().0, "abc");
        assert!(Args::try_parse_from(["client", "--payload-size", "16B,,64B"]).is_err());
    }

    #[test]
    fn load_options_require_units_and_exact_values() {
        let args = Args::try_parse_from([
            "client",
            "--duration=2m",
            "--warmup=1000ms",
            "--pool-mem=1GiB",
            "--payload-size=0B,16B,4KiB",
            "--buffer-size=2MiB",
        ])
        .unwrap();
        assert_eq!(args.secs.get(), 120);
        assert_eq!(args.warmup_secs, 1);
        assert_eq!(args.payload_size, [0, 16, 4096]);
        assert_eq!(args.buffer_size, 2 << 20);
        assert_eq!(args.pool.config(false).buffer_pool_memory, 1 << 30);
        assert!(Args::try_parse_from(["client", "--pool-mem=1024"]).is_err());
        assert!(Args::try_parse_from(["client", "--duration=5"]).is_err());
        assert!(Args::try_parse_from(["client", "--duration=1500ms"]).is_err());
        assert!(Args::try_parse_from(["client", "--payload-size=4KiB,2ms"]).is_err());
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn cq_and_dispatch_spin_windows_are_independent() {
        let polling = |args: &[&str]| {
            let args = Args::try_parse_from(args).unwrap();
            args.pool.config(true).rdma.unwrap().polling
        };
        let defaults = polling(&["client"]);
        assert_eq!(defaults, ruapc::rdma::RdmaPollingConfig::default());
        let tuned = polling(&["client", "--poll-spin=100us", "--dispatch-spin=0us"]);
        assert_eq!(tuned.poll_spin_us, 100);
        assert_eq!(tuned.dispatch_spin_us, 0);
    }

    #[test]
    fn infiniband_service_level_is_independent_of_roce_traffic_class() {
        let qos = |args: &[&str]| {
            let args = Args::try_parse_from(args).unwrap();
            args.pool.config(true).default_rdma_qos
        };
        assert_eq!(qos(&["client"]), ruapc::RdmaQos::default());
        let tuned = qos(&["client", "--service-level=15", "--traffic-class=104"]);
        assert_eq!(tuned.service_level, 15);
        assert_eq!(tuned.traffic_class, 104);
        assert!(Args::try_parse_from(["client", "--service-level=16"]).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn managed_clients_select_qos_locally() {
        let args = Args::try_parse_from([
            "client",
            "--ruapcd=demo.sock",
            "--service-level=3",
            "--traffic-class=104",
        ])
        .unwrap();
        let qos = args.pool.config(false).default_rdma_qos;
        assert_eq!(qos.service_level, 3);
        assert_eq!(qos.traffic_class, 104);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn rdma_targets_and_connectivity_domains_are_independent() {
        let defaults = Args::try_parse_from(["client"]).unwrap();
        let pool = defaults.pool.config(true).rdma.unwrap();
        assert_eq!(pool.peers.connections_per_remote_nic, 1);
        assert_eq!(pool.peers.connections_per_peer, 1);
        assert_eq!(pool.path.subnet_policy, RdmaSubnetPolicy::Prefer);

        let args = Args::try_parse_from([
            "client",
            "--conns-per-remote-nic=2",
            "--conns-per-peer=5",
            "--rdma-subnets=192.0.2.0/24;198.51.100.0/24",
        ])
        .unwrap();
        let pool = args.pool.config(true).rdma.unwrap();
        assert_eq!(pool.peers.connections_per_remote_nic, 2);
        assert_eq!(pool.peers.connections_per_peer, 5);
        assert_eq!(pool.path.subnet_policy, RdmaSubnetPolicy::Require);
        assert_eq!(pool.path.subnets.domains().len(), 2);
        assert!(Args::try_parse_from(["client", "--rdma-subnets=invalid"]).is_err());
    }

    #[test]
    fn paced_workers_split_arrivals_without_rounding_drift() {
        let mut a = Schedule {
            next: 0,
            stride: 2,
            rate: 3,
        };
        let mut b = Schedule {
            next: 1,
            stride: 2,
            rate: 3,
        };
        assert_eq!(a.take_due(Duration::ZERO), Some(Duration::ZERO));
        assert_eq!(b.take_due(Duration::from_nanos(333_333_333)), None);
        let first = Duration::from_nanos(333_333_334);
        assert_eq!(b.take_due(first), Some(first));
        assert_eq!(
            a.take_due(Duration::from_secs(1)),
            Some(Duration::from_nanos(666_666_667))
        );
        assert_eq!(
            b.take_due(Duration::from_secs(1)),
            Some(Duration::from_secs(1))
        );
    }

    #[test]
    fn late_worker_skips_missed_turns_and_preserves_its_phase() {
        let mut schedule = Schedule {
            next: 1,
            stride: 4,
            rate: 1000,
        };
        let late = Duration::from_millis(102);
        assert_eq!(schedule.take_due(late), Some(Duration::from_millis(101)));
        assert_eq!(schedule.take_due(late), None);
        assert_eq!(schedule.next, 105);
    }
}
