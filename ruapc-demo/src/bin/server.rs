//! Serve the echo, greeting and verified remote-memory examples.

use clap::Parser;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use ruapc::{BufferReply, Context, Error, ErrorKind, ListenMode, Result, Router, Server};
use ruapc_demo::{
    EchoService, GreetService, MemBenchService, ReadCrcReq, Request, WriteCrcReq,
    app::{PoolOptions, RuntimeOptions},
    crc32c_of, fill_pattern,
};

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser, Debug)]
#[command(version, about = "Serve the RuaPC example services")]
struct Args {
    /// Listen address.
    #[arg(default_value = "0.0.0.0:8000")]
    addr: std::net::SocketAddr,

    /// Listener protocols: tcp, http or ws, combined with |; unified enables all.
    #[arg(long, default_value = "unified")]
    listen_mode: ListenMode,

    /// Base path for HTTP RPC and documentation endpoints.
    #[arg(long, default_value = "")]
    http_base_path: String,

    /// Require the trace-id sent by the client's metadata benchmark on every Echo call.
    #[cfg(feature = "middleware-bench")]
    #[arg(long)]
    verify_echo_metadata: bool,

    /// Disable RDMA initialization and serve only stream transports.
    #[cfg(feature = "rdma")]
    #[arg(long)]
    no_rdma: bool,

    #[command(flatten)]
    runtime: RuntimeOptions,

    #[command(flatten)]
    pool: PoolOptions,
}

/// Register all demo services on one shared, stateful implementation.
fn router(args: &Args) -> Router {
    let demo = Arc::new(DemoImpl::default());
    let mut router = Router::default();
    args.export_echo(demo.clone(), &mut router);
    GreetService::ruapc_export(demo.clone(), &mut router);
    MemBenchService::ruapc_export(demo, &mut router);
    router
}

impl Args {
    fn export_echo(&self, demo: Arc<DemoImpl>, router: &mut Router) {
        #[cfg(feature = "middleware-bench")]
        if self.verify_echo_metadata {
            tracing::info!("Echo metadata verification enabled");
            EchoService::ruapc_export(
                demo,
                router.with_middleware(ruapc_demo::middleware_bench::verify_trace),
            );
            return;
        }
        EchoService::ruapc_export(demo, router);
    }
}

#[derive(Default)]
struct DemoImpl {
    sequence: AtomicU64,
}

impl EchoService for DemoImpl {
    async fn echo(&self, _ctx: &Context, request: &Request) -> Result<String> {
        Ok(request.0.clone())
    }
}

impl GreetService for DemoImpl {
    async fn greet(&self, _ctx: &Context, request: &Request) -> Result<String> {
        let val = self.sequence.fetch_add(1, Ordering::Relaxed);
        Ok(format!("hello {}({})!", request.0, val))
    }
}

impl MemBenchService for DemoImpl {
    async fn read_crc(&self, ctx: &Context, _request: &ReadCrcReq) -> Result<u32> {
        let data = ctx.remote_read_all().await?;
        Ok(crc32c_of(&data))
    }

    async fn write_crc(&self, ctx: &Context, request: &WriteCrcReq) -> Result<BufferReply<u32>> {
        if request.len == 0 {
            return Ok(ctx.sent_nothing().into_reply(crc32c_of([b"".as_slice()])));
        }
        let mut buf = ctx
            .state
            .buffer_pool
            .allocate(request.len)
            .map_err(|e| Error::new(ErrorKind::InvalidArgument, e.to_string()))?;
        let seed = self.sequence.fetch_add(1, Ordering::Relaxed);
        fill_pattern(&mut buf[..request.len], seed);
        buf.set_len(request.len);
        let source = [buf];
        let crc = crc32c_of(&source);
        let sent = ctx.remote_write_all(&source).await?;
        Ok(sent.into_reply(crc))
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    if args.runtime.print_build_features_if_requested() {
        return Ok(());
    }
    args.runtime.run("ruapc-demo-server", run(args))
}

async fn run(args: Args) -> Result<()> {
    #[cfg(feature = "rdma")]
    let enable_rdma = !args.no_rdma;
    #[cfg(not(feature = "rdma"))]
    let enable_rdma = false;
    let mut config = args.pool.config(enable_rdma);
    let router = router(&args);
    config.listen_mode = args.listen_mode;
    config.http_base_path = args.http_base_path;
    let server = Server::create(router, &config)?;
    let addr = server.listen(args.addr).await?;
    tracing::info!("Serving EchoService, GreetService and MemBenchService on {addr}");

    let result = tokio::signal::ctrl_c().await;
    server.stop();
    server.join().await;
    result.map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_thp_defaults_off_and_can_be_enabled() {
        let args = Args::try_parse_from(["server"]).unwrap();
        assert!(!args.pool.config(false).buffer_pool_thp);
        let args = Args::try_parse_from(["server", "--pool-thp"]).unwrap();
        assert!(args.pool.config(false).buffer_pool_thp);
    }

    #[test]
    fn cli_accepts_listener_combinations() {
        assert_eq!(
            Args::try_parse_from(["server"]).unwrap().listen_mode,
            ListenMode::UNIFIED,
        );
        for (value, expected) in [
            ("tcp|http", ListenMode::TCP | ListenMode::HTTP),
            ("HTTP | Ws", ListenMode::HTTP | ListenMode::WS),
            ("unified", ListenMode::UNIFIED),
        ] {
            let args = Args::try_parse_from(["server", "--listen-mode", value]).unwrap();
            assert_eq!(args.listen_mode, expected);
        }
        for value in ["", "tcp|rdma", "tcp|", "tcp,http"] {
            assert!(Args::try_parse_from(["server", "--listen-mode", value]).is_err());
        }
    }
}
