//! Client-side RDMA communication manager.
#[cfg(target_os = "linux")]
use clap::Parser;
#[cfg(target_os = "linux")]
#[derive(Parser)]
#[command(about = "Share a RuaPC RDMA client pool across local processes")]
struct Args {
    /// Print enabled Cargo features for RuaPC, then exit.
    #[arg(long, exclusive = true)]
    build_features: bool,
    /// Path to a new Unix socket inside a private directory.
    #[arg(long, required_unless_present = "build_features")]
    sock: Option<std::path::PathBuf>,
    /// Optional separate, read-only Unix socket for ruapcctl.
    #[arg(long)]
    admin_sock: Option<std::path::PathBuf>,
    /// JSON SocketPoolConfig for the manager's RDMA devices and limits.
    #[arg(long)]
    config: Option<std::path::PathBuf>,
}
#[cfg(target_os = "linux")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let Some(sock) = args.sock else {
        for feature in ruapc::BUILD_FEATURES {
            println!("ruapc/{feature}");
        }
        return Ok(());
    };
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let config = match args.config {
        Some(path) => serde_json::from_reader(std::fs::File::open(path)?)?,
        None => ruapc::SocketPoolConfig::default(),
    };
    let admin = args
        .admin_sock
        .map(ruapc::managed::admin::Config::install)
        .transpose()?;
    // New runtime and allocator threads inherit the startup CPU mask.
    // An embedded manager leaves its caller's runtime and threads alone.
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(rdma) = &config.rdma
        && let Some(workers) = rdma.prepare_daemon_cpus()
    {
        runtime.worker_threads(workers);
    }
    let runtime = runtime.enable_all().build()?;
    let result = runtime.block_on(ruapc::managed::serve_with_admin(&sock, &config, admin));
    if result.is_err() {
        // A worker that triggered the watchdog may never return from its
        // current poll. Avoid joining it on the standalone fatal exit path.
        runtime.shutdown_background();
    }
    result.map_err(Into::into)
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("ruapcd requires Linux");
    std::process::exit(1);
}
