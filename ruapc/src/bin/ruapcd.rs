//! Client-side RDMA communication manager.
#[cfg(target_os = "linux")]
use clap::Parser;
#[cfg(all(target_os = "linux", feature = "metrics"))]
use metrics_exporter_summary::Control;
#[cfg(target_os = "linux")]
use ruapc::managed::diagnostics::Config;
#[cfg(target_os = "linux")]
use std::{error::Error, path::PathBuf};
#[cfg(target_os = "linux")]
use tracing_subscriber::EnvFilter;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
#[derive(Parser)]
#[command(about = "Share a RuaPC RDMA client pool across local processes")]
struct Args {
    /// Print enabled Cargo features for RuaPC, then exit.
    #[arg(long, exclusive = true)]
    build_features: bool,
    /// Path to a new Unix socket in a private directory for trusted clients.
    #[arg(long, required_unless_present = "build_features")]
    sock: Option<PathBuf>,
    /// JSON SocketPoolConfig for the manager's RDMA devices and limits.
    #[arg(long)]
    config: Option<PathBuf>,
}
#[cfg(target_os = "linux")]
fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let Some(sock) = args.sock else {
        for feature in ruapc::BUILD_FEATURES {
            println!("ruapc/{feature}");
        }
        return Ok(());
    };
    let filter = match std::env::var(EnvFilter::DEFAULT_ENV) {
        Ok(value) if !value.trim().is_empty() => EnvFilter::new(value),
        _ => EnvFilter::new("error,ruapcd=info,ruapc::metrics_export=info"),
    };
    tracing_subscriber::fmt().with_env_filter(filter).init();
    let config = match args.config {
        Some(path) => serde_json::from_reader(std::fs::File::open(path)?)?,
        None => ruapc::SocketPoolConfig::default(),
    };
    // New runtime, exporter and allocator threads inherit the startup CPU mask.
    // An embedded manager leaves its caller's runtime and threads alone.
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(rdma) = &config.rdma
        && let Some(workers) = rdma.prepare_daemon_cpus()
    {
        runtime.worker_threads(workers);
    }
    let runtime = runtime.enable_all().build()?;
    #[cfg(feature = "metrics")]
    let (diagnostics, exporter) = install_metrics()?;
    #[cfg(not(feature = "metrics"))]
    let diagnostics = Config::install()?;
    let result = runtime.block_on(ruapc::managed::serve_with_diagnostics(
        &sock,
        &config,
        diagnostics,
    ));
    if let Err(error) = result {
        // A worker that triggered the watchdog may never return from its
        // current poll. Avoid joining it or waiting for metrics on fatal exit.
        runtime.shutdown_background();
        return Err(error.into());
    }
    drop(runtime);
    #[cfg(feature = "metrics")]
    if let Some(control) = exporter {
        ruapc::metrics_export::shutdown(control);
    }
    Ok(())
}

#[cfg(all(target_os = "linux", feature = "metrics"))]
fn install_metrics() -> Result<(Config, Option<Control>), Box<dyn Error>> {
    let Some((recorder, control)) = ruapc::metrics_export::from_env("ruapcd") else {
        return Ok((Config::install()?, None));
    };
    let (config, recorder) = Config::with_exporter(recorder);
    metrics::set_global_recorder(recorder)?;
    tracing::info!("ruapcd metrics export enabled");
    Ok((config, Some(control)))
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("ruapcd requires Linux");
    std::process::exit(1);
}
