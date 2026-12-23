//! Client-side RDMA communication manager.
#[cfg(target_os = "linux")]
use clap::Parser;
#[cfg(all(target_os = "linux", feature = "metrics"))]
use metrics_exporter_summary::Control;
#[cfg(target_os = "linux")]
use ruapc::managed::admin::Config;
#[cfg(target_os = "linux")]
use std::{error::Error, path::PathBuf};
#[cfg(target_os = "linux")]
use tracing_subscriber::EnvFilter;

#[cfg(target_os = "linux")]
#[derive(Parser)]
#[command(about = "Share a RuaPC RDMA client pool across local processes")]
struct Args {
    /// Print enabled Cargo features for RuaPC, then exit.
    #[arg(long, exclusive = true)]
    build_features: bool,
    /// Path to a new Unix socket inside a private directory.
    #[arg(long, required_unless_present = "build_features")]
    sock: Option<PathBuf>,
    /// Optional separate, read-only Unix socket for ruapcctl.
    #[arg(long)]
    admin_sock: Option<PathBuf>,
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
    let (admin, exporter) = install_metrics(args.admin_sock)?;
    #[cfg(not(feature = "metrics"))]
    let admin = args.admin_sock.map(Config::install).transpose()?;
    let result = runtime.block_on(ruapc::managed::serve_with_admin(&sock, &config, admin));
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
fn install_metrics(
    path: Option<PathBuf>,
) -> Result<(Option<Config>, Option<Control>), Box<dyn Error>> {
    use metrics_util::layers::FanoutBuilder;

    let Some((recorder, control)) = ruapc::metrics_export::from_env("ruapcd") else {
        return Ok((path.map(Config::install).transpose()?, None));
    };
    let admin = if let Some(path) = path {
        let (config, local) = Config::with_recorder(path);
        let both = FanoutBuilder::default()
            .add_recorder(local)
            .add_recorder(recorder)
            .build();
        metrics::set_global_recorder(both)?;
        Some(config)
    } else {
        recorder.install()?;
        None
    };
    tracing::info!("ruapcd metrics export enabled");
    Ok((admin, Some(control)))
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("ruapcd requires Linux");
    std::process::exit(1);
}
