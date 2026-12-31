//! Dedicated RDMA recovery test. The controller carries commands over stdio.
//! Only workload traffic and normal connection management use the network.
#![forbid(unsafe_code)]

mod client;
mod observation;
mod workload;

use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use clap::{Parser, ValueEnum};
use ruapc::{Router, Server, SocketPoolConfig, bench_support};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use observation::{RtrStatus, View};
use workload::Audit;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const PATHS: usize = 4;
const LIMIT: Duration = Duration::from_secs(30);

fn parse_rtr_block(value: &str) -> std::result::Result<u64, String> {
    match ruapc::units::milliseconds(value)? {
        ms @ 1..=4000 => Ok(ms),
        _ => Err("RTR block duration must be between 1ms and 4s".into()),
    }
}

#[derive(Parser)]
enum Role {
    Server {
        #[arg(long)]
        device: String,
        /// Limit the server to one outgoing remote write per NIC.
        #[arg(long, conflicts_with = "rtr_fail_device")]
        source_credits: bool,
        /// Also advertise this UP device but reject its inbound QPs at RTR.
        #[arg(long)]
        rtr_fail_device: Option<String>,
        /// Hold a failing RTR transition for 1ms to 4s.
        #[arg(
            long = "rtr-block", value_name = "DURATION",
            requires = "rtr_fail_device", value_parser = parse_rtr_block
        )]
        rtr_block_ms: Option<u64>,
        #[arg(long, requires = "rtr_block_ms", default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=2))]
        rtr_block_count: u32,
        #[arg(long, requires = "rtr_block_ms", default_value_t = 8, value_parser = clap::value_parser!(u16).range(1..=256))]
        server_workers: u16,
        #[arg(long, requires = "rtr_block_ms", default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..=256))]
        server_dispatch_workers: u32,
        #[arg(long)]
        address: SocketAddr,
    },
    Client(client::Options),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
enum Fault {
    One,
    Capacity,
    All,
    Restart,
    Pause,
}

#[derive(Serialize, Deserialize)]
enum Command {
    Status,
    RtrBlock,
    Inject { fault: Fault, session: u64 },
    Release,
    Finish,
}

fn config(device: String) -> SocketPoolConfig {
    let mut config = SocketPoolConfig {
        buffer_pool_memory: 1 << 30,
        ..Default::default()
    };
    let rdma = config.rdma.as_mut().unwrap();
    rdma.path.device_filter = vec![device];
    rdma.peers.connections_per_peer = PATHS as u32;
    rdma.connection.recv_queue_len = 8;
    rdma.polling.dispatch_workers = 8;
    config
}

// main runs outside Tokio's worker pool. Blocking here leaves RPCs and CQ
// processing running, and EOF terminates both halves of the control channel.
fn receive<T: DeserializeOwned>() -> Result<T> {
    let mut line = String::new();
    if io::stdin().read_line(&mut line)? == 0 {
        return Err("recovery controller disconnected".into());
    }
    Ok(serde_json::from_str(&line)?)
}

fn request<T: DeserializeOwned>(target: char, command: Command) -> Result<T> {
    println!("{target}{}", serde_json::to_string(&command)?);
    receive()
}

async fn start(
    config: &SocketPoolConfig,
    address: SocketAddr,
    audit: &Arc<Audit>,
) -> Result<(Server, SocketAddr)> {
    let mut router = Router::default();
    audit.register(&mut router);
    let server = Server::create(router, config)?;
    let address = server.listen(address).await?;
    Ok((server, address))
}

// Stop only the dedicated test server, including its CQ threads. The helper
// acknowledges the pause after sending STOP and resumes its own parent on exit.
fn pause() -> Result<()> {
    let status = std::process::Command::new("sh")
        .arg("-ec")
        .arg(
            r#"trap 'kill -CONT "$PPID"' EXIT
                kill -STOP "$PPID"
                echo 0
                sleep 0.35"#,
        )
        .status()?;
    if !status.success() {
        return Err("could not pause the test server".into());
    }
    Ok(())
}

async fn server(
    device: String,
    source_credits: bool,
    rtr_fail_device: Option<String>,
    rtr_block_ms: Option<u64>,
    rtr_block_count: u32,
    server_dispatch_workers: u32,
    address: SocketAddr,
) -> Result<()> {
    let mut config = config(device.clone());
    let rdma = config.rdma.as_mut().unwrap();
    rdma.polling.dispatch_workers = server_dispatch_workers;
    if source_credits {
        rdma.remote_memory.max_inflight_remote_writes = 1;
    }
    let setup_threads = rdma.connection.setup_threads_per_device;
    if rtr_block_count == 2 && rtr_block_count != setup_threads {
        return Err("saturation test requires exactly two setup threads per device".into());
    }
    if let Some(failed) = &rtr_fail_device {
        if failed == &device {
            return Err("RTR injection requires two distinct server devices".into());
        }
        rdma.path.device_filter.push(failed.clone());
    }
    let audit = Arc::new(Audit::default());
    let (mut server, address) = start(&config, address, &audit).await?;
    // Install before publishing the bootstrap address, including on cycle 1.
    let rtr = rtr_fail_device
        .map(|failed| -> Result<_> {
            let fault = bench_support::fail_inbound_rtr(server.state(), &failed)?;
            if let Some(ms) = rtr_block_ms {
                fault.block_opens(rtr_block_count as usize, Duration::from_millis(ms))?;
            }
            Ok((failed, fault))
        })
        .transpose()?;
    println!("{}", serde_json::to_string(&address)?);
    let mut retired: Vec<std::sync::Weak<ruapc::State>> = Vec::new();
    let mut pressure: Option<bench_support::CqPressure> = None;
    loop {
        match receive()? {
            Command::RtrBlock => {
                // Keep this independent of the blocked setup threads.
                let (_, fault) = rtr.as_ref().ok_or("RTR failure is not armed")?;
                println!("{}", serde_json::to_string(&fault.blocked_opens())?);
            }
            Command::Status => {
                retired.retain(|state| state.strong_count() != 0);
                let mut view = View::local(server.state(), None).await?;
                view.retired = retired.len();
                view.cq_rejections = pressure.as_ref().map(|hold| hold.rejections());
                view.rtr = rtr.as_ref().map(|(failed, fault)| RtrStatus {
                    healthy: device.clone(),
                    failed: failed.clone(),
                    setup_threads_per_device: setup_threads,
                    opens: fault.opens(),
                    joins: fault.joins(),
                });
                println!("{}", serde_json::to_string(&view)?);
            }
            Command::Release => {
                let hold = pressure.take().ok_or("no CQ pressure to release")?;
                let rejected = hold.rejections();
                drop(hold);
                println!("{rejected}");
            }
            Command::Inject { fault, session } => {
                if rtr.is_some() {
                    return Err("cold-start RTR tests do not accept additional faults".into());
                }
                if pressure.is_some() {
                    return Err("previous CQ pressure has not been released".into());
                }
                let view = View::local(server.state(), None).await?;
                if !view.primary.covered() || view.primary.session != Some(session) {
                    return Err("server session changed before injection".into());
                }
                if fault == Fault::Pause {
                    pause()?;
                } else if fault == Fault::Capacity {
                    pressure = Some(bench_support::fail_inbound_at_capacity(
                        server.state(),
                        session,
                    )?);
                    println!("1");
                } else if fault == Fault::Restart {
                    retired.push(Arc::downgrade(server.state()));
                    server.stop();
                    println!("{PATHS}");
                    server.join().await;
                    drop(server);
                    (server, _) = start(&config, address, &audit).await?;
                } else {
                    let closed =
                        bench_support::fail_inbound(server.state(), session, fault == Fault::All);
                    println!("{closed}");
                }
            }
            Command::Finish => {
                if pressure.is_some() {
                    return Err("cannot finish with CQ pressure active".into());
                }
                // join() alone does not drain application handlers. Hold on to
                // the audit until no context from any generation can use it.
                retired.push(Arc::downgrade(server.state()));
                server.stop();
                server.join().await;
                drop(server);
                tokio::time::timeout(LIMIT, async {
                    while retired.iter().any(|s| s.strong_count() != 0) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
                println!("{}", serde_json::to_string(&audit.snapshot())?);
                return Ok(());
            }
        }
    }
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(io::stderr)
        .with_ansi(false)
        .init();
    let role = Role::parse();
    let workers = match &role {
        Role::Server { server_workers, .. } => usize::from(*server_workers),
        Role::Client(_) => 8,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;
    match role {
        Role::Server {
            device,
            source_credits,
            rtr_fail_device,
            rtr_block_ms,
            rtr_block_count,
            server_dispatch_workers,
            address,
            ..
        } => runtime.block_on(server(
            device,
            source_credits,
            rtr_fail_device,
            rtr_block_ms,
            rtr_block_count,
            server_dispatch_workers,
            address,
        )),
        Role::Client(options) => runtime.block_on(client::run(options)),
    }
}
