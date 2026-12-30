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

#[derive(Parser)]
enum Role {
    Server {
        #[arg(long)]
        device: String,
        /// Also advertise this UP device but reject its inbound QPs at RTR.
        #[arg(long)]
        rtr_fail_device: Option<String>,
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
    rtr_fail_device: Option<String>,
    address: SocketAddr,
) -> Result<()> {
    let mut config = config(device.clone());
    if let Some(failed) = &rtr_fail_device {
        if failed == &device {
            return Err("RTR injection requires two distinct server devices".into());
        }
        config
            .rdma
            .as_mut()
            .unwrap()
            .path
            .device_filter
            .push(failed.clone());
    }
    let audit = Arc::new(Audit::default());
    let (mut server, address) = start(&config, address, &audit).await?;
    // Install before publishing the bootstrap address, including on cycle 1.
    let rtr = rtr_fail_device
        .map(|failed| -> Result<_> {
            let fault = bench_support::fail_inbound_rtr(server.state(), &failed)?;
            Ok((failed, fault))
        })
        .transpose()?;
    println!("{}", serde_json::to_string(&address)?);
    let mut retired: Vec<std::sync::Weak<ruapc::State>> = Vec::new();
    let mut pressure: Option<bench_support::CqPressure> = None;
    loop {
        match receive()? {
            Command::Status => {
                retired.retain(|state| state.strong_count() != 0);
                let mut view = View::local(server.state(), None).await?;
                view.retired = retired.len();
                view.cq_rejections = pressure.as_ref().map(|hold| hold.rejections());
                view.rtr = rtr.as_ref().map(|(failed, fault)| RtrStatus {
                    healthy: device.clone(),
                    failed: failed.clone(),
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

#[tokio::main(worker_threads = 8)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(io::stderr)
        .with_ansi(false)
        .init();
    match Role::parse() {
        Role::Server {
            device,
            rtr_fail_device,
            address,
        } => server(device, rtr_fail_device, address).await,
        Role::Client(options) => client::run(options).await,
    }
}
