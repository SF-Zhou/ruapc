use std::{
    collections::HashSet,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    sync::{Arc, OnceLock, Weak},
    time::{Duration, Instant},
};

use foldhash::fast::RandomState;
use tokio::sync::watch;
use tokio_util::sync::DropGuard;

use super::{
    DevicePollers, PollerConfig, RdmaDevice, RdmaPathInfo, RdmaSocket, RdmaSocketPoolConfig,
    start_device_refresher,
};
#[cfg(test)]
use crate::Socket;
use crate::{BufferPool, Client, Endpoint, Result, State, TaskSupervisor};

mod peer;
mod qos;
pub(crate) use peer::PeerState;
pub(super) use qos::Activity;
pub(crate) use qos::SessionUse;
mod accept;
use accept::{AcceptLease, OpenBatch};
mod connect;
mod controller;
mod handshake;
use super::session::Stripe;
pub(super) use handshake::VerifiedSocket;
mod placement;
use placement::PathCandidate;
mod maintenance;
mod probe;
mod reconcile;
mod report;
mod retry;
mod setup;
mod setup_workers;
mod slots;

pub(super) type InboundSessions = dashmap::DashMap<[u64; 2], Weak<super::RdmaSession>, RandomState>;
type PathKey = (String, u8, u8, String, u8, u8);
type PeerMap = dashmap::DashMap<Endpoint, qos::PeerGroup, RandomState>;

#[cfg(feature = "test-support")]
pub(crate) struct InboundRtrFault {
    device: String,
    pub(crate) opens: AtomicUsize,
    pub(crate) joins: AtomicUsize,
    pub(crate) block: OnceLock<(usize, Duration)>,
    pub(crate) holds: std::sync::Mutex<Vec<(Instant, Option<Duration>)>>,
}

/// Counts a device connection from setup until the guard drops.
/// [`RegisterConn`](crate::rdma::RegisterConn) passes the guard to the poller.
pub(crate) struct ConnCountGuard {
    counts: Arc<Vec<AtomicUsize>>,
    index: usize,
}

impl ConnCountGuard {
    pub(crate) fn acquire(counts: &Arc<Vec<AtomicUsize>>, index: usize) -> Self {
        if let Some(count) = counts.get(index) {
            count.fetch_add(1, Ordering::AcqRel);
        }
        Self {
            counts: counts.clone(),
            index,
        }
    }
}

impl Drop for ConnCountGuard {
    fn drop(&mut self) {
        if let Some(count) = self.counts.get(self.index) {
            count.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// A pool managing RDMA sockets and their associated resources.
///
/// # Drop order
///
/// Stop supervised tasks and join the device pollers before dropping the
/// peer index and pool handles. Sessions hold weak paths. Each surviving
/// socket owns its QP and DMA holds, and each registration retains its
/// backing memory and protection domain.
pub struct RdmaSocketPool {
    /// Client for bootstrap control RPCs over the endpoint's declared
    /// bootstrap transport (no RDMA resources).
    pub bootstrap_client: Client,
    /// Fixed by ruapcd at startup or by the first direct prepare.
    managed: OnceLock<bool>,
    /// Supervisor for managing asynchronous tasks — dropped first so that
    /// watcher tasks finish and connections are marked for teardown.
    pub task_supervisor: TaskSupervisor,
    /// Setup queues follow the same pool-local index order as devices.
    setup_workers: Vec<setup_workers::DeviceWorkers>,
    #[cfg(test)]
    connect_gate: std::sync::Mutex<Option<setup::ConnectGate>>,
    /// Per-device completion poll threads. Dropped before `peers` so
    /// the threads are joined and release their `Arc<RdmaSocket>` clones.
    pollers: DevicePollers,
    /// Each endpoint groups its QoS sessions and shared slot budget.
    /// Dropped after tasks stop, before registration and device resources.
    peers: PeerMap,
    /// Live connection count per local RDMA device (outbound + inbound),
    /// indexed like `devices`. Drives least-connections
    /// placement and is advertised to peers via `RdmaPeerAdvertisement`.
    conn_counts: Arc<Vec<AtomicUsize>>,
    /// First lease publishes a generation. The last detach removes it.
    inbound: Arc<InboundSessions>,
    #[cfg(feature = "test-support")]
    inbound_rtr_fault: OnceLock<Arc<InboundRtrFault>>,
    /// Coalesces parallel opens until the initial prepare window ends.
    open_batches: dashmap::DashMap<[u64; 2], OpenBatch, RandomState>,
    /// Accept leases expire connections awaiting explicit activation.
    accept_leases: dashmap::DashMap<u64, AcceptLease, RandomState>,
    lease_sweeper_started: AtomicBool,
    /// All outbound attempts share the first block registration. The
    /// watch channel closes when the blocking allocator returns.
    first_registration: OnceLock<Option<watch::Receiver<()>>>,
    /// Shared buffer pool (owned by State, kept alive via Arc).
    /// Dropped after QPs → deregisters MRs.
    pub buffer_pool: Arc<BufferPool>,
    /// Configured runtime devices, shared with State. Each active device is
    /// also retained by its buffer-pool registrar.
    pub devices: Arc<[RdmaDevice]>,
    /// RDMA Queue Pair and connection settings.
    pub config: RdmaSocketPoolConfig,
    /// Sequence for the pool's cheap pseudo-random draws (P2C, jitter).
    rng_seq: AtomicUsize,
    /// Whether the background maintenance task has been started.
    maintenance_started: AtomicBool,
    /// Whether the independent connection health probe task has started.
    probe_started: AtomicBool,
    /// Round-robin cursor selecting the next QoS session to rebalance.
    rebalance_cursor: AtomicUsize,
    /// Buffer pool bytes pinned by the receive rings of live connections.
    ring_bytes: Arc<AtomicUsize>,
    /// Ensures the pool-undersized warning fires at most once.
    pool_capacity_warned: std::sync::atomic::AtomicBool,
}

impl RdmaSocketPool {
    /// Configure all outbound sessions before accepting SDK submissions.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn enable_managed_callbacks(&self) {
        self.managed
            .set(true)
            .expect("RDMA initiator role already selected");
    }

    /// Returns a guard that will stop all tasks when dropped.
    pub(crate) fn drop_guard(&self) -> DropGuard {
        self.task_supervisor.drop_guard()
    }

    /// Waits for all tasks to complete.
    pub(crate) async fn join(&self) {
        self.task_supervisor.all_stopped().await;
        for workers in &self.setup_workers {
            workers.close();
        }
    }

    /// How long a NIC pair stays penalized after setup or physical verification failed.
    pub(super) const PATH_BLACKLIST_TTL: Duration = Duration::from_secs(30);

    /// Creates a new pool using the shared devices and buffer pool.
    pub fn new(
        devices: Arc<[RdmaDevice]>,
        buffer_pool: Arc<BufferPool>,
        config: RdmaSocketPoolConfig,
    ) -> Result<Self> {
        config.validate()?;
        for device in devices.iter() {
            device.configure_admission(&config.remote_memory)?;
            let load = device.load(0);
            tracing::info!(
                device = %load.device,
                read_wr_limit = load.read_wr_limit,
                remote_write_limit = load.remote_write_limit,
                peer_read_limit = load.peer_read_limit,
                read_bytes_per_sec_limit = ?load.read_bytes_per_sec_limit,
                "RDMA remote memory admission configured"
            );
        }
        let task_supervisor = TaskSupervisor::create();
        start_device_refresher(devices.clone(), &task_supervisor);
        Ok(Self {
            managed: OnceLock::new(),
            bootstrap_client: Client {
                rdma_qos: None,
                middleware: (),
                timeout: std::time::Duration::from_secs(5),
                connect_timeout: std::time::Duration::from_secs(5),
                use_msgpack: true,
                max_retries: 2,
            },
            task_supervisor,
            setup_workers: devices
                .iter()
                .map(|device| {
                    setup_workers::DeviceWorkers::new(
                        device.index(),
                        config.connection.setup_threads_per_device,
                    )
                })
                .collect(),
            #[cfg(test)]
            connect_gate: Default::default(),
            pollers: DevicePollers::new(&devices, &config.polling),
            peers: PeerMap::default(),
            conn_counts: Arc::new((0..devices.len()).map(|_| AtomicUsize::new(0)).collect()),
            inbound: Arc::default(),
            #[cfg(feature = "test-support")]
            inbound_rtr_fault: OnceLock::new(),
            open_batches: dashmap::DashMap::default(),
            accept_leases: dashmap::DashMap::default(),
            lease_sweeper_started: AtomicBool::new(false),
            first_registration: OnceLock::new(),
            buffer_pool,
            devices,
            config,
            rng_seq: AtomicUsize::new(0),
            maintenance_started: AtomicBool::new(false),
            probe_started: AtomicBool::new(false),
            rebalance_cursor: AtomicUsize::new(0),
            ring_bytes: Arc::new(AtomicUsize::new(0)),
            pool_capacity_warned: std::sync::atomic::AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub(crate) async fn acquire_with_options(
        &self,
        endpoint: &Endpoint,
        avoided_remote_nics: &HashSet<String>,
        deadline: Option<Instant>,
        state: &Arc<State>,
    ) -> Result<Socket> {
        self.acquire_for_read(
            endpoint,
            Default::default(),
            avoided_remote_nics,
            deadline,
            state,
            0,
        )
        .await
        .map(|a| a.socket)
    }

    pub(crate) async fn acquire_for_read(
        &self,
        endpoint: &Endpoint,
        qos: crate::RdmaQos,
        avoided_remote_nics: &HashSet<String>,
        deadline: Option<Instant>,
        state: &Arc<State>,
        read_charge: u64,
    ) -> Result<crate::sockets::Acquired> {
        if let Some(socket) =
            self.try_acquire_for_read(endpoint, qos, avoided_remote_nics, read_charge)
        {
            return Ok(socket);
        }

        let (peer, activity) = self.acquire_peer(endpoint, qos, state)?;
        let socket = self
            .mailbox(&peer, state)
            .acquire(&peer, avoided_remote_nics, deadline, read_charge)
            .await?;
        Ok(crate::sockets::Acquired { socket, activity })
    }

    #[cfg(test)]
    pub(crate) fn try_acquire(
        &self,
        endpoint: &Endpoint,
        avoided_remote_nics: &HashSet<String>,
    ) -> Option<Socket> {
        self.try_acquire_for_read(endpoint, Default::default(), avoided_remote_nics, 0)
            .map(|a| a.socket)
    }

    pub(crate) fn try_acquire_for_read(
        &self,
        endpoint: &Endpoint,
        qos: crate::RdmaQos,
        avoided_remote_nics: &HashSet<String>,
        read_charge: u64,
    ) -> Option<crate::sockets::Acquired> {
        let group = self.peers.get(endpoint)?;
        let peer = group.find(qos)?;
        // A lock-free snapshot: requests neither contend with each other nor
        // wait for stripe writers or the peer's connect lock, which background
        // handshakes hold for whole round trips.
        let socket = peer.pick_stripe_for_read(avoided_remote_nics, read_charge)?;
        // The map read guard excludes retirement until we own a use.
        let activity = peer.activity.indexed_use();
        Some(crate::sockets::Acquired { socket, activity })
    }

    #[cfg(test)]
    fn existing_peer(&self, endpoint: &Endpoint) -> Option<Arc<PeerState>> {
        self.peers.get(endpoint)?.find(Default::default()).cloned()
    }

    /// Cheap pseudo-random draw for P2C sampling and interval jitter;
    /// uniqueness/quality requirements are modest, so a hash of a
    /// (sequence, nanos) pair suffices — no RNG dependency.
    fn pseudo_random(&self) -> u64 {
        pseudo_random(self.rng_seq.fetch_add(1, Ordering::Relaxed))
    }

    /// Penalizes a NIC pair towards this peer after setup or physical verification failed.
    fn blacklist_path(&self, peer: &PeerState, path: &RdmaPathInfo) {
        peer.controller.blacklist.lock().unwrap().insert(
            Self::path_key(path),
            Instant::now() + Self::PATH_BLACKLIST_TTL,
        );
    }

    pub(super) fn path_key(path: &RdmaPathInfo) -> PathKey {
        (
            path.local.device.clone(),
            path.local.port_num,
            path.local.gid_index,
            path.remote.device.clone(),
            path.remote.port_num,
            path.remote.gid_index,
        )
    }

    /// Whether the candidate's NIC pair towards this peer is currently
    /// penalized; expired entries are pruned on the way.
    fn is_blacklisted(&self, peer: &PeerState, candidate: &PathCandidate) -> bool {
        let mut blacklist = peer.controller.blacklist.lock().unwrap();
        let now = Instant::now();
        blacklist.retain(|_, until| *until > now);
        blacklist.contains_key(&Self::path_key(&candidate.path))
    }

    /// Poll thread tunables derived from the pool configuration.
    fn poller_config(&self) -> PollerConfig {
        PollerConfig {
            cq_len: self.config.polling.device_cq_len,
            read_limit: self.config.remote_memory.max_inflight_read_wrs,
            spin_us: self.config.polling.poll_spin_us,
            dispatch_workers: self.config.polling.dispatch_workers,
            dispatch_spin_us: self.config.polling.dispatch_spin_us,
        }
    }
}

impl Drop for RdmaSocketPool {
    fn drop(&mut self) {
        self.task_supervisor.stop();
        self.peers.clear();
    }
}

impl std::fmt::Debug for RdmaSocketPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RdmaSocketPool").finish()
    }
}

/// Cheap pseudo-random draw; see [`RdmaSocketPool::pseudo_random`].
fn pseudo_random(seq: usize) -> u64 {
    use std::hash::BuildHasher as _;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    RandomState::default().hash_one((seq, nanos))
}

fn next_attempt_id() -> u64 {
    static BASE: OnceLock<u64> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let base = *BASE.get_or_init(|| pseudo_random(0));
    loop {
        let id = base.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed));
        if id != 0 {
            return id;
        }
    }
}

#[cfg(test)]
mod group_tests {
    //! Address-group behavior needs no RDMA device or queue pair.

    use std::{collections::HashSet, net::SocketAddr, sync::Arc, time::Duration};

    use super::*;
    use crate::core::ContextEndpoint;
    use crate::http::HttpSocket;
    use crate::rdma::{RdmaService as _, rdma_service::RDMA_BOOTSTRAP_PROTOCOL_VERSION};
    use crate::{
        Context, Endpoint, ErrorKind, ListenMode, Listener, Router, Server, SocketPoolConfig,
        Transport,
    };

    fn pool_without_rdma_devices() -> RdmaSocketPool {
        let devices = Arc::from([]);
        let buffers = ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build();
        RdmaSocketPool::new(devices, buffers, RdmaSocketPoolConfig::default()).unwrap()
    }

    fn endpoint(ports: &[u16]) -> Endpoint {
        Endpoint::rdma(
            Transport::TCP,
            ports
                .iter()
                .map(|port| SocketAddr::from(([127, 0, 0, 1], *port))),
        )
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn normalized_groups_share_one_peer_and_connect_lock() {
        let context = Context::create(&bootstrap_config()).unwrap();
        let pool = context.state.socket_pool.rdma_pool().unwrap();
        let group = endpoint(&[41001, 41002]);
        let equivalent = endpoint(&[41002, 41001, 41002]);
        let barrier = Arc::new(tokio::sync::Barrier::new(16));
        let mut tasks = Vec::new();
        for index in 0..16 {
            let state = context.state.clone();
            let barrier = barrier.clone();
            let group = if index % 2 == 0 { &group } else { &equivalent }.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                state.socket_pool.rdma_pool().unwrap().peer(&group)
            }));
        }
        let mut tasks = tasks.into_iter();
        let peer = tasks.next().unwrap().await.unwrap();
        for task in tasks {
            assert!(Arc::ptr_eq(&peer, &task.await.unwrap()));
        }
        assert!(Arc::ptr_eq(&peer, &pool.peer(&group)));
        assert_eq!(pool.peers.len(), 1);
        let now = Instant::now();
        peer.touch(now);
        // Equivalent spellings share one peer; last use has 1 ms granularity.
        assert!(
            pool.existing_peer(&equivalent)
                .unwrap()
                .activity
                .last_used
                .get()
                .is_some_and(|used| used.max(now) - used.min(now) < Duration::from_millis(1)),
        );

        // Exercise the actual acquire path while the equivalent spelling owns
        // the connect lock. A separate peer would instead attempt TCP discovery.
        let _guard = peer.controller.pass.lock().await;
        let error = pool
            .acquire_with_options(
                &equivalent,
                &HashSet::new(),
                Some(Instant::now() + Duration::from_millis(20)),
                &context.state,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(error.msg.contains("waiting for RDMA peer"), "{error}");
        assert_eq!(pool.peers.len(), 1);
    }

    #[tokio::test]
    async fn overlapping_groups_keep_independent_peer_state() {
        let pool = pool_without_rdma_devices();
        let first = pool.peer(&endpoint(&[41001, 41002]));
        let overlapping = pool.peer(&endpoint(&[41002, 41003]));
        let subset = pool.peer(&endpoint(&[41001]));
        assert!(!Arc::ptr_eq(&first, &overlapping));
        assert!(!Arc::ptr_eq(&first, &subset));
        assert_eq!(pool.peers.len(), 3);

        let _guard = first.controller.pass.lock().await;
        assert!(overlapping.controller.pass.try_lock().is_ok());
        assert!(subset.controller.pass.try_lock().is_ok());
        first.touch(Instant::now());
        assert!(overlapping.activity.last_used.get().is_none());
        assert!(subset.activity.last_used.get().is_none());
    }

    fn mark_closed(socket: &Socket) -> bool {
        match socket {
            Socket::TCP(socket) => socket.mark_closed(),
            Socket::WS(socket) => socket.mark_closed(),
            Socket::HTTP(HttpSocket::Stream(socket)) => socket.mark_closed(),
            Socket::HTTP(HttpSocket::ForResponse(_)) => false,
            #[cfg(feature = "rdma")]
            Socket::RDMA(_) => false,
        }
    }

    fn bootstrap_config() -> SocketPoolConfig {
        // Keep the real bootstrap service and RDMA pool, but register no RDMA
        // devices. Discovery and bootstrap entry-point failover require no verbs
        // work, and a UNIFIED listener can serve every bootstrap transport.
        let mut config = SocketPoolConfig {
            listen_mode: ListenMode::UNIFIED,
            ..Default::default()
        };
        config.rdma.as_mut().unwrap().path.device_filter =
            vec!["ruapc-test-no-matching-rdma-device".into()];
        config
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bootstrap_group_reconnects_through_another_listener_for_every_transport() {
        for bootstrap_transport in [Transport::TCP, Transport::WS, Transport::HTTP] {
            let config = bootstrap_config();
            let server = Server::create(Router::default(), &config).unwrap();
            assert!(server.state().rdma_devices.is_empty());
            let first = Listener::new();
            let second = Listener::new();
            let first_addr = first
                .start_listen("127.0.0.1:0".parse().unwrap(), server.state())
                .await
                .unwrap();
            let second_addr = second
                .start_listen("127.0.0.1:0".parse().unwrap(), server.state())
                .await
                .unwrap();
            let unavailable = "127.0.0.1:0".parse().unwrap();
            let group = Endpoint::rdma(bootstrap_transport, [second_addr, unavailable, first_addr])
                .unwrap();
            let peer = PeerState::new(group.clone());
            let context = Context::create(&SocketPoolConfig {
                rdma: None,
                ..Default::default()
            })
            .unwrap();
            let bootstrap = peer.bootstrap_context(&context.state);
            let ContextEndpoint::Endpoint(bootstrap_endpoint) = &bootstrap.endpoint else {
                panic!("bootstrap must retain an address group");
            };
            assert_eq!(bootstrap_endpoint.transport(), bootstrap_transport);
            assert_eq!(bootstrap_endpoint.addrs(), group.addrs());
            let client = Client {
                max_retries: 0,
                ..Default::default()
            };
            let info = client.discover(&bootstrap, &()).await.unwrap();
            assert_eq!(info.protocol_version, RDMA_BOOTSTRAP_PROTOCOL_VERSION);
            assert!(info.devices.is_empty());
            let original = context
                .state
                .socket_pool
                .acquire(bootstrap_endpoint, &context.state)
                .await
                .unwrap();

            // The normalized group tries port zero, then the lower live port.
            // Stop that accept loop and invalidate its cached connection. The same
            // bootstrap context must still discover through the other listener.
            let (closed, remaining) = if first_addr < second_addr {
                (&first, &second)
            } else {
                (&second, &first)
            };
            closed.stop();
            closed.join().await;
            assert!(mark_closed(&original));
            let info = client.discover(&bootstrap, &()).await.unwrap();
            assert_eq!(info.protocol_version, RDMA_BOOTSTRAP_PROTOCOL_VERSION);
            let replacement = context
                .state
                .socket_pool
                .acquire(bootstrap_endpoint, &context.state)
                .await
                .unwrap();
            assert_ne!(replacement.conn_id(), original.conn_id());

            remaining.stop();
            remaining.join().await;
            server.stop();
            tokio::time::timeout(Duration::from_secs(5), server.join())
                .await
                .unwrap();
        }
    }
}

#[cfg(test)]
mod session_tests {
    //! Real RC pairs, with the handler held across loss of its original path.

    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use ruapc_rdma::GidType;
    use ruapc_wire::RdmaBinding;
    use schemars::JsonSchema;
    use serde::{Deserialize, Serialize};
    use tokio::{
        sync::{mpsc, oneshot},
        task::JoinHandle,
        time::{sleep, timeout},
    };

    use super::{connect::PathFailure, placement::gid_ip};
    use crate::{
        BufferPool, Client, Context, Endpoint, ErrorKind, Message, MsgMeta, PayloadFormat,
        ReplyKind, Result, ResultBufferReply, Router, Server, Socket, SocketPoolConfig, Transport,
        core::ContextEndpoint,
        rdma::{
            RdmaSocket, RdmaSubnetDomains, RdmaSubnetPolicy,
            test_utils::{make_rdma_devices, small_rdma_config},
        },
        service,
    };

    const WAIT: Duration = Duration::from_secs(5);

    fn manual_stalls() -> SocketPoolConfig {
        let mut config = small_rdma_config();
        // Drive both edges explicitly while exercising real QPs.
        config.rdma.as_mut().unwrap().probe.stall_timeout_ms = 0;
        config
    }

    #[derive(Serialize, Deserialize, JsonSchema)]
    struct EchoAttachment {
        tag: String,
    }

    #[service]
    trait SessionRpc {
        async fn gated_reply(&self, ctx: &Context, len: &u32) -> Result<String>;
        async fn echo_attachment(
            &self,
            ctx: &Context,
            req: &EchoAttachment,
        ) -> ResultBufferReply<String>;
    }

    struct Gate {
        request: MsgMeta,
        inbound: u64,
        resume: oneshot::Sender<()>,
    }

    struct Handler {
        started: mpsc::UnboundedSender<Gate>,
        executions: AtomicUsize,
    }

    impl Handler {
        async fn wait_for_fault(&self, ctx: &Context) {
            let inbound = ctx
                .rdma_ingress()
                .expect("expected an RDMA request")
                .conn_id;
            self.executions.fetch_add(1, Ordering::Relaxed);
            let (resume, wait) = oneshot::channel();
            self.started
                .send(Gate {
                    request: ctx.msg_meta().clone(),
                    inbound,
                    resume,
                })
                .unwrap();
            wait.await.unwrap();
        }
    }

    impl SessionRpc for Handler {
        async fn gated_reply(&self, ctx: &Context, len: &u32) -> Result<String> {
            self.wait_for_fault(ctx).await;
            Ok("x".repeat(*len as usize))
        }

        async fn echo_attachment(
            &self,
            ctx: &Context,
            req: &EchoAttachment,
        ) -> ResultBufferReply<String> {
            self.wait_for_fault(ctx).await;
            let data = ctx.remote_read_all().await?;
            let receipt = ctx.remote_write_all(&data).await?;
            Ok(receipt.into_reply(req.tag.clone()))
        }
    }

    struct Fixture {
        server: Server,
        context: Context,
        endpoint: Endpoint,
        handler: Arc<Handler>,
        started: mpsc::UnboundedReceiver<Gate>,
    }

    impl Fixture {
        async fn new() -> Self {
            Self::with_config(small_rdma_config(), Router::default()).await
        }

        async fn with_config(config: SocketPoolConfig, client_router: Router) -> Self {
            Self::with_routers(config, client_router, Router::default()).await
        }

        async fn with_routers(
            mut config: SocketPoolConfig,
            client_router: Router,
            mut router: Router,
        ) -> Self {
            let peers = &mut config.rdma.as_mut().unwrap().peers;
            peers.connections_per_peer = peers.connections_per_peer.max(2);
            peers.preconnect_max_per_peer = peers.connections_per_peer;
            let (tx, started) = mpsc::unbounded_channel();
            let handler = Arc::new(Handler {
                started: tx,
                executions: AtomicUsize::new(0),
            });
            handler.clone().ruapc_export(&mut router);
            let server = Server::create(router, &config).unwrap();
            let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
            let context = Context::create_with_router(client_router, &config)
                .unwrap()
                .with_endpoint(endpoint.clone());
            Self {
                server,
                context,
                endpoint,
                handler,
                started,
            }
        }

        async fn connect(&self, endpoint: &Endpoint) -> Vec<(Arc<RdmaSocket>, Arc<RdmaSocket>)> {
            self.connect_when(endpoint, |_| true).await
        }

        // The requested QP count can be reached before placement has
        // rebalanced the session across both remote NICs.
        async fn connect_both_nics(&self) -> Vec<(Arc<RdmaSocket>, Arc<RdmaSocket>)> {
            self.connect_when(&self.endpoint, |paths| {
                paths
                    .iter()
                    .any(|p| p.path.remote.device != paths[0].path.remote.device)
            })
            .await
        }

        async fn connect_when(
            &self,
            endpoint: &Endpoint,
            placed: impl Fn(&[Arc<RdmaSocket>]) -> bool,
        ) -> Vec<(Arc<RdmaSocket>, Arc<RdmaSocket>)> {
            let state = &self.context.state;
            let Socket::RDMA(first) = state.socket_pool.acquire(endpoint, state).await.unwrap()
            else {
                panic!("expected an RDMA connection");
            };
            let pool = state.socket_pool.rdma_pool().unwrap();
            let count = pool.config.peers.connections_per_peer as usize;
            let peer = pool.peer(endpoint);
            let server = self.server.state().socket_pool.rdma_pool().unwrap();
            let ready = |socket: &Arc<RdmaSocket>| socket.state.is_ok() && socket.is_active();
            timeout(WAIT, async {
                loop {
                    let client: Vec<_> = peer.all_sockets().into_iter().filter(ready).collect();
                    let inbound: Vec<_> = server
                        .inbound_session(first.session.token)
                        .into_iter()
                        .flat_map(|session| session.registered_paths())
                        .filter(ready)
                        .collect();
                    if client.len() == count && inbound.len() == count && placed(&client) {
                        for sockets in [&client, &inbound] {
                            assert_eq!(sockets[0].session.token, first.session.token);
                            for (i, socket) in sockets.iter().enumerate() {
                                assert!(Arc::ptr_eq(&sockets[0].session, &socket.session));
                                assert!(sockets[..i].iter().all(|s| s.conn_id != socket.conn_id));
                            }
                        }
                        return client
                            .into_iter()
                            .map(|client| {
                                let server = inbound
                                    .iter()
                                    .find(|server| server.conn_id == client.accepted_id)
                                    .expect("the accepted path ID must identify the other end");
                                (client, server.clone())
                            })
                            .collect();
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("all QPs must join and activate on both sides")
        }

        /// Issue one READ on the chosen QP without session rerouting.
        async fn read_on(&self, (reader, peer): &(Arc<RdmaSocket>, Arc<RdmaSocket>)) -> Result<()> {
            use crate::remote_memory::WriteTarget;
            use ruapc_memory::{BufferSet, CopyBatch, CopyOp, RemoteSpace};

            const LEN: usize = 4096;
            let mut source = self.server.state().buffer_pool.allocate(LEN).unwrap();
            source.set_len(LEN);
            source.fill(0xa5);
            let regions = [source.remote_buffer_info(peer.device_index())?];
            let remote = RemoteSpace::new(&regions)?;
            let mut destination = self.context.state.buffer_pool.allocate(LEN).unwrap();
            destination.set_len(LEN);
            destination.fill(0);
            let target = WriteTarget::new(BufferSet::new(vec![destination]));
            let ops = [CopyOp::new(0, 0, LEN as u64)];
            let batch = CopyBatch::new(&ops)?;
            reader
                .read_into_target(&remote, &batch, target.clone(), None)
                .await?;
            let returned = target.seal(None).await.unwrap();
            assert_eq!(returned[0].as_slice(), source.as_slice());
            Ok(())
        }

        /// Start at the handler boundary so the test can poll each write
        /// independently. The reverse RPC and the client's READ are real.
        async fn write_on(
            &self,
            (client, server): &(Arc<RdmaSocket>, Arc<RdmaSocket>),
        ) -> Result<()> {
            use crate::{remote_memory::WriteTarget, task::MemoryRoutes};
            use ruapc_memory::BufferSet;

            const LEN: usize = 4096;
            let state = &self.context.state;
            let mut destination = state.buffer_pool.allocate(LEN).unwrap();
            destination.set_len(LEN);
            destination.fill(0);
            let target = WriteTarget::new(BufferSet::new(vec![destination]));
            let (id, _response) = state.waiter.alloc_until(
                Instant::now() + WAIT,
                MemoryRoutes {
                    write_target: Some(target.clone()),
                    ..Default::default()
                },
            );
            state.waiter.bind_connection(id, client.session.conn_id);
            let mut meta = MsgMeta::request("Test/write".into(), id, PayloadFormat::MessagePack)
                .with_timeout_ms(5000);
            meta.write_len = target.write_len();
            meta.set_prefer_rdma_ingress(true);
            let ctx = Context::server_ctx(self.server.state(), Socket::RDMA(server.clone()), meta);
            let mut source = ctx.state.buffer_pool.allocate(LEN).unwrap();
            source.set_len(LEN);
            source.fill(0x5a);
            let _receipt = ctx.remote_write_all(&[source]).await?;
            assert_eq!(target.seal_now().unwrap()[0].as_slice(), &[0x5a; LEN]);
            Ok(())
        }

        async fn start(&mut self, len: u32) -> (JoinHandle<Result<String>>, Gate) {
            let ctx = self.context.clone();
            let call = tokio::spawn(async move {
                Client {
                    timeout: WAIT * 6,
                    max_retries: 0,
                    ..Default::default()
                }
                .gated_reply(&ctx, &len)
                .await
            });
            let gate = timeout(WAIT, self.started.recv()).await.unwrap().unwrap();
            assert!(gate.request.rdma_binding() == RdmaBinding::Session);
            (call, gate)
        }

        async fn shutdown(self) {
            self.context.state.socket_pool.stop();
            self.server.stop();
            timeout(WAIT, async {
                tokio::join!(self.context.state.socket_pool.join(), self.server.join());
            })
            .await
            .unwrap();
            assert_eq!(self.context.state.waiter.pending_count(), 0);
            assert_eq!(self.server.state().waiter.pending_count(), 0);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn affinity_skips_foreign_sessions_and_draining_paths() {
        use crate::rdma::ManagedTraffic;
        let fixture = Fixture::with_config(manual_stalls(), Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (out, incoming) = &paths[0];
        let session = &out.session;
        assert!(session.managed_path(out, ManagedTraffic::Request).is_none());
        assert!(
            session
                .managed_path(incoming, ManagedTraffic::ReadSource)
                .is_none()
        );
        assert!(
            session
                .preferred_ingress(&Arc::downgrade(incoming))
                .is_none()
        );
        let ingress = Arc::downgrade(out);
        assert!(Arc::ptr_eq(
            &session.preferred_ingress(&ingress).unwrap(),
            out
        ));
        out.set_stalled(true);
        assert!(session.preferred_ingress(&ingress).is_none());
        let other = &paths[1].0;
        let _ = session.managed_path(other, ManagedTraffic::WriteTarget);
        assert!(
            session
                .managed_path(other, ManagedTraffic::Request)
                .is_none_or(|chosen| chosen.conn_id == other.conn_id)
        );
        out.set_stalled(false);
        assert!(session.preferred_ingress(&ingress).is_some());
        out.mark_draining();
        assert!(out.state.is_ok());
        assert!(session.preferred_ingress(&ingress).is_none());
        assert_eq!(session.select().unwrap().conn_id, paths[1].0.conn_id);
        drop(paths);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn a_request_overtaking_retirement_uses_its_healthy_return_path() {
        let (sender, mut retirements) = mpsc::unbounded_channel();
        let mut router = Router::default();
        router.wrap_method("RdmaService/retire_path", move |original| {
            let original = Arc::new(original);
            Box::new(move |ctx, payload| {
                sender.send((original.clone(), ctx, payload)).unwrap();
                Ok(())
            })
        });
        let mut fixture = Fixture::with_routers(manual_stalls(), Router::default(), router).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let peer = fixture
            .context
            .state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        let (failed, stale) = &paths[0];
        failed.set_error();
        let (retire, ctx, payload) = timeout(WAIT, retirements.recv()).await.unwrap().unwrap();
        // From the acceptor's perspective both paths are still healthy.
        // Do not release the notice until the next request has completed.
        assert!(stale.state.is_ok());
        let (call, gate) = fixture.start(11).await;
        assert_eq!(gate.inbound, paths[1].1.conn_id);
        assert!(gate.request.prefer_rdma_ingress());
        gate.resume.send(()).unwrap();
        assert_eq!(
            timeout(WAIT, call).await.unwrap().unwrap().unwrap(),
            "x".repeat(11)
        );
        retire(ctx, payload).unwrap();
        timeout(WAIT, async {
            while failed.session.has_unconfirmed_retirement() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!stale.state.is_ok());
        let (call, gate) = fixture.start(7).await;
        assert!(!gate.request.prefer_rdma_ingress());
        gate.resume.send(()).unwrap();
        assert_eq!(
            timeout(WAIT, call).await.unwrap().unwrap().unwrap(),
            "x".repeat(7)
        );
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 2);
        drop(connecting);
        fixture.shutdown().await;
    }

    async fn reply_after_path_loss(len: u32) {
        let mut fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;

        // Even a complete match on the original request ID and response flags
        // from an overlapping address group must leave the waiter intact.
        let second = fixture
            .server
            .listen("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let other = Endpoint::rdma(Transport::TCP, [fixture.endpoint.addrs()[0], second]).unwrap();
        let foreign = fixture.connect(&other).await;
        assert_ne!(foreign[0].0.session.conn_id, paths[0].0.session.conn_id);
        assert_ne!(foreign[0].1.session.conn_id, paths[0].1.session.conn_id);

        let (call, gate) = fixture.start(len).await;
        let state = &fixture.context.state;
        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        let (client, server) = paths
            .iter()
            .find(|(_, socket)| socket.conn_id == gate.inbound)
            .unwrap();
        let msgid = gate.request.msgid;
        assert!(
            state
                .waiter
                .pending_on_connection(msgid, client.session.conn_id)
        );
        let fake = Message {
            meta: gate.request.response_to(ReplyKind::Application),
            ..Default::default()
        };
        state
            .handle_recv(&Socket::RDMA(foreign[0].0.clone()), fake)
            .unwrap();

        // Only the caller sees the fault. No probe or maintenance timer is
        // enabled. A notice over its sibling must retire the server path.
        client.set_error();
        timeout(WAIT, async {
            while server.state.is_ok() {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("client retirement notice");
        assert!(
            state
                .waiter
                .pending_on_connection(msgid, client.session.conn_id)
        );
        let retired = Arc::downgrade(server);
        drop(paths);
        timeout(WAIT, async {
            while retired.strong_count() != 0 {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("a pending business handler must not retain its retired ingress QP");
        gate.resume.send(()).unwrap();
        let result = timeout(WAIT, call).await.unwrap().unwrap().unwrap();
        assert_eq!(result, "x".repeat(len as usize));
        assert!(!state.waiter.contains_message_id(msgid));
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn inline_response_survives_loss_of_the_request_qp() {
        reply_after_path_loss(7).await;
    }

    fn queued_sends(mut config: SocketPoolConfig) -> SocketPoolConfig {
        let rdma = config.rdma.as_mut().unwrap();
        rdma.probe.stall_timeout_ms = 0;
        // Disabling stall detection also disables signaling the first SEND.
        // Give the activation RPC its own completion on both ends.
        rdma.connection.send_signal_interval = 1;
        config
    }

    async fn fill_send_window(path: &RdmaSocket) {
        // Activation uses DATA credits. A late completion or peer ACK could
        // otherwise release a credit and post the frame we intend to move.
        timeout(WAIT, async {
            while path.state.window_pressure() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("prior DATA sends must settle before blocking the window");
        // Hold every DATA credit without posting a WR that could return one.
        while let crate::rdma::SendPermit::Granted { .. } = path.state.try_acquire() {}
        assert!(path.state.window_full());
    }

    #[tokio::test]
    async fn a_queued_delivery_fails_its_request_waiter_when_only_its_qp_is_lost() {
        let fixture =
            Fixture::with_config(queued_sends(small_rdma_config()), Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let failed = &paths[0].0;
        let sibling = &paths[1].0;
        fill_send_window(failed).await;
        let state = &fixture.context.state;
        let (id, waiting) = state.waiter.alloc(Duration::from_secs(60));
        let (other, live) = state.waiter.alloc(Duration::from_secs(60));
        state.waiter.bind_connection(other, sibling.session.conn_id);
        let mut meta = MsgMeta::request("Session/queued".into(), id, PayloadFormat::MessagePack);
        let socket = Socket::RDMA(failed.clone());
        let body = "x".repeat(128 << 10);
        socket.send(&mut meta, &body, state).await.unwrap();
        // A queued response with a live local waiter's numeric ID belongs to the peer.
        let mut response =
            MsgMeta::response(other, PayloadFormat::MessagePack, ReplyKind::Application);
        socket.send(&mut response, &body, state).await.unwrap();
        assert!(
            state
                .waiter
                .pending_on_connection(id, failed.session.conn_id)
        );
        failed.set_error();
        assert_eq!(
            timeout(WAIT, waiting.recv())
                .await
                .unwrap()
                .unwrap_err()
                .kind,
            ErrorKind::ConnectionClosed
        );
        assert!(sibling.state.is_ok());
        assert!(
            state
                .waiter
                .pending_on_connection(other, sibling.session.conn_id)
        );
        drop(live);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn recovery_rejects_a_foreign_waiter_with_the_same_session_token() {
        let fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (client, server) = &paths[0];
        assert_eq!(client.session.token, server.session.token);

        // An outstanding reservation counts as pending work after ingress closes.
        let (tx, rx) = mpsc::channel(1);
        let permit = tx.try_reserve().unwrap();
        client
            .session
            .recover_pending(fixture.server.state(), client, Default::default(), rx);
        assert!(tx.is_closed());
        assert_eq!(client.session.available_recovery_permits(), None);
        drop(permit);
        fixture.shutdown().await;
    }

    async fn lose_path_with_queued_reply(len: u32) -> Result<String> {
        // Use the admission count as a barrier for reply submission below.
        let mut config = queued_sends(small_rdma_config());
        config.max_inflight_requests = usize::MAX;
        let mut fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (call, gate) = fixture.start(len).await;
        let inflight = &fixture.server.state().server_inflight;
        assert!(inflight.load(Ordering::Relaxed) > 0);
        let peer = fixture
            .context
            .state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        let (client, server) = &paths[0];
        fill_send_window(server).await;
        paths[1].1.state.set_suspect(true);
        gate.resume.send(()).unwrap();
        // Dispatch finishes only after the reply has been accepted.
        timeout(WAIT, async {
            while inflight.load(Ordering::Relaxed) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!call.is_finished());
        paths[1].1.state.set_suspect(false);
        client.set_error();
        server.set_error();
        let result = timeout(WAIT, call).await.unwrap().unwrap();
        assert!(paths[1].0.state.is_ok() && paths[1].1.state.is_ok());
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(connecting);
        fixture.shutdown().await;
        result
    }

    #[tokio::test]
    async fn hard_failure_moves_a_queued_reply_without_reexecuting_the_handler() {
        assert_eq!(
            lose_path_with_queued_reply(13).await.unwrap(),
            "x".repeat(13)
        );
    }

    #[tokio::test]
    async fn hard_failure_reports_a_queued_large_reply_to_its_caller() {
        let error = lose_path_with_queued_reply(128 << 10).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(error.msg.contains("response was posted"));
    }

    #[tokio::test]
    async fn hard_failure_moves_a_queued_request_with_its_original_deadline() {
        let mut fixture =
            Fixture::with_config(queued_sends(small_rdma_config()), Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (out, incoming) = &paths[0];
        let (other, sibling) = &paths[1];
        let mut ctx = fixture.context.clone();
        let state = &ctx.state;
        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        fill_send_window(out).await;
        other.state.set_suspect(true);
        let client = Client {
            timeout: WAIT * 6,
            max_retries: 0,
            ..Default::default()
        };
        let deadline = Instant::now() + WAIT;
        ctx.deadline = Some(deadline);
        let mut call = Box::pin(client.gated_reply(&ctx, &7));
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(state.waiter.pending_count(), 1);
        // Once the ingress slot is free, the poller owns the frame in its
        // FIFO. Keep it there long enough to distinguish the wire budgets.
        timeout(WAIT, async {
            while out.pending_sender.capacity() != out.pending_sender.max_capacity() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 0);
        other.state.set_suspect(false);
        out.set_error();
        incoming.set_error();
        let gate = timeout(WAIT, fixture.started.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(gate.inbound, sibling.conn_id);
        assert_eq!(
            state
                .waiter
                .deadline_on_connection(gate.request.msgid, out.session.conn_id),
            Some(deadline)
        );
        assert!(u128::from(gate.request.timeout_ms) <= WAIT.as_millis() - 40);
        gate.resume.send(()).unwrap();
        assert_eq!(timeout(WAIT, call).await.unwrap().unwrap(), "xxxxxxx");
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn hard_failure_drains_a_late_permit_and_filters_each_packed_request() {
        let mut fixture =
            Fixture::with_config(queued_sends(small_rdma_config()), Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (out, incoming) = &paths[0];
        let state = &fixture.context.state;
        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        fill_send_window(out).await;
        let slot = out.pending_sender.try_reserve().unwrap();
        let waiter = &state.waiter;
        let (first, a) = waiter.alloc(WAIT * 2);
        let (cancelled, cancel) = waiter.alloc(WAIT * 2);
        let (expired, expire) = waiter.alloc(Duration::ZERO);
        let (last, b) = waiter.alloc(WAIT * 2);
        let mut packed = state.buffer_pool.allocate(4096).unwrap();
        packed.set_len(0);
        for (msgid, len) in [(first, 3u32), (cancelled, 4), (expired, 5), (last, 6)] {
            waiter.bind_connection(msgid, out.session.conn_id);
            let meta = MsgMeta::request(
                "SessionRpc/gated_reply".into(),
                msgid,
                PayloadFormat::MessagePack,
            )
            .with_timeout_ms(10_000);
            ruapc_wire::frame::append_message(&mut packed, &meta, &len).unwrap();
        }
        // Model a sender paused between the final state check and slot.send.
        // close() rejects new permits but this permit can still publish.
        out.set_error();
        incoming.set_error();
        timeout(WAIT, out.pending_sender.closed()).await.unwrap();
        drop(cancel);
        slot.send(packed);
        let mut live = vec![first, last];
        for _ in 0..2 {
            let gate = timeout(WAIT, fixture.started.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(gate.inbound, paths[1].1.conn_id);
            assert!(live.contains(&gate.request.msgid));
            live.retain(|id| *id != gate.request.msgid);
            gate.resume.send(()).unwrap();
        }
        for (receiver, len) in [(a, 3), (b, 6)] {
            let msg = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
            let reply = msg
                .payload
                .deserialize::<Result<String>>(&msg.meta)
                .unwrap();
            assert_eq!(reply.unwrap(), "x".repeat(len));
        }
        assert_eq!(
            timeout(WAIT, expire.recv())
                .await
                .unwrap()
                .unwrap_err()
                .kind,
            ErrorKind::Timeout
        );
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 2);
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn hard_failures_share_and_release_the_session_recovery_limit() {
        let mut fixture =
            Fixture::with_config(queued_sends(small_rdma_config()), Router::default()).await;
        let original = fixture.connect(&fixture.endpoint).await;
        let (running, gate) = fixture.start(11).await;
        let session = &original[0].0.session;
        let state = &fixture.context.state;
        let (msgid, cancelled) = state.waiter.alloc(WAIT * 6);
        state.waiter.bind_connection(msgid, session.conn_id);
        let mut late = state.buffer_pool.allocate(512).unwrap();
        late.set_len(0);
        let mut meta = gate.request.clone();
        meta.msgid = msgid;
        ruapc_wire::frame::append_message(&mut late, &meta, &9u32).unwrap();
        let wait_for_capacity = |expected| async move {
            timeout(WAIT, async {
                while session.available_recovery_permits() != Some(expected) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the session must account for outstanding ingress reservations");
        };

        // Leave every ingress permit outstanding at closure. Each recovery
        // task must wait for its last producer, even across QP replacement.
        let mut held = Vec::new();
        let per_qp = original[0].0.pending_sender.max_capacity();
        assert_eq!(2 * per_qp, 2048);
        for (out, incoming) in &original {
            held.push(out.pending_sender.try_reserve_many(per_qp).unwrap());
            out.retire_from_peer();
            incoming.retire_from_peer();
            wait_for_capacity((2 - held.len()) * per_qp).await;
            let repaired = fixture.connect(&fixture.endpoint).await;
            assert!(Arc::ptr_eq(session, &repaired[0].0.session));
        }

        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let client = Client {
            timeout: WAIT * 6,
            max_retries: 0,
            ..Default::default()
        };
        let paths = fixture.connect(&fixture.endpoint).await;
        let connecting = peer.controller.pass.lock().await;
        let (out, incoming) = &paths[0];
        fill_send_window(out).await;
        paths[1].0.state.set_suspect(true);
        let mut first = Box::pin(client.gated_reply(&fixture.context, &3));
        let mut second = Box::pin(client.gated_reply(&fixture.context, &5));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        paths[1].0.state.set_suspect(false);
        out.retire_from_peer();
        incoming.retire_from_peer();
        for call in [first, second] {
            let error = timeout(WAIT, call).await.unwrap().unwrap_err();
            assert_eq!(error.kind, ErrorKind::Overloaded);
        }
        assert_eq!(session.available_recovery_permits(), Some(0));
        assert!(
            state
                .waiter
                .pending_on_connection(gate.request.msgid, session.conn_id)
        );
        gate.resume.send(()).unwrap();
        assert_eq!(
            timeout(WAIT, running).await.unwrap().unwrap().unwrap(),
            "x".repeat(11)
        );
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(connecting);

        // One cancelled frame frees just its own slot. The next QP can
        // hand off a live request even though neither batch has drained.
        drop(cancelled);
        held[0].next().unwrap().send(late);
        wait_for_capacity(1).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        assert!(Arc::ptr_eq(session, &paths[0].0.session));
        let connecting = peer.controller.pass.lock().await;
        fill_send_window(&paths[0].0).await;
        paths[1].0.state.set_suspect(true);
        let mut call = Box::pin(client.gated_reply(&fixture.context, &7));
        assert!(futures_util::poll!(&mut call).is_pending());
        paths[1].0.state.set_suspect(false);
        paths[0].0.retire_from_peer();
        paths[0].1.retire_from_peer();
        let gate = timeout(WAIT, fixture.started.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(gate.inbound, paths[1].1.conn_id);
        gate.resume.send(()).unwrap();
        assert_eq!(timeout(WAIT, call).await.unwrap().unwrap(), "xxxxxxx");
        wait_for_capacity(1).await;
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 2);
        drop(held.pop().unwrap());
        wait_for_capacity(per_qp + 1).await;
        drop(held);
        wait_for_capacity(2048).await;
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn large_response_is_delivered_over_the_remaining_qp() {
        // The fixture negotiates a 16 KiB inline limit.
        reply_after_path_loss(64 * 1024).await;
    }

    /// Use independent loopback paths if two RoCEv2 devices have distinct
    /// usable GIDs. Single-NIC hosts (including RXE CI) still use two QPs.
    fn attachment_config() -> SocketPoolConfig {
        let mut config = small_rdma_config();
        let mut nics = Vec::new();
        for device in make_rdma_devices().iter() {
            let info = device.info();
            let ip = info
                .ports
                .iter()
                .filter(|port| port.is_usable() && port.port_attr.link_layer.is_ethernet())
                .flat_map(|port| &port.gids)
                .filter(|gid| gid.gid_type == GidType::RoCEv2)
                .filter_map(|gid| gid_ip(&gid.gid))
                .find(|ip| {
                    !ip.is_unspecified()
                        && !ip.is_loopback()
                        && !nics.iter().any(|(_, seen)| seen == ip)
                });
            if let Some(ip) = ip {
                nics.push((info.name.clone(), ip));
                if nics.len() == 2 {
                    let rdma = config.rdma.as_mut().unwrap();
                    rdma.path.device_filter = nics.iter().map(|(name, _)| name.clone()).collect();
                    rdma.path.subnets = RdmaSubnetDomains::new(
                        nics.iter().map(|(_, ip)| vec![(*ip).into()]).collect(),
                    );
                    rdma.path.subnet_policy = RdmaSubnetPolicy::Require;
                    rdma.peers.connections_per_remote_nic = 1;
                    break;
                }
            }
        }
        config
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum FaultStage {
        Queued,
        Request,
        ReadAdmission,
        StalledAdmission,
        RefreshTimeout,
        SenderAdmissionTimeout,
        ReverseRead,
    }

    async fn round_trip_after_path_loss(
        config: SocketPoolConfig,
        tag_size: usize,
        stage: FaultStage,
    ) {
        let multiple_nics = config.rdma.as_ref().unwrap().path.device_filter.len() == 2;
        let mut router = Router::default();
        let (arrived, mut pending) = mpsc::unbounded_channel();
        if stage == FaultStage::ReverseRead {
            router.wrap_method("MemoryService/read_into_target", move |original| {
                let original = Arc::new(original);
                Box::new(move |ctx, payload| {
                    arrived.send((original.clone(), ctx, payload)).unwrap();
                    Ok(())
                })
            });
        }
        let mut server_router = Router::default();
        let exports = Arc::new(AtomicUsize::new(0));
        for router in [&mut router, &mut server_router] {
            let exports = exports.clone();
            router.wrap_method("RdmaService/read_regions", move |original| {
                let exports = exports.clone();
                Box::new(move |ctx, payload| {
                    exports.fetch_add(1, Ordering::Relaxed);
                    if stage == FaultStage::RefreshTimeout {
                        // Deliberately leave the physical control request unanswered.
                        return Ok(());
                    }
                    original(ctx, payload)
                })
            });
        }
        let mut fixture = Fixture::with_routers(config, router, server_router).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        if multiple_nics {
            assert_ne!(paths[0].0.path.local.device, paths[1].0.path.local.device);
            assert_ne!(paths[0].1.path.local.device, paths[1].1.path.local.device);
        }
        // Only a change of registration domain or sender port needs a refresh.
        let export_domain = |(client, server): &(Arc<RdmaSocket>, Arc<RdmaSocket>)| {
            let path = if stage == FaultStage::ReverseRead {
                client
            } else {
                server
            };
            (path.remote_domain, path.path.remote.port_num)
        };
        // Queued requests re-export read keys before the first SEND. The peer
        // sees the new ingress and should never have to refresh those keys.
        let expected_exports = usize::from(
            stage != FaultStage::Queued && export_domain(&paths[0]) != export_domain(&paths[1]),
        );
        let state = &fixture.context.state;
        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        let make_buffer = |len| {
            let mut buffer = state.buffer_pool.allocate(len).unwrap();
            buffer.set_len(len);
            buffer
        };
        // Source and destination boundaries deliberately differ.
        let mut sources = [make_buffer(1927), make_buffer(4009)];
        for (i, byte) in sources
            .iter_mut()
            .flat_map(|buffer| buffer.iter_mut())
            .enumerate()
        {
            *byte = (i % 251) as u8;
        }
        let mut destinations = [make_buffer(2048), make_buffer(3888)];
        for buffer in &mut destinations {
            buffer.fill(0xff);
        }
        let pointers = destinations.each_ref().map(|b| b.as_ptr() as usize);
        let write_len = destinations.iter().map(|b| b.len() as u64).sum::<u64>();
        let expected_reads = (stage == FaultStage::Queued).then(|| {
            let device = paths[1].0.device_index();
            sources
                .each_ref()
                .map(|b| b.remote_buffer_info(device).unwrap())
        });
        let request = EchoAttachment {
            tag: "y".repeat(tag_size),
        };
        let client = Client {
            timeout: WAIT * 6,
            max_retries: 0,
            ..Default::default()
        };
        let attached = client
            .with_read_buffers(&sources)
            .with_write_buffers(destinations.into());
        let mut call = Box::pin(attached.echo_attachment(&fixture.context, &request));
        if stage == FaultStage::Queued {
            // Publish the inline request to the first QP's full window.
            // The borrowing future stays live to service both memory routes.
            fill_send_window(&paths[0].0).await;
            paths[1].0.state.set_suspect(true);
            assert!(futures_util::poll!(&mut call).is_pending());
            assert_eq!(state.waiter.pending_count(), 1);
            assert!(paths[0].0.bandwidth_limiter.send_debt_us() > 0);
            paths[1].0.state.set_suspect(false);
            paths[0].0.set_error();
            paths[0].1.set_error();
        }
        let fault = async {
            let gate = fixture.started.recv().await.unwrap();
            assert!(gate.request.rdma_binding() == RdmaBinding::Session);
            assert_eq!(gate.request.write_len, write_len);
            let close = |accepted_id| {
                let (client, server) = paths
                    .iter()
                    .find(|(_, socket)| socket.conn_id == accepted_id)
                    .unwrap();
                assert!(client.state.is_ok() && server.state.is_ok());
                client.set_error();
                server.set_error();
            };
            match stage {
                FaultStage::Queued => {
                    assert_eq!(gate.inbound, paths[1].1.conn_id);
                    assert_eq!(&gate.request.read_regions[..], &expected_reads.unwrap());
                    assert!(paths[1].0.bandwidth_limiter.send_debt_us() > 0);
                    gate.resume.send(()).unwrap();
                }
                FaultStage::ReadAdmission | FaultStage::StalledAdmission => {
                    let (_, origin) = paths
                        .iter()
                        .find(|(_, s)| s.conn_id == gate.inbound)
                        .unwrap();
                    // Waiting on this NIC holds the ingress QP's first SQ credit,
                    // but the provider has received no WR.
                    let blocked = origin.read_credits().hold_device_capacity();
                    gate.resume.send(()).unwrap();
                    while origin.read_credits().is_idle() {
                        tokio::task::yield_now().await;
                    }
                    if stage == FaultStage::StalledAdmission {
                        origin.set_stalled(true);
                        // Both QPs share this device. Keep it blocked until
                        // the unposted READ moves to the other SQ.
                        let (_, sibling) = paths
                            .iter()
                            .find(|(_, s)| s.conn_id != gate.inbound)
                            .unwrap();
                        while sibling.read_credits().is_idle() {
                            tokio::task::yield_now().await;
                        }
                        assert!(origin.is_active() && origin.state.is_ok());
                        assert!(origin.read_credits().is_idle());
                        assert_eq!(origin.qp().pending_read_count(), 0);
                    } else {
                        close(gate.inbound);
                    }
                    drop(blocked);
                }
                FaultStage::SenderAdmissionTimeout => {
                    let (sibling, _) = paths
                        .iter()
                        .find(|(_, s)| s.conn_id != gate.inbound)
                        .unwrap();
                    let port = &sibling.bandwidth_limiter;
                    if port.send_debt_us() < 500_000 {
                        // At one byte/second this idle burst is admitted immediately.
                        // The subsequent key refresh must refuse its own charge under
                        // the READ watchdog, well before the original RPC expires.
                        port.reserve_send_delay(65_536, Instant::now() + WAIT)
                            .unwrap();
                    }
                    close(gate.inbound);
                    gate.resume.send(()).unwrap();
                }
                FaultStage::Request => {
                    let origin = paths
                        .iter()
                        .find(|(_, s)| s.conn_id == gate.inbound)
                        .unwrap();
                    let retired = Arc::downgrade(&origin.1);
                    close(gate.inbound);
                    drop(paths);
                    // The original handler still owns its Context. Its ingress
                    // QP can be destroyed before the first attachment READ.
                    while retired.strong_count() != 0 {
                        sleep(Duration::from_millis(2)).await;
                    }
                    gate.resume.send(()).unwrap();
                }
                FaultStage::RefreshTimeout => {
                    close(gate.inbound);
                    gate.resume.send(()).unwrap();
                }
                FaultStage::ReverseRead => {
                    gate.resume.send(()).unwrap();
                    // The server has completed its READ and sent the reverse
                    // request. Retire that exact path before the client can
                    // check out the target or post a single READ.
                    let (handler, ctx, payload) = pending.recv().await.unwrap();
                    assert!(ctx.rdma_session().is_some());
                    let Some(socket) = ctx.rdma_ingress() else {
                        panic!("expected a reverse RDMA request");
                    };
                    let retired = Arc::downgrade(&socket);
                    close(socket.accepted_id);
                    // Run the controller's eviction under the held connect
                    // lock. Keep its replacement off this two-QP fixture.
                    peer.observe_losses();
                    drop(socket);
                    drop(paths);
                    while retired.strong_count() != 0 {
                        sleep(Duration::from_millis(2)).await;
                    }
                    handler(ctx, payload).unwrap();
                }
            }
        };
        let (result, ()) = timeout(WAIT, async { tokio::join!(call, fault) })
            .await
            .unwrap();
        assert_eq!(exports.load(Ordering::Relaxed), expected_exports);
        if matches!(
            stage,
            FaultStage::RefreshTimeout | FaultStage::SenderAdmissionTimeout
        ) {
            assert_eq!(result.unwrap_err().kind, ErrorKind::RdmaReadTimeout);
            drop(connecting);
            fixture.shutdown().await;
            return;
        }
        let (tag, recovered) = result.unwrap().into_parts();
        assert!(pending.try_recv().is_err(), "reverse request was replayed");
        assert_eq!(tag, request.tag);
        let buffers = recovered.into_available().unwrap();
        assert!(buffers.iter().map(|b| b.as_ptr() as usize).eq(pointers));
        assert!(
            buffers
                .iter()
                .flat_map(|buffer| buffer.iter())
                .eq(sources.iter().flat_map(|buffer| buffer.iter()))
        );
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(connecting);
        fixture.shutdown().await;
    }

    async fn queued_attachments(mut config: SocketPoolConfig) {
        // Each sender port can admit the source once. Its charge remains
        // visible until the handler checks the surviving path's keys.
        let rdma = config.rdma.as_mut().unwrap();
        rdma.remote_memory.bandwidth_limit_ratio = 1e-15;
        rdma.remote_memory.bandwidth_limit_max_wait_ms = 0;
        round_trip_after_path_loss(queued_sends(config), 11, FaultStage::Queued).await;
    }

    #[tokio::test]
    async fn hard_failure_moves_queued_read_and_write_attachments_without_recharging() {
        queued_attachments(small_rdma_config()).await;
    }

    #[tokio::test]
    async fn hard_failure_moves_queued_attachments_across_nics_when_available() {
        let config = attachment_config();
        if config.rdma.as_ref().unwrap().path.device_filter.len() == 2 {
            queued_attachments(config).await;
        }
    }

    #[tokio::test]
    async fn queued_write_reuses_registration_on_a_sibling_qp() {
        queued_write_after_path_loss(small_rdma_config(), false).await;
    }

    #[tokio::test]
    async fn queued_write_rejects_an_unregistered_replacement_nic() {
        let config = attachment_config();
        if config.rdma.as_ref().unwrap().path.device_filter.len() == 2 {
            queued_write_after_path_loss(config, true).await;
        }
    }

    async fn queued_write_after_path_loss(config: SocketPoolConfig, cross_nic: bool) {
        let mut fixture = Fixture::with_config(queued_sends(config), Router::default()).await;
        let mut paths = fixture.connect(&fixture.endpoint).await;
        paths.sort_by_key(|(path, _)| path.device_index());
        let (out, incoming) = &paths[0];
        let (other, sibling) = &paths[1];
        assert_eq!(out.device_index(), 0);
        assert_eq!(other.device_index(), usize::from(cross_nic));
        let state = &fixture.context.state;
        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;

        // Two QPs on the same NIC share this registration. A second NIC
        // must reject the request before SEND even though the handler
        // never issues a READ.
        let pool = BufferPool::new(vec![state.rdma_devices[0].registrar()]);
        let mut target = pool.allocate(4).unwrap();
        target.set_len(4);
        target.copy_from_slice(b"keep");
        let ptr = target.as_ptr();
        let client = Client {
            timeout: WAIT * 6,
            max_retries: 0,
            ..Client::default()
        };
        let attached = client.with_write_buffers(vec![target]);
        fill_send_window(out).await;
        other.state.set_suspect(true);
        let mut call = Box::pin(attached.gated_reply(&fixture.context, &7));
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(state.waiter.pending_count(), 1);
        assert!(out.session.available_recovery_permits().is_none());
        other.state.set_suspect(false);
        out.set_error();
        incoming.set_error();

        if cross_nic {
            let error = timeout(WAIT, call).await.unwrap().unwrap_err();
            assert_eq!(error.kind, ErrorKind::InvalidArgument);
            assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 0);
        } else {
            let gate = timeout(WAIT, fixture.started.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(gate.inbound, sibling.conn_id);
            assert_eq!(gate.request.write_len, 4);
            gate.resume.send(()).unwrap();
            assert_eq!(timeout(WAIT, call).await.unwrap().unwrap(), "xxxxxxx");
            assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        }
        // A call routed directly to the sibling would never have queued for recovery.
        assert!(out.session.available_recovery_permits().is_some());
        let returned = attached.take_write_buffers().into_available().unwrap();
        assert_eq!(returned.len(), 1);
        assert_eq!(returned[0].as_ptr(), ptr);
        assert_eq!(returned[0].as_slice(), b"keep");
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn read_and_write_attachments_after_request_path_loss() {
        let mut config = small_rdma_config();
        let remote_memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        // On the single-port fixture each direction can admit its attachment
        // once. A second charge on the sibling QP would immediately fail.
        remote_memory.bandwidth_limit_ratio = 1e-15;
        remote_memory.bandwidth_limit_max_wait_ms = 0;
        round_trip_after_path_loss(config, 11, FaultStage::Request).await;
    }

    #[tokio::test]
    async fn large_request_attachments_change_nics_when_available() {
        round_trip_after_path_loss(attachment_config(), 64 * 1024, FaultStage::Request).await;
    }

    #[tokio::test]
    async fn reverse_read_refreshes_source_after_its_own_path_fails_before_dispatch() {
        round_trip_after_path_loss(attachment_config(), 11, FaultStage::ReverseRead).await;
    }

    #[tokio::test]
    async fn unposted_attachment_changes_qps_while_blocked_on_its_first_credit() {
        round_trip_after_path_loss(small_rdma_config(), 11, FaultStage::ReadAdmission).await;
    }

    #[tokio::test]
    async fn stall_moves_an_attachment_before_its_first_wr_without_closing_the_qp() {
        round_trip_after_path_loss(manual_stalls(), 11, FaultStage::StalledAdmission).await;
    }

    #[tokio::test]
    async fn read_watchdog_bounds_session_activation_and_returns_unposted_buffers() {
        let mut config = small_rdma_config();
        config.rdma.as_mut().unwrap().remote_memory.read_timeout_ms = 40;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (source_path, reader) = &paths[0];
        let source = fixture.context.state.buffer_pool.allocate(64).unwrap();
        let meta = {
            let mut meta =
                MsgMeta::request(Default::default(), 0, PayloadFormat::Json).with_timeout_ms(5000);
            meta.read_regions = Socket::RDMA(source_path.clone())
                .export_regions(std::slice::from_ref(&source))
                .unwrap();
            meta
        };
        let ctx = Context::server_ctx(fixture.server.state(), Socket::RDMA(reader.clone()), meta);
        for (_, path) in &paths {
            path.reset_activation();
        }
        let destination = ctx.state.buffer_pool.allocate(64).unwrap();
        let before = destination.as_ptr();
        let error = timeout(
            Duration::from_secs(1),
            ctx.remote_read(&[crate::CopyOp::new(0, 0, 64)], vec![destination]),
        )
        .await
        .expect("waiting for a selectable QP must use the READ watchdog")
        .unwrap_err();
        assert_eq!(error.error.kind, ErrorKind::RdmaReadTimeout);
        assert_eq!(error.recovered_buffers().unwrap()[0].as_ptr(), before);
        assert!(
            paths
                .iter()
                .all(|(_, s)| s.qp().pending_read_count() == 0 && s.state.is_ok())
        );
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn read_watchdog_bounds_cross_nic_key_refresh() {
        let mut config = attachment_config();
        if config.rdma.as_ref().unwrap().path.device_filter.len() < 2 {
            return;
        }
        config.rdma.as_mut().unwrap().remote_memory.read_timeout_ms = 150;
        round_trip_after_path_loss(config, 11, FaultStage::RefreshTimeout).await;
    }

    #[tokio::test]
    async fn new_sender_port_admission_obeys_the_read_watchdog() {
        let mut config = attachment_config();
        let rdma = config.rdma.as_mut().unwrap();
        if rdma.path.device_filter.len() < 2 {
            return;
        }
        rdma.remote_memory.read_timeout_ms = 150;
        rdma.remote_memory.bandwidth_limit_ratio = 1e-15;
        round_trip_after_path_loss(config, 11, FaultStage::SenderAdmissionTimeout).await;
    }

    #[tokio::test]
    async fn replacement_qp_can_complete_a_call_that_predates_its_handshake() {
        let mut fixture = Fixture::new().await;
        let original = fixture.connect(&fixture.endpoint).await;
        let (call, gate) = fixture.start(11).await;
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let (failed, remote) = original
            .iter()
            .find(|(_, socket)| socket.conn_id == gate.inbound)
            .unwrap();
        // Only the server detects this failure. Retirement, peer removal
        // and replenishment must all run without fresh business traffic.
        remote.set_error();
        timeout(WAIT, async {
            while failed.state.is_ok() || peer.healthy_count() != 2 {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("automatic repair of a peer-reported failure");
        let repaired = fixture.connect(&fixture.endpoint).await;
        assert!(Arc::ptr_eq(&failed.session, &repaired[0].0.session));
        assert!(Arc::ptr_eq(&remote.session, &repaired[0].1.session));
        let connecting = peer.controller.pass.lock().await;
        for (client, server) in &original {
            client.set_error();
            server.set_error();
        }
        gate.resume.send(()).unwrap();
        let result = timeout(WAIT, call).await.unwrap().unwrap().unwrap();
        assert_eq!(result, "x".repeat(11));
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn last_path_loss_fails_pending_call_and_reconnect_starts_new_session() {
        let mut fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (call, gate) = fixture.start(8).await;
        let state = &fixture.context.state;
        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        for (client, server) in &paths {
            client.set_error();
            server.set_error();
        }
        let error = timeout(WAIT, call)
            .await
            .expect("must not wait for the request deadline")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert!(!state.waiter.contains_message_id(gate.request.msgid));
        drop(connecting);

        let replacement = fixture.connect(&fixture.endpoint).await;
        assert_ne!(paths[0].0.session.token, replacement[0].0.session.token);
        assert_ne!(paths[0].0.session.conn_id, replacement[0].0.session.conn_id);
        let (next, active) = fixture.start(13).await;
        gate.resume.send(()).unwrap();
        active.resume.send(()).unwrap();
        assert_eq!(
            timeout(WAIT, next).await.unwrap().unwrap().unwrap(),
            "x".repeat(13)
        );
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 2);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn blocked_response_can_switch_to_a_path_added_after_send_started() {
        let fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (client, server) = &paths[0];
        let state = &fixture.context.state;
        let peer = state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        paths[1].0.retire_from_peer();
        paths[1].1.retire_from_peer();

        // Block the only remaining QP before it can publish the delivery request.
        // Holding permits leaves the queue empty and avoids posting test data.
        let slots = server
            .pending_sender
            .try_reserve_many(server.pending_sender.max_capacity())
            .unwrap();
        let (msgid, response) = state.waiter.alloc(WAIT * 3);
        state.waiter.bind_connection(msgid, client.session.conn_id);
        let mut meta = MsgMeta::response(msgid, PayloadFormat::MessagePack, ReplyKind::Application);
        let payload = "y".repeat(64 * 1024);
        let hint = Arc::downgrade(server);
        let mut send = Box::pin(server.session.respond(
            &hint,
            &mut meta,
            &payload,
            fixture.server.state(),
            Some(Instant::now() + WAIT * 3),
        ));
        assert!(futures_util::poll!(&mut send).is_pending());
        drop(connecting);

        // Let the sibling join while the send waits. Only that new member
        // can now deliver the response and receive its receipt.
        fixture.connect(&fixture.endpoint).await;
        let connecting = peer.controller.pass.lock().await;
        client.retire_from_peer();
        server.retire_from_peer();
        timeout(WAIT, send).await.unwrap().unwrap();
        drop(slots);
        let message = timeout(WAIT, response.recv()).await.unwrap().unwrap();
        assert_eq!(
            message
                .payload
                .deserialize::<String>(&message.meta)
                .unwrap(),
            payload
        );
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn large_response_survives_path_closure_during_serialization() {
        struct CloseDuringSerialize<'a> {
            path: &'a RdmaSocket,
            text: String,
        }

        impl Serialize for CloseDuringSerialize<'_> {
            fn serialize<S: serde::Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                self.path.retire_from_peer();
                serializer.serialize_str(&self.text)
            }
        }

        let fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (client, origin) = &paths[0];
        // Keep the sibling routable, but make the first attempt use origin.
        paths[1].1.state.set_suspect(true);
        let (msgid, response) = fixture.context.state.waiter.alloc(WAIT);
        fixture
            .context
            .state
            .waiter
            .bind_connection(msgid, client.session.conn_id);
        let mut meta = MsgMeta::response(msgid, PayloadFormat::MessagePack, ReplyKind::Application);
        let payload = CloseDuringSerialize {
            path: origin,
            text: "z".repeat(64 * 1024),
        };
        origin
            .session
            .respond(
                &Arc::downgrade(origin),
                &mut meta,
                &payload,
                fixture.server.state(),
                Some(Instant::now() + WAIT),
            )
            .await
            .unwrap();
        let message = timeout(WAIT, response.recv()).await.unwrap().unwrap();
        assert_eq!(
            message
                .payload
                .deserialize::<String>(&message.meta)
                .unwrap(),
            payload.text
        );
        fixture.shutdown().await;
    }

    type ActivationHandler = Arc<dyn Fn(Context, crate::Payload) -> Result<()> + Send + Sync>;

    /// Leave the initial connections alone, then intercept activation of the
    /// candidate under test once all the incumbent paths have been verified.
    fn intercept_migration<F>(router: &mut Router, handle: F) -> impl FnOnce() + use<F>
    where
        F: Fn(&ActivationHandler, Context, crate::Payload) -> Result<()> + Send + Sync + 'static,
    {
        let gate = Arc::new(AtomicBool::new(false));
        let intercept = gate.clone();
        router.wrap_method("RdmaService/activate_path", move |original| {
            let original: ActivationHandler = Arc::from(original);
            Box::new(move |ctx, payload| {
                if intercept.load(Ordering::Acquire) {
                    handle(&original, ctx, payload)
                } else {
                    original(ctx, payload)
                }
            })
        });
        move || gate.store(true, Ordering::Release)
    }

    #[tokio::test]
    async fn migration_verifies_before_switch_and_bounds_drain_when_bootstrap_ack_is_lost() {
        use crate::rdma::{RdmaService as _, StripePhase, rdma_service::DrainPathRequest};
        let mut router = Router::default();
        let (verifying, mut verification) = mpsc::unbounded_channel();
        let intercept = intercept_migration(&mut router, move |original, ctx, payload| {
            verifying.send((original.clone(), ctx, payload)).unwrap();
            Ok(())
        });
        let (processed, mut notices) = mpsc::unbounded_channel();
        router.wrap_method("RdmaService/drain_path", move |_| {
            Box::new(move |ctx, payload| {
                let notice: DrainPathRequest = payload.deserialize(ctx.msg_meta())?;
                assert!(matches!(
                    ctx.endpoint,
                    ContextEndpoint::Connected(Socket::TCP(_))
                ));
                let processed = processed.clone();
                tokio::spawn(async move {
                    ().drain_path(&ctx, &notice).await.unwrap();
                    let _ = processed.send(notice);
                    // Lose every ACK, including retries.
                });
                Ok(())
            })
        });
        let mut config = small_rdma_config();
        config.rdma.as_mut().unwrap().maintenance.drain_timeout_ms = 600;
        let mut fixture = Fixture::with_routers(config, Router::default(), router).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        intercept();
        let (call, gate) = fixture.start(64 * 1024).await;
        let (old, remote) = paths
            .iter()
            .find(|(_, p)| p.conn_id == gate.inbound)
            .unwrap();
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let connect = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let replacement = pool
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let new_path = replacement.socket().clone();
        let (admitted, ()) = tokio::join!(
            pool.admit_replacing(&peer, state, old, replacement),
            async {
                let (activate, ctx, payload) =
                    timeout(WAIT, verification.recv()).await.unwrap().unwrap();
                assert_eq!(new_path.phase(), StripePhase::Prepared);
                assert_eq!(
                    ctx.rdma_control_path().unwrap().phase(),
                    StripePhase::Prepared
                );
                assert!(old.is_active() && remote.is_active());
                activate(ctx, payload).unwrap();
            },
        );
        assert!(admitted.unwrap());
        drop(connect);
        let notice = timeout(WAIT, notices.recv()).await.unwrap().unwrap();
        assert_eq!(notice.accepted_id, old.accepted_id);
        assert_eq!(notice.session_token, old.session.token);
        assert_eq!(old.phase(), StripePhase::Draining);
        assert_eq!(remote.phase(), StripePhase::Draining);
        assert!(new_path.is_active());
        let acceptor = fixture.server.state().socket_pool.rdma_pool().unwrap();
        // A matching physical ID in a different generation has no authority.
        let stale = DrainPathRequest {
            session_token: [1, 2],
            ..DrainPathRequest::for_path(&new_path, 0)
        };
        acceptor.drain_accepted(&stale).unwrap();
        gate.resume.send(()).unwrap();
        assert_eq!(
            timeout(WAIT, call).await.unwrap().unwrap().unwrap().len(),
            64 * 1024
        );
        timeout(Duration::from_secs(2), async {
            while old.state.is_ok() || remote.state.is_ok() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("lost ACK must not extend either drain");
        assert!(new_path.state.is_ok());
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn failed_replacement_probe_penalizes_its_pair() {
        let fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let connect = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let pair = &plan.candidates[0];
        let candidate = pool.connect_stripe(&peer, state, pair).await.unwrap();
        candidate.socket().set_error();
        let err = pool
            .admit_replacing(&peer, state, &paths[0].0, candidate)
            .await
            .unwrap_err();
        assert!(matches!(err, PathFailure::TryNext(_)));
        assert!(pool.is_blacklisted(&peer, pair));
        assert!(paths[0].0.is_active() && paths[0].1.is_active());
        assert!(peer.placement().draining.is_none());
        drop(connect);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn overloaded_candidate_probe_preserves_the_incumbent_without_penalizing_the_pair() {
        let mut router = Router::default();
        router.wrap_method("RdmaService/probe", |_| {
            Box::new(|mut ctx, _| {
                tokio::spawn(async move { ctx.send_err_rsp(ErrorKind::Overloaded.into()).await });
                Ok(())
            })
        });
        let fixture = Fixture::with_routers(small_rdma_config(), Router::default(), router).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let connect = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let candidate = pool
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let failed = candidate.socket().clone();
        let (origin, inbound) = &paths[0];
        let err = pool
            .admit_replacing(&peer, state, origin, candidate)
            .await
            .unwrap_err();
        assert!(matches!(err, PathFailure::Stop(_)));
        assert_eq!(err.into_error().kind, ErrorKind::Overloaded);
        assert!(origin.is_active() && inbound.is_active());
        assert!(!failed.state.is_ok());
        assert!(!pool.is_blacklisted(&peer, &plan.candidates[0]));
        assert!(peer.contains_active(origin));
        assert!(peer.placement().draining.is_none());
        drop(connect);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn candidate_failure_after_activation_ack_preserves_the_incumbent() {
        use crate::rdma::RdmaService as _;
        let mut router = Router::default();
        let (arrived, mut requests) = mpsc::unbounded_channel();
        let intercept = intercept_migration(&mut router, move |_, ctx, _| {
            arrived.send(ctx).unwrap();
            Ok(())
        });
        let fixture = Fixture::with_routers(small_rdma_config(), Router::default(), router).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        intercept();
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let connect = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let candidate = pool
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let path = candidate.socket().clone();
        let (old, inbound) = &paths[0];
        let mut admit = Box::pin(pool.admit_replacing(&peer, state, old, candidate));

        let mut request = tokio::select! {
            result = &mut admit => panic!("published before activation: {result:?}"),
            request = requests.recv() => request.unwrap(),
        };
        let id = request.msg_meta().msgid;
        ().activate_path(&request, &()).await.unwrap();
        request.send_rsp::<(), crate::Error>(Ok(())).await;
        // Pause the migration after its successful ACK has reached the local
        // waiter, then fail the candidate before it can replace the incumbent.
        timeout(WAIT, async {
            while state.waiter.contains_message_id(id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        path.set_error();
        assert_eq!(
            admit.await.unwrap_err().into_error().kind,
            ErrorKind::ConnectionClosed
        );
        assert!(old.is_active() && inbound.is_active());
        assert!(peer.contains_active(old));
        assert!(peer.placement().draining.is_none());
        drop(connect);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn rollback_retires_a_remotely_activated_candidate_after_a_lost_ack() {
        use crate::rdma::RdmaService as _;
        let mut router = Router::default();
        let (observed, mut activated) = mpsc::unbounded_channel();
        let intercept = intercept_migration(&mut router, move |_, mut ctx, _| {
            let observed = observed.clone();
            tokio::spawn(async move {
                ().activate_path(&ctx, &()).await.unwrap();
                let path = ctx.rdma_control_path().unwrap().clone();
                assert!(path.is_active() && path.accept_lease_id().is_none());
                observed.send(path).unwrap();
                // Deliver the same caller-visible failure as a lost ACK,
                // after successful activation removed the prepare lease.
                ctx.send_err_rsp(ErrorKind::Timeout.into()).await;
            });
            Ok(())
        });
        let fixture = Fixture::with_routers(small_rdma_config(), Router::default(), router).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        intercept();
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let connect = peer.controller.pass.lock().await;
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let candidate = pool
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let err = pool
            .admit_replacing(&peer, state, &paths[0].0, candidate)
            .await
            .unwrap_err();
        assert!(matches!(err, PathFailure::Stop(_)));
        assert_eq!(err.into_error().kind, ErrorKind::Timeout);
        assert!(!pool.is_blacklisted(&peer, &plan.candidates[0]));
        let abandoned = timeout(WAIT, activated.recv()).await.unwrap().unwrap();
        timeout(WAIT, async {
            while abandoned.state.is_ok() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("rollback must close an activated but unpublished candidate");
        assert!(paths[0].0.is_active() && paths[0].1.is_active());
        drop(connect);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn drain_reroutes_an_unaccepted_request_and_reply_but_preserves_physical_controls() {
        move_unaccepted_sends(false, 2).await;
    }

    #[tokio::test]
    async fn stall_reroutes_unaccepted_sends_within_the_original_budget_on_the_same_nic() {
        move_unaccepted_sends(true, 1).await;
    }

    #[tokio::test]
    async fn stall_respects_zero_retries_while_waiting_for_admission() {
        move_unaccepted_sends(true, 0).await;
    }

    #[tokio::test]
    async fn last_retry_uses_a_healthy_sibling_when_the_other_nic_is_stalled() {
        let mut config = queued_sends(attachment_config());
        let rdma = config.rdma.as_mut().unwrap();
        if rdma.path.device_filter.len() != 2 {
            return;
        }
        rdma.peers.connections_per_peer = 3;
        let mut fixture = Fixture::with_config(config, Router::default()).await;
        let mut paths = fixture.connect_both_nics().await;
        // Either NIC can get the third QP. Put the pair on the same NIC first.
        paths.sort_by(|(a, _), (b, _)| a.path.remote.device.cmp(&b.path.remote.device));
        if paths[0].0.path.remote.device != paths[1].0.path.remote.device {
            paths.reverse();
        }
        let (first, incoming) = &paths[0];
        let (sibling, expected) = &paths[1];
        let stalled = &paths[2].0;
        assert_eq!(first.path.remote.device, sibling.path.remote.device);
        assert_ne!(first.path.remote.device, stalled.path.remote.device);

        // Block replacement and suspend the initial attempt before acceptance.
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        sibling.state.set_suspect(true);
        stalled.set_stalled(true);
        fill_send_window(first).await;
        let held = first
            .pending_sender
            .try_reserve_many(first.pending_sender.max_capacity())
            .unwrap();
        let client = Client {
            timeout: WAIT,
            max_retries: 1,
            ..Default::default()
        };
        let mut call = Box::pin(client.gated_reply(&fixture.context, &7));
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(state.waiter.pending_count(), 1);

        // The hard failure makes the client prefer a different remote NIC.
        // The stalled QP there would immediately yield the only retry.
        sibling.state.set_suspect(false);
        first.retire_from_peer();
        incoming.retire_from_peer();
        let resume = async {
            let gate = fixture.started.recv().await.unwrap();
            assert_eq!(gate.inbound, expected.conn_id);
            gate.resume.send(()).unwrap();
            Ok(())
        };
        let (reply, ()) = timeout(WAIT, async { tokio::try_join!(&mut call, resume) })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply, "xxxxxxx");
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(call);
        drop(held);
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn endpoint_routes_through_the_session_while_placement_is_locked() {
        let fixture = Fixture::with_config(manual_stalls(), Router::default()).await;
        fixture.connect(&fixture.endpoint).await;
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peer(&fixture.endpoint);
        let connecting = peer.controller.pass.lock().await;
        {
            let placement = peer.placement();
            let _intent = peer.lock_intent();
            let first = &placement.active[0].socket;
            let sibling = &placement.active[1].socket;
            let expected = sibling.conn_id;
            let excluded = [sibling.path.remote.device.clone()].into();
            first.set_stalled(true);
            assert!(first.should_reroute(RdmaBinding::Session));
            let pick = || {
                pool.try_acquire(&fixture.endpoint, &Default::default())
                    .unwrap()
                    .conn_id()
            };
            assert_eq!(pick(), Some(expected));
            assert!(pool.try_acquire(&fixture.endpoint, &excluded).is_none());
            first.mark_draining();
            assert_eq!(pick(), Some(expected));
        }
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn stall_keeps_a_fallback_until_a_healthy_sibling_returns() {
        let mut fixture = Fixture::with_config(manual_stalls(), Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (first, sibling) = (&paths[0].0, &paths[1].0);
        let mut moving = Box::pin(first.send_closed(RdmaBinding::Session));
        let mut pinned = Box::pin(first.send_closed(RdmaBinding::Path));
        let mut drain = Box::pin(first.wait_for_drain());
        assert!(futures_util::poll!(&mut moving).is_pending());
        assert!(futures_util::poll!(&mut pinned).is_pending());
        assert!(futures_util::poll!(&mut drain).is_pending());
        sibling.set_stalled(true);
        first.set_stalled(true);
        let report = fixture.context.state.rdma_path_report().await.unwrap();
        assert_eq!(report.paths.len(), 2);
        assert!(
            report.paths.iter().all(|path| {
                path.healthy && path.suspect && path.stalled && path.stall_count == 1
            })
        );
        assert!(futures_util::poll!(&mut moving).is_pending());
        assert!(!first.should_reroute(RdmaBinding::Session));
        // Both members are suspect. Even without retries a request can
        // still cross the session, and remains accepted through recovery.
        let (call, gate) = fixture.start(9).await;
        sibling.set_stalled(false);
        timeout(WAIT, moving).await.unwrap();
        assert!(first.should_reroute(RdmaBinding::Session));
        assert!(!first.should_reroute(RdmaBinding::Path));
        assert!(futures_util::poll!(&mut pinned).is_pending());
        assert!(futures_util::poll!(&mut drain).is_pending());
        gate.resume.send(()).unwrap();
        assert_eq!(
            timeout(WAIT, call).await.unwrap().unwrap().unwrap(),
            "x".repeat(9)
        );
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        fixture.shutdown().await;
    }

    async fn move_unaccepted_sends(stall: bool, max_retries: u32) {
        use crate::rdma::RdmaService as _;
        let mut fixture = Fixture::with_config(manual_stalls(), Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (out, incoming) = &paths[0];
        let (other, sibling) = &paths[1];
        assert_eq!(out.path.remote.device, other.path.remote.device);
        let peer = fixture
            .context
            .state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peer(&fixture.endpoint);
        // A QP-local interruption must never require a new discovery or
        // handshake to reuse the second connection on this same NIC.
        let connecting = if stall {
            Some(peer.controller.pass.lock().await)
        } else {
            None
        };
        // Prefer the selected QP despite its full descriptor queue. The
        // sibling is still usable and no health probe runs in this fixture.
        other.state.set_suspect(true);
        sibling.state.set_suspect(true);
        let held = out
            .pending_sender
            .try_reserve_many(out.pending_sender.max_capacity())
            .unwrap();
        let mut source = fixture.context.state.buffer_pool.allocate(1).unwrap();
        source.set_len(1);
        source[0] = 42;
        let mut target = fixture.context.state.buffer_pool.allocate(1).unwrap();
        target.set_len(1);
        let client = Client {
            timeout: WAIT,
            max_retries,
            ..Default::default()
        };
        let attached = client
            .with_read_buffer(&source)
            .with_write_buffers(vec![target]);
        let request = EchoAttachment {
            tag: "q".repeat(64 * 1024),
        };
        let mut call = Box::pin(attached.echo_attachment(&fixture.context, &request));
        assert!(futures_util::poll!(&mut call).is_pending());
        if stall {
            sleep(Duration::from_millis(50)).await;
            other.state.set_suspect(false);
            out.set_stalled(true);
        } else {
            out.mark_draining();
        }
        if max_retries == 0 {
            let Err(error) = timeout(WAIT, call).await.unwrap() else {
                panic!("a blocked request cannot retry with a zero budget");
            };
            assert_eq!(error.kind, ErrorKind::ConnectionClosed);
            assert!(out.state.is_ok());
            assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 0);
            drop(held);
            drop(connecting);
            fixture.shutdown().await;
            return;
        }
        let resume = async {
            let gate = fixture.started.recv().await.unwrap();
            assert_eq!(gate.inbound, sibling.conn_id);
            if stall {
                assert!(u128::from(gate.request.timeout_ms) <= WAIT.as_millis() - 40);
            }
            drop(held);
            gate.resume.send(()).unwrap();
        };
        let (result, ()) = timeout(WAIT, async { tokio::join!(&mut call, resume) })
            .await
            .unwrap();
        let (tag, buffers) = result.unwrap().into_parts();
        drop(call);
        assert_eq!(tag, request.tag);
        assert_eq!(buffers.into_available().unwrap()[0][0], 42);
        let held = incoming
            .pending_sender
            .try_reserve_many(incoming.pending_sender.max_capacity())
            .unwrap();
        let state = &fixture.context.state;
        let (msgid, response) = state.waiter.alloc(WAIT);
        state.waiter.bind_connection(msgid, out.session.conn_id);
        let mut meta = MsgMeta::response(msgid, PayloadFormat::MessagePack, ReplyKind::Application);
        let hint = Arc::downgrade(incoming);
        let mut send = Box::pin(incoming.session.respond(
            &hint,
            &mut meta,
            &request.tag,
            fixture.server.state(),
            Some(Instant::now() + WAIT),
        ));
        assert!(futures_util::poll!(&mut send).is_pending());
        if stall {
            sibling.state.set_suspect(false);
            incoming.set_stalled(true);
        } else {
            incoming.mark_draining();
        }
        timeout(WAIT, send).await.unwrap().unwrap();
        let msg = timeout(WAIT, response.recv()).await.unwrap().unwrap();
        assert_eq!(
            msg.payload.deserialize::<String>(&msg.meta).unwrap(),
            request.tag
        );
        drop(held);
        // Neither QP was closed. A physically bound control and its response
        // can still complete on the original pair.
        let physical = out.control_context(state.clone(), None);
        client.retire_path(&physical, &u64::MAX).await.unwrap();
        assert!(out.state.is_ok() && incoming.state.is_ok());
        assert_eq!(fixture.handler.executions.load(Ordering::Relaxed), 1);
        drop(physical);
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn probe_retry_reuses_the_attachment_grant_on_the_same_port() {
        use crate::{Error, RawCall, rdma::rdma_service::ProbeReply};

        #[derive(JsonSchema)]
        struct ProbeNonce<'a> {
            #[schemars(skip)]
            first: &'a RdmaSocket,
        }

        impl Serialize for ProbeNonce<'_> {
            fn serialize<S: serde::Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                // Attachment admission has completed, but no SEND was posted.
                self.first.retire_from_peer();
                serializer.serialize_u64(17)
            }
        }

        let mut config = small_rdma_config();
        let memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        // At one byte per second a second charge for this eight-byte source
        // would immediately fail with RdmaRateLimited.
        memory.bandwidth_limit_ratio = 1e-15;
        memory.bandwidth_limit_max_wait_ms = 0;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let first = &paths[0].0;
        let sibling = &paths[1].0;
        assert!(Arc::ptr_eq(
            &first.bandwidth_limiter,
            &sibling.bandwidth_limiter
        ));
        sibling.state.set_suspect(true);
        let mut source = fixture.context.state.buffer_pool.allocate(8).unwrap();
        source.set_len(8);
        source.copy_from_slice(&42u64.to_le_bytes());
        let reply = Client::default()
            .with_read_buffer(&source)
            .ruapc_raw_call::<_, ProbeReply, Error>(
                &fixture.context,
                &ProbeNonce { first },
                None,
                "RdmaService/probe",
            )
            .await
            .unwrap();
        assert!(!first.state.is_ok());
        assert_eq!((reply.rpc_nonce, reply.read_nonce), (17, 42));
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn sibling_qps_share_32_default_read_credits_and_resume_on_completion() {
        let fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let first = &paths[0].0;
        let sibling = &paths[1].0;

        // Hold half the NIC credits through each QP, leaving both SQs idle.
        let mut left = first.read_credits().hold_device_capacity();
        assert_eq!(left.num_permits(), 32);
        drop(left.split(16).unwrap());
        let mut right = sibling.read_credits().hold_device_capacity();
        assert_eq!(right.num_permits(), 16);
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let report = pool.path_report().await;
        let device = &report.devices[first.device_index()];
        assert_eq!(device.read_wr_limit, 32);
        assert_eq!(device.read_wrs_in_use, 32);
        let mut read = Box::pin(fixture.read_on(&paths[0]));
        assert!(futures_util::poll!(&mut read).is_pending());
        assert!(!first.read_credits().is_idle());
        assert_eq!(first.qp().pending_read_count(), 0);

        // Releasing a single credit on the sibling admits the waiting READ.
        // Its completion must return that same credit for the sibling's READ.
        drop(right.split(1).unwrap());
        timeout(WAIT, read).await.unwrap().unwrap();
        timeout(WAIT, fixture.read_on(&paths[1]))
            .await
            .unwrap()
            .unwrap();
        drop((left, right));
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn path_loss_cancels_only_unpublished_read_credits() {
        use crate::{
            rdma::{RdmaService, SourceGuard, rdma_service::AcquireReadCreditRequest},
            remote_memory::{ReadSource, serve_read_source},
            task::MemoryRoutes,
        };
        use futures_util::FutureExt;

        let mut config = small_rdma_config();
        config
            .rdma
            .as_mut()
            .unwrap()
            .remote_memory
            .max_inflight_peer_reads = 1;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let socket = &paths[0].0;
        let sibling = &paths[1].0;
        let state = &fixture.context.state;
        let deadline = Instant::now() + WAIT;
        let source = ReadSource::new(&[]);
        let (route, _owner) = serve_read_source(&source);
        let (request_id, pending) = state.waiter.alloc_until(
            deadline,
            MemoryRoutes {
                read_source: Some(route),
                source_guard: Some(SourceGuard::PeerReads(Default::default())),
                ..Default::default()
            },
        );
        let session = socket.session.conn_id;
        state.waiter.bind_connection(request_id, session);
        let request = AcquireReadCreditRequest {
            request_id,
            bytes: 1,
            previous_credit_id: None,
            read_timeout_limited: false,
        };
        let acquire = |path: &Arc<RdmaSocket>, id| {
            let ctx = Context::on_connection(
                state.clone(),
                ContextEndpoint::RdmaControl(path.clone()),
                MsgMeta::request(Default::default(), id, PayloadFormat::MessagePack),
                Some(deadline),
            );
            let request = &request;
            async move { ().acquire_read_credit(&ctx, request).await }
        };
        let first = acquire(socket, 11).await.unwrap();
        let mut waiting = Box::pin(acquire(socket, 12));
        assert!(waiting.as_mut().now_or_never().is_none());
        socket.retire_from_peer();
        let error = waiting
            .now_or_never()
            .expect("QP closure must wake admission")
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);

        // A published grant can still cover an in-flight READ. Only
        // validation releases it for the sibling's next batch.
        let mut next = Box::pin(acquire(sibling, 13));
        assert!(next.as_mut().now_or_never().is_none());
        assert!(
            state
                .waiter
                .validation_source(request_id, session, Some(first))
                .is_some()
        );
        assert_eq!(next.await.unwrap(), 13);
        drop(pending);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn sibling_qps_share_remote_write_capacity_until_the_reverse_reply() {
        let mut config = small_rdma_config();
        let memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        memory.max_inflight_remote_writes = 1;
        let (arrived, mut pending) = mpsc::unbounded_channel();
        let mut router = Router::default();
        router.wrap_method(crate::remote_memory::READ_INTO_TARGET, move |original| {
            let original = Arc::new(original);
            Box::new(move |ctx, payload| {
                arrived.send((original.clone(), ctx, payload)).unwrap();
                Ok(())
            })
        });
        let fixture = Fixture::with_config(config, router).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let state = fixture.server.state();
        let pool = state.socket_pool.rdma_pool().unwrap();
        let mut first = Box::pin(fixture.write_on(&paths[0]));
        let (resume, ctx, payload) = tokio::select! {
            result = &mut first => panic!("first write ended before the client READ: {result:?}"),
            request = pending.recv() => request.unwrap(),
        };
        assert_eq!(ctx.rdma_ingress().unwrap().conn_id, paths[0].0.conn_id);
        let mut second = Box::pin(fixture.write_on(&paths[1]));
        assert!(futures_util::poll!(&mut second).is_pending());
        // The second write must wait before publishing a reverse RPC.
        assert_eq!(state.waiter.pending_count(), 1);
        let device = &pool.path_report().await.devices[0];
        assert_eq!(device.remote_write_limit, 1);
        assert_eq!(device.remote_writes_in_use, 1);
        assert_eq!(device.read_wrs_in_use, 0);

        resume(ctx, payload).unwrap();
        timeout(WAIT, first).await.unwrap().unwrap();
        let (resume, ctx, payload) = tokio::select! {
            result = &mut second => panic!("second write ended before the client READ: {result:?}"),
            request = pending.recv() => request.unwrap(),
        };
        assert_eq!(ctx.rdma_ingress().unwrap().conn_id, paths[1].0.conn_id);
        resume(ctx, payload).unwrap();
        timeout(WAIT, second).await.unwrap().unwrap();
        assert_eq!(pool.path_report().await.devices[0].remote_writes_in_use, 0);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn remote_write_uses_an_idle_source_nic_before_waiting() {
        let mut config = attachment_config();
        let rdma = config.rdma.as_mut().unwrap();
        if rdma.path.device_filter.len() < 2 {
            return;
        }
        rdma.remote_memory.max_inflight_remote_writes = 1;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect_both_nics().await;
        let busy = &paths[0].1.bandwidth_limiter.source_slots.remote_writes;
        assert!(!Arc::ptr_eq(
            busy,
            &paths[1].1.bandwidth_limiter.source_slots.remote_writes
        ));
        let held = busy.try_acquire().unwrap();
        // write_on explicitly prefers this ingress. Only the sibling NIC
        // can serve the write while the original device is full.
        fixture.write_on(&paths[0]).await.unwrap();

        // A free slot alone is insufficient. If the sibling's SEND budget
        // is unavailable, wait for the original NIC instead of failing.
        paths[1].1.bandwidth_limiter.update_rate(None);
        let mut waiting = Box::pin(fixture.write_on(&paths[0]));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(held);
        timeout(WAIT, waiting).await.unwrap().unwrap();
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn remote_write_slot_wait_observes_deadline_and_route_loss() {
        let mut config = small_rdma_config();
        config
            .rdma
            .as_mut()
            .unwrap()
            .remote_memory
            .max_inflight_remote_writes = 1;
        let fixture = Fixture::with_config(config, Router::default()).await;
        #[cfg(feature = "metrics")]
        let recorder = crate::rdma::test_utils::record_port_metrics(fixture.server.state());
        let paths = fixture.connect(&fixture.endpoint).await;
        let server = &paths[0].1;
        let binding = RdmaBinding::Session;
        let held = server
            .admit_remote_write(binding, Instant::now() + WAIT)
            .await
            .unwrap();
        #[cfg(feature = "metrics")]
        crate::rdma::test_utils::assert_waits(&recorder, &[]);
        let error = server
            .admit_remote_write(binding, Instant::now() + Duration::from_millis(5))
            .await
            .unwrap_err();
        assert!(!error.can_move());
        assert_eq!(error.into_error().kind, ErrorKind::Timeout);
        #[cfg(feature = "metrics")]
        crate::rdma::test_utils::assert_waits(&recorder, &["remote_write_slot"]);

        let mut waiting = Box::pin(server.admit_remote_write(binding, Instant::now() + WAIT));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        server.mark_draining();
        assert!(
            timeout(WAIT, waiting)
                .await
                .unwrap()
                .unwrap_err()
                .can_move()
        );
        drop(held);
        #[cfg(feature = "metrics")]
        crate::rdma::test_utils::assert_waits(&recorder, &["remote_write_slot"]);
        assert_eq!(
            paths[1]
                .1
                .bandwidth_limiter
                .source_slots
                .remote_writes
                .available_permits(),
            1
        );
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn remote_write_rechecks_expiry_after_slot_and_bandwidth_admission() {
        let mut config = small_rdma_config();
        let memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        memory.max_inflight_remote_writes = 1;
        memory.bandwidth_limit_burst_ms = 1;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let server = &paths[0].1;
        let port = &server.bandwidth_limiter;
        let binding = RdmaBinding::Session;
        let expired = server
            .admit_remote_write(binding, Instant::now())
            .await
            .unwrap_err();
        assert_eq!(expired.into_error().kind, ErrorKind::Timeout);
        assert_eq!(port.source_slots.remote_writes.available_permits(), 1);

        // At 20 transfers/s, each grant after the first must wait 50 ms.
        port.update_rate(Some(4096 * 20));
        port.reserve_send(4096, None).await.unwrap();
        for resume_late in [false, true] {
            let deadline = Instant::now() + Duration::from_millis(150);
            let mut ports = crate::rdma::SendReservations::default();
            let mut write =
                Box::pin(server.admit_source(4096, true, binding, deadline, &mut ports));
            assert!(futures_util::poll!(&mut write).is_pending());
            assert_eq!(port.source_slots.remote_writes.available_permits(), 0);
            if resume_late {
                // Both the bandwidth timer and the deadline are ready.
                tokio::time::sleep_until(deadline.into()).await;
                let err = write.await.unwrap_err();
                assert_eq!(err.into_error().kind, ErrorKind::Timeout);
            } else {
                let _grant = write.await.unwrap().unwrap();
                assert_eq!(port.source_slots.remote_writes.available_permits(), 0);
            }
            assert_eq!(port.source_slots.remote_writes.available_permits(), 1);
        }
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn remote_write_charges_server_send_bandwidth_once() {
        let mut config = small_rdma_config();
        let memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        memory.bandwidth_limit_ratio = 1e-15;
        memory.bandwidth_limit_max_wait_ms = 0;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        // Disable client RECV shaping so only server SEND can reject the
        // second transfer. At one byte per second the first fits exactly once.
        for (client, _) in &paths {
            client.bandwidth_limiter.update_rate(Some(0));
        }
        fixture.write_on(&paths[0]).await.unwrap();
        let error = fixture.write_on(&paths[0]).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::RdmaRateLimited);
        let pool = fixture.server.state().socket_pool.rdma_pool().unwrap();
        assert_eq!(pool.path_report().await.devices[0].remote_writes_in_use, 0);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn sibling_qps_share_read_bandwidth_independently_of_send() {
        let mut config = small_rdma_config();
        let memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        memory.bandwidth_limit_ratio = 1e-15;
        memory.bandwidth_limit_max_wait_ms = 0;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;

        // At one byte per second the first READ consumes the idle burst.
        fixture.read_on(&paths[0]).await.unwrap();
        let error = fixture.read_on(&paths[1]).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::RdmaRateLimited);
        let first = &paths[0].0.bandwidth_limiter;
        let sibling = &paths[1].0.bandwidth_limiter;
        sibling.reserve_send(4096, None).await.unwrap();
        let error = first.reserve_send(4096, None).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::RdmaRateLimited);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn drain_wakes_bandwidth_wait_and_takes_precedence_over_port_overload() {
        interrupt_bandwidth_wait(false).await;
    }

    #[tokio::test]
    async fn stall_wakes_bandwidth_wait_without_recharging_the_port() {
        interrupt_bandwidth_wait(true).await;
    }

    async fn interrupt_bandwidth_wait(stall: bool) {
        use crate::rdma::SendReservations;
        let mut config = manual_stalls();
        let memory = &mut config.rdma.as_mut().unwrap().remote_memory;
        memory.bandwidth_limit_ratio = 1e-15;
        memory.bandwidth_limit_max_wait_ms = 30_000;
        let fixture = Fixture::with_config(config, Router::default()).await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let path = &paths[0].0;
        let budget = Instant::now() + Duration::from_secs(120);
        // At one byte/second the next reservation waits about 20 seconds.
        path.bandwidth_limiter
            .reserve_send(20, Some(budget))
            .await
            .unwrap();
        let mut ticket = SendReservations::default();
        let mut waiting = Box::pin(path.reserve_send_bandwidth(
            20,
            Some(budget),
            RdmaBinding::Session,
            &mut ticket,
        ));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        if stall {
            path.set_stalled(true);
        } else {
            path.mark_draining();
        }
        let interrupted = timeout(WAIT, waiting).await.unwrap().unwrap_err();

        let overload = path
            .bandwidth_limiter
            .reserve_send_delay(1, budget)
            .unwrap_err();
        assert_eq!(overload.kind, ErrorKind::RdmaRateLimited);
        let mut other_send = SendReservations::default();
        let error = path
            .reserve_send_bandwidth(1, Some(budget), RdmaBinding::Session, &mut other_send)
            .await
            .unwrap_err();
        // Withdraw the original path after a stall. Classification must use
        // the original wake even if the path subsequently recovers and drains.
        if stall {
            path.set_stalled(false);
            path.mark_draining();
        }
        for failure in [interrupted, error] {
            assert!(failure.can_move());
            assert_eq!(
                matches!(failure, crate::sockets::SubmitError::Yielded),
                stall
            );
            assert_eq!(failure.into_error().kind, ErrorKind::ConnectionClosed);
        }
        // The interrupted reservation can still be reused on this port.
        assert!(
            ticket
                .reserve(&paths[1].0.bandwidth_limiter, 20, Some(budget))
                .is_ok()
        );
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn routing_waits_for_activation_but_never_outlives_the_session_or_deadline() {
        let fixture = Fixture::new().await;
        let paths = fixture.connect(&fixture.endpoint).await;
        let (first, second) = (&paths[0].1, &paths[1].1);
        let session = &first.session;
        // Model a last member still awaiting activation. No route may send
        // before mark_active publishes readiness, even on a live QP.
        first.reset_activation();
        second.reset_activation();
        let expired = session.acquire(Some(Instant::now())).await.unwrap_err();
        assert_eq!(expired.kind, ErrorKind::Timeout);

        let mut pending = Box::pin(session.acquire(Some(Instant::now() + WAIT)));
        assert!(futures_util::poll!(&mut pending).is_pending());
        second.mark_active();
        assert_eq!(
            timeout(WAIT, pending).await.unwrap().unwrap().conn_id,
            second.conn_id
        );

        second.mark_draining();
        let mut pending = Box::pin(session.acquire(Some(Instant::now() + WAIT)));
        assert!(futures_util::poll!(&mut pending).is_pending());
        first.retire_from_peer();
        second.retire_from_peer();
        let closed = timeout(WAIT, pending).await.unwrap().unwrap_err();
        assert_eq!(closed.kind, ErrorKind::ConnectionClosed);
        fixture.shutdown().await;
    }
}
