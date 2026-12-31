//! Shared RDMA device, queue-pair and socket setup.

use std::{sync::Arc, sync::atomic::Ordering};

use ruapc_rdma::{
    DeviceInfo, Port, QpConnectionConfig, QueuePair, ibv_mtu, ibv_qp_cap, ibv_qp_init_attr,
    ibv_qp_type,
};

use super::super::{
    DeviceSelection, RdmaConnectionConfig, RdmaConnectionLimits, RdmaDevice, RdmaPathInfo,
    RdmaQpEndpoint, RdmaQueuePairConfig, RdmaSession, RdmaSocket, RdmaSocketConfig, RegisterConn,
};
use super::super::{RdmaService as _, rdma_service::DrainPathRequest};
use super::{ConnCountGuard, PeerState, RdmaSocketPool};
use crate::{Buffer, Error, ErrorKind, Result, State};

// The ingress channel and poller FIFO each hold this many entries.
// A managed batch can put several RPC frames in one entry.
const PENDING_SEND_CAPACITY: usize = 1024;

/// Resources owned by one local endpoint before it is handed to the poller.
/// Both initiator and acceptor use the same negotiation and setup sequence.
/// Kept in a Box across the peer's prepare RPC: shared transport acquisition
/// futures carry only that pointer instead of an entire temporary QP. The box
/// is consumed at registration; established connections own the QP directly.
pub(super) struct LocalConnection {
    queue_pair: super::super::poller::ReservedQueuePair,
    pub(super) endpoint: RdmaQpEndpoint,
    pub(super) config: RdmaConnectionConfig,
    poller: Arc<super::super::poller::DevicePoller>,
    device_index: usize,
}

impl LocalConnection {
    pub(super) fn connect(&self, pool: &RdmaSocketPool, remote: &RdmaQpEndpoint) -> Result<()> {
        #[cfg(test)]
        if let Some(gate) = ConnectGate::take(pool, self.endpoint.qp_num) {
            self.init_for_rtr_fault(pool, remote)?;
            return gate.block_at_rtr();
        }
        pool.qp_connection_config(&self.endpoint, remote, &self.config)
            .and_then(|config| {
                self.queue_pair
                    .verbs()
                    .connect(&config)
                    .map_err(Error::from)
            })
            .map_err(|err| at_stage("connect queue pair", err))
    }

    #[cfg(feature = "test-support")]
    pub(super) fn init_for_rtr_fault(
        &self,
        pool: &RdmaSocketPool,
        remote: &RdmaQpEndpoint,
    ) -> Result<()> {
        let config = pool.qp_connection_config(&self.endpoint, remote, &self.config)?;
        self.queue_pair
            .verbs()
            .init_for_rtr_fault(&config)
            .map_err(Error::from)
    }

    pub(super) fn register(
        self: Box<Self>,
        pool: &RdmaSocketPool,
        state: &Arc<State>,
        path: RdmaPathInfo,
        remote: &RdmaQpEndpoint,
        session: Arc<RdmaSession>,
        outbound: Option<(&Arc<PeerState>, u64)>,
    ) -> Result<Arc<RdmaSocket>> {
        pool.register_socket(*self, state, path, remote, session, outbound)
            .map_err(|err| at_stage("register socket", err))
    }
}

/// Add setup context without losing the original error kind (notably timeout,
/// overload and the specific verbs failure).
pub(super) fn at_stage(stage: &str, err: Error) -> Error {
    Error::new(err.kind, format!("RDMA {stage}: {}", err.msg))
}

impl RdmaSocketPool {
    pub(super) fn prepare_local_connection(
        &self,
        device_index: usize,
        selection: &DeviceSelection,
        config: RdmaConnectionConfig,
    ) -> Result<Box<LocalConnection>> {
        let device = self.devices.get(device_index).ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                format!("local RDMA device index {device_index} is unavailable"),
            )
        })?;
        let (poller, reservation) = self
            .pollers
            .reserve(
                device,
                self.poller_config(),
                self.config.polling.poll_threads_per_device,
                &config,
            )
            .map_err(|err| at_stage("reserve completion capacity", err))?;
        let queue_pair = self
            .create_queue_pair(device, &config, &poller)
            .map_err(|err| at_stage("create queue pair", err))?;
        let queue_pair = reservation.bind(queue_pair);
        let endpoint = self
            .build_endpoint(
                queue_pair.verbs(),
                device,
                selection.port_num,
                selection.gid_index,
            )
            .map_err(|err| at_stage("build local endpoint", err))?;
        endpoint
            .validate()
            .map_err(|err| at_stage("validate local endpoint", err))?;
        tracing::debug!(
            local_qp = endpoint.qp_num,
            ?endpoint,
            ?config,
            "RDMA local endpoint prepared"
        );
        Ok(Box::new(LocalConnection {
            queue_pair,
            endpoint,
            config,
            poller,
            device_index,
        }))
    }

    pub(super) fn find_device_by_name(
        &self,
        selection: &DeviceSelection,
    ) -> Result<(usize, &RdmaDevice)> {
        self.devices
            .iter()
            .enumerate()
            .find(|(_, device)| device.info().name.as_str() == selection.device_name)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidArgument,
                    format!("RDMA device {} not found", selection.device_name),
                )
            })
    }

    pub(super) fn resolve_connection_config(
        &self,
        device: &RdmaDevice,
        peer: RdmaConnectionLimits,
        traffic_class: u8,
        service_level: u8,
    ) -> Result<RdmaConnectionConfig> {
        let local = self.local_connection_config(device);
        let negotiated = RdmaConnectionLimits::from(local).negotiate(peer)?;
        Ok(RdmaConnectionConfig {
            qp: RdmaQueuePairConfig {
                max_send_wr: negotiated.max_send_wr,
                max_recv_wr: negotiated.max_recv_wr,
                max_send_sge: local.qp.max_send_sge,
                max_recv_sge: local.qp.max_recv_sge,
                max_inline_data: local.qp.max_inline_data,
            },
            recv_queue_len: negotiated.recv_queue_len,
            max_msg_size: negotiated.max_msg_size,
            max_body_bytes: negotiated.max_body_bytes,
            traffic_class,
            service_level,
        })
    }

    fn local_connection_config(&self, device: &RdmaDevice) -> RdmaConnectionConfig {
        let info = device.info();
        RdmaConnectionConfig {
            qp: RdmaQueuePairConfig {
                max_send_wr: self
                    .config
                    .connection
                    .qp
                    .max_send_wr
                    .min(info.device_attr.max_qp_wr as u32),
                max_recv_wr: self
                    .config
                    .connection
                    .qp
                    .max_recv_wr
                    .min(info.device_attr.max_qp_wr as u32),
                max_send_sge: self
                    .config
                    .connection
                    .qp
                    .max_send_sge
                    .min(info.device_attr.max_sge as u32),
                max_recv_sge: self
                    .config
                    .connection
                    .qp
                    .max_recv_sge
                    .min(info.device_attr.max_sge as u32),
                // Device attributes do not report an inline limit; the
                // provider rejects QP creation if this request is too large.
                max_inline_data: self.config.connection.qp.max_inline_data,
            },
            recv_queue_len: self
                .config
                .connection
                .recv_queue_len
                .min(self.config.connection.qp.max_recv_wr)
                .min(info.device_attr.max_qp_wr as u32),
            max_msg_size: self.config.connection.max_msg_size,
            max_body_bytes: self.config.connection.max_body_bytes,
            // Discovery only exports limits. QoS is supplied by the opening request.
            traffic_class: 0,
            service_level: 0,
        }
    }

    /// Creates a QueuePair attached to the device's shared completion queue.
    pub(super) fn create_queue_pair(
        &self,
        device: &RdmaDevice,
        config: &RdmaConnectionConfig,
        poller: &super::super::poller::DevicePoller,
    ) -> Result<QueuePair> {
        let cq = poller.cq();
        let mut init_attr = ibv_qp_init_attr {
            qp_type: ibv_qp_type::IBV_QPT_RC,
            cap: ibv_qp_cap {
                max_send_wr: config.qp.max_send_wr,
                max_recv_wr: config.qp.max_recv_wr,
                max_send_sge: config.qp.max_send_sge,
                max_recv_sge: config.qp.max_recv_sge,
                max_inline_data: config.qp.max_inline_data,
            },
            ..Default::default()
        };
        let mut queue_pair = QueuePair::create(device.pd(), cq, &mut init_attr, device.index())
            .map_err(Error::from)?;
        queue_pair.set_send_signal_interval(
            self.config.connection.send_signal_interval,
            config.qp.max_send_wr,
        );
        Ok(queue_pair)
    }

    /// Constructs an endpoint from a QueuePair and selected local port/GID.
    pub(super) fn build_endpoint(
        &self,
        qp: &QueuePair,
        device: &RdmaDevice,
        port_num: u8,
        gid_index: u8,
    ) -> Result<RdmaQpEndpoint> {
        let info = device.info();
        let port = Self::find_port(&info, port_num)?;
        if !port.is_usable() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("RDMA port {}:{} is not active", info.name, port_num),
            ));
        }
        let gid = port.find_gid(gid_index).map(|gid| gid.gid);
        if port.port_attr.link_layer.is_ethernet() && gid.is_none() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA port {}:{} does not have GID index {}",
                    info.name, port_num, gid_index
                ),
            ));
        }
        Ok(RdmaQpEndpoint {
            registration_domain: device.registration_domain,
            qp_num: qp.qp_num(),
            port_num,
            bandwidth_bps: port.bandwidth_bps(),
            gid_index,
            lid: port.port_attr.lid,
            gid: gid.unwrap_or_default(),
            link_layer: port.port_attr.link_layer,
            active_mtu: port.port_attr.active_mtu,
            psn: Self::random_psn(qp.qp_num()),
            rd_atomic_cap: Self::rd_atomic_cap(&info),
        })
    }

    fn rd_atomic_cap(info: &DeviceInfo) -> u8 {
        const RD_ATOMIC_CEILING: i32 = 16;
        let cap = info
            .device_attr
            .max_qp_rd_atom
            .min(info.device_attr.max_qp_init_rd_atom)
            .clamp(0, RD_ATOMIC_CEILING);
        cap as u8
    }

    fn random_psn(qp_num: u32) -> u32 {
        use std::hash::BuildHasher as _;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.subsec_nanos())
            .unwrap_or(0);
        (foldhash::fast::RandomState::default().hash_one((qp_num, nanos)) as u32) & 0xFF_FFFF
    }

    pub(super) fn find_port(info: &DeviceInfo, port_num: u8) -> Result<&Port> {
        info.ports
            .iter()
            .find(|port| port.port_num == port_num)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidArgument,
                    format!("RDMA port {}:{} not found", info.name, port_num),
                )
            })
    }

    fn qp_connection_config(
        &self,
        local: &RdmaQpEndpoint,
        remote: &RdmaQpEndpoint,
        config: &RdmaConnectionConfig,
    ) -> Result<QpConnectionConfig> {
        if local.link_layer != remote.link_layer {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA link layer mismatch: local {} remote {}",
                    local.link_layer, remote.link_layer
                ),
            ));
        }
        let path_mtu = Self::min_mtu(local.active_mtu, remote.active_mtu);
        local.validate()?;
        remote.validate()?;
        let rd_atomic = local.rd_atomic_cap.min(remote.rd_atomic_cap);
        Ok(QpConnectionConfig {
            local_port_num: local.port_num,
            local_gid_index: local.gid_index,
            pkey_index: self.config.connection.pkey_index,
            link_layer: local.link_layer,
            path_mtu,
            remote_qp_num: remote.qp_num,
            remote_gid: remote.gid,
            remote_lid: remote.lid,
            local_psn: local.psn,
            remote_psn: remote.psn,
            max_rd_atomic: rd_atomic,
            max_dest_rd_atomic: rd_atomic,
            traffic_class: config.traffic_class,
            service_level: config.service_level,
            ack_timeout: self.config.connection.ack_timeout,
            retry_count: self.config.connection.retry_count,
        })
    }

    fn min_mtu(a: ibv_mtu, b: ibv_mtu) -> ibv_mtu {
        if (a as u32) <= (b as u32) { a } else { b }
    }

    /// Wraps a connected QueuePair, pre-posts receives and registers it with the poller.
    fn register_socket(
        &self,
        local: LocalConnection,
        state: &Arc<State>,
        path: RdmaPathInfo,
        remote: &RdmaQpEndpoint,
        session: Arc<RdmaSession>,
        outbound: Option<(&Arc<PeerState>, u64)>,
    ) -> Result<Arc<RdmaSocket>> {
        let LocalConnection {
            queue_pair,
            config,
            poller,
            device_index,
            ..
        } = local;
        let ring_bytes = config.recv_queue_len as usize * config.max_msg_size as usize;
        let (ring_reservation, ring_total) =
            super::super::poller::RingReservation::add(&self.ring_bytes, ring_bytes);
        let pool_capacity = self.buffer_pool.max_memory();
        if ring_total.saturating_mul(4) >= pool_capacity
            && !self.pool_capacity_warned.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                "RDMA buffer pool likely undersized: receive rings pin {ring_total}B of the \
                 {pool_capacity}B pool (each connection pins recv_queue_len ({}) x \
                 max_msg_size ({}) = {ring_bytes}B, and in-flight messages typically need a \
                 multiple of that); raise SocketPoolConfig::buffer_pool_memory to >= 4x the \
                 ring total, or lower rdma.connection.recv_queue_len / \
                 rdma.connection.max_msg_size / rdma.peers.connections_per_remote_nic",
                config.recv_queue_len,
                config.max_msg_size,
            );
        }

        let send_window = (config.recv_queue_len / 2).max(1);
        let (tx, rx) = tokio::sync::mpsc::channel::<Buffer>(PENDING_SEND_CAPACITY);
        let read_timeout = self.config.remote_memory.read_timeout();
        let device = self.devices.get(device_index).ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                format!("invalid local RDMA device index {device_index}"),
            )
        })?;
        let (read_permits, bandwidth_limiter) = device.admission(path.local.port_num)?;
        let (failure, failed) = tokio::sync::oneshot::channel();
        let socket = RdmaSocket::new(
            queue_pair,
            self.buffer_pool.clone(),
            tx,
            RdmaSocketConfig {
                remote_domain: remote.registration_domain,
                remote_bandwidth_bps: remote.bandwidth_bps,
                accepted_id: outbound.map(|(_, id)| id),
                failure: Some(failure),
                session,
                max_msg_size: config.max_msg_size as usize,
                max_body_bytes: usize::try_from(config.max_body_bytes)?,
                max_inflight_large_bytes: usize::try_from(
                    self.config.connection.max_inflight_large_bytes,
                )?,
                send_window,
                path,
                read_timeout,
                read_permits,
                bandwidth_limiter,
                sq_read_cap: (config.qp.max_send_wr / 2).max(1),
                progress: crate::rdma::poller::Activity::new(&self.config.probe),
            },
        );

        let receive_stage = |posted: usize| {
            format!(
                "pre-post receive {}/{} ({} bytes, QP {})",
                posted + 1,
                config.recv_queue_len,
                config.max_msg_size,
                socket.qp_num()
            )
        };
        // Allocate outside the registration barrier. Only posting and inbox
        // publication need to exclude an early completion's routing retry.
        let receive_buffers = (0..config.recv_queue_len as usize)
            .map(|posted| {
                self.buffer_pool
                    .allocate(config.max_msg_size as usize)
                    .map_err(|err| at_stage(&receive_stage(posted), err.into()))
            })
            .collect::<Result<Vec<_>>>()?;
        let terminal_buffer = (config.max_body_bytes != 0)
            .then(|| {
                self.buffer_pool
                    .allocate(ruapc_wire::frame::MAX_DELIVERY_TERMINAL_LEN)
            })
            .transpose()?;
        // Membership must be installed before the poller can observe a
        // completion. Routing still requires publication or activation.
        RdmaSession::attach(&socket)?;
        poller
            .register(
                RegisterConn {
                    terminal_buffer,
                    socket: socket.clone(),
                    state: state.clone(),
                    pending_receiver: rx,
                    recv_submitted: u64::from(config.recv_queue_len),
                    recv_buf_size: config.max_msg_size as usize,
                    send_window,
                    msg_aggregation: self.config.connection.msg_aggregation,
                    supervisor_guard: self.task_supervisor.start_async_task(),
                    ring_reservation,
                    conn_count_guard: ConnCountGuard::acquire(&self.conn_counts, device_index),
                },
                || {
                    for (posted, buf) in receive_buffers.into_iter().enumerate() {
                        socket
                            .qp()
                            .recv(buf)
                            .map_err(|err| at_stage(&receive_stage(posted), err.into()))?;
                    }
                    Ok(())
                },
            )
            .inspect_err(|_| socket.set_error())?;

        // A failure wakes this task even when maintenance and probes are
        // disabled. Keep no strong QP reference while awaiting teardown or
        // contacting another path.
        let weak_socket = Arc::downgrade(&socket);
        let weak_state = Arc::downgrade(state);
        let session = Arc::downgrade(&socket.session);
        let retirement = DrainPathRequest::for_path(&socket, 0);
        let peer = outbound.map(|(peer, _)| Arc::downgrade(peer));
        let probe = &self.config.probe;
        let recovery = (probe.interval_ms != 0 && probe.stall_timeout_ms != 0)
            .then(|| std::time::Duration::from_millis(probe.timeout_ms));
        let guard = self.task_supervisor.start_async_task();
        tokio::spawn(async move {
            let failure = async {
                let mut failed = failed;
                if let Some(timeout) = recovery {
                    tokio::select! {
                        biased;
                        result = &mut failed => return result,
                        () = super::probe::watch_stalls(&weak_socket, &weak_state, peer.as_ref(), timeout) => {}
                    }
                }
                // A planned drain stops recovery checks before the QP fails.
                failed.await
            };
            tokio::select! {
                biased;
                () = guard.stopped() => {
                    if let Some(socket) = weak_socket.upgrade() {
                        socket.set_error();
                    }
                }
                result = failure => {
                    let Ok(notify_peer) = result else { return };
                    let Some(state) = weak_state.upgrade() else { return };
                    let Some(pool) = state.socket_pool.rdma_pool() else { return };
                    let peer = peer.and_then(|peer| peer.upgrade());
                    if let Some(peer) = &peer {
                        if peer.activity.retired() {
                            pool.forget_drained(peer);
                        } else if peer.needs_connections() {
                            pool.schedule_reconcile(peer, &state);
                        }
                    }
                    if notify_peer {
                        let client = pool.bootstrap_client.clone();
                        pool.task_supervisor.handle().try_spawn(async move {
                            if let Some(session) = session.upgrade()
                                && session.notify_retired(retirement.accepted_id, state.clone()).await
                            {
                                return;
                            }
                            // The initiator knows the group's bootstrap addresses.
                            // Even after the last QP is gone, the old token and
                            // accepted ID identify only the failed inbound QP.
                            if let Some(peer) = peer {
                                let context = peer.bootstrap_context(&state);
                                if let Err(err) = client.drain_path(&context, &retirement).await {
                                    tracing::debug!(%err, "RDMA bootstrap retirement failed");
                                }
                            }
                        });
                    }
                }
            }
        });
        Ok(socket)
    }
}

/// Hold one real INIT QP on the synchronous connect thread. The sibling QP
/// uses the same device and must remain free to enter connect.
#[cfg(test)]
pub(super) struct ConnectGate {
    qp_num: u32,
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
impl ConnectGate {
    pub(super) fn arm(
        pool: &RdmaSocketPool,
        qp_num: u32,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, blocked) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        *pool.connect_gate.lock().unwrap() = Some(Self {
            qp_num,
            entered,
            release: wait,
        });
        (blocked, release)
    }

    // Release the pool lock before waiting on the gate.
    fn take(pool: &RdmaSocketPool, qp_num: u32) -> Option<Self> {
        pool.connect_gate
            .lock()
            .unwrap()
            .take_if(|gate| gate.qp_num == qp_num)
    }

    fn block_at_rtr(self) -> Result<()> {
        let _ = self.entered.send(());
        // Dropping the test's sender also unblocks the thread. Keep a hard
        // limit even if a regression blocks the runtime driving that test.
        let _ = self
            .release
            .recv_timeout(std::time::Duration::from_secs(10));
        Err(ErrorKind::RdmaError(ruapc_rdma::ErrorKind::IBModifyQueuePairFail).into())
    }
}
