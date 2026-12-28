//! Periodic health checks and on-demand verification of stalled connections.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Weak, atomic::Ordering},
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};

use super::{PeerState, RdmaSocket, RdmaSocketPool, pseudo_random};
use crate::{
    Error, ErrorKind, Result, State,
    rdma::{
        RdmaService as _, probe_connection,
        rdma_service::{CheckPathRequest, PROBE_BYTES, PathStatus},
    },
};

/// Sample a 0.5x..1.5x delay without truncating a 1ms interval to zero or
/// overflowing millisecond arithmetic for large configured intervals.
fn probe_delay(interval: Duration, sample: u64) -> Duration {
    interval / 2 + interval / 1_000 * (sample % 1_000) as u32
}

/// Runs inside the failure watcher. An idle QP needs no timer or strong
/// reference. A drain, failure, shutdown or change of epoch cancels the
/// current attempt, including any wait for device capacity.
pub(super) async fn watch_stalls(
    socket: &Weak<RdmaSocket>,
    state: &Weak<State>,
    peer: Option<&Weak<PeerState>>,
    timeout: Duration,
) {
    let mut quiet = None;
    let mut checked_delivery = None;
    while let Some(path) = socket.upgrade() {
        let signal = path.state.stall_changed().clone();
        // Subscribe before sampling so even a complete recovery and a second
        // stall during one wakeup cannot leave us waiting on the old epoch.
        let changed = signal.notified();
        tokio::pin!(changed);
        // The notification for this very sample can win the select below.
        // Keep the ID across that wakeup until superseded or checked.
        quiet = path.progress.take_quiet_request().or(quiet);
        let stalled = path.state.is_stalled();
        if stalled {
            quiet = None;
        }
        // A queued body can outlive both the descriptor SEND and the inner
        // RPC. Its receipt belongs to the physical path, not the waiter.
        let delivery = if !stalled && peer.is_some() {
            path.quiet_delivery()
                .filter(|id| Some(*id) != checked_delivery)
        } else {
            None
        };
        if (stalled || quiet.is_some() || delivery.is_some()) && path.is_active() {
            let check = async {
                if let Some(epoch) = path.state.verification_epoch() {
                    check_recovery(&path, state, timeout, epoch).await;
                } else if let Some(peer) = peer {
                    check_membership(&path, state, peer, timeout, quiet, delivery).await;
                }
            };
            tokio::select! {
                biased;
                () = &mut changed => continue,
                () = path.wait_for_drain() => return,
                () = Box::pin(check) => {}
            }
        }
        // An unrelated request hint must not restart a completed query for
        // the same slow delivery. A cancelled check continues above instead.
        checked_delivery = delivery.or(checked_delivery);
        quiet = None;
        drop(path);
        changed.await;
    }
}

/// A full DATA window can outlive the last hardware completion. Ask the
/// acceptor over the bootstrap stream, without consuming another QP credit.
/// Absence is final for the original token and accepted ID. A timeout,
/// overload or older acceptor without this method supplies no evidence.
async fn check_membership(
    path: &Arc<RdmaSocket>,
    state: &Weak<State>,
    peer: &Weak<PeerState>,
    timeout: Duration,
    pending: Option<u64>,
    delivery: Option<u64>,
) {
    let epoch = path.state.stall_epoch();
    let quiet = pending.is_some() || delivery.is_some();
    let waiting = |state: &State| {
        !quiet
            || pending
                .is_some_and(|id| state.waiter.pending_on_connection(id, path.session.conn_id))
            || delivery.is_some_and(|id| path.quiet_delivery() == Some(id))
    };
    let request = CheckPathRequest {
        session_token: path.session.token,
        accepted_id: path.accepted_id,
    };
    let Some(slots) = state
        .upgrade()
        .filter(|s| waiting(s))
        .map(|s| s.rdma_devices[path.device_index()].recovery_probes.clone())
    else {
        return;
    };
    let budget = timeout.min(Duration::from_millis(250));
    // A quiet request or delivery already waited a full housekeeping interval.
    let initial = Duration::from_millis(100);
    let mut delay = if quiet {
        Duration::from_millis(10)
    } else {
        initial
    };
    loop {
        tokio::time::sleep(probe_delay(delay, pseudo_random(path.conn_id as usize))).await;
        delay = (delay * 2).clamp(initial, Duration::from_secs(5));
        let _permit = slots.acquire().await.expect("never closed");
        let (Some(state), Some(peer)) = (state.upgrade(), peer.upgrade()) else {
            return;
        };
        let Some(pool) = state.socket_pool.rdma_pool() else {
            return;
        };
        let current = || {
            path.state.stall_epoch() == epoch
                && path.state.verification_epoch().is_none()
                && peer.contains_active(path)
                && waiting(&state)
        };
        if !current() {
            return;
        }
        let mut client = pool.bootstrap_client.clone();
        client.max_retries = 0;
        let mut context = peer.bootstrap_context(&state);
        context.deadline = Some(std::time::Instant::now() + budget);
        let Ok(Ok(status)) =
            tokio::time::timeout(budget, client.check_path(&context, &request)).await
        else {
            continue;
        };
        if !current() {
            return;
        }
        match status {
            PathStatus::Present if quiet => return,
            PathStatus::Present => continue,
            PathStatus::PathGone => path.retire_from_peer(),
            PathStatus::SessionGone => path.session.retire_from_peer(),
        }
        tracing::debug!(
            conn_id = path.conn_id,
            ?status,
            "RDMA acceptor confirmed loss"
        );
        return;
    }
}

/// A timeout cannot retract an accepted frame from the poller's pending
/// FIFO. Avoid adding challenges to a blocked window. A concurrent sender
/// can still win the last slot, but no further checks pile up behind it.
fn recovery_ready(path: &RdmaSocket, timeout: Duration) -> bool {
    !path.state.window_full()
        && path.pending_sender.capacity() == path.pending_sender.max_capacity()
        && path
            .bandwidth_limiter
            .can_send_within(PROBE_BYTES as u64, timeout)
}

/// Require two successes without an intervening failed challenge. Local
/// or remote admission pressure supplies no evidence in either direction.
fn record_recovery(verified_once: &mut bool, result: &Result<()>) -> bool {
    match result {
        Ok(()) => std::mem::replace(verified_once, true),
        Err(Error {
            kind: ErrorKind::RdmaRateLimited | ErrorKind::Overloaded,
            ..
        }) => false,
        Err(_) => {
            *verified_once = false;
            false
        }
    }
}

/// A miss affects neither periodic strikes nor QP state.
async fn check_recovery(
    path: &Arc<RdmaSocket>,
    state: &Weak<State>,
    timeout: Duration,
    epoch: u64,
) {
    const INITIAL: Duration = Duration::from_millis(10);
    let timeout = timeout.min(Duration::from_millis(50));
    let Some(slots) = state
        .upgrade()
        .map(|s| s.rdma_devices[path.device_index()].recovery_probes.clone())
    else {
        return;
    };
    let mut delay = INITIAL;
    let mut verified_once = false;
    loop {
        tokio::time::sleep(probe_delay(delay, pseudo_random(path.conn_id as usize))).await;
        let _permit = slots.acquire().await.expect("never closed");
        // Give periodic checks priority. Their independent timeout starts
        // only once the previous challenge on this QP has finished.
        let Ok(_probe) = path.state.probe.try_lock() else {
            continue;
        };
        if !path.is_active() || path.state.verification_epoch() != Some(epoch) {
            return;
        }
        let Some(state) = state.upgrade() else { return };
        if recovery_ready(path, timeout) {
            let result = probe_connection(path, &state, timeout).await;
            if record_recovery(&mut verified_once, &result) {
                path.state.confirm_recovery(epoch);
                return;
            }
            if result.is_ok() {
                delay = INITIAL;
                continue;
            }
        }
        delay = (delay * 2).min(Duration::from_secs(1));
    }
}

/// Only consecutive timeouts count toward the configured threshold.
fn record_result(count: &mut u32, result: &Result<()>, threshold: u32) -> bool {
    if matches!(
        result,
        Err(Error {
            kind: ErrorKind::Timeout | ErrorKind::RdmaReadTimeout,
            ..
        })
    ) {
        *count = count.saturating_add(1);
        *count >= threshold
    } else {
        *count = 0;
        false
    }
}

impl RdmaSocketPool {
    pub(super) fn ensure_probe_task(&self, state: &Arc<State>) {
        let config = self.config.probe.clone();
        if config.interval_ms == 0 || self.probe_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let state = Arc::downgrade(state);
        let _ = self.task_supervisor.handle().try_spawn(async move {
            let interval = Duration::from_millis(config.interval_ms);
            let mut seq = 0usize;
            let mut failures = HashMap::new();
            loop {
                // Spread pools across time from their very first round. Wait
                // after each completed round so slow probes never overlap or
                // trigger a burst of catch-up work.
                seq = seq.wrapping_add(1);
                tokio::time::sleep(probe_delay(interval, pseudo_random(seq))).await;
                // Neither State nor sockets are kept alive while sleeping.
                let Some(state) = state.upgrade() else { break };
                let Some(pool) = state.socket_pool.rdma_pool() else {
                    break;
                };
                pool.probe_round(&state, &mut failures).await;
            }
        });
    }

    async fn probe_round(&self, state: &Arc<State>, failures: &mut HashMap<u64, u32>) {
        let mut targets = Vec::new();
        let peers: Vec<_> = self.peers.iter().map(|peer| peer.value().clone()).collect();
        for peer in peers {
            for stripe in peer.active_snapshot() {
                if !stripe.socket.state.is_ok() {
                    self.probe_connection_closed(state, &stripe.socket, Some(&peer));
                } else if stripe.socket.is_active() {
                    targets.push((stripe.socket, Some(peer.clone())));
                }
            }
            // A failed reconnect remains desired and is retried here even
            // when maintenance is disabled and no user requests arrive.
            if peer.needs_connections() {
                self.schedule_reconcile(&peer, state);
            }
        }
        targets.extend(self.inbound_paths().filter_map(|socket| {
            (socket.state.is_ok() && socket.is_active()).then_some((socket, None))
        }));
        let live: HashSet<_> = targets.iter().map(|(socket, _)| socket.conn_id).collect();
        failures.retain(|conn_id, _| live.contains(conn_id));
        let mut probes = FuturesUnordered::new();
        for (socket, peer) in targets {
            probes.push(async move {
                let result = {
                    let _probe = socket.state.probe.lock().await;
                    if socket.is_active() {
                        probe_connection(
                            &socket,
                            state,
                            Duration::from_millis(self.config.probe.timeout_ms),
                        )
                        .await
                    } else {
                        Err(ErrorKind::ConnectionClosed.into())
                    }
                };
                (socket, peer, result)
            });
        }
        // These are owned futures, not detached jobs. Supervisor cancellation
        // drops every probe waiter immediately; posted READ ownership remains
        // with the existing completion/QP machinery.
        while let Some((socket, peer, result)) = probes.next().await {
            if !socket.is_active()
                || peer
                    .as_ref()
                    .is_some_and(|peer| !peer.contains_active(&socket))
            {
                // A replacement has already moved this socket to draining.
                // A late probe must not close it early or rebuild it again.
                failures.remove(&socket.conn_id);
                continue;
            }
            let mut count = failures.get(&socket.conn_id).copied().unwrap_or_default();
            let expired = record_result(
                &mut count,
                &result,
                self.config.probe.max_consecutive_timeouts,
            );
            // Demote a timed-out path while alternatives exist. Keep it usable
            // on its own and require a successful probe for full preference.
            if count != 0 || result.is_ok() {
                let was_suspect = socket.state.is_suspect();
                socket.state.set_suspect(count != 0);
                if was_suspect && !socket.state.is_suspect() {
                    socket.session.activated();
                }
            }
            if count == 0 {
                failures.remove(&socket.conn_id);
            } else {
                failures.insert(socket.conn_id, count);
            }
            if let Err(error) = &result {
                tracing::debug!(conn_id = socket.conn_id, path = ?socket.path, consecutive_timeouts = count, %error, "RDMA connection probe failed");
            }
            if expired {
                tracing::warn!(conn_id = socket.conn_id, path = ?socket.path, consecutive_timeouts = count, "RDMA connection probe timeout threshold reached; closing connection");
            }
            if expired || !socket.state.is_ok() {
                self.probe_connection_closed(state, &socket, peer.as_ref());
                failures.remove(&socket.conn_id);
            }
        }
    }

    fn probe_connection_closed(
        &self,
        state: &Arc<State>,
        socket: &Arc<RdmaSocket>,
        peer: Option<&Arc<PeerState>>,
    ) {
        if let Some(peer) = peer {
            // The peer checks identity and closes under the publication lock,
            // so a late result cannot interrupt an already draining socket.
            if !peer.close_if_active(socket) {
                return;
            }
            self.schedule_reconcile(peer, state);
        } else {
            socket.session.fail_if_active(socket);
        }
    }
}

#[cfg(test)]
mod tests {
    //! Real-QP checks with faults confined to test connections and built-in
    //! handlers. No port or application RPC is disabled.

    use std::{
        collections::{BTreeMap, BTreeSet, HashMap, HashSet},
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    use crate::{
        Client, Context, Endpoint, Error, ErrorKind, Result, Router, Server, SocketPoolConfig,
        State, Transport,
        rdma::{
            RdmaConnDirection, RdmaService, RdmaSocket, SendPermit, StripePhase, probe_connection,
            rdma_service::{CheckPathRequest, PathStatus},
            test_utils::small_rdma_config,
        },
        remote_memory::ReadSourceSender,
        remote_memory::ValidateSourceRequest,
        service,
    };

    use super::{probe_delay, record_recovery, record_result};

    #[test]
    fn recovery_skips_admission_pressure_but_restarts_after_a_failed_challenge() {
        let mut verified = false;
        for kind in [ErrorKind::RdmaRateLimited, ErrorKind::Overloaded] {
            assert!(!record_recovery(&mut verified, &Err(kind.into())));
        }
        assert!(!record_recovery(&mut verified, &Ok(())));
        for kind in [ErrorKind::RdmaRateLimited, ErrorKind::Overloaded] {
            assert!(!record_recovery(&mut verified, &Err(kind.into())));
        }
        assert!(record_recovery(&mut verified, &Ok(())));

        for kind in [
            ErrorKind::Timeout,
            ErrorKind::RdmaReadTimeout,
            ErrorKind::InvalidArgument,
        ] {
            let mut verified = false;
            assert!(!record_recovery(&mut verified, &Ok(())));
            assert!(!record_recovery(&mut verified, &Err(kind.into())));
            assert!(!record_recovery(&mut verified, &Ok(())));
            assert!(record_recovery(&mut verified, &Ok(())));
        }
    }

    #[test]
    fn probe_jitter_stays_positive_and_bounded_for_all_configured_intervals() {
        for interval_ms in [1, 2, 3, 60_000, u64::MAX] {
            let interval = Duration::from_millis(interval_ms);
            let lower = interval / 2;
            let upper = interval + interval / 2;
            let samples = (0..1_000).chain([u64::MAX]);
            let delays = samples
                .map(|sample| probe_delay(interval, sample))
                .collect::<BTreeSet<_>>();
            assert!(
                delays
                    .iter()
                    .all(|delay| { !delay.is_zero() && *delay >= lower && *delay < upper })
            );
            assert_eq!(delays.len(), 1_000, "even 1ms intervals retain jitter");
        }
    }

    #[test]
    fn timeout_threshold_counts_both_timeout_kinds_and_resets_on_other_results() {
        let mut count = 0;
        assert!(!record_result(
            &mut count,
            &Err(ErrorKind::Timeout.into()),
            3
        ));
        assert!(!record_result(
            &mut count,
            &Err(ErrorKind::RdmaReadTimeout.into()),
            3
        ));
        assert!(record_result(
            &mut count,
            &Err(ErrorKind::Timeout.into()),
            3
        ));
        assert_eq!(count, 3);
        for result in [
            Ok(()),
            Err(Error::kind(ErrorKind::Overloaded)),
            Err(Error::kind(ErrorKind::InvalidArgument)),
        ] {
            count = 2;
            assert!(!record_result(&mut count, &result, 3));
            assert_eq!(count, 0);
            assert!(!record_result(
                &mut count,
                &Err(ErrorKind::Timeout.into()),
                3
            ));
            assert_eq!(count, 1);
        }
    }

    #[test]
    fn timeout_threshold_supports_one_and_saturates_without_wrapping() {
        let mut count = 0;
        assert!(record_result(
            &mut count,
            &Err(ErrorKind::Timeout.into()),
            1
        ));
        count = u32::MAX;
        assert!(record_result(
            &mut count,
            &Err(ErrorKind::Timeout.into()),
            u32::MAX
        ));
        assert_eq!(count, u32::MAX);
    }

    #[service]
    trait ProbeTestRpc {
        async fn ping(&self, ctx: &Context, value: &u32) -> Result<u32>;
    }

    impl ProbeTestRpc for () {
        async fn ping(&self, _: &Context, value: &u32) -> Result<u32> {
            Ok(*value)
        }
    }

    #[derive(Clone, Copy, Default)]
    enum Fault {
        #[default]
        None,
        DropProbe,
        TwoTimeoutsThenSuccess,
        DropReadValidation,
    }

    #[derive(Default)]
    struct Observations {
        checks: Option<tokio::sync::mpsc::UnboundedSender<(Context, CheckPathRequest)>>,
        pings: Option<tokio::sync::mpsc::UnboundedSender<Context>>,
        probes: BTreeMap<u32, usize>,
        reads: BTreeMap<u32, usize>,
        target: u32,
        fault: Fault,
        attempts: usize,
        dropped: usize,
        source: Option<ReadSourceSender>,
    }

    #[derive(Clone, Default)]
    struct Observer(Arc<Mutex<Observations>>);

    fn socket(ctx: &Context) -> &Arc<RdmaSocket> {
        ctx.rdma_control_path()
            .expect("probe and validation must preserve their physical QP binding")
    }

    impl Observer {
        fn router(&self) -> Router {
            let mut router = Router::default();
            ProbeTestRpc::ruapc_export(Arc::new(()), &mut router);
            let observer = self.clone();
            router.wrap_method("ProbeTestRpc/ping", move |original| {
                Box::new(move |ctx, payload| {
                    let gate = observer.0.lock().unwrap().pings.clone();
                    if let Some(gate) = gate {
                        gate.send(ctx)
                            .map_err(|_| Error::kind(ErrorKind::ConnectionClosed))
                    } else {
                        original(ctx, payload)
                    }
                })
            });
            let observer = self.clone();
            router.wrap_method("RdmaService/check_path", move |original| {
                Box::new(move |ctx, payload| {
                    let gate = observer.0.lock().unwrap().checks.clone();
                    if let Some(gate) = gate {
                        let request = payload.deserialize(ctx.msg_meta())?;
                        gate.send((ctx, request))
                            .map_err(|_| Error::kind(ErrorKind::ConnectionClosed))
                    } else {
                        original(ctx, payload)
                    }
                })
            });
            let observer = self.clone();
            router.wrap_method("RdmaService/probe", move |original| {
                Box::new(move |ctx, payload| {
                    let qp = socket(&ctx).qp_num();
                    assert_eq!(
                        ctx.msg_meta()
                            .read_regions
                            .iter()
                            .map(|r| r.len)
                            .sum::<u64>(),
                        8,
                        "each probe must advertise its READ challenge"
                    );
                    let drop_response = {
                        let mut observations = observer.0.lock().unwrap();
                        *observations.probes.entry(qp).or_default() += 1;
                        if qp == observations.target
                            && matches!(
                                observations.fault,
                                Fault::DropProbe | Fault::TwoTimeoutsThenSuccess
                            )
                        {
                            observations.attempts += 1;
                            let drop_response = matches!(observations.fault, Fault::DropProbe)
                                || !observations.attempts.is_multiple_of(3);
                            observations.dropped += usize::from(drop_response);
                            drop_response
                        } else {
                            false
                        }
                    };
                    if drop_response {
                        Ok(())
                    } else {
                        original(ctx, payload)
                    }
                })
            });
            let observer = self.clone();
            router.wrap_method("MemoryService/validate_read_source", move |original| {
                Box::new(move |ctx, payload| {
                    let qp = socket(&ctx).qp_num();
                    let drop_response = {
                        let mut observations = observer.0.lock().unwrap();
                        *observations.reads.entry(qp).or_default() += 1;
                        if qp == observations.target
                            && matches!(observations.fault, Fault::DropReadValidation)
                        {
                            // This reverse RPC is sent only after the real READ
                            // completed. Observe the mailbox without borrowing bytes.
                            let request: ValidateSourceRequest =
                                payload.deserialize(ctx.msg_meta())?;
                            observations.source = ctx
                                .state
                                .waiter
                                .read_source(request.request_id, ctx.conn_id().unwrap())
                                .map(|(source, _)| source);
                            observations.attempts += 1;
                            observations.dropped += 1;
                            true
                        } else {
                            false
                        }
                    };
                    if drop_response {
                        Ok(())
                    } else {
                        original(ctx, payload)
                    }
                })
            });
            router
        }

        fn arm(&self, target: u32, fault: Fault) {
            let mut observations = self.0.lock().unwrap();
            observations.target = target;
            observations.fault = fault;
            observations.attempts = 0;
            observations.dropped = 0;
        }

        fn dropped(&self) -> usize {
            self.0.lock().unwrap().dropped
        }

        fn attempts(&self) -> usize {
            self.0.lock().unwrap().attempts
        }

        fn covered(&self, qps: &BTreeSet<u32>) -> bool {
            let observations = self.0.lock().unwrap();
            qps.iter().all(|qp| {
                observations.probes.get(qp).copied().unwrap_or(0) >= 2
                    && observations.reads.get(qp).copied().unwrap_or(0) >= 2
            })
        }
    }

    fn config(interval_ms: u64, timeout_ms: u64) -> SocketPoolConfig {
        let mut config = small_rdma_config();
        let rdma = config.rdma.as_mut().unwrap();
        rdma.peers.connections_per_peer = 2;
        // Replacement must work even when remote-NIC preconnect and periodic
        // maintenance are disabled; the peer target is still two stripes.
        rdma.peers.preconnect_max_per_peer = 2;
        // Inject stalls explicitly below. A delayed CQ poll during a test
        // must not add recovery probes to the periodic fault counters.
        rdma.probe.stall_timeout_ms = 30_000;
        rdma.probe.interval_ms = interval_ms;
        rdma.probe.timeout_ms = timeout_ms;
        rdma.probe.max_consecutive_timeouts = 3;
        config
    }

    async fn wait_until(mut predicate: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !predicate() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("health-check observation did not arrive");
    }

    async fn healthy_qps(state: &State, direction: RdmaConnDirection) -> BTreeSet<u32> {
        state
            .rdma_path_report()
            .await
            .unwrap()
            .paths
            .into_iter()
            .filter(|path| {
                path.direction == direction && path.healthy && path.phase == StripePhase::Active
            })
            .map(|path| path.qp_num)
            .collect()
    }

    struct Fixture {
        server: Server,
        context: Context,
        client_observer: Observer,
        server_observer: Observer,
        outbound: BTreeSet<u32>,
        inbound: BTreeSet<u32>,
    }

    impl Fixture {
        async fn new(client_interval: u64, server_interval: u64, timeout_ms: u64) -> Self {
            let client_observer = Observer::default();
            let server_observer = Observer::default();
            let server = Server::create(
                server_observer.router(),
                &config(server_interval, timeout_ms),
            )
            .unwrap();
            let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
            let context = Context::create_with_router(
                client_observer.router(),
                &config(client_interval, timeout_ms),
            )
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [address]).unwrap());
            let client = Client {
                max_retries: 0,
                ..Default::default()
            };
            assert_eq!(client.ping(&context, &19).await.unwrap(), 19);
            // The first call can complete before the second QP is ready.
            let (outbound, inbound) = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let outbound = healthy_qps(&context.state, RdmaConnDirection::Outbound).await;
                    let inbound = healthy_qps(server.state(), RdmaConnDirection::Inbound).await;
                    if outbound.len() == 2 && inbound.len() == 2 {
                        break (outbound, inbound);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("both configured stripes connect");
            Self {
                server,
                context,
                client_observer,
                server_observer,
                outbound,
                inbound,
            }
        }

        fn connected_client(&self, qp: u32) -> Context {
            let pool = self.context.state.socket_pool.rdma_pool().unwrap();
            let socket = pool
                .peers
                .iter()
                .flat_map(|peer| peer.all_sockets())
                .find(|socket| socket.qp_num() == qp)
                .expect("initial client QP exists");
            socket.control_context(self.context.state.clone(), None)
        }

        async fn assert_unchanged(&self) {
            assert_eq!(
                healthy_qps(&self.context.state, RdmaConnDirection::Outbound).await,
                self.outbound
            );
            assert_eq!(
                healthy_qps(self.server.state(), RdmaConnDirection::Inbound).await,
                self.inbound
            );
        }

        async fn wait_for_one_replacement(&self) {
            let result = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let outbound =
                        healthy_qps(&self.context.state, RdmaConnDirection::Outbound).await;
                    let inbound =
                        healthy_qps(self.server.state(), RdmaConnDirection::Inbound).await;
                    if outbound.len() == 2
                        && inbound.len() == 2
                        && outbound.intersection(&self.outbound).count() == 1
                        && inbound.intersection(&self.inbound).count() == 1
                    {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            assert!(
                result.is_ok(),
                "one idle stripe was not replaced: client={:?}, server={:?}",
                self.context.state.rdma_path_report().await.unwrap(),
                self.server.state().rdma_path_report().await.unwrap()
            );
        }

        async fn shutdown(self) {
            self.context.state.socket_pool.stop();
            self.server.stop();
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(self.context.state.socket_pool.join(), self.server.join());
            })
            .await
            .expect("health checks must not hold shutdown open");
            assert_eq!(self.context.state.waiter.pending_count(), 0);
            assert_eq!(self.server.state().waiter.pending_count(), 0);
        }
    }

    #[tokio::test]
    async fn both_ends_complete_rpc_and_read_probe_on_every_stripe() {
        // Keep this independent of the periodic observation test: direct calls
        // must not contribute to its evidence that the timer probes idle sockets.
        let fixture = Fixture::new(0, 0, 500).await;
        let outbound: Vec<_> = fixture
            .context
            .state
            .socket_pool
            .rdma_pool()
            .unwrap()
            .peers
            .iter()
            .flat_map(|peer| peer.all_sockets())
            .collect();
        let inbound: Vec<_> = fixture
            .server
            .state()
            .socket_pool
            .rdma_pool()
            .unwrap()
            .inbound_paths()
            .collect();
        for (state, sockets, expected) in [
            (&fixture.context.state, outbound, &fixture.outbound),
            (fixture.server.state(), inbound, &fixture.inbound),
        ] {
            assert_eq!(
                sockets
                    .iter()
                    .map(|socket| socket.qp_num())
                    .collect::<BTreeSet<_>>(),
                *expected
            );
            for socket in sockets {
                probe_connection(&socket, state, Duration::from_millis(500))
                    .await
                    .expect("every connection must complete RPC and return the real READ nonce");
            }
        }
        fixture.assert_unchanged().await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn both_ends_probe_rpc_and_real_read_on_every_idle_stripe() {
        let fixture = Fixture::new(40, 40, 500).await;
        wait_until(|| {
            fixture.client_observer.covered(&fixture.outbound)
                && fixture.server_observer.covered(&fixture.inbound)
        })
        .await;
        fixture.assert_unchanged().await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn quiet_request_checks_membership_without_penalizing_a_slow_handler() {
        let fixture = Fixture::new(60_000, 0, 500).await;
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let session = peer.live_session().unwrap();
        let (send, mut calls) = tokio::sync::mpsc::unbounded_channel();
        let (gate, mut checks) = tokio::sync::mpsc::unbounded_channel();
        fixture.server_observer.0.lock().unwrap().pings = Some(send);
        fixture.server_observer.0.lock().unwrap().checks = Some(gate);
        for lost in [false, true] {
            let ctx = fixture.context.clone();
            let call = tokio::spawn(async move {
                Client {
                    max_retries: 0,
                    timeout: Duration::from_secs(10),
                    ..Default::default()
                }
                .ping(&ctx, &42)
                .await
            });
            let mut handler = tokio::time::timeout(Duration::from_secs(5), calls.recv())
                .await
                .unwrap()
                .unwrap();
            let (mut query, request) = tokio::time::timeout(Duration::from_secs(5), checks.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(request.session_token, session.token);
            assert!(peer.all_sockets().iter().all(|p| !p.state.is_suspect()));
            if lost {
                // A wakeup can arrive after the watcher consumed the hint.
                // It must still check the same ID without another SEND.
                let path = session.member(request.accepted_id).unwrap();
                path.state.stall_changed().notify_waiters();
                let (again, repeated) = tokio::time::timeout(Duration::from_secs(5), checks.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(repeated.session_token, request.session_token);
                assert_eq!(repeated.accepted_id, request.accepted_id);
                query = again;
                fixture
                    .server
                    .state()
                    .socket_pool
                    .rdma_pool()
                    .unwrap()
                    .inbound_session(session.token)
                    .unwrap()
                    .retire_from_peer();
            }
            let result = ().check_path(&query, &request).await;
            query.send_rsp(result).await;
            if lost {
                assert_eq!(
                    call.await.unwrap().unwrap_err().kind,
                    ErrorKind::ConnectionClosed
                );
                assert!(session.is_closed());
                wait_until(|| peer.healthy_count() == 2).await;
            } else {
                handler.send_rsp(Ok::<_, Error>(42_u32)).await;
                assert_eq!(call.await.unwrap().unwrap(), 42);
                fixture.assert_unchanged().await;
            }
        }
        assert!(calls.try_recv().is_err());
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn a_missing_delivery_receipt_checks_membership_without_a_waiter_or_stall() {
        let fixture = Fixture::new(60_000, 0, 500).await;
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let old = peer.all_sockets();
        let path = &old[0];
        let acceptor = fixture.server.state().socket_pool.rdma_pool().unwrap();
        let session = acceptor.inbound_session(path.session.token).unwrap();
        let (gate, mut checks) = tokio::sync::mpsc::unbounded_channel();
        fixture.server_observer.0.lock().unwrap().checks = Some(gate);
        wait_until(|| path.state.window_pressure() == 0 && state.waiter.pending_count() == 0).await;

        for (id, expected) in [
            (1, PathStatus::Present),
            (2, PathStatus::SessionGone),
            (3, PathStatus::PathGone),
        ] {
            // Only the owned body remains. No application call or signaled WR
            // can drive discovery of the missing receipt.
            path.install_test_delivery(state, id);
            let (mut query, request) = tokio::time::timeout(Duration::from_secs(5), checks.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(request.session_token, path.session.token);
            assert_eq!(request.accepted_id, path.accepted_id);
            assert_eq!(path.state.window_pressure(), 0);
            assert!(!path.state.is_suspect());
            let status = match expected {
                PathStatus::Present => {
                    let status = ().check_path(&query, &request).await.unwrap();
                    assert!(matches!(status, PathStatus::Present));
                    status
                }
                PathStatus::SessionGone => {
                    // The receipt beat this simulated late negative reply.
                    // It can no longer retire even the original session.
                    path.remove_test_delivery(id);
                    PathStatus::SessionGone
                }
                PathStatus::PathGone => {
                    session.member(path.accepted_id).unwrap().retire_from_peer();
                    let status = ().check_path(&query, &request).await.unwrap();
                    assert!(matches!(status, PathStatus::PathGone));
                    status
                }
            };
            query.send_rsp(Ok::<_, Error>(status)).await;
            if !matches!(expected, PathStatus::PathGone) {
                let slots = &state.rdma_devices[path.device_index()].recovery_probes;
                wait_until(|| state.waiter.pending_count() == 0 && slots.available_permits() == 4)
                    .await;
                fixture.assert_unchanged().await;
                assert!(!path.state.is_suspect());
                if matches!(expected, PathStatus::Present) {
                    assert_eq!(path.quiet_delivery(), Some(id));
                    path.remove_test_delivery(id);
                }
            }
        }
        wait_until(|| !path.state.is_ok() && peer.healthy_count() == 2).await;
        assert!(peer.contains_active(&old[1]));
        assert!(Arc::ptr_eq(&path.session, &peer.live_session().unwrap()));
        drop(old);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn a_full_window_can_discover_a_silently_lost_generation() {
        let fixture = Fixture::new(60_000, 0, 500).await;
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let old = peer.all_sockets();
        let blocked = &old[0];
        wait_until(|| blocked.state.window_pressure() == 0).await;
        // Hold every credit without posting a WR that could fail in hardware.
        while let SendPermit::Granted { .. } = blocked.state.try_acquire() {}
        assert!(blocked.state.window_full());
        let acceptor = fixture.server.state().socket_pool.rdma_pool().unwrap();
        acceptor
            .inbound_session(blocked.session.token)
            .unwrap()
            .retire_from_peer();
        // Only one member signals a stall. The lost token covers both.
        blocked.set_stalled(true);
        wait_until(|| old.iter().all(|path| !path.state.is_ok()) && peer.healthy_count() == 2)
            .await;
        assert!(blocked.session.is_closed());
        assert_ne!(peer.live_session().unwrap().token, blocked.session.token);
        assert!(fixture.server_observer.0.lock().unwrap().probes.is_empty());
        drop(old);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn a_missing_member_replaces_only_the_stalled_path() {
        let fixture = Fixture::new(60_000, 0, 500).await;
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let old = peer.all_sockets();
        let lost = &old[0];
        let acceptor = fixture.server.state().socket_pool.rdma_pool().unwrap();
        let session = acceptor.inbound_session(lost.session.token).unwrap();
        session.member(lost.accepted_id).unwrap().retire_from_peer();
        lost.set_stalled(true);
        wait_until(|| !lost.state.is_ok() && peer.healthy_count() == 2).await;
        assert!(peer.contains_active(&old[1]));
        assert!(Arc::ptr_eq(&lost.session, &peer.live_session().unwrap()));
        assert!(!lost.session.has_unconfirmed_retirement());
        drop(old);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn inconclusive_membership_checks_preserve_the_stall_until_progress() {
        // Drive the watcher ourselves to check cancellation before another
        // timer fires. A pending stream RPC owns a waiter and one device slot.
        let fixture = Fixture::new(0, 0, 500).await;
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let path = peer.all_sockets().pop().unwrap();
        let slots = &state.rdma_devices[path.device_index()].recovery_probes;
        let (gate, mut checks) = tokio::sync::mpsc::unbounded_channel();
        fixture.server_observer.0.lock().unwrap().checks = Some(gate);
        let weak = Arc::downgrade(&path);
        let owner = Arc::downgrade(state);
        let peer = Arc::downgrade(&peer);
        let mut watcher = std::pin::pin!(super::watch_stalls(
            &weak,
            &owner,
            Some(&peer),
            Duration::from_millis(500)
        ));
        path.set_stalled(true);
        let replies = async {
            let (mut ctx, request) = checks.recv().await.unwrap();
            let status = ().check_path(&ctx, &request).await.unwrap();
            assert!(matches!(status, PathStatus::Present));
            ctx.send_rsp(Ok::<_, Error>(status)).await;
            // Simulate an older server, then a timeout.
            let (mut ctx, _) = checks.recv().await.unwrap();
            ctx.send_err_rsp(ErrorKind::InvalidArgument.into()).await;
            drop(checks.recv().await.unwrap());
            checks.recv().await.unwrap()
        };
        let (mut late, _) = tokio::select! {
            () = &mut watcher => panic!("watcher exited before recovery"),
            result = tokio::time::timeout(Duration::from_secs(10), replies) => result.unwrap(),
        };
        assert!(path.state.is_stalled() && path.state.is_ok());
        assert_eq!(slots.available_permits(), 3);
        assert_eq!(state.waiter.pending_count(), 1);
        path.set_stalled(false);
        assert!(futures_util::poll!(&mut watcher).is_pending());
        assert_eq!(slots.available_permits(), 4);
        assert_eq!(state.waiter.pending_count(), 0);
        late.send_rsp(Ok::<_, Error>(PathStatus::SessionGone)).await;
        fixture.assert_unchanged().await;
        drop((late, path));
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn recovery_verifies_only_the_stalled_qp_without_driving_periodic_strikes() {
        // No periodic round can run during this test. Keep one existing
        // periodic strike visible throughout the independent recovery checks.
        let fixture = Fixture::new(60_000, 0, 500).await;
        let qp = *fixture.outbound.first().unwrap();
        let path = socket(&fixture.connected_client(qp)).clone();
        let target = fixture
            .server
            .state()
            .socket_pool
            .rdma_pool()
            .unwrap()
            .inbound_session(path.session.token)
            .unwrap()
            .member(path.accepted_id)
            .unwrap()
            .qp_num();
        fixture.server_observer.arm(target, Fault::DropProbe);
        path.state.set_suspect(true);
        path.set_stalled(true);
        // No CQ progress yet. The stalled SQ may have no room for a probe.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.server_observer.dropped(), 0);
        let periodic = path.state.probe.lock().await;
        path.state.begin_verification();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.server_observer.dropped(), 0);
        drop(periodic);
        wait_until(|| fixture.server_observer.dropped() >= 3).await;
        assert!(!path.state.recovery_confirmed());
        fixture.assert_unchanged().await;

        fixture.server_observer.arm(target, Fault::None);
        wait_until(|| path.state.recovery_confirmed()).await;
        {
            let client = fixture.client_observer.0.lock().unwrap();
            assert_eq!(client.reads.len(), 1);
            assert!(client.reads[&qp] >= 2);
        }
        // The poller still owns the stall. Confirmation must not clear the
        // independent periodic suspicion or continue generating traffic.
        assert!(path.state.is_stalled());
        let attempts = fixture.server_observer.0.lock().unwrap().probes.clone();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.server_observer.0.lock().unwrap().probes, attempts);
        path.set_stalled(false);
        assert!(path.state.is_suspect());
        drop(path);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn recovery_skips_a_full_window_and_waits_for_port_capacity_between_challenges() {
        let fixture = Fixture::new(60_000, 0, 500).await;
        let mut qps = fixture.outbound.iter();
        let blocked = socket(&fixture.connected_client(*qps.next().unwrap())).clone();
        let other = socket(&fixture.connected_client(*qps.next().unwrap())).clone();
        // Simulate senders holding every credit on the first QP. Keep the
        // second QP's ingress busy without enqueuing an actual frame.
        wait_until(|| blocked.state.window_pressure() == 0).await;
        while let SendPermit::Granted { .. } = blocked.state.try_acquire() {}
        assert!(blocked.state.window_full());
        let held = other.pending_sender.try_reserve().unwrap();
        // One 8-byte challenge consumes 200 ms. Submitting another after the
        // initial 5–15 ms delay would fail its 50 ms deadline locally.
        blocked.bandwidth_limiter.update_rate(Some(40));
        other.bandwidth_limiter.update_rate(Some(40));
        blocked.set_stalled(true);
        other.set_stalled(true);
        blocked.state.begin_verification();
        other.state.begin_verification();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(blocked.bandwidth_limiter.send_debt_us(), 0);
        assert!(fixture.server_observer.0.lock().unwrap().probes.is_empty());
        assert!(!blocked.state.recovery_confirmed());
        assert!(!other.state.recovery_confirmed());
        drop(held);
        wait_until(|| other.state.recovery_confirmed()).await;
        assert!(!blocked.state.recovery_confirmed());
        assert!(fixture.client_observer.0.lock().unwrap().reads[&other.qp_num()] >= 2);
        drop((blocked, other));
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn recovery_waiting_for_device_capacity_is_cancelled_on_recovery_or_drain() {
        let fixture = Fixture::new(60_000, 0, 500).await;
        let qp = *fixture.outbound.first().unwrap();
        let path = socket(&fixture.connected_client(qp)).clone();
        let device = &fixture.context.state.rdma_devices[path.device_index()];
        for drain in [false, true] {
            let held = device.recovery_probes.try_acquire_many(4).unwrap();
            path.set_stalled(true);
            path.state.begin_verification();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(fixture.server_observer.0.lock().unwrap().probes.is_empty());
            if drain {
                path.mark_draining();
            } else {
                path.set_stalled(false);
            }
            drop(held);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(fixture.server_observer.0.lock().unwrap().probes.is_empty());
        }
        drop(path);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn missed_probe_demotes_a_live_stripe_until_a_successful_probe() {
        let fixture = Fixture::new(0, 0, 500).await;
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let stripes = peer.active_snapshot();
        let target = *fixture.inbound.first().unwrap();
        fixture.server_observer.arm(target, Fault::DropProbe);
        let mut failures = HashMap::new();
        pool.probe_round(state, &mut failures).await;
        assert_eq!(failures.len(), 1);
        let (&missed, &misses) = failures.iter().next().unwrap();
        assert_eq!(misses, 1);
        let stripe = stripes.iter().find(|s| s.socket.conn_id == missed).unwrap();
        assert!(stripe.socket.state.is_suspect());
        let avoided = HashSet::new();
        for _ in 0..4 {
            let socket = pool.try_acquire(&peer.endpoint, &avoided).unwrap();
            assert_ne!(socket.conn_id(), Some(missed));
        }
        // A soft timeout must not close the candidate or make a peer with
        // only that connection inaccessible.
        assert!(
            stripe
                .socket
                .session
                .select_where(0, &Default::default(), |s| s.conn_id == missed)
                .is_some()
        );
        fixture.server_observer.arm(target, Fault::None);
        {
            // A blocked sender on the other, stalled member has no better
            // path until this successful periodic probe restores its sibling.
            let other = &stripes
                .iter()
                .find(|s| s.socket.conn_id != missed)
                .unwrap()
                .socket;
            other.set_stalled(true);
            let mut moved = std::pin::pin!(other.send_closed(ruapc_wire::RdmaBinding::Session));
            assert!(futures_util::poll!(&mut moved).is_pending());
            pool.probe_round(state, &mut failures).await;
            assert!(futures_util::poll!(&mut moved).is_ready());
            other.set_stalled(false);
        }
        assert!(failures.is_empty());
        assert!(!stripe.socket.state.is_suspect());
        fixture.assert_unchanged().await;
        drop(stripes);
        drop(peer);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn third_timeout_replaces_only_the_failed_stripe_without_user_traffic() {
        let fixture = Fixture::new(30, 400, 180).await;
        let target = *fixture.inbound.first().unwrap();
        fixture.server_observer.arm(target, Fault::DropProbe);
        wait_until(|| fixture.server_observer.dropped() >= 2).await;
        fixture.assert_unchanged().await;
        wait_until(|| fixture.server_observer.dropped() >= 3).await;
        // Arrival of the third request is not its timeout. Both first and second
        // timeouts must have left this concrete connection usable.
        fixture.assert_unchanged().await;
        fixture.wait_for_one_replacement().await;
        assert_eq!(fixture.server_observer.dropped(), 3);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn successful_probe_resets_consecutive_timeouts() {
        let fixture = Fixture::new(30, 0, 150).await;
        fixture.server_observer.arm(
            *fixture.inbound.first().unwrap(),
            Fault::TwoTimeoutsThenSuccess,
        );
        wait_until(|| fixture.server_observer.attempts() >= 9).await;
        fixture.assert_unchanged().await;
        assert!(fixture.server_observer.dropped() >= 6);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn remote_read_validation_timeout_detects_failure_while_rpc_still_works() {
        let fixture = Fixture::new(30, 400, 180).await;
        let target = *fixture.outbound.first().unwrap();
        fixture
            .client_observer
            .arm(target, Fault::DropReadValidation);
        wait_until(|| fixture.client_observer.dropped() >= 1).await;
        // An idempotent notice for an absent member exercises RPC delivery
        // on this exact QP without using its broken READ validation.
        let context = fixture.connected_client(target);
        Client::default()
            .retire_path(&context, &u64::MAX)
            .await
            .unwrap();
        drop(context);
        wait_until(|| fixture.client_observer.dropped() >= 3).await;
        fixture.wait_for_one_replacement().await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn inbound_probe_failure_is_recovered_by_the_idle_initiator() {
        // Arm the selected QP before its first probe. A timeout before the
        // fault is installed must not count towards the three injected losses.
        // The idle initiator has neither a periodic probe nor maintenance.
        let fixture = Fixture::new(0, 0, 500).await;
        fixture
            .client_observer
            .arm(*fixture.outbound.first().unwrap(), Fault::DropProbe);
        let state = fixture.server.state();
        let pool = state.socket_pool.rdma_pool().unwrap();
        let mut failures = HashMap::new();
        for expected in 1..=3 {
            pool.probe_round(state, &mut failures).await;
            assert_eq!(fixture.client_observer.dropped(), expected);
        }
        fixture.wait_for_one_replacement().await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn stopping_an_inflight_probe_releases_waiters_sources_and_state() {
        let fixture = Fixture::new(30, 0, 30_000).await;
        let target = *fixture.outbound.first().unwrap();
        fixture
            .client_observer
            .arm(target, Fault::DropReadValidation);
        wait_until(|| fixture.client_observer.dropped() >= 1).await;
        let source = fixture
            .client_observer
            .0
            .lock()
            .unwrap()
            .source
            .clone()
            .expect("post-READ validation must still route to its original source");
        assert!(!source.is_closed());
        let client_state = Arc::downgrade(&fixture.context.state);
        let server_state = Arc::downgrade(fixture.server.state());
        fixture.shutdown().await;
        wait_until(|| {
            source.is_closed()
                && client_state.upgrade().is_none()
                && server_state.upgrade().is_none()
        })
        .await;
    }

    #[tokio::test]
    async fn zero_interval_disables_both_probe_tasks() {
        let fixture = Fixture::new(0, 0, 100).await;
        for state in [&fixture.context.state, fixture.server.state()] {
            assert!(
                !state
                    .socket_pool
                    .rdma_pool()
                    .unwrap()
                    .probe_started
                    .load(std::sync::atomic::Ordering::Acquire)
            );
        }
        let context = fixture.connected_client(*fixture.outbound.first().unwrap());
        socket(&context).set_stalled(true);
        socket(&context).state.begin_verification();
        tokio::time::sleep(Duration::from_millis(120)).await;
        for observer in [&fixture.client_observer, &fixture.server_observer] {
            let observations = observer.0.lock().unwrap();
            assert!(observations.probes.is_empty());
            assert!(observations.reads.is_empty());
        }
        socket(&context).set_stalled(false);
        drop(context);
        fixture.assert_unchanged().await;
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn neither_path_loss_nor_cancelled_preparation_penalizes_a_nic_pair() {
        let fixture = Fixture::new(0, 0, 500).await;
        let state = &fixture.context.state;
        let pool = state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let connecting = peer.controller.pass.lock().await;
        let stripes = peer.active_snapshot();
        assert_eq!(stripes.len(), 2);
        // A verified path failing later is not evidence against the NIC pair.
        assert!(stripes[0].socket.is_active());
        stripes[0].socket.set_error();
        peer.observe_losses();
        assert!(
            peer.controller
                .discovery
                .lock()
                .unwrap()
                .blacklist
                .is_empty()
        );

        // Abandoning a prepared candidate does not establish that its
        // route failed. It must never displace the surviving member.
        let plan = pool.prepare_connect_plan(&peer, state).await.unwrap();
        let prepared = pool
            .connect_stripe(&peer, state, &plan.candidates[0])
            .await
            .unwrap();
        let path = prepared.socket().clone();
        assert!(!path.sends_released());
        assert!(!peer.contains_active(&path));
        drop(prepared);
        assert!(!path.state.is_ok());
        peer.observe_losses();
        assert!(
            peer.controller
                .discovery
                .lock()
                .unwrap()
                .blacklist
                .is_empty()
        );
        assert_eq!(peer.healthy_count(), 1);
        assert!(peer.contains_active(&stripes[1].socket));
        drop(connecting);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn maintenance_retains_an_idle_empty_peer_until_probe_reconnects_it() {
        let fixture = Fixture::new(60_000, 0, 500).await;
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        // The session records active losses immediately. Eviction must
        // respect them even before the controller can resume.
        let mut connecting = peer.controller.pass.lock().await;
        peer.last_used
            .set(Instant::now() - Duration::from_secs(120));
        for stripe in peer.active_snapshot() {
            stripe.socket.set_error();
        }
        pool.run_maintenance(&fixture.context.state);
        assert!(pool.try_acquire(&peer.endpoint, &HashSet::new()).is_none());
        assert!(peer.is_desired(Instant::now(), super::RdmaSocketPool::DESIRED_PEER_IDLE_TTL));
        let endpoint = peer.endpoint.clone();
        let original = Arc::downgrade(&peer);
        peer.last_used
            .set(Instant::now() - Duration::from_secs(120));
        {
            connecting.group = Some(super::super::retry::RetryBackoff {
                failures: 1,
                retry_at: Instant::now() + Duration::from_secs(60),
            });
        }
        drop(connecting);
        pool.schedule_reconcile(&peer, &fixture.context.state);
        wait_until(|| peer.active_snapshot().is_empty() && peer.needs_connections()).await;
        drop(peer);
        pool.run_maintenance(&fixture.context.state);
        let retained = pool
            .existing_peer(&endpoint)
            .expect("an idle desired peer must survive maintenance eviction");
        assert!(Arc::ptr_eq(&retained, &original.upgrade().unwrap()));
        let report = pool.path_report().await;
        assert!(report.recovering_peers.contains(&endpoint));
        assert!(
            report
                .paths
                .iter()
                .all(|path| path.peer.as_ref() != Some(&endpoint))
        );
        retained.controller.pass.lock().await.group_succeeded();
        drop(retained);
        pool.probe_round(&fixture.context.state, &mut HashMap::new())
            .await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let qps = healthy_qps(&fixture.context.state, RdmaConnDirection::Outbound).await;
                let recovered = pool
                    .existing_peer(&endpoint)
                    .is_some_and(|peer| !peer.needs_connections());
                if qps.len() == 2 && qps.is_disjoint(&fixture.outbound) && recovered {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a fully pruned idle peer must recover without an acquisition");
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn active_failure_keeps_recovery_pending_until_healthy_targets_are_restored() {
        let fixture = Fixture::new(0, 0, 100).await;
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let initial = peer.active_snapshot();
        let failed = initial[0].socket.clone();
        let survivor = initial[1].socket.clone();
        assert!(peer.contains_active(&failed));
        assert!(!peer.needs_connections());

        assert!(peer.close_if_active(&failed));
        peer.observe_losses();
        assert!(!failed.state.is_ok());
        assert!(!peer.contains_active(&failed));
        assert!(peer.contains_active(&survivor));
        assert!(survivor.state.is_ok());
        assert_eq!(peer.active_snapshot().len(), 1);
        assert!(peer.needs_connections());
        // Per-NIC coverage is disabled in this fixture. One healthy socket
        // still does not satisfy its two-connection target.
        peer.finish_recovery(&[], &pool.config.peers);
        assert!(peer.needs_connections());

        pool.schedule_maintenance(&peer, &fixture.context.state, false);
        wait_until(|| peer.healthy_count() == 2 && !peer.needs_connections()).await;
        let restored = peer.active_snapshot();
        assert_eq!(restored.len(), 2);
        assert!(restored.iter().all(|stripe| stripe.socket.state.is_ok()));
        assert!(peer.contains_active(&survivor));
        assert!(!peer.needs_connections());
        // A stale failure for the old identity cannot request another recovery.
        assert!(!peer.close_if_active(&failed));
        assert!(!peer.needs_connections());
        drop((initial, restored, failed, survivor, peer));
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn late_probe_failure_does_not_close_a_draining_connection() {
        let fixture = Fixture::new(0, 0, 100).await;
        let pool = fixture.context.state.socket_pool.rdma_pool().unwrap();
        let peer = pool.peers.iter().next().unwrap().value().clone();
        let socket = {
            let socket = peer.active_snapshot().pop().unwrap().socket;
            socket.mark_draining();
            socket
        };
        let (msgid, receiver) = fixture.context.state.waiter.alloc(Duration::from_secs(30));
        fixture
            .context
            .state
            .waiter
            .bind_connection(msgid, socket.conn_id);
        pool.probe_connection_closed(&fixture.context.state, &socket, Some(&peer));
        assert!(socket.state.is_ok());
        assert!(!peer.needs_connections());
        assert!(fixture.context.state.waiter.contains_message_id(msgid));
        assert!(peer.placement().draining.is_some());
        // A peer's drain RPC removes the matching inbound member from
        // selection too. A probe already in flight must honor that change.
        let server_state = fixture.server.state();
        let server_pool = server_state.socket_pool.rdma_pool().unwrap();
        let inbound = server_pool
            .inbound_session(socket.session.token)
            .unwrap()
            .member(socket.accepted_id)
            .unwrap();
        inbound.reset_activation();
        server_pool.probe_connection_closed(server_state, &inbound, None);
        assert_eq!(inbound.phase(), StripePhase::Prepared);
        assert!(inbound.state.is_ok());
        inbound.mark_active();
        inbound.mark_draining();
        server_pool.probe_connection_closed(server_state, &inbound, None);
        assert!(inbound.state.is_ok());
        // The active sibling must still close and detach on a probe failure.
        let active = inbound.session.select().unwrap();
        server_pool.probe_connection_closed(server_state, &active, None);
        assert!(!active.state.is_ok());
        assert!(inbound.session.member(active.accepted_id).is_none());
        assert!(inbound.session.select().is_none());
        drop((active, inbound));
        drop(receiver);
        drop((peer, socket));
        fixture.shutdown().await;
    }
}
