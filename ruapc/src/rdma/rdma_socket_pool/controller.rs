//! Per-endpoint ownership of slow-path handshakes and placement. Request
//! futures wait for the result of shared work and can leave independently.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
    time::Instant,
};

use tokio::sync::{Notify, mpsc, oneshot, watch};

use super::{PeerState, RdmaSocketPool};
use crate::{Error, ErrorKind, Result, Socket, State};

type Flight = watch::Receiver<Option<Result<Socket>>>;

pub(super) struct PeerController {
    queue: mpsc::Sender<Command>,
    /// One outcome per distinct placement preference, including failure.
    flights: Mutex<HashMap<Vec<String>, Flight>>,
}

enum Command {
    Acquire {
        // Keep this group in the pool while a queued handshake outlives its waiters.
        peer: Arc<PeerState>,
        avoided: Vec<String>,
        result: watch::Sender<Option<Result<Socket>>>,
    },
    Reconcile(oneshot::Sender<()>),
    Rebalance(oneshot::Sender<()>),
}

#[derive(Clone, Copy)]
pub(super) enum NextPass {
    Idle,
    Now,
    At(Instant),
}

impl NextPass {
    async fn due(self) {
        match self {
            Self::Idle => std::future::pending().await,
            Self::Now => {}
            Self::At(at) => tokio::time::sleep_until(at.into()).await,
        }
    }
}

impl RdmaSocketPool {
    pub(super) fn controller<'a>(
        &self,
        peer: &'a Arc<PeerState>,
        state: &Arc<State>,
    ) -> &'a PeerController {
        peer.controller.get_or_init(|| {
            // Backpressure only distinct simultaneous slow-path commands.
            // Ordinary requests select from the lock-free active snapshot.
            let (queue, commands) = mpsc::channel(32);
            self.task_supervisor.handle().try_spawn(run(
                Arc::downgrade(peer),
                Arc::downgrade(state),
                peer.retry_wakeup.clone(),
                commands,
            ));
            PeerController {
                queue,
                flights: Mutex::default(),
            }
        })
    }

    pub(super) fn schedule_reconcile(&self, peer: &Arc<PeerState>, state: &Arc<State>) {
        self.controller(peer, state);
        peer.retry_wakeup.notify_one();
    }

    /// Periodic work skips a busy group. A failure notification still asks
    /// the controller for a pass even when the periodic tasks are disabled.
    pub(super) async fn replenish_peer(&self, peer: &Arc<PeerState>, state: &Arc<State>) {
        if peer.connect.try_lock().is_ok() {
            self.controller(peer, state)
                .maintenance(Command::Reconcile)
                .await;
        }
    }

    pub(super) async fn request_rebalance(&self, peer: &Arc<PeerState>, state: &Arc<State>) {
        if peer.connect.try_lock().is_ok() {
            self.controller(peer, state)
                .maintenance(Command::Rebalance)
                .await;
        }
    }
}

impl PeerController {
    async fn maintenance(&self, command: impl FnOnce(oneshot::Sender<()>) -> Command) {
        // Acquire releases the connect lock during backoff but still owns
        // the controller, even after its last waiter leaves. Serialize this
        // check and enqueue with join so an Acquire cannot slip in ahead of
        // periodic work and stall the entire pool's maintenance loop.
        let wait = {
            let Ok(flights) = self.flights.try_lock() else {
                return;
            };
            if !flights.is_empty() {
                return;
            }
            let (done, wait) = oneshot::channel();
            if self.queue.try_send(command(done)).is_err() {
                return;
            }
            wait
        };
        let _ = wait.await;
    }

    pub(super) async fn acquire(
        &self,
        peer: &Arc<PeerState>,
        avoided: &HashSet<String>,
        deadline: Option<Instant>,
    ) -> Result<Socket> {
        let mut key: Vec<_> = avoided.iter().cloned().collect();
        key.sort_unstable();
        let wait = async {
            // Publication can come from a concurrent fill or a different
            // preference, even while this command is still waiting for space.
            let outcome = async {
                let mut flight = self.join(peer, key).await?;
                let result = flight
                    .wait_for(Option::is_some)
                    .await
                    .map_err(|_| ErrorKind::ConnectionClosed)?;
                result.clone().expect("published outcome")
            };
            tokio::pin!(outcome);
            loop {
                let published = peer.published.notified();
                if let Some(socket) = peer.pick_stripe(&peer.active_view(), avoided) {
                    peer.touch(Instant::now());
                    return Ok(socket);
                }
                tokio::select! {
                    result = &mut outcome => return result,
                    () = published => {}
                }
            }
        };
        if let Some(deadline) = deadline {
            tokio::time::timeout_at(deadline.into(), wait)
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorKind::Timeout,
                        format!("deadline expired waiting for RDMA peer {}", peer.endpoint),
                    )
                })?
        } else {
            wait.await
        }
    }
    async fn join(&self, peer: &Arc<PeerState>, key: Vec<String>) -> Result<Flight> {
        if let Some(flight) = self.flights.lock().unwrap().get(&key) {
            return Ok(flight.clone());
        }
        let permit = self
            .queue
            .reserve()
            .await
            .map_err(|_| ErrorKind::ConnectionClosed)?;
        let mut flights = self.flights.lock().unwrap();
        Ok(flights
            .entry(key.clone())
            .or_insert_with(|| {
                let (result, waiting) = watch::channel(None);
                permit.send(Command::Acquire {
                    peer: peer.clone(),
                    avoided: key,
                    result,
                });
                waiting
            })
            .clone())
    }
}

/// Hold weak owners across idle time and retry backoff. When the peer is
/// evicted its sender drops, and pool shutdown cancels in-progress bootstrap.
async fn run(
    owner: Weak<PeerState>,
    state: Weak<State>,
    wake: Arc<Notify>,
    mut commands: mpsc::Receiver<Command>,
) {
    let mut next = NextPass::Idle;
    let mut foreground_turn = true;
    loop {
        // Alternate commands between bounded passes. Publication also wakes
        // waiting callers directly, independently of the command queue.
        let command = if foreground_turn && let Ok(queued) = commands.try_recv() {
            Some(queued)
        } else {
            tokio::select! {
                biased;
                () = next.due() => None,
                () = wake.notified() => None,
                cmd = commands.recv() => match cmd { Some(cmd) => Some(cmd), None => return },
            }
        };
        let Some(peer) = owner.upgrade() else { return };
        foreground_turn = !matches!(command, Some(Command::Acquire { .. }));
        if let Some(Command::Acquire {
            peer,
            avoided,
            result,
        }) = command
        {
            if let Some(after) = acquire(&peer, &state, avoided, result).await {
                next = after;
            }
            continue;
        }
        let Some(state) = state.upgrade() else { return };
        let Some(pool) = state.socket_pool.rdma_pool() else {
            return;
        };
        if let Some(Command::Rebalance(done)) = command {
            pool.rebalance_peer(&peer, &state).await;
            let _ = done.send(());
        } else {
            next = pool.reconcile_step(&peer, &state).await;
            if let Some(Command::Reconcile(done)) = command {
                let _ = done.send(());
            }
        }
    }
}

async fn acquire(
    peer: &Arc<PeerState>,
    state: &Weak<State>,
    avoided: Vec<String>,
    result: watch::Sender<Option<Result<Socket>>>,
) -> Option<NextPass> {
    let mut connect = peer.connect.lock().await;
    peer.prune_dead();
    let preference = avoided.iter().cloned().collect();
    let mut cached = peer.pick_stripe(&peer.active_view(), &preference);
    if cached.is_none()
        && let Some(at) = peer.group_retry_at()
    {
        cached = peer.pick_stripe(&peer.active_view(), &HashSet::new());
        if cached.is_none() {
            // No path in this endpoint group is usable. Keep the shared
            // outcome pending without pinning State or blocking a different group.
            drop(connect);
            tokio::time::sleep_until(at.into()).await;
            connect = peer.connect.lock().await;
        }
    }
    let state = state.upgrade()?;
    let pool = state.socket_pool.rdma_pool()?;
    let outcome = match cached {
        Some(socket) => Ok(socket),
        None => Box::pin(pool.connect_peer(peer, &state, &preference)).await,
    };
    drop(connect);
    if outcome.is_ok() {
        peer.touch(Instant::now());
    }
    let fill = peer.needs_connections();
    let mut flights = peer.controller.get().unwrap().flights.lock().unwrap();
    result.send_replace(Some(outcome));
    flights.remove(&avoided);
    fill.then_some(NextPass::Now)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;

    use super::super::reconcile::{PEER_BACKOFF_KEY, RetryBackoff};
    use super::*;
    use crate::{Context, Endpoint, SocketPoolConfig, Transport};

    #[tokio::test]
    async fn expired_foreground_waiter_does_not_hold_up_periodic_maintenance() {
        let mut config = SocketPoolConfig::default();
        config.rdma.as_mut().unwrap().path.device_filter =
            vec!["ruapc-test-no-matching-rdma-device".into()];
        let ctx = Context::create(&config).unwrap();
        let pool = ctx.state.socket_pool.rdma_pool().unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, ["127.0.0.1:0".parse().unwrap()]).unwrap();
        let peer = pool.peer(&endpoint);
        peer.touch(Instant::now());
        peer.meta.lock().unwrap().backoff.insert(
            PEER_BACKOFF_KEY.into(),
            RetryBackoff {
                failures: 1,
                retry_at: Instant::now() + Duration::from_secs(60),
            },
        );
        let result = pool
            .acquire_with_options(
                &endpoint,
                &HashSet::new(),
                Some(Instant::now() + Duration::from_millis(20)),
                &ctx.state,
            )
            .await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);
        assert!(peer.connect.try_lock().is_ok());

        // The sole desired group is also this tick's rebalance target.
        // Neither command should wait for the shared acquisition to finish.
        timeout(Duration::from_secs(2), pool.run_maintenance(&ctx.state))
            .await
            .expect("maintenance waited for foreground backoff");
        let controller = peer.controller.get().unwrap();
        assert_eq!(controller.flights.lock().unwrap().len(), 1);
        ctx.state.socket_pool.stop();
        timeout(Duration::from_secs(2), ctx.state.socket_pool.join())
            .await
            .unwrap();
    }
}
