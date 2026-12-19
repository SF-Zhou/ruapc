//! One cached stream and one dial at a time for each complete endpoint.
use std::{
    future::Future,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use dashmap::DashMap;
use foldhash::fast::RandomState;
use tokio::sync::watch;

use super::lifecycle::DuplexSocket;
use crate::{Endpoint, Error, ErrorKind, Result};

#[derive(Clone)]
pub(super) struct ConnectionMap<S> {
    slots: Arc<DashMap<Endpoint, Slot<S>, RandomState>>,
}

impl<S> Default for ConnectionMap<S> {
    fn default() -> Self {
        Self {
            slots: Arc::default(),
        }
    }
}

enum Slot<S> {
    /// Keep address ranking across reconnects, even while disconnected.
    Available {
        socket: Option<S>,
        addresses: ConnectState,
    },
    /// Only callers that joined this round can observe its failure.
    Dialing(watch::Receiver<Option<Error>>),
}

impl<S: DuplexSocket> Slot<S> {
    fn live(&self) -> Option<S> {
        match self {
            Self::Available {
                socket: Some(socket),
                ..
            } if !socket.is_closed() => Some(socket.clone()),
            _ => None,
        }
    }

    fn current<'a>(&self) -> Option<Acquisition<'a, S>> {
        match self {
            Self::Dialing(round) => Some(Acquisition::Wait(round.clone())),
            Self::Available { .. } => self.live().map(Acquisition::Live),
        }
    }
}

enum Acquisition<'a, S> {
    Live(S),
    Wait(watch::Receiver<Option<Error>>),
    Dial(Dial<'a, S>),
}

impl<S: DuplexSocket> ConnectionMap<S> {
    /// The common case takes a shared shard lock for just the lookup.
    pub(super) fn try_get_live(&self, endpoint: &Endpoint) -> Option<S> {
        self.slots.try_get(endpoint).try_unwrap()?.live()
    }

    pub(super) fn get_live(&self, endpoint: &Endpoint) -> Option<S> {
        self.slots.get(endpoint)?.live()
    }

    /// Serialize election and subscription, never the network operation.
    fn join<'a>(&'a self, endpoint: &'a Endpoint) -> Acquisition<'a, S> {
        // Joining an existing dial only needs a shared lock. Recheck if
        // another caller won election while we acquired the write lock.
        if let Some(current) = self.slots.get(endpoint).and_then(|slot| slot.current()) {
            return current;
        }
        let mut slot = self
            .slots
            .entry(endpoint.clone())
            .or_insert_with(|| Slot::Available {
                socket: None,
                addresses: ConnectState::new(endpoint),
            });
        if let Some(current) = slot.current() {
            return current;
        }
        let (notify, round) = watch::channel(None);
        let previous = std::mem::replace(&mut *slot, Slot::Dialing(round));
        drop(slot);
        let Slot::Available { addresses, .. } = previous else {
            unreachable!("already joined the ongoing dial")
        };
        Acquisition::Dial(Dial {
            map: self,
            endpoint,
            addresses: Some(addresses),
            notify,
        })
    }

    pub(super) async fn acquire<Fut: Future<Output = Result<S>>>(
        &self,
        endpoint: &Endpoint,
        deadline: Option<Instant>,
        dial: impl FnMut(SocketAddr) -> Fut,
    ) -> Result<S> {
        loop {
            match self.join(endpoint) {
                Acquisition::Live(socket) => return Ok(socket),
                Acquisition::Dial(round) => {
                    // Only the elected caller needs handshake state. Keep it
                    // out of every RPC's future, including warm cache hits.
                    return Box::pin(round.connect(deadline, dial)).await;
                }
                Acquisition::Wait(mut round) => {
                    // Success and cancellation close the channel. Recheck the
                    // live socket or compete for a fresh dial in either case.
                    if let Some(end) = deadline {
                        let _ = tokio::time::timeout_at(end.into(), round.changed())
                            .await
                            .map_err(|_| {
                                Error::new(
                                    ErrorKind::Timeout,
                                    "waiting for endpoint connection timed out".into(),
                                )
                            })?;
                    } else {
                        let _ = round.changed().await;
                    }
                    if let Some(error) = round.borrow().as_ref() {
                        return Err(error.clone());
                    }
                }
            }
        }
    }

    pub(super) fn evict_if_current(&self, endpoint: &Endpoint, socket: &S) {
        let mut evicted = None;
        self.slots.remove_if_mut(endpoint, |_, slot| {
            if let Slot::Available {
                socket: current, ..
            } = slot
                && current.as_ref().is_some_and(|s| s.same_connection(socket))
            {
                // A single address has no relative ranking to remember.
                evicted = current.take();
                return endpoint.addrs().len() == 1;
            }
            false
        });
        // Release the last sender, if any, outside the shard lock.
        drop(evicted);
    }
}

/// The elected caller alone owns the address history and the sender.
/// Restore the slot before dropping the sender, even when cancelled.
struct Dial<'a, S> {
    map: &'a ConnectionMap<S>,
    endpoint: &'a Endpoint,
    addresses: Option<ConnectState>,
    notify: watch::Sender<Option<Error>>,
}

impl<S> Dial<'_, S> {
    fn restore(&mut self) {
        let Some(addresses) = self.addresses.take() else {
            return;
        };
        if self.endpoint.addrs().len() == 1 {
            self.map.slots.remove(self.endpoint);
        } else {
            self.map.slots.insert(
                self.endpoint.clone(),
                Slot::Available {
                    socket: None,
                    addresses,
                },
            );
        }
    }
}

impl<S> Drop for Dial<'_, S> {
    fn drop(&mut self) {
        self.restore();
    }
}

impl<S: DuplexSocket> Dial<'_, S> {
    async fn connect<Fut: Future<Output = Result<S>>>(
        mut self,
        deadline: Option<Instant>,
        mut dial: impl FnMut(SocketAddr) -> Fut,
    ) -> Result<S> {
        let addresses = self.addresses.as_mut().expect("dial owns address history");
        let (map, endpoint) = (self.map, self.endpoint);
        let result = addresses
            .connect(deadline, |addr| {
                let handshake = dial(addr);
                async move {
                    let socket = handshake.await?;
                    // Teardown can win even before the handshake returns. Treat
                    // it as an address failure and try the remaining candidates.
                    // Keep eviction excluded from this check through publication.
                    let slot = map.slots.get_mut(endpoint).expect("dial owns slot");
                    if socket.is_closed() {
                        return Err(ErrorKind::ConnectionClosed.into());
                    }
                    Ok((socket, slot))
                }
            })
            .await;
        let (socket, mut slot) = match result {
            Ok(ready) => ready,
            Err(ConnectFailure::Caller(error)) => return Err(error),
            Err(ConnectFailure::Group(error)) => {
                self.restore();
                let _ = self.notify.send(Some(error.clone()));
                return Err(error);
            }
        };
        *slot = Slot::Available {
            socket: Some(socket.clone()),
            addresses: self.addresses.take().expect("dial owns address history"),
        };
        Ok(socket)
    }
}

#[derive(Debug)]
struct AddressState {
    addr: SocketAddr,
    failures: u32,
    retry_after: Option<Instant>,
}

/// Address selection, cooldown and rotation for one complete endpoint.
#[derive(Debug)]
struct ConnectState {
    addresses: Vec<AddressState>,
    cursor: usize,
}

#[derive(Debug)]
enum ConnectFailure {
    Caller(Error),
    Group(Error),
}

impl ConnectState {
    fn new(endpoint: &Endpoint) -> Self {
        Self {
            addresses: endpoint
                .addrs()
                .iter()
                .map(|&addr| AddressState {
                    addr,
                    failures: 0,
                    retry_after: None,
                })
                .collect(),
            cursor: 0,
        }
    }

    /// Tries every address at most once. An unresponsive handshake gets only
    /// its share of the remaining budget, leaving time for other addresses.
    /// Without a caller deadline, each address gets five seconds. Cooldown
    /// ranks candidates but never sleeps a caller when all addresses failed.
    async fn connect<T, F, Fut>(
        &mut self,
        deadline: Option<Instant>,
        mut dial: F,
    ) -> std::result::Result<T, ConnectFailure>
    where
        F: FnMut(SocketAddr) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let now = Instant::now();
        let len = self.addresses.len();
        let mut candidates: Vec<_> = (0..len).collect();
        candidates.sort_by_key(|&index| {
            let address = &self.addresses[index];
            (
                address.retry_after.is_some_and(|after| after > now),
                address.failures,
                (index + len - self.cursor) % len,
            )
        });
        let mut last_error = None;
        let mut timed_out = false;
        for (attempt, index) in candidates.into_iter().enumerate() {
            let now = Instant::now();
            let attempt_deadline = match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(now);
                    if remaining.is_zero() {
                        return Err(ConnectFailure::Caller(Error::new(
                            ErrorKind::Timeout,
                            "connection deadline expired".into(),
                        )));
                    }
                    let divisor = u32::try_from(len - attempt).unwrap_or(u32::MAX);
                    now + remaining / divisor
                }
                None => now + Duration::from_secs(5),
            };
            let address = &mut self.addresses[index];
            let result = tokio::time::timeout_at(attempt_deadline.into(), dial(address.addr))
                .await
                .unwrap_or_else(|_| {
                    Err(Error::new(
                        ErrorKind::Timeout,
                        format!("connection to {} timed out", address.addr),
                    ))
                });
            self.cursor = (index + 1) % len;
            match result {
                Ok(socket) => {
                    address.failures = 0;
                    address.retry_after = None;
                    return Ok(socket);
                }
                Err(error) => {
                    // A caller with more time may succeed even if a later
                    // address failed outright after this one timed out.
                    timed_out |= error.kind == ErrorKind::Timeout;
                    address.failures = address.failures.saturating_add(1);
                    let backoff = Duration::from_millis(
                        (50_u64 << address.failures.saturating_sub(1).min(7)).min(5_000),
                    );
                    address.retry_after = Some(Instant::now() + backoff);
                    last_error = Some(error);
                }
            }
        }
        let error = last_error.expect("endpoints have at least one address");
        Err(if timed_out {
            ConnectFailure::Caller(error)
        } else {
            ConnectFailure::Group(error)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tcp::TcpSocket;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn success_reaches_all_waiters_without_polling_the_first_one() {
        let sockets = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let (socket, _queue) = TcpSocket::open_queue();
        let release = tokio::sync::Notify::new();
        let mut first = std::pin::pin!(sockets.acquire(&endpoint, None, |_| async {
            release.notified().await;
            Ok(socket.clone())
        }));
        let acquire = || {
            sockets.acquire(&endpoint, None, |_| async {
                panic!("a queued caller repeated a successful dial")
            })
        };
        let mut second = std::pin::pin!(acquire());
        let mut third = std::pin::pin!(acquire());
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(second.as_mut()).is_pending());
        assert!(futures_util::poll!(third.as_mut()).is_pending());

        release.notify_one();
        assert!(first.await.unwrap().same_connection(&socket));
        let fresh = acquire().now_or_never().unwrap().unwrap();
        assert!(fresh.same_connection(&socket));
        // The queued third caller must make progress just like a fresh one.
        let third = third.now_or_never().unwrap().unwrap();
        assert!(third.same_connection(&socket));
        assert!(second.await.unwrap().same_connection(&socket));
    }

    #[tokio::test]
    async fn stale_eviction_preserves_a_replacement_and_idle_single_addresses_are_removed() {
        let sockets = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let (old, _old_queue) = TcpSocket::open_queue();
        let (new, _new_queue) = TcpSocket::open_queue();
        sockets
            .acquire(&endpoint, None, |_| async { Ok(old.clone()) })
            .await
            .unwrap();
        old.mark_closed();
        assert!(sockets.get_live(&endpoint).is_none());
        sockets
            .acquire(&endpoint, None, |_| async { Ok(new.clone()) })
            .await
            .unwrap();
        sockets.evict_if_current(&endpoint, &old);
        let cached = sockets.try_get_live(&endpoint).unwrap();
        assert!(cached.same_connection(&new));
        sockets.evict_if_current(&endpoint, &new);
        assert!(sockets.slots.is_empty());
    }

    #[tokio::test]
    async fn a_connection_closed_during_setup_is_never_published() {
        let sockets = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let (socket, _queue) = TcpSocket::open_queue();
        let release = tokio::sync::Notify::new();
        let mut first = std::pin::pin!(sockets.acquire(&endpoint, None, |_| async {
            release.notified().await;
            socket.mark_closed();
            sockets.evict_if_current(&endpoint, &socket);
            Ok(socket.clone())
        }));
        let mut next = std::pin::pin!(sockets.acquire(&endpoint, None, |_| async {
            panic!("a closed connection should fail the whole round")
        }));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(next.as_mut()).is_pending());
        release.notify_one();
        assert_eq!(first.await.unwrap_err().kind, ErrorKind::ConnectionClosed);
        assert_eq!(next.await.unwrap_err().kind, ErrorKind::ConnectionClosed);
        assert!(sockets.slots.is_empty());
    }

    #[tokio::test]
    async fn a_closed_handshake_falls_back_within_the_same_dial() {
        let sockets = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001,127.0.0.1:10002".parse().unwrap();
        let (old, _old_queue) = TcpSocket::open_queue();
        let (new, _new_queue) = TcpSocket::open_queue();
        let release = tokio::sync::Notify::new();
        let mut first = std::pin::pin!(sockets.acquire(&endpoint, None, |addr| {
            let (old, new, release) = (&old, &new, &release);
            async move {
                if addr.port() == 10001 {
                    release.notified().await;
                    old.mark_closed();
                    return Ok(old.clone());
                }
                Ok(new.clone())
            }
        }));
        let mut next = std::pin::pin!(sockets.acquire(&endpoint, None, |_| async {
            panic!("the waiting caller repeated a dial")
        }));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(next.as_mut()).is_pending());
        release.notify_one();
        assert!(first.await.unwrap().same_connection(&new));
        assert!(next.await.unwrap().same_connection(&new));
    }

    #[tokio::test]
    async fn only_callers_waiting_for_the_same_round_share_its_failure() {
        let sockets = ConnectionMap::<TcpSocket>::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let release = tokio::sync::Notify::new();
        let error = Error::new(ErrorKind::TcpConnectFailed, "refused".into());
        let mut first = std::pin::pin!(sockets.acquire(&endpoint, None, |_| async {
            release.notified().await;
            Err(error.clone())
        }));
        let queued = || {
            sockets.acquire(&endpoint, None, |_| async {
                panic!("a queued caller retried the failed dial")
            })
        };
        let mut second = std::pin::pin!(queued());
        let mut third = std::pin::pin!(queued());
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(second.as_mut()).is_pending());
        assert!(futures_util::poll!(third.as_mut()).is_pending());

        release.notify_one();
        assert_eq!(first.await.unwrap_err(), error);
        // Failure wakes every subscriber, even if the second is still idle.
        assert_eq!(third.now_or_never().unwrap().unwrap_err(), error);
        assert!(sockets.slots.is_empty());
        let (socket, _queue) = TcpSocket::open_queue();
        let fresh = sockets
            .acquire(&endpoint, None, |_| async { Ok(socket.clone()) })
            .await
            .unwrap();
        assert!(fresh.same_connection(&socket));
        // An old subscriber still observes its own failed round.
        assert_eq!(second.await.unwrap_err(), error);
    }

    #[tokio::test]
    async fn a_short_address_budget_does_not_fail_a_longer_waiter() {
        let sockets = ConnectionMap::<TcpSocket>::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001,127.0.0.1:10002".parse().unwrap();
        let short = Instant::now() + Duration::from_millis(100);
        let mut first =
            std::pin::pin!(sockets.acquire(&endpoint, Some(short), |addr| async move {
                if addr.port() == 10001 {
                    std::future::pending::<()>().await;
                }
                Err(ErrorKind::TcpConnectFailed.into())
            }));
        let (socket, _queue) = TcpSocket::open_queue();
        let mut queued =
            std::pin::pin!(sockets.acquire(&endpoint, None, |_| async { Ok(socket.clone()) }));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(queued.as_mut()).is_pending());

        // The last address refused the connection, but the first only
        // exhausted its share of this caller's budget.
        assert_eq!(first.await.unwrap_err().kind, ErrorKind::TcpConnectFailed);
        assert!(queued.await.unwrap().same_connection(&socket));
    }

    #[tokio::test]
    async fn cancelling_a_pending_dial_releases_the_group_for_a_queued_caller() {
        let sockets = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let (socket, _queue) = TcpSocket::open_queue();
        let mut first = Box::pin(sockets.acquire(&endpoint, None, |_| std::future::pending()));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        let mut queued =
            std::pin::pin!(sockets.acquire(&endpoint, None, |_| async { Ok(socket.clone()) }));
        assert!(futures_util::poll!(queued.as_mut()).is_pending());

        drop(first);
        let acquired = queued.now_or_never().expect("dial not released").unwrap();
        assert!(acquired.same_connection(&socket));
    }

    #[tokio::test]
    async fn normalized_groups_share_dials_but_overlapping_groups_do_not() {
        let sockets = ConnectionMap::<TcpSocket>::default();
        let group: Endpoint = "tcp://127.0.0.1:10001,127.0.0.1:10002".parse().unwrap();
        let reversed: Endpoint = "tcp://127.0.0.1:10002,127.0.0.1:10001".parse().unwrap();
        let subset: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let mut first = Box::pin(sockets.acquire(&group, None, |_| std::future::pending()));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        let deadline = Instant::now() + Duration::from_millis(10);
        let wait = sockets.acquire(&reversed, Some(deadline), |_| async {
            panic!("duplicate dial")
        });
        assert_eq!(wait.await.unwrap_err().kind, ErrorKind::Timeout);
        let (socket, _queue) = TcpSocket::open_queue();
        let independent = sockets.acquire(&subset, None, |_| async { Ok(socket.clone()) });
        let independent = independent.now_or_never().unwrap().unwrap();
        assert!(independent.same_connection(&socket));
        drop(first);
        // A cancelled group is independent of the overlapping live connection.
        assert!(sockets.get_live(&reversed).is_none());
    }

    #[tokio::test]
    async fn cancellation_keeps_the_address_history_of_a_partial_dial() {
        let sockets = ConnectionMap::<TcpSocket>::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001,127.0.0.1:10002".parse().unwrap();
        let mut first = Box::pin(sockets.acquire(&endpoint, None, |addr| async move {
            if addr.port() == 10001 {
                return Err(ErrorKind::TcpConnectFailed.into());
            }
            std::future::pending().await
        }));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        drop(first);
        let (socket, _queue) = TcpSocket::open_queue();
        let connected = sockets
            .acquire(&endpoint, None, |addr| {
                assert_eq!(addr.port(), 10002);
                std::future::ready(Ok(socket.clone()))
            })
            .await
            .unwrap();
        sockets.evict_if_current(&endpoint, &connected);
        assert!(sockets.get_live(&endpoint).is_none());
        // Failed addresses remain deprioritized after eviction.
        sockets
            .acquire(&endpoint, None, |addr| {
                assert_eq!(addr.port(), 10002);
                std::future::ready(Ok(socket.clone()))
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn stalled_address_leaves_budget_for_an_alternative() {
        let endpoint: Endpoint = "ws://127.0.0.1:10001,127.0.0.1:10002".parse().unwrap();
        let mut group = ConnectState::new(&endpoint);
        let deadline = Instant::now() + Duration::from_millis(100);
        let socket = group
            .connect(Some(deadline), |addr| async move {
                if addr.port() == 10001 {
                    std::future::pending::<()>().await;
                }
                Ok(addr)
            })
            .await
            .unwrap();
        assert_eq!(socket.port(), 10002);
        assert!(Instant::now() < deadline);
        let next = group
            .connect(None, |addr| async move { Ok(addr) })
            .await
            .unwrap();
        assert_eq!(next.port(), 10002);
    }
}
