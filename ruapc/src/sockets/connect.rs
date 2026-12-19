use std::{
    future::Future,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::sync::{Mutex, OwnedMutexGuard, watch};

use super::{ConnectionMap, PoolConnection};
use crate::{Endpoint, Error, ErrorKind, Result};

/// Complete endpoint keys keep overlapping address groups independent.
/// Entries live for the pool lifetime to avoid removing a lock with waiters.
#[derive(Debug, Default)]
pub(super) struct ConnectGroups {
    groups: dashmap::DashMap<Endpoint, ConnectGroup>,
}

#[derive(Debug)]
struct ConnectGroup {
    state: Arc<Mutex<ConnectState>>,
    /// Only callers already waiting for this dial receive its failure.
    failed: watch::Sender<Option<Error>>,
}

impl ConnectGroups {
    /// Reuse a live socket or serialize setup for this complete endpoint.
    /// The transport publishes its socket before `dial` returns, while the
    /// group lock is still held. A queued caller must recheck the map.
    pub(super) async fn acquire<S: PoolConnection, Fut: Future<Output = Result<S>>>(
        &self,
        sockets: &ConnectionMap<S>,
        endpoint: &Endpoint,
        deadline: Option<Instant>,
        dial: impl FnMut(SocketAddr) -> Fut,
    ) -> Result<S> {
        if let Some(socket) = sockets.try_get_live(endpoint) {
            return Ok(socket);
        }
        let mut group = self.lock(endpoint, deadline).await?;
        if let Some(socket) = sockets.get_live(endpoint).await {
            return Ok(socket);
        }
        match group.connect(deadline, dial).await {
            Ok(socket) => Ok(socket),
            Err(ConnectFailure::Caller(error)) => Err(error),
            Err(ConnectFailure::Group(error)) => {
                // Rotate before waking waiters, while still holding the dial
                // lock. A later caller may immediately try a fresh round.
                let failed = {
                    let mut entry = self.groups.get_mut(endpoint).expect("group is permanent");
                    std::mem::replace(&mut entry.failed, watch::channel(None).0)
                };
                let _ = failed.send(Some(error.clone()));
                Err(error)
            }
        }
    }

    async fn lock(
        &self,
        endpoint: &Endpoint,
        deadline: Option<Instant>,
    ) -> Result<OwnedMutexGuard<ConnectState>> {
        let (state, mut failed) = {
            let group = self
                .groups
                .entry(endpoint.clone())
                .or_insert_with(|| ConnectGroup {
                    state: Arc::new(Mutex::new(ConnectState::new(endpoint))),
                    failed: watch::channel(None).0,
                });
            (group.state.clone(), group.failed.subscribe())
        };
        let wait = async {
            let guard = tokio::select! {
                guard = state.lock_owned() => Some(guard),
                _ = failed.changed() => None,
            };
            // A failed dial may have both published and unlocked before we
            // were polled. Its result wins even if we also got the lock.
            if let Some(error) = failed.borrow().as_ref() {
                return Err(error.clone());
            }
            Ok(guard.expect("only a published failure wakes waiters"))
        };
        match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline.into(), wait)
                .await
                .map_err(|_| {
                    Error::new(ErrorKind::Timeout, "endpoint connect lock timed out".into())
                })?,
            None => wait.await,
        }
    }
}

#[derive(Debug)]
struct AddressState {
    addr: SocketAddr,
    failures: u32,
    retry_after: Option<Instant>,
}

/// Serializes establishment for one group, including address selection and
/// cooldown. A successful socket is published before releasing this guard.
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
    async fn queued_and_new_callers_reuse_a_published_socket() {
        let groups = ConnectGroups::default();
        let sockets = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let guard = groups.lock(&endpoint, None).await.unwrap();
        let acquire = || {
            groups.acquire(&sockets, &endpoint, None, |_| async {
                panic!("the first caller already established a connection")
            })
        };
        let mut queued = std::pin::pin!(acquire());
        assert!(futures_util::poll!(queued.as_mut()).is_pending());

        let (sender, _queue) = tokio::sync::mpsc::channel(1);
        let socket = TcpSocket::new(sender);
        sockets.publish(endpoint.clone(), socket.clone()).await;

        // A fresh caller can reuse the socket before the group lock is released.
        let fresh = acquire().now_or_never().unwrap().unwrap();
        assert!(fresh.same_connection(&socket));
        drop(guard);
        assert!(queued.await.unwrap().same_connection(&socket));
    }

    #[tokio::test]
    async fn only_callers_waiting_for_the_same_round_share_its_failure() {
        let groups = ConnectGroups::default();
        let sockets = ConnectionMap::<TcpSocket>::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let release = tokio::sync::Notify::new();
        let error = Error::new(ErrorKind::TcpConnectFailed, "refused".into());
        let mut first = std::pin::pin!(groups.acquire(&sockets, &endpoint, None, |_| async {
            release.notified().await;
            Err(error.clone())
        }));
        let queued = || {
            groups.acquire(&sockets, &endpoint, None, |_| async {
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
        // The third caller need not wait for the second to take the lock.
        assert_eq!(third.now_or_never().unwrap().unwrap_err(), error);
        assert_eq!(second.await.unwrap_err(), error);
        let (sender, _queue) = tokio::sync::mpsc::channel(1);
        let socket = TcpSocket::new(sender);
        let fresh = groups
            .acquire(&sockets, &endpoint, None, |_| async {
                sockets.publish(endpoint.clone(), socket.clone()).await;
                Ok(socket.clone())
            })
            .await
            .unwrap();
        assert!(fresh.same_connection(&socket));
    }

    #[tokio::test]
    async fn a_short_address_budget_does_not_fail_a_longer_waiter() {
        let groups = ConnectGroups::default();
        let sockets = ConnectionMap::<TcpSocket>::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001,127.0.0.1:10002".parse().unwrap();
        let short = Instant::now() + Duration::from_millis(100);
        let mut first =
            std::pin::pin!(
                groups.acquire(&sockets, &endpoint, Some(short), |addr| async move {
                    if addr.port() == 10001 {
                        std::future::pending::<()>().await;
                    }
                    Err(ErrorKind::TcpConnectFailed.into())
                })
            );
        let (sender, _queue) = tokio::sync::mpsc::channel(1);
        let socket = TcpSocket::new(sender);
        let mut queued = std::pin::pin!(groups.acquire(&sockets, &endpoint, None, |_| async {
            sockets.publish(endpoint.clone(), socket.clone()).await;
            Ok(socket.clone())
        }));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        assert!(futures_util::poll!(queued.as_mut()).is_pending());

        // The last address refused the connection, but the first only
        // exhausted its share of this caller's budget.
        assert_eq!(first.await.unwrap_err().kind, ErrorKind::TcpConnectFailed);
        assert!(queued.await.unwrap().same_connection(&socket));
    }

    #[tokio::test]
    async fn cancelling_a_pending_dial_releases_the_group_for_a_queued_caller() {
        let groups = ConnectGroups::default();
        let sockets = ConnectionMap::default();
        let endpoint: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let (sender, _queue) = tokio::sync::mpsc::channel(1);
        let socket = TcpSocket::new(sender);
        let mut first =
            Box::pin(groups.acquire(&sockets, &endpoint, None, |_| std::future::pending()));
        assert!(futures_util::poll!(first.as_mut()).is_pending());
        let mut queued = std::pin::pin!(groups.acquire(&sockets, &endpoint, None, |_| async {
            sockets.publish(endpoint.clone(), socket.clone()).await;
            Ok(socket.clone())
        }));
        assert!(futures_util::poll!(queued.as_mut()).is_pending());

        drop(first);
        let acquired = queued.now_or_never().expect("group lock leaked").unwrap();
        assert!(acquired.same_connection(&socket));
    }

    #[tokio::test]
    async fn normalized_groups_share_locks_but_overlapping_groups_do_not() {
        let groups = ConnectGroups::default();
        let group: Endpoint = "tcp://127.0.0.1:10001,127.0.0.1:10002".parse().unwrap();
        let reversed: Endpoint = "tcp://127.0.0.1:10002,127.0.0.1:10001".parse().unwrap();
        let subset: Endpoint = "tcp://127.0.0.1:10001".parse().unwrap();
        let first = groups.lock(&group, None).await.unwrap();
        let deadline = Instant::now() + Duration::from_millis(10);
        assert!(groups.lock(&reversed, Some(deadline)).await.is_err());
        groups.lock(&subset, None).await.unwrap();
        drop(first);
        groups.lock(&reversed, None).await.unwrap();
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
