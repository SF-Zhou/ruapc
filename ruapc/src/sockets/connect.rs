use std::{
    future::Future,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::sync::{Mutex, OwnedMutexGuard};

use super::{ConnectionMap, PoolConnection};
use crate::{Endpoint, Error, ErrorKind, Result};

/// Complete endpoint keys keep overlapping address groups independent.
/// Entries live for the pool lifetime to avoid removing a lock with waiters.
#[derive(Debug, Default)]
pub(super) struct ConnectGroups {
    groups: dashmap::DashMap<Endpoint, Arc<Mutex<ConnectState>>>,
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
        group.connect(deadline, dial).await
    }

    async fn lock(
        &self,
        endpoint: &Endpoint,
        deadline: Option<Instant>,
    ) -> Result<OwnedMutexGuard<ConnectState>> {
        let group = self
            .groups
            .entry(endpoint.clone())
            .or_insert_with(|| Arc::new(Mutex::new(ConnectState::new(endpoint))))
            .clone();
        match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline.into(), group.lock_owned())
                .await
                .map_err(|_| {
                    Error::new(ErrorKind::Timeout, "endpoint connect lock timed out".into())
                }),
            None => Ok(group.lock_owned().await),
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
    async fn connect<T, F, Fut>(&mut self, deadline: Option<Instant>, mut dial: F) -> Result<T>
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
        for (attempt, index) in candidates.into_iter().enumerate() {
            let now = Instant::now();
            let attempt_deadline = match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(now);
                    if remaining.is_zero() {
                        return Err(Error::new(
                            ErrorKind::Timeout,
                            "connection deadline expired".into(),
                        ));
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
                    address.failures = address.failures.saturating_add(1);
                    let backoff = Duration::from_millis(
                        (50_u64 << address.failures.saturating_sub(1).min(7)).min(5_000),
                    );
                    address.retry_after = Some(Instant::now() + backoff);
                    last_error = Some(error);
                }
            }
        }
        Err(last_error.expect("endpoints have at least one address"))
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
