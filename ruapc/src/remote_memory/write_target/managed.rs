//! The SDK lends an entire destination set to a daemon. The shared grant
//! arbitrates claims against sealing, including when a request is cancelled
//! before its descriptor reaches the daemon.

use std::{sync::Arc, time::Duration};

use ruapc_bufpool::managed::{Region, WriteGrant};
use ruapc_memory::BufferSet;
use tokio::time;

use super::{Destinations, WriteTarget};
use crate::{
    Buffer, BufferPool, Error, ErrorKind, Result,
    managed::{Grant, RecoveryRoute},
};

impl WriteTarget {
    /// Transfer the originals into the grant before publishing any region.
    /// Errors before publication leave the complete set available for recovery.
    pub(crate) fn grant(
        &self,
        pool: &Arc<BufferPool>,
        route: RecoveryRoute,
    ) -> Result<Vec<Region>> {
        let mut state = self.state.lock().unwrap();
        let destinations = &mut state.destinations;
        let set = destinations.available()?;
        set.layout().check_region_limit()?;
        if !set.buffers().iter().all(|buffer| buffer.belongs_to(pool)) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "managed destinations must come from the context's buffer pool".into(),
            ));
        }
        let Destinations::Available(set) = std::mem::replace(destinations, Destinations::Sealed)
        else {
            unreachable!("the whole destination set was available under this lock")
        };
        let grant = match WriteGrant::new(set.into_buffers()) {
            Ok(grant) => grant,
            Err((error, buffers)) => {
                *destinations = Destinations::Available(BufferSet::new(buffers));
                return Err(Error::new(ErrorKind::InvalidArgument, error.to_string()));
            }
        };
        let regions = grant.regions().to_vec();
        *destinations = Destinations::Granted(Granted {
            grant: route.track(grant),
            route,
        });
        Ok(regions)
    }
}

#[derive(Debug)]
pub(super) struct Granted {
    grant: Grant,
    route: RecoveryRoute,
}

impl Granted {
    /// The first attempt seals the grant against any further daemon READs.
    pub(super) fn try_recover(&mut self) -> Option<Vec<Buffer>> {
        self.grant.try_recover()
    }

    pub(super) async fn recover(mut self, grace: Duration) -> Vec<Buffer> {
        if let Some(buffers) = self.try_recover() {
            return buffers;
        }
        // Submit once and keep the same receiver across close attempts.
        let recovery = self.grant.recover();
        tokio::pin!(recovery);
        if !grace.is_zero()
            && let Ok(buffers) = time::timeout(grace, &mut recovery).await
        {
            return buffers;
        }
        // The claim becomes visible just before the daemon registers the
        // READ handle. Zero grace can race that registration. Repeat a
        // missed close while ownership remains outstanding, without ever
        // treating a timeout or a close request as settlement.
        loop {
            self.route.close_read();
            if let Ok(buffers) = time::timeout(Duration::from_secs(1), &mut recovery).await {
                return buffers;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{os::unix::net::UnixStream, thread};

    use ruapc_bufpool::managed::ArenaServer;

    use super::*;

    fn pool_and_server() -> (Arc<BufferPool>, Arc<ArenaServer>) {
        let (client, daemon) = UnixStream::pair().unwrap();
        let pool = BufferPool::managed(client, 64 << 20);
        let server = ArenaServer::new(Vec::new(), 64 << 20);
        let worker = server.clone();
        thread::spawn(move || worker.serve(daemon).unwrap());
        (pool, server)
    }

    fn filled(pool: &Arc<BufferPool>, bytes: &[u8]) -> Buffer {
        let mut buffer = pool.allocate(bytes.len()).unwrap();
        buffer.set_len(bytes.len());
        buffer.copy_from_slice(bytes);
        buffer
    }

    #[tokio::test]
    async fn invalid_grant_preserves_the_complete_target() {
        let (pool, _) = pool_and_server();
        let other = BufferPool::new(Vec::new());
        let buffers = vec![filled(&pool, b"first"), filled(&other, b"second")];
        let target = WriteTarget::new(BufferSet::new(buffers));
        let error = target
            .grant(&pool, RecoveryRoute::disconnected())
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        let returned = target.seal_now().unwrap();
        assert_eq!(returned[0].as_slice(), b"first");
        assert_eq!(returned[1].as_slice(), b"second");
    }

    #[tokio::test]
    async fn seal_waits_for_the_whole_claim_and_revokes_future_claims() {
        let (pool, server) = pool_and_server();
        let buffers = vec![filled(&pool, b"first"), filled(&pool, b"second")];
        let first = buffers[0].as_ptr();
        let target = WriteTarget::new(BufferSet::new(buffers));
        let grant = target.grant(&pool, RecoveryRoute::disconnected()).unwrap();
        let mut claim = server.claim(&grant).unwrap();
        claim[0][0] = b'F';
        assert_eq!(
            target.push(0, b"!").unwrap_err().kind,
            ErrorKind::BuffersInUse
        );
        drop(claim);

        // One business call may have several sequential reverse writes.
        let mut next = server.claim(&grant).unwrap();
        next[1][0] = b'S';
        drop(next.pop());
        let mut waiting = Box::pin(target.seal(Some(Duration::ZERO)));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(next);
        assert!(server.claim(&grant).is_err());
        let returned = time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(returned[0].as_ptr(), first);
        assert_eq!(returned[0].as_slice(), b"First");
        assert_eq!(returned[1].as_slice(), b"Second");
    }

    #[tokio::test]
    async fn abandoned_recovery_holds_the_pool_only_until_claim_settles() {
        for cancel_wait in [false, true] {
            let (pool, server) = pool_and_server();
            let target = WriteTarget::new(BufferSet::new(vec![filled(&pool, b"data")]));
            let grant = target.grant(&pool, RecoveryRoute::disconnected()).unwrap();
            let claim = server.claim(&grant).unwrap();
            if cancel_wait {
                let mut waiting = Box::pin(target.seal(Some(Duration::from_secs(30))));
                assert!(futures_util::poll!(&mut waiting).is_pending());
                drop(waiting);
            } else {
                assert!(target.seal_now().is_none());
            }
            drop(target);
            let retained = Arc::downgrade(&pool);
            drop(pool);
            assert!(retained.upgrade().is_some());
            drop(claim);
            assert!(server.claim(&grant).is_err());
            time::timeout(Duration::from_secs(2), async {
                while retained.upgrade().is_some() {
                    time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
        }
    }
}
