//! A session owns RPC correlation, never a QP or its DMA resources.

use std::{
    fmt,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Instant,
};

use arc_swap::ArcSwap;
use ruapc_wire::RdmaBinding;
use serde::Serialize;
use tokio::sync::Notify;

use super::{RdmaService, RdmaSocket, SendReservations};
use crate::{Client, Error, ErrorKind, MsgMeta, Result, State, task::next_conn_id};

type Members = Vec<(u64, Weak<RdmaSocket>)>;

/// Prefer the first minimum in the caller's rotated order. A verified,
/// idle path is unbeatable, so leave later weak members untouched.
#[inline]
pub(super) fn best_route<T>(
    mut paths: impl Iterator<Item = T>,
    rank: impl Fn(&T) -> (u8, usize, u64, u64),
) -> Option<T> {
    let mut best = paths.next()?;
    let mut best_rank = rank(&best);
    while best_rank != (0, 0, 0, 0)
        && let Some(path) = paths.next()
    {
        let candidate = rank(&path);
        if candidate < best_rank {
            best = path;
            best_rank = candidate;
        }
    }
    Some(best)
}

pub(crate) struct RdmaSession {
    /// Server-issued join token, never accepted from a data-plane frame.
    pub(crate) token: [u64; 2],
    /// Local identity, in the same namespace as physical connection IDs.
    pub(crate) conn_id: u64,
    state: Weak<State>,
    members: ArcSwap<Members>,
    /// Serializes membership changes. Closure is irreversible.
    closed: Mutex<bool>,
    /// Skip scanning and upgrading the sole member when replying on it.
    multiple: AtomicBool,
    cursor: AtomicUsize,
    changed: Notify,
}

impl fmt::Debug for RdmaSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RdmaSession")
            .field("conn_id", &self.conn_id)
            .field("members", &self.members.load().len())
            .finish_non_exhaustive()
    }
}

impl RdmaSession {
    pub(crate) fn new(token: [u64; 2], state: &Arc<State>) -> Arc<Self> {
        Self::with_state(token, Arc::downgrade(state))
    }

    fn with_state(token: [u64; 2], state: Weak<State>) -> Arc<Self> {
        Arc::new(Self {
            token,
            conn_id: next_conn_id(),
            state,
            members: ArcSwap::from_pointee(Vec::new()),
            closed: Mutex::new(false),
            multiple: AtomicBool::new(false),
            cursor: AtomicUsize::new(0),
            changed: Notify::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn isolated() -> Arc<Self> {
        Self::with_state([0, 1], Weak::new())
    }

    pub(crate) fn attach(&self, socket: &Arc<RdmaSocket>) -> Result<()> {
        let closed = self.closed.lock().unwrap();
        if *closed || !socket.state.is_ok() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        let mut members = (**self.members.load()).clone();
        members.push((socket.conn_id, Arc::downgrade(socket)));
        self.multiple.store(members.len() > 1, Ordering::Relaxed);
        self.members.store(Arc::new(members));
        Ok(())
    }

    /// Physical waiters stay path-local. Business calls keep their original
    /// logical binding until the last path is lost.
    pub(crate) fn detach(&self, path_id: u64) {
        let mut closed = self.closed.lock().unwrap();
        let current = self.members.load();
        if !current.iter().any(|(id, _)| *id == path_id) {
            return;
        }
        let mut members = (**current).clone();
        members.retain(|(id, _)| *id != path_id);
        let last = members.is_empty();
        *closed = last;
        self.multiple.store(members.len() > 1, Ordering::Relaxed);
        self.members.store(Arc::new(members));
        drop(closed);
        self.changed.notify_waiters();
        if let Some(state) = self.state.upgrade() {
            let err = Error::kind(ErrorKind::ConnectionClosed);
            state.connection_closed(path_id, &err);
            if last {
                state.connection_closed(self.conn_id, &err);
            }
        }
    }

    /// Only published or activated sockets may initiate traffic.
    pub(crate) fn select(&self) -> Option<Arc<RdmaSocket>> {
        let members = self.members.load();
        let start = match members.len() {
            0 => return None,
            1 => {
                return members[0]
                    .1
                    .upgrade()
                    .filter(|s| s.is_active() && s.state.is_ok());
            }
            n => self.cursor.fetch_add(1, Ordering::Relaxed) % n,
        };
        let paths = members[start..]
            .iter()
            .chain(&members[..start])
            .filter_map(|(_, member)| member.upgrade())
            .filter(|s| s.is_active() && s.state.is_ok());
        best_route(paths, |s| s.route_rank())
    }

    pub(crate) fn activated(&self) {
        self.changed.notify_waiters();
    }

    /// An accepted sibling may still be awaiting its first receive. Give it
    /// until the original deadline or lease expiry, whichever comes first.
    pub(crate) async fn acquire(&self, deadline: Option<Instant>) -> Result<Arc<RdmaSocket>> {
        if let Some(path) = self.select() {
            return Ok(path);
        }
        Box::pin(self.wait_for_activation(deadline)).await
    }

    async fn wait_for_activation(&self, deadline: Option<Instant>) -> Result<Arc<RdmaSocket>> {
        let deadline = deadline.ok_or_else(|| Error::kind(ErrorKind::ConnectionClosed))?;
        loop {
            // Subscribe before checking again to avoid missing a concurrent
            // activation or the final detach.
            let changed = self.changed.notified();
            if let Some(path) = self.select() {
                return Ok(path);
            }
            if self.members.load().is_empty() {
                return Err(ErrorKind::ConnectionClosed.into());
            }
            tokio::time::timeout_at(deadline.into(), changed)
                .await
                .map_err(|_| Error::kind(ErrorKind::Timeout))?;
        }
    }

    /// Identifies exactly one physical member, even after provider QPN reuse.
    pub(super) fn member(&self, accepted_id: u64) -> Option<Arc<RdmaSocket>> {
        self.members
            .load()
            .iter()
            .filter_map(|(_, path)| path.upgrade())
            .find(|path| path.accepted_id == accepted_id)
    }

    /// Best-effort notice over a surviving member. Neither side has to
    /// wait for the other side's hardware retry timer to elapse.
    pub(crate) async fn notify_retired(&self, accepted_id: u64, state: Arc<State>) {
        let Some(path) = self.select() else { return };
        let ctx = path.control_context(state, None);
        let client = Client {
            max_retries: 0,
            ..Client::default()
        };
        if let Err(err) = client.retire_path(&ctx, &accepted_id).await {
            tracing::debug!(session_id=self.conn_id, accepted_id, %err, "RDMA path retirement notice failed");
        }
    }

    /// A failed submission can choose another member. Acceptance is final.
    pub(crate) async fn respond<P: Serialize>(
        &self,
        origin: &Weak<RdmaSocket>,
        meta: &mut MsgMeta,
        payload: &P,
        state: &Arc<State>,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let mut reservations = SendReservations::default();
        loop {
            let origin = if self.multiple.load(Ordering::Relaxed) {
                None
            } else {
                origin
                    .upgrade()
                    .filter(|path| path.is_active() && path.state.is_ok())
            };
            let path = match origin {
                Some(path) => path,
                None => self.acquire(deadline).await?,
            };
            match path
                .send_on_path(
                    RdmaBinding::Session,
                    meta,
                    payload,
                    state,
                    deadline,
                    &mut reservations,
                )
                .await
            {
                Err(e)
                    if (!path.state.is_ok() || !path.is_active())
                        && matches!(
                            e.kind,
                            ErrorKind::ConnectionClosed | ErrorKind::RdmaSendFailed
                        ) =>
                {
                    // Closure is irreversible. Each retry uses a new QP,
                    // including one attached while the previous send waited.
                    if deadline.is_some_and(|d| d <= Instant::now()) {
                        return Err(ErrorKind::Timeout.into());
                    }
                }
                result => return result,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_idle_path_stops_further_weak_upgrades() {
        let busy = Arc::new(1u64);
        let idle = Arc::new(0);
        let other = Arc::new(0);
        let members = [
            Weak::new(),
            Arc::downgrade(&busy),
            Arc::downgrade(&idle),
            Arc::downgrade(&other),
        ];
        let mut visited = 0;
        let paths = members.iter().filter_map(|member| {
            visited += 1;
            member.upgrade()
        });
        let chosen = best_route(paths, |load| (0, 0, 0, **load)).unwrap();
        assert!(Arc::ptr_eq(&chosen, &idle));
        assert_eq!(visited, 3);
    }

    #[test]
    fn busy_paths_keep_rank_priority_and_first_equal_in_rotated_order() {
        let ranks = [
            (1, 0, 0, 0),
            (0, 1, 0, 0),
            (0, 0, 3, 0),
            (0, 0, 2, 1),
            (0, 0, 2, 2),
            (0, 0, 2, 1),
        ];
        for start in 0..ranks.len() {
            let paths = (start..ranks.len()).chain(0..start);
            let expected = paths.clone().min_by_key(|&i| ranks[i]);
            assert_eq!(best_route(paths, |&i| ranks[i]), expected);
        }
        assert_eq!(best_route(std::iter::empty::<usize>(), |&i| ranks[i]), None);
    }
}
