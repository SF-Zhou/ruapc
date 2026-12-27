//! Deadline-aware admission before a transport accepts a message.

use std::{
    future::Future,
    time::{Duration, Instant},
};

use tokio::sync::mpsc;

use crate::{Error, ErrorKind, MsgMeta, Result, Waiter};

/// A nonblocking submission either commits the entire group or leaves it
/// to normal admission without spending a retry.
#[cfg(all(feature = "rdma", target_os = "linux"))]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TrySubmit {
    Accepted,
    Deferred,
}

/// Submission ends at transport acceptance. Once accepted, even a lost
/// acknowledgement belongs to the waiter and cannot restart this operation.
pub(crate) type SubmitResult<T> = std::result::Result<T, SubmitError>;

#[derive(Clone, Debug)]
pub(crate) enum SubmitError {
    /// A pre-acceptance error subject to the client's transport retry policy.
    Unaccepted(Error),
    /// A stalled member yielded to a healthy sibling. Keep the original budget.
    #[cfg(feature = "rdma")]
    Yielded,
    /// This connection closed, drained or rejected a post before acceptance.
    PathLost(Error),
    /// Local admission, encoding or an operation whose effects cannot be replayed.
    Terminal(Error),
}

impl SubmitError {
    pub(crate) fn closed() -> Self {
        Self::PathLost(ErrorKind::ConnectionClosed.into())
    }

    pub(crate) fn into_error(self) -> Error {
        match self {
            #[cfg(feature = "rdma")]
            Self::Yielded => ErrorKind::ConnectionClosed.into(),
            Self::Unaccepted(e) | Self::PathLost(e) | Self::Terminal(e) => e,
        }
    }

    #[cfg(feature = "rdma")]
    pub(crate) fn can_move(&self) -> bool {
        matches!(self, Self::Yielded | Self::PathLost(_))
    }
}

// Only a failure site with evidence of non-acceptance can authorize a retry.
impl<E: Into<Error>> From<E> for SubmitError {
    fn from(error: E) -> Self {
        Self::Terminal(error.into())
    }
}

/// The local waiter and absolute budget of an outgoing request. Responses
/// carry the peer's message ID and must never consult our waiter table.
pub(crate) struct SendRequest<'a> {
    waiter: &'a Waiter,
    conn_id: u64,
    request: Option<(u64, Instant)>,
}

impl<'a> SendRequest<'a> {
    /// An unposted RDMA request is already bound. In particular a daemon
    /// completion slot may be past the phase in which it can be bound.
    #[cfg(feature = "rdma")]
    pub(crate) fn resume(waiter: &'a Waiter, conn_id: u64, msgid: u64) -> Option<Self> {
        let deadline = waiter.deadline_on_connection(msgid, conn_id)?;
        (deadline > Instant::now()).then_some(Self {
            waiter,
            conn_id,
            request: Some((msgid, deadline)),
        })
    }

    pub(crate) fn bind(meta: &mut MsgMeta, waiter: &'a Waiter, conn_id: u64) -> Result<Self> {
        let request = if meta.is_req() {
            // Bind before checking closure so teardown cannot miss the waiter.
            let deadline = waiter
                .bind_connection_deadline(meta.msgid, conn_id)
                .ok_or_else(|| Error::kind(ErrorKind::Timeout))?;
            // The binding lookup just established liveness. Prepare the wire
            // budget here instead of looking up the same entry again.
            meta.timeout_ms = Self::wire_timeout_ms(Self::remaining_until(deadline)?);
            Some((meta.msgid, deadline))
        } else {
            None
        };
        Ok(Self {
            waiter,
            conn_id,
            request,
        })
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.request.map(|(_, deadline)| deadline)
    }

    /// Check the clock even when the periodic waiter sweep has not run yet.
    pub(crate) fn check(&self) -> Result<()> {
        self.remaining().map(|_| ())
    }

    /// Requests use the live waiter's deadline; a response inherits its
    /// server context's deadline without looking up a local waiter.
    #[cfg(feature = "rdma")]
    pub(crate) fn check_before_send(&self, deadline: Option<Instant>) -> Result<()> {
        if self.remaining()?.is_none()
            && let Some(by) = deadline
        {
            Self::remaining_until(by)?;
        }
        Ok(())
    }

    /// Account for queue admission time before encoding the wire metadata.
    pub(crate) fn refresh(&self, meta: &mut MsgMeta) -> Result<()> {
        if let Some(remaining) = self.remaining()? {
            meta.timeout_ms = Self::wire_timeout_ms(remaining);
        }
        Ok(())
    }

    fn remaining(&self) -> Result<Option<Duration>> {
        let Some((msgid, deadline)) = self.request else {
            return Ok(None);
        };
        if self.waiter.deadline_on_connection(msgid, self.conn_id) != Some(deadline) {
            return Err(ErrorKind::Timeout.into());
        }
        Self::remaining_until(deadline).map(Some)
    }

    fn remaining_until(deadline: Instant) -> Result<Duration> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(remaining)
    }

    fn wire_timeout_ms(remaining: Duration) -> u32 {
        u32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(u32::MAX)
    }
}

/// Reserve capacity without accepting the message. Only a full queue creates
/// a timer; callers recheck connection/request state before synchronous commit.
pub(crate) async fn reserve_send<T, F: Future<Output = SubmitError>>(
    sender: &mpsc::Sender<T>,
    deadline: Option<Instant>,
    closed: impl FnOnce() -> F,
) -> SubmitResult<mpsc::Permit<'_, T>> {
    if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
        return Err(ErrorKind::Timeout.into());
    }
    match sender.try_reserve() {
        Ok(permit) => Ok(permit),
        Err(mpsc::error::TrySendError::Closed(())) => Err(SubmitError::closed()),
        Err(mpsc::error::TrySendError::Full(())) => {
            // Keep timer and notification state out of every send's future.
            // This concrete future uses static dispatch and allocates only
            // when the bounded queue is full.
            Box::pin(wait_for_slot(sender, deadline, closed())).await
        }
    }
}

#[cold]
pub(super) async fn wait_for_slot<T>(
    sender: &mpsc::Sender<T>,
    deadline: Option<Instant>,
    closed: impl Future<Output = SubmitError>,
) -> SubmitResult<mpsc::Permit<'_, T>> {
    tokio::select! {
        biased;
        () = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => std::future::pending().await,
            }
        } => Err(ErrorKind::Timeout.into()),
        failure = closed => Err(failure),
        permit = sender.reserve() => permit.map_err(|_| SubmitError::closed()),
    }
}

#[cfg(test)]
mod tests {
    use std::{future::pending, time::Duration};

    use super::*;

    #[tokio::test]
    async fn expired_deadline_rejects_an_available_slot() {
        let (sender, mut receiver) = mpsc::channel::<()>(1);
        let error = reserve_send(&sender, Some(Instant::now()), pending)
            .await
            .unwrap_err();
        assert_eq!(error.into_error().kind, ErrorKind::Timeout);
        assert_eq!(sender.capacity(), 1);
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_full_queue_times_out_without_consuming_capacity() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.send(1).await.unwrap();
        let deadline = Instant::now() + Duration::from_millis(20);
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            reserve_send(&sender, Some(deadline), pending),
        )
        .await
        .expect("queue admission must observe its deadline")
        .unwrap_err();
        assert_eq!(error.into_error().kind, ErrorKind::Timeout);
        assert_eq!(receiver.recv().await, Some(1));
        assert!(receiver.try_recv().is_err());
        assert_eq!(sender.capacity(), 1);
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn yielding_while_queued_takes_precedence_over_new_capacity() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.try_send(()).unwrap();
        let stalled = tokio_util::sync::CancellationToken::new();
        let reservation = reserve_send(&sender, None, || async {
            stalled.cancelled().await;
            SubmitError::Yielded
        });
        tokio::pin!(reservation);
        assert!(futures_util::poll!(reservation.as_mut()).is_pending());

        stalled.cancel();
        receiver.try_recv().unwrap();
        assert!(matches!(reservation.await, Err(SubmitError::Yielded)));
        assert_eq!(sender.capacity(), 1);
    }

    #[tokio::test]
    async fn expiry_is_terminal_when_closure_and_capacity_are_also_ready() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.try_send(()).unwrap();
        let closed = tokio_util::sync::CancellationToken::new();
        let deadline = Instant::now() + Duration::from_millis(20);
        let reservation = reserve_send(&sender, Some(deadline), || async {
            closed.cancelled().await;
            SubmitError::closed()
        });
        tokio::pin!(reservation);
        assert!(futures_util::poll!(reservation.as_mut()).is_pending());

        tokio::time::sleep_until((deadline + Duration::from_millis(1)).into()).await;
        closed.cancel();
        receiver.try_recv().unwrap();
        assert_eq!(
            reservation.await.unwrap_err().into_error().kind,
            ErrorKind::Timeout
        );
        assert_eq!(sender.capacity(), 1);
    }
}
