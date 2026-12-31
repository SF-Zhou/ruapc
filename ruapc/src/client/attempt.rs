//! Machinery for one pre-wire request attempt: socket acquisition,
//! failure classification, retry accounting, and time-budget arithmetic.
//! Only transient failures before transport acceptance may be retried.

use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use crate::{
    Context,
    core::ContextEndpoint,
    error::{Error, ErrorKind},
    sockets::{AcquireOptions, Acquired, SubmitError},
};
#[cfg(feature = "rdma")]
use crate::{Socket, rdma::SendReservations};

pub(super) struct AttemptOptions<'a> {
    pub(super) connect_deadline: std::time::Instant,
    pub(super) reroute_deadline: Option<Instant>,
    pub(super) remaining_acquire_attempts: u64,
    pub(super) avoided_remote_nics: Option<&'a HashSet<String>>,
    #[cfg(feature = "rdma")]
    pub(super) bandwidth: &'a mut AttemptBandwidth,
}

#[cfg(feature = "rdma")]
#[derive(Default)]
pub(super) struct AttemptBandwidth {
    pub(super) attachment: SendReservations,
    pub(super) payload: SendReservations,
}

/// How a failed attempt may be answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AttemptDisposition {
    /// Transient connection trouble before transport acceptance.
    Retryable,
    /// A live QP yielded this submission to another member of its session.
    #[cfg(feature = "rdma")]
    Reroute(Instant),
    /// Retrying cannot help (e.g. the request deadline expired).
    Terminal,
}

#[derive(Clone)]
pub(crate) struct AttemptFailure {
    pub(super) disposition: AttemptDisposition,
    pub(super) error: Error,
    /// Remote RDMA NIC of the connection the attempt failed on, if any;
    /// steers the retry's placement away from it.
    pub(super) failed_remote_nic: Option<String>,
}

impl AttemptFailure {
    pub(crate) fn submission(
        failure: SubmitError,
        remote_nic: Option<&str>,
        #[cfg(feature = "rdma")] deadline: Instant,
    ) -> Self {
        match failure {
            #[cfg(feature = "rdma")]
            SubmitError::Yielded => Self {
                disposition: AttemptDisposition::Reroute(deadline),
                error: ErrorKind::ConnectionClosed.into(),
                failed_remote_nic: None,
            },
            SubmitError::PathLost(error) => Self {
                disposition: AttemptDisposition::Retryable,
                error,
                failed_remote_nic: remote_nic.map(str::to_owned),
            },
            SubmitError::Unaccepted(error) => Self::send(error, remote_nic.map(str::to_owned)),
            SubmitError::Terminal(error) => error.into(),
        }
    }

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) fn reroute_deadline(&self) -> Option<Instant> {
        match self.disposition {
            AttemptDisposition::Reroute(deadline) => Some(deadline),
            _ => None,
        }
    }

    pub(super) fn deadline() -> Self {
        Self {
            disposition: AttemptDisposition::Terminal,
            error: Error::new(ErrorKind::Timeout, "request deadline expired".into()),
            failed_remote_nic: None,
        }
    }

    pub(super) fn acquire_deadline() -> Self {
        Self {
            disposition: AttemptDisposition::Retryable,
            error: Error::new(
                ErrorKind::Timeout,
                "connection attempt deadline expired".into(),
            ),
            failed_remote_nic: None,
        }
    }

    pub(super) fn acquire(error: Error) -> Self {
        Self {
            disposition: if is_connection_failure(&error) {
                AttemptDisposition::Retryable
            } else {
                AttemptDisposition::Terminal
            },
            error,
            failed_remote_nic: None,
        }
    }

    /// A `send` failure on an established connection. Connection-level
    /// errors are retryable (the request never reached the wire);
    /// anything else is terminal.
    pub(super) fn send(error: Error, failed_remote_nic: Option<String>) -> Self {
        Self {
            disposition: if is_connection_failure(&error) {
                AttemptDisposition::Retryable
            } else {
                AttemptDisposition::Terminal
            },
            error,
            failed_remote_nic,
        }
    }
}

impl From<Error> for AttemptFailure {
    fn from(error: Error) -> Self {
        Self {
            disposition: AttemptDisposition::Terminal,
            error,
            failed_remote_nic: None,
        }
    }
}

/// Retry accounting for one logical endpoint's pre-acceptance failures.
pub(super) struct AttemptCycle {
    /// Remote RDMA NICs to steer away from, learned from send failures.
    avoided_remote_nics: HashSet<String>,
    pub(super) reroute_deadline: Option<Instant>,
    attempt: u64,
    max_attempts: u64,
}

impl AttemptCycle {
    pub(super) fn new(max_attempts: u64) -> Self {
        Self {
            avoided_remote_nics: HashSet::new(),
            reroute_deadline: None,
            attempt: 0,
            max_attempts,
        }
    }

    /// Index of the attempt currently running (0-based).
    pub(super) fn attempt_index(&self) -> u64 {
        self.attempt
    }

    pub(super) fn remaining_attempts(&self) -> u64 {
        self.max_attempts - self.attempt
    }

    pub(super) fn avoided_remote_nics(&self) -> Option<&HashSet<String>> {
        (!self.avoided_remote_nics.is_empty()).then_some(&self.avoided_remote_nics)
    }

    /// Records a failed attempt and advances only when a retry is allowed.
    pub(super) fn note_failure(&mut self, failure: &AttemptFailure) -> bool {
        #[cfg(feature = "rdma")]
        if let AttemptDisposition::Reroute(deadline) = failure.disposition {
            // A prior failure may have excluded the only healthy sibling.
            self.avoided_remote_nics.clear();
            self.reroute_deadline = Some(deadline);
        }
        if let Some(remote) = &failure.failed_remote_nic {
            self.avoided_remote_nics.insert(remote.clone());
        }
        if failure.disposition == AttemptDisposition::Terminal
            || self.attempt + 1 >= self.max_attempts
        {
            return false;
        }
        self.attempt += 1;
        true
    }
}

/// Reuses a connected socket, or asks the pool to acquire a connection for
/// the complete endpoint. Address selection belongs to the connection pool.
pub(super) async fn acquire_for_attempt(
    ctx: &Context,
    connect_deadline: std::time::Instant,
    remaining_acquire_attempts: u64,
    avoided_remote_nics: Option<&HashSet<String>>,
    #[cfg(feature = "rdma")] read_charge: u64,
    #[cfg(feature = "rdma")] rdma_qos: Option<crate::RdmaQos>,
) -> std::result::Result<Acquired, AttemptFailure> {
    let state = &ctx.state;
    let endpoint = match &ctx.endpoint {
        ContextEndpoint::Connected(socket) => return Ok(socket.clone().into()),
        #[cfg(feature = "rdma")]
        ContextEndpoint::RdmaControl(path) => return Ok(Socket::RDMA(path.clone()).into()),
        #[cfg(feature = "rdma")]
        ContextEndpoint::RdmaSession(ingress) => {
            let activity = ingress
                .session
                .try_use()
                .ok_or_else(|| AttemptFailure::acquire(ErrorKind::ConnectionClosed.into()))?;
            let path = ingress
                .session
                .acquire_for_read(Some(connect_deadline), read_charge)
                .await
                .map_err(AttemptFailure::acquire)?;
            return Ok(Acquired {
                socket: Socket::RDMA(path),
                activity,
            });
        }
        ContextEndpoint::Endpoint(endpoint) => endpoint,
        #[cfg(target_os = "linux")]
        ContextEndpoint::ManagedCallback(_) => {
            return Err(Error::from(ErrorKind::NotConnected).into());
        }
        ContextEndpoint::Invalid => {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "client context without endpoint".into(),
            )
            .into());
        }
    };
    let mut options = AcquireOptions {
        avoided_remote_nics,
        #[cfg(feature = "rdma")]
        read_charge,
        #[cfg(feature = "rdma")]
        rdma_qos,
        deadline: None,
    };
    if let Some(result) = state.socket_pool.try_acquire(endpoint, options) {
        return result.map_err(AttemptFailure::acquire);
    }
    if let Some(acquire_deadline) = split_connection_deadline(
        std::time::Instant::now(),
        connect_deadline,
        remaining_acquire_attempts,
    ) {
        options.deadline = Some(acquire_deadline);
        match tokio::time::timeout_at(
            tokio::time::Instant::from_std(acquire_deadline),
            state
                .socket_pool
                .acquire_with_options(endpoint, options, state),
        )
        .await
        {
            Err(_elapsed) => Err(AttemptFailure::acquire_deadline()),
            Ok(Ok(socket)) => Ok(socket),
            Ok(Err(error)) if matches!(error.kind, ErrorKind::Timeout) => {
                Err(AttemptFailure::acquire_deadline())
            }
            Ok(Err(error)) => Err(AttemptFailure::acquire(error)),
        }
    } else {
        // No time left to connect: an existing connection can still serve
        // this attempt without consuming a fresh connection budget.
        state
            .socket_pool
            .acquire_existing(endpoint, options)
            .ok_or_else(AttemptFailure::acquire_deadline)?
            .map_err(AttemptFailure::acquire)
    }
}

/// `now + budget`, additionally capped by the parent context's deadline
/// (nested RPCs inherit the caller's remaining time).
pub(super) fn capped_deadline(
    now: std::time::Instant,
    budget: Duration,
    parent: Option<std::time::Instant>,
) -> std::time::Instant {
    let deadline = now + budget;
    parent.map_or(deadline, |parent| deadline.min(parent))
}

/// Splits the remaining connect budget evenly across the remaining
/// attempts, so one slow acquisition cannot consume every retry. `None` when
/// no usable slice is left.
fn split_connection_deadline(
    now: std::time::Instant,
    deadline: std::time::Instant,
    remaining_attempts: u64,
) -> Option<std::time::Instant> {
    let remaining = deadline.saturating_duration_since(now);
    if remaining.is_zero() {
        return None;
    }
    let attempts = u32::try_from(remaining_attempts.max(1)).unwrap_or(u32::MAX);
    let slice = remaining / attempts;
    (!slice.is_zero()).then_some(now + slice)
}

/// The effective response budget as it travels on the wire (rounded up to
/// whole milliseconds so a nonzero budget never becomes zero).
pub(crate) fn wire_timeout_ms(timeout: Duration) -> u32 {
    let millis = timeout.as_nanos().div_ceil(1_000_000);
    u32::try_from(millis).unwrap_or(u32::MAX)
}

/// Connection-level errors eligible for pre-acceptance retries.
/// Classification alone does not make a failure after send safe to retry.
pub(super) fn is_connection_failure(err: &Error) -> bool {
    let common = matches!(
        err.kind,
        ErrorKind::TcpConnectFailed
            | ErrorKind::TcpSendMsgFailed
            | ErrorKind::TcpRecvMsgFailed
            | ErrorKind::WebSocketConnectFailed
            | ErrorKind::WebSocketSendFailed
            | ErrorKind::WebSocketRecvFailed
            | ErrorKind::WebSocketClosed
            | ErrorKind::HttpWaitRspFailed
            | ErrorKind::HttpSendReqFailed
            | ErrorKind::ConnectionClosed
            | ErrorKind::RdmaSessionGone
            | ErrorKind::RdmaSendFailed
            | ErrorKind::RdmaRecvFailed
            | ErrorKind::RdmaReadTimeout
    );
    #[cfg(feature = "rdma")]
    if matches!(err.kind, ErrorKind::RdmaError(_)) {
        return true;
    }
    common
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_deadlines_use_their_own_budget_domain() {
        let now = std::time::Instant::now();
        let connect_deadline = now + Duration::from_secs(6);
        let parent_deadline = now + Duration::from_secs(4);

        assert_eq!(
            capped_deadline(now, Duration::from_secs(6), None),
            connect_deadline
        );
        assert_eq!(
            capped_deadline(now, Duration::from_secs(6), Some(parent_deadline)),
            parent_deadline
        );

        assert_eq!(
            split_connection_deadline(now, connect_deadline, 1),
            Some(connect_deadline)
        );
        assert_eq!(
            split_connection_deadline(now, connect_deadline, 3),
            Some(now + Duration::from_secs(2))
        );
        assert_eq!(
            split_connection_deadline(now, now + Duration::from_nanos(1), u64::from(u32::MAX),),
            None
        );
    }

    #[test]
    fn wire_budgets_round_up_and_saturate() {
        assert_eq!(wire_timeout_ms(Duration::ZERO), 0);
        assert_eq!(wire_timeout_ms(Duration::from_nanos(1)), 1);
        assert_eq!(wire_timeout_ms(Duration::from_micros(999)), 1);
        assert_eq!(wire_timeout_ms(Duration::from_millis(1)), 1);
        assert_eq!(wire_timeout_ms(Duration::from_micros(1001)), 2);
        assert_eq!(wire_timeout_ms(Duration::MAX), u32::MAX);
    }

    #[test]
    fn unknown_errors_are_not_connection_failures() {
        assert!(!is_connection_failure(&Error::new(
            ErrorKind::Unknown("other".into()),
            "unclassified".into(),
        )));
        assert!(is_connection_failure(&Error::kind(
            ErrorKind::TcpConnectFailed
        )));
    }

    #[test]
    fn session_loss_allows_retry_only_before_acceptance() {
        let error = Error::kind(ErrorKind::RdmaSessionGone);
        let acquire = AttemptFailure::acquire(error.clone());
        assert_eq!(acquire.disposition, AttemptDisposition::Retryable);
        let response = AttemptFailure::from(error);
        assert_eq!(response.disposition, AttemptDisposition::Terminal);
    }

    #[test]
    fn invalid_acquire_and_send_errors_are_terminal() {
        let failure = AttemptFailure::acquire(Error::kind(ErrorKind::InvalidArgument));
        assert_eq!(failure.disposition, AttemptDisposition::Terminal);
        let failure = AttemptFailure::send(Error::kind(ErrorKind::InvalidArgument), None);
        assert_eq!(failure.disposition, AttemptDisposition::Terminal);
        let mut cycle = AttemptCycle::new(3);
        assert!(!cycle.note_failure(&failure));
    }

    #[test]
    fn attempt_cycle_stops_at_the_attempt_budget() {
        let failure = AttemptFailure::acquire(Error::kind(ErrorKind::TcpConnectFailed));
        let mut cycle = AttemptCycle::new(2);
        assert_eq!(cycle.remaining_attempts(), 2);
        assert!(cycle.note_failure(&failure));
        assert_eq!(cycle.attempt_index(), 1);
        assert_eq!(cycle.remaining_attempts(), 1);
        assert!(!cycle.note_failure(&failure));

        let mut no_retries = AttemptCycle::new(1);
        assert!(!no_retries.note_failure(&failure));
    }

    #[test]
    fn attempt_cycle_preserves_failed_remote_nics_across_retries() {
        let mut cycle = AttemptCycle::new(4);
        assert!(cycle.avoided_remote_nics().is_none());
        for nic in ["mlx5_1", "mlx5_2", "mlx5_1"] {
            let failure =
                AttemptFailure::send(Error::kind(ErrorKind::RdmaSendFailed), Some(nic.into()));
            assert!(cycle.note_failure(&failure));
        }
        let avoided = cycle.avoided_remote_nics().unwrap();
        assert_eq!(avoided.len(), 2);
        assert!(avoided.contains("mlx5_1"));
        assert!(avoided.contains("mlx5_2"));
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn identical_public_errors_retain_distinct_submission_evidence() {
        let deadline = Instant::now() + Duration::from_secs(1);
        let nic = Some("mlx5_0");
        let failure = AttemptFailure::submission(SubmitError::Yielded, nic, deadline);
        assert_eq!(failure.disposition, AttemptDisposition::Reroute(deadline));
        assert!(failure.failed_remote_nic.is_none());
        let terminal = SubmitError::Terminal(ErrorKind::ConnectionClosed.into());
        let failure = AttemptFailure::submission(terminal, nic, deadline);
        assert_eq!(failure.disposition, AttemptDisposition::Terminal);
        assert!(failure.failed_remote_nic.is_none());
        let failure = AttemptFailure::submission(SubmitError::closed(), nic, deadline);
        assert_eq!(failure.disposition, AttemptDisposition::Retryable);
        assert_eq!(failure.failed_remote_nic.as_deref(), nic);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn a_stall_reopens_sibling_routes_without_extending_the_retry_budget() {
        let mut cycle = AttemptCycle::new(3);
        let failure = AttemptFailure::send(ErrorKind::RdmaSendFailed.into(), Some("mlx5_0".into()));
        assert!(cycle.note_failure(&failure));
        let deadline = Instant::now() + Duration::from_secs(1);
        let stall = AttemptFailure {
            disposition: AttemptDisposition::Reroute(deadline),
            error: ErrorKind::ConnectionClosed.into(),
            failed_remote_nic: None,
        };
        assert!(cycle.note_failure(&stall));
        assert_eq!(cycle.reroute_deadline, Some(deadline));
        assert!(cycle.avoided_remote_nics().is_none());
        assert!(!cycle.note_failure(&stall));
    }
}
