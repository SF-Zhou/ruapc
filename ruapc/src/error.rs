use ruapc_memory::{MemoryError, MemoryErrorKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::Buffer;

/// Request, serialization, and transport failure categories.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Request or response timeout.
    Timeout,
    /// Invalid argument or parameter provided.
    InvalidArgument,
    /// Operation requires a connected socket (e.g. `remote_read` /
    /// `remote_write` called outside a server-side handler context).
    NotConnected,
    /// Local buffer capacity is too small for the requested transfer.
    BufferTooSmall,
    /// Destination buffers are unavailable, for example while an in-flight
    /// RDMA READ owns the write target.
    BuffersInUse,
    /// The request carries no memory regions for the attempted operation
    /// (client did not attach buffers via `with_read_buffers` /
    /// `with_write_buffers`).
    MissingBufferInfo,
    /// A `CopyOp` batch failed validation: out of bounds, arithmetic
    /// overflow, overlapping destination ranges, or too many ops/regions.
    InvalidCopyOp,
    /// An RDMA READ could not meet the `rdma.remote_memory.read_timeout` budget.
    /// If posted work is outstanding when the watchdog expires, the poller
    /// requests a QP transition to ERR. Admission expiry alone leaves the QP
    /// open. Posted memory stays held until all completions arrive or QP
    /// destruction succeeds.
    RdmaReadTimeout,
    /// The port's bandwidth limiter could not admit an RDMA transfer
    /// within `rdma.remote_memory.bandwidth_limit_max_wait`.
    RdmaRateLimited,
    /// Failed to serialize data.
    SerializeFailed,
    /// Failed to deserialize data.
    DeserializeFailed,
    /// JSON serialization/deserialization error.
    SerdeJsonError,
    /// Failed to establish TCP connection.
    TcpConnectFailed,
    /// Failed to bind TCP socket.
    TcpBindFailed,
    /// Failed to send message over TCP.
    TcpSendMsgFailed,
    /// Failed to receive message over TCP.
    TcpRecvMsgFailed,
    /// Failed to parse a wire message.
    ParseMsgFailed,
    /// Failed to establish WebSocket connection.
    WebSocketConnectFailed,
    /// Failed to accept WebSocket connection.
    WebSocketAcceptFailed,
    /// Failed to send message over WebSocket.
    WebSocketSendFailed,
    /// Failed to receive message over WebSocket.
    WebSocketRecvFailed,
    /// WebSocket connection closed.
    WebSocketClosed,
    /// Failed to wait for HTTP response.
    HttpWaitRspFailed,
    /// Failed to build HTTP request.
    HttpBuildReqFailed,
    /// Failed to send HTTP request.
    HttpSendReqFailed,
    /// Failed to upgrade HTTP connection.
    HttpUpgradeFailed,
    /// The connection was closed while requests were still in flight.
    ConnectionClosed,
    /// A capacity limit was reached. A refused SDK connection can be
    /// retried after backoff. An RPC may already have executed if the
    /// server or manager could not enqueue its reply. This error alone does not
    /// authorize replay.
    Overloaded,
    /// Server middleware, request decoding or the service handler panicked.
    HandlerPanic,
    /// Failed to send message over RDMA.
    RdmaSendFailed,
    /// Failed to receive message over RDMA.
    RdmaRecvFailed,
    /// RDMA-specific error (only available with "rdma" feature).
    #[cfg(feature = "rdma")]
    RdmaError(ruapc_rdma::ErrorKind),
    /// RDMA provider error relayed to a client without local verbs.
    #[cfg(not(feature = "rdma"))]
    RdmaError(String),
    /// The RDMA acceptor no longer recognizes the session token in a join.
    /// This concerns connection setup and never authorizes replay of an RPC.
    RdmaSessionGone,
    /// The request lacks valid credentials.
    Unauthenticated,
    /// The caller lacks permission to perform the requested operation.
    PermissionDenied,
    /// Unknown or unclassified error with a custom message.
    #[serde(untagged)]
    Unknown(String),
}

/// RPC failure category and diagnostic message, which may be empty.
///
/// # Examples
///
/// ```
/// use ruapc::{Error, ErrorKind};
///
/// let error = Error::new(ErrorKind::Timeout, "request timed out after 5s".to_string());
/// assert_eq!(error.kind, ErrorKind::Timeout);
/// ```
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct Error {
    /// The category of error that occurred.
    pub kind: ErrorKind,
    /// Additional error message providing context.
    pub msg: String,
}

impl Error {
    /// Creates a new error with the specified kind and message.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruapc::{Error, ErrorKind};
    ///
    /// let error = Error::new(ErrorKind::Timeout, "operation timed out".to_string());
    /// ```
    #[must_use]
    pub fn new(kind: ErrorKind, msg: String) -> Self {
        Self { kind, msg }
    }

    /// Creates a new error with the specified kind and an empty message.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruapc::{Error, ErrorKind};
    ///
    /// let error = Error::kind(ErrorKind::Timeout);
    /// assert_eq!(error.msg, "");
    /// ```
    #[must_use]
    pub fn kind(kind: ErrorKind) -> Self {
        Self {
            kind,
            msg: String::default(),
        }
    }

    /// Keep a reply submission failure small enough to travel inline even
    /// when a serializer or provider supplied a large diagnostic string.
    #[cfg(any(feature = "rdma", target_os = "linux"))]
    pub(crate) fn for_failed_reply(&self) -> Self {
        let bounded = |s: &str| s[..s.floor_char_boundary(256)].to_owned();
        let kind = match &self.kind {
            ErrorKind::Unknown(s) => ErrorKind::Unknown(bounded(s)),
            #[cfg(feature = "rdma")]
            ErrorKind::RdmaError(ruapc_rdma::ErrorKind::Unknown(s)) => {
                ErrorKind::RdmaError(ruapc_rdma::ErrorKind::Unknown(bounded(s)))
            }
            #[cfg(not(feature = "rdma"))]
            ErrorKind::RdmaError(s) => ErrorKind::RdmaError(bounded(s)),
            kind => kind.clone(),
        };
        Self::new(kind, bounded(&self.msg))
    }
}

impl std::error::Error for Error {}

impl From<MemoryError> for Error {
    fn from(value: MemoryError) -> Self {
        let kind = match value.kind {
            MemoryErrorKind::InvalidCopyOp => ErrorKind::InvalidCopyOp,
            MemoryErrorKind::InvalidArgument => ErrorKind::InvalidArgument,
        };
        Self::new(kind, value.msg)
    }
}

impl From<ErrorKind> for Error {
    fn from(kind: ErrorKind) -> Self {
        Self::kind(kind)
    }
}

#[cfg(feature = "rdma")]
impl From<ruapc_rdma::Error> for Error {
    fn from(value: ruapc_rdma::Error) -> Self {
        Self::new(ErrorKind::RdmaError(value.kind), value.msg)
    }
}

impl From<std::num::TryFromIntError> for Error {
    fn from(value: std::num::TryFromIntError) -> Self {
        Self {
            kind: ErrorKind::InvalidArgument,
            msg: value.to_string(),
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Self {
            kind: ErrorKind::SerdeJsonError,
            msg: value.to_string(),
        }
    }
}

impl From<rmp_serde::encode::Error> for Error {
    fn from(value: rmp_serde::encode::Error) -> Self {
        Self {
            kind: ErrorKind::SerializeFailed,
            msg: value.to_string(),
        }
    }
}

impl From<rmp_serde::decode::Error> for Error {
    fn from(value: rmp_serde::decode::Error) -> Self {
        Self {
            kind: ErrorKind::DeserializeFailed,
            msg: value.to_string(),
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self {
            kind: ErrorKind::Unknown(value.kind().to_string()),
            msg: value.to_string(),
        }
    }
}

impl From<ruapc_wire::CodecError> for Error {
    fn from(error: ruapc_wire::CodecError) -> Self {
        use ruapc_wire::CodecErrorKind;

        let kind = match error.kind {
            CodecErrorKind::InvalidArgument => ErrorKind::InvalidArgument,
            CodecErrorKind::SerializeFailed => ErrorKind::SerializeFailed,
            CodecErrorKind::DeserializeFailed => ErrorKind::DeserializeFailed,
            CodecErrorKind::Json => ErrorKind::SerdeJsonError,
            CodecErrorKind::InvalidFrame => ErrorKind::ParseMsgFailed,
        };
        Self {
            kind,
            msg: error.msg,
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.msg.is_empty() {
            write!(f, "{:?}", self.kind)
        } else {
            write!(f, "{:?}: {}", self.kind, self.msg)
        }
    }
}

/// Error from [`Context::remote_read`](crate::Context::remote_read).
///
/// The error returns the local destinations when ownership is recoverable.
/// `None` means a reader or DMA may still own them, or the pool may have
/// recycled them. Posted destinations stay owned until completion or
/// successful QP destruction.
///
/// Recovered buffers permit reuse but do not certify successful transfer
/// contents. Their bytes remain readable and are not cleared; failed reads
/// may contain data read after source reuse. See
/// [`Context::remote_read`](crate::Context::remote_read) for source validation.
///
/// Converting into [`Error`] (e.g. via the `?` operator) drops any
/// recovered buffers back to the pool.
pub struct RemoteIoError {
    /// The underlying error.
    pub error: Error,
    buffers: Option<Vec<Buffer>>,
}

impl RemoteIoError {
    /// Creates a new remote I/O error, optionally carrying the local
    /// buffers.
    #[must_use]
    pub(crate) fn new(error: Error, buffers: Option<Vec<Buffer>>) -> Self {
        Self { error, buffers }
    }

    /// Returns the recovered local buffers, if any.
    #[must_use]
    pub fn recovered_buffers(&self) -> Option<&[Buffer]> {
        self.buffers.as_deref()
    }

    /// Takes the recovered local buffers, if any.
    pub fn take_recovered_buffers(&mut self) -> Option<Vec<Buffer>> {
        self.buffers.take()
    }

    /// Decomposes into the underlying error and the recovered buffers.
    #[must_use]
    pub fn into_parts(self) -> (Error, Option<Vec<Buffer>>) {
        (self.error, self.buffers)
    }
}

impl From<RemoteIoError> for Error {
    fn from(value: RemoteIoError) -> Self {
        value.error
    }
}

impl From<Error> for RemoteIoError {
    fn from(error: Error) -> Self {
        Self {
            error,
            buffers: None,
        }
    }
}

impl std::fmt::Debug for RemoteIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteIoError")
            .field("error", &self.error)
            .field("buffers_recovered", &self.buffers.is_some())
            .finish()
    }
}

impl std::fmt::Display for RemoteIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, f)
    }
}

impl std::error::Error for RemoteIoError {}

/// Result type alias using [`Error`] as the error type.
///
/// This is a convenience type alias used throughout the RuaPC library.
///
/// # Examples
///
/// ```
/// use ruapc::{Result, Error, ErrorKind};
///
/// fn example_function() -> Result<String> {
///     Ok("success".to_string())
/// }
/// ```
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_wire_representation_is_stable() {
        let error = Error::new(ErrorKind::Timeout, "expired".into());
        let json = serde_json::json!({"kind": "Timeout", "msg": "expired"});
        let message_pack: &[u8] = b"\x82\xa4kind\xa7Timeout\xa3msg\xa7expired";

        assert_eq!(serde_json::to_value(&error).unwrap(), json);
        assert_eq!(serde_json::from_value::<Error>(json).unwrap(), error);
        assert_eq!(rmp_serde::to_vec_named(&error).unwrap(), message_pack);
        assert_eq!(rmp_serde::from_slice::<Error>(message_pack).unwrap(), error);
    }

    #[test]
    fn unknown_error_names_round_trip_without_a_new_tag() {
        let error = Error::new(ErrorKind::Unknown("NewError".into()), "future".into());
        let json = serde_json::json!({"kind": "NewError", "msg": "future"});
        let message_pack: &[u8] = b"\x82\xa4kind\xa8NewError\xa3msg\xa6future";

        assert_eq!(
            serde_json::from_value::<Error>(json.clone()).unwrap(),
            error
        );
        assert_eq!(serde_json::to_value(&error).unwrap(), json);
        assert_eq!(rmp_serde::from_slice::<Error>(message_pack).unwrap(), error);
        assert_eq!(rmp_serde::to_vec_named(&error).unwrap(), message_pack);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn rdma_conversion_preserves_the_typed_error_and_wire_tag() {
        let error: Error = ruapc_rdma::Error::new(
            ruapc_rdma::ErrorKind::IBOpenDeviceFail,
            "device unavailable".into(),
        )
        .into();
        assert_eq!(
            error.kind,
            ErrorKind::RdmaError(ruapc_rdma::ErrorKind::IBOpenDeviceFail)
        );
        assert_eq!(error.msg, "device unavailable");
        let json = serde_json::json!({
            "kind": {"RdmaError": "IBOpenDeviceFail"},
            "msg": "device unavailable",
        });
        assert_eq!(serde_json::to_value(&error).unwrap(), json);
        assert_eq!(serde_json::from_value::<Error>(json).unwrap(), error);
    }

    #[test]
    fn test_error_kind() {
        let kind = ErrorKind::Timeout;
        let error: Error = kind.into();
        assert_eq!(error.to_string(), "Timeout");

        let error: Error = Error::new(ErrorKind::TcpConnectFailed, "connection refused".into());
        assert_eq!(error.to_string(), "TcpConnectFailed: connection refused");

        let error: Error = serde_json::from_str::<serde_json::Value>("{")
            .unwrap_err()
            .into();
        assert_eq!(error.kind, ErrorKind::SerdeJsonError);
    }

    #[test]
    fn test_error_new() {
        let error = Error::new(ErrorKind::Timeout, "operation timeout".to_string());
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert_eq!(error.msg, "operation timeout");
    }

    #[test]
    fn test_error_kind_constructor() {
        let error = Error::kind(ErrorKind::InvalidArgument);
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert_eq!(error.msg, String::default());
    }

    #[test]
    fn test_error_display() {
        // Test display with empty message
        let error = Error::kind(ErrorKind::Timeout);
        assert_eq!(format!("{}", error), "Timeout");

        // Test display with message
        let error = Error::new(
            ErrorKind::TcpConnectFailed,
            "connection refused".to_string(),
        );
        assert_eq!(format!("{}", error), "TcpConnectFailed: connection refused");
    }

    #[test]
    fn test_from_try_from_int_error() {
        let value: std::result::Result<u8, _> = (-1i32).try_into();
        let int_error = value.unwrap_err();
        let error: Error = int_error.into();

        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(!error.msg.is_empty());
    }

    #[test]
    fn test_from_serde_json_error() {
        let json_error = serde_json::from_str::<serde_json::Value>("invalid json").unwrap_err();
        let error: Error = json_error.into();

        assert_eq!(error.kind, ErrorKind::SerdeJsonError);
        assert!(!error.msg.is_empty());
    }

    #[test]
    fn test_from_rmp_serde_encode_error() {
        let e: Error = rmp_serde::encode::Error::UnknownLength.into();
        assert_eq!(e.kind, ErrorKind::SerializeFailed);
    }

    #[test]
    fn test_from_rmp_serde_decode_error() {
        // Try to decode invalid MessagePack data
        let invalid_data = vec![0xFF, 0xFF, 0xFF];
        let decode_error = rmp_serde::from_slice::<String>(&invalid_data).unwrap_err();
        let error: Error = decode_error.into();

        assert_eq!(error.kind, ErrorKind::DeserializeFailed);
        assert!(!error.msg.is_empty());
    }

    #[test]
    fn test_from_io_error() {
        let io_error =
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "connection refused");
        let error: Error = io_error.into();
        // kind is Unknown(io_kind_string)
        assert!(matches!(error.kind, ErrorKind::Unknown(_)));
        assert!(!error.msg.is_empty());
    }

    #[test]
    fn converting_remote_io_error_returns_recovered_memory_to_the_pool() {
        const CAPACITY: usize = 64 * 1024 * 1024;
        let pool = ruapc_bufpool::BufferPoolBuilder::new(Vec::new())
            .max_memory(CAPACITY)
            .build();
        let buffer = pool.allocate(CAPACITY).unwrap();
        let expected = Error::new(ErrorKind::InvalidCopyOp, "invalid range".into());
        let error = RemoteIoError::new(expected.clone(), Some(vec![buffer]));
        assert!(pool.allocate(CAPACITY).is_err());

        let plain: Error = error.into();

        assert_eq!(plain, expected);
        assert!(pool.allocate(CAPACITY).is_ok());
    }
}
