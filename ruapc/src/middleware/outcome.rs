//! One classification for middleware, dynamic replies and client metrics.

use crate::{ErrorKind, JsonReply, Next, Result};

/// Result of running the remaining layers and their operation.
///
/// Use [`OutcomeExt::status`] to inspect the result without knowing the
/// application's types. Return `Err(error)` to reject a call. A complete
/// dynamic JSON envelope remains a reply even for a remote framework error.
pub type Outcome<N> = Result<<N as Next>::Reply>;

/// Outcome of a logical RPC. [`JsonReply`] owns the framework error kind.
/// Middleware borrows it through [`OutcomeExt::status`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status<K = ErrorKind> {
    /// The application returned a value.
    Success,
    /// The application returned its declared error, regardless of its type.
    ApplicationError,
    /// A layer, codec, transport or other part of the framework failed.
    FrameworkError(K),
}

impl<K> Status<K> {
    /// Borrow the framework error kind without cloning it.
    #[must_use]
    pub fn as_ref(&self) -> Status<&K> {
        match self {
            Status::Success => Status::Success,
            Status::ApplicationError => Status::ApplicationError,
            Status::FrameworkError(kind) => Status::FrameworkError(kind),
        }
    }
}

/// Inspect an [`Outcome`] while preserving the original reply or failure.
pub trait OutcomeExt {
    /// Classifies typed and dynamic replies using the same rules. A remote
    /// framework error is identified by the protocol, never by its JSON shape.
    fn status(&self) -> Status<&ErrorKind>;
}

impl<R: Classify> OutcomeExt for Result<R> {
    fn status(&self) -> Status<&ErrorKind> {
        match self {
            Ok(reply) => reply.classify(),
            Err(error) => Status::FrameworkError(&error.kind),
        }
    }
}

// Only the runtime knows how a terminal operation represents its reply.
// The bound on Next::Reply makes status() available in generic layers.
pub trait Classify {
    fn classify(&self) -> Status<&ErrorKind>;
}

impl<T, E> Classify for std::result::Result<T, E> {
    fn classify(&self) -> Status<&ErrorKind> {
        match self {
            Ok(_) => Status::Success,
            Err(_) => Status::ApplicationError,
        }
    }
}

impl Classify for JsonReply {
    fn classify(&self) -> Status<&ErrorKind> {
        self.status.as_ref()
    }
}
