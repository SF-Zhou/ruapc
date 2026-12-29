//! Statically composed middleware for one logical RPC.

mod extensions;
mod outcome;
pub use extensions::Extensions;
use outcome::Classify;
pub use outcome::{Outcome, OutcomeExt, Status};

use futures_util::{
    TryFutureExt as _,
    future::{Either, lazy},
};
use std::sync::Arc;

use crate::{Context, ErrorKind, Metadata, MsgMeta, PayloadFormat, Result};

/// The role of this process in a particular call. A callback reverses the roles.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    Client,
    Server,
}

/// One logical RPC. Each layer reborrows the same call, including across
/// `next.run(call).await`. Only the runtime can construct a call.
pub struct Call<'a> {
    inner: Inner<'a>,
}

enum Inner<'a> {
    Client {
        context: &'a Context,
        method: &'a str,
        format: PayloadFormat,
        metadata: Metadata,
        extensions: Extensions,
        frozen: bool,
    },
    Server(&'a mut Context),
}

impl<'a> Call<'a> {
    pub(crate) fn client(
        context: &'a Context,
        method: &'a str,
        format: PayloadFormat,
        metadata: Metadata,
    ) -> Self {
        Self {
            inner: Inner::Client {
                context,
                method,
                format,
                metadata,
                extensions: Extensions::new(),
                frozen: false,
            },
        }
    }

    pub(crate) fn server(context: &'a mut Context) -> Self {
        Self {
            inner: Inner::Server(context),
        }
    }

    /// Shared state and any inherited deadline. On the client this context
    /// belongs to the caller. Use [`Self::metadata`] for the outgoing fields.
    #[must_use]
    pub fn context(&self) -> &Context {
        match &self.inner {
            Inner::Client { context, .. } => context,
            Inner::Server(context) => context,
        }
    }

    /// Fully qualified wire method name, including a service name override.
    #[must_use]
    pub fn method(&self) -> &str {
        match &self.inner {
            Inner::Client { method, .. } => method,
            Inner::Server(ctx) => &ctx.msg_meta().method,
        }
    }

    /// Which end of this RPC is executing the middleware.
    #[must_use]
    pub fn side(&self) -> Side {
        match self.inner {
            Inner::Client { .. } => Side::Client,
            Inner::Server(_) => Side::Server,
        }
    }

    /// Codec used for the request body.
    #[must_use]
    pub fn format(&self) -> PayloadFormat {
        match &self.inner {
            Inner::Client { format, .. } => *format,
            Inner::Server(ctx) => ctx.msg_meta().payload_format(),
        }
    }

    /// The received request's protocol metadata. A client call has no single
    /// wire identity because each transport attempt can allocate a new ID.
    #[must_use]
    pub fn msg_meta(&self) -> Option<&MsgMeta> {
        match &self.inner {
            Inner::Client { .. } => None,
            Inner::Server(ctx) => Some(ctx.msg_meta()),
        }
    }

    /// Application fields for this request, on either side of the connection.
    #[must_use]
    pub fn metadata(&self) -> &Metadata {
        match &self.inner {
            Inner::Client { metadata, .. } => metadata,
            Inner::Server(ctx) => ctx.metadata(),
        }
    }

    /// Edit the current outgoing request before it enters the transport.
    /// Returns `None` on the server and once the client has frozen the fields.
    #[must_use]
    pub fn outgoing_metadata_mut(&mut self) -> Option<&mut Metadata> {
        match &mut self.inner {
            Inner::Client {
                metadata,
                frozen: false,
                ..
            } => Some(metadata),
            _ => None,
        }
    }

    /// Local typed values for this call. Each side starts with an empty set.
    #[must_use]
    pub fn extensions(&self) -> &Extensions {
        match &self.inner {
            Inner::Client { extensions, .. } => extensions,
            Inner::Server(ctx) => ctx.extensions(),
        }
    }

    /// Insert or remove local data. The handler sees the resulting mapping
    /// through [`Context::extensions`].
    #[must_use]
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        match &mut self.inner {
            Inner::Client { extensions, .. } => extensions,
            Inner::Server(ctx) => &mut ctx.extensions,
        }
    }

    pub(crate) fn apply<M: Middleware, N: Next>(
        &mut self,
        layer: &M,
        next: N,
    ) -> impl Future<Output = Outcome<N>> + Send {
        // The exclusive borrow keeps this call in place until the layer
        // returns. Only compare the address, never dereference it.
        let address = std::ptr::from_ref(self).addr();
        layer.handle(self, Bound { address, next })
    }
}

/// The rest of a middleware chain, including the operation itself.
/// The concrete reply types stay opaque to middleware.
pub trait Next: Sized + Send {
    /// The opaque application result or complete dynamic JSON reply.
    type Reply: Send + Classify;

    /// Proceed once with the same call. Passing another call, even one on
    /// the same context, returns [`ErrorKind::InvalidArgument`].
    /// Dropping the returned future cancels
    /// local waiting and cannot undo work already performed by the peer.
    fn run(self, call: &mut Call<'_>) -> impl Future<Output = Outcome<Self>> + Send;
}

// A layer can carry its continuation into a nested RPC. Prevent accidentally
// pairing a payload with another call's metadata, deadline or memory routes.
struct Bound<N> {
    address: usize,
    next: N,
}

impl<N: Next> Next for Bound<N> {
    type Reply = N::Reply;

    #[inline]
    fn run(self, call: &mut Call<'_>) -> impl Future<Output = Outcome<Self>> + Send {
        // Defer the check until first poll and reuse its storage for
        // the downstream future instead of retaining both per layer.
        lazy(move |_| {
            if std::ptr::from_ref(call).addr() != self.address {
                return Err(ErrorKind::InvalidArgument.into());
            }
            Ok(self.next.run(call))
        })
        .try_flatten()
    }
}

/// An async operation surrounding one RPC. The first layer added runs
/// first on entry and last on return. Return a [framework error](crate::Error)
/// without invoking `next` to reject the call.
///
/// An async function taking `&mut Call<'_>` and returning `ruapc::Result<()>`
/// works as an admission check. Implement this trait to keep state across
/// the call, observe its result, or hold a permit until it finishes.
///
/// ```
/// use ruapc::{Call, Client, Middleware, Next, Outcome, OutcomeExt};
/// use std::time::Instant;
///
/// struct Timing;
///
/// impl Middleware for Timing {
///     async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
///         let start = Instant::now();
///         let result = next.run(call).await;
///         println!("{} {:?} {:?}", call.method(), result.status(), start.elapsed());
///         result
///     }
/// }
///
/// let client = Client::default().with_middleware(Timing);
/// ```
pub trait Middleware: Send + Sync {
    /// Composes two layers in registration order. In `a.then(b)`, `a` sees
    /// the call first and the outcome last. Pass the resulting pair to a
    /// client, [`Router::new`](crate::Router::new) or a service group.
    #[must_use = "install the composed middleware on a client, router or service group"]
    fn then<N: Middleware>(self, next: N) -> (Self, N)
    where
        Self: Sized,
    {
        (self, next)
    }

    #[doc(hidden)]
    const IS_IDENTITY: bool = false;

    /// Run the layer. The runtime controls transport acceptance, retries,
    /// reply submission and recovery of attached write buffers.
    fn handle<N: Next>(
        &self,
        call: &mut Call<'_>,
        next: N,
    ) -> impl Future<Output = Outcome<N>> + Send;
}

impl Middleware for () {
    const IS_IDENTITY: bool = true;

    #[inline]
    fn handle<N: Next>(
        &self,
        call: &mut Call<'_>,
        next: N,
    ) -> impl Future<Output = Outcome<N>> + Send {
        next.run(call)
    }
}

// The continuation holds only a reference and the downstream operation.
// Its future is constructed on demand and dropped immediately on cancellation.
struct Then<'a, M, N>(&'a M, N);

impl<M: Middleware, N: Next> Next for Then<'_, M, N> {
    type Reply = N::Reply;

    #[inline]
    fn run(self, call: &mut Call<'_>) -> impl Future<Output = Outcome<Self>> + Send {
        self.0.handle(call, self.1)
    }
}

impl<A: Middleware, B: Middleware> Middleware for (A, B) {
    #[inline]
    fn handle<N: Next>(
        &self,
        call: &mut Call<'_>,
        next: N,
    ) -> impl Future<Output = Outcome<N>> + Send {
        // The first layer added to () can use the caller's bound continuation.
        if A::IS_IDENTITY {
            Either::Left(self.1.handle(call, next))
        } else {
            Either::Right(call.apply(&self.0, Then(&self.1, next)))
        }
    }
}

impl<M: Middleware> Middleware for Arc<M> {
    const IS_IDENTITY: bool = M::IS_IDENTITY;

    #[inline]
    fn handle<N: Next>(
        &self,
        call: &mut Call<'_>,
        next: N,
    ) -> impl Future<Output = Outcome<N>> + Send {
        (**self).handle(call, next)
    }
}

// Name the argument separately so a check can borrow the call across await
// and its concrete future is known to be Send for every reborrow.
trait Check<A> {
    fn check(&self, call: A) -> impl Future<Output = Result<()>> + Send;
}

impl<A, F, Fut> Check<A> for F
where
    F: Fn(A) -> Fut,
    Fut: Future<Output = Result<()>> + Send,
{
    fn check(&self, call: A) -> impl Future<Output = Result<()>> + Send {
        self(call)
    }
}

impl<F: for<'a, 'b> Check<&'a mut Call<'b>> + Send + Sync> Middleware for F {
    async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
        self.check(call).await?;
        next.run(call).await
    }
}

/// Forward only the listed fields from a parent RPC to this outbound request.
/// An explicit value already supplied by an outer layer takes precedence.
///
/// ```
/// use ruapc::{Client, Propagate};
///
/// const TRACE: Propagate<2> = Propagate::new(["traceparent", "tracestate"]);
/// let client = Client::default().with_middleware(TRACE);
/// ```
#[derive(Clone, Debug)]
pub struct Propagate<const N: usize> {
    keys: [&'static str; N],
}

impl<const N: usize> Propagate<N> {
    /// Choose which parent fields may cross the next RPC boundary.
    /// Use a constant to validate the keys at compile time.
    ///
    /// # Panics
    ///
    /// Panics if any key fails [`Metadata::is_valid_key`]. Use [`Self::try_new`]
    /// to handle invalid keys at runtime.
    ///
    /// ```compile_fail,E0080
    /// use ruapc::Propagate;
    /// const INVALID: Propagate<1> = Propagate::new(["Authorization"]);
    /// ```
    #[must_use]
    #[track_caller]
    pub const fn new(keys: [&'static str; N]) -> Self {
        match Self::checked(keys) {
            Ok(layer) => layer,
            Err(_) => panic!("invalid or reserved propagation key"),
        }
    }

    /// Returns [`ErrorKind::InvalidArgument`] for the first invalid metadata key.
    pub fn try_new(keys: [&'static str; N]) -> Result<Self> {
        Self::checked(keys).map_err(|key| {
            crate::Error::new(
                ErrorKind::InvalidArgument,
                format!("invalid or reserved propagation key {key:?}"),
            )
        })
    }

    const fn checked(keys: [&'static str; N]) -> std::result::Result<Self, &'static str> {
        let mut i = 0;
        while i < N {
            if !Metadata::is_valid_key(keys[i]) {
                return Err(keys[i]);
            }
            i += 1;
        }
        Ok(Self { keys })
    }
}

impl<const K: usize> Middleware for Propagate<K> {
    async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
        if let Inner::Client {
            context,
            metadata,
            frozen: false,
            ..
        } = &mut call.inner
        {
            let source = context.propagation_source();
            if metadata.is_empty()
                && source.len() <= K
                && source.iter().all(|(key, _)| self.keys.contains(&key))
            {
                *metadata = source.clone();
            } else {
                for &key in &self.keys {
                    if !metadata.contains_key(key)
                        && let Some(value) = source.get(key)
                    {
                        metadata.insert(key, value)?;
                    }
                }
            }
        }
        next.run(call).await
    }
}

struct SendRequest<F> {
    address: usize,
    send: F,
}

impl<F, Fut, R> Next for SendRequest<F>
where
    F: FnOnce(Metadata) -> Fut + Send,
    Fut: Future<Output = Result<R>> + Send,
    R: Classify + Send,
{
    type Reply = R;

    fn run(self, call: &mut Call<'_>) -> impl Future<Output = Outcome<Self>> + Send {
        lazy(move |_| {
            if std::ptr::from_ref(call).addr() != self.address {
                return Err(ErrorKind::InvalidArgument.into());
            }
            let Inner::Client {
                metadata, frozen, ..
            } = &mut call.inner
            else {
                return Err(ErrorKind::InvalidArgument.into());
            };
            *frozen = true;
            Ok((self.send)(metadata.clone()))
        })
        .try_flatten()
    }
}

// Keep the middleware future behind a generic function. This bounds the
// compiler's Send proof for nested calls through the RDMA socket graph.
#[inline]
pub(crate) fn run_client<M, F, Fut, R>(
    layer: &M,
    call: &mut Call<'_>,
    send: F,
) -> impl Future<Output = Result<R>> + Send
where
    M: Middleware,
    F: FnOnce(Metadata) -> Fut + Send,
    Fut: Future<Output = Result<R>> + Send,
    R: Classify + Send,
{
    if M::IS_IDENTITY {
        // No layer can observe this call after the send.
        let Inner::Client { metadata, .. } = &mut call.inner else {
            unreachable!()
        };
        return Either::Left(send(std::mem::take(metadata)));
    }
    // SendRequest checks the call on the same poll that freezes metadata,
    // avoiding a separate Bound future around the transport.
    let address = std::ptr::from_ref(call).addr();
    Either::Right(layer.handle(call, SendRequest { address, send }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn propagation_keys_follow_metadata_rules_at_construction() {
        const TRACE: Propagate<2> = Propagate::new(["traceparent", "trace.id!"]);
        assert_eq!(Propagate::try_new(TRACE.keys).unwrap().keys, TRACE.keys);
        assert!(Propagate::try_new([]).is_ok());
        for key in ["Authorization", "ruapc-id", "", "a b"] {
            let error = Propagate::try_new(["valid", key]).unwrap_err();
            assert_eq!(error.kind, ErrorKind::InvalidArgument);
            assert!(error.msg.contains(&format!("{key:?}")));
        }
    }

    #[test]
    #[should_panic(expected = "invalid or reserved propagation key")]
    fn invalid_propagation_key_panics_before_the_first_rpc() {
        let _ = Propagate::new(["ruapc-private"]);
    }

    #[tokio::test]
    async fn dropping_an_unpolled_continuation_leaves_metadata_editable() {
        let ctx = Context::create(&crate::SocketPoolConfig::stream_only()).unwrap();
        let mut call = Call::client(&ctx, "Test/run", PayloadFormat::Json, Metadata::new());
        let mut started = false;
        let send = SendRequest {
            address: std::ptr::from_ref(&call).addr(),
            send: |_: Metadata| {
                started = true;
                std::future::ready(Ok(Ok::<_, ()>(())))
            },
        };
        drop(send.run(&mut call));
        assert!(!started);
        assert!(call.outgoing_metadata_mut().is_some());
    }

    struct WrongCall;

    impl Middleware for WrongCall {
        async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
            let mut other = Call::client(
                call.context(),
                call.method(),
                call.format(),
                Metadata::new(),
            );
            next.run(&mut other).await
        }
    }

    #[tokio::test]
    async fn the_first_layer_cannot_send_a_different_call() {
        let ctx = Context::create(&crate::SocketPoolConfig::stream_only()).unwrap();
        let mut call = Call::client(&ctx, "Test/run", PayloadFormat::Json, Metadata::new());
        let mut started = false;
        let result = run_client(&((), WrongCall), &mut call, |_| {
            started = true;
            std::future::ready(Ok(Ok::<_, ()>(())))
        })
        .await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidArgument);
        assert!(!started);
        assert!(call.outgoing_metadata_mut().is_some());
    }

    #[tokio::test]
    async fn a_continuation_cannot_switch_to_another_call_on_the_same_context() {
        let ctx = Context::create(&crate::SocketPoolConfig::stream_only()).unwrap();
        let mut call = Call::client(&ctx, "Test/run", PayloadFormat::Json, Metadata::new());
        async fn unreachable_layer(_: &mut Call<'_>) -> Result<()> {
            panic!("a different call must never reach the next middleware")
        }
        let result = run_client(&(WrongCall, unreachable_layer), &mut call, |_| async {
            Ok(Ok::<_, ()>(()))
        })
        .await;
        assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidArgument);
    }
}
