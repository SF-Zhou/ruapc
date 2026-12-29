//! Admission and execution of generated service handlers.
//!
//! [`spawn_handler_with_status`] rejects requests when stream replies are
//! saturated or the shared handler cap is reached. It drops expired requests
//! before spawning and records per-method outcomes when metrics are enabled.
//! Generated tasks check expiry again on first poll, after middleware
//! admission and after decoding.
//! Running handlers can check [`Context::is_expired`] to stop cooperatively.

use std::{sync::atomic::Ordering, time::Instant};

use futures_util::FutureExt as _;

use super::panic_guard::catch_handler_panic;
use crate::{Call, CallStatus, Context, Error, ErrorKind, Middleware, Payload, State};

// Name one borrow of a generated method. Each invocation may return a
// different future type depending on how long it borrows the handler,
// request and context. The method item itself is zero-sized.
pub trait Invoke<'a, S: ?Sized, Req> {
    type Output;
    fn invoke(
        self,
        service: &'a S,
        ctx: &'a Context,
        req: &'a Req,
    ) -> impl Future<Output = Self::Output> + Send;
}

impl<'a, S: ?Sized + 'a, Req: 'a, F, Fut> Invoke<'a, S, Req> for F
where
    F: FnOnce(&'a S, &'a Context, &'a Req) -> Fut,
    Fut: Future + Send,
{
    type Output = Fut::Output;
    fn invoke(
        self,
        service: &'a S,
        ctx: &'a Context,
        req: &'a Req,
    ) -> impl Future<Output = Self::Output> + Send {
        self(service, ctx, req)
    }
}

struct Dispatch<'a, S: ?Sized, Req, F> {
    service: &'a S,
    payload: Payload,
    invoke: F,
    request: std::marker::PhantomData<fn(Req)>,
    check_deadline: bool,
}

impl<S, Req, F, T, E> crate::Next for Dispatch<'_, S, Req, F>
where
    S: ?Sized + Sync + 'static,
    Req: serde::de::DeserializeOwned + Send + Sync + 'static,
    F: for<'a> Invoke<'a, S, Req, Output = Result<T, E>> + Send,
    T: Send,
    E: Send,
{
    type Reply = Result<T, E>;

    async fn run(self, call: &mut Call<'_>) -> crate::Outcome<Self> {
        let ctx = call.context();
        // Without middleware, the first-poll check just ran.
        if self.check_deadline && ctx.is_expired() {
            return Err(ErrorKind::Timeout.into());
        }
        let request = self.payload.deserialize(ctx.msg_meta());
        drop(self.payload);
        if ctx.is_expired() {
            return Err(ErrorKind::Timeout.into());
        }
        let request = request?;
        Ok(self.invoke.invoke(self.service, ctx, &request).await)
    }
}

impl Context {
    /// Defer borrowing the handler context until every admitting middleware
    /// has had a chance to populate its extensions.
    #[doc(hidden)]
    pub fn invoke_for_dispatch<M, S, Req, F, T, E>(
        &mut self,
        middleware: &M,
        payload: Payload,
        service: &S,
        invoke: F,
    ) -> impl Future<Output = crate::Result<Result<T, E>>> + Send
    where
        M: Middleware,
        S: ?Sized + Sync + 'static,
        Req: serde::de::DeserializeOwned + Send + Sync + 'static,
        F: for<'a> Invoke<'a, S, Req, Output = Result<T, E>> + Send,
        T: Send,
        E: Send,
    {
        // Include construction of the first middleware future in the guard.
        catch_handler_panic(async move {
            let mut call = Call::server(self);
            let next = Dispatch {
                service,
                payload,
                invoke,
                request: std::marker::PhantomData::<fn(Req)>,
                check_deadline: !M::IS_IDENTITY,
            };
            call.apply(middleware, next).await
        })
        .map(Result::flatten)
    }
}

/// Run a test handler under the same admission and deadline checks as a service.
#[cfg(test)]
pub(crate) fn spawn_handler<F, Fut>(ctx: Context, method: &'static str, payload: Payload, f: F)
where
    F: FnOnce(Context, Payload) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    spawn_handler_with_status(ctx, method, payload, move |ctx, payload| async move {
        if let Some(status) = ctx.expired_dispatch_status() {
            return status;
        }
        f(ctx, payload).await;
        #[cfg(feature = "metrics")]
        return CallStatus::Ok;
    });
}

/// Spawns a generated request handler and records its completion status.
///
/// `f` receives the context and payload and must perform the complete
/// handling (deserialize, invoke, respond) and return the outcome.
/// Generated service callbacks use this entry point.
///
/// Hidden from docs: this is macro plumbing, not a public API.
#[doc(hidden)]
#[inline]
pub fn spawn_handler_with_status<F, Fut>(ctx: Context, method: &'static str, payload: Payload, f: F)
where
    F: FnOnce(Context, Payload) -> Fut,
    Fut: Future<Output = CallStatus> + Send + 'static,
{
    let start = Instant::now();
    #[cfg(feature = "metrics")]
    let (transport, state) = (ctx.metric_transport(), &ctx.state);

    let guard = match InflightGuard::admit(&ctx, method) {
        Ok(guard) => guard,
        Err(error) => {
            #[cfg(feature = "metrics")]
            state.metrics.server_method(method).record_unadmitted(
                transport,
                start,
                CallStatus::Overloaded,
            );
            ctx.reject(error);
            return;
        }
    };

    // Use the same dispatch timestamp for expiry and method timing.
    if ctx.deadline().is_some_and(|end| end <= start) {
        #[cfg(feature = "metrics")]
        state.metrics.server_method(method).record_unadmitted(
            transport,
            start,
            CallStatus::Timeout,
        );
        tracing::warn!(
            "dropping expired request {method} (msgid {})",
            ctx.msg_meta.msgid
        );
        return;
    }

    #[cfg(feature = "metrics")]
    let method_call = state
        .metrics
        .server_method(method)
        .start_at(transport, start);
    // The generated future checks expiry on its first poll and after decode.
    // Resolve the runtime before constructing the large handler future. Passing
    // the future through tokio::spawn's runtime lookup adds several moves.
    tokio::runtime::Handle::current().spawn(f(ctx, payload).map(move |_status| {
        #[cfg(feature = "metrics")]
        method_call.finish(_status);
        drop(guard);
    }));
}

/// Reverts the bookkeeping of one in-flight handler; runs on completion
/// and panic alike.
struct InflightGuard {
    state: std::sync::Arc<State>,
}

impl InflightGuard {
    fn admit(ctx: &Context, method: &str) -> crate::Result<Option<Self>> {
        if ctx.reply_channel().is_some_and(|ch| ch.replies_saturated()) {
            return Err(ErrorKind::Overloaded.into());
        }
        let state = &ctx.state;
        let cap = state.max_inflight_requests;
        if cap == 0 {
            return Ok(None);
        }
        state
            .server_inflight
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < cap).then(|| n + 1)
            })
            .map_err(|_| {
                Error::new(
                    ErrorKind::Overloaded,
                    format!("server over capacity ({cap} requests in flight) for {method}"),
                )
            })?;
        Ok(Some(Self {
            state: state.clone(),
        }))
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.state.server_inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize},
        },
        time::Duration,
    };

    use super::*;
    #[cfg(feature = "metrics")]
    use crate::test_utils::{DebugValue, TestRecorder};
    use crate::{
        Context, MsgMeta, PayloadFormat, Socket, SocketPoolConfig,
        sockets::{MAX_DEFERRED_RESPONSES, Outbound, tcp::TcpSocket, test_util::Sent},
    };

    #[cfg(feature = "metrics")]
    fn assert_completion(recorder: &TestRecorder, status: &str) {
        let snapshot = recorder.snapshot();
        let value = |name| {
            let mut series = snapshot.iter().filter(|(key, ..)| key.name() == name);
            let (key, _, _, value) = series.next().expect("missing server completion metric");
            assert!(series.next().is_none(), "unexpected series for {name}");
            assert_eq!(key.labels().count(), 3);
            for (name, value) in [
                ("method", "TestSvc/x"),
                ("transport", "TCP"),
                ("status", status),
            ] {
                assert!(
                    key.labels()
                        .any(|label| label.key() == name && label.value() == value)
                );
            }
            value
        };
        assert!(matches!(
            value("ruapc.server.calls.total"),
            DebugValue::Counter(1)
        ));
        assert!(matches!(
            value("ruapc.server.call.duration.seconds"),
            DebugValue::Histogram(values) if values.len() == 1
        ));
    }

    fn stream_ctx(
        config: &SocketPoolConfig,
        timeout_ms: u32,
    ) -> (Context, tokio::sync::mpsc::Receiver<Outbound>) {
        let base = Context::create(config).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let socket = Socket::TCP(TcpSocket::new(tx));
        let meta = MsgMeta::request("TestSvc/x".into(), 1, PayloadFormat::Json)
            .with_timeout_ms(timeout_ms);
        (Context::server_ctx(&base.state, socket, meta), rx)
    }

    fn make_ctx(config: &SocketPoolConfig, timeout_ms: u32) -> Context {
        stream_ctx(config, timeout_ms).0
    }

    fn limited_config(max_inflight_requests: usize) -> SocketPoolConfig {
        SocketPoolConfig {
            max_inflight_requests,
            ..SocketPoolConfig::stream_only()
        }
    }

    #[tokio::test]
    async fn unlimited_handlers_skip_local_admission_accounting() {
        #[cfg(feature = "metrics")]
        let recorder = TestRecorder::new();
        #[cfg(feature = "metrics")]
        let _recording = metrics::set_default_local_recorder(&recorder);
        let ctx = make_ctx(&SocketPoolConfig::stream_only(), 30_000);
        let state = ctx.state.clone();
        let (done, finished) = tokio::sync::oneshot::channel();
        spawn_handler(ctx, "TestSvc/x", Payload::empty(), move |_, _| async move {
            done.send(()).unwrap();
        });
        // On this current-thread runtime, the task has not yet been polled.
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        #[cfg(feature = "metrics")]
        assert!(recorder.snapshot().iter().any(|(key, _, _, value)| {
            key.name() == "ruapc.server.calls.inflight" && matches!(value, DebugValue::Gauge(1.0))
        }));
        finished.await.unwrap();
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "ok");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simultaneous_arrivals_cannot_exceed_capacity() {
        const CAP: usize = 4;
        const THREADS: usize = 32;
        let ctx = make_ctx(&limited_config(CAP), 30_000);
        let admitted = Arc::new(AtomicUsize::new(0));
        let barrier = std::sync::Barrier::new(THREADS);
        let release = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let runtime = tokio::runtime::Handle::current();
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    let _entered = runtime.enter();
                    barrier.wait();
                    let release = release.clone();
                    let admitted = admitted.clone();
                    spawn_handler(ctx.clone(), "TestSvc/x", Payload::empty(), move |_, _| {
                        admitted.fetch_add(1, Ordering::Relaxed);
                        async move {
                            let _permit = release.acquire().await.unwrap();
                        }
                    });
                });
            }
        });
        assert_eq!(ctx.state.server_inflight.load(Ordering::Relaxed), CAP);
        release.add_permits(CAP);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while ctx.state.server_inflight.load(Ordering::Relaxed) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(admitted.load(Ordering::Relaxed), CAP);
    }

    #[tokio::test]
    async fn expiry_while_waiting_for_first_poll_skips_handler() {
        #[cfg(feature = "metrics")]
        let recorder = TestRecorder::new();
        #[cfg(feature = "metrics")]
        let _recording = metrics::set_default_local_recorder(&recorder);
        let ctx = make_ctx(&limited_config(1), 50);
        let state = ctx.state.clone();
        let (started, ran) = tokio::sync::oneshot::channel();
        spawn_handler(ctx, "TestSvc/x", Payload::empty(), move |_, _| {
            started.send(()).unwrap();
            async {}
        });
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        // Deliberately keep the single runtime thread busy until expiry.
        std::thread::sleep(Duration::from_millis(55));
        assert!(ran.await.is_err());
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "timeout");
    }

    #[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    #[serde(from = "u64")]
    struct SlowRequest;

    impl From<u64> for SlowRequest {
        fn from(delay_ms: u64) -> Self {
            std::thread::sleep(Duration::from_millis(delay_ms));
            Self
        }
    }

    #[crate::service]
    trait TestSvc {
        async fn x(&self, ctx: &Context, req: &SlowRequest) -> crate::Result<()>;
    }

    impl TestSvc for AtomicBool {
        async fn x(&self, _: &Context, _: &SlowRequest) -> crate::Result<()> {
            self.store(true, Ordering::Relaxed);
            Ok(())
        }
    }

    #[tokio::test]
    async fn dispatch_leaves_even_a_ready_handler_to_its_own_task() {
        let ran = Arc::new(AtomicBool::new(false));
        let mut router = crate::Router::default();
        ran.clone().ruapc_export(&mut router);
        let (ctx, mut queue) = stream_ctx(&limited_config(1), 30_000);
        let state = ctx.state.clone();
        router.dispatch(ctx, bytes::Bytes::from_static(b"0").into());

        // A spawned task on this current-thread runtime must wait for a yield.
        assert!(!ran.load(Ordering::Relaxed));
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        queue.recv().await.unwrap();
        assert!(ran.load(Ordering::Relaxed));
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn generated_handler_releases_decoded_request_before_waiting_for_reply() {
        static DROPPED: AtomicBool = AtomicBool::new(false);
        #[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
        struct Request(String);
        impl Drop for Request {
            fn drop(&mut self) {
                DROPPED.store(true, Ordering::Relaxed);
            }
        }
        #[crate::service]
        trait Hold {
            async fn send(&self, ctx: &Context, req: &Request) -> crate::Result<()>;
        }
        struct Handler(tokio::sync::Notify);
        impl Hold for Handler {
            async fn send(&self, _: &Context, _: &Request) -> crate::Result<()> {
                self.0.notify_one();
                Ok(())
            }
        }

        let handler = Arc::new(Handler(tokio::sync::Notify::new()));
        let mut router = crate::Router::default();
        handler.clone().ruapc_export(&mut router);
        let (mut ctx, mut queue) = stream_ctx(&limited_config(1), 30_000);
        ctx.send_rsp(Ok::<_, Error>(())).await;
        ctx.msg_meta.method = "Hold/send".into();
        ctx.msg_meta.msgid += 1;
        let state = ctx.state.clone();
        router.dispatch(ctx, bytes::Bytes::from_static(br#""payload""#).into());
        // The current-thread runtime lets the handler reach the full queue
        // before resuming the observer. The admission slot stays occupied.
        tokio::time::timeout(Duration::from_secs(2), handler.0.notified())
            .await
            .unwrap();
        assert!(DROPPED.load(Ordering::Relaxed));
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        queue.try_recv().unwrap();
        let reply = queue.recv().await.unwrap();
        assert_eq!(Sent::decode(reply).message().meta.msgid, 2);
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn expiry_in_middleware_skips_handler_and_releases_admission() {
        async fn wait(call: &mut Call<'_>) -> crate::Result<()> {
            assert_eq!(
                call.context().state.server_inflight.load(Ordering::Relaxed),
                1
            );
            tokio::time::sleep_until(call.context().deadline().unwrap().into()).await;
            Ok(())
        }

        #[cfg(feature = "metrics")]
        let recorder = TestRecorder::new();
        #[cfg(feature = "metrics")]
        let _recording = metrics::set_default_local_recorder(&recorder);
        let ran = Arc::new(AtomicBool::new(false));
        let mut router = crate::Router::default();
        ran.clone().ruapc_export(router.with_middleware(wait));
        let (ctx, mut queue) = stream_ctx(&limited_config(1), 50);
        let state = ctx.state.clone();
        router.dispatch(ctx, bytes::Bytes::from_static(b"0").into());
        assert!(queue.recv().await.is_none());
        assert!(!ran.load(Ordering::Relaxed));
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "timeout");
    }

    #[tokio::test]
    async fn expiry_while_decoding_skips_generated_handler() {
        #[cfg(feature = "metrics")]
        let recorder = TestRecorder::new();
        #[cfg(feature = "metrics")]
        let _recording = metrics::set_default_local_recorder(&recorder);
        let ran = Arc::new(AtomicBool::new(false));
        let mut router = crate::Router::default();
        ran.clone().ruapc_export(&mut router);
        let (ctx, mut queue) = stream_ctx(&limited_config(1), 50);
        let state = ctx.state.clone();
        router.dispatch(ctx, bytes::Bytes::from_static(b"55").into());
        assert!(queue.recv().await.is_none());
        assert!(!ran.load(Ordering::Relaxed));
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "timeout");
    }

    #[tokio::test]
    async fn test_expired_request_is_dropped() {
        let ctx = make_ctx(&limited_config(1), 0);
        // The zero budget expired on arrival.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let state = ctx.state.clone();
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran_clone = ran.clone();
        let dispatch = || {
            spawn_handler(ctx, "TestSvc/x", Payload::empty(), move |_, _| {
                ran_clone.store(true, Ordering::SeqCst);
                async {}
            });
        };
        #[cfg(feature = "metrics")]
        let recorder = TestRecorder::new();
        #[cfg(feature = "metrics")]
        metrics::with_local_recorder(&recorder, dispatch);
        #[cfg(not(feature = "metrics"))]
        dispatch();
        tokio::task::yield_now().await;
        assert!(!ran.load(Ordering::SeqCst));
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "timeout");
    }

    #[tokio::test]
    async fn test_load_shedding_rejects_over_cap() {
        let (ctx, mut queue) = stream_ctx(&limited_config(1), 30_000);
        let state = ctx.state.clone();
        // Simulate one request already in flight.
        state.server_inflight.fetch_add(1, Ordering::Relaxed);
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran_clone = ran.clone();
        let dispatch = || {
            spawn_handler(ctx, "TestSvc/x", Payload::empty(), move |_, _| {
                ran_clone.store(true, Ordering::SeqCst);
                async {}
            });
        };
        #[cfg(feature = "metrics")]
        let recorder = TestRecorder::new();
        #[cfg(feature = "metrics")]
        metrics::with_local_recorder(&recorder, dispatch);
        #[cfg(not(feature = "metrics"))]
        dispatch();
        // A writable queue accepts the rejection before dispatch returns.
        let reply = Sent::decode(queue.try_recv().unwrap()).message();
        assert!(reply.meta.is_framework_error());
        let result: crate::Result<()> = reply.payload.deserialize(&reply.meta).unwrap();
        assert_eq!(result.unwrap_err().kind, ErrorKind::Overloaded);
        tokio::task::yield_now().await;
        assert!(!ran.load(Ordering::SeqCst));
        // The rejected request must not consume in-flight capacity.
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "overloaded");
    }

    #[tokio::test]
    async fn unadmitted_replies_share_a_bounded_queue_with_data_acks() {
        let (mut ctx, mut queue) = stream_ctx(&SocketPoolConfig::stream_only(), 30_000);
        let crate::core::ContextEndpoint::Connected(socket) = &ctx.endpoint else {
            unreachable!();
        };
        let channel = socket.stream_channel().unwrap();
        let _held: Vec<_> = (1..MAX_DEFERRED_RESPONSES)
            .map(|_| channel.try_defer_response().unwrap())
            .collect();
        // The first unknown method fills the queue. The next one must
        // return to the reader even with only one deferral slot left.
        ctx.state.router.dispatch(ctx.clone(), Payload::empty());
        ctx.msg_meta.msgid = 2;
        ctx.state.router.dispatch(ctx.clone(), Payload::empty());
        assert!(channel.try_defer_response().is_none());
        assert!(!channel.is_closed());
        assert_eq!(
            Sent::decode(queue.try_recv().unwrap()).message().meta.msgid,
            1
        );
        let deferred = tokio::time::timeout(Duration::from_secs(1), queue.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(Sent::decode(deferred).message().meta.msgid, 2);
        let _last = channel.try_defer_response().unwrap();

        // Even with every slot held a writable queue is usable. Once
        // full, signal teardown instead of spawning an unbounded task.
        ctx.state.router.dispatch(ctx.clone(), Payload::empty());
        assert!(!channel.is_closed());
        ctx.state.router.dispatch(ctx.clone(), Payload::empty());
        tokio::time::timeout(Duration::from_secs(1), channel.closed())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn blocked_handler_reply_releases_admission_at_its_deadline() {
        let (ctx, mut queue) = stream_ctx(&limited_config(1), 100);
        let state = ctx.state.clone();
        state.router.dispatch(ctx.clone(), Payload::empty());
        let (started, ready) = tokio::sync::oneshot::channel();
        let (returned, done) = tokio::sync::oneshot::channel();
        spawn_handler(
            ctx,
            "TestSvc/x",
            Payload::empty(),
            move |mut ctx, _| async move {
                started.send(()).unwrap();
                ctx.send_rsp(Ok::<_, Error>(())).await;
                returned.send(ctx.is_expired()).unwrap();
            },
        );
        ready.await.unwrap();
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), done)
                .await
                .unwrap()
                .unwrap()
        );
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        assert!(queue.try_recv().is_ok());
        assert!(queue.try_recv().is_err());
    }

    #[tokio::test]
    async fn handler_takes_and_releases_a_slot_at_the_largest_cap() {
        let ctx = make_ctx(&limited_config(usize::MAX), 30_000);
        let state = ctx.state.clone();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        spawn_handler(ctx, "TestSvc/x", Payload::empty(), move |_, _| async {
            let _ = done_tx.send(());
        });
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        done_rx.await.unwrap();
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn cancelling_before_first_poll_releases_admission() {
        #[cfg(feature = "metrics")]
        let recorder = TestRecorder::new();
        #[cfg(feature = "metrics")]
        let _recording = metrics::set_default_local_recorder(&recorder);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let state = {
            let _entered = runtime.enter();
            let ctx = make_ctx(&limited_config(1), 30_000);
            let state = ctx.state.clone();
            spawn_handler_with_status(ctx, "TestSvc/x", Payload::empty(), |_, _| {
                std::future::pending()
            });
            state
        };
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        // This current-thread runtime has never been driven.
        drop(runtime);
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 0);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "cancelled");
    }
}
