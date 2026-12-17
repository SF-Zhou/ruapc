//! Server-side handler dispatch: the glue between the router's method table
//! and user handler futures.
//!
//! [`spawn_handler`] wraps every handler execution with:
//!
//! - **load shedding** — when `max_inflight_requests` is reached the request
//!   is rejected immediately with [`ErrorKind::Overloaded`];
//! - **deadline enforcement** — requests whose client-provided budget
//!   already expired are dropped without execution (the client stopped
//!   waiting; a response would be wasted work);
//! - **metrics** — per-method dispatch outcomes, in-flight gauges and
//!   latency histograms.
//!
//! Deadline expiry does not cancel a running handler: dropping user futures
//! at await points can break application invariants. Long-running handlers
//! should check [`Context::is_expired`] to stop cooperatively.

use std::sync::atomic::Ordering;
#[cfg(feature = "metrics")]
use std::time::Instant;

use futures_util::FutureExt as _;

use crate::{CallStatus, Context, Error, ErrorKind, Payload, State};

/// Spawns a request handler with dispatch policies applied.
#[doc(hidden)]
pub fn spawn_handler<F, Fut>(ctx: Context, method: &'static str, payload: Payload, f: F)
where
    F: FnOnce(Context, Payload) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    #[cfg(feature = "metrics")]
    let f = |ctx, payload| {
        let future = f(ctx, payload);
        async move {
            future.await;
            CallStatus::Ok
        }
    };
    spawn_handler_with_status(ctx, method, payload, f);
}

/// Spawns a generated request handler and records its completion status.
///
/// `f` receives the context and payload and must perform the complete
/// handling (deserialize, invoke, respond) and return the outcome.
/// Generated service callbacks use this entry point.
///
/// Hidden from docs: this is macro plumbing, not a public API.
#[doc(hidden)]
pub fn spawn_handler_with_status<F, Fut>(
    mut ctx: Context,
    method: &'static str,
    payload: Payload,
    f: F,
) where
    F: FnOnce(Context, Payload) -> Fut,
    Fut: Future<Output = CallStatus> + Send + 'static,
{
    #[cfg(feature = "metrics")]
    let (start, transport) = (Instant::now(), ctx.metric_transport());
    let state = ctx.state.clone();

    let cap = state.max_inflight_requests;
    let inflight = state.server_inflight.fetch_add(1, Ordering::Relaxed);
    if cap > 0 && inflight >= cap as i64 {
        state.server_inflight.fetch_sub(1, Ordering::Relaxed);
        #[cfg(feature = "metrics")]
        state.metrics.server_method(method).record_unadmitted(
            transport,
            start,
            CallStatus::Overloaded,
        );
        tokio::spawn(async move {
            ctx.send_err_rsp(Error::new(
                ErrorKind::Overloaded,
                format!("server over capacity ({cap} requests in flight) for {method}"),
            ))
            .await;
        });
        return;
    }

    let guard = InflightGuard { state };

    // Deadline enforcement: the client stopped waiting already.
    if ctx.is_expired() {
        #[cfg(feature = "metrics")]
        guard.state.metrics.server_method(method).record_unadmitted(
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
    let method_call = guard
        .state
        .metrics
        .server_method(method)
        .start_at(transport, start);
    let fut = f(ctx, payload);
    // Keep one copy of the handler future in the task. The callback owns the
    // admission guard even if the task is cancelled before its first poll.
    tokio::spawn(fut.map(move |_status| {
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

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.state.server_inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "metrics")]
    use crate::test_utils::{DebugValue, TestRecorder};
    use crate::{Context, MsgFlags, MsgMeta, Socket, SocketPoolConfig, sockets::tcp::TcpSocket};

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

    fn make_ctx(config: &SocketPoolConfig, timeout_ms: u32) -> Context {
        let base = Context::create(config).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let socket = Socket::TCP(TcpSocket::new(tx));
        let meta = MsgMeta {
            parent_msgid: None,
            method: "TestSvc/x".into(),
            flags: MsgFlags::IsReq,
            msgid: 1,
            read_regions: Default::default(),
            write_regions: Default::default(),
            timeout_ms,
        };
        Context::server_ctx(&base.state, socket, meta)
    }

    fn tcp_config() -> SocketPoolConfig {
        SocketPoolConfig::default()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simultaneous_arrivals_cannot_exceed_capacity() {
        const CAP: usize = 4;
        const THREADS: usize = 32;
        let ctx = make_ctx(
            &SocketPoolConfig {
                max_inflight_requests: CAP,
                ..Default::default()
            },
            30_000,
        );
        let admitted = std::sync::atomic::AtomicUsize::new(0);
        let barrier = std::sync::Barrier::new(THREADS);
        let release = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let runtime = tokio::runtime::Handle::current();
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    let _entered = runtime.enter();
                    barrier.wait();
                    let release = release.clone();
                    spawn_handler(ctx.clone(), "TestSvc/x", Payload::Empty, |_, _| {
                        admitted.fetch_add(1, Ordering::Relaxed);
                        async move {
                            let _permit = release.acquire().await.unwrap();
                        }
                    });
                });
            }
        });
        assert_eq!(admitted.load(Ordering::Relaxed), CAP);
        assert_eq!(
            ctx.state.server_inflight.load(Ordering::Relaxed),
            CAP as i64
        );
        release.add_permits(CAP);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while ctx.state.server_inflight.load(Ordering::Relaxed) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_expired_request_is_dropped() {
        let ctx = make_ctx(&tcp_config(), 0);
        // The zero budget expired on arrival.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let state = ctx.state.clone();
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran_clone = ran.clone();
        let dispatch = || {
            spawn_handler(ctx, "TestSvc/x", Payload::Empty, move |_, _| {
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
        let config = SocketPoolConfig {
            max_inflight_requests: 1,
            ..Default::default()
        };
        let ctx = make_ctx(&config, 30_000);
        let state = ctx.state.clone();
        // Simulate one request already in flight.
        state.server_inflight.fetch_add(1, Ordering::Relaxed);
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran_clone = ran.clone();
        let dispatch = || {
            spawn_handler(ctx, "TestSvc/x", Payload::Empty, move |_, _| {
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
        // The rejected request must not consume in-flight capacity.
        assert_eq!(state.server_inflight.load(Ordering::Relaxed), 1);
        #[cfg(feature = "metrics")]
        assert_completion(&recorder, "overloaded");
    }

    #[tokio::test]
    async fn test_handler_releases_its_admission_slot() {
        let ctx = make_ctx(&tcp_config(), 30_000);
        let state = ctx.state.clone();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        spawn_handler(ctx, "TestSvc/x", Payload::Empty, move |_, _| async {
            let _ = done_tx.send(());
        });
        done_rx.await.unwrap();
        // Give the guard drop a moment to run after the handler body.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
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
            let ctx = make_ctx(&tcp_config(), 30_000);
            let state = ctx.state.clone();
            spawn_handler_with_status(ctx, "TestSvc/x", Payload::Empty, |_, _| {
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
