//! Production-readiness tests: metrics emission, deadline propagation,
//! run-to-completion semantics, load shedding, and multi-address failover.

#![forbid(unsafe_code)]
// `#[service]` request types must be owned deserializable types behind a
// reference (`&String`), so `&str` is not an option here.
#![allow(clippy::ptr_arg)]

use std::{
    net::SocketAddr,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use ruapc::{Endpoint, ErrorKind, ListenMode, SocketPoolConfig};
#[cfg(feature = "metrics")]
use ruapc::{
    RawCall, Transport,
    test_utils::{DebugValue, Snapshot, TestRecorder},
};

/// Sums all counters or histograms for `name` whose labels contain `labels`.
/// Histograms count samples. Returns `None` when the metric never appeared.
#[cfg(feature = "metrics")]
fn metric_sum(snapshot: &Snapshot, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
    let mut found = false;
    let mut sum = 0u64;
    for (key, _, _, value) in snapshot {
        if key.name() != name {
            continue;
        }
        if !labels.iter().all(|&(k, v)| {
            key.labels()
                .any(|label| label.key() == k && label.value() == v)
        }) {
            continue;
        }
        found = true;
        sum += match value {
            DebugValue::Counter(c) => *c,
            DebugValue::Histogram(h) => h.len() as u64,
            DebugValue::Gauge(_) => panic!("{name} is a gauge"),
        };
    }
    found.then_some(sum)
}

#[cfg(feature = "metrics")]
#[derive(Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
enum MeteredError {
    Application,
    Framework,
}

#[cfg(feature = "metrics")]
impl std::fmt::Display for MeteredError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[cfg(feature = "metrics")]
impl std::error::Error for MeteredError {}

#[cfg(feature = "metrics")]
impl From<ruapc::Error> for MeteredError {
    fn from(_: ruapc::Error) -> Self {
        Self::Framework
    }
}

#[ruapc::service]
trait Prod {
    async fn echo(&self, _: &ruapc::Context, req: &String) -> ruapc::Result<String>;
    /// Reserved for the test that reads the process-wide recorder.
    #[cfg(feature = "metrics")]
    async fn metered(&self, _: &ruapc::Context, req: &String) -> Result<String, MeteredError>;
    /// Returns the remaining request budget in milliseconds
    /// (`u64::MAX` when the request carries none).
    async fn budget(&self, _: &ruapc::Context, req: &()) -> ruapc::Result<u64>;
    async fn sleepy(&self, _: &ruapc::Context, req: &u64) -> ruapc::Result<()>;
    /// Slow on the first call, fast afterwards; returns the call ordinal.
    async fn flaky(&self, _: &ruapc::Context, req: &()) -> ruapc::Result<u64>;
}

#[derive(Default)]
struct ProdImpl {
    sleepy_started: AtomicU64,
    sleepy_finished: AtomicU64,
    flaky_calls: AtomicU64,
}

impl Prod for ProdImpl {
    async fn echo(&self, _: &ruapc::Context, req: &String) -> ruapc::Result<String> {
        Ok(req.clone())
    }

    #[cfg(feature = "metrics")]
    async fn metered(&self, _: &ruapc::Context, req: &String) -> Result<String, MeteredError> {
        match req.as_str() {
            "error" => Err(MeteredError::Application),
            "panic" => panic!("metered handler panic"),
            _ => Ok(req.clone()),
        }
    }

    async fn budget(&self, ctx: &ruapc::Context, (): &()) -> ruapc::Result<u64> {
        Ok(ctx
            .remaining_time()
            .map_or(u64::MAX, |d| u64::try_from(d.as_millis()).unwrap()))
    }

    async fn sleepy(&self, _: &ruapc::Context, req: &u64) -> ruapc::Result<()> {
        self.sleepy_started.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(*req)).await;
        self.sleepy_finished.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn flaky(&self, _: &ruapc::Context, (): &()) -> ruapc::Result<u64> {
        let call = self.flaky_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == 1 {
            tokio::time::sleep(Duration::from_millis(700)).await;
        }
        Ok(call)
    }
}

fn unified_config() -> SocketPoolConfig {
    SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    }
}

fn make_server(service: Arc<ProdImpl>, config: &SocketPoolConfig) -> ruapc::Server {
    let mut router = ruapc::Router::default();
    service.ruapc_export(&mut router);
    ruapc::Server::create(router, config).unwrap()
}

async fn start(config: &SocketPoolConfig) -> (Arc<ProdImpl>, ruapc::Server, SocketAddr) {
    let service = Arc::new(ProdImpl::default());
    let server = make_server(service.clone(), config);
    let addr = SocketAddr::from_str("127.0.0.1:0").unwrap();
    let addr = server.listen(addr).await.unwrap();
    (service, server, addr)
}

/// RPC traffic is observable through a user-installed [`metrics::Recorder`].
#[cfg(feature = "metrics")]
#[tokio::test]
async fn test_metrics_emission() {
    let _ = tracing_subscriber::fmt().try_init();
    // Install the recorder *before* any traffic.
    let recorder = TestRecorder::new();
    recorder.clone().install().expect("install test recorder");

    let config = unified_config();
    let (_service, server, addr) = start(&config).await;

    let client = ruapc::Client::default();
    let ctx = ruapc::Context::create(&config).unwrap();
    let tcp = ctx.with_endpoint(Endpoint::tcp([addr]).unwrap());
    let ws = ctx.with_endpoint(Endpoint::new(Transport::WS, [addr]).unwrap());
    let http_stream = ctx.with_endpoint(Endpoint::new(Transport::HTTP, [addr]).unwrap());
    let request = "x".to_owned();
    for _ in 0..3 {
        assert_eq!(client.metered(&tcp, &request).await.unwrap(), request);
    }
    assert_eq!(client.metered(&ws, &request).await.unwrap(), request);
    assert_eq!(
        client.metered(&http_stream, &request).await.unwrap(),
        request
    );
    assert_eq!(
        client.metered(&tcp, &"error".to_owned()).await,
        Err(MeteredError::Application)
    );
    assert_eq!(
        client.metered(&ws, &"panic".to_owned()).await,
        Err(MeteredError::Framework)
    );

    let unknown_names = ["Unregistered/first", "Unregistered/second"];
    for name in unknown_names {
        let error = client
            .ruapc_raw_call::<(), (), ruapc::Error>(&tcp, &(), None, name)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
    }

    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{addr}/Prod/metered");
    let result = http
        .post(&url)
        .json(&request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Result<String, MeteredError>>()
        .await
        .unwrap();
    assert_eq!(result, Ok(request));
    let result = http
        .post(&url)
        .json(&42)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<ruapc::Result<String>>()
        .await
        .unwrap();
    assert_eq!(result.unwrap_err().kind, ErrorKind::SerdeJsonError);
    let missing = http
        .post(format!("http://{addr}/{}", unknown_names[0]))
        .json(&())
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);

    server.stop();
    server.join().await;
    let snapshot = recorder.snapshot();

    let method = ("method", "Prod/metered");
    for (side, total) in [("client", 7), ("server", 9)] {
        for suffix in ["calls.total", "call.duration.seconds"] {
            let name = format!("ruapc.{side}.{suffix}");
            assert_eq!(
                metric_sum(&snapshot, &name, &[method]),
                Some(total),
                "{name}"
            );
        }
        let inflight = format!("ruapc.{side}.calls.inflight");
        assert!(
            snapshot.iter().any(|(key, _, _, value)| {
                key.name() == inflight
                    && key
                        .labels()
                        .any(|label| (label.key(), label.value()) == method)
                    && matches!(value, DebugValue::Gauge(gauge) if *gauge == 0.0)
            }),
            "{inflight}"
        );
    }
    for (side, transport, status, count) in [
        ("client", "TCP", "ok", 3),
        ("server", "TCP", "ok", 3),
        ("client", "WS", "ok", 1),
        ("server", "WS", "ok", 1),
        ("client", "TCP", "application_error", 1),
        ("server", "TCP", "application_error", 1),
        ("client", "WS", "handler_panic", 1),
        ("server", "WS", "handler_panic", 1),
        ("client", "HTTP", "ok", 1),
        ("server", "HTTP", "ok", 2),
        ("server", "HTTP", "codec_error", 1),
    ] {
        let labels = [method, ("transport", transport), ("status", status)];
        for suffix in ["calls.total", "call.duration.seconds"] {
            let name = format!("ruapc.{side}.{suffix}");
            assert_eq!(
                metric_sum(&snapshot, &name, &labels),
                Some(count),
                "{name} {labels:?}"
            );
        }
    }

    let unknown = [
        ("method", "_OTHER"),
        ("transport", "TCP"),
        ("status", "method_not_found"),
    ];
    for name in [
        "ruapc.server.calls.total",
        "ruapc.server.call.duration.seconds",
    ] {
        assert_eq!(metric_sum(&snapshot, name, &unknown[..1]), Some(2));
        assert_eq!(metric_sum(&snapshot, name, &unknown), Some(2));
    }
    assert!(snapshot.iter().all(|(key, ..)| {
        !key.name().starts_with("ruapc.server.")
            || !key
                .labels()
                .any(|label| label.key() == "method" && unknown_names.contains(&label.value()))
    }));
    assert!(snapshot.iter().any(|(key, _, _, value)| {
        key.name() == "ruapc.connections.active" && matches!(value, DebugValue::Gauge(_))
    }));
}

/// The client's time budget must reach the server and be visible as a
/// deadline in the handler context.
#[tokio::test]
async fn test_deadline_propagation() {
    let _ = tracing_subscriber::fmt().try_init();
    let config = unified_config();
    let (_service, server, addr) = start(&config).await;

    let client = ruapc::Client {
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::tcp([addr]).unwrap());
    let remaining_ms = client.budget(&ctx, &()).await.unwrap();
    assert!(
        remaining_ms > 0 && remaining_ms <= 5000,
        "server should see a deadline derived from the 5s client budget, got {remaining_ms}ms"
    );

    server.stop();
    server.join().await;
}

/// A client timeout must not affect the server-side handler: started
/// requests always run to completion (no mid-flight cancellation).
#[tokio::test]
async fn test_handler_runs_to_completion_after_client_timeout() {
    let _ = tracing_subscriber::fmt().try_init();
    let config = unified_config();
    let (service, server, addr) = start(&config).await;

    let client = ruapc::Client {
        timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::tcp([addr]).unwrap());

    // 1s of work against a 300ms budget: the client times out...
    let err = client.sleepy(&ctx, &1_000).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Timeout);
    assert_eq!(service.sleepy_started.load(Ordering::SeqCst), 1);
    assert_eq!(service.sleepy_finished.load(Ordering::SeqCst), 0);

    // ...but the handler still finishes its work.
    let mut finished = false;
    for _ in 0..50 {
        if service.sleepy_finished.load(Ordering::SeqCst) == 1 {
            finished = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(finished, "handler should have run to completion");

    server.stop();
    server.join().await;
}

/// Response timeouts are surfaced to the caller instead of being retried:
/// whether re-issuing an ambiguously-failed request is safe is application
/// knowledge. The application-level retry (a fresh call) then succeeds on
/// the same context.
#[tokio::test]
async fn test_response_timeout_surfaces_and_application_retry_succeeds() {
    let config = unified_config();
    let (service, server, addr) = start(&config).await;
    let client = ruapc::Client {
        timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::tcp([addr]).unwrap());

    let err = client.flaky(&ctx, &()).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Timeout);
    assert_eq!(service.flaky_calls.load(Ordering::SeqCst), 1);

    // The caller decided the request is safe to re-issue.
    assert_eq!(client.flaky(&ctx, &()).await.unwrap(), 2);
    assert_eq!(service.flaky_calls.load(Ordering::SeqCst), 2);

    server.stop();
    server.join().await;
}

#[tokio::test]
async fn test_connection_acquire_obeys_total_deadline() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_task = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let config = unified_config();
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::new(ruapc::Transport::WS, [addr]).unwrap());
    let client = ruapc::Client {
        timeout: Duration::from_millis(100),
        connect_timeout: Duration::from_millis(100),
        max_retries: 0,
        ..Default::default()
    };

    let started = std::time::Instant::now();
    let err = client.echo(&ctx, &"deadline".to_owned()).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Timeout);
    assert!(started.elapsed() < Duration::from_millis(500));
    accept_task.abort();
}

#[tokio::test]
async fn test_connection_acquire_timeout_fails_over() {
    let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (hanging, reserved_live) = if first.local_addr().unwrap() < second.local_addr().unwrap() {
        (first, second)
    } else {
        (second, first)
    };
    let hanging_addr = hanging.local_addr().unwrap();
    let live_addr = reserved_live.local_addr().unwrap();
    let accept_task = tokio::spawn(async move {
        let (_stream, _) = hanging.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let config = unified_config();
    let server = make_server(Arc::new(ProdImpl::default()), &config);
    drop(reserved_live);
    server.listen(live_addr).await.unwrap();
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::new(ruapc::Transport::WS, [hanging_addr, live_addr]).unwrap());
    let client = ruapc::Client {
        timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(1),
        max_retries: 0,
        ..Default::default()
    };

    assert_eq!(
        client.echo(&ctx, &"failover".to_owned()).await.unwrap(),
        "failover"
    );

    accept_task.abort();
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn test_zero_connect_timeout_reuses_existing_connection() {
    let config = unified_config();
    let (_service, server, addr) = start(&config).await;
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::tcp([addr]).unwrap());
    let request = "existing".to_owned();
    assert_eq!(
        ruapc::Client::default().echo(&ctx, &request).await.unwrap(),
        request
    );

    let client = ruapc::Client {
        connect_timeout: Duration::ZERO,
        ..Default::default()
    };
    assert_eq!(client.echo(&ctx, &request).await.unwrap(), request);

    server.stop();
    server.join().await;
}

#[tokio::test]
async fn test_zero_connect_timeout_reuses_normalized_address_group() {
    let config = unified_config();
    let (_service, server, addr) = start(&config).await;
    let base = ruapc::Context::create(&config).unwrap();
    let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unavailable = unused.local_addr().unwrap();
    drop(unused);
    let request = "existing-group".to_owned();
    let live_ctx = base.with_endpoint(Endpoint::tcp([addr, unavailable]).unwrap());
    assert_eq!(
        ruapc::Client::default()
            .echo(&live_ctx, &request)
            .await
            .unwrap(),
        request
    );

    let ctx = base.with_endpoint(Endpoint::tcp([unavailable, addr, addr]).unwrap());
    let client = ruapc::Client {
        connect_timeout: Duration::ZERO,
        max_retries: 1,
        ..Default::default()
    };
    assert_eq!(client.echo(&ctx, &request).await.unwrap(), request);

    server.stop();
    server.join().await;
}

/// Requests beyond `max_inflight_requests` must be rejected immediately
/// with `Overloaded` instead of queueing up.
#[tokio::test]
async fn test_load_shedding() {
    let _ = tracing_subscriber::fmt().try_init();
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        max_inflight_requests: 2,
        ..Default::default()
    };
    let (_service, server, addr) = start(&config).await;

    let client_config = unified_config();
    let ctx = ruapc::Context::create(&client_config)
        .unwrap()
        .with_endpoint(Endpoint::tcp([addr]).unwrap());

    // Fill the two slots, then hit the cap.
    let occupants: Vec<_> = (0..2)
        .map(|_| {
            let ctx = ctx.clone();
            tokio::spawn(async move {
                let client = ruapc::Client {
                    timeout: Duration::from_secs(10),
                    ..Default::default()
                };
                client.sleepy(&ctx, &2_000).await
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let client = ruapc::Client {
        timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let started = std::time::Instant::now();
    let err = client.echo(&ctx, &"nope".to_string()).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Overloaded, "err={err:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "shedding must reject immediately"
    );

    for occupant in occupants {
        occupant.await.unwrap().unwrap();
    }
    // Capacity freed: requests pass again.
    client.echo(&ctx, &"ok".to_string()).await.unwrap();

    server.stop();
    server.join().await;
}

/// Connection acquisition tries the equivalent addresses of one endpoint.
#[tokio::test]
async fn test_multi_address_failover() {
    let _ = tracing_subscriber::fmt().try_init();
    let config = unified_config();
    let (_service, server, addr) = start(&config).await;

    // A dead address (nothing listens there) plus the live server.
    let dead = SocketAddr::from_str("127.0.0.1:1").unwrap();
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::new(ruapc::Transport::HTTP, [dead, addr]).unwrap());

    let client = ruapc::Client {
        ..Default::default()
    };
    // The first acquisition fails over within the group; later calls reuse
    // its established connection.
    for i in 0..4 {
        let rsp = client.echo(&ctx, &format!("try{i}")).await.unwrap();
        assert_eq!(rsp, format!("try{i}"));
    }

    server.stop();
    server.join().await;
}

/// `max_retries` applies in full to a single-endpoint context, cycling
/// back to the same endpoint (regression: attempts used to be capped by
/// the endpoint count, silently disabling retries for the common
/// single-endpoint case).
#[tokio::test]
async fn test_single_endpoint_uses_full_retry_budget() {
    let _ = tracing_subscriber::fmt().try_init();

    // A raw TCP listener that accepts and immediately closes: the WS
    // handshake fails before the request reaches the wire, so every
    // attempt is a safe, countable connect failure.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let accept_task = tokio::spawn({
        let attempts = attempts.clone();
        async move {
            while let Ok((stream, _)) = listener.accept().await {
                attempts.fetch_add(1, Ordering::SeqCst);
                drop(stream);
            }
        }
    });

    let config = unified_config();
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::new(ruapc::Transport::WS, [addr]).unwrap());
    let client = ruapc::Client {
        max_retries: 3,
        ..Default::default()
    };
    let err = client.echo(&ctx, &"nope".to_string()).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::WebSocketConnectFailed);
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        4,
        "one initial attempt plus max_retries against the same endpoint"
    );
    accept_task.abort();
}

/// A group's established connection remains usable with no connection budget,
/// even though another declared address cannot be reached.
#[tokio::test]
async fn test_multi_address_reuses_connection_without_connect_budget() {
    let config = unified_config();
    let (_service, server, addr) = start(&config).await;
    let dead = SocketAddr::from_str("127.0.0.1:1").unwrap();
    let ctx = ruapc::Context::create(&config)
        .unwrap()
        .with_endpoint(Endpoint::tcp([dead, addr]).unwrap());
    let client = ruapc::Client {
        max_retries: 0,
        ..Default::default()
    };

    assert_eq!(
        client.echo(&ctx, &"probe".to_string()).await.unwrap(),
        "probe"
    );
    let client = ruapc::Client {
        connect_timeout: Duration::ZERO,
        ..client
    };

    for i in 0..4 {
        let value = format!("healthy-{i}");
        assert_eq!(client.echo(&ctx, &value).await.unwrap(), value);
    }

    server.stop();
    server.join().await;
}
