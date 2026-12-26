use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ruapc::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::Barrier;

// ==========================================================================
// Service definition
// ==========================================================================

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct WriteReq {
    data: Vec<u8>,
    #[serde(default)]
    delay_ms: u64,
}

/// Flattens the logical content of buffers into one byte vector.
fn flatten(bufs: &[Buffer]) -> Vec<u8> {
    let mut out = Vec::new();
    for buf in bufs {
        out.extend_from_slice(&buf[..]);
    }
    out
}

#[service]
trait WriteTestService {
    /// Typed contract: the handler transfers `req.data` into the client's
    /// pinned write buffers via `remote_write_all` and replies with the
    /// number of bytes written; the client receives all its buffers back
    /// through `BufferReply`.
    async fn push_data(&self, ctx: &Context, req: &WriteReq) -> ResultBufferReply<u64>;

    /// Writes `req.data` in two vectored ops with the halves swapped in
    /// the destination space, from two server-local source buffers.
    async fn push_swapped(&self, ctx: &Context, req: &WriteReq) -> ResultBufferReply<u64>;

    /// Fulfills the buffer contract without transferring anything.
    async fn push_empty(&self, ctx: &Context, req: &WriteReq) -> ResultBufferReply<u32>;

    /// Never touches buffers; used to simulate a mismatched peer.
    async fn push_nothing(&self, ctx: &Context, req: &WriteReq) -> Result<()>;
}

struct WriteTestImpl;

impl WriteTestService for WriteTestImpl {
    async fn push_data(&self, ctx: &Context, req: &WriteReq) -> ResultBufferReply<u64> {
        if req.delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(req.delay_ms)).await;
        }
        let mut local = ctx.state.buffer_pool.allocate(1024 * 1024).unwrap();
        local[..req.data.len()].copy_from_slice(&req.data);
        local.set_len(req.data.len());
        // Transfer first; the response is decided afterwards.
        let sent = ctx.remote_write_all(&[local]).await?;
        Ok(sent.into_reply(req.data.len() as u64))
    }

    async fn push_swapped(&self, ctx: &Context, req: &WriteReq) -> ResultBufferReply<u64> {
        let total = req.data.len() as u64;
        let half = total / 2;
        // Source space: two server-local buffers split at an odd boundary.
        let first = (req.data.len() / 3).max(1);
        let mut a = ctx.state.buffer_pool.allocate(first).unwrap();
        a[..first].copy_from_slice(&req.data[..first]);
        a.set_len(first);
        let mut b = ctx
            .state
            .buffer_pool
            .allocate(req.data.len() - first)
            .unwrap();
        b[..req.data.len() - first].copy_from_slice(&req.data[first..]);
        b.set_len(req.data.len() - first);

        // src [0, half) -> dst [total-half, total),
        // src [half, total) -> dst [0, total-half).
        let ops = [
            CopyOp::new(0, total - half, half),
            CopyOp::new(half, 0, total - half),
        ];
        let sent = ctx.remote_write(&ops, &[a, b]).await?;
        Ok(sent.into_reply(total))
    }

    async fn push_empty(&self, ctx: &Context, _req: &WriteReq) -> ResultBufferReply<u32> {
        // Nothing to transfer: the explicit no-op witness fulfills the
        // contract without touching the network.
        Ok(ctx.sent_nothing().into_reply(42))
    }

    async fn push_nothing(&self, _ctx: &Context, _req: &WriteReq) -> Result<()> {
        Ok(())
    }
}

/// A client-side trait with the same wire identity ("WriteTestService") but
/// declaring `push_nothing` as `ResultBufferReply`, simulating a mismatched
/// peer whose handler never writes.
mod mismatched {
    use super::*;

    #[service]
    pub trait WriteTestService {
        async fn push_nothing(&self, ctx: &Context, req: &WriteReq) -> ResultBufferReply<()>;
    }
}

// --------------------------------------------------------------------------
// Custom alias + custom error type: the buffer contract is recognized by
// the type system, not by name, so user-defined aliases work.
// --------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct MyError {
    code: u32,
    msg: String,
}

impl std::fmt::Display for MyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MyError({}): {}", self.code, self.msg)
    }
}

impl std::error::Error for MyError {}

impl From<Error> for MyError {
    fn from(e: Error) -> Self {
        Self {
            code: 500,
            msg: e.to_string(),
        }
    }
}

/// A fully user-defined alias: custom name, custom error type.
type MyFetchResult = std::result::Result<BufferReply<u64>, MyError>;

#[service]
trait AliasService {
    async fn fetch(&self, ctx: &Context, req: &WriteReq) -> MyFetchResult;
}

struct AliasImpl;

impl AliasService for AliasImpl {
    async fn fetch(&self, ctx: &Context, req: &WriteReq) -> MyFetchResult {
        let mut buf = ctx
            .state
            .buffer_pool
            .allocate(req.data.len().max(1))
            .unwrap();
        buf[..req.data.len()].copy_from_slice(&req.data);
        buf.set_len(req.data.len());
        let pushed = buf.len() as u64;
        let sent = ctx.remote_write_all(&[buf]).await?;
        Ok(sent.into_reply(pushed))
    }
}

// ==========================================================================
// Test framework
// ==========================================================================

struct TestCase {
    /// Data the server should write into the client's buffers.
    data: &'static [u8],
    /// Logical lengths of the client-provided write buffers; their sum is
    /// the write space size and must be >= `data.len()`.
    write_splits: &'static [usize],
    /// Server-side delay before performing remote_write (ms).
    delay_ms: u64,
    /// Client timeout duration.
    client_timeout: Duration,
    /// Endpoint scheme, including the bootstrap transport for RDMA.
    scheme: &'static str,
    /// Which method to call.
    method: Method,
    /// Expected outcome.
    expect: Expected,
}

enum Method {
    PushData,
    PushSwapped,
}

enum Expected {
    /// Expect success; the write space must start with `data` (and the
    /// response must report `data.len()` bytes written).
    Ok,
    /// Expect success with the halves of `data` swapped in the space.
    OkSwapped,
    /// Expect failure with this error kind.
    Err(ErrorKind),
}

async fn run_test(tc: TestCase) {
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let mut router = Router::default();
    Arc::new(WriteTestImpl).ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let server = Arc::new(server);
    let addr = std::net::SocketAddr::from_str("0.0.0.0:0").unwrap();
    let addr = server.clone().listen(addr).await.unwrap();
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("{}://{addr}", tc.scheme).parse().unwrap());

    let client = Client {
        timeout: tc.client_timeout,
        ..Default::default()
    };
    let req = WriteReq {
        data: tc.data.to_vec(),
        delay_ms: tc.delay_ms,
    };

    // Pre-provide the destination buffers; ownership moves into the call
    // and every buffer comes back through the `BufferReply` result.
    assert!(tc.write_splits.iter().sum::<usize>() >= tc.data.len());
    let mut write_bufs = Vec::new();
    for &split in tc.write_splits {
        let mut buf = ctx.state.buffer_pool.allocate(split.max(1)).unwrap();
        buf.set_len(split);
        write_bufs.push(buf);
    }

    let c = client.with_write_buffers(write_bufs);
    let result: Result<BufferReply<u64>> = match tc.method {
        Method::PushData => c.push_data(&ctx, &req).await,
        Method::PushSwapped => c.push_swapped(&ctx, &req).await,
    };

    match tc.expect {
        Expected::Ok => {
            let (written, buffers) = result.unwrap().into_parts();
            let buffers = buffers.into_available().expect("destinations available");
            assert_eq!(written, tc.data.len() as u64);
            assert_eq!(buffers.len(), tc.write_splits.len());
            let space = flatten(&buffers);
            assert_eq!(&space[..tc.data.len()], tc.data);
        }
        Expected::OkSwapped => {
            let (written, buffers) = result.unwrap().into_parts();
            let buffers = buffers.into_available().expect("destinations available");
            assert_eq!(written, tc.data.len() as u64);
            let half = tc.data.len() / 2;
            let mut swapped = tc.data[half..].to_vec();
            swapped.extend_from_slice(&tc.data[..half]);
            let space = flatten(&buffers);
            assert_eq!(&space[..tc.data.len()], &swapped[..]);
        }
        Expected::Err(expected_kind) => {
            let err = result.unwrap_err();
            assert_eq!(err.kind, expected_kind);
        }
    }

    // Allow server to finish processing before shutdown.
    if tc.delay_ms > tc.client_timeout.as_millis() as u64 {
        tokio::time::sleep(Duration::from_millis(tc.delay_ms + 100)).await;
    }

    server.stop();
    tokio::time::timeout(Duration::from_secs(30), server.join())
        .await
        .unwrap();
}

// ==========================================================================
// Tests
// ==========================================================================

#[tokio::test]
async fn test_tcp_remote_write() {
    run_test(TestCase {
        data: b"Hello, Remote Write!",
        write_splits: &[1024],
        delay_ms: 0,
        client_timeout: Duration::from_secs(5),
        scheme: "tcp",
        method: Method::PushData,
        expect: Expected::Ok,
    })
    .await;
}

#[tokio::test]
async fn test_tcp_remote_write_multi_buffer() {
    run_test(TestCase {
        data: b"a write space made of several client buffers",
        write_splits: &[10, 0, 25, 100],
        delay_ms: 0,
        client_timeout: Duration::from_secs(5),
        scheme: "tcp",
        method: Method::PushData,
        expect: Expected::Ok,
    })
    .await;
}

#[tokio::test]
async fn test_tcp_remote_write_vectored() {
    run_test(TestCase {
        data: b"0123456789abcdefghij",
        write_splits: &[7, 13],
        delay_ms: 0,
        client_timeout: Duration::from_secs(5),
        scheme: "tcp",
        method: Method::PushSwapped,
        expect: Expected::OkSwapped,
    })
    .await;
}

#[tokio::test]
async fn test_tcp_remote_write_timeout() {
    run_test(TestCase {
        data: b"timeout-write",
        write_splits: &[64],
        delay_ms: 200,
        client_timeout: Duration::from_millis(100),
        scheme: "tcp",
        method: Method::PushData,
        expect: Expected::Err(ErrorKind::Timeout),
    })
    .await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_remote_write() {
    run_test(TestCase {
        data: b"Hello, RDMA Remote Write!",
        write_splits: &[1024],
        delay_ms: 0,
        client_timeout: Duration::from_secs(5),
        scheme: "tcp+rdma",
        method: Method::PushData,
        expect: Expected::Ok,
    })
    .await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_remote_write_multi_buffer() {
    run_test(TestCase {
        data: &[0x3c; 200 * 1024],
        write_splits: &[64 * 1024, 96 * 1024, 64 * 1024],
        delay_ms: 0,
        client_timeout: Duration::from_secs(5),
        scheme: "tcp+rdma",
        method: Method::PushData,
        expect: Expected::Ok,
    })
    .await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_remote_write_vectored() {
    run_test(TestCase {
        data: b"0123456789abcdefghijklmnopqrstuv",
        write_splits: &[11, 21],
        delay_ms: 0,
        client_timeout: Duration::from_secs(5),
        scheme: "tcp+rdma",
        method: Method::PushSwapped,
        expect: Expected::OkSwapped,
    })
    .await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_remote_write_timeout() {
    run_test(TestCase {
        data: b"rdma-timeout-write",
        write_splits: &[64],
        delay_ms: 200,
        client_timeout: Duration::from_millis(100),
        scheme: "tcp+rdma",
        method: Method::PushData,
        expect: Expected::Err(ErrorKind::Timeout),
    })
    .await;
}

#[service]
trait RangeService {
    async fn fetch_range(&self, ctx: &Context, offset: &u64) -> ResultBufferReply<()>;
}

struct SharedSource {
    buffers: OnceLock<[Buffer; 2]>,
    ready: Barrier,
}

impl RangeService for SharedSource {
    async fn fetch_range(&self, ctx: &Context, offset: &u64) -> ResultBufferReply<()> {
        let ops = [CopyOp::new(*offset, 1, 5)];
        let cloned = ctx.clone();
        let write = cloned.remote_write(&ops, self.buffers.get().unwrap());
        // Both requests hold a borrow of the same buffers before either can finish.
        self.ready.wait().await;
        Ok(write.await?.into_reply(()))
    }
}

async fn check_range(ctx: &Context, offset: u64, expected: Option<&[u8]>) {
    let client = Client {
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let mut dst = ctx.state.buffer_pool.allocate(7).unwrap();
    dst.set_len(7);
    dst.fill(b'.');
    let result = client
        .with_write_buffer_mut(&mut dst)
        .fetch_range(ctx, &offset)
        .await;
    match expected {
        Some(bytes) => {
            result.unwrap();
            assert_eq!(dst.as_slice(), bytes);
        }
        None => {
            assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidCopyOp);
            assert_eq!(dst.as_slice(), b".......");
        }
    }
}

async fn check_shared_source(
    scheme: &str,
    server_cfg: &SocketPoolConfig,
    client_cfg: &SocketPoolConfig,
) {
    let source = Arc::new(SharedSource {
        buffers: OnceLock::new(),
        ready: Barrier::new(2),
    });
    let mut router = Router::default();
    source.clone().ruapc_export(&mut router);
    let server = Server::create(router, server_cfg).unwrap();
    let buffers = [b"abc".as_slice(), b"defgh"].map(|bytes| {
        let mut buf = server.state().buffer_pool.allocate(bytes.len()).unwrap();
        buf.set_len(bytes.len());
        buf.copy_from_slice(bytes);
        buf
    });
    source.buffers.set(buffers).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let connect = || {
        Context::create(client_cfg)
            .unwrap()
            .with_endpoint(format!("{scheme}://{addr}").parse().unwrap())
    };
    let (a, b) = (connect(), connect());

    // One range crosses a buffer boundary while the other runs past the end.
    tokio::join!(
        check_range(&a, 1, Some(b".bcdef.")),
        check_range(&b, 4, None)
    );
    // Both clients reuse the same source after the failed request.
    tokio::join!(
        check_range(&a, 2, Some(b".cdefg.")),
        check_range(&b, 0, Some(b".abcde."))
    );
    assert_eq!(flatten(source.buffers.get().unwrap()), b"abcdefgh");
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn concurrent_stream_writes_borrow_one_source() {
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..SocketPoolConfig::stream_only()
    };
    for scheme in ["tcp", "ws", "http"] {
        check_shared_source(scheme, &config, &config).await;
    }
}

#[cfg(feature = "rdma")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_rdma_writes_borrow_one_source() {
    let config = SocketPoolConfig::default();
    check_shared_source("tcp+rdma", &config, &config).await;
}

#[cfg(all(feature = "rdma", target_os = "linux"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_managed_writes_borrow_one_source() {
    let config = ruapc::managed::test_utils::config();
    let daemon =
        ruapc::managed::test_utils::Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    check_shared_source("tcp+rdma", &config, &daemon.client_config()).await;
}

/// Spawns a server and returns (server, client ctx).
async fn setup(scheme: &str) -> (Arc<Server>, Context) {
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let mut router = Router::default();
    WriteTestService::ruapc_export(Arc::new(WriteTestImpl), &mut router);
    AliasService::ruapc_export(Arc::new(AliasImpl), &mut router);
    let server = Arc::new(Server::create(router, &config).unwrap());
    let addr = std::net::SocketAddr::from_str("0.0.0.0:0").unwrap();
    let addr = server.clone().listen(addr).await.unwrap();
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("{scheme}://{addr}").parse().unwrap());
    (server, ctx)
}

/// A handler branch with no payload uses `sent_nothing()`: no transfer
/// takes place, and the client's buffers come back untouched.
#[tokio::test]
async fn test_tcp_reply_without_transfer() {
    run_empty_test("tcp").await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_reply_without_transfer() {
    run_empty_test("tcp+rdma").await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn rdma_checks_local_write_registration_before_sending() {
    let (server, ctx) = setup("tcp+rdma").await;
    let client = Client::default();
    let mut unregistered = BufferPool::new(Vec::new()).allocate(4).unwrap();
    unregistered.set_len(4);
    unregistered.copy_from_slice(b"keep");
    let wrapper = client.with_write_buffers(vec![unregistered]);
    // The handler would succeed without issuing a READ.
    let req = WriteReq {
        data: vec![],
        delay_ms: 0,
    };
    let error = wrapper.push_empty(&ctx, &req).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::InvalidArgument);
    let buffers = wrapper.take_write_buffers().into_available().unwrap();
    assert_eq!(buffers[0].as_slice(), b"keep");
    server.stop();
    server.join().await;
}

async fn run_empty_test(scheme: &str) {
    let (server, ctx) = setup(scheme).await;
    let client = Client::default();
    let req = WriteReq {
        data: vec![],
        delay_ms: 0,
    };

    // With write buffers attached: they come back untouched.
    let mut buf = ctx.state.buffer_pool.allocate(64 * 1024).unwrap();
    buf[..4].copy_from_slice(b"keep");
    buf.set_len(4);
    let (rsp, buffers) = client
        .with_write_buffers(vec![buf])
        .push_empty(&ctx, &req)
        .await
        .unwrap()
        .into_parts();
    let buffers = buffers.into_available().expect("destinations available");
    assert_eq!(rsp, 42);
    assert_eq!(buffers.len(), 1);
    assert_eq!(&buffers[0][..], b"keep");

    // Without write buffers: no attachment, distinct from an attached empty set.
    let (rsp, buffers) = client.push_empty(&ctx, &req).await.unwrap().into_parts();
    assert_eq!(rsp, 42);
    assert!(matches!(buffers, BufferAvailability::NotAttached));

    let (rsp, buffers) = client
        .with_write_buffers(Vec::new())
        .push_empty(&ctx, &req)
        .await
        .unwrap()
        .into_parts();
    assert_eq!(rsp, 42);
    assert!(matches!(buffers, BufferAvailability::Available(ref buffers) if buffers.is_empty()));

    // A zero-length set has no remote write space, even when the buffers
    // have backing storage. An empty sentinel needs no RDMA registration.
    let mut destination = ctx.state.buffer_pool.allocate(64).unwrap();
    destination.set_len(0);
    let ptr = destination.as_ptr();
    let wrapper =
        client.with_write_buffers(vec![Buffer::empty(&ctx.state.buffer_pool), destination]);
    let error = wrapper.push_data(&ctx, &req).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::MissingBufferInfo);
    let buffers = wrapper.take_write_buffers().into_available().unwrap();
    assert_eq!(buffers.len(), 2);
    assert_eq!(buffers[0].capacity(), 0);
    assert_eq!(buffers[1].as_ptr(), ptr);
    assert_eq!(buffers[1].len(), 0);

    server.stop();
    server.join().await;
}

/// Writing without client-attached write buffers fails with
/// `MissingBufferInfo` (surfaced through the RPC response).
#[tokio::test]
async fn test_tcp_write_without_attached_buffers_fails() {
    let (server, ctx) = setup("tcp").await;
    let client = Client::default();
    let req = WriteReq {
        data: b"data".to_vec(),
        delay_ms: 0,
    };
    let err = client.push_data(&ctx, &req).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::MissingBufferInfo);
    server.stop();
    server.join().await;
}

/// Writing more than the client's write space holds fails with
/// `InvalidCopyOp`.
#[tokio::test]
async fn test_tcp_write_space_too_small_fails() {
    let (server, ctx) = setup("tcp").await;
    let client = Client::default();
    let req = WriteReq {
        data: vec![0x77; 256],
        delay_ms: 0,
    };
    let mut buf = ctx.state.buffer_pool.allocate(64 * 1024).unwrap();
    buf.set_len(16); // space smaller than the payload
    let wrapper = client.with_write_buffers(vec![buf]);
    let err = wrapper.push_data(&ctx, &req).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidCopyOp);
    // The attached buffers are recoverable after the failed call.
    let recovered = wrapper
        .take_write_buffers()
        .into_available()
        .expect("buffers recoverable");
    assert_eq!(recovered.len(), 1);
    server.stop();
    server.join().await;
}

/// A peer whose handler never writes is indistinguishable from one that
/// wrote nothing: the client simply gets its buffers back untouched.
#[tokio::test]
async fn test_tcp_no_write_returns_buffers_untouched() {
    let (server, ctx) = setup("tcp").await;
    let client = Client::default();
    let req = WriteReq {
        data: vec![],
        delay_ms: 0,
    };

    let mut buf = ctx.state.buffer_pool.allocate(64 * 1024).unwrap();
    buf.set_len(8);
    let wrapper = client.with_write_buffers(vec![buf]);
    let ((), buffers) = mismatched::WriteTestService::push_nothing(&wrapper, &ctx, &req)
        .await
        .unwrap()
        .into_parts();
    let buffers = buffers.into_available().expect("destinations available");
    assert_eq!(buffers.len(), 1);

    server.stop();
    server.join().await;
}

/// Lent write buffers stay in the caller's slots: every returned call has
/// moved the originals back, on success and on error.
#[tokio::test]
async fn test_tcp_lent_write_buffers() {
    run_lent_test("tcp").await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_lent_write_buffers() {
    run_lent_test("tcp+rdma").await;
}

async fn run_lent_test(scheme: &str) {
    fn assert_send<T: Send>(_: &T) {}

    let (server, ctx) = setup(scheme).await;
    let client = Client::default();
    let mut slots = [(); 2].map(|()| {
        let mut buffer = ctx.state.buffer_pool.allocate(64 * 1024).unwrap();
        buffer.set_len(16);
        buffer
    });
    let pointers = slots.each_ref().map(Buffer::as_ptr);
    {
        let wrapper = client.with_write_buffers_mut(&mut slots);
        // The same slots serve consecutive calls.
        for fill in [1, 2] {
            let req = WriteReq {
                data: vec![fill; 24],
                delay_ms: 0,
            };
            let call = wrapper.push_data(&ctx, &req);
            assert_send(&call);
            let (written, destinations) = call.await.unwrap().into_parts();
            assert_eq!(written, 24);
            assert!(matches!(destinations, BufferAvailability::NotAttached));
        }
        // A payload larger than the lent space fails without writing.
        let req = WriteReq {
            data: vec![3; 64],
            delay_ms: 0,
        };
        let err = wrapper.push_data(&ctx, &req).await.unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidCopyOp);
    }
    assert_eq!(slots.each_ref().map(Buffer::as_ptr), pointers);
    assert_eq!(slots.each_ref().map(Buffer::len), [16, 16]);
    // The failed call left the second call's bytes in place.
    assert_eq!(flatten(&slots)[..24], [2; 24]);

    server.stop();
    server.join().await;
}

/// The buffer contract works through user-defined aliases and custom error
/// types: recognition is by type identity, not by name.
#[tokio::test]
async fn test_custom_alias_and_error_type() {
    let (server, ctx) = setup("tcp").await;
    let client = Client::default();
    let req = WriteReq {
        data: b"alias + custom error".to_vec(),
        delay_ms: 0,
    };

    let mut buf = ctx.state.buffer_pool.allocate(64 * 1024).unwrap();
    buf.set_len(req.data.len());
    let (len, buffers) = client
        .with_write_buffers(vec![buf])
        .fetch(&ctx, &req)
        .await
        .unwrap()
        .into_parts();
    let buffers = buffers.into_available().expect("destinations available");
    assert_eq!(len, req.data.len() as u64);
    assert_eq!(&flatten(&buffers)[..], &req.data[..]);

    server.stop();
    server.join().await;
}

/// Upload and download in one call: read buffers and write buffers
/// attached to the same request.
#[tokio::test]
async fn test_tcp_read_and_write_in_one_call() {
    run_roundtrip_test("tcp").await;
}

#[cfg(feature = "rdma")]
#[tokio::test]
async fn test_rdma_read_and_write_in_one_call() {
    run_roundtrip_test("tcp+rdma").await;
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct EchoReq {}

#[service]
trait EchoBufService {
    /// Reads the client's read space and writes it back (reversed) into
    /// the client's write space.
    async fn echo_reversed(&self, ctx: &Context, req: &EchoReq) -> ResultBufferReply<u64>;
}

struct EchoBufImpl;

impl EchoBufService for EchoBufImpl {
    async fn echo_reversed(&self, ctx: &Context, _req: &EchoReq) -> ResultBufferReply<u64> {
        let local = ctx.remote_read_all().await?;
        let mut data = flatten(&local);
        drop(local);
        data.reverse();
        let mut out = ctx
            .state
            .buffer_pool
            .allocate(data.len().max(1))
            .map_err(|e| Error::new(ErrorKind::InvalidArgument, e.to_string()))?;
        out[..data.len()].copy_from_slice(&data);
        out.set_len(data.len());
        let sent = ctx.remote_write_all(&[out]).await?;
        Ok(sent.into_reply(data.len() as u64))
    }
}

async fn run_roundtrip_test(scheme: &str) {
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let mut router = Router::default();
    EchoBufService::ruapc_export(Arc::new(EchoBufImpl), &mut router);
    let server = Arc::new(Server::create(router, &config).unwrap());
    let addr = std::net::SocketAddr::from_str("0.0.0.0:0").unwrap();
    let addr = server.clone().listen(addr).await.unwrap();
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("{scheme}://{addr}").parse().unwrap());
    let client = Client::default();

    // Exercise both attachment limits in one call. A distinct value in each
    // source makes missing or reordered regions visible in the echoed bytes.
    let mut sources = Vec::with_capacity(MAX_REGIONS);
    let mut destinations = Vec::with_capacity(MAX_REGIONS);
    for index in 0..MAX_REGIONS {
        let bytes = u16::try_from(index).unwrap().to_be_bytes();
        let mut source = ctx.state.buffer_pool.allocate(bytes.len()).unwrap();
        source.set_len(bytes.len());
        source.copy_from_slice(&bytes);
        sources.push(source);

        let mut destination = ctx.state.buffer_pool.allocate(bytes.len()).unwrap();
        destination.set_len(bytes.len());
        destinations.push(destination);
    }
    let mut expected = flatten(&sources);
    expected.reverse();

    let (written, buffers) = client
        .with_read_buffers(&sources)
        .with_write_buffers(destinations)
        .echo_reversed(&ctx, &EchoReq {})
        .await
        .unwrap()
        .into_parts();
    let buffers = buffers.into_available().expect("destinations available");
    assert_eq!(written, expected.len() as u64);
    assert_eq!(buffers.len(), MAX_REGIONS);
    assert_eq!(flatten(&buffers), expected);

    server.stop();
    server.join().await;
}
