#![forbid(unsafe_code)]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use ruapc::{
    Buffer, Client, Context, Endpoint, ErrorKind, ListenMode, Result, ResultBufferReply, Router,
    Server, SocketPoolConfig, Transport,
};
use schemars::JsonSchema;
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::sync::Notify;

const INLINE_LIMIT: u32 = 16 * 1024;
const LARGE_SIZE: usize = 1024 * 1024;
const ATTACHMENT_SIZE: usize = 256 * 1024;
const TEST_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
struct Blob {
    data: String,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
struct Digest {
    len: usize,
    checksum: u64,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
struct Download {
    len: usize,
    seed: u8,
}

/// A MessagePack array of patterned strings. Generate and verify one element
/// at a time so the test itself never holds a second full-sized value.
#[derive(Debug, JsonSchema, PartialEq, Eq)]
struct PatternedBody(#[schemars(with = "Vec<String>")] u64);

impl PatternedBody {
    // All samples use array16 and str32, including the final string.
    const ARRAY_HEADER: u64 = 3;
    const STRING_HEADER: usize = 5;
    const ELEMENT: usize = ruapc_wire::BODY_CHUNK_SIZE;

    fn text(index: usize, len: usize) -> String {
        let pattern = format!("RuaPC-{index:04x}/");
        let mut text = pattern.repeat(len.div_ceil(pattern.len()));
        text.truncate(len);
        text
    }
}

impl Serialize for PatternedBody {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut remaining = self.0 - Self::ARRAY_HEADER;
        let count = remaining.div_ceil(Self::ELEMENT as u64) as usize;
        assert!((16..=u16::MAX as usize).contains(&count));
        let mut seq = serializer.serialize_seq(Some(count))?;
        for index in 0..count {
            let bytes = remaining.min(Self::ELEMENT as u64) as usize;
            let len = bytes - Self::STRING_HEADER;
            assert!(len > u16::MAX as usize);
            seq.serialize_element(&Self::text(index, len))?;
            remaining -= bytes as u64;
        }
        seq.end()
    }
}

impl<'de> Deserialize<'de> for PatternedBody {
    fn deserialize<D: Deserializer<'de>>(de: D) -> std::result::Result<Self, D::Error> {
        struct CheckStrings;
        impl<'de> Visitor<'de> for CheckStrings {
            type Value = PatternedBody;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an ordered array of patterned strings")
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let count = seq
                    .size_hint()
                    .ok_or_else(|| A::Error::custom("missing array length"))?;
                let mut bytes = PatternedBody::ARRAY_HEADER;
                for index in 0..count {
                    let text = seq
                        .next_element::<String>()?
                        .ok_or_else(|| A::Error::custom("missing string"))?;
                    let len = text.len();
                    if !(u16::MAX as usize + 1
                        ..=PatternedBody::ELEMENT - PatternedBody::STRING_HEADER)
                        .contains(&len)
                        || (index + 1 < count
                            && len != PatternedBody::ELEMENT - PatternedBody::STRING_HEADER)
                        || text != PatternedBody::text(index, len)
                    {
                        return Err(A::Error::custom(format!(
                            "incorrect body at string {index}"
                        )));
                    }
                    bytes += (len + PatternedBody::STRING_HEADER) as u64;
                }
                Ok(PatternedBody(bytes))
            }
        }
        de.deserialize_seq(CheckStrings)
    }
}

fn blob(len: usize, seed: u8) -> Blob {
    // Include JSON escapes so its serialized length differs from the logical
    // string length, while keeping the data identical across both codecs.
    let data = (0..len)
        .map(|index| char::from(b' ' + ((index * 17 + usize::from(seed)) % 95) as u8))
        .collect();
    Blob { data }
}

fn digest(data: &[u8]) -> Digest {
    let checksum = data.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    Digest {
        len: data.len(),
        checksum,
    }
}

fn flatten(buffers: &[Buffer]) -> Vec<u8> {
    buffers
        .iter()
        .flat_map(|buffer| buffer.iter().copied())
        .collect()
}

fn assert_no_attachments(ctx: &Context) {
    assert!(ctx.msg_meta().read_regions.is_empty());
    assert_eq!(ctx.msg_meta().write_len, 0);
}

#[ruapc::service]
trait LargePayloadService {
    async fn upload(&self, ctx: &Context, req: &Blob) -> Result<Digest>;
    async fn download(&self, ctx: &Context, req: &Download) -> Result<Blob>;
    async fn echo(&self, ctx: &Context, req: &Blob) -> Result<Blob>;
    async fn exchange_attached(&self, ctx: &Context, req: &Blob) -> ResultBufferReply<Blob>;
    async fn callback(&self, ctx: &Context, req: &Blob) -> Result<Blob>;
    async fn hold(&self, ctx: &Context, req: &Blob) -> Result<Blob>;
    async fn upload_pattern(&self, ctx: &Context, req: &PatternedBody) -> Result<u64>;
    async fn download_pattern(&self, ctx: &Context, encoded_bytes: &u64) -> Result<PatternedBody>;
}

#[derive(Default)]
struct LargePayloadServiceImpl {
    hold_entered: Notify,
    hold_release: Notify,
    hold_finished: Notify,
    hold_calls: AtomicUsize,
}

impl LargePayloadService for LargePayloadServiceImpl {
    async fn upload_pattern(&self, ctx: &Context, req: &PatternedBody) -> Result<u64> {
        // The delivery request carries the body regions and the inner message's read attachments.
        // Echo the attachments independently so losing either list is visible.
        assert_eq!(ctx.remote_read_space()?.region_count(), ruapc::MAX_REGIONS);
        let attachments = ctx.remote_read_all().await?;
        ctx.remote_write_all(&attachments).await?;
        Ok(req.0)
    }

    async fn download_pattern(&self, _: &Context, encoded_bytes: &u64) -> Result<PatternedBody> {
        Ok(PatternedBody(*encoded_bytes))
    }

    async fn upload(&self, ctx: &Context, req: &Blob) -> Result<Digest> {
        assert_no_attachments(ctx);
        Ok(digest(req.data.as_bytes()))
    }

    async fn download(&self, ctx: &Context, req: &Download) -> Result<Blob> {
        assert_no_attachments(ctx);
        Ok(blob(req.len, req.seed))
    }

    async fn echo(&self, ctx: &Context, req: &Blob) -> Result<Blob> {
        assert_no_attachments(ctx);
        Ok(req.clone())
    }

    async fn exchange_attached(&self, ctx: &Context, req: &Blob) -> ResultBufferReply<Blob> {
        // Transport payload regions must never replace application attachments.
        assert_eq!(ctx.msg_meta().read_regions.len(), 2);
        assert_eq!(ctx.remote_write_len()?, ATTACHMENT_SIZE as u64);
        let buffers = ctx.remote_read_all().await?;
        let mut data = flatten(&buffers);
        drop(buffers);
        data.reverse();
        let mut source = ctx.state.buffer_pool.allocate(data.len()).unwrap();
        source[..data.len()].copy_from_slice(&data);
        source.set_len(data.len());
        let sent = ctx.remote_write_all(&[source]).await?;
        Ok(sent.into_reply(req.clone()))
    }

    async fn callback(&self, ctx: &Context, req: &Blob) -> Result<Blob> {
        assert_no_attachments(ctx);
        // Exercise a different codec for the nested call and the outer reply.
        let nested_msgpack = ctx.msg_meta().payload_format() == ruapc_wire::PayloadFormat::Json;
        client(nested_msgpack).bounce(ctx, req).await
    }

    async fn hold(&self, ctx: &Context, req: &Blob) -> Result<Blob> {
        assert_no_attachments(ctx);
        self.hold_calls.fetch_add(1, Ordering::SeqCst);
        self.hold_entered.notify_one();
        self.hold_release.notified().await;
        self.hold_finished.notify_one();
        Ok(req.clone())
    }
}

#[ruapc::service]
trait LargePayloadCallback {
    async fn bounce(&self, ctx: &Context, req: &Blob) -> Result<Blob>;
}

struct LargePayloadCallbackImpl;

impl LargePayloadCallback for LargePayloadCallbackImpl {
    async fn bounce(&self, ctx: &Context, req: &Blob) -> Result<Blob> {
        assert_no_attachments(ctx);
        Ok(req.clone())
    }
}

fn config() -> SocketPoolConfig {
    let mut config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let rdma = config.rdma.as_mut().unwrap();
    rdma.connection.max_msg_size = INLINE_LIMIT;
    rdma.connection.recv_queue_len = 4;
    rdma.polling.dispatch_workers = 1;
    rdma.remote_memory.bandwidth_limit_ratio = 0.0;
    rdma.maintenance.interval_ms = 0;
    config
}

fn client(use_msgpack: bool) -> Client {
    Client {
        use_msgpack,
        timeout: TEST_TIMEOUT,
        max_retries: 0,
        ..Default::default()
    }
}

async fn setup(config: &SocketPoolConfig) -> (Arc<LargePayloadServiceImpl>, Server, Context) {
    setup_with_client(config, config).await
}

async fn setup_with_client(
    server_config: &SocketPoolConfig,
    client_config: &SocketPoolConfig,
) -> (Arc<LargePayloadServiceImpl>, Server, Context) {
    let mut callbacks = Router::default();
    Arc::new(LargePayloadCallbackImpl).ruapc_export(&mut callbacks);
    setup_with_callbacks(server_config, client_config, callbacks).await
}

async fn setup_with_callbacks(
    server_config: &SocketPoolConfig,
    client_config: &SocketPoolConfig,
    callbacks: Router,
) -> (Arc<LargePayloadServiceImpl>, Server, Context) {
    let service = Arc::new(LargePayloadServiceImpl::default());
    let mut router = Router::default();
    service.clone().ruapc_export(&mut router);
    let server = Server::create(router, server_config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let ctx = Context::create_with_router(callbacks, client_config)
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    (service, server, ctx)
}

async fn stop(server: Server, ctx: Context) {
    drop(ctx);
    server.stop();
    tokio::time::timeout(Duration::from_secs(5), server.join())
        .await
        .expect("RDMA server must stop promptly after large transfers");
}

async fn reserved_calls_preserve_qp(network: &SocketPoolConfig, sdk: &SocketPoolConfig) {
    use ruapc::RawCall;
    use ruapc_wire::frame::{DELIVER_METHOD, VALIDATE_METHOD};

    let (_, server, ctx) = setup_with_client(network, sdk).await;
    let client = client(true);
    let echo = blob(64, 7);
    assert_eq!(client.echo(&ctx, &echo).await.unwrap(), echo);
    let before = server.state().rdma_path_report().await.unwrap().paths;
    assert_eq!(before.len(), 1);
    let source = ctx.state.buffer_pool.allocate(64).unwrap();
    for method in [DELIVER_METHOD, VALIDATE_METHOD] {
        let error = ruapc::call_json(&client, &ctx, method, &serde_json::Value::Null)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        // Managed clients can use the cached template for the ordinary call.
        // Adding a memory attachment always sends the request through a worker.
        let error = client
            .ruapc_raw_call::<(), (), ruapc::Error>(&ctx, &(), None, method)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        let error = client
            .with_read_buffer(&source)
            .ruapc_raw_call::<(), (), ruapc::Error>(&ctx, &(), None, method)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
    }
    assert_eq!(client.echo(&ctx, &echo).await.unwrap(), echo);
    let after = server.state().rdma_path_report().await.unwrap().paths;
    assert_eq!(after.len(), 1);
    assert!(after[0].healthy);
    assert_eq!(after[0].session_id, before[0].session_id);
    assert_eq!(after[0].qp_num, before[0].qp_num);
    stop(server, ctx).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reserved_delivery_methods_fail_locally_and_keep_the_qp_usable() {
    let mut network = config();
    let peers = &mut network.rdma.as_mut().unwrap().peers;
    peers.connections_per_peer = 1;
    peers.connections_per_remote_nic = 0;
    reserved_calls_preserve_qp(&network, &network).await;
    #[cfg(target_os = "linux")]
    {
        let daemon =
            ruapc::managed::test_utils::Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &network).await;
        reserved_calls_preserve_qp(&network, &daemon.client_config()).await;
    }
}

async fn request_response_and_echo(use_msgpack: bool) {
    let (_, server, ctx) = setup(&config()).await;
    let client = client(use_msgpack);
    let request = blob(LARGE_SIZE, 7);

    // Each direction is exercised independently, followed by a call with
    // large payloads in both directions and an inline call on the same QP.
    assert_eq!(
        client.upload(&ctx, &request).await.unwrap(),
        digest(request.data.as_bytes())
    );
    assert_eq!(
        client
            .download(
                &ctx,
                &Download {
                    len: LARGE_SIZE,
                    seed: 23
                }
            )
            .await
            .unwrap(),
        blob(LARGE_SIZE, 23)
    );
    assert_eq!(client.echo(&ctx, &request).await.unwrap(), request);
    let inline = blob(31, 99);
    assert_eq!(client.echo(&ctx, &inline).await.unwrap(), inline);
    stop(server, ctx).await;
}

#[tokio::test]
async fn msgpack_large_request_response_and_echo() {
    request_response_and_echo(true).await;
}

#[tokio::test]
async fn json_large_request_response_and_echo() {
    request_response_and_echo(false).await;
}

#[tokio::test]
async fn dynamic_json_uses_inline_and_multi_block_rdma_with_a_typed_client() {
    let (_, server, ctx) = setup(&config()).await;
    let client = client(true);
    for len in [16, ruapc_wire::BODY_CHUNK_SIZE + 1] {
        let input = blob(len, 7);
        let request = serde_json::to_value(&input).unwrap();
        let reply = ruapc::call_json(&client, &ctx, "LargePayloadService/echo", &request)
            .await
            .unwrap();
        assert!(reply.is_ok());
        assert_eq!(
            serde_json::from_str::<Result<Blob>>(&reply.body)
                .unwrap()
                .unwrap(),
            input
        );
    }
    let missing = ruapc::call_json(
        &client,
        &ctx,
        "LargePayloadService/missing",
        &serde_json::Value::Null,
    )
    .await
    .unwrap();
    assert!(!missing.is_ok());
    let error = serde_json::from_str::<Result<()>>(&missing.body)
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::InvalidArgument);
    let small = blob(32, 9);
    assert_eq!(client.echo(&ctx, &small).await.unwrap(), small);
    stop(server, ctx).await;
}

async fn payload_with_attachments(use_msgpack: bool) {
    let (_, server, ctx) = setup(&config()).await;
    let client = client(use_msgpack);
    let request = blob(ATTACHMENT_SIZE, 19);
    let attachment = blob(ATTACHMENT_SIZE, 61).data.into_bytes();

    let source_split = attachment.len() / 3;
    let sources: Vec<_> = [&attachment[..source_split], &attachment[source_split..]]
        .into_iter()
        .map(|bytes| {
            let mut buffer = ctx.state.buffer_pool.allocate(bytes.len()).unwrap();
            buffer[..bytes.len()].copy_from_slice(bytes);
            buffer.set_len(bytes.len());
            buffer
        })
        .collect();
    let destination_split = attachment.len() / 2 + 17;
    let destinations = [destination_split, attachment.len() - destination_split]
        .into_iter()
        .map(|len| {
            let mut buffer = ctx.state.buffer_pool.allocate(len).unwrap();
            buffer.set_len(len);
            buffer
        })
        .collect();
    let wrapper = client
        .with_read_buffers(&sources)
        .with_write_buffers(destinations);
    let (response, buffers) = wrapper
        .exchange_attached(&ctx, &request)
        .await
        .unwrap()
        .into_parts();
    let buffers = buffers.into_available().expect("destinations available");
    assert_eq!(response, request);
    assert_eq!(buffers.len(), 2);
    assert_eq!(
        flatten(&buffers),
        attachment.iter().rev().copied().collect::<Vec<_>>()
    );
    drop(wrapper);
    assert_eq!(flatten(&sources), attachment);
    drop(buffers);
    drop(sources);
    stop(server, ctx).await;
}

#[tokio::test]
async fn msgpack_large_payload_preserves_read_and_write_attachments() {
    payload_with_attachments(true).await;
}

#[tokio::test]
async fn json_large_payload_preserves_read_and_write_attachments() {
    payload_with_attachments(false).await;
}

#[tokio::test]
async fn large_callback_completes_with_one_application_slot_per_peer() {
    let mut config = config();
    config.max_inflight_requests = 1;
    // Isolate payload progress from background bootstrap handlers competing
    // for the same capacity on machines with multiple RDMA NICs.
    config
        .rdma
        .as_mut()
        .unwrap()
        .peers
        .connections_per_remote_nic = 0;
    let (_, server, ctx) = setup(&config).await;
    let request = blob(ATTACHMENT_SIZE, 37);

    // The original handler waits for a reverse RPC while every body frame
    // and completion still makes progress on the same physical path.
    assert_eq!(
        client(true).callback(&ctx, &request).await.unwrap(),
        request
    );
    stop(server, ctx).await;
}

#[cfg(target_os = "linux")]
struct CheckedBounce(Blob);

#[cfg(target_os = "linux")]
impl LargePayloadCallback for CheckedBounce {
    async fn bounce(&self, ctx: &Context, req: &Blob) -> Result<Blob> {
        assert_no_attachments(ctx);
        assert!(req == &self.0, "callback request differs from original");
        let mut response = req.clone();
        response.data.push_str("/callback-complete");
        Ok(response)
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_multichunk_callback_preserves_request_and_reply() {
    let network = config();
    let daemon =
        ruapc::managed::test_utils::Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &network).await;
    let mut request = blob(6 << 20, 91);
    let mut callbacks = Router::default();
    Arc::new(CheckedBounce(request.clone())).ruapc_export(&mut callbacks);
    let (_, server, ctx) = setup_with_callbacks(&network, &daemon.client_config(), callbacks).await;

    // Cold staging falls back to the ring and prepares a reusable TX group.
    // During the nested call the outer grant and callback reply coexist.
    let warm = blob(12 << 20, 17);
    assert!(client(true).echo(&ctx, &warm).await.unwrap() == warm);
    assert_eq!(ruapc::managed::test_utils::shared_submissions(&ctx), 0);
    ruapc::managed::test_utils::wait_for_staging(&ctx).await;
    // The outer call uses JSON. Its server sends the nested call back over
    // the same managed connection in MessagePack and forwards the marked reply.
    let response = client(false).callback(&ctx, &request).await.unwrap();
    assert_eq!(
        ruapc::managed::test_utils::shared_callbacks(&ctx),
        1,
        "the confirmed reverse request must enter the SDK through shared RX"
    );
    request.data.push_str("/callback-complete");
    assert!(
        response == request,
        "outer reply differs from callback reply"
    );
    // The local ACK for the callback response can race the outer reply.
    tokio::time::timeout(Duration::from_secs(5), async {
        while ruapc::managed::test_utils::shared_submissions(&ctx) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both SDK submissions must use shared body vectors");
    stop(server, ctx).await;
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_multichunk_calls_use_the_ring_when_shared_pools_are_too_small() {
    use ruapc::managed::test_utils::{
        Daemon, shared_callbacks, shared_replies, shared_submissions,
    };

    let mut network = config();
    network.buffer_pool_memory = 128 << 20;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &network).await;
    let mut sdk = daemon.client_config();
    // Leave room for the network READ and force both SDK pools below one 4 MiB block.
    sdk.buffer_pool_memory = 1 << 20;
    let request = blob((6 << 20) + 73, 13);
    let mut callbacks = Router::default();
    Arc::new(CheckedBounce(request.clone())).ruapc_export(&mut callbacks);
    let (_, server, ctx) = setup_with_callbacks(&network, &sdk, callbacks).await;

    let mut marked_reply = request.clone();
    marked_reply.data.push_str("/callback-complete");
    let inline = blob(128, 23);
    for msgpack in [true, false] {
        let rpc = client(msgpack);
        assert!(
            rpc.echo(&ctx, &request).await.unwrap() == request,
            "large echo differs"
        );
        assert!(
            rpc.callback(&ctx, &request).await.unwrap() == marked_reply,
            "callback reply differs"
        );
        assert_eq!(rpc.echo(&ctx, &inline).await.unwrap(), inline);
    }

    assert_eq!(shared_submissions(&ctx), 0);
    assert_eq!(shared_replies(&ctx), 0);
    assert_eq!(shared_callbacks(&ctx), 0);
    stop(server, ctx).await;
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_managed_callback_reply_reports_its_network_rejection() {
    struct Oversized;
    impl LargePayloadCallback for Oversized {
        async fn bounce(&self, _: &Context, _: &Blob) -> Result<Blob> {
            Ok(blob(5 << 20, 3))
        }
    }

    let mut network = config();
    network.rdma.as_mut().unwrap().connection.max_body_bytes = 4 << 20;
    let daemon =
        ruapc::managed::test_utils::Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &network).await;
    for staging in [1 << 20, 32 << 20] {
        // Below one block the SDK must use the IPC FIFO. With ample space it
        // can submit the whole reply as a shared block vector.
        let mut sdk = daemon.client_config();
        sdk.buffer_pool_memory = staging;
        let mut callbacks = Router::default();
        Arc::new(Oversized).ruapc_export(&mut callbacks);
        let (_, server, ctx) = setup_with_callbacks(&network, &sdk, callbacks).await;
        let req = blob(24, 9);
        for _ in 0..2 {
            let error = client(true).callback(&ctx, &req).await.unwrap_err();
            assert_eq!(error.kind, ErrorKind::SerializeFailed);
            ruapc::managed::test_utils::wait_for_staging(&ctx).await;
        }
        assert_eq!(client(true).echo(&ctx, &req).await.unwrap(), req);
        stop(server, ctx).await;
    }
}

#[tokio::test]
async fn expired_and_cancelled_large_calls_leave_connection_usable() {
    let (service, server, ctx) = setup(&config()).await;
    let client = client(true);
    let request = blob(ATTACHMENT_SIZE, 47);
    assert_eq!(client.echo(&ctx, &request).await.unwrap(), request);

    let mut timeout_client = client.clone();
    timeout_client.timeout = Duration::from_secs(2);
    let timeout_ctx = ctx.clone();
    let timeout_request = request.clone();
    let timed_call =
        tokio::spawn(async move { timeout_client.hold(&timeout_ctx, &timeout_request).await });
    tokio::time::timeout(TEST_TIMEOUT, service.hold_entered.notified())
        .await
        .expect("large request must reach the handler before expiring");
    let err = timed_call.await.unwrap().unwrap_err();
    assert_eq!(err.kind, ErrorKind::Timeout);
    service.hold_release.notify_one();
    tokio::time::timeout(TEST_TIMEOUT, service.hold_finished.notified())
        .await
        .unwrap();
    assert_eq!(client.echo(&ctx, &request).await.unwrap(), request);

    let cancel_client = client.clone();
    let cancel_ctx = ctx.clone();
    let cancel_request = request.clone();
    let cancelled_call =
        tokio::spawn(async move { cancel_client.hold(&cancel_ctx, &cancel_request).await });
    tokio::time::timeout(TEST_TIMEOUT, service.hold_entered.notified())
        .await
        .expect("large request must reach the handler before cancellation");
    cancelled_call.abort();
    assert!(cancelled_call.await.unwrap_err().is_cancelled());
    service.hold_release.notify_one();
    tokio::time::timeout(TEST_TIMEOUT, service.hold_finished.notified())
        .await
        .unwrap();
    assert_eq!(client.echo(&ctx, &request).await.unwrap(), request);
    assert_eq!(service.hold_calls.load(Ordering::SeqCst), 2);
    stop(server, ctx).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_large_calls_and_inline_traffic_share_a_small_send_window() {
    let mut config = config();
    let rdma = config.rdma.as_mut().unwrap();
    rdma.connection.recv_queue_len = 2;
    rdma.polling.dispatch_workers = 4;
    let (_, server, ctx) = setup(&config).await;
    let mut tasks = tokio::task::JoinSet::new();
    for seed in 0..24 {
        let ctx = ctx.clone();
        tasks.spawn(async move {
            let client = client(seed % 2 == 0);
            let request = blob(if seed % 3 == 0 { 32 } else { 192 * 1024 }, seed);
            for _ in 0..8 {
                assert_eq!(client.echo(&ctx, &request).await.unwrap(), request);
            }
        });
    }
    tokio::time::timeout(TEST_TIMEOUT, async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
    stop(server, ctx).await;
}

#[tokio::test]
async fn negotiated_large_limit_rejects_oversize_before_transport_acceptance() {
    let mut server_config = config();
    let mut accepted = blob(96 * 1024, 5);
    let limit = rmp_serde::to_vec_named(&accepted).unwrap().len() as u64;
    server_config
        .rdma
        .as_mut()
        .unwrap()
        .connection
        .max_body_bytes = limit;
    let (_, server, ctx) = setup_with_client(&server_config, &config()).await;
    let client = client(true);
    assert_eq!(
        client.upload(&ctx, &accepted).await.unwrap(),
        digest(accepted.data.as_bytes())
    );
    // The same value fits as a request. Its Result envelope makes the
    // response too large, so the server must deliver a framework error.
    let error = client.echo(&ctx, &accepted).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::SerializeFailed);
    accepted.data.push('x');
    let error = client.upload(&ctx, &accepted).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::SerializeFailed);
    let small = blob(100, 5);
    assert_eq!(client.echo(&ctx, &small).await.unwrap(), small);
    stop(server, ctx).await;
}

#[tokio::test]
async fn response_send_budget_refusal_reaches_the_caller() {
    let mut network = config();
    let limits = &mut network.rdma.as_mut().unwrap().connection;
    limits.max_body_bytes = 512 << 10;
    limits.max_inflight_large_bytes = limits.max_body_bytes;
    let (_, server, ctx) = setup_with_client(&network, &config()).await;
    // This encoded reply fits the body limit, but its registered block uses
    // the 1 MiB size class. The sender refuses before publishing the delivery RPC.
    let response = Download {
        len: 257 << 10,
        seed: 3,
    };
    let error = client(true).download(&ctx, &response).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Overloaded);
    stop(server, ctx).await;
}

async fn check_patterned_bodies(bytes: u64) {
    let mut network = config();
    network.buffer_pool_memory = network
        .buffer_pool_memory
        .max(usize::try_from(bytes).unwrap() + (256 << 20));
    let rdma = network.rdma.as_mut().unwrap();
    rdma.connection.max_msg_size = 256 << 10;
    rdma.connection.max_body_bytes = bytes;
    rdma.remote_memory.read_timeout_ms = 120_000;
    #[cfg(target_os = "linux")]
    let daemon = if std::env::var("RUAPC_TEST_LARGE_MANAGED").as_deref() == Ok("1") {
        Some(
            ruapc::managed::test_utils::Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &network).await,
        )
    } else {
        None
    };
    #[cfg(target_os = "linux")]
    let client_config = SocketPoolConfig {
        rdma_manager_sock: daemon.as_ref().map(|daemon| daemon.sock.clone()),
        ..network.clone()
    };
    #[cfg(not(target_os = "linux"))]
    let client_config = network.clone();
    let (_, server, ctx) = setup_with_client(&network, &client_config).await;
    let client = Client {
        connect_timeout: Duration::from_secs(120),
        timeout: Duration::from_secs(180),
        ..client(true)
    };
    // Generated replies serialize the Result envelope along with the value.
    let envelope = (rmp_serde::to_vec_named(&Ok::<(), ruapc::Error>(()))
        .unwrap()
        .len()
        - rmp_serde::to_vec_named(&()).unwrap().len()) as u64;
    let response = PatternedBody(bytes - envelope);
    let attachment = |value: u32| {
        let bytes = value.to_be_bytes();
        let mut b = ctx.state.buffer_pool.allocate(bytes.len()).unwrap();
        b.set_len(bytes.len());
        b.copy_from_slice(&bytes);
        b
    };
    let sources: Vec<_> = (0..ruapc::MAX_REGIONS)
        .map(|i| attachment(i as u32))
        .collect();
    let mut targets: Vec<_> = (0..sources.len()).map(|_| attachment(u32::MAX)).collect();
    #[cfg(target_os = "linux")]
    let shared_tx = daemon
        .as_ref()
        .map(|_| ruapc::managed::test_utils::shared_submissions(&ctx));
    // Managed calls cover both a cold ring upload and the complete warm
    // vector, including all 1024 regions at the maximum body size.
    #[cfg(target_os = "linux")]
    let uploads = if shared_tx.is_some() { 2 } else { 1 };
    #[cfg(not(target_os = "linux"))]
    let uploads = 1;
    for _attempt in 0..uploads {
        assert_eq!(
            client
                .with_read_buffers(&sources)
                .with_write_buffers_mut(&mut targets)
                .upload_pattern(&ctx, &PatternedBody(bytes))
                .await
                .unwrap(),
            bytes
        );
        #[cfg(target_os = "linux")]
        if let Some(before) = shared_tx {
            assert_eq!(
                ruapc::managed::test_utils::shared_submissions(&ctx),
                before + _attempt
            );
            ruapc::managed::test_utils::wait_for_staging(&ctx).await;
        }
    }
    for (source, target) in sources.iter().zip(&targets) {
        assert_eq!(source.as_slice(), target.as_slice());
    }
    #[cfg(target_os = "linux")]
    let shared_before = daemon
        .as_ref()
        .map(|_| ruapc::managed::test_utils::shared_replies(&ctx));
    assert_eq!(
        client.download_pattern(&ctx, &response.0).await.unwrap(),
        response
    );
    #[cfg(target_os = "linux")]
    if let Some(before) = shared_before {
        assert_eq!(
            ruapc::managed::test_utils::shared_replies(&ctx),
            before + 1,
            "the full response must be published from the shared RX group"
        );
    }
    if bytes == ruapc_wire::MAX_BODY_BYTES {
        let oversized = client
            .upload_pattern(&ctx, &PatternedBody(bytes + 1))
            .await
            .unwrap_err();
        assert_eq!(oversized.kind, ErrorKind::SerializeFailed);
        let oversized = client
            .download_pattern(&ctx, &(response.0 + 1))
            .await
            .unwrap_err();
        assert_eq!(oversized.kind, ErrorKind::SerializeFailed);
    }
    stop(server, ctx).await;
}

#[tokio::test]
async fn typed_bodies_over_64_mib_work_in_both_directions() {
    check_patterned_bodies(65 << 20).await;
}

// Run with --ignored --exact; the server and client each need over 4 GiB
// of registered memory. Set RUAPC_TEST_LARGE_MANAGED=1 to exercise the same
// bodies through a child ruapcd.
#[cfg(target_pointer_width = "64")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires 4 GiB of registered payload storage at each endpoint"]
async fn exact_four_gibibyte_typed_body_boundary() {
    check_patterned_bodies(ruapc_wire::MAX_BODY_BYTES).await;
}

#[tokio::test]
async fn disabled_large_payload_support_keeps_inline_messages_usable() {
    let mut server_config = config();
    server_config
        .rdma
        .as_mut()
        .unwrap()
        .connection
        .max_body_bytes = 0;
    let mut router = Router::default();
    Arc::new(LargePayloadServiceImpl::default()).ruapc_export(&mut router);
    let server = Server::create(router, &server_config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let ctx = Context::create(&config())
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    let client = client(true);
    let inline = blob(100, 3);
    assert_eq!(client.echo(&ctx, &inline).await.unwrap(), inline);
    let error = client.upload(&ctx, &blob(128 * 1024, 4)).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::SerializeFailed);
    assert_eq!(client.echo(&ctx, &inline).await.unwrap(), inline);
    stop(server, ctx).await;
}
