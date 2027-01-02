//! Managed request isolation and callback routing over shared RDMA sessions.
#![cfg(target_os = "linux")]

use futures_util::future::join_all;
use ruapc::managed::diagnostics::RuapcdService;
use ruapc::managed::test_utils::{Daemon, config, hold_target_reads, shared_replies};
use ruapc::*;
use std::{
    process::Command,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::sync::{Barrier, Semaphore};

#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
struct Body {
    text: String,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct Nested {
    session: u64,
    value: u64,
}

#[service]
trait Origin {
    async fn retain(&self, ctx: &Context, req: &()) -> Result<()>;
    async fn roundtrip(&self, ctx: &Context, req: &u64) -> Result<u64>;
    async fn finish(&self, ctx: &Context, req: &Nested) -> Result<u64>;
    async fn echo(&self, ctx: &Context, req: &Body) -> Result<Body>;
    async fn memory(&self, ctx: &Context, req: &u64) -> Result<u64>;
}

#[service]
trait Reverse {
    async fn identify(&self, ctx: &Context, req: &Nested) -> Result<u64>;
    async fn revise(&self, ctx: &Context, expected: &u64) -> Result<()>;
}

fn client() -> Client {
    Client {
        timeout: Duration::from_secs(5),
        ..Default::default()
    }
}

fn word(ctx: &Context, n: u64) -> Buffer {
    let mut buffer = ctx.state.buffer_pool.allocate(8).unwrap();
    buffer.set_len(8);
    buffer.copy_from_slice(&n.to_le_bytes());
    buffer
}

#[tokio::test]
async fn managed_callback_keeps_its_qos_session_after_parent_reply() {
    let mut network = config();
    network.rdma.as_mut().unwrap().peers.preconnect_max_per_peer = 1;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &network).await;
    let (save, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let mut router = Router::default();
    router.add_method::<(), ()>(
        "Test/parent",
        Box::new(move |ctx, _| {
            save.send(ctx).unwrap();
            Ok(())
        }),
    );
    let server = Server::create(router, &network).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let (hold, mut callbacks) = tokio::sync::mpsc::unbounded_channel();
    let mut router = Router::default();
    router.add_method::<String, ()>(
        "Test/callback",
        Box::new(move |ctx, _| {
            hold.send(ctx).unwrap();
            Ok(())
        }),
    );
    let ctx = Context::create_with_router(router, &daemon.client_config())
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    let rpc = Client {
        max_retries: 0,
        ..client()
    };
    let other = rpc.with_rdma_qos(RdmaQos {
        service_level: 1,
        traffic_class: 0,
    });
    // Routing must leave the entire application map available to the callback.
    let mut full = Metadata::new();
    for i in 0..Metadata::MAX_ENTRIES - 2 {
        full.insert(&i.to_string(), []).unwrap();
    }
    full.insert("a", [0xff; Metadata::MAX_VALUE_LEN]).unwrap();
    // The final key and bin16 header take five bytes.
    let remaining = Metadata::MAX_ENCODED_LEN - full.encoded_len() - 5;
    full.insert("b", vec![0; remaining]).unwrap();
    assert_eq!(full.encoded_len(), Metadata::MAX_ENCODED_LEN);
    for size in [1, 80 << 10] {
        let base = ctx.clone();
        let original = tokio::spawn(async move {
            client()
                .ruapc_raw_call::<_, (), Error>(&base, &(), None, "Test/parent")
                .await
        });
        let mut parent = tokio::time::timeout(Duration::from_secs(10), requests.recv())
            .await
            .unwrap()
            .unwrap();
        if size == 1 {
            // The first SDK owns the lease starting at zero. Its first
            // request must still be routable as the parent of a callback.
            assert_eq!(parent.msg_meta().msgid, 0);
        }
        let retained = parent.clone();
        let metadata = full.clone();
        let reverse = tokio::spawn(async move {
            client()
                .with_metadata(metadata)
                .ruapc_raw_call::<_, (), Error>(&retained, &"x".repeat(size), None, "Test/callback")
                .await
        });
        let mut callback = tokio::time::timeout(Duration::from_secs(10), callbacks.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(callback.msg_meta().parent_msgid(), None);
        assert_eq!(callback.metadata(), &full);
        parent.send_rsp(Ok::<_, Error>(())).await;
        original.await.unwrap().unwrap();
        // The daemon has removed the parent's waiter. The forwarded
        // callback still needs a reply route of its own.
        assert_eq!(
            fetch_openapi(&other, &ctx).await.unwrap_err().kind,
            ErrorKind::Overloaded
        );
        callback.send_rsp(Ok::<_, Error>(())).await;
        reverse.await.unwrap().unwrap();
    }
    fetch_openapi(&other, &ctx).await.unwrap();
    drop(ctx);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn managed_qos_selects_the_same_session_across_sdks_and_submission_paths() {
    let mut network = config();
    network.rdma_manager_lanes = 1;
    // No SDK request should inherit the daemon's local settings.
    network.default_rdma_qos = RdmaQos {
        service_level: 7,
        traffic_class: 64,
    };
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &network).await;
    let mut router = Router::default();
    let method = "Route/session";
    // Exceed the template limit to force an ordinary named Call.
    let long = format!("Route/{}", "s".repeat(256));
    for name in [method, &long] {
        router.add_method::<String, Result<u64>>(
            name.to_owned(),
            Box::new(|mut ctx, _| {
                let id = managed::test_utils::session_id(&ctx);
                tokio::spawn(async move { ctx.send_rsp(Ok::<_, Error>(id)).await });
                Ok(())
            }),
        );
    }
    let server = Server::create(router, &network).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let local = |default_rdma_qos| {
        Context::create(&SocketPoolConfig {
            default_rdma_qos,
            ..daemon.client_config()
        })
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap())
    };
    let custom = RdmaQos {
        service_level: 3,
        traffic_class: 104,
    };
    let plain = RdmaQos::default();
    let (one, two) = (local(custom), local(plain));
    let rpc = client();
    let body = String::new();
    let session = async |ctx: &Context| {
        rpc.ruapc_raw_call::<_, u64, Error>(ctx, &body, None, method)
            .await
            .unwrap()
    };
    let (a, b) = tokio::join!(session(&one), session(&two));
    assert_ne!(a, b);
    let paths = server.state().rdma_path_report().await.unwrap().paths;
    assert_eq!(paths.len(), 2);
    for (id, qos) in [(a, custom), (b, plain)] {
        assert!(paths.iter().any(|p| p.session_id == id && p.qos == qos));
    }

    // Alternate QoS on one template, including inline, shared and large bodies.
    for size in [1, 8 << 10, 80 << 10] {
        let body = "x".repeat(size);
        join_all((0..12).map(async |i| {
            let (qos, id) = if i % 2 == 0 { (custom, a) } else { (plain, b) };
            let got = rpc
                .with_rdma_qos(qos)
                .ruapc_raw_call::<_, u64, Error>(&one, &body, None, method)
                .await
                .unwrap();
            assert_eq!(got, id);
        }))
        .await;
    }
    let tuned = Client {
        rdma_qos: Some(custom),
        ..client()
    };
    let got = tuned
        .ruapc_raw_call::<_, u64, Error>(&two, &body, None, long)
        .await
        .unwrap();
    assert_eq!(got, a);
    drop(one);
    assert_eq!(session(&two).await, b);
    assert_eq!(
        server.state().rdma_path_report().await.unwrap().paths.len(),
        2
    );
    drop(two);
    server.stop();
    server.join().await;
}

#[service]
trait MetadataRoute {
    async fn hops(&self, ctx: &Context, req: &(u8, String)) -> Result<Vec<String>>;
}

// Large enough to exercise the variable prefix of a staged request.
const BINARY_TAG: [u8; 384] = [0xff; 384];

async fn tag_hop(call: &mut Call<'_>) -> Result<()> {
    let hop = match call.context().metadata().get_str("hop")? {
        None => "request",
        Some("request") => "callback",
        Some("callback") => "nested",
        _ => unreachable!(),
    };
    let metadata = call.outgoing_metadata_mut().unwrap();
    metadata.insert("hop", hop)?;
    metadata.insert("binary+tag", BINARY_TAG)?;
    Ok(())
}

impl MetadataRoute for () {
    async fn hops(&self, ctx: &Context, (remaining, body): &(u8, String)) -> Result<Vec<String>> {
        assert_eq!(ctx.msg_meta().parent_msgid(), None);
        if let Some(label) = ctx.metadata().get_str("label")? {
            assert_eq!(ctx.metadata().len(), 1);
            return Ok(vec![label.to_owned()]);
        }
        let tag = ctx.metadata().get_str("hop")?.unwrap_or_default();
        if tag.is_empty() {
            assert!(ctx.metadata().is_empty());
        } else {
            assert_eq!(
                ctx.metadata().get("binary+tag"),
                Some(BINARY_TAG.as_slice())
            );
        }
        let mut hops = vec![tag.to_owned()];
        if *remaining != 0 {
            let next = (remaining - 1, body.clone());
            let rpc = client().with_middleware(tag_hop);
            hops.extend(rpc.hops(ctx, &next).await?);
        }
        Ok(hops)
    }
}

#[tokio::test]
async fn metadata_stays_with_each_managed_request_and_callback() {
    let mut config = config();
    config.rdma_manager_lanes = 1;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let router = || {
        let mut router = Router::default();
        MetadataRoute::ruapc_export(Arc::new(()), &mut router);
        router
    };
    let server = Server::create(router(), &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let mut sdk = daemon.client_config();
    sdk.rdma_manager_lanes = 1;
    let ctx = Context::create_with_router(router(), &sdk)
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());

    // Warm the same method's template. Interleave tagged inline, staged
    // and remote bodies on this one SDK lane.
    let plain = client();
    let tagged = client().with_middleware(tag_hop);
    let empty = (0, String::new());
    assert_eq!(plain.hops(&ctx, &empty).await.unwrap(), [""]);

    // Different fields must coexist on the same lane and template, even
    // when the daemon packs adjacent requests into one SEND.
    for size in [16, 8 << 10] {
        let request = (0, "x".repeat(size));
        join_all((0..32).map(async |i| {
            if i % 3 == 0 {
                assert_eq!(plain.hops(&ctx, &request).await.unwrap(), [""]);
            } else {
                let mut metadata = Metadata::new();
                metadata.insert("label", i.to_string()).unwrap();
                let rpc = plain.with_metadata(metadata);
                assert_eq!(rpc.hops(&ctx, &request).await.unwrap(), [i.to_string()]);
            }
        }))
        .await;
    }
    for size in [1, 8 << 10, 80 << 10] {
        let request = (2, "x".repeat(size));
        assert_eq!(
            tagged.hops(&ctx, &request).await.unwrap(),
            ["request", "callback", "nested"]
        );
        assert_eq!(plain.hops(&ctx, &empty).await.unwrap(), [""]);
    }
    drop(ctx);
    // A direct session routes the reverse RPC without a daemon or a parent ID.
    let direct = Context::create_with_router(router(), &config)
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    assert_eq!(
        tagged.hops(&direct, &(2, String::new())).await.unwrap(),
        ["request", "callback", "nested"]
    );
    drop(direct);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn managed_json_preserves_raw_payloads_and_remote_error_kinds() {
    let mut config = config();
    config.rdma_manager_lanes = 1;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let mut router = Router::default();
    let (sender, _retained) = tokio::sync::mpsc::channel(1);
    Arc::new(OriginService(sender)).ruapc_export(&mut router);
    // Return the original request text to detect quoting, reformatting or
    // loss of precision before the handler receives it.
    router.add_method::<u128, Result<String>>(
        "Raw/inspect",
        Box::new(|mut ctx, payload| {
            let bytes = payload.into_bytes();
            let result: Result<String> = if bytes.as_ref() == b"0" {
                Err(ErrorKind::InvalidArgument.into())
            } else {
                Ok(String::from_utf8(bytes.into()).unwrap())
            };
            tokio::spawn(async move { ctx.send_rsp(result).await });
            Ok(())
        }),
    );
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let ctx = Context::create(&daemon.client_config())
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    // Alternate codecs for the same method on the same IPC lane.
    let rpc = client();
    let body = Body {
        text: "echo".into(),
    };
    assert_eq!(rpc.echo(&ctx, &body).await.unwrap(), body);
    let reply = call_json(
        &rpc,
        &ctx,
        "Origin/echo",
        &serde_json::json!({"text":"echo"}),
    )
    .await
    .unwrap();
    assert_eq!(reply.body, r#"{"Ok":{"text":"echo"}}"#);
    assert_eq!(rpc.echo(&ctx, &body).await.unwrap(), body);

    for padding in [1, 80 << 10, ruapc_wire::BODY_CHUNK_SIZE + 1] {
        let request = format!("[{}{}]", " ".repeat(padding), u128::MAX);
        let raw: &serde_json::value::RawValue = serde_json::from_str(&request).unwrap();
        let reply = call_json(&rpc, &ctx, "Raw/inspect", &raw).await.unwrap();
        assert!(reply.is_ok());
        assert_eq!(
            serde_json::from_str::<Result<String>>(&reply.body).unwrap(),
            Ok(request)
        );
    }
    assert!(shared_replies(&ctx) > 0);
    let application = call_json(&rpc, &ctx, "Raw/inspect", &serde_json::json!(0))
        .await
        .unwrap();
    assert_eq!(application.status, Status::ApplicationError);
    assert_eq!(
        serde_json::from_str::<Result<String>>(&application.body).unwrap(),
        Err(ErrorKind::InvalidArgument.into())
    );
    let missing = call_json(&rpc, &ctx, "Raw/missing", &serde_json::Value::Null)
        .await
        .unwrap();
    assert_eq!(
        missing.status,
        Status::FrameworkError(ErrorKind::InvalidArgument)
    );
    let error = serde_json::from_str::<Result<()>>(&missing.body)
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::InvalidArgument);
    assert!(error.msg.contains("Raw/missing"));
    drop(ctx);
    server.stop();
    server.join().await;
}

struct OriginService(tokio::sync::mpsc::Sender<Context>);
impl Origin for OriginService {
    async fn retain(&self, ctx: &Context, _req: &()) -> Result<()> {
        self.0.send(ctx.clone()).await.unwrap();
        Ok(())
    }
    async fn roundtrip(&self, ctx: &Context, req: &u64) -> Result<u64> {
        assert_eq!(ctx.msg_meta().parent_msgid(), None);
        let cloned = ctx.clone();
        let nested = Nested {
            session: managed::test_utils::session_id(ctx),
            value: *req,
        };
        client().identify(&cloned, &nested).await
    }
    async fn finish(&self, ctx: &Context, req: &Nested) -> Result<u64> {
        assert_eq!(ctx.msg_meta().parent_msgid(), None);
        assert_eq!(managed::test_utils::session_id(ctx), req.session);
        Ok(req.value + 1)
    }
    async fn echo(&self, _ctx: &Context, req: &Body) -> Result<Body> {
        Ok(req.clone())
    }
    async fn memory(&self, ctx: &Context, req: &u64) -> Result<u64> {
        let source = word(ctx, *req);
        let mut target = [word(ctx, 0), word(ctx, u64::MAX)];
        let mut metadata = Metadata::new();
        metadata.insert("word", req.to_le_bytes())?;
        let rpc = client();
        // Both attachment orders must preserve the metadata and restore the lent slots.
        let request = if req.is_multiple_of(2) {
            rpc.with_metadata(metadata)
                .with_read_buffer(&source)
                .with_write_buffers_mut(&mut target)
        } else {
            rpc.with_read_buffer(&source)
                .with_write_buffers_mut(&mut target)
                .with_metadata(metadata)
        };
        request.revise(ctx, req).await?;
        drop(request);
        assert_eq!(target[0].as_slice(), target[1].as_slice());
        Ok(u64::from_le_bytes(target[0].as_slice().try_into().unwrap()))
    }
}

struct Local(u64);
impl Reverse for Local {
    async fn identify(&self, ctx: &Context, req: &Nested) -> Result<u64> {
        assert_eq!(ctx.msg_meta().parent_msgid(), None);
        assert!(ctx.deadline().is_some());
        let nested = Nested {
            session: req.session,
            value: req.value + self.0,
        };
        client().finish(ctx, &nested).await
    }
    async fn revise(&self, ctx: &Context, expected: &u64) -> Result<()> {
        let meta = ctx.msg_meta();
        assert_eq!(meta.parent_msgid(), None);
        assert_eq!(meta.write_len, 16);
        assert_eq!(meta.read_regions.len(), 1);
        let region = &meta.read_regions[0];
        assert_eq!(region.addr, 0);
        assert_eq!(region.key, Default::default());
        assert_eq!(region.len, 8);
        let mut bytes = ctx.remote_read_all().await?;
        assert_eq!(ctx.metadata().get("word"), Some(bytes[0].as_slice()));
        let n = u64::from_le_bytes(bytes[0].as_slice().try_into().unwrap());
        assert_eq!(n, *expected);
        bytes[0].copy_from_slice(&(n + self.0).to_le_bytes());
        // The clone and original must write to the same callback target.
        let cloned = ctx.clone();
        cloned.remote_write(&[CopyOp::new(0, 8, 8)], &bytes).await?;
        ctx.remote_write_all(&bytes).await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_echoes_isolate_payloads_with_and_without_free_pool_space() {
    let mut config = config();
    config.rdma_manager_lanes = 4;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let mut router = Router::default();
    let (sender, _retained) = tokio::sync::mpsc::channel(1);
    Arc::new(OriginService(sender)).ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let mut cfg = daemon.client_config();
    cfg.buffer_pool_memory = 4 << 20;
    let ctx = Context::create(&cfg)
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());

    // Warm one template, then deliver a burst with many frame boundaries.
    // Adjacent frames have different sizes, IDs and expected replies.
    for use_msgpack in [false, true] {
        let rpc = Client {
            use_msgpack,
            ..client()
        };
        let warm = Body {
            text: "warm".into(),
        };
        assert_eq!(rpc.echo(&ctx, &warm).await.unwrap(), warm);
        join_all((0..192).map(async |i| {
            let req = Body {
                text: format!("{i:04}").repeat([1, 3, 100, 1020, 4, 7][i % 6]),
            };
            assert_eq!(rpc.echo(&ctx, &req).await.unwrap(), req);
        }))
        .await;
    }

    let exercise = async |phase: u32| {
        let mut tasks = tokio::task::JoinSet::new();
        for worker in 0usize..12 {
            let ctx = ctx.clone();
            tasks.spawn(async move {
                let rpc = Client {
                    use_msgpack: worker.is_multiple_of(2),
                    ..client()
                };
                for turn in 0..6 {
                    let size = [16, 8 << 10, 80 << 10][(worker + turn) % 3];
                    // Repeat the unique tag through every fragment, including
                    // the tail of a payload larger than the 16 KiB SEND limit.
                    let tag = format!("{phase:04x}{worker:04x}{turn:08x}");
                    let req = Body {
                        text: tag.repeat(size / 16),
                    };
                    let reply = rpc.echo(&ctx, &req).await.unwrap();
                    assert!(reply == req, "corrupt echo for {tag}");
                }
            });
        }
        tokio::time::timeout(Duration::from_secs(15), tasks.join_all())
            .await
            .expect("ordinary calls must not wait for application buffers");
    };
    // Automatic staging must not grow or fragment the application pool.
    exercise(0).await;
    assert_eq!(ctx.state.buffer_pool.allocated_memory(), 0);
    // A callback could own this whole pool while the request is in flight.
    let mut held = ctx
        .state
        .buffer_pool
        .allocate(cfg.buffer_pool_memory)
        .unwrap();
    held.set_len(cfg.buffer_pool_memory);
    held.fill(0xa5);
    exercise(1).await;
    assert!(held.iter().all(|&byte| byte == 0xa5));
    drop(held);
    drop(ctx);
    server.stop();
    server.join().await;
}

#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct Download {
    len: usize,
    tag: u8,
    gated: bool,
}

impl Download {
    fn body(&self) -> Body {
        Body {
            text: char::from(self.tag).to_string().repeat(self.len),
        }
    }
}

#[service]
trait Downloads {
    async fn download(&self, ctx: &Context, req: &Download) -> Result<Body>;
}

struct DownloadService {
    entered: Semaphore,
    release: Barrier,
}

impl DownloadService {
    async fn wait_for(&self, calls: u32) {
        self.entered.acquire_many(calls).await.unwrap().forget();
    }
}

impl Downloads for DownloadService {
    async fn download(&self, _ctx: &Context, req: &Download) -> Result<Body> {
        if req.gated {
            self.entered.add_permits(1);
            self.release.wait().await;
        }
        Ok(req.body())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiny_requests_route_variable_replies_after_cancellation() {
    let mut config = config();
    config.rdma_manager_lanes = 1;
    config.rdma.as_mut().unwrap().connection.max_msg_size = 128 << 10;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let service = Arc::new(DownloadService {
        entered: Semaphore::new(0),
        release: Barrier::new(2),
    });
    let mut router = Router::default();
    service.clone().ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let local = |limit| {
        let mut cfg = daemon.client_config();
        cfg.buffer_pool_memory = limit;
        Context::create(&cfg)
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap())
    };
    let one = local(1 << 20);
    let two = local(8 << 20);
    let rpc = client();
    let json = Client {
        use_msgpack: false,
        ..client()
    };

    // A tiny request gives no clue about its first large response. Cancel
    // the next call once its handler starts. The barrier delays its reply
    // until a replacement call of the same size is also in flight.
    let mut req = Download {
        len: (160 << 10) + 3,
        tag: b'x',
        gated: false,
    };
    assert!(rpc.download(&one, &req).await.unwrap() == req.body());
    assert_eq!(shared_replies(&one), 1, "first large reply needs no hint");
    req.gated = true;
    req.tag = b'y';
    tokio::select! {
        () = service.wait_for(1) => (),
        result = rpc.download(&one, &req) => panic!("gated call returned early: {:?}", result.map(drop)),
    }
    req.tag = b'z';
    assert!(rpc.download(&one, &req).await.unwrap() == req.body());
    assert_eq!(shared_replies(&one), 2, "only the replacement completed");

    // Repeated inline SENDs, larger READs and a reply beyond the first
    // client's RX limit all share a method and one daemon session.
    let sizes = [
        (192 << 10) + 1,
        (72 << 10) + 1,
        72 << 10,
        (1 << 20) + 9,
        33,
        160 << 10,
    ];
    for (i, len) in sizes.into_iter().enumerate() {
        let a = Download {
            len,
            tag: b'a' + i as u8,
            gated: false,
        };
        let b = Download {
            tag: b'A' + i as u8,
            ..a
        };
        let before = (shared_replies(&one), shared_replies(&two));
        let (x, y) = tokio::join!(rpc.download(&one, &a), json.download(&two, &b));
        assert!(
            x.unwrap() == a.body(),
            "wrong MessagePack response for {a:?}"
        );
        assert!(y.unwrap() == b.body(), "wrong JSON response for {b:?}");
        if len == 72 << 10 {
            assert_eq!(
                shared_replies(&two),
                before.1 + 1,
                "SEND into a warm RX allocation"
            );
        }
        if len > 1 << 20 {
            assert_eq!(shared_replies(&one), before.0, "RX limit fallback");
            assert_eq!(shared_replies(&two), before.1 + 1, "larger READ");
        }
    }
    // Alternate tiny and large responses across two independent RX pools.
    // The daemon knows the actual length even on the first call after a change.
    for _ in 0..2 {
        req.gated = false;
        req.len = 33;
        rpc.download(&one, &req).await.unwrap();
        json.download(&two, &req).await.unwrap();
        let shared = (shared_replies(&one), shared_replies(&two));
        req.len = 160 << 10;
        let other = Download { tag: b'r', ..req };
        let (a, b) = tokio::join!(rpc.download(&one, &req), json.download(&two, &other));
        assert!(a.unwrap() == req.body());
        assert!(b.unwrap() == other.body());
        assert_eq!(shared_replies(&one), shared.0 + 1);
        assert_eq!(shared_replies(&two), shared.1 + 1);
    }
    assert_eq!(one.state.buffer_pool.allocated_memory(), 0);
    assert_eq!(two.state.buffer_pool.allocated_memory(), 0);
    assert_eq!(
        server.state().rdma_path_report().await.unwrap().paths.len(),
        1
    );
    drop((one, two));
    server.stop();
    server.join().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callbacks_route_to_the_parent_across_clients_and_nested_calls() {
    let mut config = config();
    config.rdma_manager_lanes = 3;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let mut router = Router::default();
    let (sender, mut retained) = tokio::sync::mpsc::channel(1);
    Arc::new(OriginService(sender)).ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let local = |n| {
        let mut router = Router::default();
        Arc::new(Local(n)).ruapc_export(&mut router);
        Context::create_with_router(router, &daemon.client_config())
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap())
    };
    let one = local(100);
    let two = local(200);
    let rpc = client();
    let json = Client {
        use_msgpack: false,
        ..client()
    };
    for n in 0..8 {
        let (a, b) = tokio::join!(rpc.roundtrip(&one, &n), json.roundtrip(&two, &n));
        assert_eq!(a, Ok(n + 101));
        assert_eq!(b, Ok(n + 201));
    }
    assert_eq!(
        server.state().rdma_path_report().await.unwrap().paths.len(),
        1
    );
    // A completed parent's ID cannot route a callback to either router,
    // even with a live session and time remaining on the retained context.
    rpc.retain(&one, &()).await.unwrap();
    let stale = retained.recv().await.unwrap();
    let stale_call = Nested {
        session: managed::test_utils::session_id(&stale),
        value: 0,
    };
    // Daemon methods stay available on the same session without an SDK route.
    let (rejected, discovery, report, current) = tokio::join!(
        rpc.identify(&stale, &stale_call),
        fetch_openapi(&rpc, &stale),
        json.snapshot(&stale, &()),
        rpc.roundtrip(&two, &0),
    );
    assert_eq!(rejected.unwrap_err().kind, ErrorKind::InvalidArgument);
    assert_eq!(discovery.unwrap_err().kind, ErrorKind::InvalidArgument);
    let report = report.unwrap();
    assert_eq!(report.pid, daemon.child.id());
    assert_eq!(report.clients.len(), 2);
    assert_eq!(current, Ok(201));
    drop(stale);
    // Enough outstanding submissions to activate all three lanes. Each
    // nested request must keep the token on its original callback lane.
    let values: Vec<u64> = (0..24).collect();
    let replies = join_all(values.iter().map(|value| rpc.roundtrip(&one, value))).await;
    for (value, reply) in values.iter().zip(replies) {
        assert_eq!(reply, Ok(value + 101));
    }
    // Reduce pressure again and interleave callbacks with remote memory.
    for n in 7..10 {
        let m = n + 1000;
        let k = n + 2000;
        let (a, b, c, d, e, f) = tokio::join!(
            biased;
            rpc.roundtrip(&one, &k),
            json.roundtrip(&two, &k),
            rpc.memory(&one, &n),
            json.memory(&two, &n),
            rpc.roundtrip(&one, &m),
            json.roundtrip(&two, &m),
        );
        assert_eq!((a, b), (Ok(k + 101), Ok(k + 201)));
        assert_eq!((c, d), (Ok(n + 100), Ok(n + 200)));
        assert_eq!((e, f), (Ok(m + 101), Ok(m + 201)));
    }
    let message = Body {
        text: "large payload ".repeat(8192),
    };
    for codec in [&rpc, &json] {
        assert_eq!(codec.echo(&one, &message).await.unwrap(), message);
    }
    let missing = Context::create(&daemon.client_config())
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    assert_eq!(
        rpc.roundtrip(&missing, &1).await.unwrap_err().kind,
        ErrorKind::InvalidArgument
    );
    assert_eq!(rpc.roundtrip(&two, &1).await.unwrap(), 202);
    drop(missing);
    // Overlapping groups get separate sessions. Equivalent orderings of
    // the same complete group still coalesce across independent clients.
    let second = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let first_group = one.with_endpoint(Endpoint::rdma(Transport::TCP, [addr, second]).unwrap());
    let same_group = two.with_endpoint(Endpoint::rdma(Transport::TCP, [second, addr]).unwrap());
    let (a, b) = tokio::join!(
        rpc.roundtrip(&first_group, &3),
        rpc.roundtrip(&same_group, &4)
    );
    assert_eq!((a, b), (Ok(104), Ok(205)));
    assert_eq!(
        server.state().rdma_path_report().await.unwrap().paths.len(),
        2
    );
    drop((first_group, same_group));
    drop(two);
    for bootstrap in [Transport::HTTP, Transport::WS] {
        let ctx = one.with_endpoint(Endpoint::rdma(bootstrap, [addr]).unwrap());
        assert_eq!(rpc.roundtrip(&ctx, &3).await.unwrap(), 104);
    }
    let direct = one.with_endpoint(Endpoint::tcp([addr]).unwrap());
    assert_eq!(rpc.echo(&direct, &message).await.unwrap(), message);
    drop(direct);
    drop(one);
    server.stop();
    server.join().await;
}

#[service]
trait Fetch {
    async fn fetch(&self, ctx: &Context, req: &(usize, usize)) -> Result<Vec<u8>>;
}

impl Fetch for () {
    async fn fetch(&self, ctx: &Context, req: &(usize, usize)) -> Result<Vec<u8>> {
        let mut target = ctx.state.buffer_pool.allocate(req.0 + 2)?;
        target.set_len(req.0 + 2);
        target.fill(0xff);
        client()
            .with_write_buffer_mut(&mut target)
            .fill_target(ctx, req)
            .await?;
        Ok(target.to_vec())
    }
}

#[service]
trait CachedWrite {
    async fn fill_target(&self, ctx: &Context, req: &(usize, usize)) -> Result<()>;
}

#[derive(Default)]
struct Cache(OnceLock<[Buffer; 1]>);

impl CachedWrite for Cache {
    async fn fill_target(&self, ctx: &Context, &(count, start): &(usize, usize)) -> Result<()> {
        // The two callbacks select even and odd bytes from the same allocation.
        let ops: Vec<_> = (0..count as u64)
            .map(|i| CopyOp::new(2 * i + start as u64, i + 1, 1))
            .collect();
        ctx.remote_write(&ops, self.0.get().unwrap()).await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callbacks_borrow_one_managed_source() {
    let mut config = config();
    config.rdma_manager_lanes = 1;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let mut router = Router::default();
    Fetch::ruapc_export(Arc::new(()), &mut router);
    let mut reads = hold_target_reads(&mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();

    let cache = Arc::new(Cache::default());
    let mut router = Router::default();
    cache.clone().ruapc_export(&mut router);
    let ctx = Context::create_with_router(router, &daemon.client_config())
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap());
    let mut source = ctx.state.buffer_pool.allocate(2 * MAX_COPY_OPS).unwrap();
    source.set_len(2 * MAX_COPY_OPS);
    for (i, byte) in source.iter_mut().enumerate() {
        *byte = (i % 251) as u8;
    }
    cache.0.set([source]).unwrap();

    let rpc = client();
    for count in [1, 128, MAX_COPY_OPS] {
        // Neither write can complete until both requests reach the server.
        let release = async {
            let (a, first) = reads.recv().await.unwrap();
            let (b, second) = reads.recv().await.unwrap();
            assert_eq!(a.parent_msgid(), None);
            assert_eq!(b.parent_msgid(), None);
            assert_ne!(a.msgid, b.msgid);
            assert_eq!(a.read_regions.len(), 1);
            assert_eq!(a.read_regions, b.read_regions);
            second()?;
            first()
        };
        let even = (count, 0);
        let odd = (count, 1);
        let (even, odd, ()) = tokio::time::timeout(rpc.timeout, async {
            tokio::try_join!(rpc.fetch(&ctx, &even), rpc.fetch(&ctx, &odd), release)
        })
        .await
        .unwrap()
        .unwrap();
        for (start, bytes) in [even, odd].into_iter().enumerate() {
            let mut expected = vec![0xff; count + 2];
            for i in 0..count {
                expected[i + 1] = ((2 * i + start) % 251) as u8;
            }
            assert_eq!(bytes, expected);
        }
    }
    drop(ctx);
    server.stop();
    server.join().await;
}

#[test]
fn one_worker_keeps_other_clients_moving_past_a_stalled_reader() {
    use futures_util::{StreamExt, stream::FuturesUnordered};
    use tokio::{runtime::Builder, time::timeout};

    const BURST: usize = 64;
    const LIMIT: Duration = Duration::from_secs(15);
    let gate = Arc::new(DownloadService {
        entered: Semaphore::new(0),
        release: Barrier::new(BURST + 1),
    });
    let live = Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let (daemon, server, addr) = live.block_on(async {
        let mut cfg = config();
        cfg.rdma.as_mut().unwrap().connection.max_msg_size = 128 << 10;
        let daemon_cfg = SocketPoolConfig {
            rdma_manager_workers: 1,
            rdma_manager_lanes: 4,
            ..cfg.clone()
        };
        let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &daemon_cfg).await;
        let mut router = Router::default();
        let (sender, _) = tokio::sync::mpsc::channel(1);
        Arc::new(OriginService(sender)).ruapc_export(&mut router);
        gate.clone().ruapc_export(&mut router);
        let server = Server::create(router, &cfg).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        (daemon, server, addr)
    });
    let local = |n| {
        let mut router = Router::default();
        Arc::new(Local(n)).ruapc_export(&mut router);
        Context::create_with_router(router, &daemon.client_config())
            .unwrap()
            .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap())
    };
    let (busy, quiet) = live.block_on(async { (local(100), local(200)) });
    let rpc = client();
    let session = async || {
        let paths = server.state().rdma_path_report().await.unwrap().paths;
        assert_eq!(paths.len(), 1);
        paths[0].session_id
    };
    let exercise = async |n| {
        let flood = join_all((0..BURST).map(async |i| {
            let body = Body {
                text: format!("{n}:{i}"),
            };
            assert_eq!(rpc.echo(&busy, &body).await.unwrap(), body);
        }));
        let (_, reply) = tokio::join!(biased; flood, rpc.roundtrip(&quiet, &n));
        assert_eq!(reply, Ok(n + 201));
    };
    let initial_session;
    {
        // Stop polling just this SDK once every request has reached its
        // handler. The replies stay below the shared SEND threshold, but
        // together occupy 3 MiB, more than all four return rings combined.
        let parked = Builder::new_current_thread().enable_all().build().unwrap();
        let slow = parked.block_on(async { local(300) });
        let req = Download {
            len: 48 << 10,
            tag: b'x',
            gated: true,
        };
        let stalled_rpc = Client {
            timeout: Duration::from_secs(60),
            ..client()
        };
        let mut calls = (0..BURST)
            .map(|_| stalled_rpc.download(&slow, &req))
            .collect::<FuturesUnordered<_>>();
        parked.block_on(async {
            tokio::select! {
                reply = calls.next() => panic!("gated request returned early: {:?}", reply.unwrap().map(drop)),
                result = timeout(LIMIT, gate.wait_for(BURST as u32)) => result.unwrap(),
            }
        });
        initial_session = live.block_on(session());
        live.block_on(async {
            timeout(LIMIT, async {
                exercise(0).await;
                gate.release.wait().await;
                for n in 1..=4 {
                    exercise(n).await;
                }
            })
            .await
            .expect("a blocked reader must not stall unrelated calls");
        });
        // Cancel the burst and close every stalled lane with replies queued.
    }
    live.block_on(async {
        timeout(LIMIT, async {
            exercise(5).await;
            assert_eq!(rpc.memory(&quiet, &7).await, Ok(207));
        })
        .await
        .expect("disconnect must leave other clients operational");
        assert_eq!(session().await, initial_session);
    });
    drop((busy, quiet));
    live.block_on(async {
        server.stop();
        timeout(LIMIT, server.join()).await.unwrap();
    });
}

#[tokio::test]
async fn lost_manager_is_fatal_only_after_connect() {
    const SOCK: &str = "TEST_RUAPCD_LOSS";
    if let Some(path) = std::env::var_os(SOCK) {
        let ctx = Context::create(&SocketPoolConfig {
            rdma_manager_sock: Some(path.into()),
            ..Default::default()
        })
        .unwrap();
        let _buffer = word(&ctx, 0);
        println!("client ready");
        tokio::time::sleep(Duration::from_secs(10)).await;
        panic!("client survived ruapcd death");
    }
    let mut config = config();
    config.rdma_manager_lanes = 3;
    // Exercise lane loss independently of the heartbeat monitor.
    config.rdma_manager_watchdog_ms = 0;
    let mut daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "lost_manager_is_fatal_only_after_connect",
            "--nocapture",
        ])
        .env(SOCK, &daemon.sock)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    use std::io::{BufRead, BufReader};
    let output = BufReader::new(child.stdout.take().unwrap());
    assert!(
        output
            .lines()
            .any(|line| line.unwrap().contains("client ready"))
    );
    daemon.child.kill().unwrap();
    daemon.child.wait().unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(70));
    assert!(Context::create(&daemon.client_config()).is_err());
}
