//! A business client and a normal RDMA server use a separate ruapcd process.
//! The tests exercise the same service and buffer APIs as a direct client.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use std::{sync::Arc, time::Duration};

use ruapc::managed::test_utils::{Daemon, config};
use ruapc::*;
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};

fn filled(ctx: &Context, bytes: &[u8]) -> Buffer {
    let mut buffer = ctx.state.buffer_pool.allocate(bytes.len().max(1)).unwrap();
    buffer.set_len(bytes.len());
    buffer.copy_from_slice(bytes);
    buffer
}

fn identity(buffers: &[Buffer]) -> Vec<(*const u8, usize)> {
    buffers.iter().map(|b| (b.as_ptr(), b.len())).collect()
}

#[service]
trait ManagedMemory {
    async fn scatter(&self, ctx: &Context, fail: &bool) -> ResultBufferReply<u64>;
    async fn echo(&self, ctx: &Context, req: &()) -> Result<()>;
    async fn credited_reads(&self, ctx: &Context, req: &()) -> Result<()>;
    async fn invalid(&self, ctx: &Context, read: &bool) -> Result<()>;
    async fn empty(&self, ctx: &Context, req: &()) -> ResultBufferReply<()>;
    async fn gated(&self, ctx: &Context, read: &bool) -> Result<()>;
}

struct Service {
    entered: Notify,
    resume: Notify,
    result: mpsc::UnboundedSender<Result<()>>,
}

impl ManagedMemory for Service {
    async fn scatter(&self, ctx: &Context, fail: &bool) -> ResultBufferReply<u64> {
        assert_eq!(ctx.remote_write_len()?, 14);
        // Rotate across region boundaries, then make two sequential claims on
        // the same destination vector, leaving the first and last byte alone.
        let ops = [CopyOp::new(5, 0, 7), CopyOp::new(0, 7, 5)];
        let local = vec![filled(ctx, &[0; 4]), filled(ctx, &[0; 8])];
        let local = ctx.remote_read(&ops, local).await?;
        ctx.remote_write(&[CopyOp::new(0, 1, 7)], &local).await?;
        let second = ctx.remote_write(&[CopyOp::new(7, 8, 5)], &local).await?;
        if *fail {
            return Err(ErrorKind::InvalidArgument.into());
        }
        Ok(second.into_reply(12))
    }

    async fn echo(&self, ctx: &Context, _req: &()) -> Result<()> {
        ctx.remote_write_all(&ctx.remote_read_all().await?).await?;
        Ok(())
    }

    async fn credited_reads(&self, ctx: &Context, _req: &()) -> Result<()> {
        assert!(ctx.msg_meta().requires_read_credit());
        // Each validation must return the daemon's only credit while this
        // request is still active. Repeated reads each consume SEND bytes.
        let ops = [CopyOp::new(128, 0, 256)];
        for _ in 0..2 {
            let data = ctx.remote_read(&ops, vec![filled(ctx, &[0; 256])]).await?;
            assert_eq!(data[0].as_slice(), &[0x5a; 256]);
        }
        let err = ctx
            .remote_read(&ops, vec![filled(ctx, &[0; 256])])
            .await
            .unwrap_err();
        assert_eq!(err.into_parts().0.kind, ErrorKind::RdmaRateLimited);
        Ok(())
    }

    async fn invalid(&self, ctx: &Context, read: &bool) -> Result<()> {
        let local = vec![filled(ctx, b"x")];
        if *read {
            let end = ctx.remote_read_space()?.total_len();
            ctx.remote_read(&[CopyOp::new(end, 0, 1)], local).await?;
        } else {
            let end = ctx.remote_write_len()?;
            ctx.remote_write(&[CopyOp::new(0, end, 1)], &local).await?;
        }
        Ok(())
    }

    async fn empty(&self, ctx: &Context, _req: &()) -> ResultBufferReply<()> {
        assert_eq!(
            ctx.remote_write_len().unwrap_err().kind,
            ErrorKind::MissingBufferInfo
        );
        Ok(ctx.sent_nothing().into_reply(()))
    }

    async fn gated(&self, ctx: &Context, read: &bool) -> Result<()> {
        if *read {
            // First READ was validated while the client was still polling.
            ctx.remote_read_all().await?;
        }
        self.entered.notify_one();
        self.resume.notified().await;
        let result = if *read {
            ctx.remote_read_all().await.map(drop)
        } else {
            ctx.remote_write_all(&[filled(ctx, b"late")])
                .await
                .map(|_| ())
        };
        self.result.send(result).unwrap();
        Ok(())
    }
}

struct Fixture {
    server: Server,
    endpoint: Endpoint,
    ctx: Context,
    service: Arc<Service>,
    results: mpsc::UnboundedReceiver<Result<()>>,
}

impl Fixture {
    async fn new(server_config: &SocketPoolConfig, client_config: &SocketPoolConfig) -> Self {
        let (result, results) = mpsc::unbounded_channel();
        let service = Arc::new(Service {
            entered: Notify::new(),
            resume: Notify::new(),
            result,
        });
        let mut router = Router::default();
        service.clone().ruapc_export(&mut router);
        let server = Server::create(router, server_config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [addr]).unwrap();
        let ctx = Context::create(client_config)
            .unwrap()
            .with_endpoint(endpoint.clone());
        assert!(ctx.state.rdma_devices.is_empty());
        Self {
            server,
            endpoint,
            ctx,
            service,
            results,
        }
    }

    async fn rejected_after_resume(&mut self) -> Error {
        self.service.resume.notify_one();
        timeout(Duration::from_secs(10), self.results.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
    }

    async fn stop(self) {
        drop(self.ctx);
        self.server.stop();
        timeout(Duration::from_secs(10), self.server.join())
            .await
            .expect("server failed to stop");
    }
}

async fn echo_repeatedly(ctx: &Context, client: &Client, seed: u8) {
    // A plain Result leaves the set on the wrapper. Each call must grant the
    // whole vector afresh, including a zero-length head that no READ uses.
    let bytes: Vec<u8> = (0..(256 * 1024 + 17))
        .map(|i| (i % 251) as u8 ^ seed)
        .collect();
    let src = [filled(ctx, b""), filled(ctx, &bytes)];
    let dst = vec![filled(ctx, b""), filled(ctx, &vec![0; bytes.len()])];
    let original = identity(&dst);
    let wrapper = client.with_read_buffers(&src).with_write_buffers(dst);
    for _ in 0..4 {
        wrapper.echo(ctx, &()).await.unwrap();
    }
    let buffers = wrapper.take_write_buffers().into_available().unwrap();
    assert_eq!(identity(&buffers), original);
    assert_eq!(buffers[1].as_slice(), bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_read_credits_charge_only_the_ranges_read() {
    let server = config();
    let mut manager = server.clone();
    let memory = &mut manager.rdma.as_mut().unwrap().remote_memory;
    memory.max_inflight_peer_reads = 1;
    // At the 1 B/s minimum the 640-byte burst admits two 256-byte READs
    // plus verification probes. A third READ cannot fit within this call.
    memory.bandwidth_limit_ratio = 1e-15;
    memory.bandwidth_limit_burst_ms = 640_000;
    memory.bandwidth_limit_max_wait_ms = 0;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &manager).await;
    let fixture = Fixture::new(&server, &daemon.client_config()).await;
    let client = Client {
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let source = filled(&fixture.ctx, &[0x5a; 4096]);
    let wrapper = client.with_read_buffer(&source);
    // Advertising the whole source without reading it must leave the
    // daemon's SEND budget available for the next call.
    wrapper.empty(&fixture.ctx, &()).await.unwrap();
    wrapper.credited_reads(&fixture.ctx, &()).await.unwrap();
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_call_reads_and_writes_two_full_attachment_spaces() {
    let mut config = config();
    // Carry the complete named MessagePack read-region list in the RPC metadata.
    config.rdma.as_mut().unwrap().connection.max_msg_size = 128 << 10;
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let fixture = Fixture::new(&config, &daemon.client_config()).await;
    let ctx = &fixture.ctx;
    let sources: Vec<_> = (0..MAX_REGIONS)
        .map(|i| filled(ctx, &(i as u32).to_be_bytes()))
        .collect();
    let mut targets: Vec<_> = (0..MAX_REGIONS).map(|_| filled(ctx, &[0xff; 4])).collect();
    let original = identity(&targets);
    Client {
        timeout: Duration::from_secs(15),
        ..Default::default()
    }
    .with_read_buffers(&sources)
    .with_write_buffers_mut(&mut targets)
    .echo(ctx, &())
    .await
    .unwrap();
    assert_eq!(identity(&targets), original);
    for (dst, src) in targets.iter().zip(&sources) {
        assert_eq!(dst.as_slice(), src.as_slice());
    }
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_vectors_recover_the_original_owned_and_lent_buffers() {
    let config = config();
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let fixture = Fixture::new(&config, &daemon.client_config()).await;
    let ctx = &fixture.ctx;
    let client = Client {
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let sources = [
        filled(ctx, b"abc"),
        filled(ctx, b"defgh"),
        filled(ctx, b"ijkl"),
    ];
    let mut targets = vec![
        filled(ctx, b"...."),
        filled(ctx, b"......"),
        filled(ctx, b"...."),
    ];
    let original = identity(&targets);
    let lent = client
        .with_read_buffers(&sources)
        .with_write_buffers_mut(&mut targets);
    for read in [true, false] {
        assert_eq!(
            lent.invalid(ctx, &read).await.unwrap_err().kind,
            ErrorKind::InvalidCopyOp
        );
    }
    for fail in [false, true, false] {
        let result = lent.scatter(ctx, &fail).await;
        if fail {
            assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidArgument);
        } else {
            let reply = result.unwrap();
            assert_eq!(*reply.response(), 12);
            assert!(matches!(
                reply.destinations(),
                BufferAvailability::NotAttached
            ));
        }
        assert!(matches!(
            lent.take_write_buffers(),
            BufferAvailability::NotAttached
        ));
    }
    drop(lent);
    assert_eq!(identity(&targets), original);
    assert_eq!(targets[0].as_slice(), b".fgh");
    assert_eq!(targets[1].as_slice(), b"ijklab");
    assert_eq!(targets[2].as_slice(), b"cde.");

    for fail in [true, false] {
        let owned = client
            .with_read_buffers(&sources)
            .with_write_buffers(targets)
            .wait_for_write_buffers(Duration::ZERO);
        let result = owned.scatter(ctx, &fail).await;
        targets = if fail {
            assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidArgument);
            owned.take_write_buffers().into_available().unwrap()
        } else {
            result.unwrap().into_parts().1.into_available().unwrap()
        };
        assert_eq!(identity(&targets), original);
        assert!(matches!(
            owned.take_write_buffers(),
            BufferAvailability::NotAttached
        ));
    }
    // Empty targets stay with the SDK. A sentinel has no arena to grant.
    for buffers in [
        Vec::new(),
        vec![Buffer::empty(&ctx.state.buffer_pool), filled(ctx, b"")],
    ] {
        let before = identity(&buffers);
        let reply = client
            .with_write_buffers(buffers)
            .empty(ctx, &())
            .await
            .unwrap();
        assert_eq!(identity(reply.destinations().available().unwrap()), before);
    }

    // These two clients use the same manager and endpoint. Their arena
    // offsets and grant descriptors must stay scoped to each IPC connection.
    let other = Context::create(&daemon.client_config())
        .unwrap()
        .with_endpoint(fixture.endpoint.clone());
    tokio::join!(
        echo_repeatedly(ctx, &client, 0x12),
        echo_repeatedly(&other, &client, 0x89)
    );
    let foreign = filled(&other, b"foreign");
    let extra: Vec<_> = (0..=MAX_REGIONS).map(|_| filled(ctx, b"x")).collect();
    for (buffers, expected) in [
        (std::slice::from_ref(&foreign), ErrorKind::InvalidArgument),
        (extra.as_slice(), ErrorKind::InvalidCopyOp),
    ] {
        let wrapper = client
            .with_read_buffers(buffers)
            .with_write_buffers_mut(&mut targets);
        assert_eq!(wrapper.empty(ctx, &()).await.unwrap_err().kind, expected);
        drop(wrapper);
        assert_eq!(identity(&targets), original);
    }
    let empty_extra = (0..=MAX_REGIONS)
        .map(|_| Buffer::empty(&ctx.state.buffer_pool))
        .collect();
    for (mut buffers, expected) in [
        (
            vec![filled(ctx, b"ok"), foreign],
            ErrorKind::InvalidArgument,
        ),
        (extra, ErrorKind::InvalidCopyOp),
        (empty_extra, ErrorKind::InvalidCopyOp),
    ] {
        let before = identity(&buffers);
        let wrapper = client.with_write_buffers_mut(&mut buffers);
        assert_eq!(wrapper.empty(ctx, &()).await.unwrap_err().kind, expected);
        drop(wrapper);
        assert_eq!(identity(&buffers), before);
    }
    drop(other);
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_cancellation_and_forgotten_borrow() {
    // A forgotten call can keep its client's State alive indefinitely. Let
    // this process own the daemon until the isolated client process exits.
    const SOCKET: &str = "RUAPC_TEST_FORGOTTEN_SOCKET";
    let config = config();
    let Some(socket) = std::env::var_os(SOCKET) else {
        let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
        let child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "managed_cancellation_and_forgotten_borrow",
                "--nocapture",
            ])
            .env(SOCKET, &daemon.sock)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let status = timeout(Duration::from_secs(40), child.wait_with_output())
            .await
            .unwrap()
            .unwrap()
            .status;
        assert!(status.success(), "client exited with {status}");
        return;
    };
    let client_config = SocketPoolConfig {
        rdma_manager_sock: Some(socket.into()),
        buffer_pool_memory: 128 << 20,
        ..Default::default()
    };
    let mut fixture = Fixture::new(&config, &client_config).await;
    let client = Client {
        timeout: Duration::from_secs(5),
        ..Default::default()
    };
    client.empty(&fixture.ctx, &()).await.unwrap();

    for expire in [false, true] {
        let mut slot = filled(&fixture.ctx, b"slot");
        let original = slot.as_ptr();
        let short = Client {
            timeout: Duration::from_millis(750),
            ..client.clone()
        };
        let wrapper = short.with_write_buffer_mut(&mut slot);
        let mut call = Box::pin(wrapper.gated(&fixture.ctx, &false));
        tokio::select! {
            () = fixture.service.entered.notified() => (),
            result = &mut call => panic!("call returned before reaching the gate: {result:?}"),
        }
        if expire {
            assert_eq!(call.await.unwrap_err().kind, ErrorKind::Timeout);
        } else {
            drop(call);
        }
        drop(wrapper);
        assert_eq!(slot.as_ptr(), original);
        slot.copy_from_slice(b"next");
        fixture.rejected_after_resume().await;
        assert_eq!(slot.as_slice(), b"next");
    }

    for forget in [false, true] {
        let mut source = filled(&fixture.ctx, b"read");
        let mut slot = filled(&fixture.ctx, b"slot");
        let wrapper = client
            .with_read_buffer(&source)
            .with_write_buffer_mut(&mut slot);
        let mut call = Box::pin(wrapper.gated(&fixture.ctx, &true));
        tokio::select! {
            () = fixture.service.entered.notified() => (),
            result = &mut call => panic!("first READ failed: {result:?}"),
        }
        if forget {
            std::mem::forget(call);
        } else {
            drop(call);
        }
        drop(wrapper);
        source.copy_from_slice(b"next");
        if forget {
            assert_eq!(slot.capacity(), 0);
        } else {
            assert_eq!(slot.as_slice(), b"slot");
        }
        // The completed first READ cannot validate a second READ issued
        // after the client has stopped polling and reused its source.
        let error = fixture.rejected_after_resume().await;
        assert_eq!(error.kind, ErrorKind::Timeout);
    }
    client.empty(&fixture.ctx, &()).await.unwrap();
    fixture.stop().await;
}
