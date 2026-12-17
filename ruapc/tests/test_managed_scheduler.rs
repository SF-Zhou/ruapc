//! Per-NIC admission across competing SDKs and independently progressing directions.
#![cfg(all(target_os = "linux", feature = "rdma", feature = "metrics"))]
#![forbid(unsafe_code)]

use futures_util::future::join_all;
use ruapc::{
    managed::{serve, test_utils::config},
    test_utils::{DebugValue, TestRecorder},
    *,
};
use std::{
    os::unix::fs::DirBuilderExt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Notify, Semaphore},
    time::timeout,
};

const BYTES: usize = 4 << 20;
const BURST: usize = 32;

#[service]
trait Bulk {
    async fn hold(&self, ctx: &Context, req: &()) -> Result<()>;
    async fn fetch(&self, ctx: &Context, req: &()) -> Result<u8>;
    async fn store(&self, ctx: &Context, req: &()) -> Result<()>;
    async fn ping(&self, ctx: &Context, req: &()) -> Result<()>;
}

fn buffer(ctx: &Context, tag: u8) -> Buffer {
    let mut buf = ctx.state.buffer_pool.allocate(BYTES).unwrap();
    buf.set_len(BYTES);
    buf.fill(tag);
    buf
}

struct Gate {
    entered: Notify,
    release: Semaphore,
    reads: AtomicUsize,
}

impl Bulk for Gate {
    async fn hold(&self, ctx: &Context, _: &()) -> Result<()> {
        assert_eq!(ctx.remote_read_space()?.total_len(), BYTES as u64);
        self.entered.notify_one();
        self.release.acquire().await.unwrap().forget();
        Ok(())
    }
    async fn fetch(&self, ctx: &Context, _: &()) -> Result<u8> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let bytes = ctx.remote_read_all().await?;
        assert_eq!(bytes[0].len(), BYTES);
        assert_eq!(bytes[0][0], bytes[0][BYTES - 1]);
        Ok(bytes[0][0])
    }
    async fn store(&self, ctx: &Context, _: &()) -> Result<()> {
        ctx.remote_write_all(vec![buffer(ctx, 0x6c)]).await?;
        Ok(())
    }
    async fn ping(&self, _: &Context, _: &()) -> Result<()> {
        Ok(())
    }
}

async fn exercise(one: &Context, two: &Context, gate: &Gate, recorder: &TestRecorder) {
    let rpc = Client {
        timeout: Duration::from_secs(20),
        ..Default::default()
    };
    rpc.ping(one, &()).await.unwrap();
    let a = buffer(one, 0xa1);
    let b = buffer(two, 0xb2);
    let mut dst = buffer(two, 0);
    let original = dst.as_ptr();
    let first = rpc.with_read_buffer(&a);
    let second = rpc.with_read_buffer(&b);

    // Each 4 MiB source consumes 64 units. Even the largest software
    // window only has room for 16 of these requests at once.
    let mut held = Box::pin(join_all((0..BURST).map(|_| first.hold(one, &()))));
    tokio::select! {
        _ = &mut held => panic!("gated requests finished early"),
        () = gate.entered.notified() => {}
    }
    let mut live = Box::pin(second.fetch(two, &()));
    let short = Client {
        timeout: Duration::from_millis(300),
        ..rpc.clone()
    };
    let expires = short.with_read_buffer(&b);
    tokio::select! {
        biased;
        result = &mut live => panic!("bulk call bypassed the full window: {result:?}"),
        result = second.fetch(two, &()) => panic!("cancelled call ran: {result:?}"),
        result = expires.fetch(two, &()) => assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout),
    }
    // The cancelled and expired calls must never reach the server.
    // Short calls and writes still progress while the source window is full.
    rpc.ping(two, &()).await.unwrap();
    rpc.with_write_buffer_mut(&mut dst)
        .store(two, &())
        .await
        .unwrap();
    assert_eq!(dst.as_ptr(), original);
    assert!(dst.iter().all(|&byte| byte == 0x6c));
    assert_eq!(gate.reads.load(Ordering::Relaxed), 0);

    // Releasing local reservations must suffice even while the remote
    // handlers are still blocked. Exercise both clients after recovery.
    recorder.snapshot();
    drop(held);
    assert_eq!(live.await, Ok(0xb2));
    let snapshot = recorder.snapshot();
    // The surviving call waited through the 300 ms timeout. Measure daemon
    // admission directly, well below that delay to allow for scheduling skew.
    assert!(snapshot.iter().any(|(key, _, _, value)| {
        key.name() == "ruapc.managed.bulk.admission.seconds"
            && matches!(value, DebugValue::Histogram(times) if times.iter().any(|t| *t >= 0.1))
    }));
    gate.release.add_permits(BURST);
    let (left, right) = tokio::join!(
        join_all((0..8).map(|_| first.fetch(one, &()))),
        join_all((0..8).map(|_| second.fetch(two, &()))),
    );
    assert_eq!(left, vec![Ok(0xa1); 8]);
    assert_eq!(right, vec![Ok(0xb2); 8]);
    assert_eq!(gate.reads.load(Ordering::Relaxed), 17);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cancelling_a_full_bulk_window_unblocks_another_sdk() {
    // Run the real daemon here so the recorder observes admission, including
    // time spent queued. Each SDK still has its own IPC link and arena.
    let recorder = TestRecorder::new();
    recorder.clone().install().unwrap();
    let dir = std::env::temp_dir().join(format!("ruapc-sched-{}", std::process::id()));
    std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let socket = dir.join("manager.sock");
    let cfg = config();
    let daemon_cfg = SocketPoolConfig {
        rdma_manager_lanes: 4,
        rdma_manager_workers: 1,
        ..cfg.clone()
    };
    let path = socket.clone();
    let daemon = tokio::spawn(async move { serve(&path, &daemon_cfg).await.unwrap() });
    let gate = Arc::new(Gate {
        entered: Notify::new(),
        release: Semaphore::new(0),
        reads: AtomicUsize::new(0),
    });
    let mut router = Router::default();
    gate.clone().ruapc_export(&mut router);
    let server = Server::create(router, &cfg).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let sdk = || {
        Context::create(&SocketPoolConfig {
            rdma_manager_sock: Some(socket.clone()),
            buffer_pool_memory: 32 << 20,
            ..Default::default()
        })
        .unwrap()
        .with_endpoint(Endpoint::rdma(Transport::TCP, [addr]).unwrap())
    };
    timeout(Duration::from_secs(30), async {
        while !socket.exists() {
            assert!(!daemon.is_finished());
            tokio::task::yield_now().await;
        }
        let (one, two) = (sdk(), sdk());
        exercise(&one, &two, &gate, &recorder).await;
        assert_eq!(
            server.state().rdma_path_report().await.unwrap().paths.len(),
            1
        );
    })
    .await
    .expect("bulk cancellation must return all scheduling capacity");
    server.stop();
    timeout(Duration::from_secs(10), server.join())
        .await
        .unwrap();
    daemon.abort();
    assert!(daemon.await.unwrap_err().is_cancelled());
    std::fs::remove_dir(dir).unwrap();
}
