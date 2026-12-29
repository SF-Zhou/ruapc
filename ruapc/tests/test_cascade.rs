//! Middleware follows the router that receives each RPC, including control calls.

use std::sync::{Arc, Mutex};

use ruapc::{
    Call, Client, Context, CopyOp, Middleware, Result, Router, Server, SocketPoolConfig, service,
};

#[service]
trait Health {
    async fn ping(&self, ctx: &Context, req: &()) -> Result<()>;
}

impl Health for () {
    async fn ping(&self, _: &Context, _: &()) -> Result<()> {
        Ok(())
    }
}

#[service]
trait Documents {
    async fn read(&self, ctx: &Context, req: &()) -> Result<Vec<u8>>;
}

impl Documents for () {
    async fn read(&self, ctx: &Context, _: &()) -> Result<Vec<u8>> {
        let mut target = ctx.state.buffer_pool.allocate(4).unwrap();
        target.set_len(4);
        let output = ctx
            .remote_read(&[CopyOp::new(0, 0, 4)], vec![target])
            .await?;
        Ok(output[0].to_vec())
    }
}

#[tokio::test]
async fn nested_groups_and_control_calls_use_the_receiving_router() -> Result<()> {
    let events = Arc::new(Mutex::new(Vec::new()));
    let trace = |layer: &'static str| {
        let events = events.clone();
        move |call: &mut Call<'_>| {
            events
                .lock()
                .unwrap()
                .push((call.method().to_owned(), layer));
            std::future::ready(Result::Ok(()))
        }
    };
    let layers = |method| {
        events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(name, layer)| (name == method).then_some(*layer))
            .collect::<Vec<_>>()
    };

    let mut router = Router::new(trace("root").then(trace("metrics")));
    let mut group = router.with_middleware(trace("auth"));
    let mut admin = group.with_middleware(trace("admin"));
    Documents::ruapc_export(Arc::new(()), admin.with_middleware(trace("limit")));
    Health::ruapc_export(Arc::new(()), &mut router);

    let config = SocketPoolConfig::default();
    let server = Server::create(router, &config)?;
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await?;
    let base = Context::create_with_router(Router::new(trace("callback")), &config)?;
    let client = Client::default();
    let mut src = base.state.buffer_pool.allocate(4).unwrap();
    src.set_len(4);
    src.copy_from_slice(b"test");
    let source = [src];

    for scheme in [
        "tcp",
        #[cfg(feature = "rdma")]
        "tcp+rdma",
    ] {
        events.lock().unwrap().clear();
        let ctx = base.with_endpoint(format!("{scheme}://{addr}").parse()?);
        client.ping(&ctx, &()).await?;
        assert_eq!(layers("Health/ping"), ["root", "metrics"]);
        assert_eq!(
            client.with_read_buffers(&source).read(&ctx, &()).await?,
            b"test"
        );
        assert_eq!(
            layers("Documents/read"),
            ["root", "metrics", "auth", "admin", "limit"]
        );
        if scheme == "tcp" {
            assert_eq!(layers("MemoryService/read_inline"), ["callback"]);
        } else {
            // Several QPs can bootstrap concurrently. Their events may interleave.
            for method in ["RdmaService/discover", "RdmaService/prepare_connection"] {
                let seen = layers(method);
                assert!(
                    seen.contains(&"root") && seen.contains(&"metrics"),
                    "{method}: {seen:?}"
                );
            }
            assert!(layers("MemoryService/validate_read_source").contains(&"callback"));
        }
    }
    server.stop();
    server.join().await;
    Ok(())
}
