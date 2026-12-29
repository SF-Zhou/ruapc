use std::{
    fmt,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use ruapc::{
    Call, Client, Context, Error, ErrorKind, JsonMethod, ListenMode, Middleware, Next, Outcome,
    OutcomeExt, PayloadFormat, ResultBufferReply, Router, Server, Side, SocketPoolConfig, Status,
    call_json,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
enum AppError {
    Empty,
    Framework(Error),
}

impl From<Error> for AppError {
    fn from(error: Error) -> Self {
        Self::Framework(error)
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for AppError {}

#[ruapc::service(name = "Store.v1")]
trait Store {
    async fn get(&self, ctx: &Context, id: &u32) -> Result<u32, AppError>;
    async fn download(&self, ctx: &Context, req: &()) -> ResultBufferReply<u32, AppError>;
    async fn reset(&self, ctx: &Context, req: &()) -> Result<(), AppError>;
}

#[derive(Default)]
struct Service(AtomicUsize);

impl Store for Service {
    async fn get(&self, _: &Context, id: &u32) -> Result<u32, AppError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        match *id {
            0 => Err(AppError::Empty),
            n => Ok(n),
        }
    }

    async fn download(&self, ctx: &Context, _: &()) -> ResultBufferReply<u32, AppError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(ctx.sent_nothing().into_reply(42))
    }

    async fn reset(&self, _: &Context, _: &()) -> Result<(), AppError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

async fn start(router: Router) -> (Server, Context, SocketAddr) {
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let ctx = Context::create(&config)
        .unwrap()
        .with_endpoint(format!("tcp://{addr}").parse().unwrap());
    (server, ctx, addr)
}

type Events = Arc<Mutex<Vec<(&'static str, PayloadFormat, &'static str)>>>;

struct Trace {
    side: Side,
    name: &'static str,
    events: Events,
}

impl Middleware for Trace {
    async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
        assert_eq!(call.side(), self.side);
        assert_eq!(call.method(), "Store.v1/get");
        assert_eq!(
            call.context().deadline().is_some(),
            self.side == Side::Server
        );
        let format = call.format();
        let record = |phase| self.events.lock().unwrap().push((self.name, format, phase));
        record("enter");
        tokio::task::yield_now().await;
        let reply = next.run(call).await;
        record(match reply.status() {
            Status::Success => "ok",
            Status::ApplicationError => "application",
            Status::FrameworkError(ErrorKind::Overloaded) => "overloaded",
            Status::FrameworkError(kind) => panic!("unexpected framework error: {kind:?}"),
        });
        reply
    }
}

#[tokio::test]
async fn typed_and_dynamic_calls_await_layers_in_registration_order() {
    let events = Events::default();
    let trace = |side, name| Trace {
        side,
        name,
        events: events.clone(),
    };
    let mut router = Router::default();
    let mut group = router.with_middleware(trace(Side::Server, "group"));
    Arc::new(Service::default()).ruapc_export(
        group
            .with_middleware(trace(Side::Server, "s1"))
            .with_middleware(trace(Side::Server, "s2")),
    );
    let (server, base, addr) = start(router).await;
    let client = Client::default()
        .with_middleware(trace(Side::Client, "c1").then(trace(Side::Client, "c2")));

    let check = |format, status| {
        assert_eq!(
            std::mem::take(&mut *events.lock().unwrap()),
            [
                ("c1", format, "enter"),
                ("c2", format, "enter"),
                ("group", format, "enter"),
                ("s1", format, "enter"),
                ("s2", format, "enter"),
                ("s2", format, status),
                ("s1", format, status),
                ("group", format, status),
                ("c2", format, status),
                ("c1", format, status),
            ]
        );
    };
    for scheme in [
        "tcp",
        "ws",
        "http",
        #[cfg(feature = "rdma")]
        "tcp+rdma",
    ] {
        let ctx = base.with_endpoint(format!("{scheme}://{addr}").parse().unwrap());
        assert_eq!(client.get(&ctx, &9).await, Ok(9));
        check(PayloadFormat::MessagePack, "ok");
        assert_eq!(client.get(&ctx, &0).await, Err(AppError::Empty));
        check(PayloadFormat::MessagePack, "application");
        let reply = call_json(&client, &ctx, "Store.v1/get", &9).await.unwrap();
        assert_eq!(reply.status, Status::Success);
        check(PayloadFormat::Json, "ok");
        let reply = call_json(&client, &ctx, "Store.v1/get", &0).await.unwrap();
        assert_eq!(reply.status, Status::ApplicationError);
        assert_eq!(reply.body, r#"{"Err":"Empty"}"#);
        check(PayloadFormat::Json, "application");
    }

    server.stop();
    server.join().await;
}

async fn gate(call: &mut Call<'_>) -> ruapc::Result<()> {
    tokio::task::yield_now().await;
    match call.method() {
        "Store.v1/get" => Err(ErrorKind::Overloaded.into()),
        "Store.v1/reset" => panic!("middleware panic"),
        _ => Ok(()),
    }
}

#[tokio::test]
async fn unary_openapi_covers_application_results_and_middleware_rejections() {
    async fn authorize(call: &mut Call<'_>) -> ruapc::Result<()> {
        if call.metadata().get("authorization").is_none() {
            return Err(ErrorKind::Unauthenticated.into());
        }
        Ok(())
    }

    let mut router = Router::default();
    Arc::new(Service::default()).ruapc_export(router.with_middleware(authorize));
    router.add_method::<u32, Result<u32, AppError>>("Raw/get", Box::new(|_, _| Ok(())));
    let (server, _, addr) = start(router).await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let doc: Value = http
        .get(format!("http://{addr}/openapi.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let response = |path: &str| {
        &doc["paths"][path]["post"]["responses"]["200"]["content"]["application/json"]["schema"]
    };
    let resolve = |schema: &Value| {
        let reference = schema["$ref"].as_str().unwrap();
        doc.pointer(reference.strip_prefix('#').unwrap()).unwrap()
    };
    let schema = response("/Store.v1/get");
    assert_eq!(schema, response("/Store.v1/download"));
    let variants = schema["anyOf"].as_array().unwrap();
    assert_eq!(variants.len(), 2);
    // A raw route declares exactly the application result. A built-in method
    // already uses the framework error and needs no second alternative.
    assert_eq!(&variants[0], response("/Raw/get"));
    let declared = &resolve(&variants[0])["oneOf"];
    assert_eq!(declared[0]["required"], json!(["Ok"]));
    assert_eq!(declared[1]["required"], json!(["Err"]));
    let builtin = resolve(response("/SchemaService/openapi"));
    let error = &builtin["oneOf"][1]["properties"]["Err"];
    assert!(resolve(error)["properties"]["kind"].is_object());
    assert_eq!(
        variants[1],
        json!({
            "type": "object", "required": ["Err"], "additionalProperties": false,
            "properties": {"Err": error}
        })
    );

    for (id, authorized, expected) in [
        (9, true, json!({"Ok": 9})),
        (0, true, json!({"Err": "Empty"})),
        (
            9,
            false,
            json!({"Err": Error::from(ErrorKind::Unauthenticated)}),
        ),
    ] {
        let mut post = http.post(format!("http://{addr}/Store.v1/get")).json(&id);
        if authorized {
            post = post.bearer_auth("test");
        }
        let reply = post.send().await.unwrap();
        assert_eq!(reply.status(), 200);
        assert_eq!(reply.json::<Value>().await.unwrap(), expected);
    }
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn layering_does_not_duplicate_the_transport_future() {
    let ctx = Context::create(&SocketPoolConfig::stream_only()).unwrap();
    let plain = Client::default();
    let layered = Client::default()
        .with_middleware(gate)
        .with_middleware(gate)
        .with_middleware(gate);
    // Use a relative limit so the test also covers larger RDMA futures.
    let base = size_of_val(&plain.get(&ctx, &1));
    let size = size_of_val(&layered.get(&ctx, &1));
    assert!(size < 2 * base, "plain {base} bytes, three layers {size}");
    // Dynamic calls must also keep a single copy of the transport future,
    // whether the method name is prepared or validated on each call.
    let method = JsonMethod::new("Store.v1/get").unwrap();
    let named = size_of_val(&call_json(&layered, &ctx, method.as_str(), &1));
    let prepared = size_of_val(&method.call(&layered, &ctx, &1));
    assert!(named < 2 * size, "typed {size} bytes, by name {named}");
    assert!(
        prepared < 2 * size,
        "typed {size} bytes, prepared {prepared}"
    );
    // A rejection at the outermost layer never needs a valid endpoint.
    let err = layered.get(&ctx, &1).await.unwrap_err();
    assert_eq!(err, AppError::Framework(ErrorKind::Overloaded.into()));
}

#[tokio::test]
async fn rejection_and_panic_skip_handlers_and_preserve_the_client_contract() {
    let mut router = Router::default();
    let service = Arc::new(Service::default());
    service.clone().ruapc_export(router.with_middleware(gate));
    let (server, ctx, addr) = start(router).await;
    let client = Client::default();
    let denied = AppError::Framework(ErrorKind::Overloaded.into());
    let events = Events::default();
    let traced = Client::default().with_middleware(Trace {
        side: Side::Client,
        name: "client",
        events: events.clone(),
    });
    assert_eq!(traced.get(&ctx, &9).await.unwrap_err(), denied);
    let check_rejection = |format| {
        assert_eq!(
            std::mem::take(&mut *events.lock().unwrap()),
            [
                ("client", format, "enter"),
                ("client", format, "overloaded")
            ]
        );
    };
    check_rejection(PayloadFormat::MessagePack);
    let method = JsonMethod::new("Store.v1/get").unwrap();
    // The server rejects before even trying to decode this as u32.
    let reply = method.call(&traced, &ctx, &"invalid").await.unwrap();
    check_rejection(PayloadFormat::Json);
    assert_eq!(reply.status, Status::FrameworkError(ErrorKind::Overloaded));
    assert_eq!(
        serde_json::from_str::<ruapc::Result<u32>>(&reply.body).unwrap(),
        Err(ErrorKind::Overloaded.into())
    );
    // Rejection before sending has the same status, but no remote envelope.
    let local = traced.with_middleware(gate);
    let error = method.call(&local, &ctx, &9).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Overloaded);
    check_rejection(PayloadFormat::Json);
    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("http://{addr}/Store.v1/get"))
        .json(&9)
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.json::<ruapc::Result<u32>>().await.unwrap(),
        Err(ErrorKind::Overloaded.into())
    );
    // Existing built-in registrations are unaffected.
    assert!(
        ruapc::fetch_openapi(&client, &ctx)
            .await
            .unwrap()
            .contains("Store.v1/get")
    );
    let AppError::Framework(error) = client.reset(&ctx, &()).await.unwrap_err() else {
        panic!("middleware panic should be a framework error");
    };
    assert_eq!(error.kind, ErrorKind::HandlerPanic);
    assert!(error.msg.contains("middleware panic"));

    let mut buffer = ctx.state.buffer_pool.allocate(4).unwrap();
    buffer.set_len(4);
    buffer.copy_from_slice(b"kept");
    let blocked = Client::default().with_middleware(|_: &mut Call<'_>| async {
        Err::<(), Error>(ErrorKind::Overloaded.into())
    });
    let attached = blocked.with_write_buffers(vec![buffer]);
    assert_eq!(attached.download(&ctx, &()).await.unwrap_err(), denied);
    let mut recovered = attached.take_write_buffers().into_available().unwrap();
    assert_eq!(&recovered[0][..], b"kept");
    {
        let lent = blocked.with_write_buffers_mut(&mut recovered);
        assert_eq!(lent.download(&ctx, &()).await.unwrap_err(), denied);
    }
    assert_eq!(&recovered[0][..], b"kept");
    assert_eq!(service.0.load(Ordering::Relaxed), 0);

    let reply = client
        .with_middleware(gate)
        .with_write_buffers(recovered)
        .download(&ctx, &())
        .await
        .unwrap();
    assert_eq!(*reply.response(), 42);
    assert_eq!(&reply.destinations().available().unwrap()[0][..], b"kept");
    assert_eq!(service.0.load(Ordering::Relaxed), 1);

    server.stop();
    server.join().await;
}
