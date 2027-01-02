# RPC middleware

Use `Client::with_middleware` for outgoing calls. On either side, import
`ruapc::Middleware` to compose layers with `then`. In `trace.then(metrics)`,
`trace` runs first on entry and last on return.

For incoming calls, choose the scope when registering services. Each
layer shares its state across the services in its scope and need not
implement `Clone`.

- `Router::default()` starts with an empty chain. `Router::new(trace.then(metrics))`
  wraps every generated service on the router, including
  [built-in RPCs](builtin-services.md#discovery-and-dispatch). This covers
  both framed calls and unary HTTP.
- `let mut group = router.with_middleware(auth);` adds a layer inside
  the router's chain. Pass `&mut group` to each `ruapc_export` that needs
  it. Use `router.with_middleware(auth.then(limit))` to share several layers
  in one group. Nest groups with `let mut admin = group.with_middleware(check_admin);`.
  You can use the parent again after the child's last use.
- `orders.ruapc_export(group.with_middleware(limit))` adds an innermost
  layer for just that service. Its methods run through `trace`, `metrics`,
  `auth` and `limit` in order.

RDMA setup, probes and reverse memory RPCs use internal clients without
application credentials. Put application authentication and limits on a
group to keep those calls working. With `ruapcd`, methods handled by the
[daemon](rdma-manager.md#reverse-calls) use its own router. Raw callbacks
and HTTP GET routes such as `/openapi.json` and `/rapidoc` run outside
RPC middleware.

An async function taking `&mut Call<'_>` and returning `ruapc::Result<()>`
can prepare or reject a call. Implement `Middleware` to wrap the operation,
for example to hold a permit until the handler finishes.

In this example the server logs every RPC method name and limits the
group to 16 concurrent calls. The client checks a language preference.
The greeting service validates it independently and stores a typed
greeting for the handler.

```rust
use ruapc::{
    Call, Client, Context, Endpoint, ErrorKind, Middleware, Next, Outcome,
    Result, Router, Server, SocketPoolConfig,
};
use std::sync::Arc;
use tokio::sync::Semaphore;

struct Greeting(&'static str);

async fn log_method(call: &mut Call<'_>) -> Result<()> {
    eprintln!("{}", call.method());
    Ok(())
}

async fn select_greeting(call: &mut Call<'_>) -> Result<()> {
    let text = match call.metadata().get_str("language")? {
        Some("fr") => "Bonjour",
        Some("en") | None => "Hello",
        _ => return Err(ErrorKind::InvalidArgument.into()),
    };
    call.extensions_mut().insert(Greeting(text));
    Ok(())
}

struct Limit(Semaphore);

impl Middleware for Limit {
    async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
        let _permit = self.0.try_acquire().map_err(|_| ErrorKind::Overloaded)?;
        next.run(call).await
    }
}

#[ruapc::service]
trait Greeter {
    async fn greet(&self, ctx: &Context, req: &()) -> Result<String>;
}

impl Greeter for () {
    async fn greet(&self, ctx: &Context, _: &()) -> Result<String> {
        let greeting = ctx.extensions().get::<Greeting>()
            .ok_or(ErrorKind::InvalidArgument)?;
        Ok(greeting.0.to_owned())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let config = SocketPoolConfig::stream_only();
    let mut router = Router::new(log_method);
    let mut group = router.with_middleware(Limit(Semaphore::new(16)));
    Arc::new(()).ruapc_export(group.with_middleware(select_greeting));
    let server = Server::create(router, &config)?;
    let addr = server.listen(([127, 0, 0, 1], 0).into()).await?;
    let ctx = Context::create(&config)?.with_endpoint(Endpoint::tcp([addr])?);
    let client = Client::default().with_middleware(select_greeting);
    let mut fields = ruapc::Metadata::new();
    fields.insert("language", "fr")?;
    let french = client.with_metadata(fields);
    assert_eq!(french.greet(&ctx, &()).await?, "Bonjour");
    assert_eq!(client.greet(&ctx, &()).await?, "Hello");
    let reply = ruapc::call_json(&french, &ctx, "Greeter/greet", &()).await?;
    assert_eq!(reply.body, r#"{"Ok":"Bonjour"}"#);
    server.stop();
    server.join().await;
    Ok(())
}
```

Pass `&mut group` to additional exports to share the limit.
Pass `&mut router` after the group's last use to inherit only `log_method`.

## Metadata and extensions

Use `call.method()`, `call.side()` and `call.format()` for the current RPC.
The remaining data depends on which side is running the layer.

| Accessor | Client | Server |
|---|---|---|
| `call.msg_meta()` | `None` because each attempt can have a different message ID | `Some(&MsgMeta)` with the received ID, timeout, attachment details and application fields |
| `call.metadata()` | Fields being prepared for this request | Received fields, also available as `ctx.metadata()` |
| `call.extensions()` | Local values for this outgoing call | Local values shared with the handler through `ctx.extensions()` |
| `call.context()` | The caller's context, possibly from a parent request | The current handler's context |

**Metadata** travels with the request only. Use `with_metadata` to supply
fields before the first client layer runs. This also works without any
middleware.

`ClientRequest` borrows the client. Pass it by value or reference to
`call_json`, `JsonMethod::call` or `fetch_openapi`. Typed calls can attach
buffers before or after `with_metadata`. Calls can reuse the same request
concurrently. Each starts with a snapshot that shares the encoded fields
and their index until edited. Buffer checkout and recovery follow the
[usual attachment rules](remote-memory.md).

Client layers can edit the snapshot through `call.outgoing_metadata_mut()`.
This returns `None` on the server and after the client freezes the fields for
the first attempt. Retries reuse the frozen snapshot. Inserting an existing
key replaces its value. Use `get` for bytes and `get_str` for checked UTF-8.
Responses carry no application metadata.

A request can carry up to 32 application keys. Each key is a 1–64 byte
[HTTP token](https://www.rfc-editor.org/rfc/rfc9110#section-5.6.2)
using lowercase ASCII letters, digits and the punctuation
``!#$%&'*+-.^_`|~``. The prefix `ruapc-` is reserved.
Native RPC callers must supply lowercase keys. Use
`Metadata::is_valid_key` to check a name before insertion.
Each value can contain up to 4,096 bytes. The complete
[encoded map](../ruapc-wire/README.md#metadata-and-payloads) is limited to
8,192 bytes including MessagePack headers. `metadata.encoded_len()` reports
this size, or zero when empty. Invalid insertions leave the map unchanged.
Internal [callback routing metadata](rdma-manager.md#reverse-calls) is hidden
from middleware and does not count toward these limits.
[Unary HTTP](builtin-services.md#unary-http-request-metadata) maps
`Authorization` to `authorization` by default. A single authentication
layer can read `call.metadata().get("authorization")` for both HTTP
and native RPC clients.
Debug formatting redacts values but displays keys. Validate received
fields before using them for access decisions.

**Extensions** stay local. Each side starts empty for every call, even
when callers share a context. Use `call.extensions_mut().insert(value)`
to set or replace the entry for a concrete `Send + Sync + 'static` type.
Outer layers can read values inserted by inner layers after
`next.run(call).await`. Use distinct newtypes for separate roles.
A cloned context or extension map keeps a snapshot of the mapping
and shares the stored objects. Later
insertions and removals affect only the edited mapping.

## Nested and reverse calls

On a nested call, `call.context().msg_meta()` may describe the incoming
parent. Outgoing metadata starts empty unless supplied with `with_metadata`.
Install `Propagate` on the client to copy selected fields from the parent.
It fills missing keys, preserving explicit values and edits by earlier layers.
`Propagate::new` checks the same key rules as `Metadata` and panics on
an invalid key. Use a constant for compile-time checking, or
`Propagate::try_new` to return an error at construction.
For example, a handler can forward the language preference to another server.

```rust
use ruapc::{Client, Context, Endpoint, JsonReply, Propagate, Result, call_json};

async fn forward(parent: &Context, endpoint: Endpoint) -> Result<JsonReply> {
    let ctx = parent.with_endpoint(endpoint);
    const FORWARD: Propagate<1> = Propagate::new(["language"]);
    let client = Client::default().with_middleware(FORWARD);
    call_json(&client, &ctx, "Greeter/greet", &()).await
}
```

`with_endpoint` keeps the deadline, clears the visible incoming metadata
and extensions, and retains a parent snapshot for explicit propagation.
A reverse call using the original context follows the same forwarding
rules. Register middleware on the receiving router to handle callbacks.

## Call and result

Pass the same `call` to `next.run(call).await` once to proceed. Passing
another call returns `ErrorKind::InvalidArgument`, even on the same context.
Return `Err(error)` before invoking `next` to skip the remaining layers and operation.
Import `ruapc::OutcomeExt` to inspect the result without knowing the
application's response or error type. The same classification applies to
client and server layers, including dynamic JSON calls.

```rust
use ruapc::{Call, Middleware, Next, Outcome, OutcomeExt, Status};

struct Observe;

impl Middleware for Observe {
    async fn handle<N: Next>(&self, call: &mut Call<'_>, next: N) -> Outcome<N> {
        let result = next.run(call).await;
        match result.status() {
            Status::Success => {}
            Status::ApplicationError => eprintln!("{} returned an error", call.method()),
            Status::FrameworkError(kind) => eprintln!("{} failed with {kind:?}", call.method()),
        }
        result
    }
}
```

A handler returning its declared error counts as `ApplicationError`, even
if that type is `ruapc::Error`. A layer rejecting a call counts as
`FrameworkError`. The latter also covers codec and transport failures.
The framework error kind is borrowed. Inspecting the status keeps the
reply intact.

Use `ErrorKind::Unauthenticated` for missing or invalid credentials and
`ErrorKind::PermissionDenied` for insufficient permissions. A server
rejection uses a framework error reply. Typed clients apply the declared
error's `From<ruapc::Error>` conversion after middleware returns.
[Dynamic JSON calls](../ruapc/README.md#call-a-method-by-name) preserve
the original envelope in `JsonReply`, even for a remote rejection. Use
`reply.status` to distinguish the two error sources. A local rejection has
no envelope and returns `Err`.

## Execution boundaries

- **Client.** Add layers before attaching buffers. The chain wraps one
  logical request, including connection acquisition, pre-acceptance retries
  and response decoding. `call_json`, `JsonMethod::call` and `fetch_openapi`
  use the supplied client's chain. Internal reverse memory and transport
  calls use their own clients. The normal connection and response timers
  start inside `next`. An inherited deadline still applies.
- **Server.** Middleware runs in the admitted handler task before decoding,
  including for unary HTTP. The runtime rechecks expiry before decoding
  and before invoking the handler. The [handler cap](../ruapc/README.md#call-settings)
  covers middleware and reply handoff. A panic unwinding through the server
  chain becomes `HandlerPanic`. Client middleware panics unwind to the caller.
  The server sends the final result after the chain returns, so layers
  cannot observe a later reply encoding or delivery failure.
- **Cancellation.** Bound waits using `call.context().remaining_time()`.
  Expiry does not interrupt running user code. Dropping the future returned
  by `next.run(call)` cancels local waiting. The peer may already be executing
  the request, so never infer that replay is safe. Use a guard for cleanup
  on cancellation. The client seals and recovers write targets outside the
  chain under the [normal recovery rules](remote-memory.md).

The compiler specializes the chain for each registration and client type.
The empty chain is `()`. Empty metadata and extension maps allocate nothing.
Client settings serialize separately from middleware, so install layers
after loading settings. A function accepting a configured client can take
`&Client<impl Middleware>` or use the generated service trait.
