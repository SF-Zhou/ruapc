# RuaPC

[![crates.io](https://img.shields.io/crates/v/ruapc.svg)](https://crates.io/crates/ruapc)
[![docs.rs](https://docs.rs/ruapc/badge.svg)](https://docs.rs/ruapc)

Typed, bidirectional RPC for Rust over TCP, WebSocket, HTTP/2 and optional RDMA,
using Tokio. Define a service once with `#[ruapc::service]` and use the same trait
and return types for its server implementation and generated clients.

**Alpha releases can break compatibility.** Check the
[migration notes](https://github.com/SF-Zhou/ruapc/blob/main/CHANGELOG.md)
before upgrading. The quick start uses
[0.2.0-alpha.12](https://github.com/SF-Zhou/ruapc/blob/v0.2.0-alpha.12/ruapc/README.md).
RPC middleware, `ClientRequest`, request metadata and per-call RDMA QoS are available on
`main` and have yet to ship in a release.

For the design and a complete service using remote reads and writes across
transports, see the [project README](https://github.com/SF-Zhou/ruapc#example).

## Quick start

Use Rust 1.100 or later. The default build needs a C compiler for jemalloc
and the metrics exporter's TLS dependency. Building jemalloc also requires
`sh` and `make`. TCP, WebSocket and HTTP need no RDMA
libraries. Add these dependencies to your application's `Cargo.toml`.

```toml
[dependencies]
ruapc = "0.2.0-alpha.12"
schemars = "1.2"
serde = { version = "1.0", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Save this program as `src/main.rs` and run `cargo run`. It starts a TCP
server, calls the echo service and shuts down the server.

```rust
use std::sync::Arc;

use ruapc::{Client, Context, Endpoint, Result, Router, Server, SocketPoolConfig};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, JsonSchema)]
struct Request {
    message: String,
}

#[ruapc::service]
trait EchoService {
    async fn echo(&self, ctx: &Context, request: &Request) -> Result<String>;
}

struct Echo;

impl EchoService for Echo {
    async fn echo(&self, _ctx: &Context, request: &Request) -> Result<String> {
        Ok(request.message.clone())
    }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let config = SocketPoolConfig::stream_only();
    let mut router = Router::default();
    EchoService::ruapc_export(Arc::new(Echo), &mut router);
    let server = Server::create(router, &config)?;
    let addr = server.listen("127.0.0.1:0".parse()?).await?;

    let ctx = Context::create(&config)?.with_endpoint(Endpoint::tcp([addr])?);
    let request = Request {
        message: "Rua!".into(),
    };
    let response = Client::default().echo(&ctx, &request).await?;
    assert_eq!(response, "Rua!");

    server.stop();
    server.join().await;
    Ok(())
}
```

The macro implements `EchoService` for `Client`, `ClientRequest` and
`ClientWithBuffers`. Import the trait to call its methods. Both peers use the wire name `EchoService/echo`.
To rename the trait without changing the wire name, set
`#[ruapc::service(name = "EchoService")]` on the renamed trait.

The request, application response and error types need Serde and
`schemars::JsonSchema`. Custom errors also implement `std::error::Error`
and `From<ruapc::Error>`. See the
[service macro](https://docs.rs/ruapc-macro/0.2.0-alpha.12/ruapc_macro/#names)
for naming and signature rules.

`Context` holds shared runtime state and the selected endpoint. Reuse it or
call `with_endpoint` to share connection pools. `Client` holds call settings.

For [RPC middleware](https://github.com/SF-Zhou/ruapc/blob/main/docs/middleware.md),
use `Client::default().with_middleware(check)` for outgoing calls or
`Router::new(check)` for all generated methods, including built-in RPCs.
To share a layer across selected services, create a group with
`let mut group = router.with_middleware(limit);` and pass `&mut group`
to each `ruapc_export`. Pass an async function taking
`&mut ruapc::Call<'_>` and returning `ruapc::Result<()>` for an admission
check. Implement `ruapc::Middleware` to run code before and after
`next.run(call).await`.

Use `client.with_metadata(fields).echo(&ctx, &req).await` to supply
request fields. The first layer sees them through `call.metadata()`.
Client layers can edit them with `call.outgoing_metadata_mut()`.
Handlers read them with `ctx.metadata()`. Server layers can pass typed
local data to handlers through `ctx.extensions()`. For nested calls, use
[`Propagate`](https://github.com/SF-Zhou/ruapc/blob/main/docs/middleware.md#nested-and-reverse-calls)
to forward selected fields.

## Transports and listeners

An `Endpoint` selects the outbound transport. The server's
`SocketPoolConfig::listen_mode` selects which protocols its listener accepts;
the default is TCP.

| Endpoint example | Required listener mode | Cargo feature for direct connections |
|---|---|---|
| `tcp://127.0.0.1:8000` | `ListenMode::TCP` | None |
| `ws://127.0.0.1:8000` | `ListenMode::WS` | None |
| `http://127.0.0.1:8000` | `ListenMode::HTTP` | None |
| `tcp+rdma://127.0.0.1:8000` | `ListenMode::TCP` for bootstrap | `rdma` |
| `ws+rdma://127.0.0.1:8000` | `ListenMode::WS` for bootstrap | `rdma` |
| `http+rdma://127.0.0.1:8000` | `ListenMode::HTTP` for bootstrap | `rdma` |

Combine listener flags with `|`, or use `ListenMode::UNIFIED` for all three
protocols on one port. This configuration enables TCP and HTTP.

```rust
use ruapc::{ListenMode, SocketPoolConfig};

let config = SocketPoolConfig {
    listen_mode: ListenMode::TCP | ListenMode::HTTP,
    ..SocketPoolConfig::stream_only()
};
```

For JSON settings and command-line flags, specify
[time and size units](https://github.com/SF-Zhou/ruapc/blob/main/docs/configuration.md)
such as `500ms` and `256MiB`. Rust callers can use `ruapc::units` to parse
these values when building a configuration.

Parse a string with `"http://127.0.0.1:8000".parse::<Endpoint>()?` to select HTTP.
RuaPC's typed HTTP client uses a persistent HTTP/2 stream with reverse RPC
support. With HTTP enabled on the quick start server, send a unary JSON
request to `POST /EchoService/echo` with `{"message":"Rua!"}` to get `{"Ok":"Rua!"}`.
Unary HTTP imports `Authorization` as [request metadata](https://github.com/SF-Zhou/ruapc/blob/main/docs/builtin-services.md#unary-http-request-metadata)
by default. Set `SocketPoolConfig::http_metadata_headers` to select the
headers to import, or use an empty list to disable imports.
Unary HTTP cannot carry reverse RPCs or buffer
attachments. HTTP mode also serves `/openapi.json` and `/rapidoc`.
`SocketPoolConfig::http_base_path` prefixes these routes.

Endpoint strings use numeric IP addresses and ports. A comma-separated group,
such as `tcp://127.0.0.1:8000,127.0.0.1:8001`, provides alternative addresses for
the same server. All addresses must share server state and, for RDMA, lease
records. The complete normalized group and scheme identify the peer.
Different groups remain independent even when they overlap. See the
[endpoint guide](https://github.com/SF-Zhou/ruapc/blob/main/docs/endpoints.md)
for syntax, identity and address fallback.

## Call settings

| [`Client`](https://docs.rs/ruapc/0.2.0-alpha.12/ruapc/struct.Client.html) field | Default | Effect |
|---|---|---|
| `connect_timeout` | 5 s | Shared connection budget across attempts and addresses |
| `timeout` | 1 s | Response budget once connected, including send-queue admission |
| `max_retries` | 2 | Additional attempts for transient failures before transport acceptance |
| `use_msgpack` | `true` | Set to `false` for JSON payloads |

On `main`, `Client::rdma_qos` defaults to `None` and inherits
`SocketPoolConfig::default_rdma_qos`. Use
`client.with_rdma_qos(qos).echo(&ctx, &req).await` to select a
[service level and traffic class](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-connection.md#request-level-rdma-qos)
for one call, including through `ruapcd`.

After acceptance, a missing reply can mean the method already ran. RuaPC
never automatically replays such calls. Nested calls inherit the parent's
remaining deadline. Running handlers can check `Context::is_expired()` to
stop cooperatively.

Set [`SocketPoolConfig::max_inflight_requests`](https://docs.rs/ruapc/0.2.0-alpha.12/ruapc/struct.SocketPoolConfig.html#structfield.max_inflight_requests)
to cap concurrent handlers across generated services and built-in methods.
Zero disables the cap. Custom `Router::add_method` callbacks manage their
own admission.

The server rejects calls over the cap with `Overloaded` before execution.
A full reply queue can produce the same error **after** execution.
Do not retry solely on that error.

The default `metrics` feature enables [RPC metrics](https://github.com/SF-Zhou/ruapc/blob/main/docs/metrics.md).
Install a [`metrics` 0.25](https://docs.rs/metrics/0.25/metrics/) recorder
before traffic or disable instrumentation with `default-features = false`.
`ruapcd` and the demo binaries also support
[collector export](https://github.com/SF-Zhou/ruapc/blob/main/docs/metrics.md#collector-export).

The default [`jemalloc` feature](https://github.com/SF-Zhou/ruapc/blob/main/docs/benchmark.md#allocator)
sets the global allocator only in the `ruapc` and `ruapcd` binaries.
Library users also compile jemalloc. To skip that native build while keeping
metrics, set `default-features = false` and `features = ["metrics"]`.

## Call a method by name

The [`ruapc` CLI](https://github.com/SF-Zhou/ruapc/blob/main/docs/cli.md)
can discover, call and benchmark services over TCP, WebSocket, HTTP/2
and RDMA. For the quick start service running on TCP port 8000, inspect
the server with `ruapc tcp://127.0.0.1:8000` and call the echo method with
`ruapc tcp://127.0.0.1:8000/EchoService/echo call -f message=Rua`.
For `+rdma` addresses the CLI defaults to [direct RDMA](https://github.com/SF-Zhou/ruapc/blob/main/docs/cli.md#direct-rdma)
with the `rdma` feature. On Linux, pass `--ruapcd PATH` to use
`ruapcd` with either build.

To discover available methods, call `ruapc::fetch_openapi(client, ctx).await?`.
It returns the peer's OpenAPI document as a JSON string, even over TCP alone.
The built-in [schema service](https://github.com/SF-Zhou/ruapc/blob/main/docs/builtin-services.md#schema-discovery)
exposes the complete document to RPC peers by default, including callers
over reverse connections.

Use `ruapc::call_json` with a known wire name and a `serde_json::Value`
or another type implementing `serde::Serialize`, `schemars::JsonSchema` and `Sync`.
It works over TCP, WebSocket, HTTP/2, direct RDMA and RDMA through `ruapcd`.
It keeps the client's timeout and retry settings and leaves the codec for
typed calls unchanged.

For this example, add `serde_json = "1"` to the quick start dependencies.

```rust
async fn example(client: &ruapc::Client, ctx: &ruapc::Context) -> ruapc::Result<()> {
    let request = serde_json::json!({"message": "Rua!"});
    let reply = ruapc::call_json(client, ctx, "EchoService/echo", &request).await?;
    assert_eq!(reply.body, r#"{"Ok":"Rua!"}"#);
    Ok(())
}
```

A `String` serializes as a JSON string. For an existing JSON document,
parse it into a `serde_json::Value` first. Use `Box<serde_json::value::RawValue>`
to preserve large integers and the original spelling of numbers.

For repeated calls, validate the name once with
`let method = ruapc::JsonMethod::new("EchoService/echo")?;`.
Reuse `method.call(client, ctx, &request).await?` across requests.
The method stores only the wire name and performs no schema lookup.

`reply.body` contains the original JSON result. Check the `reply.is_ok`
field on alpha.12. On `main`, call `reply.is_ok()` or match `reply.status`
to distinguish `Status::ApplicationError` from `Status::FrameworkError(kind)`.
A local, transport or reply decoding failure returns `Err`. Use the typed
API for RDMA callbacks or buffer attachments.

## Remote memory

`Client::with_read_buffers` borrows immutable sources. Clients attach owned
destinations with `with_write_buffers` or lend slots with `with_write_buffers_mut`.
Handlers use `CopyOp` ranges for `Context::remote_read` and `remote_write` on
every bidirectional transport. `remote_write` borrows its sources, so
concurrent handlers can share them.

Use `Result<BufferReply<T>>` on both sides to return owned destinations
with a successful response. Check `reply.response()` for the value and
`reply.destinations()` for availability. A completed call restores lent
buffers to their slots even on error, possibly after its deadline.
Cancelling the call can leave the slots empty.

The [remote-memory guide](https://github.com/SF-Zhou/ruapc/blob/main/docs/remote-memory.md)
covers usage examples, buffer sizing, transfer receipts and recovery rules.
See
[safety boundaries](https://github.com/SF-Zhou/ruapc/blob/main/docs/safe-boundaries.md)
for source validation, cancellation and ownership guarantees.

## Optional RDMA support

Linux applications can use a local
[client communication manager](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-manager.md)
by setting `SocketPoolConfig::rdma_manager_sock` to its Unix socket path.
This works with the default client build. Use matching SDK and daemon versions
and share the manager only with trusted clients and RDMA peers.
Each client `State` owns an application pool. The manager registers it and
owns the devices and sessions. Losing the established manager connection
terminates the client process.

Enable the `rdma` feature for direct RDMA clients, RDMA servers and
`ruapcd`. On Linux, `ruapc admin` can query
[daemon diagnostics](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-manager.md#read-only-diagnostics)
over the daemon's control socket without this feature.

```toml
ruapc = { version = "0.2.0-alpha.12", features = ["rdma"] }
```

RDMA builds require a C compiler, `pkg-config`, libclang and libibverbs
development files. Running requires a usable RDMA device and sufficient
locked-memory allowance. To try direct RDMA in the quick start, replace
`SocketPoolConfig::stream_only()` with `SocketPoolConfig::default()` and
`Endpoint::tcp([addr])?` with `Endpoint::rdma(ruapc::Transport::TCP, [addr])?`.
With the feature enabled, `SocketPoolConfig::default()` enables direct RDMA
and `stream_only()` disables it. In JSON, use `"rdma": {}` for the defaults.
Omitting the field disables direct RDMA.

The `rdma-ibv-query-gid-ex` feature also enables RDMA and selects libibverbs'
extended GID query backend. It requires headers and a runtime library from
rdma-core v32 or later. See
[GID query backends](https://github.com/SF-Zhou/ruapc/blob/main/ruapc-rdma/README.md#gid-query-backends)
and [RDMA configuration](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-connection.md).

## Documentation

- [API reference](https://docs.rs/ruapc/0.2.0-alpha.12/ruapc/)
- [Guides and contracts](https://github.com/SF-Zhou/ruapc/blob/main/docs/README.md)
- [Runnable demos](https://github.com/SF-Zhou/ruapc/blob/main/ruapc-demo/README.md)
- [Two-host benchmark results](https://github.com/SF-Zhou/ruapc/blob/main/docs/benchmark-results.md)
- [Changelog](https://github.com/SF-Zhou/ruapc/blob/main/CHANGELOG.md)

## License

Dual-licensed under [MIT](https://github.com/SF-Zhou/ruapc/blob/main/LICENSE-MIT)
and [Apache-2.0](https://github.com/SF-Zhou/ruapc/blob/main/LICENSE-APACHE).
