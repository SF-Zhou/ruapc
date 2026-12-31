# RuaPC

[![Rust](https://github.com/SF-Zhou/ruapc/actions/workflows/rust.yml/badge.svg)](https://github.com/SF-Zhou/ruapc/actions/workflows/rust.yml)
[![codecov](https://codecov.io/gh/SF-Zhou/ruapc/graph/badge.svg?token=G3US2MDB26)](https://codecov.io/gh/SF-Zhou/ruapc)
[![crates.io](https://img.shields.io/crates/v/ruapc.svg)](https://crates.io/crates/ruapc)
[![stability-wip](https://img.shields.io/badge/stability-wip-lightgrey.svg)](https://github.com/mkenney/software-guides/blob/master/STABILITY-BADGES.md#work-in-progress)

Safe remote memory and typed RPC for Rust, with zero-copy RDMA and a shared
buffer API over TCP, WebSocket and HTTP/2.

Attach buffers to a typed async call. The handler can read the input into
local buffers, transform the bytes in place and write the result into the
caller's destinations. RDMA moves the bytes directly between registered
buffers. TCP, WebSocket and HTTP/2 use validated copies with the same API.

**Alpha releases can break compatibility.** Check the
[migration notes](CHANGELOG.md) before upgrading.

<img src="docs/logo.png" alt="RuaPC" width="256" height="256">

- **One service contract.** `#[service]` generates server registration and typed
  clients that implement the same trait, with the same declared return types.
- **Explicit memory ownership.** Borrow immutable inputs and lend or transfer
  output buffers. The runtime handles registration and tracks completion.
- **Shared listeners.** TCP, WebSocket and HTTP can share one port.
  HTTP also serves unary JSON calls, OpenAPI and RapiDoc.
- **Call controls.** Choose MessagePack or JSON, propagate deadlines, limit
  concurrent handlers and track [RPC metrics](docs/metrics.md). Use
  [middleware](docs/middleware.md) to check request metadata and share
  typed values with handlers.

The [two-host benchmark results](docs/benchmark-results.md) compare 16 B echo
latency, concurrent RPC throughput and verified 1 MiB reads and writes across
TCP, WebSocket, HTTP/2 and RDMA, including `ruapcd`.

See the [website](https://sf-zhou.github.io/ruapc/) and
[API reference](https://docs.rs/ruapc/0.2.0-alpha.13/ruapc/).

## Example

This complete program defines a service that uppercases a client's buffer.
The request carries only a byte count. The handler uses `remote_read` to pull
the input, transforms the received bytes in place, then uses `remote_write`
to fill the client's output buffer before replying.

The default build needs Rust 1.100 or later, a C compiler, `sh` and `make`.
For a minimal TCP service, see the [quick start](ruapc/README.md#quick-start).
For this example, add the following to your application's `Cargo.toml`.

```toml
[features]
rdma = ["ruapc/rdma"]

[dependencies]
ruapc = "0.2.0-alpha.13"
schemars = "1.2"
serde = { version = "1.0", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Save the following program as `src/main.rs` and run `cargo run`. It exercises
the same service over TCP, WebSocket and HTTP/2 without RDMA libraries or
hardware. `cargo run --features rdma` also adds the RDMA endpoint to the loop,
which requires a usable RDMA device.

```rust
use std::sync::Arc;

use ruapc::{
    BufferReply, Client, Context, CopyOp, Endpoint, ListenMode, Result, Router, Server,
    SocketPoolConfig,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

// 1. Define the shared service contract and its small control request.
#[derive(Serialize, Deserialize, JsonSchema)]
struct Request {
    len: u64,
}

#[ruapc::service]
trait TransformService {
    async fn uppercase(&self, ctx: &Context, req: &Request) -> Result<BufferReply<u64>>;
}

struct Transform;

// 2. Implement the operation, independently of the connection's transport.
impl TransformService for Transform {
    async fn uppercase(&self, ctx: &Context, req: &Request) -> Result<BufferReply<u64>> {
        let len = usize::try_from(req.len)?;
        let mut local = ctx.state.buffer_pool.allocate(len)?;
        local.set_len(len);

        // Offsets address logical byte spaces, even with multiple buffers.
        let ops = [CopyOp::new(0, 0, req.len)];
        let mut data = ctx.remote_read(&ops, vec![local]).await?;
        for buffer in &mut data {
            buffer.make_ascii_uppercase();
        }

        // Borrow the transformed buffers for the write.
        let written = ctx.remote_write(&ops, &data).await?;
        Ok(written.into_reply(req.len))
    }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    // 3. Register the implementation and start a server on an available port.
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..Default::default()
    };
    let mut router = Router::default();
    TransformService::ruapc_export(Arc::new(Transform), &mut router);
    let server = Server::create(router, &config)?;
    let addr = server.listen("127.0.0.1:0".parse()?).await?;

    // 4. Create client state and allocate reusable input/output buffers.
    let base = Context::create(&config)?;
    let client = Client::default();
    let mut src = base.state.buffer_pool.allocate(4)?;
    src.set_len(4);
    src.copy_from_slice(b"Rua!");
    let mut dst = base.state.buffer_pool.allocate(4)?;
    dst.set_len(4);

    // 5. Reuse the service, client and buffers across transports.
    for scheme in [
        "tcp",
        "ws",
        "http",
        #[cfg(feature = "rdma")]
        "tcp+rdma",
    ] {
        let endpoint: Endpoint = format!("{scheme}://{addr}").parse()?;
        let ctx = base.with_endpoint(endpoint);
        dst.fill(0);

        let reply = client
            .with_read_buffer(&src)
            .with_write_buffer_mut(&mut dst)
            .uppercase(&ctx, &Request { len: 4 })
            .await?;

        assert_eq!(*reply.response(), 4);
        assert_eq!(&*src, b"Rua!");
        assert_eq!(&*dst, b"RUA!");
        println!("{scheme}: {}", std::str::from_utf8(&dst)?);
    }

    server.stop();
    server.join().await;
    Ok(())
}
```

`#[service]` implements `TransformService` for `Client`, `ClientRequest` and
`ClientWithBuffers`. Import the trait wherever you call `uppercase`.
Each `base.with_endpoint(...)` selects a transport and server address group
while sharing the same pools. The handler uses its incoming `Context` for
remote-memory operations on that stream or RDMA session.

## Remote read/write

The request and reply carry byte counts. Separate transfers move the data.
Both sides use `Result<BufferReply<T>>`. Only `T` is serialized on success.
The client adds the local destination status.

A buffer list forms one logical byte space by concatenating its `len()` values.
`CopyOp::new(src_offset, dst_offset, len)` selects ranges in those spaces,
independently of how either side divides memory into buffers. See the
[spaces and copy operations guide](docs/remote-memory.md#spaces-and-copy-operations)
for buffer sizing, validation rules and the operation reference.

`remote_write` returns a `WriteReceipt` on success. The handler calls
`into_reply(value)` to pair it with the response. A handler that sends no
bytes can use `ctx.sent_nothing()`. The service defines which bytes are valid.

- **Lent destinations.** `with_write_buffer_mut(&mut dst)` restores `dst`
  before the call returns, even on error. Recovery can exceed the deadline.
  Dropping or forgetting the call can leave the slot empty.
- **Owned destinations.** `with_write_buffers(vec![dst])` transfers ownership.
  Check `reply.destinations()` on success. See the
  [remote-memory guide](docs/remote-memory.md) for recovery after errors.

## Safe memory across transports

Both sides borrow immutable sources. The runtime takes ownership of
destinations. While a posted RDMA READ can write them, neither the caller
nor another CPU copy or READ can access those bytes. The runtime retains them
until completion evidence or successful queue-pair destruction allows recovery.
A timeout or cancelled task alone cannot release posted memory.

RDMA uses **READ in both directions**. For `remote_read`, the server reads the
client's registered source into its local buffers. For `remote_write`, a reverse
RPC asks the client to read the server's source into its own destinations and
acknowledge completion.

These memory operations require a bidirectional connection. See
[transports and listeners](ruapc/README.md#transports-and-listeners) for the
streaming and unary HTTP interfaces, and the
[remote-memory guide](docs/remote-memory.md) for the copy-based fallback on
stream transports.

For `remote_read`, completed RDMA READs are validated through the original
borrowing request future, under the documented request-ID and cooperating-peer
assumptions. Source reuse after a failed or cancelled call does not prove that
remote DMA has stopped. Recovered error bytes are reusable memory, but are not
a valid transfer result. See
[safety boundaries](docs/safe-boundaries.md#application-read-source-validation-and-recovery)
for the precise ownership, validation and failure contracts.

## RDMA

With the [optional `rdma` feature](ruapc/README.md#optional-rdma-support),
the example includes `tcp+rdma` automatically. Its unified listener also
accepts `ws+rdma` and `http+rdma`. Only the bootstrap transport changes.

With the feature enabled, the default configuration initializes RDMA resources.
See [RDMA requirements](ruapc-rdma/README.md#requirements-and-discovery)
for libraries and devices, and the [connection guide](docs/rdma-connection.md)
for bootstrap, path configuration and [per-call QoS](docs/rdma-connection.md#request-level-rdma-qos).

On Linux, mutually trusted clients can share RDMA sessions through
[`ruapcd`](docs/rdma-manager.md). Set `SocketPoolConfig::rdma_manager_sock`
on the client. Each client `State` owns an application pool that the daemon
registers. Only the daemon and server need direct RDMA support.

## Run the demos

The [demo quick start](ruapc-demo/README.md#quick-start) runs a service host and
typed client in separate processes. The same guide covers HTTP calls, interactive
API documentation, remote-memory workloads and load testing.

With the demo server running, use the [`ruapc` CLI](docs/cli.md) to explore
the service and send a JSON string.

```bash
cargo run -p ruapc -- tcp://localhost:8000
cargo run -p ruapc -- tcp://localhost:8000/EchoService/echo
cargo run -p ruapc -- tcp://localhost:8000/EchoService/echo call --text hello
# {"Ok":"hello"}
```

## Further reading

- [Documentation index](docs/README.md)
- [Architecture and request lifecycle](DESIGN.md)
- [Running benchmarks and comparing builds](docs/benchmark.md)
- [Changelog and migration notes](CHANGELOG.md)

## License

Dual-licensed under [MIT](LICENSE-MIT) and [Apache-2.0](LICENSE-APACHE).
