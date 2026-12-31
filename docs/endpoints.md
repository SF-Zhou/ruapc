# Server endpoints

An `Endpoint` selects one outbound transport and a nonempty group of
equivalent addresses for one server. An RDMA endpoint also specifies the
stream transport for discovery and setup. The pool chooses an address
within the group.

## Listener modes

`SocketPoolConfig::listen_mode` controls incoming connections only. The
default is `ListenMode::TCP`. Combine any nonempty set of flags with `|` or
use `ListenMode::UNIFIED` for all three.

```rust
use ruapc::{ListenMode, SocketPoolConfig};

let config = SocketPoolConfig {
    listen_mode: ListenMode::TCP | ListenMode::HTTP,
    ..Default::default()
};
```

| Flag | Accepts |
|---|---|
| `TCP` | Framed TCP |
| `WS` | WebSocket RPC after an HTTP/1.1 GET upgrade |
| `HTTP` | Bidirectional HTTP/2 RPC, unary JSON POSTs, OpenAPI and RapiDoc |

The HTTP and WebSocket flags are independent. RDMA needs the flag matching
the chosen bootstrap transport. The typed HTTP route `POST /_rpc` requires
HTTP/2 and returns 505 over HTTP/1.1. Unary JSON methods also work over
HTTP/1.1. Configure the same `http_base_path` on both ends for HTTP routes.
For managed `http+rdma`, the [daemon](rdma-manager.md#start-and-configure)
acts as the HTTP client.

`FromStr`, Serde and the demo server's `--listen-mode` option accept
case-insensitive names separated by `|`, with optional surrounding whitespace,
for example `tcp|http` or `HTTP | WS`. `unified` enables all three. Display and
serialization use uppercase protocol names in `TCP`, `HTTP`, `WS` order, such
as `"TCP | HTTP"`. Quote combinations in the shell.

```bash
cargo run -p ruapc-demo --bin server -- --listen-mode 'tcp|http'
```

## String format

Use one scheme and a comma-separated list of numeric IP addresses with
ports. Enclose IPv6 addresses in square brackets. RDMA uses
`<bootstrap>+rdma`.

```text
tcp://192.0.2.10:8000,192.0.2.11:8000
ws://192.0.2.10:8000,192.0.2.11:8000
http://192.0.2.10:8000,192.0.2.11:8000
tcp+rdma://192.0.2.10:8000,192.0.2.11:8000
ws+rdma://192.0.2.10:8000,192.0.2.11:8000
http+rdma://192.0.2.10:8000,192.0.2.11:8000
tcp://[2001:db8::10]:8000,[2001:db8::11]:8000
```

The `Endpoint` parser rejects hostnames, paths, empty entries, additional
schemes in the list and bare `rdma://`. Scheme names are case-insensitive.
Construction sorts and deduplicates addresses, so input order conveys no
preference. The [`ruapc` CLI](cli.md#choose-a-transport) can also resolve
a single hostname and extract a base path for `http://` or direct
`http+rdma://` connections. Use one address per URL with `curl` or a browser.

## Storage and interchange

`Display`, `FromStr`, Serde and the demo CLI share this format. JSON and
MessagePack both store a single string. Here is a JSON example.

```json
"http+rdma://127.0.0.1:8000,127.0.0.1:8001"
```

All builds can construct and serialize RDMA endpoints. Connecting requires
either the `rdma` feature with an enabled pool (`SocketPoolConfig::rdma` set
to `Some(...)`) or a [local manager](rdma-manager.md) on Linux. Without
either backend the call returns `InvalidArgument`.

## Identity and caller obligations

The pool identifies a peer by **scheme and complete normalized address group**.
For example, `[a, b]` and `[b, a, a]` share an entry. The groups `[a]` and
`[a, b, c]` each have their own entry. Changing `tcp+rdma` to `http+rdma`
also selects a distinct entry.

Within an RDMA peer the pool selects a session by
[service level and traffic class](rdma-connection.md#request-level-rdma-qos).
QoS leaves the endpoint URI, equality and bootstrap address group unchanged.

Callers must ensure every address reaches the same server `State`, including
the same opening batches and leases for [RDMA bootstrap](rdma-connection.md).
RuaPC neither verifies server identity nor merges groups after connecting.

## Acquisition and retries

`Client::connect_timeout` covers all acquisition attempts. Each attempt gets
a share of the remaining time. Address fallback within an attempt works even
with `Client::max_retries = 0`.

**Stream transports.** TCP, WebSocket and HTTP/2 each cache one outbound
stream per group. Concurrent callers share one dial. The pool ranks addresses
by cooldown, failure count and rotation, and divides the remaining attempt
budget among untried addresses. Cooldown affects order without adding a wait.
With a zero connection budget, a call can reuse a live stream but cannot
start a new dial.

A successful dial wakes all callers. A stream already closed at publication
counts as a failed address. If all addresses fail without a timeout, current
waiters receive the same error and a new call can try immediately. After a
cancelled dial or a failed round with a timeout, another waiter can take
over within its own budget.

**RDMA.** The selected [logical session](rdma-connection.md#logical-sessions)
can use several queue pairs (QPs). The pool can open multiple paths in
parallel and use the first verified path while it fills the remaining
[configured targets](rdma-connection.md#connection-targets). With one
slot, the pool starts one attempt and can [try a second remote NIC](rdma-connection.md#acquisition-repair-and-backoff)
if setup stalls.

Only transient failures before transport acceptance can trigger a client
retry. A missing reply after acceptance never triggers automatic replay.
Nested calls inherit the parent's remaining deadline.

## Rust API

Use `Endpoint::tcp` or `Endpoint::new` for streams and `Endpoint::rdma` for
RDMA. Each constructor takes an address iterator and returns `Result<Endpoint>`.
`addrs()` borrows the normalized addresses. `scheme()` includes any bootstrap
prefix, while `transport().scheme()` returns only the transport name.
`bootstrap_endpoint()` returns the corresponding stream endpoint for RDMA.

This example uses `ruapc`, `serde_json` and `rmp-serde`. It needs neither a Tokio
runtime nor the RDMA feature.

```rust
use ruapc::{Endpoint, Transport};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let single = Endpoint::tcp(["127.0.0.1:8000".parse()?])?;
    let group = Endpoint::new(Transport::HTTP, [
        "127.0.0.1:8001".parse()?,
        "127.0.0.1:8000".parse()?,
        "127.0.0.1:8000".parse()?,
    ])?;
    assert_eq!(group.to_string(), "http://127.0.0.1:8000,127.0.0.1:8001");
    assert_eq!(group.addrs().len(), 2);
    let parsed: Endpoint = group.to_string().parse()?;
    assert_eq!(parsed, group);
    assert_eq!(single.transport(), Transport::TCP);

    let rdma = Endpoint::rdma(Transport::HTTP, group.addrs().iter().copied())?;
    assert_eq!(rdma.transport(), Transport::RDMA);
    assert_eq!(rdma.bootstrap_transport(), Some(Transport::HTTP));
    assert_eq!(
        rdma.to_string(),
        "http+rdma://127.0.0.1:8000,127.0.0.1:8001",
    );
    let json = serde_json::to_string(&rdma)?;
    assert_eq!(serde_json::from_str::<Endpoint>(&json)?, rdma);
    let messagepack = rmp_serde::to_vec(&rdma)?;
    assert_eq!(rmp_serde::from_slice::<Endpoint>(&messagepack)?, rdma);
    Ok(())
}
```

Pass the constructed endpoint to `Context::with_endpoint(endpoint)`. Clone it
when another context needs the same group; contexts sharing a client `State`
reuse that group's pool entry.
