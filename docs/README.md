# Documentation

Start with the [crate quick start](../ruapc/README.md#quick-start) for a
TCP service or the [project example](../README.md#example) for remote
memory.

Run `cargo doc -p ruapc --no-deps --open` for the local API reference.
Add `--features rdma` to include direct RDMA APIs.

## Use and operate RuaPC

| Task | Guide |
|---|---|
| Set timeouts and memory limits with explicit units | [Time and size units](configuration.md) |
| Check requests, share local extensions and propagate metadata | [RPC middleware](middleware.md) |
| Send application metadata with a unary JSON POST | [Unary HTTP request metadata](builtin-services.md#unary-http-request-metadata) |
| Address one server through multiple equivalent addresses | [Server endpoints](endpoints.md) |
| Explore services, export OpenAPI, call and benchmark methods | [RuaPC CLI](cli.md) |
| Configure RDMA paths and diagnose connection failures | [Connection lifecycle](rdma-connection.md) |
| Select a service level or traffic class for an RPC | [Request-level RDMA QoS](rdma-connection.md#request-level-rdma-qos) |
| Share RDMA resources across Linux client processes and containers | [Client communication manager](rdma-manager.md) |
| Run examples, HTTP calls or verified load tests | [Demo](../ruapc-demo/README.md) |
| Attach buffers, copy logical ranges and recover memory | [Remote memory](remote-memory.md) |
| Allocate and register buffers | [Buffer pool](../ruapc-bufpool/README.md) |
| Validate and plan memory copies without the RPC runtime | [Memory crate](../ruapc-memory/README.md) |
| Evaluate RDMA path selection and rebalancing without verbs | [RDMA policy crate](../ruapc-rdma-policy/README.md) |
| Use the low-level verbs crate | [RDMA crate](../ruapc-rdma/README.md) |
| Generate schemas and OpenAPI documents without the RPC runtime | [Schema crate](../ruapc-schema/README.md) |
| Encode and decode RPC messages without the RPC runtime | [Wire crate](../ruapc-wire/README.md) |
| Compare RPC latency and remote-memory throughput on two physical hosts | [Benchmark results](benchmark-results.md) |
| Run benchmark harnesses and compare builds | [Measurement guide](benchmark.md) |
| Record and export throughput, latency and failures | [RPC metrics](metrics.md) |
| Upgrade between releases | [Changelog](../CHANGELOG.md) |

## Implementation contracts

Each guide owns a distinct part of the design. Start at
[architecture](../DESIGN.md) for the module map and request lifecycle.

| Contract | Reference |
|---|---|
| Metadata, payload formats and framing | [Wire format](../DESIGN.md#message-ownership-and-framing) |
| Endpoint strings, complete-group identity and address fallback | [Server endpoints](endpoints.md) |
| Registration, DMA ownership, source validation and recovery | [Safety boundaries](safe-boundaries.md) |
| Built-in RPCs, discovery and private RDMA body delivery | [Built-in services](builtin-services.md) |
| RDMA bootstrap, negotiation, paths and peer maintenance | [Connection lifecycle](rdma-connection.md) |
| WRIDs, completion authority and QPN reuse | [Completion identity](wrid.md) |
| Stream queues, byte budgets and batching | [Stream admission](../DESIGN.md#stream-admission-and-batching) |
| RDMA queues, READ admission and CQ credit retirement | [Capacity](rdma-capacity.md) |
| Managed submissions, scheduling, grant reuse and RPC completions | [Virtual queues](rdma-manager.md#virtual-queues) |
| CQ routing, dispatch, bounded drains and shutdown | [Poller](qp-registry.md) |
| Service declaration rules and generated API | [Service macro](../ruapc-macro/src/lib.rs) |

## Development plans

The [RDMA session roadmap](rdma-roadmap.md) describes proposed changes to
path ownership, failure recovery and scheduling, with validation criteria.

## Maintaining the docs

Update the guide that owns a contract. Summarize and link to it elsewhere.
Keep the root [README](../README.md) focused on the project's core
design, illustrated by a complete service and remote-memory example. Crate
READMEs cover installation, first use and APIs. DESIGN maps modules to
responsibilities. Rustdoc covers caller obligations.
The [core crate README](../ruapc/README.md) owns the minimal service quick start
and is published on crates.io. Use absolute links there. Cross-reference the
two introductions and keep their examples complementary. Avoid copying
configuration tables, protocol proofs or validation commands between these layers.

Document current behavior in English, matching code names and units. Keep
historical changes in the changelog and raw benchmark samples, build logs and
rejected experiments outside `docs/`. Before each release, rerun the
[two-host benchmark](benchmark-results.md#reproduce-the-measurements) and
update the report and [website](../site/README.md) together.
Preserve useful section anchors and check links and examples when moving content.
