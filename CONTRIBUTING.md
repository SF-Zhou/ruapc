# Contributing to RuaPC

Read [DESIGN.md](DESIGN.md) for module boundaries and use the
[documentation index](docs/README.md) to find the contract affected by a change.

## Prerequisites

| Work | Requirements |
|---|---|
| Standalone schema tests | Stable Rust; no RDMA libraries or device required |
| Standalone memory and wire tests or benchmarks | Stable Rust and a C compiler for the jemalloc dev-dependency; no RDMA libraries or device required |
| Downstream TCP/WS/HTTP application | Stable Rust; RDMA disabled by default |
| Workspace builds, tests and RPC benchmarks | Stable Rust, C compiler, `pkg-config`, libclang and libibverbs development files (`libibverbs-dev` on Debian/Ubuntu) |
| Tests that open RDMA devices | Usable RDMA NIC or Soft-RoCE and sufficient locked-memory allowance |

`--all-features` enables the RDMA crate's optional
[`ibv-query-gid-ex` backend](ruapc-rdma/README.md#gid-query-backends), which
requires libibverbs headers and a runtime library from rdma-core v32 or later.

The core crate's self dev-dependency enables RDMA for its tests and benchmarks.
Selecting a TCP test does not remove that build dependency. Stream-only demo
tests and allocator, memory, macro, schema and wire tests can run without an
RDMA device:

```bash
cargo test -p ruapc-bufpool -p ruapc-macro -p ruapc-schema
cargo test -p ruapc-memory
cargo test -p ruapc-wire
cargo test -p ruapc-demo --no-default-features
```

To check schema generation and OpenAPI projection without building
the RPC runtime, run `cargo test -p ruapc-schema`.

`cargo test -p ruapc-memory` covers logical-space validation, copy planning and
immutable source copies without building the RPC runtime or verbs. Transfer
execution, write-target recovery and completion witnesses remain covered by
the core and RDMA tests.

`cargo test -p ruapc-wire --all-features` covers message codecs, direct buffer
serialization and pure RDMA framing without the RDMA build prerequisites.
Registered-buffer payload ownership and typed RDMA error conversion belong
to `ruapc` and are covered by its tests.

## Workflow

Branch from `main`, add tests for changed behavior, and run:

```bash
cargo build --workspace --all-features
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p ruapc-rdma --all-targets --no-default-features -- -D warnings
cargo test -p ruapc-rdma --no-default-features
cargo test --workspace --all-features
```

The separate `ruapc-rdma` checks exercise its default ioctl/sysfs GID backend;
the all-feature workspace checks exercise the libibverbs backend.

Run formatting and Clippy before committing. PRs target `main`, and all CI
checks must pass before merging. [CI](.github/workflows/rust.yml) runs formatting,
release Clippy, README doctests and coverage on Linux x86-64 and ARM64 with
Soft-RoCE, plus standalone memory tests, Clippy and rustdoc without RDMA setup.
The buffer initialization tests also run under Miri. Run them locally with
`cargo +nightly miri test -p ruapc-bufpool --lib zero_initialized`.

Use two-component `x.y` version requirements for dependencies by default
(for example, `"0.2"`). Use a patch-level minimum or an exact requirement only
when necessary, and document the reason. Keep workspace crate dependencies
pinned to the shared release version as described in the root `Cargo.toml`.

Prefer file-level imports over inline absolute paths: import the item once
(`use crate::module::Item;`) and refer to `Item` in the body rather than
repeating `crate::module::Item`. Keep an inline path for visibility
restrictions such as `pub(in crate::module)`, for names that would collide in
the local scope, inside macro-generated token streams, and for feature-gated
items whose `cfg` cannot be carried by the import unchanged.

Use `module.rs` instead of `module/mod.rs` when a module has no child source
files. Re-export shared items from their owning module rather than introducing
another module only to forward imports.

Keep all unit tests under `src/` inline after the production code in the tested
source file, inside `#[cfg(test)] mod tests` or topic-specific test modules.
Do not create separate unit-test files or directories under `src/`. Shared
test helpers may live in a `test_utils.rs` module. Integration tests stay under
`tests/`, with entry files named `test_<topic>.rs`; trybuild fixtures keep their
paired source and diagnostic filenames.
Keep Cargo's automatic test and benchmark discovery enabled. Inline trivial
setup expressions at their call sites. Shared harness helpers that need a
module belong under `src/`, behind a test-support or benchmark feature, and
are imported through the crate rather than `#[path]`. A self dev-dependency
can enable the test-support feature for integration tests without enabling it
in normal builds. Keep explicit benchmark entries only for settings such as
`harness = false` and `required-features`.

For public API, feature or rustdoc changes, also check:

```bash
cargo check -p ruapc --no-default-features --lib
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --all-features --no-deps
RUSTDOCFLAGS='-D warnings' cargo doc -p ruapc --no-default-features --no-deps
```

For metrics changes, check the dependency graph with and without the feature,
including dependencies for tests and benchmarks. Compare the two benchmark
builds using the same workload.

```bash
cargo tree -p ruapc --edges all
cargo tree -p ruapc --no-default-features --edges all
cargo bench -p ruapc --bench echo
cargo bench -p ruapc --no-default-features --bench echo
```

The default build includes the `metrics` facade. Disabling default features
removes it from the dependency graph.

## RDMA tests

For Soft-RoCE, replace `eth0` with an active Ethernet interface on the test host:

```bash
sudo modprobe rdma_rxe
sudo rdma link add rxe_0 type rxe netdev eth0
sudo prlimit --pid $$ -l=unlimited
RUAPC_PREFER_RXE=1 cargo test --workspace --all-features
```

`RUAPC_PREFER_RXE` selects devices whose names begin with `rxe`; it does not
create one. With physical RDMA hardware, omit that environment variable.

## Design and validation

- Allocation, serialization, dispatch and RDMA posting changes require release
  comparisons using the [benchmark method](docs/benchmark.md#comparing-results).
- Remote-memory changes must exercise cancellation, failure and forgotten
  futures against the [ownership and validation contracts](docs/safe-boundaries.md).
  Check both memory recovery and result validity; one does not imply the other.
- Documentation changes belong in the [owning guide](docs/README.md#maintaining-the-docs).
  Keep examples, links and public API descriptions consistent with the code.

Release tags publish bufpool, memory, macro, schema, RDMA, wire and core in
dependency order through [the release workflow](.github/workflows/release.yml).
The demo is not published.

<a id="license"></a>

Contributions are dual-licensed under MIT and Apache-2.0.
