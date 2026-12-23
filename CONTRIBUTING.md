# Contributing to RuaPC

Read [DESIGN.md](DESIGN.md) for module boundaries and use the
[documentation index](docs/README.md) to find the contract affected by a change.

## Prerequisites

| Work | Requirements |
|---|---|
| Standalone schema and RDMA policy tests | Stable Rust. No RDMA libraries or device required |
| Standalone buffer, memory, wire and default core tests or benchmarks | Stable Rust and a C compiler for the jemalloc dev-dependency. No RDMA libraries or device required |
| Downstream TCP/WS/HTTP application | Stable Rust. Default builds also need a C compiler for the collector's TLS dependency. RDMA is disabled by default |
| Whole workspace, `ruapc-rdma` or direct RDMA builds | Stable Rust, C compiler, `pkg-config`, libclang and libibverbs development files (`libibverbs-dev` on Debian/Ubuntu) |
| Tests that open RDMA devices | Usable RDMA NIC or Soft-RoCE and sufficient locked-memory allowance |

`--workspace --all-features` enables the RDMA crate's optional
[`ibv-query-gid-ex` backend](ruapc-rdma/README.md#gid-query-backends), which
requires libibverbs headers and a runtime library from rdma-core v32 or later.

## Choosing features

The root workspace includes `ruapc-rdma` as an independent package. Select
packages with `-p` to build without verbs. Both `ruapc` and `ruapc-demo`
enable `metrics` by default and only their own `test-support` through a self
dev-dependency. The `metrics` feature includes [collector export](docs/metrics.md#collector-export)
for the demo binaries and `ruapcd`. For a single package, `--no-default-features`
removes instrumentation and collector dependencies. The `rdma` feature adds
direct RDMA independently.

| Target | Default | With `--features rdma` |
|---|---|---|
| `cargo build -p ruapc` or `cargo doc -p ruapc` | Stream transports and the `ruapcctl` diagnostics client | Adds direct RDMA and `ruapcd` |
| `cargo test -p ruapc` | Stream tests, including both README doctests | Adds RDMA cases and the RDMA-only integration targets |
| `cargo test -p ruapc --doc` | README example uses TCP, WS and HTTP | Also runs the example over TCP-bootstrapped RDMA |
| [RPC benchmarks](docs/benchmark.md#rpc-harnesses) | Stream cases | Adds RDMA cases |

The demo forwards `metrics` and `rdma` to the core. Cargo can also enable a
core feature through another dependency without enabling the demo's matching
feature. Use `SocketPoolConfig::stream_only()` for a stream-only pool in
either build. To compare the ordinary and development graphs, run
`cargo tree -p ruapc -e normal,build -f '{p} [{f}]'` and
`cargo tree -p ruapc -f '{p} [{f}]'`.

When changing a core or demo feature, update the corresponding
[`--build-features` report](ruapc-demo/README.md#comparing-direct-and-managed-rdma)
in `ruapc/src/lib.rs` or `ruapc-demo/src/app.rs`.

These commands exercise packages without the RDMA build prerequisites.

```bash
cargo test -p ruapc-bufpool -p ruapc-macro -p ruapc-schema
cargo test -p ruapc-memory
cargo test -p ruapc-rdma-policy
cargo test -p ruapc-wire
cargo test -p ruapc
cargo test -p ruapc --no-default-features
cargo test -p ruapc-demo
cargo test -p ruapc-demo --no-default-features
```

`cargo test -p ruapc-rdma-policy` exercises path ranking, per-NIC coverage
and rebalancing without building the RPC runtime or verbs.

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
cargo check --workspace --tests
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p ruapc-rdma --all-targets --no-default-features -- -D warnings
cargo test -p ruapc-rdma --no-default-features
cargo test -p ruapc --features rdma
cargo test -p ruapc --no-default-features --features rdma,metrics --test test_managed_admin
cargo test -p ruapc --no-default-features --features rdma
cargo test --workspace --all-features
```

The two core RDMA suites exercise the default ioctl/sysfs GID backend
with and without metrics. The all-feature workspace suite exercises the
extended libibverbs backend. Each `cargo test` command above includes doctests.

Run formatting and Clippy before committing. PRs target `main`, and all CI
checks must pass before merging. [CI](.github/workflows/rust.yml) runs lint,
RDMA tests and coverage in parallel on Linux x86-64 and ARM64. Both the RDMA
and coverage jobs use Soft-RoCE. The RDMA job includes the demo tests and
runs all-feature doctests separately because `cargo llvm-cov` skips doctests.
Pushing a new commit to a PR cancels the previous run for that PR.

The x86-64 lint job also builds `ruapcd` in release mode to catch trait
resolution overflows during code generation without `test-support`. Reproduce
this build with `cargo build -p ruapc --release --features rdma --bin ruapcd`.

The stream job blocks libibverbs detection, checks the standalone RDMA
policy crate and tests the core with and without metrics.
Buffer initialization tests also run under Miri. Run them locally with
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
cargo clippy -p ruapc --all-targets --no-default-features -- -D warnings
cargo test -p ruapc --doc
cargo test -p ruapc --doc --features rdma
cargo test -p ruapc-demo --no-default-features --features ruapc/rdma --test test_endpoint --test test_client_cli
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

Cargo skips targets with unmet `required-features` and reports missing
features when a target is named explicitly. Of the nine RDMA-only
integration targets, only `test_managed_scheduler` also requires `metrics`.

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

## Releases

Release tags publish bufpool, memory, macro, schema, RDMA policy, RDMA, wire
and core in dependency order through [the release workflow](.github/workflows/release.yml).
Run `cargo publish --dry-run --workspace --exclude ruapc-demo` from a clean
checkout to package and verify the release without uploading it.

For a new crate, [crates.io Trusted Publishing](https://crates.io/docs/trusted-publishing)
requires an initial publication using an API token. Choose a version earlier
than the upcoming tag so the workflow can publish the tagged version. Before
pushing the tag, configure the new crate to trust `SF-Zhou/ruapc`, workflow
`release.yml`, environment `release`. A dry run cannot verify these permissions.

<a id="license"></a>

Contributions are dual-licensed under MIT and Apache-2.0.
