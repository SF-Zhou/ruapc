# ruapc-macro

The [`ruapc`](https://crates.io/crates/ruapc) crate re-exports this macro
as `#[ruapc::service]`. Apply it to an async trait to generate router
registration and implementations of the trait for `Client`, `ClientRequest` and
`ClientWithBuffers`.

See the [quick start](https://github.com/SF-Zhou/ruapc/blob/main/ruapc/README.md#quick-start)
for a complete service and the [macro reference](https://docs.rs/ruapc-macro/0.2.0-alpha.12/ruapc_macro/)
for method signatures, wire names and return types.
