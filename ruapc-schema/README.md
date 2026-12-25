# ruapc-schema

Generate method schemas and OpenAPI 3.0 documents without the RPC runtime,
transports or registered memory.

1. Call `SchemaRegistry::register::<Req, Rsp>()` for each method. Supply
   the complete wire response type, including its `Result` envelope.
2. Keep the returned `MethodSchema` with its validated `Service/method` name.
   Use the same registry for every method in the directory.
3. Pass an iterator of `(&str, &MethodSchema)` pairs to `SchemaRegistry::build`.
   Each method becomes a JSON POST route. The registry snapshots shared
   definitions so subsequent builds preserve their references.

[`Router`](../docs/builtin-services.md#discovery-and-dispatch) in `ruapc`
validates names, registers handlers and dispatches calls.

Run `cargo test -p ruapc-schema` for standalone tests.
