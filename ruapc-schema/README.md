# ruapc-schema

Generate method schemas and OpenAPI 3.0 documents without the RPC runtime,
transports or registered memory.

1. Call `SchemaRegistry::register::<Req, Rsp>()` for each method. Supply
   the declared response type, including its `Result` envelope.
2. Keep the returned `MethodSchema` with its validated `Service/method` name.
   Use the same registry for every method in the directory.
3. Pass an iterator of `(&str, &MethodSchema)` pairs to `SchemaRegistry::build`.
   Each method becomes a JSON POST route. The registry snapshots shared
   definitions so subsequent builds preserve their references.

[`Router`](https://github.com/SF-Zhou/ruapc/blob/main/docs/builtin-services.md#discovery-and-dispatch) in `ruapc`
validates names, registers handlers and dispatches calls. The generated
HTTP 200 schema covers the declared response. Framework errors can use
a different error type.

Run `cargo test -p ruapc-schema` for standalone tests.
