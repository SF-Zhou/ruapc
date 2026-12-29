# ruapc-schema

Generate method schemas and OpenAPI 3.0 documents without the RPC runtime,
transports or registered memory.

1. Call `SchemaRegistry::register::<Req, Rsp>()` to describe an exact response
   type. For generated RPCs use `register_rpc::<Req, Result<T, E>, F>()`,
   where `E` is the application error and `F` is the framework error.
2. Keep the returned `MethodSchema` with its validated `Service/method` name.
   Use the same registry for every method in the directory.
3. Pass an iterator of `(&str, &MethodSchema)` pairs to `SchemaRegistry::build`.
   Each method becomes a JSON POST route. The registry snapshots shared
   definitions so subsequent builds preserve their references.

[`Router`](https://github.com/SF-Zhou/ruapc/blob/main/docs/builtin-services.md#discovery-and-dispatch) in `ruapc`
validates names, registers handlers and dispatches calls. See the linked
guide for the HTTP 200 response contract.

Run `cargo test -p ruapc-schema` for standalone tests.
