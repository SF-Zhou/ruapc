//! RPC service declarations, router registration, and client implementations.
//!
//! `#[service]` generates `ruapc_export` and implements the declared service trait
//! for `ruapc::Client` and `ruapc::ClientWithBuffers`. Both use the same method
//! signatures and return types as the service implementation.
//!
//! ```rust
//! use ruapc::{Context, Result};
//!
//! #[ruapc::service]
//! pub trait MyService {
//!     async fn my_method(&self, ctx: &Context, req: &String) -> Result<String>;
//! }
//! ```
//!
//! ## Names
//!
//! The wire name is `Service/method`. The service defaults to the trait name
//! and the method comes from its Rust identifier. Both omit any `r#` prefix.
//! Set `name` to keep the wire name stable when renaming the trait. Here
//! both the client and `ruapc_export` use `Control.v1/ping`.
//!
//! ```rust
//! use ruapc::{Client, Context, Result};
//!
//! #[ruapc::service(name = "Control.v1")]
//! pub trait ControlService {
//!     async fn ping(&self, ctx: &Context, req: &()) -> Result<()>;
//! }
//!
//! assert_eq!(<Client as ControlService>::NAME, "Control.v1");
//! ```
//!
//! The macro checks the service name after applying the override. It must
//! contain one or more ASCII letters, digits or characters from `-._~`.
//! The names `.` and `..` are reserved because URL parsers normalize them.
//!
//! The macro reserves `ruapc_export` and `ruapc_request`. For unary HTTP,
//! choose method names that need no escaping. The router matches the raw path.
//!
//! ## Method contract
//!
//! Traits contain only async method declarations with `&self`, `&Context`,
//! and `&Request` arguments and an explicit result type. Generic parameters,
//! where clauses, default bodies, and unsafe traits or methods are unsupported.
//! Return types may be `Result<T, E>` or aliases, including `ruapc::Result<T>`.
//! The request, application response and error types need Serde and
//! `schemars::JsonSchema`. Custom errors also implement `std::error::Error`
//! and `From<ruapc::Error>`. Typed clients use this conversion for local
//! failures and replies marked as framework errors, including overload,
//! request decoding failures and handler panics. They deserialize errors
//! returned by the handler directly as `E`.
//!
//! Methods become `fn -> impl Future<Output = ...> + Send`. Implementations
//! may still use `async fn`. The compiler checks that their futures are `Send`.
//!
//! ## Responses with buffers
//!
//! Declare `Result<BufferReply<T>, E>` to return an application response together
//! with the client's local destination availability. The handler and both client
//! types implement this same signature. Type aliases such as
//! `ruapc::ResultBufferReply<T>` work because dispatch uses the underlying type,
//! not its spelling.
//!
//! The handler awaits `ctx.remote_write` or `ctx.remote_write_all`, then calls
//! `WriteReceipt::into_reply` to form its response. `ctx.sent_nothing().into_reply(...)`
//! handles paths with no transfer. The client attaches destination buffers
//! before making the call.
//!
//! ```rust,no_run
//! # use ruapc::{Buffer, Client, Context, Result, ResultBufferReply};
//! # #[ruapc::service]
//! # trait Store { async fn download(&self, ctx: &Context, req: &()) -> ResultBufferReply<u64>; }
//! # async fn example(client: &Client, ctx: Context, req: (), destinations: Vec<Buffer>) -> Result<()> {
//! let (rsp, buffers) = client
//!     .with_write_buffers(destinations)
//!     .download(&ctx, &req)
//!     .await?
//!     .into_parts();
//! # Ok(())
//! # }
//! ```
//!
//! Check the returned `BufferAvailability` for owned destinations. With
//! `with_write_buffers_mut`, the call restores lent buffers to their slots
//! before returning, even on error. Recovery alone does not establish which
//! bytes are valid. See `ruapc::ClientWithBuffers` for cancellation behavior.

mod args;
mod expand;
mod model;

use proc_macro::TokenStream;
use syn::parse_macro_input;

/// Define an RPC service and its router registration and client implementations.
///
/// `name = "..."` overrides the default service name derived from the trait.
/// Use one or more ASCII letters, digits or `-._~`. The names `.` and `..` are reserved.
///
/// Methods must be declarations of the form
/// `async fn method(&self, ctx: &Context, req: &Request) -> ResponseResult`.
/// The return type may be an alias; RuaPC's call traits enforce its contract.
/// Unsupported items and signatures produce diagnostics at their source spans.
#[proc_macro_attribute]
pub fn service(attr: TokenStream, input: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as args::ServiceArgs);
    let declaration = parse_macro_input!(input as syn::ItemTrait);

    match model::Service::parse(args, declaration).and_then(expand::service) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.into_compile_error().into(),
    }
}
