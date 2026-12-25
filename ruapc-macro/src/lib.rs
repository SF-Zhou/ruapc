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
//! The Rust trait name is the default service name. The override below
//! registers `Control/ping`.
//!
//! ```rust
//! use ruapc::{Context, Result};
//!
//! #[ruapc::service(name = "Control")]
//! pub trait ControlService {
//!     async fn ping(&self, ctx: &Context, req: &()) -> Result<()>;
//! }
//! ```
//!
//! Service names are literal URL path segments. Use one or more ASCII
//! letters, digits or `-._~`. The names `.` and `..` are reserved. If the
//! trait name falls outside these rules, set `name` explicitly.
//! All registered methods are included in the router's method directory and
//! OpenAPI output. Unary HTTP matches the path without percent-decoding it.
//! The macro reserves the method names `ruapc_export` and `ruapc_request`.
//!
//! ## Method contract
//!
//! Traits contain only async method declarations with `&self`, `&Context`,
//! and `&Request` arguments and an explicit result type. Generic parameters,
//! where clauses, default bodies, and unsafe traits or methods are unsupported.
//! Return types may be `Result<T, E>` or aliases, including `ruapc::Result<T>`.
//! The generated call traits enforce serialization, schema, and error bounds.
//! Custom errors must implement `std::error::Error` and `From<ruapc::Error>`.
//! Typed clients use this conversion for local failures and marked
//! framework error responses, such as overload,
//! request decoding failures, or handler panics. Handler-returned errors are
//! deserialized directly as `E`. Receiving framework errors as custom errors
//! requires a server that emits the framework error flag.
//!
//! Methods become `fn -> impl Future<Output = ...> + Send`. Implementations
//! may still use `async fn`; the compiler checks that their futures are `Send`.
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
