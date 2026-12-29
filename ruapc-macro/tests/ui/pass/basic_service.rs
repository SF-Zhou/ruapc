//! A well-formed service retains its methods and supports router registration
//! and all generated client implementations.

use std::sync::Arc;

#[ruapc::service]
pub trait Greeter {
    async fn greet(&self, ctx: &ruapc::Context, req: &String) -> ruapc::Result<String>;
    async fn ping(&self, ctx: &ruapc::Context, req: &()) -> ruapc::Result<()>;
}

struct GreeterImpl;

impl Greeter for GreeterImpl {
    async fn greet(&self, _ctx: &ruapc::Context, req: &String) -> ruapc::Result<String> {
        Ok(format!("hello {req}!"))
    }

    async fn ping(&self, _ctx: &ruapc::Context, _req: &()) -> ruapc::Result<()> {
        Ok(())
    }
}

fn assert_impls_greeter<T: Greeter>() {}

fn main() {
    assert_eq!(<GreeterImpl as Greeter>::NAME, "Greeter");

    let mut router = ruapc::Router::default();
    Arc::new(GreeterImpl).ruapc_export(&mut router);

    // Handlers and clients implement exactly the declared trait.
    assert_impls_greeter::<GreeterImpl>();
    assert_impls_greeter::<ruapc::Client>();
    assert_impls_greeter::<ruapc::ClientRequest<'static>>();
    assert_impls_greeter::<ruapc::ClientWithBuffers<'static>>();
}
