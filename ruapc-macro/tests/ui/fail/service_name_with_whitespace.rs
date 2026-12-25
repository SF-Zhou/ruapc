//! Whitespace is invalid even in the middle of a service name.

#[ruapc::service(name = "Foo Bar")]
pub trait Foo {
    async fn hello(&self, ctx: &ruapc::Context, req: &()) -> ruapc::Result<()>;
}

fn main() {}
