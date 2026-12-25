//! Trait-level options can select a stable wire name.

use std::sync::Arc;

#[ruapc::service(name = "2Control.v1-beta_3~")]
pub trait Contrôle {
    async fn ping(&self, ctx: &ruapc::Context, req: &()) -> ruapc::Result<()>;
}

struct ControlImpl;

impl Contrôle for ControlImpl {
    async fn ping(&self, _ctx: &ruapc::Context, _req: &()) -> ruapc::Result<()> {
        Ok(())
    }
}

fn main() {
    assert_eq!(
        <ControlImpl as Contrôle>::NAME,
        "2Control.v1-beta_3~"
    );

    let mut router = ruapc::Router::default();
    Arc::new(ControlImpl).ruapc_export(&mut router);

    assert!(router.has_method("2Control.v1-beta_3~/ping"));
    assert!(router.method_names().any(|name| name == "2Control.v1-beta_3~/ping"));
}
