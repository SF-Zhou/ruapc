//! Conditions must guard all generated items, including registration code.

use std::sync::Arc;

type ContextAlias = ruapc::Context;
type RequestAlias = String;
type ResponseAlias = ruapc::Result<String>;

// Generated code must not accidentally resolve these names in the caller.
#[allow(dead_code)]
struct Send;
#[allow(dead_code)]
struct Box;

// A service may require a property that only some client types implement.
trait Allowed {}
impl Allowed for Handler {}
impl Allowed for ruapc::Client {}
impl Allowed for ruapc::ClientRequest<'_> {}
impl Allowed for ruapc::ClientWithBuffers<'_> {}

#[ruapc::service]
#[cfg(any())]
trait DisabledService {
    async fn missing(&self, ctx: &MissingContext, req: &MissingRequest) -> MissingResponse;
}

#[ruapc::service]
#[cfg_attr(all(), cfg_attr(all(), cfg(any()), doc = "disabled service"))]
trait NestedDisabledService {
    async fn missing(&self, ctx: &MissingContext, req: &MissingRequest) -> MissingResponse;
}

#[ruapc::service]
/// Trait attributes and supertraits survive expansion.
trait ConditionalService: ::core::marker::Send + Sync + Allowed {
    #[cfg(any())]
    async fn missing(&self, ctx: &MissingContext, req: &MissingRequest) -> MissingResponse;

    #[cfg_attr(all(), cfg_attr(all(), cfg(any()), doc = "disabled method"))]
    async fn nested_missing(&self, ctx: &MissingContext, req: &MissingRequest) -> MissingResponse;

    #[cfg_attr(all(), doc = "enabled method")]
    async fn r#type(&self, _: &ContextAlias, _: &RequestAlias) -> ResponseAlias;
}

struct Handler;

impl ConditionalService for Handler {
    async fn r#type(&self, _: &ContextAlias, request: &RequestAlias) -> ResponseAlias {
        Ok(request.clone())
    }
}

fn assert_service<T: ConditionalService>() {}

fn main() {
    assert_service::<Handler>();
    assert_service::<ruapc::Client>();
    assert_service::<ruapc::ClientRequest<'static>>();
    assert_service::<ruapc::ClientWithBuffers<'static>>();
    let mut router = ruapc::Router::default();
    Arc::new(Handler).ruapc_export(&mut router);
    assert_eq!(
        router
            .method_names()
            .filter(|name| name.starts_with("ConditionalService/"))
            .collect::<Vec<_>>(),
        ["ConditionalService/type"]
    );
}
