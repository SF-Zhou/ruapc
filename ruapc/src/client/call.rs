//! Type-driven calls that preserve the declared service result.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::client::ReadAttachment;
use crate::{
    BufferAvailability, BufferReply, Client, ClientRequest, Context, Error, MethodName, Middleware,
};

/// Uniform request entry point used by generated client methods.
#[doc(hidden)]
pub trait RawCall {
    fn ruapc_raw_call<Req, Rsp, E>(
        &self,
        ctx: &Context,
        req: &Req,
        slot: Option<&mut BufferAvailability>,
        method_name: impl Into<MethodName> + Send,
    ) -> impl Future<Output = Result<Rsp, E>>
    where
        Req: Serialize + JsonSchema + Sync,
        Rsp: for<'c> Deserialize<'c> + JsonSchema + Send,
        E: std::error::Error + From<Error> + for<'c> Deserialize<'c> + Send;
}

// Both clients defer the metadata snapshot until the first poll.
// Without write buffers the reply slot stays NotAttached.
macro_rules! impl_unbuffered_call {
    ($client:ty) => {
        impl<M: Middleware> RawCall for $client {
            fn ruapc_raw_call<Req, Rsp, E>(
                &self,
                ctx: &Context,
                req: &Req,
                _slot: Option<&mut BufferAvailability>,
                method_name: impl Into<MethodName> + Send,
            ) -> impl Future<Output = Result<Rsp, E>>
            where
                Req: Serialize + JsonSchema + Sync,
                Rsp: for<'c> Deserialize<'c> + JsonSchema + Send,
                E: std::error::Error + From<Error> + for<'c> Deserialize<'c> + Send,
            {
                ClientRequest::execute(
                    self,
                    ctx,
                    req,
                    ReadAttachment::default(),
                    None,
                    method_name.into(),
                )
            }
        }
    };
}

impl_unbuffered_call!(Client<M>);
impl_unbuffered_call!(ClientRequest<'_, M>);

/// Executes a call returning exactly the declared service result.
///
/// Aliases and custom errors retain their meaning. `BufferReply` deliberately
/// does not implement `Deserialize`, so these two implementations cannot overlap.
#[doc(hidden)]
pub trait ResponseContract: Sized {
    fn call<C, Req>(
        client: &C,
        ctx: &Context,
        req: &Req,
        method_name: MethodName,
    ) -> impl Future<Output = Self>
    where
        C: RawCall,
        Req: Serialize + JsonSchema + Sync;
}

impl<T, E> ResponseContract for Result<T, E>
where
    T: for<'c> Deserialize<'c> + JsonSchema + Send,
    E: std::error::Error + From<Error> + for<'c> Deserialize<'c> + Send,
{
    fn call<C, Req>(
        client: &C,
        ctx: &Context,
        req: &Req,
        method_name: MethodName,
    ) -> impl Future<Output = Self>
    where
        C: RawCall,
        Req: Serialize + JsonSchema + Sync,
    {
        client.ruapc_raw_call(ctx, req, None, method_name)
    }
}

impl<T, E> ResponseContract for Result<BufferReply<T>, E>
where
    T: for<'c> Deserialize<'c> + JsonSchema + Send,
    E: std::error::Error + From<Error> + for<'c> Deserialize<'c> + Send,
{
    async fn call<C, Req>(client: &C, ctx: &Context, req: &Req, method_name: MethodName) -> Self
    where
        C: RawCall,
        Req: Serialize + JsonSchema + Sync,
    {
        let mut destinations = BufferAvailability::NotAttached;
        let result: Result<T, E> = client
            .ruapc_raw_call(ctx, req, Some(&mut destinations), method_name)
            .await;
        result.map(|response| BufferReply::new(response, destinations))
    }
}
