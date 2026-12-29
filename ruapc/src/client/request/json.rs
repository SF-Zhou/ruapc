//! Calls by wire name use the ordinary Serde request path and preserve
//! the original JSON reply envelope.

#[cfg(feature = "metrics")]
use std::time::Instant;

use schemars::JsonSchema;
use serde::{Serialize, de::IgnoredAny};

use super::ReadAttachment;
#[cfg(feature = "metrics")]
use crate::CallStatus;
use crate::{
    Client, Context, Error, ErrorKind, Message, MethodName, PayloadFormat, Result, Router,
    core::ContextEndpoint,
};

/// The complete JSON result of a dynamic RPC, including remote errors.
#[derive(Debug)]
pub struct JsonReply {
    /// Original `{"Ok":...}` or `{"Err":...}` envelope, without re-encoding.
    pub body: String,
    /// True for an `Ok` envelope, false for both application and framework errors.
    pub is_ok: bool,
}

/// A validated wire name for repeated [JSON calls](call_json).
///
/// Prepare it once and share it across calls, clients or endpoints. This
/// checks the name syntax locally and does not contact a server.
#[derive(Clone, Debug)]
pub struct JsonMethod(MethodName);

impl JsonMethod {
    /// Accepts a `Service/method` name following [the router's rules](Router::is_valid_method_name).
    pub fn new(name: &str) -> Result<Self> {
        if !Router::is_valid_method_name(name) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "expected Service/method".into(),
            ));
        }
        Ok(Self(name.into()))
    }

    /// Returns the wire name as supplied to [`Self::new`].
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    /// Calls the method with the same request and reply semantics as [`call_json`].
    pub async fn call(
        &self,
        client: &Client,
        ctx: &Context,
        request: &(impl Serialize + JsonSchema),
    ) -> Result<JsonReply> {
        invoke(ctx, exchange(client, ctx, &self.0, request)).await
    }
}

/// Calls a wire method with a single JSON value, without a service trait.
/// For repeated calls, [`JsonMethod`] lets you reuse the validated name.
///
/// Pass a [`serde_json::Value`] or any request implementing [`Serialize`] and
/// [`JsonSchema`]. A [`String`] becomes a JSON string. For preformatted JSON,
/// parse the text into a `Box<serde_json::value::RawValue>` first.
///
/// Supports framed TCP, WebSocket, HTTP/2 and outbound RDMA endpoints.
/// RDMA can use local devices (the `rdma` feature) or a Linux `ruapcd`
/// configured with `SocketPoolConfig::rdma_manager_sock`. Use a typed
/// client for RDMA callbacks or buffer attachments.
///
/// Uses the client's timeouts and pre-acceptance retry policy. The payload
/// is always JSON, regardless of [`Client::use_msgpack`]. Local, transport
/// and malformed response errors return `Err`. A remote error is a [`JsonReply`].
///
/// ```no_run
/// # use ruapc::{Client, Context, Result, SocketPoolConfig, call_json};
/// # async fn example() -> Result<()> {
/// let ctx = Context::create(&SocketPoolConfig::stream_only())?
///     .with_endpoint("tcp://127.0.0.1:8000".parse()?);
/// let request = serde_json::json!({"id": 42});
/// let reply = call_json(&Client::default(), &ctx, "Users/get", &request).await?;
/// println!("{}", reply.body);
/// # Ok(())
/// # }
/// ```
pub async fn call_json(
    client: &Client,
    ctx: &Context,
    method: &str,
    request: &(impl Serialize + JsonSchema),
) -> Result<JsonReply> {
    invoke(ctx, async {
        let method = JsonMethod::new(method)?;
        exchange(client, ctx, &method.0, request).await
    })
    .await
}

async fn invoke(ctx: &Context, rpc: impl Future<Output = Result<Message>>) -> Result<JsonReply> {
    // Caller-supplied method names must not grow the metrics cache without bound.
    #[cfg(feature = "metrics")]
    let metrics = ctx
        .state
        .metrics
        .client_method("_DYNAMIC")
        .start_at(ctx.metric_transport(), Instant::now());
    let result = if ctx.is_expired() {
        Err(ErrorKind::Timeout.into())
    } else {
        rpc.await.and_then(JsonReply::decode)
    };
    #[cfg(feature = "metrics")]
    metrics.finish(match &result {
        Err(error) => CallStatus::from(&error.kind),
        Ok((_, Some(kind))) => CallStatus::from(kind),
        Ok((reply, None)) if reply.is_ok => CallStatus::Ok,
        Ok(_) => CallStatus::ApplicationError,
    });
    result.map(|(reply, _)| reply)
}

impl JsonReply {
    // Keep the remote framework error kind only for client metrics.
    fn decode(message: Message) -> Result<(Self, Option<ErrorKind>)> {
        if message.meta.payload_format() != PayloadFormat::Json {
            return Err(Error::new(
                ErrorKind::DeserializeFailed,
                "expected a JSON reply".into(),
            ));
        }
        let body = String::from_utf8(message.payload.into_bytes().into())
            .map_err(|e| Error::new(ErrorKind::DeserializeFailed, e.to_string()))?;
        let invalid = |err| {
            Error::new(
                ErrorKind::DeserializeFailed,
                format!("invalid JSON RPC reply: {err}"),
            )
        };
        let (is_ok, kind) = if message.meta.is_framework_error() {
            #[derive(serde::Deserialize)]
            enum FrameworkReply {
                Err(Error),
            }
            let FrameworkReply::Err(error) = serde_json::from_str(&body).map_err(invalid)?;
            (false, Some(error.kind))
        } else {
            let reply = serde_json::from_str::<std::result::Result<IgnoredAny, IgnoredAny>>(&body)
                .map_err(invalid)?;
            (reply.is_ok(), None)
        };
        Ok((Self { body, is_ok }, kind))
    }
}

async fn exchange(
    client: &Client,
    ctx: &Context,
    method: &MethodName,
    request: &(impl Serialize + JsonSchema),
) -> Result<Message> {
    let client = Client {
        use_msgpack: false,
        ..client.clone()
    };
    match &ctx.endpoint {
        ContextEndpoint::Endpoint(_) => {}
        ContextEndpoint::Connected(socket) if socket.stream_channel().is_some() => {}
        ContextEndpoint::Invalid => return Err(ErrorKind::NotConnected.into()),
        _ => {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "call_json requires an outbound endpoint or a framed stream".into(),
            ));
        }
    }
    client
        .request_response(ctx, request, ReadAttachment::new(None, None), None, method)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        MsgMeta,
        ReplyKind::{Application, FrameworkError},
    };
    use PayloadFormat::{Json, MessagePack};
    use bytes::Bytes;
    use std::time::Instant;

    #[test]
    fn envelopes_preserve_exact_json_and_classify_errors_by_metadata() {
        let timeout = r#"{"Err":{"kind":"Timeout","msg":"expired"}}"#;
        for (source, body, is_ok, kind) in [
            (
                Application,
                r#"{"Ok": 340282366920938463463374607431768211455}"#,
                true,
                None,
            ),
            (
                Application,
                r#"{"Err":{"Rejected":{"code":42}}}"#,
                false,
                None,
            ),
            (Application, timeout, false, None),
            (FrameworkError, timeout, false, Some(ErrorKind::Timeout)),
        ] {
            let message = Message::new(
                MsgMeta::response(1, Json, source),
                Bytes::from_static(body.as_bytes()).into(),
            );
            let (reply, metric_kind) = JsonReply::decode(message).unwrap();
            assert_eq!(reply.body, body);
            assert_eq!(reply.is_ok, is_ok);
            assert_eq!(metric_kind, kind);
        }
    }

    #[test]
    fn invalid_replies_are_distinct_from_local_input_errors() {
        for (format, kind, body) in [
            (MessagePack, Application, r#"{"Ok":42}"#),
            (Json, Application, "42"),
            (Json, Application, r#"{"Ok":null} {}"#),
            (Json, FrameworkError, r#"{"Ok":null}"#),
            (Json, FrameworkError, r#"{"Err":"custom"}"#),
        ] {
            let msg = Message::new(
                MsgMeta::response(1, format, kind),
                Bytes::from_static(body.as_bytes()).into(),
            );
            assert_eq!(
                JsonReply::decode(msg).unwrap_err().kind,
                ErrorKind::DeserializeFailed
            );
        }
    }

    #[tokio::test]
    async fn rejects_invalid_inputs_before_dialing() {
        let ctx = Context::create(&crate::SocketPoolConfig::stream_only()).unwrap();
        let client = Client::default();
        let mut expired = ctx.with_endpoint("tcp://127.0.0.1:1".parse().unwrap());
        expired.deadline = Some(Instant::now());
        let request = serde_json::Value::Null;
        let error = call_json(&client, &expired, "Foo/echo", &request)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        for (endpoint, method) in [("tcp", "missing"), ("tcp+rdma", "Foo/echo")] {
            let ctx = ctx.with_endpoint(format!("{endpoint}://127.0.0.1:1").parse().unwrap());
            let err = call_json(&client, &ctx, method, &request)
                .await
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::InvalidArgument);
        }
        let mut unary = ctx.clone();
        unary.endpoint = ContextEndpoint::Connected(crate::Socket::HTTP(
            crate::http::HttpSocket::ForResponse(1),
        ));
        let err = call_json(&client, &unary, "Foo/echo", &request)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidArgument);
        assert_eq!(ctx.state.waiter.pending_count(), 0);
    }
}
