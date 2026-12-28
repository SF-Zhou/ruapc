//! Dynamic calls use their own request body. Typed calls continue to
//! serialize directly into the selected transport's storage.

use std::{sync::Arc, time::Instant};

use ruapc_wire::EncodedPayload;
use serde::de::IgnoredAny;

use super::{AttemptFailure, Prepared, RequestBody, SendPath};
#[cfg(feature = "metrics")]
use crate::CallStatus;
use crate::{
    Client, Context, Error, ErrorKind, Message, MsgMeta, PayloadFormat, Receiver, Result, Router,
    Transport, Waiter,
    core::ContextEndpoint,
    remote_memory::{ReadSourceSender, ReadSourceService, WriteTarget},
    sockets::{SubmitError, SubmitResult},
    task::MemoryRoutes,
};

/// The complete JSON result of a dynamic RPC, including remote errors.
#[derive(Debug)]
pub struct JsonReply {
    /// Original `{"Ok":...}` or `{"Err":...}` envelope, without re-encoding.
    pub body: String,
    /// True for an `Ok` envelope.
    pub is_ok: bool,
    /// Set only when the remote runtime produced the error.
    pub framework_error: Option<Error>,
}

/// Calls a wire method with a single JSON value, without a service trait.
///
/// Supports framed TCP, WebSocket and HTTP/2, without buffer attachments.
/// Uses the client's timeouts and pre-acceptance retry policy. The payload
/// is always JSON, regardless of [`Client::use_msgpack`]. Local, transport
/// and malformed response errors return `Err`. A remote error is a [`JsonReply`].
///
/// ```no_run
/// # use ruapc::{Client, Context, Result, SocketPoolConfig, call_json};
/// # async fn example() -> Result<()> {
/// let ctx = Context::create(&SocketPoolConfig::stream_only())?
///     .with_endpoint("tcp://127.0.0.1:8000".parse()?);
/// let reply = call_json(&Client::default(), &ctx, "EchoService/echo", r#""hello""#).await?;
/// println!("{}", reply.body);
/// # Ok(())
/// # }
/// ```
pub async fn call_json(
    client: &Client,
    ctx: &Context,
    method: &str,
    request: &str,
) -> Result<JsonReply> {
    // Caller-supplied method names must not grow the metrics cache without bound.
    #[cfg(feature = "metrics")]
    let metrics = ctx
        .state
        .metrics
        .client_method("_DYNAMIC")
        .start_at(ctx.metric_transport(), Instant::now());
    let result = async {
        let body = JsonRequest::new(ctx, method, request)?;
        let client = Client {
            use_msgpack: false,
            ..client.clone()
        };
        let sent = client
            .send_with_retries(ctx, &body, None, &method.into())
            .await
            .map_err(|failure| failure.error)?;
        JsonReply::decode(sent.recv().await?)
    }
    .await;
    #[cfg(feature = "metrics")]
    metrics.finish(match &result {
        Err(error) => CallStatus::from(&error.kind),
        Ok(reply) if reply.is_ok => CallStatus::Ok,
        Ok(reply) => reply
            .framework_error
            .as_ref()
            .map_or(CallStatus::ApplicationError, |error| {
                CallStatus::from(&error.kind)
            }),
    });
    result
}

impl JsonReply {
    fn decode(message: Message) -> Result<Self> {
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
        let (is_ok, framework_error) = if message.meta.is_framework_error() {
            #[derive(serde::Deserialize)]
            enum FrameworkReply {
                Err(Error),
            }
            let FrameworkReply::Err(error) = serde_json::from_str(&body).map_err(invalid)?;
            (false, Some(error))
        } else {
            let reply = serde_json::from_str::<std::result::Result<IgnoredAny, IgnoredAny>>(&body)
                .map_err(invalid)?;
            (reply.is_ok(), None)
        };
        Ok(Self {
            body,
            is_ok,
            framework_error,
        })
    }
}

struct JsonRequest<'a>(&'a [u8]);

impl<'a> JsonRequest<'a> {
    fn new(ctx: &Context, method: &str, request: &'a str) -> Result<Self> {
        if ctx.is_expired() {
            return Err(ErrorKind::Timeout.into());
        }
        if !Router::is_valid_method_name(method) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "expected Service/method".into(),
            ));
        }
        match &ctx.endpoint {
            ContextEndpoint::Endpoint(ep) if ep.transport() != Transport::RDMA => {}
            ContextEndpoint::Connected(socket) if socket.stream_channel().is_some() => {}
            ContextEndpoint::Invalid => return Err(ErrorKind::NotConnected.into()),
            _ => {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "call_json requires a framed stream".into(),
                ));
            }
        }
        serde_json::from_str::<IgnoredAny>(request)?;
        Ok(JsonRequest(request.as_bytes()))
    }
}

impl RequestBody for JsonRequest<'_> {
    type Response = Message;

    fn read_charge(&self) -> u64 {
        0
    }

    async fn prepare(
        &self,
        _path: &SendPath<'_>,
        _target: Option<&Arc<WriteTarget>>,
        _deadline: Instant,
    ) -> std::result::Result<Prepared, AttemptFailure> {
        Ok(Prepared {
            read_regions: Default::default(),
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            dispatch: None,
        })
    }

    fn serve(&self) -> Option<(ReadSourceSender, ReadSourceService<'_>)> {
        None
    }

    fn register<'a>(
        &self,
        waiter: &'a Waiter,
        deadline: Instant,
        routes: MemoryRoutes,
    ) -> (u64, Receiver<'a, Self::Response>) {
        waiter.alloc_until(deadline, routes)
    }

    async fn send(&self, path: SendPath<'_>, meta: &mut MsgMeta) -> SubmitResult<()> {
        let channel = path
            .socket
            .stream_channel()
            .ok_or(ErrorKind::NotConnected)?;
        channel
            .send(meta, &path.state.waiter, |meta| {
                channel.encode_message(meta, EncodedPayload(self.0))
            })
            .await
            .map_err(SubmitError::Unaccepted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReplyKind::{Application, FrameworkError};
    use PayloadFormat::{Json, MessagePack};
    use bytes::Bytes;

    #[test]
    fn application_envelopes_preserve_exact_json_and_custom_errors() {
        for (body, is_ok) in [
            (r#"{"Ok": 340282366920938463463374607431768211455}"#, true),
            (
                r#"{"Err":{"kind":"Timeout","msg":"from the application"}}"#,
                false,
            ),
            (r#"{"Err":{"Rejected":{"code":42}}}"#, false),
        ] {
            let message = Message::new(
                MsgMeta::response(1, Json, Application),
                Bytes::from_static(body.as_bytes()).into(),
            );
            let reply = JsonReply::decode(message).unwrap();
            assert_eq!(reply.body, body);
            assert_eq!(reply.is_ok, is_ok);
            assert!(reply.framework_error.is_none());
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
        let error = call_json(&client, &expired, "Foo/echo", "null")
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Timeout);
        for (endpoint, method, body, kind) in [
            ("tcp", "missing", "{}", ErrorKind::InvalidArgument),
            ("ws", "Foo/echo", "null 2", ErrorKind::SerdeJsonError),
            ("tcp+rdma", "Foo/echo", "{}", ErrorKind::InvalidArgument),
        ] {
            let ctx = ctx.with_endpoint(format!("{endpoint}://127.0.0.1:1").parse().unwrap());
            let err = call_json(&client, &ctx, method, body).await.unwrap_err();
            assert_eq!(err.kind, kind);
        }
        assert_eq!(ctx.state.waiter.pending_count(), 0);
    }
}
