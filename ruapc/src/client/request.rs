//! Request execution: validate, acquire/send with retries, receive exactly once.

mod body;
mod json;
pub use json::{JsonMethod, JsonReply, call_json};

use body::{Direct, Prepared, RequestBody, SendPath};
use futures_util::FutureExt as _;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{pin::pin, sync::Arc};

use crate::core::ContextEndpoint;
use crate::{
    Buffer, Call, Context, Message, MethodName, Middleware, Receiver,
    error::{Error, ErrorKind},
    msg::{MsgMeta, PayloadFormat},
    remote_memory::{ReadSource, ReadSourceService, WriteTarget},
    task::MemoryRoutes,
};
#[cfg(feature = "metrics")]
use crate::{OutcomeExt, metrics::MethodCall};
#[cfg(feature = "rdma")]
use crate::{
    Socket,
    rdma::{RdmaSocket, SourceGuard},
    sockets::{SubmitError, SubmitResult},
};
#[cfg(feature = "rdma")]
use ruapc_wire::RdmaBinding;

use super::attempt::{
    AttemptCycle, AttemptFailure, AttemptOptions, acquire_for_attempt, capped_deadline,
};

use super::{Client, ClientRequest};

#[derive(Clone, Copy, Default)]
pub(crate) struct ReadAttachment<'a> {
    pub(crate) source: Option<&'a ReadSource<'a>>,
    #[cfg(any(feature = "rdma", target_os = "linux", test))]
    pub(crate) charge_bytes: u64,
}

impl<'a> ReadAttachment<'a> {
    pub(crate) fn new(source: Option<&'a ReadSource<'a>>, _charge_bytes: Option<u64>) -> Self {
        Self {
            source,
            #[cfg(any(feature = "rdma", target_os = "linux", test))]
            charge_bytes: _charge_bytes
                .unwrap_or_else(|| source.map_or(0, |source| source.layout().total())),
        }
    }

    pub(crate) fn buffers(self) -> &'a [Buffer] {
        self.source.map_or(&[], |source| source.buffers())
    }
}

impl<M: Middleware> ClientRequest<'_, M> {
    /// Executes one logical call, including pre-wire retries and metrics.
    /// The caller keeps `write_target` and recovers its buffers afterwards.
    pub(crate) async fn execute<Req, Rsp, E>(
        source: impl Into<Self>,
        ctx: &Context,
        req: &Req,
        read_attachment: ReadAttachment<'_>,
        write_target: Option<&Arc<WriteTarget>>,
        method_name: MethodName,
    ) -> Result<Rsp, E>
    where
        Req: Serialize + JsonSchema + Sync,
        Rsp: for<'c> Deserialize<'c> + JsonSchema + Send,
        E: std::error::Error + From<Error> + for<'c> Deserialize<'c> + Send,
    {
        #[cfg(feature = "metrics")]
        let metrics = {
            let start = std::time::Instant::now();
            ctx.state
                .metrics
                .client_method(&method_name)
                .start_at(ctx.metric_transport(), start)
        };
        // Keep only the borrowed client or request until the first poll.
        let Self {
            client,
            metadata,
            rdma_qos,
        } = source.into();
        let settings = client.settings(rdma_qos);
        let method = &method_name;
        let send = move |metadata| {
            settings
                .request_response(ctx, req, read_attachment, write_target, method, metadata)
                .map(|response| response.and_then(decode_response))
        };
        // Skip Call construction and the middleware future on the empty chain.
        // request_response checks the deadline before touching the transport.
        let result = if M::IS_IDENTITY {
            send(metadata).await
        } else if ctx.is_expired() {
            Err(ErrorKind::Timeout.into())
        } else {
            let mut call = Call::client(
                ctx,
                method,
                PayloadFormat::from_use_msgpack(client.use_msgpack),
                metadata,
            );
            crate::middleware::run_client(&client.middleware, &mut call, send).await
        };
        finish_response(
            result,
            #[cfg(feature = "metrics")]
            metrics,
        )
    }
}

impl Client {
    // Only a new outbound RDMA call can choose a session. Responses, reverse
    // calls and physical controls already have their route.
    fn outbound_qos(&self, ctx: &Context) -> crate::Result<Option<crate::RdmaQos>> {
        if matches!(&ctx.endpoint, ContextEndpoint::Endpoint(ep) if ep.transport() == crate::Transport::RDMA)
        {
            let qos = self
                .rdma_qos
                .unwrap_or(ctx.state.socket_pool.default_rdma_qos);
            qos.validate()?;
            return Ok(Some(qos));
        }
        Ok(None)
    }

    /// When a response awaited from now on is due: this client's timeout,
    /// capped by the remaining budget of the request that `ctx` handles.
    pub(crate) fn response_deadline(&self, ctx: &Context) -> std::time::Instant {
        capped_deadline(std::time::Instant::now(), self.timeout, ctx.deadline)
    }

    async fn request_response<Req>(
        mut self,
        ctx: &Context,
        req: &Req,
        read_attachment: ReadAttachment<'_>,
        write_target: Option<&Arc<WriteTarget>>,
        method_name: &MethodName,
        metadata: crate::Metadata,
    ) -> Result<Message, Error>
    where
        Req: Serialize + JsonSchema,
    {
        if ctx.is_expired() {
            return Err(Error::new(
                ErrorKind::Timeout,
                "request deadline already expired".to_string(),
            ));
        }

        // Builders only attach buffers. Validate both spaces before connection
        // acquisition, bandwidth admission, or waiter/source publication.
        if let Some(source) = read_attachment.source {
            source.layout().check_region_limit().map_err(Error::from)?;
        }
        // Empty sets stay with the caller for recovery. Packed reads still
        // need a waiter route even though their advertised write_len is zero.
        let write_target = match write_target {
            Some(target) if target.checked_local_len()? != 0 => Some(target),
            _ => None,
        };

        // Freeze the complete pair before IPC, acquisition or any retry.
        self.rdma_qos = self.outbound_qos(ctx)?;
        #[cfg(target_os = "linux")]
        if let Some(manager) = &ctx.state.manager
            && (self.rdma_qos.is_some()
                || matches!(ctx.endpoint, ContextEndpoint::ManagedCallback(_)))
        {
            return manager
                .call(
                    &self,
                    ctx,
                    req,
                    read_attachment,
                    write_target,
                    (method_name, metadata),
                )
                .await;
        }
        let body = Direct {
            request: req,
            read: read_attachment,
            metadata: &metadata,
        };
        let sent = self
            .send_with_retries(ctx, &body, write_target, method_name)
            .await
            .map_err(|failure| failure.error)?;
        // Never retry after send: a missing response cannot tell us whether
        // the peer executed the request.
        sent.recv().await
    }

    /// Physical control for a READ that has yet to post its first WR. Preserve
    /// a local refusal even if the control future fails on its first poll.
    #[cfg(feature = "rdma")]
    pub(crate) async fn read_control<Req: Serialize, Rsp: for<'de> Deserialize<'de>>(
        &self,
        ctx: &Context,
        request: &Req,
        method: MethodName,
    ) -> SubmitResult<Rsp> {
        use super::attempt::AttemptDisposition;
        let path = ctx
            .rdma_control_path()
            .expect("READ control uses a physical QP");
        debug_assert_eq!(self.max_retries, 0);
        #[cfg(feature = "metrics")]
        let metrics = ctx
            .state
            .metrics
            .client_method(&method)
            .start_at(ctx.metric_transport(), std::time::Instant::now());
        let body = Direct {
            request,
            read: ReadAttachment::default(),
            metadata: &crate::Metadata::default(),
        };
        // A drain may redirect an unsent refresh. After acceptance, even
        // on a draining path, the peer's reply owns the outcome.
        let submission = tokio::select! {
            biased;
            failure = path.send_closed(RdmaBinding::Session) => return Err(failure),
            sent = self.send_with_retries(ctx, &body, None, &method) => sent,
        };
        let sent = match submission {
            Ok(sent) => sent,
            Err(failure) => {
                #[cfg(feature = "metrics")]
                metrics.finish(crate::CallStatus::from(&failure.error.kind));
                return Err(match failure.disposition {
                    AttemptDisposition::Retryable => SubmitError::PathLost(failure.error),
                    AttemptDisposition::Reroute(_) => SubmitError::Yielded,
                    AttemptDisposition::Terminal => SubmitError::Terminal(failure.error),
                });
            }
        };
        // Neither a reply nor a waiter failure authorizes replay.
        finish_response(
            sent.recv().await.and_then(decode_response),
            #[cfg(feature = "metrics")]
            metrics,
        )
        .map_err(SubmitError::Terminal)
    }

    #[cfg(all(feature = "rdma", target_os = "linux"))]
    pub(crate) async fn forward(
        &self,
        ctx: &Context,
        method: &MethodName,
        forward: &crate::managed::Forward,
        slot: &mut Option<crate::managed::Permit>,
    ) -> crate::Result<Option<crate::managed::Completion>> {
        use crate::remote_memory::WriteTargetOwner;
        let target = forward
            .attachments
            .has_writes()
            .then(|| WriteTargetOwner::new(WriteTarget::managed(forward.attachments.clone())));
        let mut sent = self
            .send_with_retries(ctx, forward, target.as_deref(), method)
            .await
            .map_err(|failure| failure.error)?;
        slot.as_mut().expect("forward admission").dispatch = sent.dispatch.take();
        // Even after a suspended SEND, the same data worker serializes
        // this handoff, removal of the local cancellation token and the
        // next lane control. Keep active memory services on the worker.
        if sent.source.is_none()
            && target.is_none()
            && ctx.state.waiter.handoff(&forward.attachments, slot)
        {
            sent.receiver.disarm();
            return Ok(None);
        }
        sent.recv().await.map(Some)
    }

    /// Acquires a socket and sends the request, retrying only failures that
    /// provably occur before the request reaches the wire.
    async fn send_with_retries<'a, 's, B: RequestBody>(
        &self,
        ctx: &'a Context,
        body: &'s B,
        write_target: Option<&Arc<WriteTarget>>,
        method_name: &MethodName,
    ) -> Result<SentRequest<'a, 's, B::Response>, AttemptFailure> {
        let connect_deadline = capped_deadline(
            std::time::Instant::now(),
            self.connect_timeout,
            ctx.deadline,
        );
        let mut cycle = AttemptCycle::new(u64::from(self.max_retries) + 1);
        if let Some(failure) = body.previous_failure()
            && !cycle.note_failure(&failure)
        {
            return Err(failure);
        }
        #[cfg(feature = "rdma")]
        let mut bandwidth = super::attempt::AttemptBandwidth::default();
        loop {
            let result = self
                .try_send(
                    ctx,
                    body,
                    write_target,
                    method_name,
                    AttemptOptions {
                        connect_deadline,
                        reroute_deadline: cycle.reroute_deadline,
                        remaining_acquire_attempts: cycle.remaining_attempts(),
                        avoided_remote_nics: cycle.avoided_remote_nics(),
                        #[cfg(feature = "rdma")]
                        bandwidth: &mut bandwidth,
                    },
                )
                .await;
            match result {
                Ok(sent) => return Ok(sent),
                Err(failure) => {
                    let attempt = cycle.attempt_index();
                    if !cycle.note_failure(&failure) {
                        return Err(failure);
                    }
                    tracing::warn!(
                        "attempt {attempt} for {method_name} failed, retrying: {}",
                        failure.error
                    );
                }
            }
        }
    }

    // Each attempt starts with the same application fields and a fresh wire ID.
    #[inline]
    fn request_meta(
        &self,
        _ctx: &Context,
        method_name: &MethodName,
        msgid: u64,
        metadata: &crate::Metadata,
    ) -> MsgMeta {
        let mut meta = MsgMeta::request(
            method_name.clone(),
            msgid,
            PayloadFormat::from_use_msgpack(self.use_msgpack),
        );
        meta.metadata = metadata.clone();
        // Every reverse request on a managed session carries this hop's ID.
        // Never inherit a route from supplied metadata or a previous hop.
        #[cfg(feature = "rdma")]
        if let ContextEndpoint::RdmaSession(ingress) = &_ctx.endpoint
            && ingress.session.peer_managed
        {
            meta.set_parent_msgid(_ctx.msg_meta().msgid);
            return meta;
        }
        meta.clear_parent_msgid();
        meta
    }

    /// One acquisition and submission attempt. Only transient failures
    /// before transport acceptance are eligible for retry.
    ///
    /// The response budget starts after acquisition. By default, read attachments
    /// reserve bandwidth before waiter allocation. Large RDMA payloads
    /// reserve it during submission. Dropping the receiver removes its entry.
    async fn try_send<'a, 's, B: RequestBody>(
        &self,
        ctx: &'a Context,
        body: &'s B,
        write_target: Option<&Arc<WriteTarget>>,
        method_name: &MethodName,
        attempt: AttemptOptions<'_>,
    ) -> Result<SentRequest<'a, 's, B::Response>, AttemptFailure> {
        let AttemptOptions {
            connect_deadline,
            reroute_deadline,
            remaining_acquire_attempts,
            avoided_remote_nics,
            #[cfg(feature = "rdma")]
            bandwidth,
        } = attempt;
        // A connected physical path is reserved for control operations such
        // as health probes, including the probe's own reverse validation.
        #[cfg(feature = "rdma")]
        let binding = if matches!(ctx.endpoint, ContextEndpoint::RdmaControl(_)) {
            RdmaBinding::Path
        } else {
            RdmaSocket::application_binding(method_name)
        };
        #[cfg(feature = "rdma")]
        let read_bytes = body.read_charge();
        // Direct handlers and forwarded managed callbacks use the same
        // reverse RPC, so both acquire a slot on the selected source NIC.
        #[cfg(feature = "rdma")]
        let remote_write =
            read_bytes != 0 && method_name.as_str() == crate::remote_memory::READ_INTO_TARGET;
        let crate::sockets::Acquired {
            socket,
            #[cfg(feature = "rdma")]
            activity,
        } = acquire_for_attempt(
            ctx,
            reroute_deadline.map_or(connect_deadline, |d| d.min(connect_deadline)),
            remaining_acquire_attempts,
            avoided_remote_nics,
            #[cfg(feature = "rdma")]
            read_bytes,
            #[cfg(feature = "rdma")]
            self.rdma_qos,
        )
        .await?;
        // Route before exporting regions or reserving bandwidth. On a
        // retry keep the pool's selection and its failed-NIC exclusions.
        #[cfg(feature = "rdma")]
        let preferred = if binding == RdmaBinding::Session && avoided_remote_nics.is_none() {
            match (&ctx.endpoint, &socket) {
                (ContextEndpoint::RdmaSession(ingress), _)
                    if ctx.msg_meta().prefer_rdma_ingress() =>
                {
                    ingress.session.preferred_ingress(&ingress.path)
                }
                #[cfg(target_os = "linux")]
                (ContextEndpoint::Endpoint(_), Socket::RDMA(path)) => body.preferred_path(path),
                _ => None,
            }
        } else {
            None
        };
        #[cfg(feature = "rdma")]
        let prefer_ingress = preferred.is_some();
        #[cfg(feature = "rdma")]
        let socket = preferred.map(Socket::RDMA).unwrap_or(socket);
        // The response budget starts once a connection is available, still
        // capped by the parent context's remaining deadline (nested RPCs).
        let now = std::time::Instant::now();
        let response_deadline =
            reroute_deadline.unwrap_or_else(|| capped_deadline(now, self.timeout, ctx.deadline));
        if response_deadline <= now {
            return Err(AttemptFailure::deadline());
        }
        #[cfg(feature = "rdma")]
        let socket = if remote_write
            && let (ContextEndpoint::RdmaSession(ingress), Socket::RDMA(path)) =
                (&ctx.endpoint, &socket)
            && let Some(other) = ingress.session.remote_write_alternative(
                path,
                read_bytes,
                &bandwidth.attachment,
                response_deadline,
            ) {
            Socket::RDMA(other)
        } else {
            socket
        };
        let failed = |err| {
            AttemptFailure::submission(
                err,
                socket.rdma_remote_device(),
                #[cfg(feature = "rdma")]
                response_deadline,
            )
        };

        let path = SendPath {
            socket: &socket,
            state: &ctx.state,
            #[cfg(feature = "rdma")]
            binding,
            #[cfg(feature = "rdma")]
            payload: &mut bandwidth.payload,
        };
        let Prepared {
            read_regions,
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            dispatch,
        } = body.prepare(&path, write_target, response_deadline).await?;
        #[cfg(feature = "rdma")]
        let source_guard = if read_bytes != 0
            && let Socket::RDMA(path) = &socket
        {
            path.admit_source(
                read_bytes,
                remote_write,
                binding,
                response_deadline,
                &mut bandwidth.attachment,
            )
            .await
            .map_err(failed)?
        } else {
            None
        };
        if std::time::Instant::now() >= response_deadline {
            return Err(AttemptFailure::deadline());
        }

        // Each attempt gets a fresh route. Install the mailbox and write
        // target before submission. Reverse handlers also need a matching
        // connection binding to look them up.
        let (read_source, mut source) = body.serve().unzip();
        #[cfg(feature = "rdma")]
        if let (Some(service), Socket::RDMA(_)) = (&mut source, &socket) {
            service.set_admission(&bandwidth.attachment, read_bytes, source_guard.as_ref());
        }
        #[cfg(feature = "rdma")]
        let credit_required = matches!(source_guard, Some(SourceGuard::PeerReads(_)));
        // Response waiting uses the periodic sweep. A full transport queue
        // separately bounds admission by this same absolute deadline.
        let (msgid, receiver) = body.register(
            &ctx.state.waiter,
            response_deadline,
            MemoryRoutes {
                read_source,
                write_target: write_target.cloned(),
                #[cfg(feature = "rdma")]
                source_guard,
                #[cfg(feature = "rdma")]
                activity,
            },
        );
        // SendRequest::bind writes the remaining budget from the registered deadline.
        let mut meta = self.request_meta(ctx, method_name, msgid, body.metadata());
        meta.read_regions = read_regions;
        meta.write_len = write_target.map_or(0, |target| target.write_len());
        #[cfg(feature = "rdma")]
        {
            meta.set_prefer_rdma_ingress(prefer_ingress);
            meta.set_read_credit_required(credit_required);
        }
        // Publication can precede send completion. Serve reverse requests while
        // sending as well as while waiting for the business response.
        // Keep a single send future in this frame. The optional source
        // driver only needs a pinned borrow while polling it.
        let sending = pin!(body.send(path, &mut meta));
        if let Err(err) = ReadSourceService::drive_optional(source.as_mut(), sending).await {
            // Closure and expiry can race while waiting for capacity. An
            // exhausted response budget must not start another send attempt.
            if std::time::Instant::now() >= response_deadline {
                return Err(AttemptFailure::deadline());
            }
            return Err(failed(err));
        }
        Ok(SentRequest {
            receiver,
            source,
            #[cfg(all(feature = "rdma", target_os = "linux"))]
            dispatch,
        })
    }
}

// Keep framework failures distinct until middleware and metrics have both
// seen the outcome. Convert into the declared error type exactly once.
fn decode_response<Rsp, E>(response: Message) -> crate::Result<Result<Rsp, E>>
where
    Rsp: for<'de> Deserialize<'de>,
    E: for<'de> Deserialize<'de>,
{
    if response.meta.is_framework_error() {
        // Keep Result's MessagePack variant indices without invoking the
        // application's deserializer on a contradictory success payload.
        let result: crate::Result<serde::de::IgnoredAny> =
            response.payload.deserialize(&response.meta)?;
        Err(match result {
            Err(error) => error,
            Ok(_) => Error::new(
                ErrorKind::DeserializeFailed,
                "framework error reply contained an Ok value".into(),
            ),
        })
    } else {
        response.payload.deserialize(&response.meta)
    }
}

fn finish_response<Rsp, E: From<Error>>(
    result: crate::Result<Result<Rsp, E>>,
    #[cfg(feature = "metrics")] call: MethodCall,
) -> Result<Rsp, E> {
    #[cfg(feature = "metrics")]
    call.finish(result.status().into());
    result.map_err(E::from).flatten()
}

/// A successfully sent request attempt, waiting for its response.
struct SentRequest<'a, 's, T> {
    #[cfg(all(feature = "rdma", target_os = "linux"))]
    dispatch: Option<Box<crate::managed::Reservation>>,
    receiver: Receiver<'a, T>,
    /// The attempt's borrowed read source, if it attached one.
    source: Option<ReadSourceService<'s>>,
}

impl<T> SentRequest<'_, '_, T> {
    /// Waits for the response while still answering source requests.
    async fn recv(mut self) -> Result<T, Error> {
        match &mut self.source {
            Some(source) => source.drive(self.receiver.recv()).await,
            None => self.receiver.recv().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "metrics")]
    use crate::test_utils::{DebugValue, TestRecorder};
    use crate::{Socket, SocketPoolConfig, tcp::TcpSocket};
    use ruapc_bufpool::BufferPool;
    use ruapc_memory::RangeCursor;
    use std::{
        future::Future,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context as TaskContext, Waker},
        time::Duration,
    };

    #[tokio::test]
    async fn outbound_rdma_qos_uses_request_then_client_then_pool() {
        use crate::RdmaQos;

        let pool = RdmaQos {
            service_level: 3,
            traffic_class: 104,
        };
        let ctx = Context::create(&SocketPoolConfig {
            default_rdma_qos: pool,
            ..SocketPoolConfig::stream_only()
        })
        .unwrap();
        let endpoint = ctx.with_endpoint("tcp+rdma://127.0.0.1:8000".parse().unwrap());
        let mut client = Client::default();
        assert_eq!(client.outbound_qos(&endpoint).unwrap(), Some(pool));
        let custom = RdmaQos {
            service_level: 5,
            traffic_class: 0,
        };
        client.rdma_qos = Some(custom);
        let client = client.with_middleware(crate::Propagate::new(["tenant"]));
        let inherited = client.settings(None);
        assert_eq!(inherited.outbound_qos(&endpoint).unwrap(), Some(custom));
        let request = client.with_rdma_qos(RdmaQos::default());
        let settings = client.settings(request.rdma_qos);
        assert_eq!(
            settings.outbound_qos(&endpoint).unwrap(),
            Some(RdmaQos::default())
        );
        assert_eq!(client.rdma_qos, Some(custom));
        let stream = ctx.with_endpoint("tcp://127.0.0.1:8000".parse().unwrap());
        assert_eq!(settings.outbound_qos(&stream).unwrap(), None);
    }

    fn framework_reply(format: PayloadFormat, result: crate::Result<u32>) -> Message {
        let meta = MsgMeta::response(1, format, crate::ReplyKind::FrameworkError);
        let mut body = bytes::BytesMut::new();
        meta.serialize_to(&result, &mut body).unwrap();
        Message::parse(body).unwrap()
    }

    #[test]
    fn typed_framework_replies_require_an_error_envelope() {
        for format in [PayloadFormat::Json, PayloadFormat::MessagePack] {
            let decode = |result| decode_response::<u32, ()>(framework_reply(format, result));
            let denied = Error::new(ErrorKind::PermissionDenied, "denied".into());
            assert_eq!(decode(Err(denied.clone())), Err(denied));
            assert_eq!(
                decode(Ok(42)).unwrap_err().kind,
                ErrorKind::DeserializeFailed
            );
        }
    }

    #[test]
    fn indexed_messagepack_framework_replies_keep_result_discriminants() {
        let error = Error::kind(ErrorKind::Overloaded);
        let value = bytes::Bytes::from(rmp_serde::to_vec_named(&error).unwrap());
        for (index, expected) in [
            (0, ErrorKind::DeserializeFailed),
            (1, ErrorKind::Overloaded),
        ] {
            let meta = MsgMeta::response(
                1,
                PayloadFormat::MessagePack,
                crate::ReplyKind::FrameworkError,
            );
            let tag = bytes::Bytes::from(vec![0x81, index]);
            let payload = crate::Payload::from_segments(vec![tag, value.clone()]);
            let reply = decode_response::<Error, ()>(Message::new(meta, payload));
            assert_eq!(reply.unwrap_err().kind, expected);
        }
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn conflicting_framework_replies_count_as_codec_errors() {
        use crate::metrics::{MetricTransport, Metrics};

        let recorder = TestRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            let method = Metrics::default().client_method("Test/conflict");
            for format in [PayloadFormat::Json, PayloadFormat::MessagePack] {
                let call = method
                    .clone()
                    .start_at(MetricTransport::Tcp, std::time::Instant::now());
                let result = decode_response::<u32, Error>(framework_reply(format, Ok(42)));
                assert_eq!(
                    finish_response(result, call).unwrap_err().kind,
                    ErrorKind::DeserializeFailed
                );
            }
        });
        assert!(recorder.snapshot().iter().any(|(key, _, _, value)| {
            key.name() == "ruapc.client.calls.total"
                && key
                    .labels()
                    .any(|l| l.key() == "status" && l.value() == "codec_error")
                && matches!(value, DebugValue::Counter(2))
        }));
    }

    #[test]
    fn read_bandwidth_charge_uses_logical_lengths_unless_overridden() {
        let pool = BufferPool::new(Vec::new());
        let buffers = [4, 0, 7]
            .into_iter()
            .map(|len| {
                let mut buffer = pool.allocate(64).unwrap();
                buffer.set_len(len);
                buffer
            })
            .collect::<Vec<_>>();
        let source = ReadSource::new(&buffers);
        let empty = ReadSource::new(&[]);

        for (source, charge_bytes, expected) in [
            (None, None, 0),
            (Some(&empty), None, 0),
            (Some(&source), None, 11),
            (Some(&source), Some(3), 3),
            (Some(&source), Some(0), 0),
            (None, Some(3), 3),
        ] {
            assert_eq!(
                ReadAttachment::new(source, charge_bytes).charge_bytes,
                expected
            );
        }
    }

    fn connected_context(sender: tokio::sync::mpsc::Sender<crate::sockets::Outbound>) -> Context {
        let config = SocketPoolConfig {
            #[cfg(feature = "rdma")]
            rdma: None,
            ..Default::default()
        };
        let base = Context::create(&config).unwrap();
        Context::server_ctx(
            &base.state,
            Socket::TCP(TcpSocket::new(sender)),
            MsgMeta::default().with_timeout_ms(30_000),
        )
    }

    #[tokio::test]
    async fn forgotten_request_cannot_confirm_or_copy_a_reused_source() {
        let (sender, _queue) = tokio::sync::mpsc::channel(1);
        let ctx = connected_context(sender);
        let client = Client::default();
        let mut buffer = ctx.state.buffer_pool.allocate(4).unwrap();
        buffer.set_len(4);
        buffer.copy_from_slice(b"read");
        let route = {
            let source = ReadSource::new(std::slice::from_ref(&buffer));
            let mut request = Box::pin(crate::ClientRequest::execute::<(), (), Error>(
                &client,
                &ctx,
                &(),
                ReadAttachment::new(Some(&source), None),
                None,
                "Test/forgotten".into(),
            ));
            assert!(futures_util::poll!(request.as_mut()).is_pending());
            let (route, _) = ctx
                .state
                .waiter
                .read_source(0, ctx.conn_id().unwrap())
                .unwrap();
            std::mem::forget(request);
            route
        };
        // The forgotten future leaves its waiter and mailbox alive, but no
        // borrow prevents reuse and no background task may access these bytes.
        buffer.copy_from_slice(b"next");
        assert!(ctx.state.waiter.contains_message_id(0));
        assert!(!route.is_closed());
        assert_eq!(
            route
                .validate(std::time::Instant::now() + Duration::from_millis(10))
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Timeout
        );
        assert_eq!(
            route
                .gather(
                    RangeCursor::new(vec![(0, 4)], route.source_len()).unwrap(),
                    bytes::BytesMut::new(),
                    std::time::Instant::now() + Duration::from_millis(10)
                )
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Timeout
        );
        assert_eq!(buffer.as_slice(), b"next");
        ctx.state
            .waiter
            .expire(std::time::Instant::now() + Duration::from_secs(60));
        assert_eq!(ctx.state.waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn source_requests_progress_during_send_and_response_then_stop_on_cancel() {
        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        sender
            .send(bytes::Bytes::from_static(b"occupied").into())
            .await
            .unwrap();
        let ctx = connected_context(sender);
        let client = Client::default();
        let mut buffer = ctx.state.buffer_pool.allocate(4).unwrap();
        buffer.set_len(4);
        buffer.copy_from_slice(b"read");
        {
            let source = ReadSource::new(std::slice::from_ref(&buffer));
            let mut request = Box::pin(crate::ClientRequest::execute::<(), (), Error>(
                &client,
                &ctx,
                &(),
                ReadAttachment::new(Some(&source), None),
                None,
                "Test/blocked_send".into(),
            ));
            assert!(futures_util::poll!(request.as_mut()).is_pending());
            let (route, deadline) = ctx
                .state
                .waiter
                .read_source(0, ctx.conn_id().unwrap())
                .unwrap();
            let ranges = RangeCursor::new(vec![(1, 2)], route.source_len()).unwrap();
            let mut copying = Box::pin(route.gather(ranges, bytes::BytesMut::new(), deadline));
            assert!(futures_util::poll!(copying.as_mut()).is_pending());
            assert!(futures_util::poll!(request.as_mut()).is_pending());
            assert_eq!(&copying.await.unwrap()[..], b"ea");

            assert_eq!(queue.recv().await.unwrap().into_bytes(), b"occupied"[..]);
            assert!(futures_util::poll!(request.as_mut()).is_pending());
            assert!(queue.try_recv().is_ok());
            let mut validating = Box::pin(route.validate(deadline));
            assert!(futures_util::poll!(validating.as_mut()).is_pending());
            assert!(futures_util::poll!(request.as_mut()).is_pending());
            validating.await.unwrap();

            drop(request);
            assert!(route.is_closed());
            assert_eq!(ctx.state.waiter.pending_count(), 0);
            assert_eq!(
                route.validate(deadline).await.unwrap_err().kind,
                ErrorKind::Timeout
            );
        }
        buffer.fill(0);
        assert_eq!(buffer.as_slice(), [0; 4]);
    }

    fn send_attempts(ctx: &Context) -> u64 {
        let (next_id, _receiver) = ctx.state.waiter.alloc(Duration::from_secs(1));
        next_id
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn all_managed_reverse_requests_send_the_current_parent_id() {
        use crate::{Router, core::RdmaIngress, rdma::RdmaSession};

        let client = Client::default();
        let base = Context::create(&SocketPoolConfig::stream_only()).unwrap();
        let mut supplied = MsgMeta::default();
        supplied.set_parent_msgid(99);
        let transport = Router::transport_only(());
        for managed in [false, true] {
            let mut session = RdmaSession::isolated();
            Arc::get_mut(&mut session).unwrap().peer_managed = managed;
            let ctx = Context::on_connection(
                base.state.clone(),
                ContextEndpoint::RdmaSession(Arc::new(RdmaIngress {
                    session,
                    path: Default::default(),
                    remote_domain: 0,
                    remote_port: 1,
                })),
                MsgMeta::request("Test/parent".into(), 0, PayloadFormat::MessagePack),
                None,
            );
            for name in transport.method_names().chain([
                "RuapcdService/snapshot",
                "Example/run",
                "SchemaService/openapi",
            ]) {
                let meta = client.request_meta(&ctx, &name.into(), 42, &supplied.metadata);
                assert_eq!(meta.parent_msgid(), managed.then_some(0), "{name}");
            }
        }
    }

    #[tokio::test]
    async fn each_retry_gets_fresh_wire_metadata_from_the_same_snapshot() {
        use crate::{
            Metadata, Waiter,
            remote_memory::ReadSourceSender,
            sockets::{SubmitError, SubmitResult},
        };
        use std::time::Instant;

        struct Refused {
            metadata: Metadata,
            attempts: AtomicUsize,
        }

        impl RequestBody for Refused {
            type Response = Message;

            fn metadata(&self) -> &Metadata {
                &self.metadata
            }

            #[cfg(feature = "rdma")]
            fn read_charge(&self) -> u64 {
                0
            }

            async fn prepare(
                &self,
                _: &SendPath<'_>,
                _: Option<&Arc<WriteTarget>>,
                _: Instant,
            ) -> Result<Prepared, AttemptFailure> {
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
            ) -> (u64, Receiver<'a, Message>) {
                waiter.alloc_until(deadline, routes)
            }

            async fn send(&self, _: SendPath<'_>, meta: &mut MsgMeta) -> SubmitResult<()> {
                let attempt = self.attempts.fetch_add(1, Ordering::Relaxed);
                assert_eq!(meta.msgid, attempt as u64);
                assert_eq!(meta.parent_msgid(), None);
                assert_eq!(meta.metadata.get("tag"), Some(b"original".as_slice()));
                meta.metadata.insert("tag", "local change").unwrap();
                Err(SubmitError::closed())
            }
        }

        let (sender, _queue) = tokio::sync::mpsc::channel(1);
        let ctx = connected_context(sender);
        let mut metadata = Metadata::new();
        metadata.insert("tag", "original").unwrap();
        let body = Refused {
            metadata,
            attempts: AtomicUsize::new(0),
        };
        let client = Client::default();
        let result = client
            .send_with_retries(&ctx, &body, None, &"Test/retry".into())
            .await;
        assert!(result.is_err());
        assert_eq!(body.attempts.load(Ordering::Relaxed), 3);
        assert_eq!(body.metadata.get("tag"), Some(b"original".as_slice()));
        assert_eq!(ctx.state.waiter.pending_count(), 0);
    }

    #[tokio::test]
    async fn rejected_send_retries_are_bounded_and_release_read_sources() {
        let (sender, queue) = tokio::sync::mpsc::channel(1);
        drop(queue);
        let ctx = connected_context(sender);
        let mut buffer = ctx.state.buffer_pool.allocate(4).unwrap();
        buffer.set_len(4);
        buffer.copy_from_slice(b"read");
        let buffers = [buffer];
        let source = ReadSource::new(&buffers);
        let calls = AtomicUsize::new(0);
        let client = Client {
            max_retries: 2,
            ..Default::default()
        }
        .with_middleware(|call: &mut Call<'_>| {
            calls.fetch_add(1, Ordering::Relaxed);
            call.outgoing_metadata_mut()
                .unwrap()
                .insert("tag", "once")
                .unwrap();
            async { Ok(()) }
        });
        let error = crate::ClientRequest::execute::<(), (), Error>(
            &client,
            &ctx,
            &(),
            ReadAttachment::new(Some(&source), None),
            None,
            "Test/rejected".into(),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(ctx.state.waiter.pending_count(), 0);
        assert_eq!(
            send_attempts(&ctx),
            3,
            "two retries permit exactly three send attempts"
        );
        assert_eq!(&source.buffers()[0][..], b"read");
    }

    #[tokio::test]
    async fn full_send_queue_observes_parent_deadline_without_retrying() {
        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        sender
            .send(bytes::Bytes::from_static(b"occupied").into())
            .await
            .unwrap();
        let mut ctx = connected_context(sender);
        ctx.deadline = Some(std::time::Instant::now() + Duration::from_millis(30));
        let client = Client {
            timeout: Duration::from_secs(30),
            max_retries: 10,
            ..Default::default()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            crate::ClientRequest::execute::<(), (), Error>(
                &client,
                &ctx,
                &(),
                ReadAttachment::default(),
                None,
                "Test/queue_timeout".into(),
            ),
        )
        .await
        .expect("full queue must not hide the request deadline");
        assert_eq!(result.unwrap_err().kind, ErrorKind::Timeout);
        assert_eq!(ctx.state.waiter.pending_count(), 0);
        assert_eq!(queue.recv().await.unwrap().into_bytes(), b"occupied"[..]);
        assert!(
            queue.try_recv().is_err(),
            "expired request was never accepted"
        );
        assert_eq!(
            send_attempts(&ctx),
            1,
            "queue timeout must be terminal, despite max_retries"
        );
    }

    #[tokio::test]
    async fn closure_after_response_deadline_does_not_retry_send() {
        #[derive(JsonSchema)]
        struct CloseAtDeadline<'a> {
            #[schemars(skip)]
            on_serialize: &'a (dyn Fn() + Sync),
        }

        impl Serialize for CloseAtDeadline<'_> {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                (self.on_serialize)();
                serializer.serialize_unit()
            }
        }

        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        let ctx = connected_context(sender);
        let ContextEndpoint::Connected(Socket::TCP(socket)) = &ctx.endpoint else {
            unreachable!();
        };
        let serializations = AtomicUsize::new(0);
        let close_at_deadline = || {
            serializations.fetch_add(1, Ordering::Relaxed);
            let deadline = ctx
                .state
                .waiter
                .deadline_on_connection(0, socket.conn_id())
                .expect("serialization runs with a bound response waiter");
            socket.mark_closed();
            std::thread::sleep(deadline.saturating_duration_since(std::time::Instant::now()));
        };
        let payload = CloseAtDeadline {
            on_serialize: &close_at_deadline,
        };
        let client = Client {
            timeout: Duration::from_millis(20),
            max_retries: 10,
            ..Default::default()
        };
        let error = crate::ClientRequest::execute::<_, (), Error>(
            &client,
            &ctx,
            &payload,
            ReadAttachment::default(),
            None,
            "Test/close_at_deadline".into(),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Timeout);
        assert_eq!(serializations.load(Ordering::Relaxed), 1);
        assert_eq!(ctx.state.waiter.pending_count(), 0);
        assert!(
            queue.try_recv().is_err(),
            "expired request was never accepted"
        );
        assert_eq!(
            send_attempts(&ctx),
            1,
            "closure must not restart an exhausted response budget"
        );
    }

    #[tokio::test]
    async fn dynamic_json_preserves_bytes_and_does_not_replay_an_accepted_request() {
        use crate::sockets::test_util::Sent;

        async fn tag(call: &mut Call<'_>) -> crate::Result<()> {
            call.outgoing_metadata_mut().unwrap().insert("tag", "raw")?;
            Ok(())
        }

        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        let mut ctx = connected_context(sender);
        ctx.deadline = Some(std::time::Instant::now() + Duration::from_secs(5));
        let client = Client {
            timeout: Duration::from_secs(60),
            ..Client::default()
        }
        .with_middleware(tag);
        let body = r#"{ "id": 340282366920938463463374607431768211455, "v": 1.00e2 }"#;
        let raw: &serde_json::value::RawValue = serde_json::from_str(body).unwrap();
        let mut request = Box::pin(call_json(&client, &ctx, "Test/raw", &raw));
        assert!(futures_util::poll!(request.as_mut()).is_pending());
        let sent = Sent::decode(queue.try_recv().unwrap()).message();
        assert_eq!(sent.meta.method.as_str(), "Test/raw");
        assert_eq!(sent.meta.metadata.get("tag"), Some(b"raw".as_slice()));
        assert_eq!(sent.meta.payload_format(), PayloadFormat::Json);
        assert!((1..=5000).contains(&sent.meta.timeout_ms));
        assert_eq!(sent.payload.contiguous().unwrap(), body.as_bytes());
        ctx.state.waiter.fail_connection(
            ctx.conn_id().unwrap(),
            &Error::kind(ErrorKind::ConnectionClosed),
        );
        assert_eq!(request.await.unwrap_err().kind, ErrorKind::ConnectionClosed);
        assert_eq!(ctx.state.waiter.pending_count(), 0);
        assert_eq!(send_attempts(&ctx), 1);
    }

    #[tokio::test]
    async fn accepted_request_connection_failure_is_not_retried() {
        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        let ctx = connected_context(sender);
        let client = Client {
            max_retries: 10,
            ..Default::default()
        };
        let mut request = Box::pin(crate::ClientRequest::execute::<(), (), Error>(
            &client,
            &ctx,
            &(),
            ReadAttachment::default(),
            None,
            "Test/accepted".into(),
        ));
        assert!(
            request
                .as_mut()
                .poll(&mut TaskContext::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(
            queue.try_recv().is_ok(),
            "request reached transport acceptance"
        );
        let ContextEndpoint::Connected(socket) = &ctx.endpoint else {
            unreachable!();
        };
        ctx.state.waiter.fail_connection(
            socket.conn_id().unwrap(),
            &Error::kind(ErrorKind::ConnectionClosed),
        );
        let error = request.await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::ConnectionClosed);
        assert_eq!(ctx.state.waiter.pending_count(), 0);
        assert!(queue.try_recv().is_err());
        assert_eq!(
            send_attempts(&ctx),
            1,
            "accepted requests must never enter the retry path"
        );
    }

    #[tokio::test]
    async fn cancelling_queue_admission_removes_waiter_without_sending() {
        let (sender, mut queue) = tokio::sync::mpsc::channel(1);
        sender
            .send(bytes::Bytes::from_static(b"occupied").into())
            .await
            .unwrap();
        let ctx = connected_context(sender);
        let client = Client::default();
        let mut request = Box::pin(crate::ClientRequest::execute::<(), (), Error>(
            &client,
            &ctx,
            &(),
            ReadAttachment::default(),
            None,
            "Test/cancel_admission".into(),
        ));
        assert!(
            request
                .as_mut()
                .poll(&mut TaskContext::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(ctx.state.waiter.pending_count(), 1);
        drop(request);
        assert_eq!(ctx.state.waiter.pending_count(), 0);
        assert_eq!(queue.recv().await.unwrap().into_bytes(), b"occupied"[..]);
        assert!(queue.try_recv().is_err());
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn cancelling_a_pending_request_settles_its_metrics() {
        let base = Context::create(&SocketPoolConfig::default()).unwrap();
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let socket = Socket::TCP(TcpSocket::new(sender));
        let ctx = Context::server_ctx(
            &base.state,
            socket,
            MsgMeta::default().with_timeout_ms(30_000),
        );
        let recorder = TestRecorder::new();
        let client = Client::default();
        let mut request = Box::pin(crate::ClientRequest::execute::<(), (), Error>(
            &client,
            &ctx,
            &(),
            ReadAttachment::default(),
            None,
            "Test/pending".into(),
        ));
        metrics::with_local_recorder(&recorder, || {
            assert!(
                request
                    .as_mut()
                    .poll(&mut TaskContext::from_waker(Waker::noop()))
                    .is_pending()
            );
            drop(request);
        });
        let values = recorder.snapshot();
        assert!(matches!(
            values
                .iter()
                .find(|(key, ..)| key.name() == "ruapc.client.calls.inflight")
                .map(|(_, _, _, value)| value),
            Some(DebugValue::Gauge(0.0))
        ));
        let completion = |name, expected_unit| {
            let (key, unit, _, metric) =
                values.iter().find(|(key, ..)| key.name() == name).unwrap();
            let labels: Vec<_> = key
                .labels()
                .map(|label| (label.key(), label.value()))
                .collect();
            assert_eq!(
                labels,
                [
                    ("method", "Test/pending"),
                    ("transport", "TCP"),
                    ("status", "cancelled")
                ]
            );
            assert_eq!(*unit, Some(expected_unit));
            metric
        };
        assert!(matches!(
            completion("ruapc.client.calls.total", metrics::Unit::Count),
            DebugValue::Counter(1)
        ));
        assert!(matches!(
            completion("ruapc.client.call.duration.seconds", metrics::Unit::Seconds),
            DebugValue::Histogram(samples) if samples.len() == 1
        ));
        assert_eq!(ctx.state.waiter.pending_count(), 0);
    }
}
