mod attempt;
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub(crate) use attempt::AttemptFailure;
pub(crate) use attempt::wire_timeout_ms;
mod call;
pub use call::{RawCall, ResponseContract};
mod configured;
mod with_buffers;
pub use configured::ClientRequest;
pub use with_buffers::ClientWithBuffers;

use crate::{Buffer, Middleware, RdmaQos};
use serde::{Deserialize, Serialize};
use std::{fmt, time::Duration};

mod request;
pub(crate) use request::ReadAttachment;
pub use request::{JsonMethod, JsonReply, call_json};

/// Configuration shared by generated RPC client methods.
///
/// # Examples
///
/// ```rust,no_run
/// use ruapc::{Client, Context, Result, SocketPoolConfig};
///
/// #[ruapc::service]
/// trait Echo {
///     async fn echo(&self, ctx: &Context, req: &String) -> Result<String>;
/// }
///
/// # async fn example() -> std::result::Result<(), Box<dyn std::error::Error>> {
/// let client = Client::default();
/// let endpoint = "tcp://127.0.0.1:8000".parse()?;
/// let ctx = Context::create(&SocketPoolConfig::stream_only())?.with_endpoint(endpoint);
/// let reply = client.echo(&ctx, &"hello".into()).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Deserialize, Serialize, PartialEq, Eq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct Client<M = ()> {
    /// The statically composed chain. Serialization and `Debug` output
    /// include only the call settings.
    /// Use [`Self::with_middleware`] to add a layer after loading settings.
    #[serde(skip)]
    pub middleware: M,
    /// Response timeout after a connection is available, including admission
    /// to the transport's send queue. Default is 1 second.
    ///
    /// The effective response budget is the minimum of this value and
    /// the remaining deadline of the context (for nested RPCs issued while
    /// handling a request). The budget travels with the request so the
    /// server can drop work the client no longer waits for.
    /// A network waiter checks its deadline before delivering a matching reply.
    /// The expiry sweep wakes calls that are still waiting for a reply.
    /// The Linux SDK bounds the IPC exchange by `connect_timeout + timeout`,
    /// capped at the parent deadline.
    #[serde(with = "crate::units::client_duration")]
    pub timeout: Duration,
    /// Connection budget across all addresses and attempts. Defaults to 5 seconds.
    /// Nested calls cap both budgets at the parent context's remaining deadline.
    #[serde(with = "crate::units::client_duration")]
    pub connect_timeout: Duration,
    /// Whether to use MessagePack serialization. Default is true.
    /// When false, JSON serialization is used.
    pub use_msgpack: bool,
    /// Retry limit for transient failures before transport acceptance. Defaults to 2.
    ///
    /// The connection pool tries equivalent addresses within each acquisition;
    /// those address attempts do not consume this limit. Retries stay within
    /// the same logical endpoint. Timeouts and connection failures while waiting
    /// for a response are never retried: the request may have executed.
    pub max_retries: u32,
    /// QoS for new outbound RDMA calls. `None` inherits
    /// [the pool default](crate::SocketPoolConfig::default_rdma_qos).
    /// An explicit zero pair selects zero even if the pool sets other values.
    /// Streams and calls on an established session keep their existing route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rdma_qos: Option<RdmaQos>,
}

impl<M> fmt::Debug for Client<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("timeout", &self.timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("use_msgpack", &self.use_msgpack)
            .field("max_retries", &self.max_retries)
            .field("rdma_qos", &self.rdma_qos)
            .finish()
    }
}

impl Default for Client {
    fn default() -> Self {
        Self {
            middleware: (),
            timeout: Duration::from_secs(1),
            connect_timeout: Duration::from_secs(5),
            use_msgpack: true,
            max_retries: 2,
            rdma_qos: None,
        }
    }
}

impl<M: Middleware> Client<M> {
    /// Adds a layer around each logical RPC, including calls by name.
    /// Layers run in insertion order. Attach buffers after adding layers.
    ///
    /// ```
    /// use ruapc::{Call, Client, ErrorKind, Result};
    ///
    /// async fn check(call: &mut Call<'_>) -> Result<()> {
    ///     if call.context().is_expired() {
    ///         return Err(ErrorKind::Timeout.into());
    ///     }
    ///     Ok(())
    /// }
    /// let client = Client::default().with_middleware(check);
    /// ```
    #[must_use]
    pub fn with_middleware<N: Middleware>(self, layer: N) -> Client<(M, N)> {
        Client {
            middleware: (self.middleware, layer),
            timeout: self.timeout,
            connect_timeout: self.connect_timeout,
            use_msgpack: self.use_msgpack,
            max_retries: self.max_retries,
            rdma_qos: self.rdma_qos,
        }
    }

    /// Select a service level and traffic class together for outbound RDMA.
    ///
    /// The returned request borrows this client. It overrides [`Self::rdma_qos`]
    /// for each call made through it, including JSON calls and requests with
    /// buffers. A call checks the pair before acquiring a session or sending
    /// to `ruapcd`. Responses and callbacks stay on the original session.
    ///
    /// ```no_run
    /// # use ruapc::{Client, Context, RdmaQos, Result};
    /// # #[ruapc::service]
    /// # trait Store { async fn get(&self, ctx: &Context, req: &u64) -> Result<String>; }
    /// # async fn example(client: &Client, ctx: &Context) -> Result<()> {
    /// let qos = RdmaQos { service_level: 3, traffic_class: 104 };
    /// let value = client.with_rdma_qos(qos).get(ctx, &7).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn with_rdma_qos(&self, qos: RdmaQos) -> ClientRequest<'_, M> {
        ClientRequest::from(self).with_rdma_qos(qos)
    }

    /// Borrow this client with initial metadata for a request.
    ///
    /// The first middleware sees these fields. Each call starts with its
    /// own snapshot, even when the same request is reused concurrently.
    /// The client and its middleware are never cloned.
    ///
    /// ```no_run
    /// # use ruapc::{Client, Context, Metadata, Result};
    /// # #[ruapc::service]
    /// # trait Store { async fn get(&self, ctx: &Context, req: &u64) -> Result<String>; }
    /// # async fn example(client: &Client, ctx: &Context) -> Result<()> {
    /// let mut fields = Metadata::new();
    /// fields.insert("tenant-id", "42")?;
    /// let value = client.with_metadata(fields).get(ctx, &7).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn with_metadata(&self, metadata: crate::Metadata) -> ClientRequest<'_, M> {
        ClientRequest::from(self).with_metadata(metadata)
    }

    // Keep the transport executor independent of the application's layer types.
    fn settings(&self, rdma_qos: Option<RdmaQos>) -> Client {
        Client {
            middleware: (),
            timeout: self.timeout,
            connect_timeout: self.connect_timeout,
            use_msgpack: self.use_msgpack,
            max_retries: self.max_retries,
            rdma_qos: rdma_qos.or(self.rdma_qos),
        }
    }

    /// Creates a [`ClientWithBuffers`] wrapper attaching one *read* buffer
    /// to requests; see [`with_read_buffers`](Self::with_read_buffers).
    #[must_use]
    pub fn with_read_buffer<'a>(&'a self, buffer: &'a Buffer) -> ClientWithBuffers<'a, M> {
        ClientRequest::from(self).with_read_buffer(buffer)
    }

    /// Creates a [`ClientWithBuffers`] wrapper attaching *read* buffers to
    /// requests.
    ///
    /// Each request advertises the buffers' logical lengths as one concatenated
    /// read space for [`Context::remote_read`](crate::Context::remote_read).
    /// Call [`Buffer::set_len`] before filling through the mutable slice.
    /// Expose only the bytes the peer may read.
    ///
    /// The reusable wrapper borrows the sources. Its request future services
    /// inline copies and post-READ validation while holding that borrow. Sources
    /// remain owned by the caller and can be reused once the borrow ends.
    /// This does not prove remote DMA completion after cancellation or failure;
    /// see [`Context::remote_read`](crate::Context::remote_read).
    /// Attachment construction is infallible. Requests validate the region
    /// limit before acquiring a connection or publishing the buffers.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use ruapc::{Buffer, Client, Context, Result};
    /// # #[ruapc::service]
    /// # trait Store { async fn upload(&self, ctx: &Context, req: &()) -> Result<()>; }
    /// # async fn example(client: &Client, ctx: Context, req: (), bufs: Vec<Buffer>) -> Result<()> {
    /// let rsp = client.with_read_buffers(&bufs).upload(&ctx, &req).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn with_read_buffers<'a>(&'a self, buffers: &'a [Buffer]) -> ClientWithBuffers<'a, M> {
        ClientRequest::from(self).with_read_buffers(buffers)
    }

    /// Creates a [`ClientWithBuffers`] wrapper attaching *write* buffers
    /// to requests.
    ///
    /// The buffers form a logical write space for
    /// [`Context::remote_write`](crate::Context::remote_write). Set each
    /// buffer's logical length to its receivable size before attaching.
    /// The peer sees only the sum of the lengths. A zero total advertises
    /// no write space and keeps the buffers available for local recovery.
    /// The next call takes the set on first poll. A READ or daemon claim
    /// can retain the buffers even after timeout or cancellation.
    ///
    /// A successful `BufferReply<T>` reports whether the set is available.
    /// After an error or a plain result, check [`ClientWithBuffers::take_write_buffers`].
    /// Use [`ClientWithBuffers::wait_for_write_buffers`] to wait for recovery.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use ruapc::{Buffer, Client, Context, Result, ResultBufferReply};
    /// # #[ruapc::service]
    /// # trait Store { async fn download(&self, ctx: &Context, req: &()) -> ResultBufferReply<u64>; }
    /// # async fn example(client: &Client, ctx: Context, req: (), buf_a: Buffer, buf_b: Buffer) -> Result<()> {
    /// let (rsp, bufs) = client
    ///     .with_write_buffers(vec![buf_a, buf_b])
    ///     .download(&ctx, &req)
    ///     .await?
    ///     .into_parts();
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_write_buffers(&self, buffers: Vec<Buffer>) -> ClientWithBuffers<'_, M> {
        ClientRequest::from(self).with_write_buffers(buffers)
    }

    /// Creates a [`ClientWithBuffers`] wrapper lending one *write* buffer;
    /// see [`with_write_buffers_mut`](Self::with_write_buffers_mut).
    #[must_use]
    pub fn with_write_buffer_mut<'a>(&'a self, buffer: &'a mut Buffer) -> ClientWithBuffers<'a, M> {
        ClientRequest::from(self).with_write_buffer_mut(buffer)
    }

    /// Creates a [`ClientWithBuffers`] wrapper lending caller-owned *write*
    /// buffers to requests.
    ///
    /// The buffers form the same write space as with
    /// [`with_write_buffers`](Self::with_write_buffers). Each call moves the
    /// buffers out of their slots and restores them before returning, even
    /// on error. Recovery can exceed the RPC deadline. Dropping or forgetting
    /// the call can leave the slots empty. See
    /// [`ClientWithBuffers::with_write_buffers_mut`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use ruapc::{Buffer, Client, Context, Result, ResultBufferReply};
    /// # #[ruapc::service]
    /// # trait Store { async fn download(&self, ctx: &Context, req: &()) -> ResultBufferReply<u64>; }
    /// # async fn example(client: &Client, ctx: Context, req: (), buf_a: Buffer, buf_b: Buffer) -> Result<()> {
    /// let mut bufs = [buf_a, buf_b];
    /// let reply = client.with_write_buffers_mut(&mut bufs).download(&ctx, &req).await?;
    /// // The slots are restored. Use the application reply to identify valid bytes.
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn with_write_buffers_mut<'a>(
        &'a self,
        buffers: &'a mut [Buffer],
    ) -> ClientWithBuffers<'a, M> {
        ClientRequest::from(self).with_write_buffers_mut(buffers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Context, Result};

    #[crate::service]
    pub(super) trait TestService {
        async fn test_call(&self, ctx: &Context, req: &()) -> Result<()>;
    }

    #[test]
    fn test_default_config() {
        let client = Client::default();
        assert_eq!(client.timeout, Duration::from_secs(1));
        assert_eq!(client.connect_timeout, Duration::from_secs(5));
        assert!(client.use_msgpack);
        assert_eq!(client.max_retries, 2);
        assert_eq!(client.rdma_qos, None);
        assert!(
            serde_json::to_value(&client)
                .unwrap()
                .get("rdma_qos")
                .is_none()
        );
    }

    #[test]
    fn test_client_serde_roundtrip() {
        let client = Client {
            middleware: (),
            timeout: Duration::from_millis(500),
            connect_timeout: Duration::from_secs(2),
            use_msgpack: false,
            max_retries: 4,
            rdma_qos: Some(RdmaQos::default()),
        };
        let json = serde_json::to_string(&client).unwrap();
        let recovered: Client = serde_json::from_str(&json).unwrap();
        assert_eq!(recovered, client);
    }

    #[test]
    fn client_timeouts_retain_sub_millisecond_precision() {
        let client: Client =
            serde_json::from_str(r#"{"timeout":"1s500us","connect_timeout":"250ns"}"#).unwrap();
        assert_eq!(client.timeout, Duration::from_micros(1_000_500));
        assert_eq!(client.connect_timeout, Duration::from_nanos(250));
        assert!(
            serde_json::from_str::<Client>(r#"{"timeout":"18446744073709551615s 1000ms"}"#)
                .is_err()
        );
    }

    #[test]
    fn test_client_serde_defaults_from_empty_object() {
        let client: Client =
            serde_json::from_value(serde_json::Value::Object(serde_json::Map::default())).unwrap();
        assert_eq!(client.timeout, Duration::from_secs(1));
        assert_eq!(client.connect_timeout, Duration::from_secs(5));
        assert!(client.use_msgpack);
        assert_eq!(client.rdma_qos, None);
    }

    #[test]
    fn debug_shows_only_call_settings_for_every_middleware_type() {
        async fn check(_: &mut crate::Call<'_>) -> Result<()> {
            Ok(())
        }

        let client = Client::default();
        let settings = format!("{client:?}");
        assert_eq!(
            settings,
            "Client { timeout: 1s, connect_timeout: 5s, use_msgpack: true, max_retries: 2, rdma_qos: None }"
        );
        let stateful = client.with_middleware(crate::Propagate::new(["private-key"]));
        assert_eq!(format!("{stateful:?}"), settings);
        // Function items do not implement Debug.
        let layered = stateful.with_middleware(check);
        assert_eq!(format!("{layered:?}"), settings);
        assert_eq!(format!("{layered:#?}"), format!("{:#?}", Client::default()));
    }

    #[tokio::test]
    async fn rdma_qos_is_checked_before_acquisition_for_all_call_styles() {
        use crate::{ErrorKind, Metadata, SocketPoolConfig};

        let ctx = Context::create(&SocketPoolConfig::stream_only())
            .unwrap()
            .with_endpoint("tcp+rdma://127.0.0.1:8000".parse().unwrap());
        let client = Client::default().with_middleware(crate::Propagate::new(["tenant"]));
        let invalid = RdmaQos {
            service_level: 16,
            traffic_class: 104,
        };
        let request = client.with_rdma_qos(invalid).with_metadata(Metadata::new());
        let destination = ctx.state.buffer_pool.allocate(16).unwrap();
        let buffered = client
            .with_metadata(Metadata::new())
            .with_rdma_qos(RdmaQos::default())
            .with_write_buffers(vec![destination])
            .with_rdma_qos(invalid);
        for err in [
            request.test_call(&ctx, &()).await.unwrap_err(),
            call_json(&request, &ctx, "TestService/test_call", &())
                .await
                .unwrap_err(),
            buffered.test_call(&ctx, &()).await.unwrap_err(),
        ] {
            assert_eq!(err.kind, ErrorKind::InvalidArgument);
            assert!(err.msg.contains("service_level"), "{err}");
        }
        assert_eq!(
            buffered
                .take_write_buffers()
                .into_available()
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn test_ruapc_request_invalid_endpoint_returns_err() {
        use crate::{ErrorKind, SocketPoolConfig};
        let ctx = Context::create(&SocketPoolConfig::default()).unwrap();
        let client = Client::default();
        let result = client.test_call(&ctx, &()).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidArgument);
    }
}
