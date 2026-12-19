//! HTTP routing and unary JSON responses, separate from connection management.

use std::{
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Either, Full};
use hyper::{HeaderMap, Request, Response, StatusCode, Version, body::Incoming};

use super::{
    HttpSocketPool,
    http_socket::{ChannelBody, HttpSocket},
};
use crate::{
    Error, ErrorKind, ListenMode, Message, MsgFlags, MsgMeta, RawStream, Result, Socket, State,
    TaskSupervisorHandle, msg::frame::MAX_MSG_SIZE, sockets::ws::web_socket_config,
};

const UNARY_TIMEOUT_HEADER: &str = "x-ruapc-timeout-ms";
const DEFAULT_UNARY_TIMEOUT_MS: u32 = 30_000;

/// Immutable routing configuration shared by all connections in this pool.
/// Only the HTML depends solely on this configuration; OpenAPI is read from
/// the current router when requested.
pub(super) struct HttpService {
    base_path: String,
    listen_mode: ListenMode,
    rapidoc: OnceLock<Bytes>,
}

impl HttpService {
    pub(super) fn new(base_path: String, listen_mode: ListenMode) -> Self {
        Self {
            base_path,
            listen_mode,
            rapidoc: OnceLock::new(),
        }
    }

    pub(super) fn base_path(&self) -> &str {
        &self.base_path
    }

    pub(super) async fn handle_request(
        self: Arc<Self>,
        mut req: Request<Incoming>,
        state: Arc<State>,
        addr: SocketAddr,
        supervisor: TaskSupervisorHandle,
    ) -> Result<Response<Either<Full<Bytes>, ChannelBody>>> {
        if hyper_tungstenite::is_upgrade_request(&req) {
            if !self.listen_mode.contains(ListenMode::WS) {
                return Ok(Self::not_found());
            }
            // hyper_tungstenite checks the upgrade headers. Match the
            // dedicated WebSocket listener's request-line checks as well.
            if req.method() != hyper::Method::GET || req.version() != Version::HTTP_11 {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Either::Left(Full::new(Bytes::new())))
                    .unwrap());
            }
            let ws_config = web_socket_config();
            let (response, websocket) = hyper_tungstenite::upgrade(&mut req, Some(ws_config))
                .map_err(|e| Error::new(ErrorKind::HttpUpgradeFailed, e.to_string()))?;

            let state = state.clone();
            let _ = supervisor.try_spawn(async move {
                match websocket.await {
                    Ok(socket) => {
                        state
                            .handle_new_stream(RawStream::WS(Box::new(socket)), addr)
                            .await;
                    }
                    Err(err) => tracing::error!("upgrade HTTP to WebSocket failed: {err}"),
                }
            });

            return Ok(response.map(Either::Left));
        }

        if !self.listen_mode.contains(ListenMode::HTTP) {
            return Ok(Self::not_found());
        }

        let Some(path) = self.strip_base_path(req.uri().path()) else {
            return Ok(Self::not_found());
        };

        // Handle /_rpc: bidirectional streaming for reverse RPC.
        if req.method() == hyper::Method::POST && path == "/_rpc" {
            if req.version() != Version::HTTP_2 {
                return Ok(Response::builder()
                    .status(StatusCode::HTTP_VERSION_NOT_SUPPORTED)
                    .body(Either::Left(Full::new(Bytes::new())))
                    .unwrap());
            }
            return HttpSocketPool::handle_rpc_stream(req, state, addr, &supervisor);
        }

        if req.method() == hyper::Method::GET {
            match path {
                "/openapi.json" => {
                    let openapi_json = serde_json::to_string_pretty(&state.router.openapi)?;
                    return Ok(Response::builder()
                        .header("Content-Type", "application/json")
                        .body(Either::Left(Full::new(Bytes::from(openapi_json))))
                        .unwrap());
                }
                "/rapidoc/rapidoc-min.js" => {
                    return Ok(Response::builder()
                        .header("Content-Type", "application/javascript")
                        .body(Either::Left(Full::new(Bytes::from(include_str!(
                            "rapidoc/rapidoc-min.js"
                        )))))
                        .unwrap());
                }
                "/rapidoc" | "/rapidoc/" | "/rapidoc/index.html" => {
                    let html = self.rapidoc.get_or_init(|| {
                        Bytes::from(
                            include_str!("rapidoc/index.html")
                                .replace("{{BASE_PATH}}", &self.base_path),
                        )
                    });
                    return Ok(Response::builder()
                        .header("Content-Type", "text/html; charset=utf-8")
                        .body(Either::Left(Full::new(html.clone())))
                        .unwrap());
                }
                _ => {
                    return Ok(Self::not_found());
                }
            }
        }

        // Unary HTTP uses the same method registry as framed RPC. Handlers
        // enforce any transport or request-metadata requirements themselves.
        let method = path.trim_start_matches('/');
        if req.method() != hyper::Method::POST || !state.router.has_method(method) {
            return Ok(Self::not_found());
        }
        let Some(timeout_ms) = unary_timeout_ms(req.headers()) else {
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Either::Left(Full::new(Bytes::from_static(
                    b"X-RuaPC-Timeout-Ms must be a single integer from 1 to 4294967295",
                ))))
                .unwrap());
        };

        let method = method.to_owned();
        // Cap the request body at the wire-format message limit; an
        // unauthenticated POST must not be able to buffer unbounded data.
        let limited = http_body_util::Limited::new(req.into_body(), MAX_MSG_SIZE);
        let bytes = match limited.collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(e) if e.is::<http_body_util::LengthLimitError>() => {
                return Ok(Response::builder()
                    .status(413)
                    .body(Either::Left(Full::new(Bytes::from("Payload Too Large"))))
                    .unwrap());
            }
            Err(_) => return Ok(Self::internal_error()),
        };
        // A unary request starts its response budget when its complete body
        // arrives, just like framed TCP, WebSocket and HTTP/2 messages. Pending
        // uploads own no waiter entry and cannot expire a future handler's slot.
        let (msgid, rx) = state
            .waiter
            .alloc(Duration::from_millis(u64::from(timeout_ms)));
        let meta = MsgMeta {
            parent_msgid: None,
            method,
            flags: MsgFlags::IsReq,
            msgid,
            read_regions: Default::default(),
            write_regions: Default::default(),
            timeout_ms,
        };
        let msg = Message::new(meta, bytes.into());

        let socket = Socket::HTTP(HttpSocket::ForResponse(msgid));
        state.handle_recv(&socket, msg)?;

        let msg = match rx.recv().await {
            Ok(msg) => msg,
            Err(e) if e.kind == ErrorKind::SerdeJsonError => return Ok(Self::internal_error()),
            Err(e) => return Err(Error::new(ErrorKind::HttpWaitRspFailed, e.to_string())),
        };

        Ok(Response::builder()
            .header("Content-Type", "application/json")
            .body(Either::Left(Full::new(msg.payload.into())))
            .unwrap())
    }

    fn strip_base_path<'a>(&self, path: &'a str) -> Option<&'a str> {
        if self.base_path.is_empty() {
            return Some(path);
        }

        let rest = path.strip_prefix(&self.base_path)?;
        if rest.is_empty() {
            Some("/")
        } else if rest.starts_with('/') {
            Some(rest)
        } else {
            None
        }
    }

    fn internal_error() -> Response<Either<Full<Bytes>, ChannelBody>> {
        Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Either::Left(Full::new(Bytes::from_static(
                b"Internal Server Error",
            ))))
            .unwrap()
    }

    fn not_found() -> Response<Either<Full<Bytes>, ChannelBody>> {
        Response::builder()
            .status(404)
            .body(Either::Left(Full::new(Bytes::from("Not Found"))))
            .unwrap()
    }
}

fn unary_timeout_ms(headers: &HeaderMap) -> Option<u32> {
    let mut values = headers.get_all(UNARY_TIMEOUT_HEADER).into_iter();
    let Some(value) = values.next() else {
        return Some(DEFAULT_UNARY_TIMEOUT_MS);
    };
    if values.next().is_some() {
        return None;
    }

    let value = value.to_str().ok()?;
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok().filter(|&timeout_ms| timeout_ms != 0)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, time::Instant};

    use super::*;
    use crate::{ListenMode, Router, Server, SocketPoolConfig};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        sync::{Notify, mpsc},
    };

    const IO_TIMEOUT: Duration = Duration::from_secs(5);

    async fn listen_unary(router: Router) -> (Server, SocketAddr) {
        let config = SocketPoolConfig {
            listen_mode: ListenMode::HTTP,
            #[cfg(feature = "rdma")]
            rdma: None,
            ..Default::default()
        };
        let server = Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        (server, addr)
    }

    #[tokio::test]
    async fn unary_encoding_failure_returns_500_without_waiting_for_expiry() {
        let mut router = Router::default();
        router.add_method::<(), ()>(
            "Broken/encode",
            Box::new(|mut ctx, _| {
                tokio::spawn(async move {
                    // Object keys in JSON cannot be tuples.
                    let invalid = BTreeMap::from([((1, 2), 3)]);
                    let _ = ctx.send_rsp_for_dispatch(Ok::<_, Error>(invalid)).await;
                });
                Ok(())
            }),
        );
        let (server, addr) = listen_unary(router).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(
            b"POST /Broken/encode HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnull",
        ).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(IO_TIMEOUT, stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with(b"HTTP/1.1 500 "));
        assert!(response.ends_with(b"\r\n\r\nInternal Server Error"));
        assert_eq!(server.state().waiter.pending_count(), 0);
        server.stop();
        server.join().await;
    }

    #[tokio::test]
    async fn unary_body_collection_precedes_waiter_and_handler_budget() {
        let (observed_tx, mut observed_rx) = mpsc::unbounded_channel();
        let mut router = Router::default();
        router.add_method::<(), ()>(
            "Budget/check",
            Box::new(move |mut ctx, payload| {
                let observed_tx = observed_tx.clone();
                tokio::spawn(async move {
                    payload.deserialize::<()>(&ctx.msg_meta).unwrap();
                    let observed = (
                        ctx.msg_meta.timeout_ms,
                        ctx.remaining_time().unwrap().as_millis() as u64,
                        ctx.state.waiter.pending_count(),
                    );
                    observed_tx.send(observed).unwrap();
                    ctx.send_rsp::<_, Error>(Ok(())).await;
                });
                Ok(())
            }),
        );
        let (server, addr) = listen_unary(router).await;
        for (timeout_header, timeout_ms) in [
            ("", 30_000_u32),
            ("X-RuaPC-Timeout-Ms: 45000\r\n", 45_000),
            ("x-ruapc-timeout-ms: 4294967295\r\n", u32::MAX),
        ] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let headers = format!(
                "POST /Budget/check HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\n\
                 Transfer-Encoding: chunked\r\nConnection: close\r\n{timeout_header}\r\n"
            );
            stream.write_all(headers.as_bytes()).await.unwrap();

            // Hyper sends 100 Continue when it first polls the body.
            let mut interim = Vec::new();
            tokio::time::timeout(IO_TIMEOUT, async {
                while !interim.ends_with(b"\r\n\r\n") {
                    interim.push(stream.read_u8().await.unwrap());
                }
            })
            .await
            .unwrap();
            assert!(interim.starts_with(b"HTTP/1.1 100 Continue"));
            assert_eq!(server.state().waiter.pending_count(), 0);

            stream.write_all(b"4\r\nnull\r\n0\r\n\r\n").await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(IO_TIMEOUT, stream.read_to_end(&mut response))
                .await
                .unwrap()
                .unwrap();
            assert!(response.starts_with(b"HTTP/1.1 200 OK"));
            let body_start = response
                .windows(4)
                .position(|bytes| bytes == b"\r\n\r\n")
                .unwrap()
                + 4;
            assert_eq!(&response[body_start..], br#"{"Ok":null}"#);
            let (advertised, remaining, pending) = observed_rx.try_recv().unwrap();
            assert_eq!(advertised, timeout_ms);
            let timeout_ms = u64::from(timeout_ms);
            assert!((timeout_ms - 5_000..=timeout_ms).contains(&remaining));
            assert_eq!(pending, 1);
            assert_eq!(server.state().waiter.pending_count(), 0);
        }
        server.stop();
        server.join().await;
    }

    #[tokio::test]
    async fn unary_rejects_invalid_timeout_before_reading_the_body() {
        let mut router = Router::default();
        router.add_method::<(), ()>(
            "Budget/check",
            Box::new(|_, _| panic!("invalid timeout reached the handler")),
        );
        let (server, addr) = listen_unary(router).await;

        for header in [
            "X-RuaPC-Timeout-Ms:\r\n",
            "X-RuaPC-Timeout-Ms: 0\r\n",
            "X-RuaPC-Timeout-Ms: +1\r\n",
            "X-RuaPC-Timeout-Ms: 1s\r\n",
            "X-RuaPC-Timeout-Ms: 4294967296\r\n",
            "X-RuaPC-Timeout-Ms: 10, 20\r\n",
            "X-RuaPC-Timeout-Ms: 10\r\nx-ruapc-timeout-ms: 20\r\n",
        ] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let headers = format!(
                "POST /Budget/check HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\n\
                 Content-Length: 4\r\nConnection: close\r\n{header}\r\n"
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(IO_TIMEOUT, stream.read_to_end(&mut response))
                .await
                .unwrap()
                .unwrap();
            assert!(
                response.starts_with(b"HTTP/1.1 400 Bad Request"),
                "{header:?}"
            );
            assert_eq!(server.state().waiter.pending_count(), 0);
        }
        server.stop();
        server.join().await;
    }

    #[tokio::test]
    async fn unary_custom_timeout_applies_to_response_waiter() {
        let dispatched = Arc::new(Notify::new());
        let notify = dispatched.clone();
        let mut router = Router::default();
        router.add_method::<(), ()>(
            "Budget/check",
            Box::new(move |_, _| {
                notify.notify_one();
                Ok(())
            }),
        );
        let (server, addr) = listen_unary(router).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                b"POST /Budget/check HTTP/1.1\r\nHost: localhost\r\nX-RuaPC-Timeout-Ms: 10000\r\n\
                  Content-Length: 4\r\nConnection: close\r\n\r\nnull",
            )
            .await
            .unwrap();
        tokio::time::timeout(IO_TIMEOUT, dispatched.notified())
            .await
            .unwrap();
        assert_eq!(server.state().waiter.pending_count(), 1);

        // Simulate the expiry sweep between the custom and default deadlines.
        let expiry = Instant::now() + Duration::from_secs(15);
        server.state().waiter.expire(expiry);
        assert_eq!(server.state().waiter.pending_count(), 0);
        let mut response = Vec::new();
        tokio::time::timeout(IO_TIMEOUT, stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.is_empty());
        server.stop();
        server.join().await;
    }
}
