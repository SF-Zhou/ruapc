//! Per-connection RPC and remote READ health checks.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use super::{
    RdmaSocket,
    rdma_service::{PROBE_BYTES, RdmaService},
};
use crate::{Client, Error, ErrorKind, Result, State};

static NEXT_PROBE_NONCE: AtomicU64 = AtomicU64::new(1);

/// Probes exactly this socket, without pool acquisition, retries or an inherited deadline.
pub(crate) async fn probe_connection(
    socket: &Arc<RdmaSocket>,
    state: &Arc<State>,
    timeout: Duration,
) -> Result<()> {
    tokio::time::timeout(timeout, async {
        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                "RDMA probe timeout is too large".into(),
            )
        })?;
        let ctx = socket.control_context(state.clone(), Some(deadline));
        let rpc_nonce = NEXT_PROBE_NONCE
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(socket.conn_id.rotate_left(29));
        // Distinct values ensure that merely echoing the RPC payload cannot
        // masquerade as successful remote-memory access.
        let read_nonce = rpc_nonce ^ 0xa57c_3e91_d608_b24f;
        let mut source = state
            .buffer_pool
            .allocate(PROBE_BYTES)
            .map_err(|error| Error::new(ErrorKind::InvalidArgument, error.to_string()))?;
        source[..PROBE_BYTES].copy_from_slice(&read_nonce.to_le_bytes());
        source.set_len(PROBE_BYTES);
        let client = Client {
            timeout,
            connect_timeout: timeout,
            max_retries: 0,
            ..Default::default()
        };
        let attached = client.with_read_buffer(&source);
        let reply = Box::pin(attached.probe(&ctx, &rpc_nonce)).await?;
        if reply.rpc_nonce != rpc_nonce || reply.read_nonce != read_nonce {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "RDMA probe returned an incorrect RPC or remote READ nonce".into(),
            ));
        }
        Ok(())
    })
    .await
    .map_err(|_| Error::new(ErrorKind::Timeout, "RDMA connection probe timed out".into()))?
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::{
        Context, Endpoint, RawCall, Router, Server, Socket, SocketPoolConfig, Transport,
        rdma::rdma_service::{ProbeReply, RdmaService},
    };

    async fn stop(server: Server, context: Context) {
        context.state.socket_pool.stop();
        tokio::time::timeout(Duration::from_secs(5), context.state.socket_pool.join())
            .await
            .unwrap();
        drop(context);
        server.stop();
        tokio::time::timeout(Duration::from_secs(5), server.join())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn probe_rejects_unconnected_and_tcp_contexts() {
        let config = SocketPoolConfig {
            rdma: None,
            ..Default::default()
        };
        let context = Context::create(&config).unwrap();
        let error = ().probe(&context, &17).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(error.msg.contains("established RDMA connection"));

        let server = Server::create(Router::default(), &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let context = context.with_endpoint(Endpoint::new(Transport::TCP, [address]).unwrap());
        let error = Client::default().probe(&context, &17).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(error.msg.contains("established RDMA connection"));
        stop(server, context).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn probe_rejects_invalid_read_spaces_and_forged_read_result() {
        let config = super::super::test_utils::small_rdma_config();

        let forge_reply = Arc::new(AtomicBool::new(false));
        let mut router = Router::default();
        let forge = forge_reply.clone();
        router.wrap_method("RdmaService/probe", move |original| {
            Box::new(move |mut ctx, payload| {
                assert!(ctx.rdma_control_path().is_some());
                assert!(crate::MethodName::is_static(&ctx.msg_meta.method));
                ctx.msg_meta
                    .set_rdma_binding(ruapc_wire::RdmaBinding::Session);
                if !forge.load(Ordering::Acquire) {
                    return original(ctx, payload);
                }
                let nonce: u64 = payload.deserialize(&ctx.msg_meta)?;
                tokio::spawn(async move {
                    ctx.send_rsp::<_, Error>(Ok(ProbeReply {
                        rpc_nonce: nonce,
                        // Echoing the request proves RPC delivery, but must
                        // never pass as the independently attached READ nonce.
                        read_nonce: nonce,
                    }))
                    .await;
                });
                Ok(())
            })
        });
        let server = Server::create(router, &config).unwrap();
        let address = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let endpoint = Endpoint::rdma(Transport::TCP, [address]).unwrap();
        let context = Context::create(&config).unwrap();
        let Socket::RDMA(socket) = context
            .state
            .socket_pool
            .acquire(&endpoint, &context.state)
            .await
            .unwrap()
        else {
            panic!("RDMA endpoint must produce an RDMA socket");
        };
        let context = context.with_endpoint(endpoint);
        let client = Client {
            max_retries: 0,
            ..Default::default()
        };
        let error = client.probe(&context, &23).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::MissingBufferInfo);
        for len in [7, 9] {
            let mut buffer = context.state.buffer_pool.allocate(len).unwrap();
            buffer.set_len(len);
            let error = client
                .with_read_buffer(&buffer)
                .probe(&context, &23)
                .await
                .unwrap_err();
            assert_eq!(error.kind, ErrorKind::InvalidArgument);
            assert!(error.msg.contains("exactly eight bytes"));
        }

        // The public endpoint call selects its QP and binds validation and
        // response there even when middleware edits the public metadata.
        let mut source = context.state.buffer_pool.allocate(PROBE_BYTES).unwrap();
        source.set_len(PROBE_BYTES);
        source.copy_from_slice(&42u64.to_le_bytes());
        let method = format!("{}/probe", <Client as RdmaService>::NAME);
        let reply = client
            .with_read_buffer(&source)
            .ruapc_raw_call::<_, ProbeReply, Error>(&context, &23u64, None, method.as_str())
            .await
            .unwrap();
        assert_eq!((reply.rpc_nonce, reply.read_nonce), (23, 42));

        forge_reply.store(true, Ordering::Release);
        let error = probe_connection(&socket, &context.state, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(error.msg.contains("incorrect RPC or remote READ nonce"));
        drop(socket);
        stop(server, context).await;
    }
}
