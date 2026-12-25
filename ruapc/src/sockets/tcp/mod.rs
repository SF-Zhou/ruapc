/// Requests `TCP_NODELAY` and keepalive. After 30 idle seconds, probe every
/// 5 seconds. Request four retries except on Windows, where the system
/// chooses the count. Log option failures and keep the connection.
pub(crate) fn configure_stream(stream: &tokio::net::TcpStream) {
    if let Err(e) = stream.set_nodelay(true) {
        tracing::warn!("failed to set TCP_NODELAY: {e}");
    }
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(std::time::Duration::from_secs(30))
        .with_interval(std::time::Duration::from_secs(5));
    #[cfg(not(windows))]
    let keepalive = keepalive.with_retries(4);
    if let Err(e) = socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive) {
        tracing::warn!("failed to set TCP keepalive: {e}");
    }
}

mod tcp_socket;
pub(crate) use tcp_socket::TcpSocket;

mod tcp_socket_pool;
pub(crate) use tcp_socket_pool::TcpSocketPool;
