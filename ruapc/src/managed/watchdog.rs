//! Independent liveness channel for a managed State. It carries no RPC,
//! buffer or completion information. Data backpressure cannot delay a beat.
//! Missing beats have the same fail-stop semantics as losing an IPC lane.

use std::{
    io::{self, Read},
    net::Shutdown,
    os::unix::net::UnixStream,
    sync::{Arc, Weak},
    time::Duration,
};

use ruapc_bufpool::managed::recv_stream;

use crate::State;

/// The application can block its entire runtime in a synchronous arena
/// allocation. A blocking receiver outside Tokio must still detect a
/// suspended daemon. It never retains the State or its registered memory.
pub(super) struct Monitor {
    socket: Arc<UnixStream>,
}

/// The supervisor observes the exit status. Logging here can block forever
/// on a lock held by the stalled application or on a full stderr pipe.
pub(super) fn manager_lost() -> ! {
    std::process::exit(70)
}

impl Monitor {
    pub(super) fn accept(mut control: &UnixStream) -> io::Result<Option<Self>> {
        let mut bytes = [0; 4];
        control.read_exact(&mut bytes)?;
        let timeout_ms = u32::from_le_bytes(bytes);
        if timeout_ms == 0 {
            return Ok(None);
        }
        let socket = recv_stream(control)?;
        socket.set_read_timeout(Some(Duration::from_millis(timeout_ms.into())))?;
        Ok(Some(Self {
            socket: Arc::new(socket),
        }))
    }

    pub(super) fn start(&self, state: Weak<State>) -> io::Result<()> {
        let socket = self.socket.clone();
        std::thread::Builder::new()
            .name("ruapc-watchdog".into())
            .spawn(move || {
                let mut stream = &*socket;
                let mut beats = [0; 64];
                loop {
                    match stream.read(&mut beats) {
                        Ok(0) => break,
                        Ok(_) => {}
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
                // Dropping the last State also shuts down this socket.
                // Never terminate a process that already released it.
                if state.strong_count() != 0 {
                    manager_lost();
                }
            })?;
        Ok(())
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        // Wake the detached receiver immediately, even for a long timeout.
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}

#[cfg(feature = "rdma")]
pub(super) mod daemon {
    use super::*;
    use ruapc_bufpool::managed::send_stream;
    use std::io::Write;
    use tokio::{io::AsyncWriteExt, sync::watch};

    #[derive(Clone)]
    pub(in crate::managed) struct Heartbeats {
        pub timeout_ms: u32,
        pub ticks: watch::Receiver<Option<std::time::Instant>>,
    }

    pub(in crate::managed) struct Channel {
        socket: UnixStream,
        ticks: watch::Receiver<Option<std::time::Instant>>,
    }

    pub(in crate::managed) fn offer(
        mut control: &UnixStream,
        heartbeat: Option<Heartbeats>,
    ) -> io::Result<Option<Channel>> {
        let timeout_ms = heartbeat.as_ref().map_or(0, |h| h.timeout_ms);
        control.write_all(&timeout_ms.to_le_bytes())?;
        let Some(Heartbeats { mut ticks, .. }) = heartbeat else {
            return Ok(None);
        };
        let (socket, client) = UnixStream::pair()?;
        socket.set_nonblocking(true)?;
        send_stream(control, &client)?;
        ticks.borrow_and_update();
        Ok(Some(Channel { socket, ticks }))
    }

    // Run in the existing per-client control task. A suspended SDK has at
    // most one pending update here and never blocks other clients or probes.
    pub(in crate::managed) async fn publish(channel: Option<Channel>) -> crate::Result<()> {
        let Some(Channel { socket, mut ticks }) = channel else {
            return std::future::pending().await;
        };
        let mut socket = tokio::net::UnixStream::from_std(socket)?;
        while ticks.changed().await.is_ok() {
            socket.write_all(&[1]).await?;
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "rdma"))]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn disabled_monitor_leaves_the_next_handshake_byte_intact() {
        let (mut server, client) = UnixStream::pair().unwrap();
        assert!(daemon::offer(&server, None).unwrap().is_none());
        server.write_all(&[7]).unwrap();
        assert!(Monitor::accept(&client).unwrap().is_none());
        let mut marker = [0];
        (&client).read_exact(&mut marker).unwrap();
        assert_eq!(marker, [7]);
    }

    #[test]
    fn releasing_the_monitor_wakes_its_receiver_before_timeout() {
        let (server, client) = UnixStream::pair().unwrap();
        let (_beats, ticks) = tokio::sync::watch::channel(None);
        let heartbeat = daemon::Heartbeats {
            timeout_ms: 1000,
            ticks,
        };
        let _channel = daemon::offer(&server, Some(heartbeat)).unwrap().unwrap();
        let monitor = Monitor::accept(&client).unwrap().unwrap();
        let receiver = monitor.socket.clone();
        drop(monitor);
        assert_eq!((&*receiver).read(&mut [0]).unwrap(), 0);
    }
}
