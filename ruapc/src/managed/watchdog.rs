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
