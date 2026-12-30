//! Source-side admission for peers reading one request's attachments.

use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use smallvec::SmallVec;
use tokio::sync::{Notify, OwnedSemaphorePermit};

use super::{RdmaBandwidthLimiter, SendReservations};
use crate::{ErrorKind, Result};

/// Only the request waiter can keep the write's permits alive.
#[derive(Debug)]
pub(crate) struct SourceGuard(Arc<WriteSlots>);

impl SourceGuard {
    pub(crate) fn remote_write(
        slot: OwnedSemaphorePermit,
        ports: &SendReservations,
        bytes: u64,
    ) -> Self {
        Self(Arc::new(WriteSlots {
            state: Mutex::new(Some(WriteState {
                held: smallvec::smallvec![slot],
                ports: ports.clone(),
                bytes,
            })),
            changed: Notify::new(),
        }))
    }
}

impl Drop for SourceGuard {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().take();
        self.0.changed.notify_waiters();
    }
}

#[derive(Debug)]
struct WriteState {
    held: SmallVec<[OwnedSemaphorePermit; 1]>,
    ports: SendReservations,
    bytes: u64,
}

#[derive(Debug)]
pub(crate) struct WriteSlots {
    state: Mutex<Option<WriteState>>,
    changed: Notify,
}

impl WriteSlots {
    /// Even after a refresh the peer may use the old keys. Retain one
    /// permit per exposed NIC and charge each port only once.
    fn reserve(
        &self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<Option<Instant>> {
        let mut active = self.state.lock().unwrap();
        let state = active.as_mut().ok_or(ErrorKind::Timeout)?;
        let target = &port.remote_writes;
        let new_slot = if state
            .held
            .iter()
            .any(|slot| Arc::ptr_eq(slot.semaphore(), target))
        {
            None
        } else {
            let Some(slot) = permit.or_else(|| target.clone().try_acquire_owned().ok()) else {
                return Ok(None);
            };
            Some(slot)
        };
        // reserve_source checks the deadline again before spending bandwidth.
        let ready =
            state
                .ports
                .reserve_source(port, state.bytes, deadline, read_timeout_limited)?;
        if let Some(slot) = new_slot {
            state.held.push(slot);
            drop(active);
            self.changed.notify_waiters();
        }
        Ok(Some(ready))
    }

    /// A concurrent refresh may acquire the only slot on this NIC. Wake
    /// its siblings so they share it instead of queuing behind this write.
    async fn wait(
        &self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<()> {
        let mut permit = None;
        loop {
            // Subscribe before checking the state to cover concurrent grants
            // and waiter cleanup. No lock is held over either wait.
            let changed = self.changed.notified();
            if let Some(ready) =
                self.reserve(port, deadline, read_timeout_limited, permit.take())?
            {
                if ready <= Instant::now() {
                    return Ok(());
                }
                tokio::select! {
                    () = changed => continue,
                    () = port.wait_send_until(ready) => return Ok(()),
                }
            }
            tokio::select! {
                () = changed => continue,
                slot = port.remote_writes.clone().acquire_owned() => {
                    permit = Some(slot.map_err(|_| ErrorKind::ConnectionClosed)?);
                }
            }
        }
    }
}

pub(crate) enum SourceAdmission {
    Read { ports: SendReservations, bytes: u64 },
    Write(Arc<WriteSlots>),
}

/// The control handler waits outside the source mailbox, then requests a
/// fresh export from the actively polled borrowing future.
#[derive(Debug)]
pub(crate) enum SourceWait {
    Bandwidth(Instant),
    Write(Arc<WriteSlots>),
}

impl SourceAdmission {
    pub(crate) fn new(ports: &SendReservations, bytes: u64, guard: Option<&SourceGuard>) -> Self {
        match guard {
            Some(guard) => Self::Write(guard.0.clone()),
            None => Self::Read {
                ports: ports.clone(),
                bytes,
            },
        }
    }

    pub(crate) fn reserve(
        &mut self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<Option<SourceWait>> {
        match self {
            Self::Read { ports, bytes } => {
                let ready = ports.reserve_source(port, *bytes, deadline, read_timeout_limited)?;
                Ok((ready > Instant::now()).then_some(SourceWait::Bandwidth(ready)))
            }
            Self::Write(slots) => {
                let ready = slots.reserve(port, deadline, read_timeout_limited, None)?;
                Ok(ready
                    .is_none_or(|at| at > Instant::now())
                    .then(|| SourceWait::Write(slots.clone())))
            }
        }
    }
}

impl SourceWait {
    pub(crate) async fn wait(
        self,
        port: &Arc<RdmaBandwidthLimiter>,
        deadline: Instant,
        read_timeout_limited: bool,
    ) -> Result<()> {
        match self {
            Self::Bandwidth(ready) => port.wait_send_until(ready).await,
            Self::Write(slots) => {
                tokio::time::timeout_at(
                    deadline.into(),
                    slots.wait(port, deadline, read_timeout_limited),
                )
                .await
                .map_err(|_| ErrorKind::Timeout)??;
            }
        }
        if Instant::now() >= deadline {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(())
    }
}
