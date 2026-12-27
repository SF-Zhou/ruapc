//! Terminal notices bypass application queues and use a registered SEND
//! buffer reserved at QP setup. Only the poller spends their window credits.

use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use ruapc_wire::frame::{DeliveryRpc, DeliveryTerminal, encode_delivery_terminal};

use super::RdmaSocket;
use crate::{Buffer, ErrorKind, Result};

// A peer can own 128 sources and 128 destinations. Bound pending completion
// and rejection notices independently of the application SEND backlog.
const QUEUE_LIMIT: usize = 512;

#[derive(Debug, Default)]
pub(in crate::rdma) struct PayloadControlQueue {
    ready: AtomicBool,
    frames: Mutex<VecDeque<DeliveryTerminal>>,
}

impl RdmaSocket {
    pub(in crate::rdma) fn queue_delivery_terminal(&self, control: &DeliveryRpc) -> Result<()> {
        let frame = encode_delivery_terminal(control)?;
        let mut queue = self.payload_controls.frames.lock().unwrap();
        if !self.state.is_ok() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        if queue.len() >= QUEUE_LIMIT {
            return Err(ErrorKind::Overloaded.into());
        }
        queue.push_back(frame);
        self.payload_controls.ready.store(true, Ordering::Release);
        drop(queue);
        self.wake_poller();
        Ok(())
    }
}

impl PayloadControlQueue {
    #[inline]
    pub(in crate::rdma) fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Only the poller removes frames, after obtaining its SEND credit.
    pub(in crate::rdma) fn pack(&self, buffer: &mut Buffer, max_size: usize) -> Result<()> {
        let mut queue = self.frames.lock().unwrap();
        buffer.set_len(0);
        let limit = buffer.capacity().min(max_size);
        while let Some(frame) = queue.front() {
            if frame.as_ref().len() > limit - buffer.len() {
                break;
            }
            buffer.extend_from_slice(frame.as_ref())?;
            queue.pop_front();
        }
        debug_assert!(!buffer.is_empty());
        self.ready.store(!queue.is_empty(), Ordering::Release);
        Ok(())
    }
}
