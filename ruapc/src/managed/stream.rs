//! Each direction has a single byte stream. Concurrent local callers serialize
//! publication under a short lock. Only a full ring needs a local FIFO.
use std::{
    cell::Cell,
    collections::VecDeque,
    fmt, io,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use bytes::{Buf, Bytes, BytesMut};
use ruapc_bufpool::managed::ring::{CAPACITY, Reader, Writer};
use ruapc_wire::{
    BODY_CHUNK_SIZE, MAX_BODY_BYTES,
    ipc::{self, Descriptor},
};
use rustix::net::{self, Shutdown};
use tokio::{
    net::UnixStream,
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    task::yield_now,
};

use super::protocol::{Control, MAX_CALLS, Op, SLOT_BYTES};
use crate::Payload;
#[cfg(feature = "rdma")]
use crate::ReplyHeader;
use crate::{ErrorKind, Result};

// A full logical queue of short descriptors fits in the link's
// aggregate storage. A busy lane can still encounter byte backpressure.
const _: () = assert!(MAX_CALLS * ipc::INLINE_DESCRIPTOR <= CAPACITY);
const QUEUE_BYTES: usize = 2 * ipc::MAX_FRAME;
const MAX_BATCH: usize = 128;
// Control traffic has reserved capacity even with two maximum payloads
// outstanding. Bound both bytes and entries independently of RPC data.
const CONTROL_CREDIT: usize = 512;
const CONTROL_BYTES: usize = 4 * MAX_CALLS * CONTROL_CREDIT;
const MIN_CREDIT: usize = QUEUE_BYTES.div_ceil(MAX_CALLS * 2);
const POLL_WINDOW: Duration = Duration::from_micros(40);
const EMPTY_SPINS: usize = 24;
const IDLE_GAP: Duration = Duration::from_micros(250);

// Park after isolated reads. Allow three windows for a complete round
// trip including scheduling and both socket wakes. For longer gaps,
// probe on two reads in eight so a serial caller can recover a hot lane.
#[derive(Default)]
struct Polling {
    previous: Option<Instant>,
    late_reads: u8,
}

impl Polling {
    fn after_read(&mut self, now: Instant) -> Instant {
        let gap = self
            .previous
            .replace(now)
            .map_or(Duration::MAX, |last| now.duration_since(last));
        if gap > IDLE_GAP {
            self.late_reads = 0;
            return now;
        }
        if gap <= POLL_WINDOW * 3 {
            self.late_reads = 0;
        } else {
            self.late_reads = (self.late_reads + 1) % 8;
        }
        if self.late_reads < 2 {
            now + POLL_WINDOW
        } else {
            now
        }
    }
}

/// Owned bytes published in the IPC ring. The queue takes over the byte
/// reservation when it accepts a segmented body.
pub(super) enum RingBody {
    Inline(Vec<u8>),
    Segmented {
        payload: Payload,
        permit: OwnedSemaphorePermit,
    },
}

thread_local! {
    // A reused allocation must fit the minimum FIFO charge even if the next
    // payload is a single byte. Retain at most one per thread.
    static INLINE_SPARE: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

impl RingBody {
    // Take ownership so a nested serializer can run and the task can move
    // between threads without borrowing the original slot.
    pub(super) fn take_spare() -> Vec<u8> {
        INLINE_SPARE.try_with(Cell::take).unwrap_or_default()
    }
}

struct Frame {
    head: Bytes,
    data: Bytes,
    rest: Option<std::vec::IntoIter<Bytes>>,
    _permit: OwnedSemaphorePermit,
}

struct Queue {
    writer: Writer,
    pending: VecDeque<Frame>,
}

impl Queue {
    // A committed prefix stays at the front even if the originating future
    // is cancelled. Only the final fragment releases the frame's credit.
    fn drain(
        &mut self,
        released: &mut Vec<Frame>,
        completed_chunks: &mut Vec<Bytes>,
    ) -> io::Result<bool> {
        if self.pending.is_empty() {
            return Ok(false);
        }
        let mut batch = self.writer.batch()?;
        while released.len() < MAX_BATCH
            && let Some(frame) = self.pending.front_mut()
        {
            let n = batch.write(&frame.head, &frame.data);
            if n < frame.head.len() + frame.data.len() {
                let header = n.min(frame.head.len());
                frame.head.advance(header);
                frame.data.advance(n - header);
                break;
            }
            if let Some(next) = frame.rest.as_mut().and_then(Iterator::next) {
                frame.head = Bytes::new();
                completed_chunks.push(std::mem::replace(&mut frame.data, next));
                continue;
            }
            released.push(self.pending.pop_front().unwrap());
        }
        Ok(batch.publish())
    }
}

struct Link {
    socket: UnixStream,
    queue: Mutex<Queue>,
    credit: Arc<Semaphore>,
    controls: Arc<Semaphore>,
    large: Arc<Semaphore>,
    incoming_large: Arc<Semaphore>,
    retry: Notify,
    progress: Notify,
}

impl Link {
    // Keep the scratch array out of the async send future. Only a blocked
    // descriptor needs an owned header for the local FIFO.
    fn try_frame(
        &self,
        control: Control,
        data: &[u8],
        deadline: Option<Instant>,
    ) -> Result<Option<Bytes>> {
        let Op(item) = &control else {
            let head = ipc::header(&control, data.len())?;
            return Ok((!self.try_send(&head, data, deadline)?).then_some(head));
        };
        // encode checks the header length. Only a descriptor that outgrows
        // the common grant and metadata scratch space needs a second pass.
        let mut scratch = [0; 256];
        match item.encode(data.len(), &mut scratch) {
            Ok(head) => {
                Ok((!self.try_send(head, data, deadline)?).then(|| Bytes::copy_from_slice(head)))
            }
            Err(err) => {
                let len = item.header_len()?;
                if len <= scratch.len() {
                    return Err(err.into());
                }
                let mut bytes = vec![0; len];
                item.encode(data.len(), &mut bytes)?;
                Ok((!self.try_send(&bytes, data, deadline)?).then(|| Bytes::from(bytes)))
            }
        }
    }

    // The socket now carries wakeups and EOF only. One byte can signal
    // both new input and space returned to the reverse lane.
    fn wake(&self) {
        // The cursor is already published. A signal error cannot turn an
        // accepted message into a retryable send failure.
        loop {
            match self.socket.try_write(&[1]) {
                Ok(1) => return,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.retry.notify_one();
                    return;
                }
                _ => return self.close(),
            }
        }
    }

    fn close(&self) {
        self.credit.close();
        self.controls.close();
        self.large.close();
        let _ = net::shutdown(&self.socket, Shutdown::Both);
        self.progress.notify_one();
    }

    async fn progress(&self) -> Result<()> {
        loop {
            self.progress.notified().await;
            if self.credit.is_closed() {
                return Err(ErrorKind::ConnectionClosed.into());
            }
            self.publish(None)?;
            yield_now().await;
        }
    }

    async fn retry_wake(&self) -> Result<()> {
        loop {
            self.retry.notified().await;
            self.socket.writable().await?;
            self.wake();
        }
    }

    // Check under the queue lock, immediately before either form of admission.
    fn check_admission(&self, deadline: Option<Instant>) -> Result<()> {
        if self.credit.is_closed() {
            return Err(ErrorKind::ConnectionClosed.into());
        }
        if deadline.is_some_and(|end| end <= Instant::now()) {
            return Err(ErrorKind::Timeout.into());
        }
        Ok(())
    }

    // No retained frame or permit on the common path. Never bypass an
    // enqueued frame, including a partially published large payload.
    fn try_send(&self, head: &[u8], data: &[u8], deadline: Option<Instant>) -> Result<bool> {
        let mut queue = self.queue.lock().unwrap();
        self.check_admission(deadline)?;
        if !queue.pending.is_empty() {
            return Ok(false);
        }
        let Some(wake) = queue.writer.try_write(head, data)? else {
            return Ok(false);
        };
        drop(queue);
        if wake {
            self.wake();
        }
        Ok(true)
    }

    fn publish(&self, frame: Option<Frame>) -> Result<()> {
        self.publish_by(frame, None)
    }

    fn publish_by(&self, frame: Option<Frame>, deadline: Option<Instant>) -> Result<()> {
        // Releasing permits can run a blocked sender's waker. Release them
        // together after unlocking, even on a failed write.
        let mut released = Vec::new();
        let mut completed_chunks = Vec::new();
        let mut queue = self.queue.lock().unwrap();
        if frame.is_some() {
            self.check_admission(deadline)?;
        }
        if let Some(frame) = frame {
            queue.pending.push_back(frame);
            if queue.pending.len() > 1 {
                return Ok(());
            }
        }
        let wake = queue.drain(&mut released, &mut completed_chunks)?;
        let retry = !queue.pending.is_empty() && !queue.writer.wait_for_space();
        drop(queue);
        if retry {
            // Either we hit the batch limit or space returned before arming.
            self.progress.notify_one();
        }
        if wake {
            self.wake();
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Sender(Arc<Link>);

impl fmt::Debug for Sender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

pub(super) struct Stream {
    link: Arc<Link>,
    reader: Reader,
}

impl Drop for Stream {
    fn drop(&mut self) {
        // Retained senders (e.g. DMA recovery) must not delay EOF.
        self.link.close();
        let _pending = std::mem::take(&mut self.link.queue.lock().unwrap().pending);
    }
}

// Every lane has its own ordered stream and wakeup socket. Keep overflow
// limits per process link, so adding lanes cannot multiply queued bytes.
pub(super) struct Credits {
    data: Arc<Semaphore>,
    controls: Arc<Semaphore>,
    large: Arc<Semaphore>,
    incoming_large: Arc<Semaphore>,
}

impl Default for Credits {
    fn default() -> Self {
        Self {
            data: Arc::new(Semaphore::new(QUEUE_BYTES)),
            controls: Arc::new(Semaphore::new(CONTROL_BYTES)),
            large: Self::body_budget(),
            incoming_large: Self::body_budget(),
        }
    }
}

impl Credits {
    pub(super) fn body_budget() -> Arc<Semaphore> {
        Arc::new(Semaphore::new(
            (MAX_BODY_BYTES / BODY_CHUNK_SIZE as u64) as usize,
        ))
    }

    #[cfg(feature = "rdma")]
    pub(super) fn with_incoming_budget(incoming_large: Arc<Semaphore>) -> Self {
        Self {
            incoming_large,
            ..Self::default()
        }
    }

    pub(super) fn open(
        &self,
        socket: UnixStream,
        (writer, reader): (Writer, Reader),
    ) -> (Sender, Stream) {
        let link = Arc::new(Link {
            socket,
            queue: Mutex::new(Queue {
                writer,
                pending: VecDeque::new(),
            }),
            credit: self.data.clone(),
            controls: self.controls.clone(),
            large: self.large.clone(),
            incoming_large: self.incoming_large.clone(),
            retry: Notify::new(),
            progress: Notify::new(),
        });
        (Sender(link.clone()), Stream { link, reader })
    }
}

#[cfg(feature = "rdma")]
fn body_charge(len: usize) -> Result<u32> {
    if len as u64 > MAX_BODY_BYTES {
        return Err(super::protocol::invalid("IPC body exceeds 4 GiB"));
    }
    Ok(len.div_ceil(BODY_CHUNK_SIZE) as u32)
}

impl Sender {
    pub(super) fn body_budget(&self) -> &Arc<Semaphore> {
        &self.0.large
    }

    // Most submissions publish while their caller is running. Only a blocked
    // ring write needs an owned header, a timer, and another poll.
    pub(super) fn try_encoded(
        &self,
        control: Control,
        body: RingBody,
        deadline: Instant,
    ) -> Result<Option<(Bytes, Bytes)>> {
        match body {
            RingBody::Inline(mut bytes) => {
                if let Some(head) = self.0.try_frame(control, &bytes, Some(deadline))? {
                    return Ok(Some((head, bytes.into())));
                }
                // The ring owns a copy. Queued frames above keep their allocation.
                if (1..=MIN_CREDIT).contains(&bytes.capacity()) {
                    bytes.clear();
                    let _ = INLINE_SPARE.try_with(|slot| slot.set(bytes));
                }
                Ok(None)
            }
            RingBody::Segmented { payload, permit } => {
                self.publish_large(control, payload, permit, Some(deadline))?;
                Ok(None)
            }
        }
    }

    pub(super) async fn finish_queued(
        &self,
        frame: (Bytes, Bytes),
        deadline: Instant,
    ) -> Result<()> {
        let (head, data) = frame;
        let enqueue = self.enqueue(head, data, deadline);
        tokio::time::timeout_at(deadline.into(), enqueue)
            .await
            .map_err(|_| ErrorKind::Timeout)?
    }

    pub(super) async fn send_encoded(
        &self,
        control: Control,
        body: RingBody,
        deadline: Instant,
    ) -> Result<()> {
        if let Some(frame) = self.try_encoded(control, body, deadline)? {
            Box::pin(self.finish_queued(frame, deadline)).await?;
        }
        Ok(())
    }

    pub(super) async fn send(
        &self,
        control: Control,
        data: impl AsRef<[u8]> + Into<Bytes>,
        deadline: Instant,
    ) -> Result<()> {
        if let Some(head) = self.0.try_frame(control, data.as_ref(), Some(deadline))? {
            Box::pin(self.finish_queued((head, data.into()), deadline)).await?;
        }
        Ok(())
    }

    // Network dispatch never waits for a slow SDK. Small queued frames copy
    // their slice to release shared receive storage. Extended frames move
    // owned blocks into the separately bounded FIFO and release each block
    // as the reader drains it.
    #[cfg(feature = "rdma")]
    pub(super) fn send_received(&self, control: Control, data: crate::Payload) -> Result<()> {
        if data.len() > BODY_CHUNK_SIZE {
            let cost = body_charge(data.len())?;
            let permit = self
                .0
                .large
                .clone()
                .try_acquire_many_owned(cost)
                .map_err(|_| ErrorKind::Overloaded)?;
            return self.publish_large(control, data, permit, None);
        }
        // Extended bodies returned above. A short segmented tail can be
        // gathered here to satisfy the inline ring format.
        let joined;
        let data = match data.contiguous() {
            Some(slice) => slice,
            None => {
                joined = data.into_bytes();
                &joined
            }
        };
        if let Some(head) = self.0.try_frame(control, data, None)? {
            let permit = self
                .0
                .credit
                .clone()
                .try_acquire_many_owned((head.len() + data.len()).max(MIN_CREDIT) as u32)
                .map_err(|_| ErrorKind::Overloaded)?;
            self.0.publish(Some(Frame {
                head,
                data: Bytes::copy_from_slice(data),
                rest: None,
                _permit: permit,
            }))?;
        }
        Ok(())
    }

    /// Send available inline replies with one lock and one publication per
    /// batch. On pressure the suffix follows the normal nonblocking path,
    /// including a per-request failure through reserved control credit.
    #[cfg(feature = "rdma")]
    pub(super) fn send_received_batch(&self, frames: &mut Vec<(u64, ReplyHeader, Payload)>) {
        let mut sent = 0;
        while frames.len() - sent > 1 {
            let end = (sent + MAX_BATCH).min(frames.len());
            let mut queue = self.0.queue.lock().unwrap();
            if self.0.credit.is_closed() || !queue.pending.is_empty() {
                break;
            }
            let Ok(mut batch) = queue.writer.batch() else {
                break;
            };
            let mut scratch = [0; ipc::INLINE_DESCRIPTOR];
            for &(id, header, ref payload) in &frames[sent..end] {
                let reply = Descriptor::Reply { id, header };
                let Ok(head) = reply.encode(payload.len(), &mut scratch) else {
                    break;
                };
                let Some(bytes) = payload.contiguous() else {
                    break;
                };
                if !batch.try_write(head, bytes) {
                    break;
                }
                sent += 1;
            }
            let wake = batch.publish();
            drop(queue);
            if wake {
                self.0.wake();
            }
            if sent != end {
                break;
            }
        }
        for (id, header, payload) in frames.drain(..).skip(sent) {
            if let Err(error) = self.send_received(Op(Descriptor::Reply { id, header }), payload) {
                self.notify(Control::Failed { id, error });
            }
        }
    }

    fn publish_large(
        &self,
        control: Control,
        body: Payload,
        permit: OwnedSemaphorePermit,
        by: Option<Instant>,
    ) -> Result<()> {
        debug_assert!(Arc::ptr_eq(permit.semaphore(), self.body_budget()));
        debug_assert_eq!(permit.num_permits(), body.len().div_ceil(BODY_CHUNK_SIZE));
        let op = match control {
            Op(item) => {
                let mut scratch = vec![0; item.header_len()?];
                item.encode(0, &mut scratch)?;
                Bytes::from(scratch)
            }
            other => ipc::header(&other, 0)?,
        };
        let head = ipc::segmented_header(&op, body.len())?;
        let mut segments = body.into_segments().into_iter();
        let first = segments
            .next()
            .expect("large body has at least one segment");
        self.0.publish_by(
            Some(Frame {
                head,
                data: first,
                rest: Some(segments),
                _permit: permit,
            }),
            by,
        )
    }

    async fn enqueue(&self, head: Bytes, data: Bytes, deadline: Instant) -> Result<()> {
        // A minimum charge also caps the number of queued short frames.
        let _permit = self
            .0
            .credit
            .clone()
            .acquire_many_owned((head.len() + data.len()).max(MIN_CREDIT) as u32)
            .await
            .map_err(|_| ErrorKind::ConnectionClosed)?;
        self.0.publish_by(
            Some(Frame {
                head,
                data,
                rest: None,
                _permit,
            }),
            Some(deadline),
        )
    }

    pub(super) fn notify(&self, control: Control) {
        // Cancellation and validation must never wait for space inside Drop
        // or the receive loop.
        let Ok(Some(head)) = self.0.try_frame(control, &[], None) else {
            return;
        };
        let cost = head.len().max(CONTROL_CREDIT) as u32;
        let Ok(_permit) = self.0.controls.clone().try_acquire_many_owned(cost) else {
            // A peer that stops consuming even the control reserve has
            // broken the stream. Never drop a cancellation and continue.
            if !self.0.controls.is_closed() {
                tracing::error!("ruapcd IPC control backlog exhausted");
                self.0.close();
            }
            return;
        };
        if self
            .0
            .publish(Some(Frame {
                head,
                data: Bytes::new(),
                rest: None,
                _permit,
            }))
            .is_err()
        {
            self.0.close();
        }
    }
}

type BodyDecoder = ipc::BodyDecoder<Control, OwnedSemaphorePermit>;

impl Stream {
    pub(super) async fn run(
        self,
        active_poll: bool,
        mut receive: impl FnMut(Control, Payload) -> Result<()>,
    ) -> Result<()> {
        let budget = self.link.incoming_large.clone();
        self.run_decoder(active_poll, move |decoder, buf| {
            Self::decode(decoder, &budget, true, buf, &mut receive)
        })
        .await
    }

    /// Deliver only complete frames, preserving order across control and data.
    /// Drain the reusable vector synchronously. Never wait for a full batch.
    #[cfg(feature = "rdma")]
    pub(super) async fn run_batches(
        self,
        active_poll: bool,
        mut receive: impl FnMut(&mut Vec<(Control, Payload)>) -> Result<()>,
    ) -> Result<()> {
        let mut batch = Vec::new();
        let budget = self.link.incoming_large.clone();
        self.run_decoder(active_poll, move |decoder, buf| {
            let frames = Self::decode(decoder, &budget, false, buf, |control, bytes| {
                if batch.capacity() == 0 {
                    batch.reserve_exact(MAX_BATCH);
                }
                batch.push((control, bytes));
                Ok(())
            })?;
            if frames != 0 {
                receive(&mut batch)?;
                batch.clear();
            }
            Ok(frames)
        })
        .await
    }

    fn decode(
        decoder: &mut BodyDecoder,
        budget: &Arc<Semaphore>,
        receiving_at_sdk: bool,
        buf: &mut BytesMut,
        mut receive: impl FnMut(Control, Payload) -> Result<()>,
    ) -> Result<usize> {
        let mut frames = 0;
        while frames < MAX_BATCH {
            let Some((control, body)) = decoder.next_frame(buf, |op, len| {
                let allowed = match op {
                    Op(Descriptor::Reply { .. }) | Control::Callback { shared: None, .. } => {
                        receiving_at_sdk
                    }
                    Control::Respond { .. } => !receiving_at_sdk,
                    Op(Descriptor::Submit { request, .. })
                    | Control::Call(super::protocol::Call { request, .. }) => {
                        !receiving_at_sdk && request.shared.is_none()
                    }
                    _ => false,
                };
                if !allowed {
                    return Err(ruapc_wire::CodecErrorKind::InvalidFrame.into());
                }
                Ok(budget
                    .clone()
                    .try_acquire_many_owned(len.div_ceil(BODY_CHUNK_SIZE) as u32)
                    .ok())
            })?
            else {
                break;
            };
            match body {
                ipc::Body::Inline(bytes) => receive(control, bytes.into())?,
                ipc::Body::Segmented(chunks, grant) => {
                    receive(
                        control,
                        Payload::from_reserved_segments(chunks, grant, |_| 1),
                    )?;
                }
                ipc::Body::Refused => {
                    let refusal = match control {
                        #[cfg(feature = "rdma")]
                        Op(Descriptor::Submit { request, .. }) => {
                            Control::RejectedSubmission { id: request.id }
                        }
                        #[cfg(feature = "rdma")]
                        Control::Call(call) => Control::RejectedSubmission {
                            id: call.request.id,
                        },
                        Control::Callback { token, .. } | Control::Respond { token, .. } => {
                            Control::CallbackOverloaded { token }
                        }
                        Op(Descriptor::Reply { id, .. }) => Control::Failed {
                            id,
                            error: ErrorKind::Overloaded.into(),
                        },
                        _ => unreachable!("validated extended IPC operation"),
                    };
                    receive(refusal, Payload::empty())?;
                }
            }
            frames += 1;
        }
        Ok(frames)
    }

    async fn run_decoder(
        mut self,
        active_poll: bool,
        decode: impl FnMut(&mut BodyDecoder, &mut BytesMut) -> Result<usize>,
    ) -> Result<()> {
        tokio::select! {
            result = self.link.retry_wake() => result,
            result = self.link.progress() => result,
            result = Self::pump(&self.link, &mut self.reader, active_poll, decode) => result,
        }
    }

    async fn pump(
        link: &Link,
        reader: &mut Reader,
        active_poll: bool,
        mut decode: impl FnMut(&mut BodyDecoder, &mut BytesMut) -> Result<usize>,
    ) -> Result<()> {
        let mut buf = BytesMut::with_capacity(8192);
        let mut poll_until = Instant::now();
        let mut polling = Polling::default();
        let mut buffered = false;
        let mut decoder = BodyDecoder::default();
        let parallel = tokio::runtime::Handle::current().metrics().num_workers() > 1;
        let mut empty_spins = EMPTY_SPINS;
        loop {
            if link.credit.is_closed() {
                return Err(ErrorKind::ConnectionClosed.into());
            }
            match link.socket.try_read(&mut [0; 256]) {
                Ok(0) => return Err(ErrorKind::ConnectionClosed.into()),
                Ok(_) => link.publish(None)?,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }

            // Drain complete frames left by a prior batch before accepting more
            // bytes. A stream of tiny controls must not grow the receive buffer.
            let mut hot = false;
            if !buffered {
                // Each worker may have several lanes. A fragmented frame
                // gets one slot per turn and retains its incomplete prefix.
                let read_limit = decoder.read_limit(buf.len(), SLOT_BYTES);
                let mut read = reader.read(&mut buf, read_limit)?;
                if read.0 == 0 && active_poll && Instant::now() < poll_until {
                    // Recheck a hot lane before yielding it to the scheduler.
                    // Stop at the first publication to preserve the byte limit
                    // and the producer's wakeup for this turn.
                    for _ in 0..empty_spins {
                        std::hint::spin_loop();
                        read = reader.read(&mut buf, read_limit)?;
                        if read.0 != 0 {
                            break;
                        }
                    }
                }
                let (n, wake) = read;
                if wake {
                    link.wake();
                }
                if n != 0 && active_poll {
                    let now = Instant::now();
                    poll_until = polling.after_read(now);
                    hot = poll_until > now;
                }
            }
            let frames = decode(&mut decoder, &mut buf)?;
            if frames != 0 {
                // On a multi-worker runtime, give an isolated frame's successor
                // a longer chance to arrive before yielding this lane.
                empty_spins = if frames == 1 && parallel {
                    4 * EMPTY_SPINS
                } else {
                    EMPTY_SPINS
                };
            }

            // Yield between batches, including on current-thread runtimes.
            // Short bursts can continue without a syscall or a blocking poll.
            buffered = frames == MAX_BATCH;
            let poll = buffered || hot || (active_poll && Instant::now() < poll_until);
            // Include a peer racing our wait in the yield path. Otherwise
            // uninterrupted fragments could starve timers and local sends.
            if poll || !reader.wait_for_data() {
                yield_now().await;
            } else {
                link.socket.readable().await?;
            }
        }
    }
}

// Inspect the published bytes directly so a missing completion cannot hang
// a receiving task. Keep both the stream and its peer socket open.
#[cfg(test)]
pub(super) fn test_sender() -> (Sender, Stream, std::os::unix::net::UnixStream, Reader) {
    use ruapc_bufpool::managed::ring;
    let (local, peer) = std::os::unix::net::UnixStream::pair().unwrap();
    let (rings, reader) = std::thread::scope(|scope| {
        let offer = scope.spawn(|| ring::offer(&local).unwrap());
        let (_, reader) = ring::accept(&peer).unwrap();
        (offer.join().unwrap(), reader)
    });
    super::protocol::configure(&local, None).unwrap();
    let (sender, stream) = Credits::default().open(UnixStream::from_std(local).unwrap(), rings);
    (sender, stream, peer, reader)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        PayloadFormat, ReplyHeader, ReplyKind,
        managed::{
            client::{callback_manager, callback_route},
            protocol::configure,
        },
    };
    use ruapc_bufpool::managed::ring;
    use tokio::{sync::mpsc, time::timeout};

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    fn pair() -> ((Sender, Stream), (Sender, Stream)) {
        let (left, right) = std::os::unix::net::UnixStream::pair().unwrap();
        let server = left.try_clone().unwrap();
        let offer = std::thread::spawn(move || ring::offer(&server).unwrap());
        let client = ring::accept(&right).unwrap();
        let server = offer.join().unwrap();
        configure(&left, None).unwrap();
        configure(&right, None).unwrap();
        let (sender, stream) =
            Credits::default().open(tokio::net::UnixStream::from_std(left).unwrap(), server);
        let (peer, reader) =
            Credits::default().open(tokio::net::UnixStream::from_std(right).unwrap(), client);

        ((sender, stream), (peer, reader))
    }

    #[tokio::test]
    async fn only_a_small_published_frame_returns_spare_storage() {
        let (tx, _stream, _socket, _reader) = test_sender();
        let _ = RingBody::take_spare();
        let reply = Descriptor::Reply {
            id: 1,
            header: ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::Application),
        };
        let publish = |data| {
            tx.try_encoded(Op(reply.clone()), RingBody::Inline(data), deadline())
                .unwrap()
        };
        // A short payload with excess capacity must not grow the spare.
        let mut oversized = Vec::with_capacity(MIN_CREDIT + 1);
        oversized.push(1);
        assert!(publish(oversized).is_none());
        assert_eq!(RingBody::take_spare().capacity(), 0);

        // Fill the remaining ring. The next frame must own its storage until
        // it is enqueued or cancelled, even if a new caller starts encoding.
        let remaining = CAPACITY - 2 * reply.header_len().unwrap() - 1;
        assert!(publish(vec![0; remaining]).is_none());
        let bytes = b"queued".to_vec();
        let ptr = bytes.as_ptr();
        let (_, queued) = publish(bytes).unwrap();
        assert_eq!(queued.as_ptr(), ptr);
        assert_eq!(RingBody::take_spare().capacity(), 0);
        assert_eq!(queued.as_ref(), b"queued");
    }

    #[tokio::test]
    async fn expired_submission_leaves_the_ring_and_fifo_empty() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let budget = tx.body_budget();
        let available = budget.available_permits();
        let large = RingBody::Segmented {
            payload: Bytes::from(vec![0; BODY_CHUNK_SIZE + 1]).into(),
            permit: budget.clone().try_acquire_many_owned(2).unwrap(),
        };
        assert_eq!(budget.available_permits(), available - 2);
        for (id, body) in [RingBody::Inline(b"body".to_vec()), large]
            .into_iter()
            .enumerate()
        {
            let control = Op(Descriptor::Submit {
                template: 1,
                request: ruapc_wire::ipc::Submission {
                    service_level: 0,
                    traffic_class: 0,
                    metadata: Default::default(),
                    id: id as u64 + 1,
                    shared: None,
                    memory: None,
                    connect_by: 0,
                    parent_deadline: None,
                },
            });
            let err = tx
                .send_encoded(control, body, Instant::now())
                .await
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::Timeout);
        }
        assert!(tx.0.queue.lock().unwrap().pending.is_empty());
        assert_eq!(reader.read(&mut BytesMut::new(), CAPACITY).unwrap().0, 0);
        assert_eq!(budget.available_permits(), available);
    }

    #[tokio::test]
    async fn callback_transfers_encoding_credit_to_the_fifo_and_reports_overload() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let manager = callback_manager(tx.clone());
        let budget = tx.body_budget();
        let _other = budget
            .try_acquire_many(budget.available_permits() as u32 - 2)
            .unwrap();
        let header = ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::Application);
        let end = Instant::now() + Duration::from_secs(5);
        let value = "x".repeat(BODY_CHUNK_SIZE);
        manager
            .respond(callback_route(11), header, &value, end)
            .await
            .unwrap();
        assert_eq!(budget.available_permits(), 0);
        let refusal = manager
            .respond(callback_route(12), header, &value, end)
            .await
            .unwrap_err();
        assert_eq!(refusal.kind, ErrorKind::Overloaded);

        let mut decoder = ipc::BodyDecoder::<Control, ()>::default();
        let mut buf = BytesMut::new();
        loop {
            assert_ne!(reader.read(&mut buf, CAPACITY).unwrap().0, 0);
            tx.0.publish(None).unwrap();
            if let Some((control, ipc::Body::Segmented(parts, ()))) =
                decoder.next_frame(&mut buf, |_, _| Ok(Some(()))).unwrap()
            {
                assert!(matches!(control, Control::Respond { token: 11, .. }));
                assert_eq!(parts.len(), 2);
                assert_eq!(parts.iter().map(Bytes::len).sum::<usize>(), value.len() + 5);
                break;
            }
        }
        assert_eq!(budget.available_permits(), 2);
        reader.read(&mut buf, CAPACITY).unwrap();
        let (refusal, _) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
        assert!(matches!(refusal, Control::CallbackOverloaded { token: 12 }));
    }

    #[tokio::test]
    async fn callback_reply_checks_expiry_before_and_after_encoding() {
        struct Slow(Option<Instant>);
        impl serde::Serialize for Slow {
            fn serialize<S: serde::Serializer>(
                &self,
                s: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                let end = self.0.expect("expired callback must skip serialization");
                std::thread::sleep(end.saturating_duration_since(Instant::now()));
                s.serialize_unit()
            }
        }

        let (tx, _stream, _socket, mut reader) = test_sender();
        let manager = callback_manager(tx.clone());
        let header = ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application);
        for delay in [Duration::ZERO, Duration::from_millis(10)] {
            let end = Instant::now() + delay;
            let response = Slow((!delay.is_zero()).then_some(end));
            let err = manager
                .respond(callback_route(1), header, &response, end)
                .await
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::Timeout);
        }
        assert_eq!(reader.read(&mut BytesMut::new(), CAPACITY).unwrap().0, 0);
    }

    #[tokio::test]
    async fn callback_reply_timeout_only_cancels_uncommitted_frames() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let manager = callback_manager(tx.clone());
        let header = ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::Application);
        // Leave room for only the first eight bytes of the callback reply.
        tx.send(
            Op(Descriptor::Reply { id: 1, header }),
            Bytes::from(vec![0; CAPACITY - 24]),
            deadline(),
        )
        .await
        .unwrap();
        let end = Instant::now() + Duration::from_millis(100);
        manager
            .respond(callback_route(2), header, &42, end)
            .await
            .unwrap();
        let credit = &tx.0.credit;
        let held = credit
            .try_acquire_many(credit.available_permits() as u32)
            .unwrap();
        // One sender must wake on expiry alone. The other sees both credit
        // and expiry on the same poll and must still refuse admission.
        let mut racing = std::pin::pin!(manager.respond(callback_route(3), header, &43, end));
        assert!(futures_util::poll!(&mut racing).is_pending());
        let err = timeout(
            Duration::from_secs(3),
            manager.respond(callback_route(4), header, &44, end),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Timeout);
        drop(held);
        assert_eq!(racing.await.unwrap_err().kind, ErrorKind::Timeout);

        let mut buf = BytesMut::new();
        assert_eq!(reader.read(&mut buf, CAPACITY).unwrap().0, CAPACITY);
        ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
        assert_eq!(buf.len(), 8);
        tx.0.publish(None).unwrap();
        reader.read(&mut buf, CAPACITY).unwrap();
        let (control, payload) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
        assert!(
            matches!(control, Control::Respond { token: 2, header: actual } if actual == header)
        );
        assert_eq!(payload.as_ref(), &[42]);
        assert!(buf.is_empty());
        assert_eq!(credit.available_permits(), QUEUE_BYTES);
    }

    #[test]
    fn polling_reopens_for_bursts_and_shrinks_after_idle() {
        let mut polling = Polling::default();
        let mut now = Instant::now();
        assert_eq!(polling.after_read(now), now);
        for i in 1..=8 {
            now += Duration::from_micros(150);
            let expected = if i == 1 || i == 8 {
                now + POLL_WINDOW
            } else {
                now
            };
            assert_eq!(polling.after_read(now), expected);
        }
        for _ in 0..3 {
            now += Duration::from_micros(100);
            assert_eq!(polling.after_read(now), now + POLL_WINDOW);
        }
        now += IDLE_GAP + Duration::from_micros(1);
        assert_eq!(polling.after_read(now), now);
    }

    #[test]
    fn lanes_share_one_descriptor_budget() {
        for lanes in [1, 4, 12, ring::MAX_LANES] {
            let (left, right) = std::os::unix::net::UnixStream::pair().unwrap();
            let offer = std::thread::spawn(move || ring::offer_lanes(&left, lanes).unwrap());
            let pairs = ring::accept_lanes(&right).unwrap();
            let capacity: usize = pairs.iter().map(|(writer, _)| writer.capacity()).sum();
            assert!(capacity >= MAX_CALLS * ipc::INLINE_DESCRIPTOR);
            assert!(capacity < 2 * CAPACITY);
            offer.join().unwrap();
        }
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn queued_network_frames_release_their_owner_and_never_wait_for_credit() {
        let ((tx, _stream), (_peer, _reader)) = pair();
        let reply = || {
            Op(Descriptor::Reply {
                id: 42,
                header: ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
            })
        };
        // Fill the ring and leave the reader idle.
        tx.send_received(reply(), Bytes::from(vec![1; CAPACITY - 16]).into())
            .unwrap();
        let memory = Arc::<[u8]>::from(vec![2; 64 * 1024]);
        let frame = || Bytes::from_owner(memory.clone()).slice(15..30).into();
        tx.send_received(reply(), frame()).unwrap();
        assert_eq!(Arc::strong_count(&memory), 1);
        let available = tx.0.credit.available_permits();
        let _other =
            tx.0.credit
                .clone()
                .try_acquire_many_owned(available as u32)
                .unwrap();
        assert_eq!(
            tx.send_received(reply(), frame()).unwrap_err().kind,
            ErrorKind::Overloaded
        );
        assert_eq!(Arc::strong_count(&memory), 1);
        let queue = tx.0.queue.lock().unwrap();
        assert_eq!(queue.pending.len(), 1);
        assert_eq!(&queue.pending[0].data[..], &[2; 15]);
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn large_replies_release_owners_and_refuse_over_budget_without_losing_the_lane() {
        let ((tx, stream), (_, reader)) = pair();
        let outgoing = tx.0.large.clone();
        let incoming = reader.link.incoming_large.clone();
        let initial = incoming.available_permits();
        let block = Arc::<[u8]>::from(vec![0x5a; BODY_CHUNK_SIZE]);
        let send = |id| {
            let body = Payload::from_segments(vec![
                Bytes::from_owner(block.clone()),
                Bytes::from_static(b"tail"),
            ]);
            let header = ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application);
            tx.send_received(Op(Descriptor::Reply { id, header }), body)
                .unwrap();
        };
        let refused = incoming
            .clone()
            .try_acquire_many_owned(initial as u32)
            .unwrap();
        send(1);
        assert_eq!(outgoing.available_permits(), initial - 2);
        assert_eq!(Arc::strong_count(&block), 2);
        let (deliver, mut received) = mpsc::unbounded_channel();
        let writer = tokio::spawn(stream.run(false, |_, _| unreachable!()));
        let reader = tokio::spawn(reader.run(false, move |ctrl, body| {
            deliver.send((ctrl, body)).unwrap();
            Ok(())
        }));
        timeout(Duration::from_secs(10), async {
            let (ctrl, body) = received.recv().await.unwrap();
            assert!(matches!(ctrl, Control::Failed { id: 1, error } if error.kind == ErrorKind::Overloaded));
            assert!(body.is_empty());
            drop(refused);
            send(2);
            let (ctrl, body) = received.recv().await.unwrap();
            assert!(matches!(ctrl, Op(Descriptor::Reply {id: 2, ..})));
            assert_eq!(Arc::strong_count(&block), 1);
            assert_eq!(outgoing.available_permits(), initial);
            assert_eq!(incoming.available_permits(), initial - 2);
            let chunks = body.into_segments();
            assert_eq!(chunks[0].as_ref(), block.as_ref());
            let last = chunks[1].clone();
            drop(chunks);
            assert_eq!(incoming.available_permits(), initial - 1);
            assert_eq!(last.as_ref(), b"tail");
            drop(last);
            assert_eq!(incoming.available_permits(), initial);
        }).await.unwrap();
        writer.abort();
        reader.abort();
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn inline_batch_can_span_multiple_publications_with_a_single_tail() {
        let ((tx, _stream), (_peer, mut reader)) = pair();
        assert!(reader.reader.wait_for_data());
        let count = 2 * MAX_BATCH + 1;
        let mut frames = (0..count as u64)
            .map(|id| {
                (
                    id,
                    ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                    Payload::empty(),
                )
            })
            .collect();
        tx.send_received_batch(&mut frames);
        assert!(frames.is_empty());
        assert!(frames.capacity() >= count);
        let mut buf = BytesMut::new();
        assert_eq!(
            reader.reader.read(&mut buf, CAPACITY).unwrap().0,
            16 * count
        );
        for expected in 0..count as u64 {
            let (control, payload) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
            assert!(matches!(control, Op(Descriptor::Reply { id, .. }) if id == expected));
            assert!(payload.is_empty());
        }
        assert!(buf.is_empty());
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn inline_batch_under_pressure_never_holds_network_bytes_or_retries_the_prefix() {
        let ((tx, _stream), (_peer, mut reader)) = pair();
        let memory = Arc::<[u8]>::from(vec![7; 64 * 1024]);
        let mut frames = (1..=3)
            .map(|id| {
                (
                    id,
                    ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                    Bytes::from_owner(memory.clone()).slice(..16).into(),
                )
            })
            .collect::<Vec<_>>();
        // Only one frame fits. The second uses the final regular credit and
        // the third needs a failure notification through control credit.
        tx.send_received(
            Op(Descriptor::Reply {
                id: 0,
                header: ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
            }),
            Bytes::from(vec![0; CAPACITY - 48]).into(),
        )
        .unwrap();
        let _held =
            tx.0.credit
                .clone()
                .try_acquire_many_owned((QUEUE_BYTES - MIN_CREDIT) as u32)
                .unwrap();
        tx.send_received_batch(&mut frames);
        assert!(frames.is_empty());
        assert_eq!(Arc::strong_count(&memory), 1);
        let mut buf = BytesMut::new();
        assert_eq!(
            reader.reader.read(&mut buf, CAPACITY).unwrap(),
            (CAPACITY, true)
        );
        tx.0.publish(None).unwrap();
        reader.reader.read(&mut buf, CAPACITY).unwrap();
        for expected in 0..3 {
            let (control, data) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
            assert!(matches!(control, Op(Descriptor::Reply { id, .. }) if id == expected));
            if expected != 0 {
                assert_eq!(data.as_ref(), &[7; 16]);
            }
        }
        let (control, data) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
        assert!(
            matches!(control, Control::Failed { id: 3, error } if error.kind == ErrorKind::Overloaded)
        );
        assert!(buf.is_empty() && data.is_empty());
    }

    #[tokio::test]
    async fn extended_header_keeps_qos_and_invalid_submissions_publish_nothing() {
        let (tx, _stream, _socket, mut reader) = test_sender();
        let mut metadata = crate::Metadata::new();
        metadata.insert("trace", [42; 512]).unwrap();
        let submit = |service_level| Descriptor::Submit {
            template: 255,
            request: ruapc_wire::ipc::Submission {
                id: 41,
                service_level,
                traffic_class: 104,
                metadata: metadata.clone(),
                memory: None,
                connect_by: 3,
                parent_deadline: None,
                shared: None,
            },
        };
        let body = Bytes::from_static(b"abc");
        let err = tx
            .send(Op(submit(16)), body.clone(), deadline())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidArgument);
        let valid = submit(3);
        let len = valid.header_len().unwrap();
        assert!(len > 256);
        tx.send(Op(valid.clone()), body.clone(), deadline())
            .await
            .unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(reader.read(&mut buf, CAPACITY).unwrap().0, len + body.len());
        let (control, data) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
        assert!(matches!(control, Op(actual) if actual == valid));
        assert_eq!(data, body);
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn direct_submissions_and_shared_completions_use_fixed_descriptors() {
        let ((tx, _stream), (_peer, mut reader)) = pair();
        let request = Descriptor::Submit {
            template: 2,
            request: ruapc_wire::ipc::Submission {
                service_level: 0,
                traffic_class: 0,
                metadata: Default::default(),
                memory: None,
                id: 41,
                connect_by: 3,
                parent_deadline: None,
                shared: None,
            },
        };
        let response = Descriptor::RxReply {
            id: 41,
            header: ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::Application),
            generation: 8,
            slot: 1,
            len: 8192,
        };
        let expected = [request.clone(), response.clone()];
        let body = Bytes::from_static(b"abc");
        tx.send(Op(request), body.clone(), deadline())
            .await
            .unwrap();
        tx.send(Op(response), Bytes::new(), deadline())
            .await
            .unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(
            reader.reader.read(&mut buf, CAPACITY).unwrap().0,
            32 + 3 + 32
        );
        for (header, payload) in expected.into_iter().zip([body, Bytes::new()]) {
            let (control, data) = ipc::decode_frame::<Control>(&mut buf).unwrap().unwrap();
            assert!(matches!(control, Op(actual) if actual == header));
            assert_eq!(data, payload);
        }
        assert!(buf.is_empty());
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn batched_submissions_keep_order_and_dispatch_the_last_frame_immediately() {
        let ((sender, _stream), (_peer, reader)) = pair();
        for id in 0..=MAX_BATCH as u64 {
            sender.notify(Op(Descriptor::Cancel { id }));
        }
        let (done, mut observed) = mpsc::channel(3);
        let task = tokio::spawn(reader.run_batches(true, move |batch| {
            let address = batch.as_ptr() as usize;
            let mut ids = Vec::new();
            for (control, body) in batch.drain(..) {
                let Op(Descriptor::Cancel { id }) = control else {
                    panic!()
                };
                assert!(body.is_empty());
                ids.push(id);
            }
            done.try_send((address, ids)).unwrap();
            Ok(())
        }));
        timeout(Duration::from_secs(2), async {
            let (address, first) = observed.recv().await.unwrap();
            assert_eq!(first, (0..MAX_BATCH as u64).collect::<Vec<_>>());
            assert_eq!(
                observed.recv().await,
                Some((address, vec![MAX_BATCH as u64]))
            );
            sender.notify(Op(Descriptor::Cancel { id: 9000 }));
            assert_eq!(observed.recv().await, Some((address, vec![9000])));
        })
        .await
        .unwrap();
        task.abort();
    }

    #[tokio::test]
    async fn cancellation_and_probes_follow_the_complete_frame_under_backpressure() {
        let ((sender, stream), (peer, reader)) = pair();
        let (observed, mut rx) = mpsc::channel(3);
        let writer = tokio::spawn(stream.run(false, |_, _| unreachable!()));
        let body = Bytes::from(vec![0x5a; CAPACITY + 1]);
        sender
            .send(
                Op(Descriptor::Reply {
                    id: 17,
                    header: ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                }),
                body.clone(),
                deadline(),
            )
            .await
            .unwrap();

        // Simulate exhaustion of all remaining payload credit.
        let credit = sender.0.credit.clone();
        let _held = credit
            .clone()
            .try_acquire_many_owned(credit.available_permits() as u32)
            .unwrap();
        sender.notify(Op(Descriptor::Cancel { id: 18 }));
        sender.notify(Op(Descriptor::Confirm {
            token: 19,
            ok: false,
        }));
        let receive = tokio::spawn(reader.run(false, move |control, bytes| {
            let id = match control {
                Op(Descriptor::Reply { id, .. }) | Op(Descriptor::Cancel { id }) => id,
                Op(Descriptor::Confirm { token, ok: false }) => token,
                _ => panic!("unexpected control"),
            };
            observed.try_send((id, Bytes::from(bytes))).unwrap();
            Ok(())
        }));
        tokio::time::timeout(Duration::from_secs(5), async {
            assert_eq!(rx.recv().await, Some((17, body)));
            assert_eq!(rx.recv().await, Some((18, Bytes::new())));
            assert_eq!(rx.recv().await, Some((19, Bytes::new())));
        })
        .await
        .unwrap();

        writer.abort();
        let _ = writer.await;
        // Retain both senders. Stream shutdown alone must signal EOF.
        let err = timeout(Duration::from_secs(2), receive)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::ConnectionClosed);
        for tx in [sender, peer] {
            assert!(
                tx.send(Op(Descriptor::Cancel { id: 0 }), Bytes::new(), deadline())
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn saturated_duplex_streams_yield_and_drain_multiple_batches() {
        let ((a, left), (b, right)) = pair();
        const CALLS: usize = MAX_BATCH * 8;
        for tx in [&a, &b] {
            for id in 0..CALLS {
                let len = if id.is_multiple_of(256) {
                    CAPACITY * 2 - 3
                } else {
                    17
                };
                let data = Bytes::from(vec![id as u8; len]);
                tx.send(
                    Op(Descriptor::Reply {
                        id: id as u64,
                        header: ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
                    }),
                    data,
                    deadline(),
                )
                .await
                .unwrap();
            }
        }
        let run = |stream: Stream, poll| {
            let (done, rx) = tokio::sync::oneshot::channel();
            let mut done = Some(done);
            let mut next = 0;
            let task = tokio::spawn(stream.run(poll, move |control, data| {
                let Op(Descriptor::Reply { id, .. }) = control else {
                    panic!()
                };
                assert_eq!(id, next);
                assert_eq!(
                    data.len(),
                    if id.is_multiple_of(256) {
                        CAPACITY * 2 - 3
                    } else {
                        17
                    }
                );
                assert!(data.segments().flatten().all(|&b| b == id as u8));
                next += 1;
                if next == CALLS as u64 {
                    done.take().unwrap().send(()).unwrap();
                }
                Ok(())
            }));
            (task, rx)
        };
        let (left, received_left) = run(left, false);
        let (right, received_right) = run(right, true);
        timeout(Duration::from_secs(10), async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            received_left.await.unwrap();
            received_right.await.unwrap();
        })
        .await
        .unwrap();
        for tx in [a, b] {
            assert_eq!(tx.0.credit.available_permits(), QUEUE_BYTES);
        }
        left.abort();
        right.abort();
    }

    #[tokio::test]
    async fn control_reserve_exhaustion_closes_the_link() {
        let ((tx, stream), (_peer, _reader)) = pair();
        tx.send(
            Op(Descriptor::Reply {
                id: 1,
                header: ReplyHeader::new(PayloadFormat::Json, ReplyKind::Application),
            }),
            Bytes::from(vec![0; CAPACITY + 1]),
            deadline(),
        )
        .await
        .unwrap();
        let _held =
            tx.0.controls
                .clone()
                .try_acquire_many_owned(CONTROL_BYTES as u32)
                .unwrap();
        tx.notify(Op(Descriptor::Cancel { id: 2 }));
        assert!(tx.0.credit.is_closed());
        let err = stream.run(false, |_, _| unreachable!()).await.unwrap_err();
        assert_eq!(err.kind, ErrorKind::ConnectionClosed);
    }
}
