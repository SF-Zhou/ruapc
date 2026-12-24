//! Daemon-owned reply storage. One sparse file per SDK, registered only as
//! demand arrives. Allocation and registration never require a client RPC.
//! A slot is zero when free, a nonzero even generation when offered and
//! that generation plus TAKEN while the SDK holds a read-only view.

use std::{
    io::{Error, Read, Result, Write},
    os::unix::net::UnixStream,
    slice,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use rustix::{
    fs::{self, SealFlags},
    mm::{self, MprotectFlags},
};

use super::{
    ArenaBudget, ArenaOptions, Mapping,
    grant::{STRIDE, check_initial_slots, rx_slot},
    invalid,
    ipc::{recv_fd, send_fd},
};
use crate::{
    AlignedMemory, Buffer, BufferPool, BufferPoolBuilder, MemoryRegistrar, aligned::ALIGN,
    buddy::SIZE_64MIB,
};

const RX: u8 = 9;
const TAKEN: u64 = 1;
// Allow 2 MiB alignment even if every root is just 1 MiB. This sealed
// file size also distinguishes RX from writable application or TX arenas.
pub(super) const MAPPING_SIZE: usize = 2 * SIZE_64MIB;

/// Private allocation authority for one SDK. No buffer can be imported,
/// exported as a WriteGrant or allocated from this allocator after shutdown.
#[derive(Debug)]
pub struct Pool {
    buffers: Arc<BufferPool>,
    map: Arc<AlignedMemory>,
    budget: Arc<ArenaBudget>,
    // Serialize registration and retirement, never the publication path.
    frontier: Mutex<usize>,
    // Each entry retains a distinct allocation. Only the state at its
    // original offset can authorize reuse, independent of IPC ring progress.
    pending: Mutex<Vec<(u32, Buffer)>>,
}

impl Pool {
    /// Blocking daemon side of the handshake. Pass the registrars in the
    /// same order as the daemon's transport pool. Enforces both budgets,
    /// up to 64 MiB of registered data per reader.
    pub fn offer(
        socket: &UnixStream,
        registrars: Vec<Arc<dyn MemoryRegistrar>>,
        limit: usize,
        budget: Arc<ArenaBudget>,
    ) -> Result<Arc<Self>> {
        Self::offer_with_options(socket, registrars, limit, budget, ArenaOptions::default())
    }

    /// Like [Self::offer], with the daemon's local mapping policy.
    pub fn offer_with_options(
        mut socket: &UnixStream,
        registrars: Vec<Arc<dyn MemoryRegistrar>>,
        limit: usize,
        budget: Arc<ArenaBudget>,
        options: ArenaOptions,
    ) -> Result<Arc<Self>> {
        let (fd, memory) = Mapping::create(0, MAPPING_SIZE)?;
        send_fd(socket, RX, &fd)?;
        let mut ack = [0];
        socket.read_exact(&mut ack)?;
        if ack != [RX]
            || !fs::fcntl_get_seals(&fd)?.contains(SealFlags::FUTURE_WRITE | SealFlags::SEAL)
        {
            return Err(invalid("unsealed RX mapping"));
        }
        check_initial_slots(&memory)?;
        socket.write_all(&[RX])?;
        Ok(Arc::new(Self {
            buffers: BufferPoolBuilder::new(registrars)
                .max_memory(limit.min(SIZE_64MIB))
                .transparent_huge_pages(options.transparent_huge_pages)
                .thread_cache(false)
                .slab_empty_watermark(0)
                .build(),
            map: Arc::new(memory),
            budget,
            frontier: Mutex::new(0),
            pending: Mutex::new(Vec::new()),
        }))
    }

    /// Current installed registration capacity, counted once per root.
    pub fn allocated_memory(&self) -> usize {
        self.buffers.allocated_memory()
    }

    fn reap(&self) {
        self.pending
            .lock()
            .unwrap()
            .retain(|(offset, _)| rx_slot(&self.map, *offset).0.load(Ordering::Acquire) != 0);
    }

    /// Uses only existing registrations. No socket I/O or growth.
    pub fn try_allocate(&self, len: usize) -> Option<Buffer> {
        let mut buffer = self.buffers.rx_available(len).or_else(|| {
            self.reap();
            self.buffers.rx_available(len)
        })?;
        buffer.set_len(len);
        Some(buffer)
    }

    /// Like [Self::try_allocate], allowing synchronous registration on a
    /// miss. Run on a blocking thread. Dropping an unpublished buffer returns
    /// it to this pool normally, including after a cancelled READ settles.
    pub fn allocate(&self, len: usize) -> Result<Buffer> {
        if let Some(buffer) = self.try_allocate(len) {
            return Ok(buffer);
        }
        let mut frontier = self.frontier.lock().unwrap();
        if let Some(buffer) = self.try_allocate(len) {
            return Ok(buffer);
        }
        let start = frontier.next_multiple_of(ALIGN);
        let mut end = start;
        let mut buffer = self.buffers.grow_rx(len, |sizes| {
            let hold = self.budget.reserve(sizes, MAPPING_SIZE - start)?;
            end += hold.size;
            // SAFETY: windows are disjoint bump allocations under frontier.
            // It resets only after exclusive retirement of all roots. All
            // SDK accesses require successful publication and acquisition.
            Ok(unsafe { Mapping::window(self.map.clone(), start, hold) })
        })?;
        *frontier = end;
        buffer.set_len(len);
        Ok(buffer)
    }

    /// Deregister all roots only if every allocation is back, including
    /// every outstanding DMA hold and every reader. May block.
    pub fn release_idle(&self) -> bool {
        let mut frontier = self.frontier.lock().unwrap();
        self.reap();
        if !self.buffers.retire_rx() {
            return false;
        }
        *frontier = 0;
        true
    }

    /// Transfer a buffer returned by this pool into a single publication.
    /// A DMA plan must have returned the owned buffer before this is possible.
    pub fn publish(&self, buffer: Buffer) -> Result<Publication> {
        static NEXT: AtomicU64 = AtomicU64::new(2);
        if buffer.is_empty() || !buffer.belongs_to(&self.buffers) {
            return Err(invalid("expected a nonempty buffer from this RX pool"));
        }
        let generation = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(2))
            .map_err(|_| Error::other("RX generations exhausted"))?;
        // The private pool installs only aligned windows in this mapping.
        let offset = (buffer.as_ptr().addr() - self.map.as_ptr().addr()) as u32;
        let len = buffer.len() as u32;
        let (state, size) = rx_slot(&self.map, offset);
        let mut pending = self.pending.lock().unwrap();
        debug_assert_eq!(state.load(Ordering::Relaxed), 0);
        pending.push((offset, buffer));
        size.store(len, Ordering::Relaxed);
        state.store(generation, Ordering::Release);
        Ok(Publication {
            map: self.map.clone(),
            generation,
            offset,
            len,
        })
    }
}

/// Dropping before committing revokes an unclaimed descriptor. A reader
/// that already acquired it owns the bytes until the last clone is gone.
#[must_use]
#[derive(Debug)]
pub struct Publication {
    map: Arc<AlignedMemory>,
    generation: u64,
    offset: u32,
    len: u32,
}

impl Publication {
    /// The generation, byte offset and logical length for [Reader::take].
    pub fn descriptor(&self) -> (u64, u32, u32) {
        (self.generation, self.offset, self.len)
    }

    /// The delivery queue accepted the descriptor. The peer must consume
    /// it even for a cancelled RPC, or abandon the whole link.
    pub fn commit(mut self) {
        self.generation = 0;
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        if self.generation != 0 {
            let state = rx_slot(&self.map, self.offset).0;
            let _ =
                state.compare_exchange(self.generation, 0, Ordering::Release, Ordering::Relaxed);
        }
    }
}

/// SDK endpoint. Clones share the same one-shot acquisition authority.
#[derive(Clone, Debug)]
pub struct Reader(Arc<AlignedMemory>);

impl Reader {
    /// Blocking peer of [Pool::offer]. Only the slot sidecar is writable.
    pub fn accept(socket: &UnixStream) -> Result<Self> {
        Self::accept_with_options(socket, ArenaOptions::default())
    }

    /// Like [Self::accept], with the SDK's local mapping policy.
    pub fn accept_with_options(mut socket: &UnixStream, options: ArenaOptions) -> Result<Self> {
        let fd = recv_fd(socket, RX)?;
        let memory = Mapping::receive(0, fd, &[MAPPING_SIZE])?;
        // This read-only view can span any published window. Advising it
        // does not populate the sparse file.
        options.advise(&memory);
        // SAFETY: this is the fresh aligned data prefix, with no outstanding
        // references. The slot sidecar begins on the following page.
        unsafe {
            mm::mprotect(
                memory.as_mut_ptr().cast(),
                MAPPING_SIZE,
                MprotectFlags::READ,
            )?;
        }
        check_initial_slots(&memory)?;
        socket.write_all(&[RX])?;
        let mut ready = [0];
        socket.read_exact(&mut ready)?;
        if ready != [RX] {
            return Err(invalid("missing RX mapping confirmation"));
        }
        Ok(Self(Arc::new(memory)))
    }

    /// Acquire a descriptor exactly once before matching the completion to
    /// a caller. Drop the bytes even on a stale ticket. Slices and clones
    /// hold the allocation and mapping until the last reference disappears.
    pub fn take(&self, generation: u64, offset: u32, len: u32) -> Result<Bytes> {
        if generation == 0
            || generation & TAKEN != 0
            || len == 0
            || !(offset as usize).is_multiple_of(STRIDE)
            || u64::from(offset) + u64::from(len) > MAPPING_SIZE as u64
        {
            return Err(invalid("invalid RX descriptor"));
        }
        let (state, size) = rx_slot(&self.0, offset);
        if state.load(Ordering::Acquire) != generation
            || size.load(Ordering::Relaxed) != len
            || state
                .compare_exchange(
                    generation,
                    generation | TAKEN,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                )
                .is_err()
        {
            return Err(invalid("stale or mismatched RX publication"));
        }
        Ok(Bytes::from_owner(View {
            map: self.0.clone(),
            offset,
            len,
        }))
    }
}

struct View {
    map: Arc<AlignedMemory>,
    offset: u32,
    len: u32,
}

impl AsRef<[u8]> for View {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: the acquired generation authorizes this exact range. The
        // daemon cannot reuse it while TAKEN, and this mapping survives
        // daemon disconnect even if the registrations are already gone.
        unsafe {
            slice::from_raw_parts(
                self.map.as_ptr().add(self.offset as usize),
                self.len as usize,
            )
        }
    }
}

impl Drop for View {
    fn drop(&mut self) {
        rx_slot(&self.map, self.offset)
            .0
            .store(0, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Barrier, atomic::AtomicBool},
        thread,
    };

    use super::*;
    use crate::{
        MemoryKey, Registration,
        buddy::{SIZE_1MIB, SIZE_4MIB},
        managed::WriteGrant,
    };

    #[derive(Debug)]
    struct Key(u32);

    impl Registration for Key {
        fn memory_key(&self) -> MemoryKey {
            MemoryKey {
                lkey: self.0,
                rkey: self.0 + 1,
            }
        }
    }

    #[derive(Debug)]
    struct Device(u32, AtomicBool);

    // SAFETY: this test registrar checks only immutable metadata, and it
    // neither accesses nor retains any of the registered bytes.
    unsafe impl MemoryRegistrar for Device {
        fn register(&self, memory: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
            assert!(memory.as_ptr().addr().is_multiple_of(ALIGN));
            if self.1.swap(false, Ordering::Relaxed) {
                return Err(Error::other("registration failed"));
            }
            Ok(Box::new(Key(self.0)))
        }
    }

    fn pair(limit: usize, budget: &Arc<ArenaBudget>, fail: bool) -> (Arc<Pool>, Reader) {
        let (socket, peer) = UnixStream::pair().unwrap();
        thread::scope(|scope| {
            let reader = scope.spawn(|| Reader::accept(&peer).unwrap());
            let pool = Pool::offer(
                &socket,
                vec![
                    Arc::new(Device(3, false.into())),
                    Arc::new(Device(5, fail.into())),
                ],
                limit,
                budget.clone(),
            )
            .unwrap();
            (pool, reader.join().unwrap())
        })
    }

    #[test]
    fn shared_thp_keeps_rx_registration_lazy_and_replies_readable() {
        let off = ArenaOptions::default();
        let on = ArenaOptions {
            transparent_huge_pages: true,
        };
        for (daemon, sdk) in [(on, off), (off, on)] {
            let (socket, peer) = UnixStream::pair().unwrap();
            let budget = ArenaBudget::new(SIZE_4MIB);
            let reader = thread::spawn(move || Reader::accept_with_options(&peer, sdk).unwrap());
            let pool = Pool::offer_with_options(
                &socket,
                vec![Arc::new(Device(3, false.into()))],
                SIZE_4MIB,
                budget.clone(),
                daemon,
            )
            .unwrap();
            let reader = reader.join().unwrap();
            assert_eq!(budget.allocated_memory(), 0);
            let mut reply = pool.allocate(SIZE_4MIB).unwrap();
            assert_eq!(budget.allocated_memory(), SIZE_4MIB);
            reply[SIZE_4MIB - 1] = 42;
            let published = pool.publish(reply).unwrap();
            let (generation, offset, len) = published.descriptor();
            published.commit();
            let bytes = reader.take(generation, offset, len).unwrap();
            assert_eq!(bytes[SIZE_4MIB - 1], 42);
            assert!(!pool.release_idle());
            drop(bytes);
            assert!(pool.release_idle());
            assert_eq!(budget.allocated_memory(), 0);
        }
    }

    #[test]
    fn registration_follows_the_last_dma_buffer_even_after_disconnect() {
        let budget = ArenaBudget::new(SIZE_4MIB);
        let (pool, reader) = pair(2 * SIZE_1MIB, &budget, true);
        assert_eq!(budget.allocated_memory(), 0);
        assert!(pool.try_allocate(1).is_none());
        assert!(pool.allocate(1).is_err());
        assert_eq!(budget.allocated_memory(), 0);
        let one = pool.allocate(SIZE_1MIB).unwrap();
        let two = pool.allocate(SIZE_1MIB).unwrap();
        assert_eq!(pool.allocated_memory(), 2 * SIZE_1MIB);
        assert!(pool.allocate(1).is_err());
        assert_eq!(one.memory_key(0).unwrap().lkey, 3);
        assert_eq!(two.memory_key(1).unwrap().lkey, 5);
        assert_ne!(one.as_ptr(), two.as_ptr());
        drop((one, reader));
        assert!(!pool.release_idle());
        drop(pool);
        assert_eq!(budget.allocated_memory(), 2 * SIZE_1MIB);
        assert_eq!(two.memory_key(1).unwrap().lkey, 5);
        drop(two);
        assert_eq!(budget.allocated_memory(), 0);
    }

    #[test]
    fn only_exact_replies_from_the_same_pool_are_publishable_once() {
        let budget = ArenaBudget::new(SIZE_4MIB);
        let (pool, reader) = pair(SIZE_1MIB, &budget, false);
        let (other, foreign) = pair(SIZE_1MIB, &budget, false);
        let mut buffer = pool.allocate(31).unwrap();
        assert_eq!(buffer.len(), 31);
        assert!(buffer.managed_region().is_err());
        assert!(buffer.trim_imported_prefix(1).is_err());
        let (_, mut rejected) = WriteGrant::new(vec![buffer.take()]).unwrap_err();
        assert!(pool.publish(buffer).is_err());
        assert!(other.publish(rejected.pop().unwrap()).is_err());
        assert!(pool.allocate(0).is_err());
        let mut data = pool.try_allocate(31).unwrap();
        data.fill(7);
        let publication = pool.publish(data).unwrap();
        let (id, offset, len) = publication.descriptor();
        assert!(foreign.take(id, offset, len).is_err());
        for (wrong, at, size) in [
            (0, offset, len),
            (id | TAKEN, offset, len),
            (id + 2, offset, len),
            (id, offset + 1, len),
            (id, offset + STRIDE as u32, len),
            (id, offset, 0),
            (id, offset, len + 1),
            (id, 0, u32::MAX),
            (id, u32::MAX, 4),
        ] {
            assert!(reader.take(wrong, at, size).is_err());
        }
        publication.commit();
        assert!(!pool.release_idle());
        let bytes = reader.take(id, offset, len).unwrap();
        assert_eq!(bytes.as_ref(), &[7; 31]);
        assert!(reader.clone().take(id, offset, len).is_err());
        let slice = bytes.slice(2..);
        drop(bytes);
        assert!(!pool.release_idle());
        assert!(pool.try_allocate(SIZE_1MIB).is_none());
        drop(slice);
        assert!(pool.release_idle());
        assert_eq!(budget.allocated_memory(), 0);
        let next = pool.publish(pool.allocate(31).unwrap()).unwrap();
        assert_ne!(next.descriptor().0, id);
        assert!(reader.take(id, offset, len).is_err());
        drop(next);
        assert!(pool.release_idle());
    }

    #[test]
    fn late_revocation_cannot_free_a_new_generation_or_a_held_slice() {
        let budget = ArenaBudget::new(SIZE_1MIB);
        let (pool, reader) = pair(SIZE_1MIB, &budget, false);
        let (other, _) = pair(SIZE_1MIB, &budget, false);
        let publish = || pool.publish(pool.allocate(SIZE_1MIB).unwrap()).unwrap();
        let old = publish();
        let (id, offset, len) = old.descriptor();
        drop(reader.take(id, offset, len).unwrap());
        let current = publish();
        let (next, at, n) = current.descriptor();
        assert_eq!(at, offset);
        assert_ne!(id, next);
        drop(old);
        assert!(pool.try_allocate(SIZE_1MIB).is_none());
        let bytes = reader.take(next, at, n).unwrap();
        drop(current);
        assert!(!pool.release_idle());
        assert!(other.allocate(1).is_err());
        drop(bytes);
        assert!(pool.release_idle());
        assert!(other.allocate(1).is_ok());
    }

    #[test]
    fn reader_holds_mapping_across_daemon_and_sdk_teardown() {
        let budget = ArenaBudget::new(SIZE_1MIB);
        let (pool, reader) = pair(SIZE_1MIB, &budget, false);
        let mut reply = pool.allocate(3).unwrap();
        reply.copy_from_slice(b"abc");
        let publication = pool.publish(reply).unwrap();
        let (id, offset, len) = publication.descriptor();
        publication.commit();
        drop(pool);
        assert_eq!(budget.allocated_memory(), 0);
        let bytes = reader.take(id, offset, len).unwrap();
        drop(reader);
        assert_eq!(bytes.as_ref(), b"abc");
    }

    #[test]
    fn cancellation_racing_a_read_is_ordered_by_one_atomic_word() {
        let budget = ArenaBudget::new(SIZE_1MIB);
        let (pool, reader) = pair(SIZE_1MIB, &budget, false);
        for value in 0..32 {
            let mut buffer = pool.allocate(SIZE_1MIB).unwrap();
            buffer[0] = value;
            let publication = pool.publish(buffer).unwrap();
            let (id, at, len) = publication.descriptor();
            let barrier = Barrier::new(2);
            let result = thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    barrier.wait();
                    reader.take(id, at, len)
                });
                barrier.wait();
                drop(publication);
                worker.join().unwrap()
            });
            assert!(reader.take(id, at, len).is_err());
            let recycled = pool.try_allocate(SIZE_1MIB);
            assert_eq!(recycled.is_none(), result.is_ok());
            if let Ok(bytes) = result {
                assert_eq!(bytes[0], value);
            }
        }
        assert!(pool.release_idle());
    }

    #[test]
    fn writable_arenas_and_rx_files_have_distinct_handshakes() {
        let (socket, peer) = UnixStream::pair().unwrap();
        let (fd, _) = Mapping::create(1, SIZE_64MIB).unwrap();
        send_fd(&socket, RX, &fd).unwrap();
        assert!(Reader::accept(&peer).is_err());
        let (fd, _) = Mapping::create(0, MAPPING_SIZE).unwrap();
        assert!(Mapping::receive(1, fd, &crate::buddy::LEVEL_SIZES).is_err());
    }
}
