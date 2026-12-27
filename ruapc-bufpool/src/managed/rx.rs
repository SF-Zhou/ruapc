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
    grant::{self, STRIDE, check_initial_slots},
    invalid,
    ipc::{recv_fd, send_fd},
};
use crate::{
    AlignedMemory, Buffer, BufferPool, BufferPoolBuilder, MemoryRegistrar, aligned::ALIGN,
    buddy::SIZE_64MIB,
};

const RX: u8 = 9;
const TAKEN: u64 = 1;
const GROUP: u64 = 2;
// Each RX allocation occupies at least one allocator slot. Compact slot indices keep a
// one-buffer receipt at 32 wire bytes even when its offset exceeds 4 GiB.
pub(super) const MAPPING_SIZE: usize = 2 * SIZE_64MIB;
const MAX_PARTS: usize = 1024;

#[cfg(target_pointer_width = "64")]
const MAPPING_SIZES: &[usize] = &[
    MAPPING_SIZE,
    256 << 20,
    512 << 20,
    1 << 30,
    2 << 30,
    4 << 30,
    8 << 30,
    16 << 30,
];
#[cfg(not(target_pointer_width = "64"))]
const MAPPING_SIZES: &[usize] = &[MAPPING_SIZE];

fn mapping_sizes(limit: usize) -> &'static [usize] {
    // A 1 MiB root may require 2 MiB of address space for alignment.
    let last = MAPPING_SIZES
        .iter()
        .position(|&n| n / 2 >= limit)
        .unwrap_or(MAPPING_SIZES.len() - 1);
    &MAPPING_SIZES[..=last]
}

pub(super) fn valid_mapping_size(size: usize) -> bool {
    MAPPING_SIZES.contains(&size)
}

fn slot(map: &AlignedMemory, index: u32) -> &grant::Slot {
    grant::slot(map, u64::from(index) * STRIDE as u64)
}

/// An ordered member of an RX publication. The slot index addresses the
/// original allocation start within the reader's private mapping.
#[derive(Debug, Clone, Copy, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Part {
    /// Allocation slot in the data mapping and its sidecar.
    pub slot: u32,
    /// Logical byte length.
    pub len: u32,
}

#[derive(Debug)]
enum Buffers {
    One(Buffer),
    Many(Vec<Buffer>),
}

impl Buffers {
    fn parts(&self) -> &[Buffer] {
        match self {
            Self::One(b) => std::slice::from_ref(b),
            Self::Many(v) => v,
        }
    }
}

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
    pending: Mutex<Vec<(u32, Buffers)>>,
}

impl Pool {
    /// Blocking daemon side of the handshake. Pass the registrars in the
    /// same order as the daemon's transport pool. Enforces both budgets,
    /// up to 8 GiB of registered data per reader on 64-bit hosts.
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
        let size = *mapping_sizes(limit).last().unwrap();
        let limit = limit.min(size / 2);
        let (fd, memory) = Mapping::create(0, size)?;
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
                .max_memory(limit)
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
            .retain(|(offset, _)| slot(&self.map, *offset).state.load(Ordering::Acquire) != 0);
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
            let hold = self
                .budget
                .reserve(sizes, self.map.size().saturating_sub(start))?;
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
        self.publish_inner(Buffers::One(buffer))
    }

    /// Publish an entire settled READ as one generation. No member is
    /// acquirable alone, and failed validation leaves every block unpublished.
    pub fn publish_group(&self, mut buffers: Vec<Buffer>) -> Result<Publication> {
        if buffers.len() == 1 {
            return self.publish(buffers.pop().unwrap());
        }
        self.publish_inner(Buffers::Many(buffers))
    }

    fn publish_inner(&self, buffers: Buffers) -> Result<Publication> {
        static NEXT: AtomicU64 = AtomicU64::new(4);
        let blocks = buffers.parts();
        if !(1..=MAX_PARTS).contains(&blocks.len())
            || blocks
                .iter()
                .any(|b| b.is_empty() || !b.belongs_to(&self.buffers))
        {
            return Err(invalid("invalid RX publication buffers"));
        }
        let generation = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(4))
            .map_err(|_| Error::other("RX generations exhausted"))?;
        let part = |b: &Buffer| {
            let offset = b.as_ptr().addr() - self.map.as_ptr().addr();
            assert!(offset.is_multiple_of(STRIDE));
            Part {
                slot: (offset / STRIDE) as u32,
                len: b.len() as u32,
            }
        };
        let head = part(&blocks[0]);
        // The group bit lets ordinary replies keep their one length store and
        // one head publication. Group descriptors can never claim them.
        let (generation, parts) = if blocks.len() == 1 {
            slot(&self.map, head.slot)
                .len
                .store(head.len, Ordering::Relaxed);
            (generation, Vec::new())
        } else {
            let generation = generation | GROUP;
            let count = blocks.len() as u16;
            let parts = blocks
                .iter()
                .enumerate()
                .map(|(i, b)| {
                    let p = part(b);
                    let s = slot(&self.map, p.slot);
                    s.len.store(p.len, Ordering::Relaxed);
                    s.index.store(i as u16, Ordering::Relaxed);
                    s.count.store(count, Ordering::Relaxed);
                    s.member.store(generation, Ordering::Relaxed);
                    p
                })
                .collect();
            (generation, parts)
        };
        let state = &slot(&self.map, head.slot).state;
        debug_assert_eq!(state.load(Ordering::Relaxed), 0);
        // Publish before unlocking pending, so concurrent reap cannot observe
        // this group with a free head slot. The reader exchanges only the head.
        let mut pending = self.pending.lock().unwrap();
        pending.push((head.slot, buffers));
        state.store(generation, Ordering::Release);
        Ok(Publication {
            map: self.map.clone(),
            generation,
            head,
            parts,
        })
    }
}

/// Dropping before committing revokes the whole unclaimed descriptor.
#[must_use]
#[derive(Debug)]
pub struct Publication {
    map: Arc<AlignedMemory>,
    generation: u64,
    head: Part,
    parts: Vec<Part>,
}

impl Publication {
    /// The generation, head slot and logical length for a single-buffer receipt.
    pub fn descriptor(&self) -> (u64, u32, u32) {
        (self.generation, self.head.slot, self.head.len)
    }

    /// Descriptor of a multi-buffer publication, in wire order.
    pub fn take_group_descriptor(&mut self) -> Option<Vec<Part>> {
        (!self.parts.is_empty()).then(|| std::mem::take(&mut self.parts))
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
            let state = &slot(&self.map, self.head.slot).state;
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
    pub fn accept_with_options(socket: &UnixStream, options: ArenaOptions) -> Result<Self> {
        Self::accept_with_limit(socket, options, usize::MAX)
    }

    /// Accept a daemon mapping no larger than needed for the SDK's advertised budget.
    pub fn accept_with_limit(
        mut socket: &UnixStream,
        options: ArenaOptions,
        limit: usize,
    ) -> Result<Self> {
        let fd = recv_fd(socket, RX)?;
        let memory = Mapping::receive(0, fd, mapping_sizes(limit))?;
        // This read-only view can span any published window. Advising it
        // does not populate the sparse file.
        options.advise(&memory);
        // SAFETY: this is the fresh aligned data prefix, with no outstanding
        // references. The slot sidecar begins on the following page.
        unsafe {
            mm::mprotect(
                memory.as_mut_ptr().cast(),
                memory.size(),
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
    pub fn take(&self, generation: u64, index: u32, len: u32) -> Result<Bytes> {
        let p = Part { slot: index, len };
        if generation == 0 || generation & (TAKEN | GROUP) != 0 || !self.contains(p) {
            return Err(invalid("invalid RX descriptor"));
        }
        let s = slot(&self.0, index);
        if s.state.load(Ordering::Acquire) != generation
            || s.len.load(Ordering::Relaxed) != len
            || s.state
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
            owner: Owner::One(Claim {
                map: self.0.clone(),
                head: index,
            }),
            part: p,
        }))
    }

    /// Acquire all members with one CAS. Slicing the last remaining member
    /// retains every buffer, including on SDK disconnect.
    pub fn take_group(&self, generation: u64, parts: &[Part]) -> Result<Vec<Bytes>> {
        self.acquire(generation, parts)?;
        let claim = Arc::new(Claim {
            map: self.0.clone(),
            head: parts[0].slot,
        });
        Ok(parts
            .iter()
            .map(|&part| {
                Bytes::from_owner(View {
                    owner: Owner::Group(claim.clone()),
                    part,
                })
            })
            .collect())
    }

    fn contains(&self, p: Part) -> bool {
        p.len != 0 && u64::from(p.slot) * STRIDE as u64 + u64::from(p.len) <= self.0.size() as u64
    }

    fn acquire(&self, generation: u64, parts: &[Part]) -> Result<()> {
        if generation & (TAKEN | GROUP) != GROUP
            || !(2..=MAX_PARTS).contains(&parts.len())
            || parts.iter().any(|&p| !self.contains(p))
        {
            return Err(invalid("invalid RX descriptor"));
        }
        let head = &slot(&self.0, parts[0].slot).state;
        // Check membership under the head's published generation before
        // acquisition. A concurrent revocation/reuse invalidates the CAS.
        if head.load(Ordering::Acquire) != generation
            || parts.iter().enumerate().any(|(i, p)| {
                let s = slot(&self.0, p.slot);
                s.member.load(Ordering::Relaxed) != generation
                    || s.len.load(Ordering::Relaxed) != p.len
                    || s.index.load(Ordering::Relaxed) != i as u16
                    || s.count.load(Ordering::Relaxed) != parts.len() as u16
            })
            || head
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
        Ok(())
    }
}

struct Claim {
    map: Arc<AlignedMemory>,
    head: u32,
}

impl Drop for Claim {
    fn drop(&mut self) {
        slot(&self.map, self.head).state.store(0, Ordering::Release);
    }
}

enum Owner {
    One(Claim),
    Group(Arc<Claim>),
}

struct View {
    owner: Owner,
    part: Part,
}

impl AsRef<[u8]> for View {
    fn as_ref(&self) -> &[u8] {
        let claim = match &self.owner {
            Owner::One(c) => c,
            Owner::Group(c) => c.as_ref(),
        };
        // SAFETY: the acquired generation authorizes this precise member.
        // Every view holds the head TAKEN and retains the read-only mapping.
        unsafe {
            slice::from_raw_parts(
                claim.map.as_ptr().add(self.part.slot as usize * STRIDE),
                self.part.len as usize,
            )
        }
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
    fn group_is_claimed_in_order_and_the_last_view_releases_every_block() {
        let budget = ArenaBudget::new(3 * SIZE_4MIB);
        let (pool, reader) = pair(3 * SIZE_4MIB, &budget, false);
        let mut group = Vec::new();
        for byte in [1, 2, 3] {
            let mut block = pool.allocate(SIZE_4MIB).unwrap();
            block[0] = byte;
            group.push(block);
        }
        let mut publication = pool.publish_group(group).unwrap();
        let (generation, slot, len) = publication.descriptor();
        let parts = publication.take_group_descriptor().unwrap();
        assert!(reader.take(generation, slot, len).is_err());
        assert!(reader.take_group(generation, &parts[..2]).is_err());
        let mut bad = parts.clone();
        bad.swap(1, 2);
        assert!(reader.take_group(generation, &bad).is_err());
        bad[1] = bad[2];
        assert!(reader.take_group(generation, &bad).is_err());
        let mut short = parts.clone();
        short[2].len -= 1;
        assert!(reader.take_group(generation, &short).is_err());
        let views = reader.take_group(generation, &parts).unwrap();
        assert_eq!(views.iter().map(|v| v[0]).collect::<Vec<_>>(), [1, 2, 3]);
        assert!(reader.take_group(generation, &parts).is_err());
        drop(publication); // Revocation racing an already claimed group is harmless.
        let last = views[1].slice(..1);
        drop(views);
        assert!(pool.try_allocate(SIZE_4MIB).is_none());
        assert!(!pool.release_idle());
        assert_eq!(last[0], 2);
        drop(last);
        assert!(pool.release_idle());
        assert_eq!(budget.allocated_memory(), 0);
    }

    #[test]
    fn abandoning_an_unclaimed_group_revokes_every_member() {
        let budget = ArenaBudget::new(2 * SIZE_4MIB);
        let (pool, reader) = pair(2 * SIZE_4MIB, &budget, false);
        let blocks = (0..2).map(|_| pool.allocate(SIZE_4MIB).unwrap()).collect();
        let mut publication = pool.publish_group(blocks).unwrap();
        let id = publication.descriptor().0;
        let parts = publication.take_group_descriptor().unwrap();
        drop(publication);
        assert!(reader.take_group(id, &parts).is_err());
        assert!(pool.release_idle());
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
