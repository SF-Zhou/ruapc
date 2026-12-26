//! The client initializes membership for every buffer, then publishes
//! one generation on the first buffer. Only that first slot arbitrates
//! DAEMON versus SEALED. Keeping both bits in the same word prevents a gap
//! between the client's final in-flight check and revocation.

use std::{
    io::{Error, ErrorKind, Result},
    sync::{
        Arc,
        atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering},
    },
};

use super::{Arena, ArenaServer, Region, invalid};
use crate::{AlignedMemory, Buffer, BufferPool, slab::SLAB_CLASS_SIZES};

const DAEMON: u64 = 1;
const SEALED: u64 = 2;
pub(super) const STRIDE: usize = SLAB_CLASS_SIZES[0];

/// Each possible allocation start has a slot outside the registered area.
/// Only the first member's state word is used by the grant. Other words are
/// atomic too, since an invalid descriptor can address an unrelated slot.
#[repr(C)]
struct Slot {
    state: AtomicU64,
    member: AtomicU64,
    head_arena: AtomicU64,
    index: AtomicU16,
    count: AtomicU16,
    len: AtomicU32,
}

pub(super) const fn slots_bytes(size: usize) -> usize {
    size / STRIDE * size_of::<Slot>()
}

fn slot(memory: &AlignedMemory, offset: u64) -> &Slot {
    assert!(memory.mapping.as_ref().is_some_and(|m| !m.is_window()));
    assert!(offset < memory.size() as u64 && offset.is_multiple_of(STRIDE as u64));
    // SAFETY: the aligned shared mapping includes a zero-initialized array
    // of Slots immediately following its data. These fields are accessed
    // only through shared atomics throughout the lifetime of the mapping.
    unsafe {
        &*memory
            .as_ptr()
            .add(memory.size())
            .cast::<Slot>()
            .add(offset as usize / STRIDE)
    }
}

/// RX windows use the same sidecar layout, but publish only a single buffer.
pub(super) fn rx_slot(memory: &AlignedMemory, offset: u32) -> (&AtomicU64, &AtomicU32) {
    let slot = slot(memory, u64::from(offset));
    (&slot.state, &slot.len)
}

/// Until the growth handshake completes no client allocation can have
/// published a grant. Reject any injection through a writable file descriptor
/// before the receiving side installed the final seals.
pub(super) fn check_initial_slots(memory: &AlignedMemory) -> Result<()> {
    for start in (0..memory.size()).step_by(STRIDE) {
        let slot = slot(memory, start as u64);
        if slot.state.load(Ordering::Relaxed) != 0 || slot.member.load(Ordering::Relaxed) != 0 {
            return Err(invalid("unexpected published grant in a new arena"));
        }
    }
    Ok(())
}

/// Client ownership of an exclusive vector during a managed call.
///
/// A grant may back a write target, a reverse transfer or staged RPC
/// bytes. All buffers must come from the same client pool.
///
/// No byte view exists on the client until recovery. Dropping seals the
/// grant immediately. If still claimed, dropping retains the allocations
/// indefinitely, so a cancelled call should arrange deferred recovery.
#[derive(Debug)]
pub struct WriteGrant {
    buffers: Option<Vec<Buffer>>,
    regions: Vec<Region>,
}

impl WriteGrant {
    /// Transfers the complete vector into an exclusive managed grant.
    /// Errors return every original buffer without publishing a grant.
    pub fn new(buffers: Vec<Buffer>) -> std::result::Result<Self, (Error, Vec<Buffer>)> {
        static NEXT: AtomicU64 = AtomicU64::new(4);
        let Ok(grant) =
            NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(4))
        else {
            return Err((Error::other("managed grant identities exhausted"), buffers));
        };
        let Ok(count) = u16::try_from(buffers.len()) else {
            return Err((invalid("too many managed destinations"), buffers));
        };
        let mut regions = Vec::with_capacity(buffers.len());
        for buffer in &buffers {
            if !buffers[0].same_pool(buffer) {
                return Err((invalid("destinations belong to different pools"), buffers));
            }
            let mut region = match buffer.managed_region() {
                Ok(region) => region,
                Err(e) => return Err((e, buffers)),
            };
            region.grant = grant;
            regions.push(region);
        }
        for (i, (buffer, region)) in buffers.iter().zip(&regions).enumerate() {
            let metadata = slot(buffer.managed_memory(), region.offset);
            metadata.len.store(region.len as u32, Ordering::Relaxed);
            metadata
                .head_arena
                .store(regions[0].arena, Ordering::Relaxed);
            metadata.index.store(i as u16, Ordering::Relaxed);
            metadata.count.store(count, Ordering::Relaxed);
            metadata.member.store(grant, Ordering::Relaxed);
        }
        let result = Self {
            buffers: Some(buffers),
            regions,
        };
        if let Some(head) = result.head() {
            head.store(grant, Ordering::Release);
        }
        Ok(result)
    }

    /// Ordered descriptors to send to this pool's manager.
    #[must_use]
    pub fn regions(&self) -> &[Region] {
        &self.regions
    }

    fn head(&self) -> Option<&AtomicU64> {
        let first = self.buffers.as_ref()?.first()?;
        Some(&slot(first.managed_memory(), self.regions[0].offset).state)
    }

    /// Permanently revokes new claims, including claims by stale handlers.
    pub fn seal(&mut self) {
        if let Some(head) = self.head() {
            head.fetch_or(SEALED, Ordering::AcqRel);
        }
    }

    /// Seals the grant, then takes all buffers if no daemon claim remains.
    /// A successful recovery says nothing about the result of the transfer.
    pub fn try_recover(&mut self) -> Option<Vec<Buffer>> {
        self.seal();
        if self
            .head()
            .is_some_and(|head| head.load(Ordering::Acquire) & DAEMON != 0)
        {
            return None;
        }
        self.buffers.take()
    }
}

impl Drop for WriteGrant {
    fn drop(&mut self) {
        if self.try_recover().is_none() {
            // Neither disconnect nor abandonment is completion evidence.
            std::mem::forget(self.buffers.take());
        }
    }
}

/// Every imported buffer retains the whole vector through DMA settlement.
/// The session can drop its table and release unrelated arenas meanwhile.
pub(crate) struct Claim {
    head: Arc<Arena>,
    other_arenas: Vec<Arc<Arena>>,
    sentinels: Arc<BufferPool>,
    offset: u64,
}

impl Claim {
    pub(crate) fn empty_pool(&self) -> &Arc<BufferPool> {
        &self.sentinels
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        slot(&self.head.block.memory, self.offset)
            .state
            .fetch_and(!DAEMON, Ordering::Release);
    }
}

impl ArenaServer {
    /// Claims the exact ordered vector of a live client grant. Only one
    /// claim can be outstanding. Sequential claims are allowed until seal.
    /// Keep the returned buffers in the owning SEND, READ plan or rendezvous
    /// source until settlement. The final buffer's destruction returns
    /// ownership to the grant.
    pub fn claim(&self, regions: &[Region]) -> Result<Vec<Buffer>> {
        let Some(first) = regions.first() else {
            return Ok(Vec::new());
        };
        let grant = first.grant;
        if grant == 0
            || grant & (DAEMON | SEALED) != 0
            || !first.offset.is_multiple_of(STRIDE as u64)
        {
            return Err(invalid("invalid write grant"));
        }
        let arenas = self.arenas.read().unwrap();
        let arena = first.arena(&arenas)?;
        let memory = &arena.block.memory;
        let head = slot(memory, first.offset);
        head.state
            .compare_exchange(grant, grant | DAEMON, Ordering::Acquire, Ordering::Relaxed)
            .map_err(|state| {
                if state == grant | DAEMON {
                    Error::new(ErrorKind::WouldBlock, "managed destination in use")
                } else {
                    invalid("expired managed write grant")
                }
            })?;
        // Arm rollback before any further validation can fail. Single-arena
        // grants (including staged SENDs) need only the inline head reference.
        let mut claim = Claim {
            head: arena.clone(),
            other_arenas: Vec::new(),
            sentinels: self.sentinels.clone(),
            offset: first.offset,
        };
        for (index, region) in regions.iter().enumerate() {
            let member_arena = if index == 0 {
                arena
            } else {
                region.arena(&arenas)?
            };
            let block = &member_arena.block;
            if member_arena.staging != arena.staging
                || region.grant != grant
                || !region.offset.is_multiple_of(STRIDE as u64)
            {
                return Err(invalid("mismatched write grant"));
            }
            let member = slot(&block.memory, region.offset);
            if member.member.load(Ordering::Relaxed) != grant
                || member.head_arena.load(Ordering::Relaxed) != first.arena
                || member.index.load(Ordering::Relaxed) as usize != index
                || member.count.load(Ordering::Relaxed) as usize != regions.len()
                || u64::from(member.len.load(Ordering::Relaxed)) != region.len
            {
                return Err(invalid("invalid managed destination vector"));
            }
            if region.arena != first.arena {
                if claim.other_arenas.is_empty() {
                    claim.other_arenas.reserve_exact(regions.len() - index);
                }
                claim.other_arenas.push(member_arena.clone());
            }
        }
        let claim = Arc::new(claim);
        let mut others = claim.other_arenas.iter();
        let mut buffers = Vec::with_capacity(regions.len());
        for region in regions {
            let owner = if region.arena == first.arena {
                &claim.head
            } else {
                others
                    .next()
                    .expect("retained arena for each non-head region")
            };
            // SAFETY: matching this non-reused generation and exact index
            // proves membership in the client's disjoint vector. The single
            // successful claim excludes the client and all other claimants.
            // The claim retains each validated block in descriptor order.
            buffers.push(unsafe {
                Buffer::imported(
                    &owner.block,
                    region.offset as usize,
                    region.len as usize,
                    claim.clone(),
                )
            });
        }
        Ok(buffers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buddy::SIZE_4MIB;
    use std::{os::unix::net::UnixStream, thread};

    #[test]
    fn a_claim_preserves_interleaved_arena_order() {
        let (sdk, manager) = UnixStream::pair().unwrap();
        let server = ArenaServer::new(Vec::new());
        let owner = server.clone();
        let worker = thread::spawn(move || owner.serve(manager));
        let pool = BufferPool::managed(sdk, 4 * SIZE_4MIB);
        let mut buffers: Vec<_> = (0..1024).map(|_| pool.allocate(STRIDE).unwrap()).collect();
        // Alternate between the head and two separate non-head arenas.
        let buffers_per_arena = SIZE_4MIB / STRIDE;
        buffers.swap(1, buffers_per_arena);
        buffers.swap(3, 2 * buffers_per_arena);
        let mut grant = WriteGrant::new(buffers).unwrap();
        let regions = grant.regions();
        assert_eq!(regions[0].arena, regions[2].arena);
        assert_ne!(regions[0].arena, regions[1].arena);
        assert_ne!(regions[1].arena, regions[3].arena);
        let imported = server.claim(regions).unwrap();
        for (index, mut buffer) in imported.into_iter().enumerate() {
            buffer[..2].copy_from_slice(&(index as u16).to_le_bytes());
        }
        for (index, buffer) in grant.try_recover().unwrap().into_iter().enumerate() {
            assert_eq!(buffer[..2], (index as u16).to_le_bytes());
        }
        drop(pool);
        worker.join().unwrap().unwrap();
    }
}
