//! Slab layer for small buffer classes (16 KiB, 64 KiB and 256 KiB).
//!
//! Small allocations are served from *slabs*: 1 MiB leaves taken from the
//! buddy pool and carved into fixed-size chunks. Each size class keeps its
//! own slabs, free-chunk bitmaps and an availability stack, protected by a
//! per-class mutex at the [`crate::BufferPool`] facade — small-allocation
//! traffic therefore does not contend on the buddy pool's global mutex.
//!
//! Empty slabs (all chunks free) are cached up to a configurable watermark
//! and returned to the buddy pool beyond it, immediately when the buddy pool
//! has pending demand (async waiters or an anti-starvation reservation), or
//! in bulk when a buddy allocation misses. Returning a slab is simply
//! releasing its backing token, which flows through the regular buddy
//! free path (merging, waiter handoff and reservation absorption included).

use std::collections::HashMap;
use std::ptr::NonNull;
use std::sync::Arc;

use crate::BufferPool;
use crate::buddy::{BuddyBlock, SIZE_1MIB};
use crate::buffer::Buffer;

/// Fast non-cryptographic hasher for the slab map: keys are trusted
/// 1 MiB-aligned addresses, so SipHash's DoS resistance is unnecessary.
type SlabMap = HashMap<usize, Slab, foldhash::fast::FixedState>;

/// Size of the buddy leaf backing one slab.
pub(crate) const SLAB_BACKING_SIZE: usize = SIZE_1MIB;

/// Number of slab size classes.
pub(crate) const NUM_SLAB_CLASSES: usize = 3;

/// Chunk sizes for each slab class.
///
/// The 16 KiB class exists for small RPC messages: a typical serialized
/// request/response is well under 4 KiB, and rounding it up to 64 KiB
/// multiplied the memory footprint of every in-flight message by 16x,
/// exhausting small pools under high concurrency. 16 KiB is the smallest
/// chunk whose per-slab count (1 MiB / 16 KiB = 64) still fits the u64
/// free-chunk bitmask.
pub(crate) const SLAB_CLASS_SIZES: [usize; NUM_SLAB_CLASSES] = [16 * 1024, 64 * 1024, 256 * 1024];

/// Returns a mask with the low `n` bits set (`n <= 64`).
const fn checked_low_mask(n: usize) -> u64 {
    if n >= 64 { u64::MAX } else { (1u64 << n) - 1 }
}

/// Returns the slab class for a request size, or `None` if the size is 0 or
/// belongs to the buddy allocator (> 256 KiB).
pub(crate) fn size_to_class(size: usize) -> Option<usize> {
    if size == 0 {
        return None;
    }
    SLAB_CLASS_SIZES.iter().position(|&s| size <= s)
}

/// Exclusive ownership of a slab chunk while it is outside the free bitmap.
/// It is moved between a thread cache and a live Buffer, never copied. The pool
/// owns its backing block; callers must keep the pool alive while using it.
pub(crate) struct RawChunk {
    pub(crate) ptr: NonNull<u8>,
    pub(crate) index: usize,
    pub(crate) block: NonNull<BuddyBlock>,
}

// SAFETY: ownership is transferred, not shared; slab bitmaps and cache magazines
// synchronize which thread owns each chunk. The owning pool keeps the block alive.
unsafe impl Send for RawChunk {}

impl RawChunk {
    pub(crate) fn into_buffer(self, class: usize, pool: &Arc<BufferPool>) -> Buffer {
        // SAFETY: the token owns one allocated chunk and the Arc retains its pool.
        unsafe { Buffer::new_chunk(self.ptr, class, self.index, self.block, Arc::clone(pool)) }
    }
}

/// A buddy leaf owned by the slab layer inside its pool.
///
/// Unlike a public Buffer, this token does not retain an Arc to the pool: that
/// would create a pool -> slab -> Buffer -> pool ownership cycle. Live chunks
/// retain the pool instead. The token is returned explicitly after releasing the
/// slab lock, or forgotten when the pool drops its blocks during destruction.
pub(crate) struct SlabBacking {
    ptr: NonNull<u8>,
    index: usize,
    block: NonNull<BuddyBlock>,
}

// SAFETY: a SlabBacking is owned by its pool's slab layer and accessed under the
// corresponding class mutex. Its block stays installed through release.
unsafe impl Send for SlabBacking {}

impl SlabBacking {
    fn new(buffer: Buffer) -> Self {
        debug_assert_eq!(buffer.capacity(), SLAB_BACKING_SIZE);
        let ptr = NonNull::new(buffer.as_ptr().cast_mut()).unwrap();
        let (level, index, block) = buffer.into_raw_parts();
        debug_assert_eq!(level, 0);
        Self { ptr, index, block }
    }

    pub(crate) fn release(self, pool: &Arc<BufferPool>) {
        pool.return_buffer(0, self.index, self.block);
    }
}

/// A single slab: a 1 MiB buddy leaf carved into equal chunks.
struct Slab {
    /// Buddy leaf retained without an Arc back to the owning pool.
    backing: SlabBacking,
    /// Bitmask of free chunks (bit `i` set = chunk `i` is free).
    free_mask: u64,
    /// Whether this slab's address is currently on the `available` stack.
    in_available: bool,
}

/// State of one slab size class. Locking is done by the caller.
pub(crate) struct SlabClass {
    chunk_size: usize,
    /// Mask with one bit set per chunk (the "fully free" pattern).
    full_mask: u64,
    /// All slabs of this class, keyed by the 1 MiB-aligned base address.
    slabs: SlabMap,
    /// LIFO stack of slab base addresses that may have free chunks.
    /// Entries can be stale (slab became full or was released); they are
    /// validated and skipped lazily on allocation. Each slab transition
    /// pushes at most one entry, so staleness is bounded.
    available: Vec<usize>,
    /// Number of fully-free slabs currently cached.
    empty_count: usize,
}

impl SlabClass {
    pub(crate) fn new(class: usize) -> Self {
        let chunk_size = SLAB_CLASS_SIZES[class];
        let chunks = SLAB_BACKING_SIZE / chunk_size;
        debug_assert!(chunks <= 64);
        Self {
            chunk_size,
            full_mask: checked_low_mask(chunks),
            slabs: SlabMap::default(),
            available: Vec::new(),
            empty_count: 0,
        }
    }

    /// Takes a free chunk from any available slab.
    ///
    /// The returned token owns the chunk until it is returned to this bitmap.
    pub(crate) fn alloc(&mut self) -> Option<RawChunk> {
        loop {
            let &addr = self.available.last()?;
            let Some(slab) = self.slabs.get_mut(&addr) else {
                // Stale entry: the slab was released.
                self.available.pop();
                continue;
            };
            if slab.free_mask == 0 {
                // Stale entry: the slab became full.
                slab.in_available = false;
                self.available.pop();
                continue;
            }

            if slab.free_mask == self.full_mask {
                self.empty_count -= 1;
            }
            let index = slab.free_mask.trailing_zeros() as usize;
            slab.free_mask &= !(1u64 << index);
            if slab.free_mask == 0 {
                slab.in_available = false;
                self.available.pop();
            }

            let ptr = unsafe {
                NonNull::new_unchecked(slab.backing.ptr.as_ptr().add(index * self.chunk_size))
            };
            return Some(RawChunk {
                ptr,
                index,
                block: slab.backing.block,
            });
        }
    }

    /// Adds a fresh slab backed by a 1 MiB buddy buffer.
    pub(crate) fn insert_backing(&mut self, backing: Buffer) {
        let addr = backing.as_ptr() as usize;
        debug_assert_eq!(
            addr & (SLAB_BACKING_SIZE - 1),
            0,
            "slab backing must be 1MiB-aligned"
        );
        debug_assert_eq!(backing.capacity(), SLAB_BACKING_SIZE);
        let prev = self.slabs.insert(
            addr,
            Slab {
                backing: SlabBacking::new(backing),
                free_mask: self.full_mask,
                in_available: true,
            },
        );
        debug_assert!(prev.is_none(), "duplicate slab backing");
        self.available.push(addr);
        self.empty_count += 1;
    }

    /// Returns a chunk to its slab (located via address masking).
    ///
    /// If this makes the slab fully free and more than `max_empty` empty
    /// slabs would be cached, the slab is removed and its backing buffer is
    /// returned so the caller can release it to the buddy pool (outside the
    /// class lock).
    pub(crate) fn free(
        &mut self,
        chunk_addr: usize,
        index: usize,
        max_empty: usize,
    ) -> Option<SlabBacking> {
        let base = chunk_addr & !(SLAB_BACKING_SIZE - 1);
        let slab = self
            .slabs
            .get_mut(&base)
            .expect("chunk freed into unknown slab");
        debug_assert_eq!((chunk_addr - base) / self.chunk_size, index);
        debug_assert_eq!(slab.free_mask & (1u64 << index), 0, "double free of chunk");

        slab.free_mask |= 1u64 << index;
        if !slab.in_available {
            slab.in_available = true;
            self.available.push(base);
        }

        if slab.free_mask == self.full_mask {
            if self.empty_count >= max_empty {
                let slab = self.slabs.remove(&base).unwrap();
                return Some(slab.backing);
            }
            self.empty_count += 1;
        }
        None
    }

    /// Removes all cached empty slabs, returning their backing buffers so
    /// the caller can release them to the buddy pool (outside the class
    /// lock).
    pub(crate) fn drain_empty(&mut self) -> Vec<SlabBacking> {
        if self.empty_count == 0 {
            return Vec::new();
        }
        let full = self.full_mask;
        let empties: Vec<usize> = self
            .slabs
            .iter()
            .filter(|(_, slab)| slab.free_mask == full)
            .map(|(&addr, _)| addr)
            .collect();
        debug_assert_eq!(empties.len(), self.empty_count);
        self.empty_count = 0;
        empties
            .into_iter()
            .map(|addr| self.slabs.remove(&addr).unwrap().backing)
            .collect()
    }

    /// Total number of free chunks across all slabs of this class.
    pub(crate) fn free_chunks(&self) -> usize {
        self.slabs
            .values()
            .map(|slab| slab.free_mask.count_ones() as usize)
            .sum()
    }
}
