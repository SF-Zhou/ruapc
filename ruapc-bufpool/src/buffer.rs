//! Buffer type that automatically returns to the pool on drop.

use std::io::{Error, ErrorKind, Result};
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::Arc;

use crate::buddy::{BuddyBlock, LEVEL_SIZES, NODES_PER_LEVEL, NUM_LEVELS};
use crate::slab::{NUM_SLAB_CLASSES, SLAB_BACKING_SIZE, SLAB_CLASS_SIZES};
use crate::{BufferPool, MemoryKey, RemoteBufferInfo};

/// A buffer allocated from the pool.
///
/// Locally allocated buffers retain their pool and return to it on drop.
/// Imported buffers, including serialized requests and write destinations,
/// retain a shared claim on the client's entire vector. The last imported
/// buffer to drop releases that claim.
///
/// The buffer supports a logical length that can be less than or equal to its
/// capacity. Use `set_len` and `extend_from_slice` to manage the logical length.
pub struct Buffer {
    /// Pointer to the allocated memory.
    ptr: NonNull<u8>,

    /// Holds the backing and its registrations alive.
    owner: Owner,

    /// Pointer to the buddy block this buffer belongs to.
    block: NonNull<BuddyBlock>,

    /// Logical length of data in the buffer (may be less than capacity).
    len: u32, // Allocations are bounded by 64 MiB.

    /// The allocation kind: buddy level (0-3) for buddy buffers, or
    /// `NUM_LEVELS + class` for slab chunks (16 KiB / 64 KiB / 256 KiB).
    level: u8,

    /// Index within the level in the buddy block (buddy buffers), or the
    /// chunk index within the slab (slab chunks).
    index: u8,
}

// Keep one owning reference per buffer. The two ownership paths are exclusive.
enum Owner {
    Pool(Arc<BufferPool>),
    #[cfg(target_os = "linux")]
    Imported {
        claim: Arc<crate::managed::Claim>,
        capacity: u32,
    },
}

impl Owner {
    fn pool(&self) -> &Arc<BufferPool> {
        match self {
            Self::Pool(pool) => pool,
            #[cfg(target_os = "linux")]
            Self::Imported { claim, .. } => claim.empty_pool(),
        }
    }
}

// SAFETY: each buffer exclusively owns a disjoint region. Moving
// the buffer transfers that ownership. Its pool or claim retains the backing.
unsafe impl Send for Buffer {}

// SAFETY: shared references expose immutable slices; mutable slices require
// &mut Buffer. Raw-pointer/DMA users must maintain the same access rules.
unsafe impl Sync for Buffer {}

impl Buffer {
    /// Creates a new buffer.
    ///
    /// # Safety
    ///
    /// The caller must ensure:
    /// - `ptr` exclusively owns the initialized region for `level`
    /// - `block` belongs to `pool` and remains installed until this allocation
    ///   and all internal slab or handoff tokens derived from it are returned
    /// - `level` is in range 0-3
    /// - `index` is valid for the given level
    pub(crate) unsafe fn new(
        ptr: NonNull<u8>,
        level: usize,
        index: usize,
        block: NonNull<BuddyBlock>,
        pool: Arc<BufferPool>,
    ) -> Self {
        debug_assert!(level < NUM_LEVELS, "level must be 0-3");
        debug_assert!(
            index < NODES_PER_LEVEL[level],
            "index must be less than {}",
            NODES_PER_LEVEL[level]
        );
        let capacity = LEVEL_SIZES[level];
        Self {
            ptr,
            owner: Owner::Pool(pool),
            block,
            len: capacity as u32,
            #[allow(clippy::cast_possible_truncation)]
            level: level as u8,
            #[allow(clippy::cast_possible_truncation)]
            index: index as u8,
        }
    }

    /// Creates a new buffer for a slab chunk.
    ///
    /// # Safety
    ///
    /// The caller must ensure:
    /// - `ptr` exclusively owns an initialized chunk of `SLAB_CLASS_SIZES[class]`
    ///   bytes inside a slab owned by the pool's slab layer
    /// - `block` points to the `BuddyBlock` containing the chunk
    /// - `class` is a valid slab class and `index` a valid chunk index
    pub(crate) unsafe fn new_chunk(
        ptr: NonNull<u8>,
        class: usize,
        index: usize,
        block: NonNull<BuddyBlock>,
        pool: Arc<BufferPool>,
    ) -> Self {
        debug_assert!(class < NUM_SLAB_CLASSES);
        let capacity = SLAB_CLASS_SIZES[class];
        debug_assert!(index < SLAB_BACKING_SIZE / capacity);
        Self {
            ptr,
            owner: Owner::Pool(pool),
            block,
            len: capacity as u32,
            #[allow(clippy::cast_possible_truncation)]
            level: (NUM_LEVELS + class) as u8,
            #[allow(clippy::cast_possible_truncation)]
            index: index as u8,
        }
    }

    /// Sentinel level for empty buffers that own no pool memory.
    const EMPTY_LEVEL: u8 = u8::MAX;

    /// Creates a zero-length buffer that owns no memory.
    ///
    /// Unlike a buffer allocated via [`BufferPool::allocate`](crate::BufferPool::allocate),
    /// this sentinel has capacity 0 and no backing memory.
    ///
    /// The returned buffer has `len() == 0`, `capacity() == 0`, and
    /// `is_empty() == true`. Calling `memory_key()` or
    /// `remote_buffer_info()` on it is not supported and will error.
    #[must_use]
    pub fn empty(pool: &Arc<BufferPool>) -> Self {
        Self {
            ptr: NonNull::dangling(),
            owner: Owner::Pool(Arc::clone(pool)),
            block: NonNull::dangling(),
            len: 0,
            level: Self::EMPTY_LEVEL,
            index: 0,
        }
    }

    /// Moves this buffer out, leaving an [`empty`](Self::empty) buffer of the
    /// same pool in its place.
    #[must_use]
    pub fn take(&mut self) -> Self {
        let empty = Self::empty(self.owner.pool());
        std::mem::replace(self, empty)
    }

    /// Returns the logical length of the buffer in bytes.
    ///
    /// [`BufferPool`] allocations start at full capacity. Managed RX buffers
    /// start at the requested length. Use [`Self::set_len`] to adjust it.
    #[must_use]
    #[inline]
    pub const fn len(&self) -> usize {
        self.len as usize
    }

    /// Returns the capacity of the buffer in bytes (determined by the
    /// allocation size class): 16 KiB, 64 KiB, 256 KiB, 1 MiB, 4 MiB, 16 MiB or
    /// 64 MiB. Returns 0 for empty buffers created by [`empty`](Self::empty).
    /// An imported buffer is limited to its granted length minus any trimmed prefix.
    #[must_use]
    #[inline]
    pub const fn capacity(&self) -> usize {
        #[cfg(target_os = "linux")]
        if let Owner::Imported { capacity, .. } = &self.owner {
            return *capacity as usize;
        }
        if self.level == Self::EMPTY_LEVEL {
            return 0;
        }
        let level = self.level as usize;
        if level < NUM_LEVELS {
            LEVEL_SIZES[level]
        } else {
            SLAB_CLASS_SIZES[level - NUM_LEVELS]
        }
    }

    /// Returns `true` if the buffer's logical length is 0.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether this buffer holds a manager's claim on a client allocation.
    /// This is always false outside Linux.
    #[must_use]
    pub const fn is_imported(&self) -> bool {
        match self.owner {
            Owner::Pool(_) => false,
            #[cfg(target_os = "linux")]
            Owner::Imported { .. } => true,
        }
    }

    /// Sets the logical length of the buffer.
    /// Extending the length exposes the bytes already stored in that range.
    ///
    /// # Panics
    ///
    /// Panics if `len` exceeds the buffer's capacity (empty buffers
    /// created by [`empty`](Self::empty) have capacity 0, so only
    /// `set_len(0)` is valid).
    #[inline]
    pub fn set_len(&mut self, len: usize) {
        assert!(
            len <= self.capacity(),
            "len {len} > capacity {}",
            self.capacity()
        );
        self.len = len as u32;
    }

    /// Appends data to the buffer at the current logical length.
    ///
    /// # Errors
    ///
    /// Returns an error if the new length would exceed the capacity.
    #[inline]
    pub fn extend_from_slice(&mut self, data: &[u8]) -> Result<()> {
        let new_len = self.len() + data.len();
        if new_len > self.capacity() {
            return Err(self.overflow_error(data.len()));
        }
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.ptr.as_ptr().add(self.len()),
                data.len(),
            );
        }
        self.len = new_len as u32;
        Ok(())
    }

    // Out of line so serializers can inline the append fast path.
    #[cold]
    #[inline(never)]
    fn overflow_error(&self, appended: usize) -> std::io::Error {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "extend_from_slice: offset {} + length {appended} > capacity {}",
                self.len,
                self.capacity()
            ),
        )
    }

    /// Returns a raw pointer to the buffer's memory.
    #[must_use]
    #[inline]
    pub const fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    /// Returns a mutable raw pointer to the buffer's memory.
    #[must_use]
    pub const fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// Returns the buffer as a byte slice (up to the logical length).
    #[must_use]
    #[inline]
    pub const fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len()) }
    }

    /// Returns the buffer as a mutable byte slice (up to the logical length).
    #[must_use]
    pub const fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len()) }
    }

    /// Returns the memory key for this buffer's underlying block.
    ///
    /// `registrar_index` is the zero-based position in the pool's registrar
    /// list. Imported buffers use the `ArenaServer` list. Managed clients
    /// have no local keys and use `managed_region()` to describe allocations.
    ///
    /// # Errors
    ///
    /// Returns an error if the registrar index is not registered, or if this
    /// is an empty buffer created by [`empty`](Self::empty).
    pub fn memory_key(&self, registrar_index: usize) -> Result<MemoryKey> {
        if self.level == Self::EMPTY_LEVEL {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "memory not registered: empty buffer has no backing memory",
            ));
        }
        // SAFETY: this buffer retains the block; registrations remain immutable.
        // Borrow only that field while other threads change allocation metadata.
        unsafe { &(*self.block.as_ptr()).registrations }
            .get(registrar_index)
            .map(|r| r.memory_key())
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidInput,
                    format!("memory not registered at registrar index {registrar_index}"),
                )
            })
    }

    /// Decomposes the buffer into its raw parts without running `Drop`.
    ///
    /// Transfers a buddy leaf to the pool's internal slab layer without
    /// retaining an Arc back to the pool. Failed waiter handoffs also use this
    /// to recycle capacity iteratively instead of recursively running `Drop`.
    ///
    /// The internal `Arc<BufferPool>` reference is released here. This is
    /// safe to call while holding the pool mutex as long as the caller owns
    /// another reference to the pool (always true inside pool methods), so
    /// the decrement can never be the final one.
    pub(crate) fn into_raw_parts(self) -> (usize, usize, NonNull<BuddyBlock>) {
        debug_assert!(
            (self.level as usize) < NUM_LEVELS,
            "into_raw_parts is only valid for buddy buffers"
        );
        let this = std::mem::ManuallyDrop::new(self);
        // SAFETY: `this` is never accessed as a whole again; we move the Arc
        // out to release the pool reference without running Buffer::drop.
        let owner = unsafe { std::ptr::read(&this.owner) };
        drop(owner);
        (this.level as usize, this.index as usize, this.block)
    }

    /// Returns the remote buffer info for RDMA-style operations.
    ///
    /// The advertised `len` is the logical length (`self.len()`), defining
    /// the range available to remote operations.
    /// Callers that fill a buffer partially must call [`set_len`](Self::set_len)
    /// before exporting it to avoid advertising unused bytes.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::memory_key`].
    pub fn remote_buffer_info(&self, registrar_index: usize) -> Result<RemoteBufferInfo> {
        let key = self.memory_key(registrar_index)?;
        Ok(RemoteBufferInfo {
            key,
            addr: self.as_ptr() as u64,
            len: self.len() as u64,
        })
    }
}

#[cfg(target_os = "linux")]
impl Buffer {
    /// Removes a prefix from an imported buffer's view without moving bytes.
    /// Both length and capacity shrink by `prefix`. The registration and
    /// the claim on the original [grant](crate::managed::WriteGrant) remain
    /// live even if the resulting view is empty.
    ///
    /// # Errors
    ///
    /// Leaves the buffer unchanged if it belongs to a pool or if `prefix`
    /// exceeds its current logical length.
    pub fn trim_imported_prefix(&mut self, prefix: usize) -> Result<()> {
        let Owner::Imported { capacity, .. } = &mut self.owner else {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "expected an imported buffer",
            ));
        };
        if prefix > self.len as usize {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "prefix exceeds buffer length",
            ));
        }
        // SAFETY: prefix <= len <= capacity within the claimed allocation.
        // A one-past pointer is possible only for a zero-capacity view.
        self.ptr = unsafe { self.ptr.add(prefix) };
        self.len -= prefix as u32;
        *capacity -= prefix as u32;
        Ok(())
    }

    /// Whether this allocation belongs to this exact pool.
    #[must_use]
    pub fn belongs_to(&self, pool: &Arc<BufferPool>) -> bool {
        Arc::ptr_eq(self.owner.pool(), pool)
    }

    pub(crate) fn same_pool(&self, other: &Self) -> bool {
        self.belongs_to(other.owner.pool())
    }

    /// Describes a client allocation without exporting a pointer or key.
    /// A descriptor alone does not authorize writing the allocation.
    pub fn managed_region(&self) -> Result<crate::managed::Region> {
        if self.level != Self::EMPTY_LEVEL && matches!(self.owner, Owner::Pool(_)) {
            let memory = self.managed_memory();
            if let Some(mapping) = &memory.mapping
                && !mapping.is_window()
            {
                return Ok(crate::managed::Region {
                    arena: mapping.id,
                    offset: (self.ptr.as_ptr().addr() - memory.as_ptr().addr()) as u64,
                    len: self.len as u64,
                    grant: 0,
                });
            }
        }
        Err(Error::new(
            ErrorKind::InvalidInput,
            "expected a managed client allocation",
        ))
    }

    /// Client backing of a previously checked grant member.
    pub(crate) fn managed_memory(&self) -> &crate::AlignedMemory {
        assert!(self.level != Self::EMPTY_LEVEL && matches!(self.owner, Owner::Pool(_)));
        // SAFETY: a nonempty client allocation retains its block via the pool.
        unsafe { &(*self.block.as_ptr()).memory }
    }

    /// # Safety
    ///
    /// The claim must retain the block and own this exact, initialized
    /// region exclusively until the last imported buffer has dropped.
    pub(crate) unsafe fn imported(
        block: &BuddyBlock,
        offset: usize,
        len: usize,
        claim: Arc<crate::managed::Claim>,
    ) -> Self {
        Self {
            ptr: NonNull::new(block.memory.as_mut_ptr().wrapping_add(offset)).unwrap(),
            block: NonNull::from(block),
            len: len as u32,
            level: Self::EMPTY_LEVEL - 1,
            index: 0,
            owner: Owner::Imported {
                claim,
                capacity: len as u32,
            },
        }
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        let pool = match &self.owner {
            Owner::Pool(pool) => pool,
            #[cfg(target_os = "linux")]
            Owner::Imported { .. } => return, // The last claim releases the entire vector.
        };
        if self.level == Self::EMPTY_LEVEL {
            return;
        }
        let level = self.level as usize;
        if level < NUM_LEVELS {
            pool.return_buffer(level, self.index as usize, self.block);
        } else {
            pool.return_chunk(
                level - NUM_LEVELS,
                self.ptr,
                self.index as usize,
                self.block,
            );
        }
    }
}

impl Deref for Buffer {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl DerefMut for Buffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl AsRef<[u8]> for Buffer {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsMut<[u8]> for Buffer {
    fn as_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

impl std::fmt::Debug for Buffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Buffer")
            .field("ptr", &self.ptr)
            .field("capacity", &self.capacity())
            .field("len", &self.len)
            .field("level", &self.level)
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{BufferPool, BufferPoolBuilder};

    fn test_pool() -> Arc<BufferPool> {
        BufferPoolBuilder::new(Vec::new()).build()
    }

    #[test]
    fn fresh_buffer_capacity_is_zero_initialized() {
        let mut buffer = test_pool().allocate(1).unwrap();
        let capacity = buffer.capacity();
        assert_eq!(buffer.len(), capacity);
        assert_eq!(buffer[0], 0);

        buffer.set_len(0);
        buffer.set_len(capacity);
        assert!(buffer.iter().all(|&byte| byte == 0));
    }

    #[test]
    fn test_buffer_basic_operations() {
        let pool = test_pool();
        let mut buffer = pool.allocate(1024).unwrap();

        assert!(buffer.len() >= 1024);
        assert!(!buffer.is_empty());

        buffer[0] = 0xAB;
        buffer[1] = 0xCD;
        assert_eq!(buffer[0], 0xAB);
        assert_eq!(buffer[1], 0xCD);

        let slice = buffer.as_slice();
        assert_eq!(slice[0], 0xAB);

        buffer.as_mut_slice()[2] = 0xEF;
        assert_eq!(buffer[2], 0xEF);
    }

    #[test]
    fn test_buffer_deref() {
        let pool = test_pool();
        let mut buffer = pool.allocate(1024).unwrap();

        for (i, byte) in buffer.iter_mut().take(100).enumerate() {
            *byte = i as u8;
        }

        for i in 0..100 {
            assert_eq!(buffer[i], i as u8);
        }
    }

    #[test]
    fn take_leaves_an_empty_buffer_behind() {
        let pool = test_pool();
        let mut slot = pool.allocate(1024).unwrap();
        let pointer = slot.as_ptr();
        let taken = slot.take();
        assert_eq!(taken.as_ptr(), pointer);
        assert_eq!((slot.len(), slot.capacity()), (0, 0));
    }

    #[test]
    fn test_buffer_debug() {
        let pool = test_pool();
        let buffer = pool.allocate(1024).unwrap();

        let debug_str = format!("{buffer:?}");
        assert!(debug_str.contains("Buffer"));
        assert!(debug_str.contains("len"));
    }
}
