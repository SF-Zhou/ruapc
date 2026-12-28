//! Public pool facade and allocation orchestration.
//!
//! `allocator` owns the locked buddy state; `small` coordinates slab classes and
//! reclaimable thread caches. Device registration runs outside those locks.

use std::io::{Error, ErrorKind, Result};
use std::ptr::NonNull;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aliasable::boxed::AliasableBox;

use crate::AlignedMemory;
use crate::buddy::{BuddyBlock, LEVEL_SIZES, NUM_LEVELS, SIZE_64MIB, size_to_level};
use crate::buffer::Buffer;
use crate::completion as oneshot;
use crate::registration::MemoryRegistrar;
use crate::slab::{NUM_SLAB_CLASSES, SLAB_CLASS_SIZES, SlabClass, size_to_class};
use crate::thread_cache::CacheShard;

mod allocator;
mod builder;
#[cfg(target_os = "linux")]
mod managed;
mod small;

use allocator::{BuddyAllocator, Handoffs};
pub use builder::{BufferPoolBuilder, DEFAULT_BUFFER_POOL_MEMORY};

enum AllocationStep {
    Ready(Buffer),
    Grow,
    Wait(oneshot::Receiver<Buffer>),
}

/// Registered memory pool with slab and buddy size classes.
///
/// Manages registered blocks up to 64 MiB. Small allocations use 16 KiB, 64 KiB,
/// and 256 KiB slabs; larger allocations use 1 MiB, 4 MiB, 16 MiB, and 64 MiB
/// buddy nodes. Freed buffers are reused without clearing their contents.
pub struct BufferPool {
    max_memory: usize,
    starvation_timeout: Duration,
    slab_empty_watermark: usize,
    /// Whether the per-thread chunk cache is enabled.
    /// See [`BufferPoolBuilder::thread_cache`].
    thread_cache: bool,
    transparent_huge_pages: bool,
    /// Hint that the buddy pool has pending demand (async waiters or an
    /// active reservation). Read lock-free by the slab layer to bypass the
    /// empty-slab watermark, so that cached slabs cannot stall waiters or
    /// the anti-starvation drain. Conservatively-true is harmless.
    has_demand: AtomicBool,
    /// Monotonic hint published before installing any slab. Pools that only
    /// use buddy buffers can skip reclaiming unused slab classes and caches.
    /// Once true, retain the normal reclaim sweeps even after all slabs drain.
    may_have_slabs: AtomicBool,
    /// Slab size classes for small allocations, each behind its own mutex
    /// so small-buffer traffic does not contend on the buddy pool's mutex.
    /// Lock ordering: a slab class lock may be taken before `inner`, never
    /// after.
    slab_classes: [Mutex<SlabClass>; NUM_SLAB_CLASSES],
    /// Per-thread cache shards registered by threads that use this pool.
    /// Lock ordering: this lock and shard locks are leaves — never acquire
    /// a slab class lock or `inner` while holding them.
    thread_shards: Mutex<Vec<Arc<CacheShard>>>,
    inner: Mutex<BuddyAllocator>,
    /// Immutable registration order; dropped after all registered blocks.
    registrars: Vec<Arc<dyn MemoryRegistrar>>,
    #[cfg(target_os = "linux")]
    manager: Option<managed::Source>,
}

impl BufferPool {
    /// Creates a pool with the given registrars and default settings.
    ///
    /// Registrars are indexed in vector order. An empty vector disables registration.
    #[must_use]
    pub fn new(registrars: Vec<Arc<dyn MemoryRegistrar>>) -> Arc<Self> {
        BufferPoolBuilder::new(registrars).build()
    }

    /// Returns the capacity of a buffer allocated for `size` bytes.
    ///
    /// Uses the same size classes as [`Self::allocate`] and
    /// [`Self::async_allocate`], allowing callers to reserve a byte budget
    /// before allocating. This query does not allocate or reserve memory and
    /// does not check whether a pool has available capacity. Pool growth and
    /// registration overhead are separate from the returned buffer capacity.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidInput`] if `size` is zero or exceeds 64 MiB,
    /// matching the size validation performed by the allocation methods.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use ruapc_bufpool::BufferPool;
    ///
    /// assert_eq!(BufferPool::allocation_capacity(1).unwrap(), 16 * 1024);
    /// assert_eq!(BufferPool::allocation_capacity(256 * 1024 + 1).unwrap(), 1024 * 1024);
    /// assert!(BufferPool::allocation_capacity(0).is_err());
    /// ```
    pub fn allocation_capacity(size: usize) -> Result<usize> {
        if let Some(class) = size_to_class(size) {
            return Ok(SLAB_CLASS_SIZES[class]);
        }
        size_to_level(size)
            .map(|level| LEVEL_SIZES[level])
            .ok_or_else(|| invalid_size_error(size))
    }

    /// Returns a buffer to the pool.
    ///
    /// Called automatically when a [`Buffer`] is dropped.
    pub(crate) fn return_buffer(
        self: &Arc<Self>,
        level: usize,
        index: usize,
        block: NonNull<BuddyBlock>,
    ) {
        let mut inner = self.inner.lock().expect("BufferPool mutex poisoned");
        if inner.try_deallocate_without_waiters(self, level, index, block) {
            return;
        }
        // Create a handoff queue only when demand exists. Move the held guard
        // into the inner scope so it is released before handoffs on unwinding.
        let mut handoffs = Handoffs::default();
        {
            let mut inner = inner;
            inner.deallocate_buffer_with_waiters(self, level, index, block, &mut handoffs);
        }
        handoffs.finish(self);
    }

    /// Takes an already available buffer without growing the pool, registering
    /// memory or refilling a slab. The returned length follows [`Self::allocate`].
    /// A miss allows the caller to move blocking allocation to another thread.
    #[must_use]
    pub fn try_allocate_spare(self: &Arc<Self>, size: usize) -> Option<Buffer> {
        self.available_buffer(size_to_level(size)?, size_to_class(size))
    }

    /// Takes a buffer from installed storage, including free buddy blocks
    /// that can back a new slab. Unlike [`Self::allocate`], this skips pool
    /// growth, device registration and cache reclamation. It backs off when
    /// it observes pending demand. The returned length follows [`Self::allocate`].
    ///
    /// Use [`Self::try_allocate_spare`] to avoid slab and magazine refills too.
    #[must_use]
    pub fn try_allocate_resident(self: &Arc<Self>, size: usize) -> Option<Buffer> {
        if self.has_demand.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        let Some(class) = size_to_class(size) else {
            return self.try_allocate_spare(size);
        };
        self.try_take_chunk_fast(class).or_else(|| {
            let backing = self.available_buffer(0, None)?;
            Some(self.install_backing_and_take(class, backing))
        })
    }

    fn available_buffer(self: &Arc<Self>, level: usize, class: Option<usize>) -> Option<Buffer> {
        if let Some(class) = class {
            // Reuse returns from this thread, but a cold thread should not
            // drain a whole slab into its magazine for a single small RPC.
            crate::thread_cache::pop_cached(self, class)
                .map(|chunk| chunk.into_buffer(class, self))
                .or_else(|| self.try_take_chunk(class))
        } else {
            self.inner
                .lock()
                .unwrap()
                .try_allocate_available(level, self)
        }
    }

    /// Allocates a buffer of at least the specified size.
    ///
    /// The returned buffer may be larger than requested, rounded up to the
    /// nearest size class (16 KiB through 64 MiB; see [`BufferPool`]). Its
    /// initial logical length equals that capacity. Set the length explicitly
    /// before exposing a partially filled buffer; reused bytes are not cleared.
    /// [`Self::allocation_capacity`] reports that capacity before allocation.
    ///
    /// If the pool needs to grow, block creation and device
    /// registration run on the calling thread, outside the pool mutex.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `size` is 0 or exceeds 64 MiB
    /// - Memory limit has been reached
    /// - Backing allocation or device registration fails
    pub fn allocate(self: &Arc<Self>, size: usize) -> Result<Buffer> {
        #[cfg(target_os = "linux")]
        if let Some(manager) = &self.manager {
            return match self.managed_allocation(manager, size, false)? {
                AllocationStep::Ready(buffer) => Ok(buffer),
                _ => unreachable!("synchronous managed allocations never queue"),
            };
        }
        if let Some(class) = size_to_class(size) {
            if let Some(buffer) = self.try_take_chunk_fast(class) {
                return Ok(buffer);
            }
            let backing = self.allocate_buddy(0)?;
            return Ok(self.install_backing_and_take(class, backing));
        }

        let level = size_to_level(size).ok_or_else(|| invalid_size_error(size))?;
        self.allocate_buddy(level)
    }

    fn allocate_buddy(self: &Arc<Self>, level: usize) -> Result<Buffer> {
        {
            let mut inner = self.inner.lock().expect("BufferPool mutex poisoned");
            if let Some(buffer) = inner.try_allocate_available(level, self) {
                return Ok(buffer);
            }
        }
        match self.prepare_allocation(level, false)? {
            AllocationStep::Ready(buffer) => Ok(buffer),
            AllocationStep::Grow => self.grow_and_allocate(level),
            AllocationStep::Wait(_) => unreachable!("synchronous allocations never queue"),
        }
    }

    /// Allocates a buffer asynchronously.
    ///
    /// At the pool's local limit, waits for reusable capacity. The freeing
    /// task allocates on behalf of the waiter and sends the buffer directly
    /// to it, so concurrent [`Self::allocate`] calls cannot take that buffer.
    ///
    /// Waiting needs no async runtime. Like [`Self::allocate`], growth and
    /// registration run outside the pool mutex and can block the calling thread.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `size` is 0 or exceeds 64 MiB
    /// - Backing allocation or device registration fails
    /// - Managed arenas cannot fit a contiguous buffer of the requested size
    /// - The server's shared staging budget refuses growth (`OutOfMemory`)
    pub async fn async_allocate(self: &Arc<Self>, size: usize) -> Result<Buffer> {
        #[cfg(target_os = "linux")]
        if let Some(manager) = &self.manager {
            loop {
                match self.managed_allocation(manager, size, true)? {
                    AllocationStep::Ready(buffer) => return Ok(buffer),
                    AllocationStep::Wait(receiver) => {
                        if let Ok(buffer) = receiver.await {
                            return Ok(self.finish_managed(size_to_class(size), buffer));
                        }
                    }
                    AllocationStep::Grow => unreachable!("managed growth is serialized"),
                }
            }
        }
        if let Some(class) = size_to_class(size) {
            if let Some(buffer) = self.try_take_chunk_fast(class) {
                return Ok(buffer);
            }
            let backing = self.async_allocate_buddy(0).await?;
            return Ok(self.install_backing_and_take(class, backing));
        }

        let level = size_to_level(size).ok_or_else(|| invalid_size_error(size))?;
        self.async_allocate_buddy(level).await
    }

    async fn async_allocate_buddy(self: &Arc<Self>, level: usize) -> Result<Buffer> {
        loop {
            {
                let mut inner = self.inner.lock().expect("BufferPool mutex poisoned");
                if let Some(buffer) = inner.try_allocate_available(level, self) {
                    return Ok(buffer);
                }
            }
            match self.prepare_allocation(level, true)? {
                AllocationStep::Ready(buffer) => return Ok(buffer),
                AllocationStep::Grow => return self.grow_and_allocate(level),
                AllocationStep::Wait(receiver) => {
                    // Direct handoff wins the race against competing allocations.
                    if let Ok(buffer) = receiver.await {
                        return Ok(buffer);
                    }
                }
            }
        }
    }

    /// Reclaims cached capacity, reserves growth, or queues a waiter.
    /// The final capacity check and waiter registration share a lock.
    fn prepare_allocation(self: &Arc<Self>, level: usize, wait: bool) -> Result<AllocationStep> {
        self.reclaim_cached_capacity();

        let step = self.with_allocator(|inner, handoffs| {
            if let Some(buffer) = inner.try_allocate_local(level, self, handoffs) {
                return Ok(AllocationStep::Ready(buffer));
            }
            if inner.try_reserve_block(self.max_memory) {
                Ok(AllocationStep::Grow)
            } else if wait {
                Ok(AllocationStep::Wait(inner.wait_for(level, self)))
            } else {
                Err(Error::new(ErrorKind::OutOfMemory, "memory limit reached"))
            }
        })?;

        if matches!(step, AllocationStep::Wait(_)) {
            // A concurrent free either observes registered demand or is captured
            // by this sweep. Idle threads cannot strand cached chunks while we wait.
            self.reclaim_cached_capacity();
        }
        Ok(step)
    }

    /// Completes an already reserved growth without holding the pool lock during
    /// system allocation/device registration. The grower claims its buffer before
    /// handing remaining capacity to waiters queued during registration.
    fn grow_and_allocate(self: &Arc<Self>, level: usize) -> Result<Buffer> {
        let block = self.create_block_or_release()?;
        self.with_allocator(|inner, handoffs| {
            inner.install_block(block);
            let buffer = inner.try_allocate_local(level, self, handoffs);
            inner.serve_waiters(self, handoffs);
            buffer.ok_or_else(|| Error::other("fresh block did not satisfy reserved allocation"))
        })
    }

    /// Keeps channel sends, sender destruction and user wakers outside the
    /// allocator lock. The handoff queue outlives the guard even during unwinding.
    fn with_allocator<T>(
        self: &Arc<Self>,
        operation: impl FnOnce(&mut BuddyAllocator, &mut Handoffs) -> T,
    ) -> T {
        let mut handoffs = Handoffs::default();
        let result = {
            let mut inner = self.inner.lock().expect("BufferPool mutex poisoned");
            operation(&mut inner, &mut handoffs)
        };
        handoffs.finish(self);
        result
    }

    /// Creates and registers a new 64 MiB block. Requires a prior successful
    /// [`BuddyAllocator::try_reserve_block`]; releases the reservation on failure.
    ///
    /// This is deliberately *not* called with the pool mutex held: memory
    /// allocation and device registration (e.g. `ibv_reg_mr`) can take
    /// milliseconds and must not stall concurrent allocations and frees.
    fn create_block_or_release(&self) -> Result<AliasableBox<BuddyBlock>> {
        let create = || -> Result<AliasableBox<BuddyBlock>> {
            let aligned = Arc::new(AlignedMemory::with_thp(
                SIZE_64MIB,
                self.transparent_huge_pages,
            )?);
            let mut registrations = Vec::with_capacity(self.registrars.len());
            for registrar in &self.registrars {
                registrations.push(registrar.register(&aligned)?);
            }
            Ok(BuddyBlock::new(aligned, registrations))
        };
        create().inspect_err(|_| {
            self.inner
                .lock()
                .expect("BufferPool mutex poisoned")
                .allocated_memory -= SIZE_64MIB;
        })
    }

    /// Returns the current amount of budgeted memory in bytes.
    ///
    /// This includes installed blocks, pending growth reservations and
    /// staging blocks awaiting a retirement acknowledgement.
    pub fn allocated_memory(&self) -> usize {
        self.inner
            .lock()
            .expect("BufferPool mutex poisoned")
            .allocated_memory
    }

    /// Returns the maximum memory limit in bytes.
    pub const fn max_memory(&self) -> usize {
        self.max_memory
    }

    /// Free-list buddy nodes in size order: 1, 4, 16, and 64 MiB.
    /// Counts free children at their current level until they merge.
    /// Excludes memory owned by the slab layer.
    pub fn free_counts(&self) -> [usize; NUM_LEVELS] {
        let inner = self.inner.lock().expect("BufferPool mutex poisoned");
        std::array::from_fn(|i| inner.free_lists[i].len())
    }

    /// Returns the number of deferred (pending-merge) buddy quads at each level.
    ///
    /// `pending_counts()[L]` is the number of split parents at level `L` whose
    /// 4 children are all free but whose merge has been deferred (lazy buddy).
    /// Level 0 is always 0.
    pub fn pending_counts(&self) -> [usize; NUM_LEVELS] {
        let inner = self.inner.lock().expect("BufferPool mutex poisoned");
        std::array::from_fn(|i| inner.pending_lists[i].len())
    }

    /// Free chunks in shared slabs, ordered as 16 KiB, 64 KiB, and 256 KiB.
    /// Excludes chunks retained in thread caches.
    pub fn slab_free_counts(&self) -> [usize; NUM_SLAB_CLASSES] {
        std::array::from_fn(|class| {
            self.slab_classes[class]
                .lock()
                .expect("SlabClass mutex poisoned")
                .free_chunks()
        })
    }
}

impl std::fmt::Debug for BufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let blocks = self
            .inner
            .lock()
            .expect("BufferPool mutex poisoned")
            .blocks
            .len();
        f.debug_struct("BufferPool")
            .field("allocated_memory", &self.allocated_memory())
            .field("max_memory", &self.max_memory)
            .field("blocks", &blocks)
            .finish_non_exhaustive()
    }
}

fn invalid_size_error(size: usize) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        format!("invalid size: {size} (must be 1-67108864 bytes)"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buddy::{LEVEL_SIZES, SIZE_1MIB};
    use std::pin::pin;

    fn test_pool() -> Arc<BufferPool> {
        BufferPoolBuilder::new(Vec::new()).build()
    }

    fn test_pool_with_max(max: usize) -> Arc<BufferPool> {
        BufferPoolBuilder::new(Vec::new()).max_memory(max).build()
    }

    #[test]
    fn test_pool_builder_defaults() {
        let pool = test_pool();
        assert!(!pool.transparent_huge_pages);
    }

    #[test]
    fn pool_thp_opt_in_zeroes_new_blocks_and_preserves_reused_bytes() {
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .transparent_huge_pages(true)
            .build();
        assert!(pool.transparent_huge_pages);
        let mut block = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(block.len(), SIZE_64MIB);
        assert_eq!(block[SIZE_64MIB - 1], 0);
        block[SIZE_64MIB - 1] = 42;
        drop(block);
        let reused = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(reused[SIZE_64MIB - 1], 42);
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);
    }

    #[test]
    fn resident_allocations_reuse_installed_backing_without_growth() {
        let pool = test_pool_with_max(2 * SIZE_64MIB);
        for size in [0, 1, SIZE_1MIB, SIZE_64MIB + 1] {
            assert!(pool.try_allocate_resident(size).is_none());
        }
        assert_eq!(pool.allocated_memory(), 0);
        let root = pool.allocate(SIZE_64MIB).unwrap();
        assert!(pool.try_allocate_resident(1).is_none());
        drop(root);
        assert!(pool.try_allocate_spare(1).is_none());
        let chunk = pool.try_allocate_resident(1).unwrap();
        assert_eq!(chunk.len(), SLAB_CLASS_SIZES[0]);
        let buddy = pool.try_allocate_resident(SIZE_1MIB).unwrap();
        assert_eq!(buddy.len(), SIZE_1MIB);
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);
    }

    #[test]
    fn resident_allocations_back_off_while_a_waiter_needs_the_slab() {
        use std::task::{Context, Poll, Waker};

        let pool = test_pool_with_max(SIZE_64MIB);
        let chunk = pool.allocate(1).unwrap();
        let mut waiting = pin!(pool.async_allocate(SIZE_64MIB));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        // An unused chunk could keep this slab alive after the last holder
        // drops it. Leave its backing available for the whole-block waiter.
        assert!(pool.slab_free_counts()[0] > 0);
        assert!(pool.try_allocate_resident(1).is_none());
        drop(chunk);
        let Poll::Ready(Ok(block)) = waiting.as_mut().poll(&mut cx) else {
            panic!("the waiter should have received the whole block");
        };
        drop(block);
        assert!(pool.try_allocate_resident(1).is_some());
    }

    #[test]
    fn test_simple_allocation() {
        let pool = test_pool();
        let buffer = pool.allocate(SIZE_1MIB).unwrap();
        assert_eq!(buffer.len(), SIZE_1MIB);
    }

    #[test]
    fn test_allocation_sizes() {
        let pool = test_pool();

        // Small sizes are served by the slab layer.
        let s1 = pool.allocate(1).unwrap();
        assert_eq!(s1.len(), 16 * 1024);

        let s1b = pool.allocate(16 * 1024 + 1).unwrap();
        assert_eq!(s1b.len(), 64 * 1024);

        let s2 = pool.allocate(64 * 1024).unwrap();
        assert_eq!(s2.len(), 64 * 1024);

        let s3 = pool.allocate(64 * 1024 + 1).unwrap();
        assert_eq!(s3.len(), 256 * 1024);

        let s4 = pool.allocate(256 * 1024).unwrap();
        assert_eq!(s4.len(), 256 * 1024);

        // Larger sizes go to the buddy allocator.
        let b1 = pool.allocate(256 * 1024 + 1).unwrap();
        assert_eq!(b1.len(), SIZE_1MIB);

        let b2 = pool.allocate(SIZE_1MIB + 1).unwrap();
        assert_eq!(b2.len(), LEVEL_SIZES[1]);

        let b3 = pool.allocate(LEVEL_SIZES[1] + 1).unwrap();
        assert_eq!(b3.len(), LEVEL_SIZES[2]);

        let b4 = pool.allocate(LEVEL_SIZES[2] + 1).unwrap();
        assert_eq!(b4.len(), LEVEL_SIZES[3]);
    }

    #[test]
    fn allocation_capacity_matches_real_buffers_at_size_class_boundaries() {
        let pool = test_pool();
        let capacities = [
            16 * 1024,
            64 * 1024,
            256 * 1024,
            1024 * 1024,
            4 * 1024 * 1024,
            16 * 1024 * 1024,
            64 * 1024 * 1024,
        ];
        let mut previous = 0;
        for capacity in capacities {
            for size in [previous + 1, capacity - 1, capacity] {
                assert_eq!(BufferPool::allocation_capacity(size).unwrap(), capacity);
                let buffer = pool.allocate(size).unwrap();
                assert_eq!(buffer.capacity(), capacity, "allocation for {size} bytes");
            }
            previous = capacity;
        }
    }

    #[test]
    fn allocation_capacity_rejects_the_same_sizes_as_allocate() {
        let pool = test_pool();
        for size in [0, SIZE_64MIB + 1, usize::MAX] {
            let predicted = BufferPool::allocation_capacity(size).unwrap_err();
            let allocated = pool.allocate(size).unwrap_err();
            assert_eq!(predicted.kind(), ErrorKind::InvalidInput);
            assert_eq!(predicted.kind(), allocated.kind());
            assert_eq!(predicted.to_string(), allocated.to_string());
        }
        assert_eq!(pool.allocated_memory(), 0);
    }

    #[test]
    fn test_allocation_reuse() {
        let pool = test_pool_with_max(SIZE_64MIB);

        let addr1 = {
            let buffer = pool.allocate(SIZE_1MIB).unwrap();
            buffer.as_ptr() as usize
        };

        let buffer2 = pool.allocate(SIZE_1MIB).unwrap();
        let addr2 = buffer2.as_ptr() as usize;

        assert!(addr1 > 0);
        assert!(addr2 > 0);
    }

    #[test]
    fn test_memory_limit_sync() {
        let pool = test_pool_with_max(SIZE_64MIB);

        let _b1 = pool.allocate(SIZE_64MIB).unwrap();

        let result = pool.allocate(SIZE_1MIB);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), ErrorKind::OutOfMemory);
    }

    #[test]
    fn test_invalid_size() {
        let pool = test_pool();

        let result = pool.allocate(0);
        assert!(result.is_err());

        let result = pool.allocate(SIZE_64MIB + 1);
        assert!(result.is_err());
    }

    #[test]
    fn test_buddy_splitting() {
        let pool = test_pool_with_max(SIZE_64MIB);

        let buffers: Vec<_> = (0..64).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();

        assert_eq!(buffers.len(), 64);

        let base = buffers[0].as_ptr() as usize;
        for buf in &buffers {
            let addr = buf.as_ptr() as usize;
            assert!(addr >= base - SIZE_64MIB && addr < base + SIZE_64MIB);
            assert_eq!(buf.len(), SIZE_1MIB);
        }
    }

    #[test]
    fn test_buddy_merging() {
        let pool = test_pool_with_max(SIZE_64MIB);

        let b1 = pool.allocate(LEVEL_SIZES[2]).unwrap();
        let b2 = pool.allocate(LEVEL_SIZES[2]).unwrap();
        let b3 = pool.allocate(LEVEL_SIZES[2]).unwrap();
        let b4 = pool.allocate(LEVEL_SIZES[2]).unwrap();

        assert!(pool.allocate(SIZE_1MIB).is_err());

        drop(b1);
        drop(b2);
        drop(b3);
        drop(b4);

        let b5 = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(b5.len(), SIZE_64MIB);
    }

    #[tokio::test]
    async fn test_async_allocation() {
        let pool = test_pool();
        let buffer = pool.async_allocate(SIZE_1MIB).await.unwrap();
        assert_eq!(buffer.len(), SIZE_1MIB);
    }

    #[tokio::test]
    async fn test_async_allocation_waiting() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = test_pool_with_max(SIZE_64MIB);

        let buffer = pool.async_allocate(SIZE_64MIB).await.unwrap();

        let pool_clone = pool.clone();

        let handle = tokio::spawn(async move { pool_clone.async_allocate(SIZE_1MIB).await });

        tokio::time::sleep(Duration::from_millis(10)).await;

        drop(buffer);

        let result = timeout(Duration::from_secs(1), handle).await;
        assert!(result.is_ok());
        let buffer = result.unwrap().unwrap().unwrap();
        assert_eq!(buffer.len(), SIZE_1MIB);
    }

    #[tokio::test]
    async fn test_pool_stats() {
        let pool = test_pool_with_max(SIZE_64MIB * 2);

        assert_eq!(pool.allocated_memory(), 0);
        assert_eq!(pool.max_memory(), SIZE_64MIB * 2);

        let _buffer = pool.async_allocate(SIZE_1MIB).await.unwrap();
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);
    }

    #[test]
    fn test_buffer_write_read() {
        let pool = test_pool();
        let mut buffer = pool.allocate(SIZE_1MIB).unwrap();

        for (i, byte) in buffer.iter_mut().enumerate() {
            *byte = (i % 256) as u8;
        }

        for (i, byte) in buffer.iter().enumerate() {
            assert_eq!(*byte, (i % 256) as u8);
        }
    }

    #[test]
    fn test_multiple_pools() {
        let pool1 = test_pool_with_max(SIZE_64MIB);
        let pool2 = test_pool_with_max(SIZE_64MIB);

        let b1 = pool1.allocate(SIZE_64MIB).unwrap();
        let b2 = pool2.allocate(SIZE_64MIB).unwrap();

        assert_eq!(b1.len(), SIZE_64MIB);
        assert_eq!(b2.len(), SIZE_64MIB);
    }

    #[test]
    fn test_lazy_merge_keeps_nodes_below_watermark() {
        // High watermarks: merging on free is always deferred.
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .merge_watermarks([64, 16, 4, 0])
            .build();

        let buffer = pool.allocate(SIZE_1MIB).unwrap();
        // Splitting 64MiB down to 1MiB leaves 3 free nodes at each level.
        assert_eq!(pool.free_counts(), [3, 3, 3, 0]);
        assert_eq!(pool.pending_counts(), [0, 0, 0, 0]);

        drop(buffer);
        // Lazy merge: the freed node stays at level 0 instead of merging
        // back up to the root; its parent is tracked as a pending quad.
        assert_eq!(pool.free_counts(), [4, 3, 3, 0]);
        assert_eq!(pool.pending_counts(), [0, 1, 0, 0]);

        // Same-size reallocation is served without any split, and the
        // broken quad leaves the pending list.
        let _buffer = pool.allocate(SIZE_1MIB).unwrap();
        assert_eq!(pool.free_counts(), [3, 3, 3, 0]);
        assert_eq!(pool.pending_counts(), [0, 0, 0, 0]);
    }

    #[test]
    fn test_zero_watermarks_restore_eager_merge() {
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .merge_watermarks([0, 0, 0, 0])
            .build();

        let buffer = pool.allocate(SIZE_1MIB).unwrap();
        assert_eq!(pool.free_counts(), [3, 3, 3, 0]);

        drop(buffer);
        // Eager merge: everything coalesces back to the 64MiB root.
        assert_eq!(pool.free_counts(), [0, 0, 0, 1]);
    }

    #[test]
    fn test_demand_driven_coalescing_on_alloc() {
        // Max memory allows two blocks, so this also verifies that deferred
        // quads are coalesced and reused instead of growing the pool.
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB * 2)
            .merge_watermarks([64, 16, 4, 0])
            .build();

        let buffer = pool.allocate(SIZE_1MIB).unwrap();
        drop(buffer);
        assert_eq!(pool.free_counts(), [4, 3, 3, 0]);
        assert_eq!(pool.pending_counts(), [0, 1, 0, 0]);
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);

        // No free 64MiB node exists; demand-driven coalescing must rebuild
        // the root from the pending quads (cascading up all three levels)
        // rather than allocating a second block.
        let big = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(big.len(), SIZE_64MIB);
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);
        assert_eq!(pool.free_counts(), [0, 0, 0, 0]);
        assert_eq!(pool.pending_counts(), [0, 0, 0, 0]);
    }

    #[test]
    fn test_coalescing_is_minimal_and_on_demand() {
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .merge_watermarks([64, 16, 4, 0])
            .build();

        // Occupy four full level-1 quads with 1MiB buffers and drain level 2,
        // so that only deferred level-0 nodes remain after dropping.
        let small: Vec<_> = (0..16).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
        let _large: Vec<_> = (0..3)
            .map(|_| pool.allocate(LEVEL_SIZES[2]).unwrap())
            .collect();
        assert_eq!(pool.free_counts(), [0, 0, 0, 0]);

        drop(small);
        // Lazy merge keeps all 16 freed nodes at level 0; the 4 complete
        // quads are tracked on the pending list.
        assert_eq!(pool.free_counts(), [16, 0, 0, 0]);
        assert_eq!(pool.pending_counts(), [0, 4, 0, 0]);

        // A 4MiB allocation cannot be served directly; demand-driven
        // coalescing merges exactly ONE pending quad (early exit) and keeps
        // the rest deferred at level 0 for future small allocations.
        let b = pool.allocate(LEVEL_SIZES[1]).unwrap();
        assert_eq!(b.len(), LEVEL_SIZES[1]);
        assert_eq!(pool.free_counts(), [12, 0, 0, 0]);
        assert_eq!(pool.pending_counts(), [0, 3, 0, 0]);
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);

        // Each further 4MiB demand consumes exactly one more pending quad.
        let b2 = pool.allocate(LEVEL_SIZES[1]).unwrap();
        assert_eq!(b2.len(), LEVEL_SIZES[1]);
        assert_eq!(pool.free_counts(), [8, 0, 0, 0]);
        assert_eq!(pool.pending_counts(), [0, 2, 0, 0]);
    }

    #[tokio::test]
    async fn test_waiter_triggers_merge_on_free() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .merge_watermarks([64, 16, 4, 0])
            .build();

        let buffers: Vec<_> = (0..4)
            .map(|_| pool.allocate(LEVEL_SIZES[2]).unwrap())
            .collect();

        let pool_clone = pool.clone();
        let handle = tokio::spawn(async move { pool_clone.async_allocate(SIZE_64MIB).await });
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Freeing with a 64MiB waiter present must force merging despite the
        // high watermarks (demand-driven path in should_merge).
        drop(buffers);

        let result = timeout(Duration::from_secs(1), handle).await;
        let buffer = result.unwrap().unwrap().unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[test]
    fn test_lazy_merge_randomized_stress() {
        // Random alloc/free mix across all levels; debug_asserts in
        // try_merge/coalesce_pending/demote_pending_parent verify the
        // pending-list invariant on every transition.
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB * 4)
            .merge_watermarks([4, 2, 1, 0])
            .build();

        let mut held: Vec<Buffer> = Vec::new();
        let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (rng >> 33) as usize
        };

        for _ in 0..10_000 {
            let r = next();
            if r % 100 < 60 || held.is_empty() {
                let level = [0, 0, 0, 1, 1, 2, 3][next() % 7];
                if let Ok(buffer) = pool.allocate(LEVEL_SIZES[level]) {
                    held.push(buffer);
                }
            } else {
                held.swap_remove(next() % held.len());
            }
        }

        drop(held);
        // Full drain: everything must be reachable again via coalescing.
        let all: Vec<_> = (0..4).map(|_| pool.allocate(SIZE_64MIB).unwrap()).collect();
        assert_eq!(all.len(), 4);
        assert_eq!(pool.free_counts(), [0, 0, 0, 0]);
        assert_eq!(pool.pending_counts(), [0, 0, 0, 0]);
    }

    #[test]
    fn test_concurrent_allocation_and_growth() {
        // Many threads allocate and free concurrently, forcing concurrent
        // pool growth (block creation happens outside the pool mutex).
        let pool = test_pool_with_max(SIZE_64MIB * 16);
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    let mut held = Vec::new();
                    for i in 0..500 {
                        let level = (t + i) % 3;
                        match pool.allocate(LEVEL_SIZES[level]) {
                            Ok(buffer) => held.push(buffer),
                            Err(e) => assert_eq!(e.kind(), ErrorKind::OutOfMemory),
                        }
                        if i % 3 == 0 {
                            held.clear();
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }

        // Budget must never be exceeded, even with racing growers.
        assert!(pool.allocated_memory() <= pool.max_memory());

        // With everything freed, the pool must be fully recoverable.
        let blocks = pool.allocated_memory() / SIZE_64MIB;
        let all: Vec<_> = (0..blocks)
            .map(|_| pool.allocate(SIZE_64MIB).unwrap())
            .collect();
        assert_eq!(all.len(), blocks);
    }

    #[tokio::test]
    async fn test_handoff_serves_multiple_waiters_from_one_free() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();

        // Queue 4 waiters for 16MiB each; the pool is exhausted.
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.async_allocate(LEVEL_SIZES[2]).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(20)).await;

        // A single free must hand capacity to ALL of them (the old
        // notify-one design would wake only one and strand the rest).
        drop(held);

        for handle in handles {
            let buffer = timeout(Duration::from_secs(1), handle)
                .await
                .expect("waiter starved: free did not serve all waiters")
                .unwrap()
                .unwrap();
            assert_eq!(buffer.len(), LEVEL_SIZES[2]);
        }
    }

    /// Both wake and waker destruction are extension points: either can call back
    /// into the pool synchronously, even when the allocation future is not polled.
    struct ReentrantPoolWaker {
        pool: std::sync::Weak<BufferPool>,
        wakes: Arc<std::sync::atomic::AtomicUsize>,
        drops: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl ReentrantPoolWaker {
        fn check_unlocked(&self) {
            if let Some(pool) = self.pool.upgrade() {
                assert!(
                    pool.inner.try_lock().is_ok(),
                    "waker ran under allocator lock"
                );
                assert!(
                    pool.slab_classes
                        .iter()
                        .all(|class| class.try_lock().is_ok()),
                    "waker ran under slab lock"
                );
                assert!(pool.thread_shards.try_lock().is_ok());
                // Exercise actual synchronous re-entry after checking, so failures
                // report an assertion instead of leaving the test deadlocked.
                assert_eq!(pool.allocated_memory(), SIZE_64MIB);
            }
        }
    }

    impl std::task::Wake for ReentrantPoolWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.check_unlocked();
            self.wakes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl Drop for ReentrantPoolWaker {
        fn drop(&mut self) {
            self.check_unlocked();
            self.drops
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[test]
    fn test_handoff_waker_can_reenter_pool_without_runtime() {
        use std::future::Future;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Waker};

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();
        let wakes = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let waker = Waker::from(Arc::new(ReentrantPoolWaker {
            pool: Arc::downgrade(&pool),
            wakes: Arc::clone(&wakes),
            drops: Arc::clone(&drops),
        }));
        let mut waiting = pin!(pool.async_allocate(SIZE_64MIB));
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);

        drop(held);
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        // Capacity was assigned under the lock before the callback ran.
        assert!(pool.allocate(SIZE_64MIB).is_err());
        let std::task::Poll::Ready(Ok(buffer)) = waiting
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("assigned buffer was not delivered");
        };
        drop(buffer);
        assert!(pool.allocate(SIZE_64MIB).is_ok());
    }

    #[test]
    fn closed_reservation_is_reclaimed_without_repeating_wake() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Waker};

        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .starvation_timeout(Duration::ZERO)
            .build();
        let mut held: Vec<_> = (0..64).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
        let mut receiver = pool.with_allocator(|inner, _| inner.wait_for(3, &pool));
        let wakes = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let waker = Waker::from(Arc::new(ReentrantPoolWaker {
            pool: Arc::downgrade(&pool),
            wakes: Arc::clone(&wakes),
            drops: Arc::clone(&drops),
        }));
        assert!(
            Pin::new(&mut receiver)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        // The first free activates a reservation and absorbs its sole free leaf.
        drop(held.pop());
        assert_eq!(pool.free_counts(), [0; NUM_LEVELS]);
        receiver.close();
        // Closing takes and wakes the registered waker outside the channel lock.
        // Its callback and destruction may re-enter the pool immediately.
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        // Reclaiming the cancelled reservation releases its sender without
        // repeating the notification already delivered by close.
        let recovered = pool.allocate(SIZE_1MIB).unwrap();
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        drop(recovered);
        drop(held);
        assert!(pool.allocate(SIZE_64MIB).is_ok());
    }

    #[test]
    fn test_handoff_cancellation_after_assignment_serves_next_waiter() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();
        let mut first = Box::pin(pool.async_allocate(SIZE_64MIB));
        let mut second = pin!(pool.async_allocate(SIZE_64MIB));
        let mut context = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut context).is_pending());
        assert!(second.as_mut().poll(&mut context).is_pending());

        // Pause exactly between assigning capacity under the mutex and sending it.
        let (level, index, block) = held.into_raw_parts();
        let mut handoffs = Handoffs::default();
        {
            let mut inner = pool.inner.lock().unwrap();
            inner.deallocate_buffer(&pool, level, index, block, &mut handoffs);
        }
        assert!(pool.allocate(SIZE_64MIB).is_err());
        drop(first);
        handoffs.finish(&pool);
        let Poll::Ready(Ok(buffer)) = second.as_mut().poll(&mut context) else {
            panic!("cancelled handoff stranded capacity ahead of the next waiter");
        };
        drop(buffer);
        assert!(pool.allocate(SIZE_64MIB).is_ok());
    }

    #[test]
    fn cancelled_overflow_handoff_recycles_capacity_to_next_waiter() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();
        let mut waiting: Vec<_> = (0..5)
            .map(|_| Box::pin(pool.async_allocate(LEVEL_SIZES[2])))
            .collect();
        let mut context = Context::from_waker(Waker::noop());
        for waiter in &mut waiting {
            assert!(waiter.as_mut().poll(&mut context).is_pending());
        }

        // One return assigns four chunks before any notification is delivered.
        // Cancel the first recipient while its peers still await that delivery.
        let (level, index, block) = held.into_raw_parts();
        let mut handoffs = Handoffs::default();
        {
            let mut inner = pool.inner.lock().unwrap();
            inner.deallocate_buffer(&pool, level, index, block, &mut handoffs);
        }
        assert!(pool.allocate(LEVEL_SIZES[2]).is_err());
        drop(waiting.remove(0));
        handoffs.finish(&pool);

        // The three already assigned recipients and the fifth queued waiter must
        // all receive distinct buffers, including the cancelled recipient's space.
        let mut received = Vec::new();
        for waiter in &mut waiting {
            let Poll::Ready(Ok(buffer)) = waiter.as_mut().poll(&mut context) else {
                panic!("cancelled overflow handoff stranded a live waiter");
            };
            assert_eq!(buffer.len(), LEVEL_SIZES[2]);
            received.push(buffer);
        }
        let mut regions: Vec<_> = received
            .iter()
            .map(|buffer| {
                let start = buffer.as_ptr() as usize;
                (start, start.checked_add(buffer.len()).unwrap())
            })
            .collect();
        regions.sort_unstable();
        for pair in regions.windows(2) {
            assert!(pair[0].1 <= pair[1].0, "handoff buffers overlap");
        }
        drop(received);
        assert!(pool.allocate(SIZE_64MIB).is_ok());
    }

    #[test]
    fn test_handoff_skips_long_cancelled_queue() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..8192 {
            let mut cancelled = pin!(pool.async_allocate(SIZE_64MIB));
            assert!(cancelled.as_mut().poll(&mut context).is_pending());
        }
        let mut waiting = pin!(pool.async_allocate(SIZE_64MIB));
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        drop(held);
        let Poll::Ready(Ok(buffer)) = waiting.as_mut().poll(&mut context) else {
            panic!("cancelled queue blocked the live waiter");
        };
        drop(buffer);
        assert!(pool.allocate(SIZE_64MIB).is_ok());
    }

    #[test]
    fn test_handoff_send_races_receiver_cancellation() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let pool = test_pool_with_max(SIZE_64MIB);
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let (sender, incoming) = std::sync::mpsc::sync_channel(0);
            let barrier = &barrier;
            scope.spawn(move || {
                for buffer in incoming {
                    barrier.wait();
                    drop(buffer);
                    barrier.wait();
                }
            });
            for _ in 0..512 {
                let held = pool.allocate(SIZE_64MIB).unwrap();
                let mut waiting = Box::pin(pool.async_allocate(SIZE_64MIB));
                assert!(
                    waiting
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                sender.send(held).unwrap();
                barrier.wait();
                drop(waiting);
                barrier.wait();
                assert!(
                    pool.allocate(SIZE_64MIB).is_ok(),
                    "cancel/send race leaked capacity"
                );
            }
        });
    }

    #[tokio::test]
    async fn test_handoff_cancelled_waiter_returns_buffer() {
        use std::time::Duration;

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();

        // Register a waiter, then cancel it before capacity arrives.
        let waiter = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(SIZE_1MIB).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        waiter.abort();
        tokio::time::sleep(Duration::from_millis(20)).await;

        // The free must skip the cancelled waiter without stranding capacity.
        drop(held);

        // The full 64MiB must be recoverable again.
        let buffer = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[tokio::test]
    async fn test_handoff_mixed_sizes_smallest_first() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();

        // One large and several small waiters; one 64MiB free fits them all.
        let big = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(LEVEL_SIZES[2]).await })
        };
        let smalls: Vec<_> = (0..3)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.async_allocate(SIZE_1MIB).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(20)).await;

        drop(held);

        for handle in smalls.into_iter().chain(std::iter::once(big)) {
            let buffer = timeout(Duration::from_secs(1), handle)
                .await
                .expect("waiter starved")
                .unwrap()
                .unwrap();
            assert!(!buffer.is_empty());
        }
    }

    #[tokio::test]
    async fn test_starving_waiter_reservation_drains_and_blocks_theft() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .starvation_timeout(Duration::from_millis(10))
            .build();

        // Fill the pool with 64 small buffers, then queue a 64MiB waiter.
        let mut held: Vec<_> = (0..64).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
        let waiter = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(SIZE_64MIB).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;

        // The first free after the timeout activates the reservation.
        held.pop();
        // From now on, freed capacity is absorbed by the reservation:
        // fast-path allocations must NOT be able to steal it. (Without the
        // reservation this allocate would succeed and the waiter would
        // starve for as long as the churn continues.)
        assert!(pool.allocate(SIZE_1MIB).is_err());

        // Drain the rest; every free flows to the reserved waiter.
        held.clear();
        let buffer = timeout(Duration::from_secs(1), waiter)
            .await
            .expect("64MiB waiter starved despite reservation")
            .unwrap()
            .unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[tokio::test]
    async fn test_starving_waiter_priority_over_later_small_waiters() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .starvation_timeout(Duration::from_millis(10))
            .build();

        let held = pool.allocate(SIZE_64MIB).unwrap();

        // A large waiter queues first and ages past the timeout...
        let big = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(SIZE_64MIB).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;

        // ...then small waiters arrive. Under plain smallest-first they
        // would carve up the freed 64MiB and strand the large waiter.
        let smalls: Vec<_> = (0..3)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.async_allocate(SIZE_1MIB).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(20)).await;

        drop(held);

        // The aged large waiter must win the freed 64MiB.
        let big_buffer = timeout(Duration::from_secs(1), big)
            .await
            .expect("aged 64MiB waiter lost to later small waiters")
            .unwrap()
            .unwrap();
        assert_eq!(big_buffer.len(), SIZE_64MIB);

        // Releasing it then serves the small waiters normally.
        drop(big_buffer);
        for handle in smalls {
            let buffer = timeout(Duration::from_secs(1), handle)
                .await
                .expect("small waiter starved")
                .unwrap()
                .unwrap();
            assert_eq!(buffer.len(), SIZE_1MIB);
        }
    }

    #[tokio::test]
    async fn test_cancelled_reserved_waiter_releases_absorbed_capacity() {
        use std::time::Duration;

        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .starvation_timeout(Duration::from_millis(10))
            .build();

        let mut held: Vec<_> = (0..64).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
        let waiter = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(SIZE_64MIB).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Activate the reservation and drain part of the pool into it.
        for _ in 0..16 {
            held.pop();
        }
        assert!(pool.allocate(SIZE_1MIB).is_err());

        // Cancel the reserved waiter; the next free detects the cancellation
        // and releases all absorbed capacity back to the pool.
        waiter.abort();
        tokio::time::sleep(Duration::from_millis(20)).await;
        held.pop();

        let reclaimed = pool.allocate(SIZE_1MIB);
        assert!(
            reclaimed.is_ok(),
            "absorbed capacity leaked after waiter cancellation"
        );
        drop(reclaimed);

        // Full recovery: everything must merge back into one 64MiB node.
        held.clear();
        let buffer = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_starvation_reservation_randomized_stress() {
        use std::time::Duration;

        // Small pool + tiny starvation timeout + aggressive request timeouts:
        // exercises reservation activation, drain, priority completion and
        // cancellation-release concurrently. The debug_asserts in the merge,
        // pending and reservation paths check the invariants throughout.
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB * 2)
            .starvation_timeout(Duration::from_millis(5))
            .build();

        let tasks: Vec<_> = (0..8u64)
            .map(|t| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    let mut rng: u64 = t * 7919 + 12345;
                    let mut next = move || {
                        rng = rng
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        (rng >> 33) as usize
                    };
                    const SIZES: [usize; 9] = [
                        64 * 1024,
                        64 * 1024,
                        256 * 1024,
                        LEVEL_SIZES[0],
                        LEVEL_SIZES[0],
                        LEVEL_SIZES[1],
                        LEVEL_SIZES[1],
                        LEVEL_SIZES[2],
                        LEVEL_SIZES[3],
                    ];
                    for _ in 0..200 {
                        let size = SIZES[next() % SIZES.len()];
                        let wait_ms = (next() % 25) as u64;
                        let result = tokio::time::timeout(
                            Duration::from_millis(wait_ms),
                            pool.async_allocate(size),
                        )
                        .await;
                        if let Ok(Ok(buffer)) = result {
                            if next() % 3 == 0 {
                                tokio::task::yield_now().await;
                            }
                            drop(buffer);
                        }
                        // Timed-out requests exercise waiter/reservation
                        // cancellation.
                    }
                })
            })
            .collect();

        for task in tasks {
            task.await.unwrap();
        }

        // Full drain: no capacity may be stranded in reservations or lists.
        let a = pool.allocate(SIZE_64MIB).unwrap();
        let b = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(a.len() + b.len(), 2 * SIZE_64MIB);
    }

    #[test]
    fn test_chunks_share_slab() {
        const KIB64: usize = 64 * 1024;
        // Exact slab accounting: keep chunks out of the per-thread cache.
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .thread_cache(false)
            .build();

        // 16 x 64KiB fit in one slab (one 1MiB buddy leaf).
        let chunks: Vec<_> = (0..16).map(|_| pool.allocate(KIB64).unwrap()).collect();
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);

        let base = chunks[0].as_ptr() as usize & !(SIZE_1MIB - 1);
        let mut addrs: Vec<usize> = chunks.iter().map(|c| c.as_ptr() as usize).collect();
        addrs.sort_unstable();
        addrs.dedup();
        assert_eq!(addrs.len(), 16, "chunks must not overlap");
        for &addr in &addrs {
            assert_eq!(addr & !(SIZE_1MIB - 1), base, "chunks must share one slab");
            assert_eq!(addr % KIB64, 0, "chunks must be 64KiB-aligned");
        }
        assert_eq!(pool.slab_free_counts(), [0, 0, 0]);

        // The 17th chunk opens a second slab.
        let extra = pool.allocate(KIB64).unwrap();
        assert_ne!(extra.as_ptr() as usize & !(SIZE_1MIB - 1), base);
        assert_eq!(pool.slab_free_counts(), [0, 15, 0]);
    }

    #[test]
    fn test_slab_release_beyond_watermark() {
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .slab_empty_watermark(0)
            .thread_cache(false)
            .build();

        let chunk = pool.allocate(64 * 1024).unwrap();
        drop(chunk);

        // Watermark 0: the empty slab returns to the buddy pool at once,
        // and the whole 64MiB is recoverable.
        assert_eq!(pool.slab_free_counts(), [0, 0, 0]);
        let buffer = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[test]
    fn test_slab_watermark_caches_empty_slab() {
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .slab_empty_watermark(1)
            .thread_cache(false)
            .build();

        let chunk = pool.allocate(64 * 1024).unwrap();
        let buddy_free = pool.free_counts();
        drop(chunk);

        // The empty slab stays cached: buddy free lists are untouched and
        // all 16 chunks are available for reuse without a refill.
        assert_eq!(pool.slab_free_counts(), [0, 16, 0]);
        assert_eq!(pool.free_counts(), buddy_free);

        let chunk = pool.allocate(64 * 1024).unwrap();
        assert_eq!(pool.slab_free_counts(), [0, 15, 0]);
        assert_eq!(pool.free_counts(), buddy_free);
        drop(chunk);
    }

    #[test]
    fn test_buddy_miss_reclaims_cached_slabs() {
        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .slab_empty_watermark(8)
            .thread_cache(false)
            .build();

        let chunk = pool.allocate(64 * 1024).unwrap();
        drop(chunk);
        assert_eq!(pool.slab_free_counts(), [0, 16, 0]);

        // The 64MiB allocation misses the buddy free lists; the reclaim
        // hook must release the cached empty slab instead of failing.
        let buffer = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
        assert_eq!(pool.slab_free_counts(), [0, 0, 0]);
    }

    #[tokio::test]
    async fn test_demand_releases_cached_slab_for_waiter() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = BufferPoolBuilder::new(Vec::new())
            .max_memory(SIZE_64MIB)
            .slab_empty_watermark(8)
            .build();

        // 63 x 1MiB + one slab (16 x 64KiB) fill the whole pool.
        let bufs: Vec<_> = (0..63).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
        let chunks: Vec<_> = (0..16).map(|_| pool.allocate(64 * 1024).unwrap()).collect();

        let waiter = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(SIZE_64MIB).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;

        drop(bufs);
        // The last MiB is held by the slab. Freeing its chunks must release
        // the (now empty) slab immediately — demand overrides the watermark —
        // so the waiter can complete.
        drop(chunks);

        let buffer = timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter starved: cached empty slab was not released")
            .unwrap()
            .unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[tokio::test]
    async fn test_async_small_allocation_waits_and_completes() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();

        let waiter = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(64 * 1024).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;

        drop(held);

        let buffer = timeout(Duration::from_secs(1), waiter)
            .await
            .expect("small waiter starved")
            .unwrap()
            .unwrap();
        assert_eq!(buffer.len(), 64 * 1024);
    }

    #[test]
    fn test_chunk_write_read_and_drop() {
        let pool = test_pool();
        let mut chunk = pool.allocate(100).unwrap();
        assert_eq!(chunk.capacity(), 16 * 1024);

        chunk.set_len(0);
        chunk.extend_from_slice(&[0xAB; 128]).unwrap();
        assert_eq!(chunk.len(), 128);
        assert!(chunk.iter().all(|&b| b == 0xAB));

        // Overflowing the (now smaller) capacity must fail cleanly.
        chunk.set_len(16 * 1024);
        assert!(chunk.extend_from_slice(&[0u8; 1]).is_err());
    }

    #[test]
    fn test_stats_consistency() {
        let pool = test_pool_with_max(SIZE_64MIB);
        assert_eq!(pool.allocated_memory(), 0);
        assert_eq!(pool.free_counts(), [0, 0, 0, 0]);

        let buffer = pool.allocate(SIZE_1MIB).unwrap();
        assert_eq!(pool.allocated_memory(), SIZE_64MIB);
        // Atomic counts must mirror the free lists exactly when quiescent.
        assert_eq!(pool.free_counts(), [3, 3, 3, 0]);

        drop(buffer);
        let counts = pool.free_counts();
        let free_bytes: usize = counts
            .iter()
            .zip(LEVEL_SIZES.iter())
            .map(|(c, s)| c * s)
            .sum();
        assert_eq!(free_bytes, SIZE_64MIB);
    }

    #[test]
    fn test_thread_cache_roundtrip() {
        let pool = test_pool_with_max(SIZE_64MIB);

        // Freed chunks go to the thread cache and come back on allocation.
        let addr = {
            let chunk = pool.allocate(64 * 1024).unwrap();
            chunk.as_ptr() as usize
        };
        let chunk = pool.allocate(64 * 1024).unwrap();
        assert_eq!(chunk.as_ptr() as usize, addr, "must reuse the cached chunk");
        drop(chunk);

        // Overflow: freeing more chunks than the magazine holds must not
        // lose any (all chunks remain allocatable).
        let chunks: Vec<_> = (0..64).map(|_| pool.allocate(64 * 1024).unwrap()).collect();
        drop(chunks);
        let chunks: Vec<_> = (0..64).map(|_| pool.allocate(64 * 1024).unwrap()).collect();
        assert_eq!(chunks.len(), 64);
    }

    #[test]
    fn test_thread_cache_flushes_on_buddy_miss() {
        // A chunk cached on this thread keeps its slab non-empty; a buddy
        // allocation of the whole pool must flush the cache to succeed.
        let pool = test_pool_with_max(SIZE_64MIB);
        let chunk = pool.allocate(64 * 1024).unwrap();
        drop(chunk); // now cached in this thread's magazine

        let buffer = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[test]
    fn test_thread_cache_cross_thread_free() {
        // Chunks allocated here, freed on another thread (its cache), then
        // the pool must still be fully recoverable from this thread.
        let pool = test_pool_with_max(SIZE_64MIB);
        let chunks: Vec<_> = (0..16).map(|_| pool.allocate(64 * 1024).unwrap()).collect();

        let pool2 = Arc::clone(&pool);
        std::thread::spawn(move || drop(chunks)).join().unwrap();
        drop(pool2);

        // The other thread exited: its cache was flushed on thread exit.
        let buffer = pool.allocate(SIZE_64MIB).unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[test]
    fn buffer_in_late_thread_local_drop_returns_after_cache_destruction() {
        use std::cell::RefCell;

        thread_local! {
            static LATE_BUFFER: RefCell<Option<Buffer>> = const { RefCell::new(None) };
        }
        let pool = test_pool_with_max(SIZE_64MIB);
        let worker_pool = Arc::clone(&pool);
        std::thread::spawn(move || {
            // Initialize this slot before allocation initializes the cache registry.
            // TLS destructors run in reverse order, so the buffer is returned only
            // after its cache registry is gone.
            LATE_BUFFER.with(|slot| {
                *slot.borrow_mut() = Some(worker_pool.allocate(64 * 1024).unwrap());
            });
        })
        .join()
        .unwrap();
        assert_eq!(pool.allocate(SIZE_64MIB).unwrap().len(), SIZE_64MIB);
    }

    #[tokio::test]
    async fn test_thread_cache_demand_flush_unblocks_waiter() {
        use std::time::Duration;
        use tokio::time::timeout;

        let pool = test_pool_with_max(SIZE_64MIB);
        // Fill the pool: 63 x 1MiB + one full slab.
        let bufs: Vec<_> = (0..63).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
        let chunks: Vec<_> = (0..16).map(|_| pool.allocate(64 * 1024).unwrap()).collect();

        let waiter = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.async_allocate(SIZE_64MIB).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;

        drop(bufs);
        // Demand is signalled: these frees must bypass the thread cache so
        // the slab can be released to the waiter.
        drop(chunks);

        let buffer = timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter starved: thread cache held the last slab")
            .unwrap()
            .unwrap();
        assert_eq!(buffer.len(), SIZE_64MIB);
    }

    #[test]
    fn test_clone_pool() {
        let pool = test_pool_with_max(SIZE_64MIB);

        let pool_clone = pool.clone();

        let b1 = pool.allocate(SIZE_64MIB).unwrap();

        let result = pool_clone.allocate(SIZE_1MIB);
        assert!(result.is_err());

        drop(b1);

        let _b2 = pool_clone.allocate(SIZE_1MIB).unwrap();
    }

    #[test]
    fn cached_slabs_and_magazines_do_not_keep_pool_alive() {
        for thread_cache in [false, true] {
            let pool = BufferPoolBuilder::new(Vec::new())
                .thread_cache(thread_cache)
                .build();
            let weak = Arc::downgrade(&pool);
            for size in SLAB_CLASS_SIZES {
                drop(pool.allocate(size).unwrap());
            }
            assert_eq!(pool.allocated_memory(), SIZE_64MIB);
            drop(pool);
            assert!(weak.upgrade().is_none(), "cached memory retained its pool");
        }
    }

    #[test]
    fn live_chunk_keeps_pool_alive_until_final_drop() {
        let pool = test_pool();
        let weak = Arc::downgrade(&pool);
        let mut buffer = pool.allocate(16 * 1024).unwrap();
        drop(pool);
        assert!(weak.upgrade().is_some());
        buffer[0] = 42;
        assert_eq!(buffer[0], 42);
        drop(buffer);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn empty_registrar_list_allocates_without_registration() {
        let pool = BufferPool::new(Vec::new());
        let mut buffer = pool.allocate(4).unwrap();
        buffer.set_len(4);
        buffer.copy_from_slice(b"data");
        assert_eq!(buffer.as_slice(), b"data");
        assert_eq!(
            buffer.memory_key(0).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert!(buffer.remote_buffer_info(0).is_err());
    }

    #[test]
    fn registrar_order_is_stable_across_blocks() {
        use crate::{MemoryKey, Registration};

        #[derive(Debug)]
        struct KeyedRegistration(u32);
        impl Registration for KeyedRegistration {
            fn memory_key(&self) -> MemoryKey {
                MemoryKey {
                    lkey: self.0,
                    rkey: self.0,
                }
            }
        }
        #[derive(Debug)]
        struct KeyedRegistrar {
            key: u32,
            calls: Arc<Mutex<Vec<u32>>>,
        }
        // SAFETY: registrations contain only constant keys and never access memory.
        unsafe impl MemoryRegistrar for KeyedRegistrar {
            fn register(&self, _: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
                self.calls.lock().unwrap().push(self.key);
                Ok(Box::new(KeyedRegistration(self.key)))
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let pool = BufferPool::new(vec![
            Arc::new(KeyedRegistrar {
                key: 41,
                calls: Arc::clone(&calls),
            }),
            Arc::new(KeyedRegistrar {
                key: 73,
                calls: Arc::clone(&calls),
            }),
        ]);
        let first = pool.allocate(SIZE_64MIB).unwrap();
        let mut second = pool.allocate(SIZE_1MIB).unwrap();
        second.set_len(17);
        assert_eq!(*calls.lock().unwrap(), [41, 73, 41, 73]);
        for buffer in [&first, &second] {
            for (index, key) in [41, 73].into_iter().enumerate() {
                assert_eq!(
                    buffer.memory_key(index).unwrap(),
                    MemoryKey {
                        lkey: key,
                        rkey: key
                    }
                );
            }
            for index in [2, usize::MAX] {
                assert_eq!(
                    buffer.memory_key(index).unwrap_err().kind(),
                    ErrorKind::InvalidInput
                );
                assert!(buffer.remote_buffer_info(index).is_err());
            }
        }
        let remote = second.remote_buffer_info(1).unwrap();
        assert_eq!(remote.addr, second.as_ptr() as u64);
        assert_eq!(remote.len, 17);
        assert_eq!(remote.key, second.memory_key(1).unwrap());
        let empty = Buffer::empty(&pool);
        assert!(empty.memory_key(0).is_err());
        assert!(empty.remote_buffer_info(0).is_err());
    }

    #[test]
    fn registrations_drop_before_backing_memory_and_registrars() {
        use crate::{MemoryKey, Registration};
        use std::sync::Weak;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct TrackedRegistration {
            memory: Weak<AlignedMemory>,
            registrar_alive: Arc<AtomicBool>,
            drops: Arc<AtomicUsize>,
        }
        impl Registration for TrackedRegistration {
            fn memory_key(&self) -> MemoryKey {
                MemoryKey::default()
            }
        }
        impl Drop for TrackedRegistration {
            fn drop(&mut self) {
                assert!(self.registrar_alive.load(Ordering::Relaxed));
                assert!(
                    self.memory.upgrade().is_some(),
                    "deregistered after freeing memory"
                );
                self.drops.fetch_add(1, Ordering::Relaxed);
            }
        }
        #[derive(Debug)]
        struct TrackedRegistrar {
            alive: Arc<AtomicBool>,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for TrackedRegistrar {
            fn drop(&mut self) {
                self.alive.store(false, Ordering::Relaxed);
            }
        }
        // SAFETY: registrations retain only weak references and never access bytes.
        unsafe impl MemoryRegistrar for TrackedRegistrar {
            fn register(&self, memory: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
                Ok(Box::new(TrackedRegistration {
                    memory: Arc::downgrade(memory),
                    registrar_alive: Arc::clone(&self.alive),
                    drops: Arc::clone(&self.drops),
                }))
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let alive = Arc::new(AtomicBool::new(true));
        let pool = BufferPool::new(vec![Arc::new(TrackedRegistrar {
            alive: Arc::clone(&alive),
            drops: Arc::clone(&drops),
        })]);
        let buffer = pool.allocate(16 * 1024).unwrap();
        drop(pool);
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        assert!(alive.load(Ordering::Relaxed));
        drop(buffer);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert!(!alive.load(Ordering::Relaxed));
    }

    #[test]
    fn failed_registration_releases_handles_memory_and_reserved_budget() {
        use crate::{MemoryKey, Registration};
        use std::sync::Weak;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct HeldRegistration {
            _memory: Arc<AlignedMemory>,
            drops: Arc<AtomicUsize>,
        }
        impl Registration for HeldRegistration {
            fn memory_key(&self) -> MemoryKey {
                MemoryKey::default()
            }
        }
        impl Drop for HeldRegistration {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::Relaxed);
            }
        }
        #[derive(Debug)]
        struct FallibleRegistrar {
            index: usize,
            calls: Arc<Mutex<Vec<usize>>>,
            memory: Arc<Mutex<Weak<AlignedMemory>>>,
            drops: Arc<AtomicUsize>,
        }
        // SAFETY: successful handles only retain memory; no bytes are accessed
        // or exposed, including on registration failure and handle destruction.
        unsafe impl MemoryRegistrar for FallibleRegistrar {
            fn register(&self, memory: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
                self.calls.lock().unwrap().push(self.index);
                *self.memory.lock().unwrap() = Arc::downgrade(memory);
                if self.index == 1 {
                    return Err(Error::other("registration failed"));
                }
                Ok(Box::new(HeldRegistration {
                    _memory: Arc::clone(memory),
                    drops: Arc::clone(&self.drops),
                }))
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let memory = Arc::new(Mutex::new(Weak::new()));
        let drops = Arc::new(AtomicUsize::new(0));
        let registrars = (0..3)
            .map(|index| {
                Arc::new(FallibleRegistrar {
                    index,
                    calls: Arc::clone(&calls),
                    memory: Arc::clone(&memory),
                    drops: Arc::clone(&drops),
                }) as Arc<dyn MemoryRegistrar>
            })
            .collect();
        let pool = BufferPoolBuilder::new(registrars)
            .max_memory(SIZE_64MIB)
            .build();
        for attempt in 1..=2 {
            assert_eq!(
                pool.allocate(SIZE_1MIB).unwrap_err().to_string(),
                "registration failed"
            );
            assert_eq!(pool.allocated_memory(), 0);
            assert_eq!(drops.load(Ordering::Relaxed), attempt);
            assert!(memory.lock().unwrap().upgrade().is_none());
        }
        assert_eq!(*calls.lock().unwrap(), [0, 1, 0, 1]);
    }

    #[test]
    fn registration_keys_remain_readable_during_allocator_mutation() {
        use crate::{MemoryKey, Registration};

        #[derive(Debug)]
        struct FixedRegistration;
        impl Registration for FixedRegistration {
            fn memory_key(&self) -> MemoryKey {
                MemoryKey { lkey: 7, rkey: 11 }
            }
        }
        #[derive(Debug)]
        struct FixedRegistrar;
        // SAFETY: registrations contain only constant keys and never access memory.
        unsafe impl MemoryRegistrar for FixedRegistrar {
            fn register(&self, _: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
                Ok(Box::new(FixedRegistration))
            }
        }

        let pool = BufferPoolBuilder::new(vec![Arc::new(FixedRegistrar)])
            .max_memory(SIZE_64MIB)
            .build();
        let held = pool.allocate(SIZE_1MIB).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..10_000 {
                    drop(pool.allocate(SIZE_1MIB).unwrap());
                }
            });
            for _ in 0..10_000 {
                let key = held.memory_key(0).unwrap();
                assert_eq!((key.lkey, key.rkey), (7, 11));
            }
        });
    }

    #[test]
    fn buddy_only_reclaim_skips_unused_slab_and_cache_locks() {
        use std::sync::mpsc;

        let pool = test_pool_with_max(SIZE_64MIB);
        let held = pool.allocate(SIZE_64MIB).unwrap();
        let class_guards: Vec<_> = pool
            .slab_classes
            .iter()
            .map(|class| class.lock().unwrap())
            .collect();
        let shard_guard = pool.thread_shards.lock().unwrap();
        let (finished, completion) = mpsc::sync_channel(1);
        let worker_pool = Arc::clone(&pool);
        let worker = std::thread::spawn(move || {
            worker_pool.reclaim_cached_capacity();
            finished.send(()).unwrap();
        });
        let result = completion.recv_timeout(Duration::from_secs(5));
        // Release the locks before joining or asserting, so a regression fails
        // this test instead of leaving the worker permanently blocked.
        drop(class_guards);
        drop(shard_guard);
        worker.join().unwrap();
        assert!(
            result.is_ok(),
            "buddy-only reclaim waited on unused slab locks"
        );
        drop(held);
    }

    #[test]
    fn first_slab_installed_after_waiter_registration_releases_to_waiter() {
        use std::future::Future;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Poll, Wake, Waker};

        #[derive(Default)]
        struct Notifications(AtomicUsize);
        impl Wake for Notifications {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        for thread_cache in [false, true] {
            let pool = BufferPoolBuilder::new(Vec::new())
                .max_memory(SIZE_64MIB)
                .slab_empty_watermark(8)
                .thread_cache(thread_cache)
                .build();
            let mut held: Vec<_> = (0..64).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
            // Pause a first small allocation after acquiring its buddy backing,
            // before installing a slab or publishing any reclaimable chunks.
            let backing = held.pop().unwrap();
            let notifications = Arc::new(Notifications::default());
            let waker = Waker::from(Arc::clone(&notifications));
            let mut context = Context::from_waker(&waker);
            let mut allocation = pin!(pool.async_allocate(SIZE_64MIB));
            assert!(allocation.as_mut().poll(&mut context).is_pending());
            // Both reclaim sweeps skipped unused slabs before registration
            // completed. Demand must cover the subsequent first installation.
            drop(held);
            let chunk = pool.install_backing_and_take(1, backing);
            assert_eq!(notifications.0.load(Ordering::Relaxed), 0);
            drop(chunk);
            assert_eq!(notifications.0.load(Ordering::Relaxed), 1);
            let Poll::Ready(Ok(buffer)) = allocation.as_mut().poll(&mut context) else {
                panic!("first slab installation stranded the waiting allocation");
            };
            assert_eq!(buffer.len(), SIZE_64MIB);
        }
    }

    #[test]
    fn slab_reclaim_remains_enabled_after_whole_pool_reuse() {
        for thread_cache in [false, true] {
            let pool = BufferPoolBuilder::new(Vec::new())
                .max_memory(SIZE_64MIB)
                .slab_empty_watermark(8)
                .thread_cache(thread_cache)
                .build();
            for _ in 0..2 {
                for size in SLAB_CLASS_SIZES {
                    drop(pool.allocate(size).unwrap());
                    // Empty slabs or cached chunks must still be swept after
                    // prior rounds drained every slab back to the buddy layer.
                    let whole = pool.allocate(SIZE_64MIB).unwrap();
                    assert_eq!(whole.len(), SIZE_64MIB);
                    assert_eq!(pool.slab_free_counts(), [0; NUM_SLAB_CLASSES]);
                    drop(whole);
                }
            }
        }
    }
}
