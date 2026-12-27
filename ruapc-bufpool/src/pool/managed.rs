//! Only growth and staging retirement use the socket. Recheck slab and buddy
//! lists after waiting for the growth stream so concurrent misses share the
//! same registration. Never hold an allocator lock over IPC, or wake user
//! code while holding the growth stream.

use std::{
    io::{Error, ErrorKind, Result},
    os::unix::net::UnixStream,
    sync::{Arc, Mutex},
};

use super::{AllocationStep, BufferPool, BufferPoolBuilder, Handoffs, invalid_size_error};
use crate::{
    AlignedMemory, Buffer,
    buddy::{BuddyBlock, LEVEL_SIZES, SIZE_1MIB, SIZE_4MIB, SIZE_16MIB, SIZE_64MIB, size_to_level},
    managed::{ArenaOptions, Growth},
    slab::size_to_class,
};

pub(super) struct Source {
    growth: Arc<Mutex<Growth>>,
    staging: bool,
}

impl BufferPool {
    /// Creates a client pool that allocates and populates shared application
    /// arenas locally, then sends each one to a trusted manager for registration.
    ///
    /// Give this pool exclusive use of a dedicated, blocking growth stream.
    /// Each new arena requires one growth exchange. Arenas are independent
    /// buddy trees of 1, 4, 16 or 64 MiB and cannot be merged with one another.
    /// Leave room for the largest required buffer in the total memory budget.
    /// See [`crate::managed`].
    #[must_use]
    pub fn managed(stream: UnixStream, max_memory: usize) -> Arc<Self> {
        Self::from_growth(
            Arc::new(Mutex::new(Growth::new(stream, ArenaOptions::default()))),
            max_memory,
            false,
        )
    }

    /// Creates an application pool and a separate staging pool, in that order.
    /// Their independent limits and free lists keep temporary serialized payloads
    /// from consuming memory needed for application buffers. Both share one
    /// ordered growth stream to [`crate::managed::ArenaServer::serve_with_staging`].
    /// A zero staging limit disables staging allocations.
    #[must_use]
    pub fn managed_with_staging(
        stream: UnixStream,
        max_memory: usize,
        staging_memory: usize,
    ) -> (Arc<Self>, Arc<Self>) {
        Self::managed_with_options(stream, max_memory, staging_memory, ArenaOptions::default())
    }

    /// Like [Self::managed_with_staging], with an explicit local mapping policy.
    #[must_use]
    pub fn managed_with_options(
        stream: UnixStream,
        max_memory: usize,
        staging_memory: usize,
        options: ArenaOptions,
    ) -> (Arc<Self>, Arc<Self>) {
        let growth = Arc::new(Mutex::new(Growth::new(stream, options)));
        (
            Self::from_growth(growth.clone(), max_memory, false),
            Self::from_growth(growth, staging_memory, true),
        )
    }

    /// Like [`Self::managed_with_staging`], with all application arenas
    /// registered before returning. Staging still grows on demand.
    ///
    /// The application size must be a positive multiple of 1 MiB. This
    /// blocking constructor requests the largest fitting roots first.
    /// On failure it drops both pools and their dedicated growth stream.
    pub fn managed_preallocated_with_staging(
        stream: UnixStream,
        max_memory: usize,
        staging_memory: usize,
    ) -> Result<(Arc<Self>, Arc<Self>)> {
        Self::managed_preallocated_with_options(
            stream,
            max_memory,
            staging_memory,
            ArenaOptions::default(),
        )
    }

    /// Like [Self::managed_preallocated_with_staging], with an explicit local mapping policy.
    pub fn managed_preallocated_with_options(
        stream: UnixStream,
        max_memory: usize,
        staging_memory: usize,
        options: ArenaOptions,
    ) -> Result<(Arc<Self>, Arc<Self>)> {
        if max_memory == 0 || !max_memory.is_multiple_of(SIZE_1MIB) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "managed preallocation requires a positive multiple of 1 MiB",
            ));
        }
        let (mut app, staging) =
            Self::managed_with_options(stream, max_memory, staging_memory, options);
        // Neither pool is visible yet. Install roots directly with no
        // allocator lock held across IPC and no temporary live buffers.
        let pool = Arc::get_mut(&mut app).expect("fresh pool");
        let source = pool.manager.as_ref().expect("managed pool");
        let mut growth = source.growth.lock().unwrap();
        let inner = pool.inner.get_mut().unwrap();
        for (level, size) in LEVEL_SIZES.into_iter().enumerate().rev() {
            while max_memory - inner.allocated_memory >= size {
                let memory = growth.grow(level, level, false)?;
                inner.allocated_memory += memory.size();
                inner.install_block(BuddyBlock::new(Arc::new(memory), Vec::new()));
            }
        }
        drop(growth);
        Ok((app, staging))
    }

    fn from_growth(growth: Arc<Mutex<Growth>>, limit: usize, staging: bool) -> Arc<Self> {
        // A staging buffer warmed on a maintenance thread must be available
        // to any SDK caller as soon as the worker returns it.
        let mut pool = BufferPoolBuilder::new(Vec::new())
            .thread_cache(!staging)
            .max_memory(limit)
            .build();
        Arc::get_mut(&mut pool).expect("fresh pool").manager = Some(Source { growth, staging });
        pool
    }

    /// Returns all idle staging mappings to the manager and reports the
    /// number of bytes released. Never releases an application mapping.
    /// Returns zero for an empty pool, live allocations, outstanding demand
    /// or a refusal by the manager. Run on a blocking thread.
    ///
    /// # Errors
    ///
    /// Rejects pools other than the staging pool from
    /// [`Self::managed_with_staging`]. If the exchange fails, the old
    /// mappings are discarded locally and further growth is disabled.
    pub fn release_idle_staging(self: &Arc<Self>) -> Result<usize> {
        let source = self.manager.as_ref().filter(|s| s.staging).ok_or_else(|| {
            Error::new(ErrorKind::InvalidInput, "expected a managed staging pool")
        })?;
        // Drain other threads' magazines before taking the growth lock.
        // Any racing chunk or cache refill still owns its slab backing.
        self.reclaim_cached_capacity();
        let mut growth = source.growth.lock().unwrap();
        let Some(retired) = self.inner.lock().unwrap().take_idle_staging() else {
            return Ok(0);
        };
        // The replacement is empty. New misses, growth and waiter admission
        // must all acquire this same growth lock. Never hold a pool lock
        // across IPC or reinstall mappings after an ambiguous failure.
        let bytes = retired.allocated_memory;
        match growth.release_staging(bytes) {
            Ok(false) => {
                *self.inner.lock().unwrap() = retired;
                Ok(0)
            }
            result => {
                drop(retired);
                self.inner.lock().unwrap().allocated_memory = 0;
                result.map(|_| bytes)
            }
        }
    }

    /// Tries to take a free buffer from an existing managed slab or buddy
    /// tree. Speculative callers can use this without growing the pool,
    /// refilling a slab, registering memory or waiting on the growth socket.
    /// Returns `None` for unmanaged pools, invalid sizes and misses. A miss
    /// does not imply that [`Self::allocate`] would fail.
    #[must_use]
    pub fn try_allocate_managed_spare(self: &Arc<Self>, size: usize) -> Option<Buffer> {
        self.manager.as_ref()?;
        self.try_allocate_spare(size)
    }

    pub(super) fn managed_allocation(
        self: &Arc<Self>,
        manager: &Source,
        size: usize,
        wait: bool,
    ) -> Result<AllocationStep> {
        let level = size_to_level(size).ok_or_else(|| invalid_size_error(size))?;
        let class = size_to_class(size);
        let available = self.available_buffer(level, class);
        if let Some(buffer) = available {
            return Ok(AllocationStep::Ready(buffer));
        }

        self.reclaim_cached_capacity();
        let mut handoffs = Handoffs::default();
        let step = self.managed_miss(
            &mut manager.growth.lock().unwrap(),
            manager.staging,
            level,
            class,
            wait,
            &mut handoffs,
        );
        handoffs.finish(self);
        if matches!(step, Ok(AllocationStep::Wait(_))) {
            self.reclaim_cached_capacity();
        }
        step
    }

    fn managed_miss(
        self: &Arc<Self>,
        manager: &mut Growth,
        staging: bool,
        level: usize,
        class: Option<usize>,
        wait: bool,
        handoffs: &mut Handoffs,
    ) -> Result<AllocationStep> {
        if let Some(class) = class
            && let Some(buffer) = self.try_take_chunk(class)
        {
            return Ok(AllocationStep::Ready(buffer));
        }
        let mut inner = self.inner.lock().unwrap();
        let buffer = if let Some(buffer) = inner.try_allocate_local(level, self, handoffs) {
            buffer
        } else if let Some(max) = growth_level(level, inner.allocated_memory, self.max_memory) {
            // Reserve the preferred batch. For staging the daemon may return
            // a smaller root that still satisfies the request.
            inner.allocated_memory += LEVEL_SIZES[max];
            drop(inner);
            let result = manager.grow(level, max, staging);
            inner = self.inner.lock().unwrap();
            inner.allocated_memory -= LEVEL_SIZES[max];
            let memory = result?;
            inner.allocated_memory += memory.size();
            inner.install_block(BuddyBlock::new(Arc::new(memory), Vec::new()));
            let buffer = inner.try_allocate_local(level, self, handoffs);
            inner.serve_waiters(self, handoffs);
            buffer.ok_or_else(|| Error::other("fresh arena did not satisfy reserved allocation"))?
        } else if wait
            && inner
                .blocks
                .iter()
                .any(|b| b.memory.size() >= LEVEL_SIZES[level])
        {
            // Independent roots cannot coalesce. Do not wait forever for a
            // buffer that no installed arena can ever return.
            return Ok(AllocationStep::Wait(inner.wait_for(level, self)));
        } else {
            return Err(Error::new(
                ErrorKind::OutOfMemory,
                "managed memory limit reached",
            ));
        };
        drop(inner);
        Ok(AllocationStep::Ready(self.finish_managed(class, buffer)))
    }

    pub(super) fn finish_managed(self: &Arc<Self>, class: Option<usize>, buffer: Buffer) -> Buffer {
        match class {
            Some(class) => self.install_backing_and_take(class, buffer),
            None => buffer,
        }
    }

    // The RX allocator is private to a single daemon-side rx::Pool. It has
    // no waiters, thread caches or ordinary 64 MiB growth. A warm miss can
    // still refill a slab from an installed buddy leaf.
    pub(crate) fn rx_available(self: &Arc<Self>, size: usize) -> Option<Buffer> {
        let class = size_to_class(size);
        if let Some(class) = class
            && let Some(buffer) = self.try_take_chunk(class)
        {
            return Some(buffer);
        }
        let level = size_to_level(size)?;
        let buffer = self
            .inner
            .lock()
            .unwrap()
            .try_allocate_available(level, self)?;
        Some(self.finish_managed(class, buffer))
    }

    /// The caller serializes RX growth against retirement. Install the new
    /// root and allocate from it under one lock, after registration.
    pub(crate) fn grow_rx(
        self: &Arc<Self>,
        size: usize,
        create: impl FnOnce(&[usize]) -> Result<AlignedMemory>,
    ) -> Result<Buffer> {
        let level = size_to_level(size).ok_or_else(|| invalid_size_error(size))?;
        let max = growth_level(level, self.allocated_memory(), self.max_memory)
            .ok_or_else(|| Error::from(ErrorKind::OutOfMemory))?;
        let memory = Arc::new(create(&LEVEL_SIZES[level..=max])?);
        // Hint only the new window before registration. A 1 MiB root must
        // not request a huge page covering its unused alignment gap.
        if self.transparent_huge_pages {
            memory.advise_shared_thp();
        }
        let mut registrations = Vec::with_capacity(self.registrars.len());
        for registrar in &self.registrars {
            registrations.push(registrar.register(&memory)?);
        }
        let mut inner = self.inner.lock().unwrap();
        inner.allocated_memory += memory.size();
        inner.install_block(BuddyBlock::new(memory, registrations));
        let buffer = inner
            .try_allocate_available(level, self)
            .expect("new RX root");
        drop(inner);
        Ok(self.finish_managed(size_to_class(size), buffer))
    }

    pub(crate) fn retire_rx(self: &Arc<Self>) -> bool {
        self.reclaim_cached_capacity();
        let Some(retired) = self.inner.lock().unwrap().take_idle_staging() else {
            return false;
        };
        drop(retired);
        self.inner.lock().unwrap().allocated_memory = 0;
        true
    }
}

/// Batch four 1 MiB leaves initially. Once a pool fills 16 or 64 MiB,
/// amortize subsequent registrations over that larger size. A request for
/// a larger node always takes precedence, and tight limits allow 1 MiB roots.
fn growth_level(min: usize, used: usize, limit: usize) -> Option<usize> {
    let batch = match used {
        SIZE_64MIB.. => SIZE_64MIB,
        SIZE_16MIB.. => SIZE_16MIB,
        _ => SIZE_4MIB,
    };
    let available = limit.saturating_sub(used).min(batch.max(LEVEL_SIZES[min]));
    (min..LEVEL_SIZES.len()).rfind(|&level| LEVEL_SIZES[level] <= available)
}

#[cfg(test)]
mod tests {
    use std::{
        task::{Context, Poll, Waker},
        thread,
        time::Duration,
    };

    use super::*;
    use crate::managed::ArenaServer;

    #[test]
    fn preallocation_rejects_partial_roots_before_growth() {
        for size in [0, SIZE_1MIB - 1, SIZE_1MIB + 1] {
            let (local, remote) = UnixStream::pair().unwrap();
            drop(remote);
            let result = BufferPool::managed_preallocated_with_staging(local, size, 0);
            assert!(matches!(result, Err(error) if error.kind() == ErrorKind::InvalidInput));
        }
    }

    #[test]
    fn preallocation_installs_largest_roots_and_leaves_staging_lazy() {
        let sizes = [SIZE_64MIB, SIZE_16MIB, SIZE_4MIB, SIZE_1MIB, SIZE_1MIB];
        let limit = sizes.iter().sum();
        let (local, remote) = UnixStream::pair().unwrap();
        let worker = thread::spawn(move || ArenaServer::new(vec![]).serve(remote));
        let (app, staging) =
            BufferPool::managed_preallocated_with_staging(local, limit, SIZE_4MIB).unwrap();
        assert_eq!(app.allocated_memory(), limit);
        assert_eq!(staging.allocated_memory(), 0);
        let roots = sizes.map(|size| app.try_allocate_managed_spare(size).unwrap());
        assert!(app.try_allocate_managed_spare(SIZE_1MIB).is_none());
        drop((roots, app, staging));
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn failed_preallocation_closes_the_stream_and_releases_registered_roots() {
        use crate::{MemoryKey, MemoryRegistrar, Registration, managed::ArenaUsage};

        #[derive(Debug, Clone)]
        struct Device(Arc<ArenaUsage>);
        impl Registration for Device {
            fn memory_key(&self) -> MemoryKey {
                MemoryKey::default()
            }
        }
        // SAFETY: the mock only inspects the size and retains no memory.
        unsafe impl MemoryRegistrar for Device {
            fn register(&self, memory: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
                if memory.size() == SIZE_1MIB {
                    assert_eq!(self.0.allocated_memory(), SIZE_4MIB);
                    return Err(Error::other("second registration failed"));
                }
                Ok(Box::new(self.clone()))
            }
        }

        let usage = Arc::<ArenaUsage>::default();
        let server = ArenaServer::with_usage(vec![Arc::new(Device(usage.clone()))], usage.clone());
        let (local, remote) = UnixStream::pair().unwrap();
        let worker = thread::spawn(move || server.serve(remote));
        let pools = BufferPool::managed_preallocated_with_staging(local, SIZE_4MIB + SIZE_1MIB, 0);
        assert!(pools.is_err());
        worker.join().unwrap().unwrap();
        assert_eq!(usage.allocated_memory(), 0);
    }

    #[test]
    fn a_warmed_staging_chunk_is_visible_to_other_threads() {
        let (local, remote) = UnixStream::pair().unwrap();
        let (_, staging) = BufferPool::managed_with_staging(local, 0, SIZE_1MIB);
        let server = thread::spawn(move || {
            ArenaServer::new(vec![])
                .serve_with_staging(remote, crate::managed::ArenaBudget::new(SIZE_1MIB))
        });
        let mut chunks = (0..4)
            .map(|_| staging.allocate(256 << 10).unwrap())
            .collect::<Vec<_>>();
        let warmed = chunks.pop().unwrap();
        thread::scope(|scope| {
            let (ready, receive) = std::sync::mpsc::channel();
            let (release, wait) = std::sync::mpsc::channel();
            scope.spawn(move || {
                drop(warmed);
                ready.send(()).unwrap();
                wait.recv().unwrap();
            });
            receive.recv().unwrap();
            let spare = staging.try_allocate_spare(256 << 10);
            release.send(()).unwrap();
            assert!(spare.is_some());
        });
        drop((chunks, staging));
        server.join().unwrap().unwrap();
    }

    #[test]
    fn speculative_managed_allocations_do_not_grow_or_refill_slabs() {
        let limit = SIZE_4MIB * 2;
        let server = ArenaServer::new(Vec::new());
        let (local, remote) = UnixStream::pair().unwrap();
        let worker = thread::spawn(move || server.serve(remote));
        let pool = BufferPool::managed(local, limit);
        assert!(pool.try_allocate_managed_spare(SIZE_1MIB).is_none());
        assert_eq!(pool.allocated_memory(), 0);
        let tiny = pool.allocate(1).unwrap();
        assert_eq!(pool.allocated_memory(), SIZE_4MIB);
        let spare = pool.try_allocate_managed_spare(1).unwrap();
        assert_ne!(spare.as_ptr(), tiny.as_ptr());
        assert!(pool.try_allocate_managed_spare(64 << 10).is_none());
        let large = pool.try_allocate_managed_spare(SIZE_1MIB).unwrap();
        assert_eq!(large.capacity(), SIZE_1MIB);
        assert!(pool.try_allocate_managed_spare(SIZE_4MIB).is_none());
        assert_eq!(pool.allocated_memory(), SIZE_4MIB);
        drop((tiny, spare, large, pool));
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn starving_waiter_drains_only_a_large_enough_mapping() {
        for cancel in [false, true] {
            let limit = SIZE_4MIB + SIZE_16MIB;
            let server = ArenaServer::new(Vec::new());
            let (local, remote) = UnixStream::pair().unwrap();
            let worker = thread::spawn(move || server.serve(remote));
            let mut pool = BufferPool::managed(local, limit);
            Arc::get_mut(&mut pool).unwrap().starvation_timeout = Duration::ZERO;
            let mut small: Vec<_> = (0..4).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();
            let root = pool.allocate(SIZE_16MIB).unwrap();
            let arena = root.managed_region().unwrap().arena;
            drop(root);
            let mut large: Vec<_> = (0..16).map(|_| pool.allocate(SIZE_1MIB).unwrap()).collect();

            let mut cx = Context::from_waker(Waker::noop());
            let mut waiter = Box::pin(pool.async_allocate(SIZE_16MIB));
            assert!(waiter.as_mut().poll(&mut cx).is_pending());
            // A free in the small mapping triggers reservation selection.
            // Only capacity inside the larger mapping may be absorbed.
            drop(small.pop());
            drop(large.pop());
            let available = pool.allocate(SIZE_1MIB).unwrap();
            assert_ne!(available.managed_region().unwrap().arena, arena);
            assert!(pool.allocate(SIZE_1MIB).is_err());

            if cancel {
                drop(waiter);
                // Cancelled reservations must return the absorbed node.
                let reclaimed = pool.allocate(SIZE_1MIB).unwrap();
                assert_eq!(reclaimed.managed_region().unwrap().arena, arena);
                drop((reclaimed, large));
            } else {
                drop(large);
                let Poll::Ready(Ok(whole)) = waiter.as_mut().poll(&mut cx) else {
                    panic!("complete root did not reach the waiting allocation")
                };
                assert_eq!(whole.managed_region().unwrap().arena, arena);
                assert_eq!(whole.len(), SIZE_16MIB);
                drop(waiter);
            }
            drop((small, available));
            let big = pool.allocate(SIZE_16MIB).unwrap();
            let little = pool.allocate(SIZE_4MIB).unwrap();
            drop((big, little, pool));
            worker.join().unwrap().unwrap();
        }
    }
}
