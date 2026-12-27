//! Shared buffers for a trusted Linux communication manager.
//!
//! One [`ArenaServer`] serves a client over a dedicated blocking Unix stream.
//! The client allocates application blocks. The manager allocates staging
//! blocks and registers both kinds. The client suballocates the mapped
//! blocks. The peers must cooperate and protect their Unix
//! sockets and descriptors from other processes. Writable shared mappings
//! are not an isolation mechanism against malicious code in either peer.
//!
//! Borrowed read descriptors translate to registration metadata only.
//! For writes and staged payloads, [`WriteGrant`] takes the client's
//! buffers and grants the manager exclusive ownership of the entire vector.
//! Claim and seal race on a single shared atomic word. The caller must keep
//! polling recovery after cancellation if it wants the allocation back.

use std::{
    collections::HashMap,
    io::{Error, ErrorKind, Result},
    os::{fd::OwnedFd, unix::net::UnixStream},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use aliasable::boxed::AliasableBox;
use serde::{Deserialize, Serialize};

use crate::{AlignedMemory, BufferPool, MemoryRegistrar, RemoteBufferInfo, buddy::BuddyBlock};

mod ipc;
mod mapping;
#[doc(hidden)]
pub mod ring;
#[doc(hidden)]
pub mod rx;
pub(crate) use ipc::{Growth, Mapping};
pub use ipc::{recv_pidfd, recv_stream, refuse_stream, send_pidfd, send_stream};

mod grant;
pub(crate) use grant::Claim;
pub use grant::WriteGrant;

fn invalid(msg: &'static str) -> Error {
    Error::new(ErrorKind::InvalidData, msg)
}

/// Local policy for shared buffer mappings. The SDK and manager configure
/// their own mappings independently, even when they share physical pages.
#[derive(Clone, Copy, Debug, Default)]
pub struct ArenaOptions {
    /// Request transparent huge pages for complete 2 MiB data spans on
    /// 64-bit Linux. Disabled by default. The kernel may ignore the hint.
    pub transparent_huge_pages: bool,
}

impl ArenaOptions {
    fn advise(self, memory: &AlignedMemory) {
        if self.transparent_huge_pages {
            memory.advise_shared_thp();
        }
    }
}

/// An offset into a client arena. The allocator exports logical lengths.
/// A nonzero grant identifies an entire buffer vector. This value
/// contains no pointers or registration keys and conveys no ownership.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Region {
    /// Arena identity, unique within one manager process.
    pub arena: u64,
    /// Byte offset from the start of that arena.
    pub offset: u64,
    /// Logical length, in bytes.
    pub len: u64,
    /// Exclusive grant generation or zero for a borrowed read attachment.
    pub grant: u64,
}

/// Registered bytes across sessions, including disconnected sessions with
/// live DMA holds. Each mapping counts once across all NICs.
#[derive(Debug, Default)]
pub struct ArenaUsage {
    bytes: AtomicUsize,
}

impl ArenaUsage {
    /// Current capacity for diagnostics. The SDK sizes its own application pool.
    #[must_use]
    pub fn allocated_memory(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    fn track(self: &Arc<Self>, size: usize) -> Reservation {
        self.bytes.fetch_add(size, Ordering::Relaxed);
        Reservation {
            usage: self.clone(),
            size,
        }
    }
}

/// Shared limit for manager-allocated staging or RX storage.
#[derive(Debug)]
pub struct ArenaBudget {
    max: usize,
    usage: Arc<ArenaUsage>,
}

impl ArenaBudget {
    /// Limits the aggregate data capacity across all participating sessions.
    #[must_use]
    pub fn new(max_memory: usize) -> Arc<Self> {
        Arc::new(Self {
            max: max_memory,
            usage: Arc::default(),
        })
    }

    /// Configured aggregate registration capacity, in bytes.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.max
    }

    /// Bytes reserved or installed, including arenas retained by DMA holds.
    #[must_use]
    pub fn allocated_memory(&self) -> usize {
        self.usage.allocated_memory()
    }

    fn reserve(&self, sizes: &[usize], remaining: usize) -> Result<Reservation> {
        // Pick and reserve a single whole root in the same atomic update.
        // A small request can still fit when only the preferred batch is
        // too large for one of the budgets.
        let mut size = 0;
        self.usage
            .bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let limit = remaining.min(self.max - used);
                size = *sizes.iter().rfind(|&&n| n <= limit)?;
                Some(used + size)
            })
            .map_err(|_| Error::new(ErrorKind::OutOfMemory, "arena limit reached"))?;
        Ok(Reservation {
            usage: self.usage.clone(),
            size,
        })
    }
}

struct Reservation {
    usage: Arc<ArenaUsage>,
    size: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.usage.bytes.fetch_sub(self.size, Ordering::Relaxed);
    }
}

struct Arena {
    // Drop the registrations and mapping before releasing the byte count.
    block: AliasableBox<BuddyBlock>,
    // A claim may outlive the table. Keep providers alive through deregistration.
    _registrars: Arc<[Arc<dyn MemoryRegistrar>]>,
    _reservation: Reservation,
    staging: bool,
}

type Arenas = HashMap<u64, Arc<Arena>>;

/// One session's mappings and registrations. Claims retain the arenas they
/// use. Registration indices are local to this server and follow the
/// supplied device order.
pub struct ArenaServer {
    options: ArenaOptions,
    arenas: RwLock<Arenas>,
    registrars: Arc<[Arc<dyn MemoryRegistrar>]>,
    application: Arc<ArenaUsage>,
    started: AtomicBool,
    // Exporting a raw borrowed-source key has no local completion witness.
    // Keep staging registered too if an external caller exports it that way.
    staging_exported: AtomicBool,
    // Imported buffers use this pool only for their empty take() sentinels.
    sentinels: Arc<BufferPool>,
}

impl std::fmt::Debug for ArenaServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArenaServer")
            .field("application", &self.application)
            .finish_non_exhaustive()
    }
}

impl ArenaServer {
    /// Creates a private arena table for one SDK session.
    #[must_use]
    pub fn new(registrars: Vec<Arc<dyn MemoryRegistrar>>) -> Arc<Self> {
        Self::with_usage(registrars, Arc::default())
    }

    /// Shares only the diagnostic counter across independent sessions.
    #[must_use]
    pub fn with_usage(
        registrars: Vec<Arc<dyn MemoryRegistrar>>,
        application: Arc<ArenaUsage>,
    ) -> Arc<Self> {
        Self::with_options(registrars, application, ArenaOptions::default())
    }

    /// Like [Self::with_usage], with an explicit local mapping policy.
    #[must_use]
    pub fn with_options(
        registrars: Vec<Arc<dyn MemoryRegistrar>>,
        application: Arc<ArenaUsage>,
        options: ArenaOptions,
    ) -> Arc<Self> {
        Arc::new(Self {
            options,
            arenas: RwLock::new(HashMap::new()),
            registrars: registrars.into(),
            application,
            started: AtomicBool::new(false),
            staging_exported: AtomicBool::new(false),
            sentinels: BufferPool::new(Vec::new()),
        })
    }

    fn next_id() -> Result<u64> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| Error::other("arena identities exhausted"))
    }

    fn register(&self, memory: AlignedMemory, staging: Option<Reservation>) -> Result<Arena> {
        let memory = Arc::new(memory);
        let mut registrations = Vec::with_capacity(self.registrars.len());
        for registrar in self.registrars.iter() {
            registrations.push(registrar.register(&memory)?);
        }
        Ok(Arena {
            staging: staging.is_some(),
            _reservation: staging.unwrap_or_else(|| self.application.track(memory.size())),
            _registrars: self.registrars.clone(),
            block: BuddyBlock::new(memory, registrations),
        })
    }

    fn import(&self, fd: OwnedFd) -> Result<u64> {
        let id = Self::next_id()?;
        let memory = Mapping::receive_application(id, fd)?;
        self.options.advise(&memory);
        grant::check_initial_slots(&memory)?;
        let arena = self.register(memory, None)?;
        self.arenas.write().unwrap().insert(id, Arc::new(arena));
        Ok(id)
    }

    fn allocate_staging(&self, reservation: Reservation) -> Result<(u64, OwnedFd, Arena)> {
        let id = Self::next_id()?;
        let (fd, memory) = Mapping::create(id, reservation.size)?;
        self.options.advise(&memory);
        Ok((id, fd, self.register(memory, Some(reservation))?))
    }

    // A failed final reply leaves the SDK unable to use this arena. The
    // session can outlive growth, so roll back now and deregister unlocked.
    fn remove_unpublished(&self, id: u64) {
        let arena = self.arenas.write().unwrap().remove(&id);
        drop(arena);
    }

    /// Installed application and staging bytes in this session.
    #[must_use]
    pub fn mapped_bytes(&self) -> (usize, usize) {
        let arenas = self.arenas.read().unwrap();
        let mut sizes = [0usize; 2];
        for arena in arenas.values() {
            sizes[usize::from(arena.staging)] += arena.block.memory.size();
        }
        (sizes[0], sizes[1])
    }

    /// Detaches all installed arenas at session shutdown. Call on a blocking
    /// thread after the growth service stops. Outstanding imports keep their
    /// entire vectors alive even if another task still holds this server.
    pub fn retire(&self) {
        let retired = std::mem::take(&mut *self.arenas.write().unwrap());
        // Deregistration can block. Never hold the table lock across it.
        drop(retired);
    }

    /// Serves a single application pool and refuses staging allocations.
    /// Run this on a blocking thread.
    pub fn serve(&self, stream: UnixStream) -> Result<()> {
        self.serve_with_staging(stream, ArenaBudget::new(0))
    }

    /// Serves both pools on one blocking thread until the client disconnects.
    /// Staging roots count only against `staging_budget`, which can be shared
    /// across clients. Both pools use the same device order and arena table.
    /// No arena lock is held during registration or IPC.
    pub fn serve_with_staging(
        &self,
        stream: UnixStream,
        staging_budget: Arc<ArenaBudget>,
    ) -> Result<()> {
        if self.started.swap(true, Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::AlreadyExists,
                "arena server already started",
            ));
        }
        let result = self.serve_requests(&stream, &staging_budget);
        // The control task owns a duplicate used to interrupt this thread.
        // On protocol failure wake the SDK even while that fd remains open.
        let _ = stream.shutdown(std::net::Shutdown::Both);
        result
    }

    fn serve_requests(&self, stream: &UnixStream, staging_budget: &ArenaBudget) -> Result<()> {
        while let Some(request) = ipc::requested(stream)? {
            match request {
                ipc::Request::Register(fd) => {
                    // Zero is reserved for an explicit failure. A failed device
                    // registration has dropped every earlier MR before the reply.
                    let result = self.import(fd);
                    ipc::registration_reply(stream, &result).inspect_err(|_| {
                        if let Ok(id) = result {
                            self.remove_unpublished(id);
                        }
                    })?;
                }
                ipc::Request::ReleaseStaging { bytes } => {
                    ipc::confirm(stream, self.release_staging(bytes))?;
                }
                ipc::Request::Staging(sizes) => {
                    let result = staging_budget
                        .reserve(sizes, usize::MAX)
                        .and_then(|hold| self.allocate_staging(hold));
                    match result {
                        Err(e) => ipc::refuse(stream, &e)?,
                        Ok((id, fd, arena)) => {
                            if ipc::offer(stream, id, fd)? {
                                grant::check_initial_slots(&arena.block.memory)?;
                                self.arenas.write().unwrap().insert(id, Arc::new(arena));
                                ipc::confirm(stream, true)
                                    .inspect_err(|_| self.remove_unpublished(id))?;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    // An SDK request alone never authorizes removal. A claim retains an
    // Arc to the head arena for its entire vector, which must belong to
    // one pool. Only release the complete staging set. This write lock
    // excludes every new import and raw-key lookup until removal finishes.
    fn release_staging(&self, expected: u64) -> bool {
        let mut arenas = self.arenas.write().unwrap();
        if expected == 0 || self.staging_exported.load(Ordering::Relaxed) {
            return false;
        }
        let mut bytes = 0;
        for arena in arenas.values_mut().filter(|a| a.staging) {
            // Uniqueness also synchronizes with release of the last claim.
            if Arc::get_mut(arena).is_none() {
                return false;
            }
            bytes += arena.block.memory.size() as u64;
        }
        if bytes != expected {
            return false;
        }
        let retired: Vec<_> = arenas.extract_if(|_, a| a.staging).collect();
        drop(arenas);
        // Deregistration can block. Drop registrations, mappings and budget
        // reservations outside the table lock and before acknowledging.
        drop(retired);
        true
    }

    /// Translates logical descriptors to registered metadata on the selected
    /// device. Checks arena membership and range bounds without reading bytes.
    /// The original borrowing future still authorizes publication and refresh.
    pub fn regions(&self, regions: &[Region], device: usize) -> Result<Vec<RemoteBufferInfo>> {
        let mut info = Vec::with_capacity(regions.len());
        let arenas = self.arenas.read().unwrap();
        for region in regions {
            let arena = region.arena(&arenas)?;
            let block = &arena.block;
            let registration = block
                .registrations
                .get(device)
                .ok_or_else(|| invalid("unknown arena device"))?;
            if arena.staging {
                self.staging_exported.store(true, Ordering::Relaxed);
            }
            info.push(RemoteBufferInfo {
                addr: block.memory.as_ptr() as u64 + region.offset,
                len: region.len,
                key: registration.memory_key(),
            });
        }
        Ok(info)
    }
}

impl Region {
    fn arena<'a>(&self, arenas: &'a Arenas) -> Result<&'a Arc<Arena>> {
        let arena = arenas
            .get(&self.arena)
            .ok_or_else(|| invalid("unknown arena"))?;
        let size = arena.block.memory.size() as u64;
        if self.offset >= size || self.len > size - self.offset {
            return Err(invalid("region exceeds arena"));
        }
        Ok(arena)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        sync::Barrier,
        thread::{self, JoinHandle},
    };

    use super::*;
    use crate::{
        AlignedMemory, MemoryKey, Registration,
        aligned::ALIGN,
        buddy::{LEVEL_SIZES, SIZE_1MIB, SIZE_4MIB, SIZE_16MIB, SIZE_64MIB},
    };

    // The block's actual mapping address is deliberately different on each side.
    #[derive(Debug)]
    struct Device(u32);

    impl Registration for Device {
        fn memory_key(&self) -> MemoryKey {
            MemoryKey {
                lkey: self.0,
                rkey: self.0 + 10,
            }
        }
    }

    // SAFETY: test registration checks metadata only and keeps no reference.
    unsafe impl MemoryRegistrar for Device {
        fn register(&self, memory: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
            assert!(LEVEL_SIZES.contains(&memory.size()));
            assert_eq!(memory.as_ptr().addr() % ALIGN, 0);
            Ok(Box::new(Device(self.0)))
        }
    }

    fn connect(server: &Arc<ArenaServer>) -> (Arc<BufferPool>, JoinHandle<Result<()>>) {
        let (local, remote) = UnixStream::pair().unwrap();
        let server = server.clone();
        let worker = thread::spawn(move || server.serve(remote));
        (BufferPool::managed(local, 4 * SIZE_64MIB), worker)
    }

    #[test]
    fn shared_thp_settings_preserve_data_and_grants_across_page_boundaries() {
        let off = ArenaOptions::default();
        assert!(!off.transparent_huge_pages);
        let on = ArenaOptions {
            transparent_huge_pages: true,
        };
        for (sdk, daemon) in [(on, off), (off, on)] {
            let server =
                ArenaServer::with_options(vec![Arc::new(Device(7))], Arc::default(), daemon);
            let (local, remote) = UnixStream::pair().unwrap();
            let owner = server.clone();
            let worker = thread::spawn(move || {
                owner.serve_with_staging(remote, ArenaBudget::new(SIZE_4MIB))
            });
            let (app, stage) = if sdk.transparent_huge_pages {
                BufferPool::managed_with_options(local, SIZE_4MIB, SIZE_4MIB, sdk)
            } else {
                BufferPool::managed_preallocated_with_options(local, SIZE_4MIB, SIZE_4MIB, sdk)
                    .unwrap()
            };
            for pool in [&app, &stage] {
                let mut buffer = pool.allocate(SIZE_4MIB).unwrap();
                assert!(buffer.as_ptr().addr().is_multiple_of(ALIGN));
                let mid = SIZE_4MIB / 2;
                assert_eq!(&buffer[mid - 1..=mid], &[0, 0]);
                buffer[mid - 1] = 17;
                let mut grant = WriteGrant::new(vec![buffer]).unwrap();
                let mut view = server.claim(grant.regions()).unwrap().pop().unwrap();
                assert_eq!(view[mid - 1], 17);
                view[mid] = 23;
                drop(view);
                let returned = grant.try_recover().unwrap();
                assert_eq!(&returned[0][mid - 1..=mid], &[17, 23]);
            }
            drop((app, stage));
            worker.join().unwrap().unwrap();
        }
    }

    #[test]
    fn application_only_server_refuses_staging_without_losing_the_stream() {
        let server = ArenaServer::new(Vec::new());
        let (local, remote) = UnixStream::pair().unwrap();
        let worker = thread::spawn(move || server.serve(remote));
        let (app, staging) = BufferPool::managed_with_staging(local, SIZE_4MIB, SIZE_4MIB);
        assert_eq!(
            staging.allocate(1).unwrap_err().kind(),
            ErrorKind::OutOfMemory
        );
        assert_eq!(staging.allocated_memory(), 0);
        drop(staging);
        drop(app.allocate(SIZE_4MIB).unwrap());
        drop(app);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn concurrent_growth_shares_one_stream_and_keeps_allocation_domains_separate() {
        let budget = ArenaBudget::new(SIZE_4MIB);
        let server = ArenaServer::new(vec![Arc::new(Device(7)), Arc::new(Device(9))]);
        let (local, remote) = UnixStream::pair().unwrap();
        let worker = {
            let server = server.clone();
            let budget = budget.clone();
            thread::spawn(move || server.serve_with_staging(remote, budget))
        };
        let (app, staging) = BufferPool::managed_with_staging(local, SIZE_1MIB, SIZE_4MIB);
        let start = Barrier::new(2);
        let (a, b) = thread::scope(|scope| {
            let worker = scope.spawn(|| {
                start.wait();
                app.allocate(SIZE_1MIB).unwrap()
            });
            start.wait();
            let staged = staging.allocate(SIZE_4MIB).unwrap();
            (worker.join().unwrap(), staged)
        });
        assert_eq!(app.allocated_memory(), SIZE_1MIB);
        assert_eq!(staging.allocated_memory(), SIZE_4MIB);
        assert_eq!(budget.allocated_memory(), SIZE_4MIB);
        assert!(!b.belongs_to(&app));
        let (_, mut separate) = WriteGrant::new(vec![a, b]).unwrap_err();
        let mut grant = WriteGrant::new(vec![separate.pop().unwrap()]).unwrap();
        let claim = server.claim(grant.regions()).unwrap();
        assert_eq!(claim[0].memory_key(1).unwrap().lkey, 9);
        assert!(grant.try_recover().is_none());
        // An outstanding SEND can occupy the whole staging pool while a
        // callback reuses the application's entire budget.
        drop(separate);
        drop(app.allocate(SIZE_1MIB).unwrap());
        drop(claim);
        drop(grant.try_recover().unwrap());
        drop((app, staging));
        worker.join().unwrap().unwrap();
        drop(server);
        assert_eq!(budget.allocated_memory(), 0);
    }

    #[test]
    fn staging_budget_is_shared_between_clients_and_does_not_charge_the_application() {
        let apps = Arc::new(ArenaUsage::default());
        let staging = ArenaBudget::new(SIZE_1MIB);
        let connect = || {
            let server = ArenaServer::with_usage(Vec::new(), apps.clone());
            let (local, remote) = UnixStream::pair().unwrap();
            let budget = staging.clone();
            let worker = thread::spawn(move || server.serve_with_staging(remote, budget));
            let (app, stage) = BufferPool::managed_with_staging(local, SIZE_4MIB, SIZE_4MIB);
            (app, stage, worker)
        };
        let (app_a, stage_a, worker_a) = connect();
        let (app_b, stage_b, worker_b) = connect();
        let full = app_a.allocate(SIZE_4MIB).unwrap();
        let request = stage_a.allocate(SIZE_1MIB).unwrap();
        assert_eq!(apps.allocated_memory(), SIZE_4MIB);
        assert_eq!(staging.allocated_memory(), SIZE_1MIB);
        for pool in [&stage_a, &stage_b] {
            assert_eq!(pool.allocate(1).unwrap_err().kind(), ErrorKind::OutOfMemory);
        }
        drop(request);
        drop(stage_a.allocate(SIZE_1MIB).unwrap());
        drop((full, app_a, stage_a));
        worker_a.join().unwrap().unwrap();
        assert_eq!(staging.allocated_memory(), 0);
        assert_eq!(apps.allocated_memory(), 0);
        drop(app_b.allocate(SIZE_4MIB).unwrap());
        drop((app_b, stage_b));
        worker_b.join().unwrap().unwrap();
    }

    fn staged_pair(
        server: &Arc<ArenaServer>,
        budget: &Arc<ArenaBudget>,
    ) -> (Arc<BufferPool>, Arc<BufferPool>, JoinHandle<Result<()>>) {
        let (local, remote) = UnixStream::pair().unwrap();
        let (app, staging) = BufferPool::managed_with_staging(local, SIZE_4MIB, budget.max);
        let server = server.clone();
        let budget = budget.clone();
        let worker = thread::spawn(move || server.serve_with_staging(remote, budget));
        (app, staging, worker)
    }

    #[test]
    fn staging_retirement_requires_an_idle_client_and_every_import_back() {
        let bytes = 2 * SIZE_4MIB;
        let budget = ArenaBudget::new(bytes);
        let server = ArenaServer::new(vec![Arc::new(Device(7))]);
        let (app, staging, worker) = staged_pair(&server, &budget);
        let mut live = app.allocate(SIZE_4MIB).unwrap();
        live[0] = 42;
        let source = live.managed_region().unwrap();
        let original = server.regions(&[source], 0).unwrap();
        assert_eq!(
            app.release_idle_staging().unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let pair: Vec<_> = (0..2)
            .map(|_| staging.allocate(SIZE_4MIB).unwrap())
            .collect();
        let mut grant = WriteGrant::new(pair).unwrap();
        let old = grant.regions().to_vec();
        assert_ne!(old[0].arena, old[1].arena);
        assert_eq!(staging.release_idle_staging().unwrap(), 0);
        let mut views = server.claim(&old).unwrap();
        drop(views.remove(0));
        // Even a spurious request on the socket cannot unmap the second
        // member when only that member of the vector remains in use.
        assert!(!server.release_staging(bytes as u64));
        assert!(grant.try_recover().is_none());
        views[0][0] = 19;
        assert_eq!(views[0].memory_key(0).unwrap().lkey, 7);
        drop(views);
        let returned = grant.try_recover().unwrap();
        assert_eq!(returned[1][0], 19);
        assert_eq!(staging.release_idle_staging().unwrap(), 0);
        drop(returned);
        assert!(!server.release_staging(SIZE_4MIB as u64));
        assert_eq!(budget.allocated_memory(), bytes);
        assert_eq!(staging.release_idle_staging().unwrap(), bytes);
        assert_eq!(staging.release_idle_staging().unwrap(), 0);
        assert_eq!(staging.allocated_memory(), 0);
        assert_eq!(budget.allocated_memory(), 0);
        assert_eq!(server.application.allocated_memory(), SIZE_4MIB);
        assert_eq!(live[0], 42);
        assert_eq!(server.regions(&[source], 0).unwrap(), original);
        // A second session can immediately reuse the returned budget.
        let second = ArenaServer::new(Vec::new());
        let (other, stage2, worker2) = staged_pair(&second, &budget);
        drop(stage2.allocate(SIZE_4MIB).unwrap());
        let fresh = staging.allocate(SIZE_4MIB).unwrap();
        let id = fresh.managed_region().unwrap().arena;
        assert!(old.iter().all(|r| r.arena != id));
        assert!(server.claim(&old).is_err());
        assert!(server.regions(&old, 0).is_err());
        assert_eq!(budget.allocated_memory(), bytes);
        drop((live, fresh, app, staging, other, stage2));
        worker.join().unwrap().unwrap();
        worker2.join().unwrap().unwrap();
    }

    #[test]
    fn raw_key_export_refuses_retirement_and_restores_the_allocator() {
        let budget = ArenaBudget::new(SIZE_1MIB);
        let server = ArenaServer::new(vec![Arc::new(Device(7))]);
        let (app, staging, worker) = staged_pair(&server, &budget);
        let block = staging.allocate(SIZE_1MIB).unwrap();
        let old = block.managed_region().unwrap();
        let key = server.regions(&[old], 0).unwrap();
        drop(block);
        assert_eq!(staging.release_idle_staging().unwrap(), 0);
        assert_eq!(staging.allocated_memory(), SIZE_1MIB);
        assert_eq!(budget.allocated_memory(), SIZE_1MIB);
        let reused = staging.allocate(SIZE_1MIB).unwrap();
        assert_eq!(reused.managed_region().unwrap(), old);
        assert_eq!(server.regions(&[old], 0).unwrap(), key);
        drop(app.allocate(SIZE_4MIB).unwrap());
        drop((app, staging, reused));
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn ambiguous_retirement_never_reinstalls_a_stale_mapping() {
        let (local, mut peer) = UnixStream::pair().unwrap();
        let worker = thread::spawn(move || {
            assert!(matches!(
                ipc::requested(&peer).unwrap(),
                Some(ipc::Request::Staging(_))
            ));
            let (fd, server) = Mapping::create(42, SIZE_1MIB).unwrap();
            assert!(ipc::offer(&peer, 42, fd).unwrap());
            ipc::confirm(&peer, true).unwrap();
            assert!(
                matches!(ipc::requested(&peer).unwrap(), Some(ipc::Request::ReleaseStaging{bytes}) if bytes == SIZE_1MIB as u64)
            );
            drop(server);
            peer.write_all(&[0xff]).unwrap();
            assert!(ipc::requested(&peer).unwrap().is_none());
        });
        let (app, staging) = BufferPool::managed_with_staging(local, SIZE_1MIB, SIZE_1MIB);
        drop(staging.allocate(SIZE_1MIB).unwrap());
        assert_eq!(
            staging.release_idle_staging().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(staging.allocated_memory(), 0);
        assert!(staging.allocate(SIZE_1MIB).is_err());
        assert!(app.allocate(SIZE_1MIB).is_err());
        worker.join().unwrap();
    }

    #[test]
    fn retirement_drains_live_thread_caches_before_reusing_the_same_pool() {
        let budget = ArenaBudget::new(SIZE_4MIB);
        let server = ArenaServer::new(Vec::new());
        let (app, staging, worker) = staged_pair(&server, &budget);
        let barrier = Barrier::new(2);
        thread::scope(|scope| {
            let cache = scope.spawn(|| {
                let chunk = staging.allocate(1).unwrap();
                let old = chunk.managed_region().unwrap().arena;
                drop(chunk);
                barrier.wait();
                barrier.wait();
                let mut fresh = staging.allocate(1).unwrap();
                assert_ne!(fresh.managed_region().unwrap().arena, old);
                fresh[0] = 17;
                fresh
            });
            barrier.wait();
            let released = staging.release_idle_staging().unwrap();
            barrier.wait();
            assert_eq!(released, SIZE_4MIB);
            let live = cache.join().unwrap();
            assert_eq!(staging.release_idle_staging().unwrap(), 0);
            assert_eq!(live[0], 17);
        });
        assert_eq!(staging.release_idle_staging().unwrap(), SIZE_4MIB);
        drop((app, staging));
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn staging_retirement_never_steals_a_waiters_handoff() {
        use std::task::{Context, Poll, Waker};
        let budget = ArenaBudget::new(SIZE_1MIB);
        let server = ArenaServer::new(Vec::new());
        let (app, staging, worker) = staged_pair(&server, &budget);
        let root = staging.allocate(SIZE_1MIB).unwrap();
        let arena = root.managed_region().unwrap().arena;
        let mut cx = Context::from_waker(Waker::noop());
        let mut waiter = Box::pin(staging.async_allocate(SIZE_1MIB));
        assert!(waiter.as_mut().poll(&mut cx).is_pending());
        drop(root);
        assert_eq!(staging.release_idle_staging().unwrap(), 0);
        let Poll::Ready(Ok(reused)) = waiter.as_mut().poll(&mut cx) else {
            panic!("lost direct handoff")
        };
        assert_eq!(reused.managed_region().unwrap().arena, arena);
        drop((waiter, reused));
        assert_eq!(staging.release_idle_staging().unwrap(), SIZE_1MIB);
        drop((app, staging));
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn racing_staging_retirement_and_claims_preserve_bytes() {
        let budget = ArenaBudget::new(SIZE_16MIB);
        let server = ArenaServer::new(Vec::new());
        let (app, staging, worker) = staged_pair(&server, &budget);
        let barrier = Barrier::new(5);
        thread::scope(|scope| {
            let mut workers = Vec::new();
            for (lane, size) in [8, 64 << 10, 256 << 10, SIZE_1MIB].into_iter().enumerate() {
                let (barrier, staging, server) = (&barrier, &staging, &server);
                workers.push(scope.spawn(move || {
                    barrier.wait();
                    for tag in 0..64_u8 {
                        let mut block = staging.allocate(size).unwrap();
                        block[0] = tag;
                        let mut grant = WriteGrant::new(vec![block]).unwrap();
                        let mut imported = server.claim(grant.regions()).unwrap();
                        assert_eq!(imported[0][0], tag);
                        imported[0][0] ^= lane as u8;
                        thread::yield_now();
                        drop(imported);
                        let returned = grant.try_recover().unwrap();
                        assert_eq!(returned[0][0], tag ^ lane as u8);
                        drop(returned);
                        thread::yield_now();
                    }
                }));
            }
            barrier.wait();
            for _ in 0..128 {
                staging.release_idle_staging().unwrap();
                thread::yield_now();
            }
            // Implicit scope joins can return while TLS destructors still
            // hold chunks in transit from a worker's cache to the pool.
            for worker in workers {
                worker.join().unwrap();
            }
        });
        staging.release_idle_staging().unwrap();
        assert_eq!(budget.allocated_memory(), 0);
        drop((app, staging));
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn trimming_an_imported_buffer_preserves_the_claim_and_registration() {
        let server = ArenaServer::new(vec![Arc::new(Device(7))]);
        let (pool, worker) = connect(&server);
        let mut local = pool.allocate(8).unwrap();
        local.set_len(8);
        local.copy_from_slice(b"headbody");
        let original = (local.as_ptr(), local.len(), local.capacity());
        assert!(!local.is_imported());
        assert!(local.trim_imported_prefix(0).is_err());
        assert!(local.trim_imported_prefix(4).is_err());
        assert_eq!((local.as_ptr(), local.len(), local.capacity()), original);

        let mut grant = WriteGrant::new(vec![local]).unwrap();
        let mut view = server.claim(grant.regions()).unwrap().pop().unwrap();
        assert!(view.is_imported());
        let before = view.remote_buffer_info(0).unwrap();
        view.set_len(7);
        view.trim_imported_prefix(0).unwrap();
        for invalid in [8, usize::MAX] {
            assert!(view.trim_imported_prefix(invalid).is_err());
            assert_eq!((view.len(), view.capacity()), (7, 8));
            assert_eq!(view.as_ptr() as u64, before.addr);
        }
        view.trim_imported_prefix(4).unwrap();
        assert_eq!(view.as_slice(), b"bod");
        assert_eq!(view.capacity(), 4);
        let after = view.remote_buffer_info(0).unwrap();
        assert_eq!(
            (after.addr, after.len, after.key),
            (before.addr + 4, 3, before.key)
        );
        view.set_len(4);
        view[0] = b'B';
        view.trim_imported_prefix(4).unwrap();
        assert_eq!((view.len(), view.capacity()), (0, 0));
        assert!(view.extend_from_slice(b"!").is_err());
        assert!(grant.try_recover().is_none());
        drop(view);
        let returned = grant.try_recover().unwrap();
        assert_eq!(returned[0].as_ptr(), original.0);
        assert_eq!(returned[0].as_slice(), b"headBody");
        assert!(server.claim(grant.regions()).is_err());
        drop(returned);
        drop(pool);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn passes_an_independent_growth_stream() {
        let (mut control, mut peer) = UnixStream::pair().unwrap();
        let (growth, mut endpoint) = UnixStream::pair().unwrap();
        send_stream(&control, &growth).unwrap();
        drop(growth);
        control.write_all(b"rest").unwrap();
        let mut growth = recv_stream(&peer).unwrap();
        growth.write_all(b"data").unwrap();
        let mut bytes = [0; 4];
        peer.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"rest");
        endpoint.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"data");
        control.write_all(&[1]).unwrap();
        assert!(recv_stream(&peer).is_err());
    }

    #[test]
    fn translated_regions_use_manager_mappings_and_device_order() {
        let server = ArenaServer::new(vec![Arc::new(Device(7)), Arc::new(Device(5))]);
        let (pool, worker) = connect(&server);
        let mut small = pool.allocate(13).unwrap();
        small.set_len(13);
        let mut big = pool.allocate(SIZE_64MIB).unwrap();
        big.set_len(5);
        let regions = [
            small.managed_region().unwrap(),
            big.managed_region().unwrap(),
        ];
        assert_ne!(regions[0].arena, regions[1].arena);
        assert!(small.belongs_to(&pool));
        assert!(small.memory_key(0).is_err());
        assert!(server.claim(&regions).is_err());
        assert!(server.regions(&regions, 2).is_err());
        let expected = server.regions(&regions, 1).unwrap();
        assert_eq!(expected.capacity(), regions.len());
        assert_eq!(expected[0].key.lkey, 5);
        assert_ne!(expected[0].addr, small.as_ptr() as u64);
        assert_eq!(server.regions(&regions, 0).unwrap()[1].key.rkey, 17);
        for bad in [
            Region {
                arena: 0,
                ..regions[0]
            },
            Region {
                offset: u64::MAX,
                ..regions[0]
            },
            Region {
                len: u64::MAX,
                ..regions[0]
            },
        ] {
            assert!(server.regions(&[bad], 0).is_err());
        }
        small.copy_from_slice(b"hello, world!");
        let mut grant = WriteGrant::new(vec![small, big]).unwrap();
        let mut imported = server.claim(grant.regions()).unwrap();
        assert_eq!(&*imported[0], b"hello, world!");
        assert_eq!(imported[0].remote_buffer_info(1).unwrap(), expected[0]);
        assert_eq!(imported[1].remote_buffer_info(1).unwrap(), expected[1]);
        assert!(imported[0].managed_region().is_err());
        assert_eq!(imported[0].capacity(), 13);
        imported[1].copy_from_slice(b"world");
        assert_eq!(
            server.claim(grant.regions()).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        drop(imported);
        let mut imported = server.claim(grant.regions()).unwrap();
        imported[0][0] = b'H';
        drop(imported.remove(0));
        assert!(grant.try_recover().is_none());
        assert!(server.claim(grant.regions()).is_err());
        drop(imported);
        let recovered = grant.try_recover().unwrap();
        assert_eq!(&*recovered[0], b"Hello, world!");
        assert_eq!(&*recovered[1], b"world");
        assert!(grant.try_recover().is_none());
        assert!(server.claim(grant.regions()).is_err());
        drop(recovered);
        drop(pool);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn concurrent_cold_misses_share_one_registration() {
        for (count, size) in [(4, SIZE_1MIB), (16, 64 * 1024)] {
            let server = ArenaServer::new(vec![Arc::new(Device(1))]);
            let (pool, worker) = connect(&server);
            let start = Barrier::new(count);
            let buffers: Vec<_> = thread::scope(|scope| {
                let tasks: Vec<_> = (0..count)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            pool.allocate(size).unwrap()
                        })
                    })
                    .collect();
                tasks.into_iter().map(|t| t.join().unwrap()).collect()
            });
            assert_eq!(server.arenas.read().unwrap().len(), 1);
            assert_eq!(server.application.allocated_memory(), SIZE_4MIB);
            assert_eq!(pool.allocated_memory(), SIZE_4MIB);
            let mut grant = WriteGrant::new(buffers).unwrap();
            let mut claimed = server.claim(grant.regions()).unwrap();
            for (i, buffer) in claimed.iter_mut().enumerate() {
                buffer[size - 1] = i as u8;
            }
            drop(claimed);
            for (i, buffer) in grant.try_recover().unwrap().iter().enumerate() {
                assert_eq!(buffer[size - 1], i as u8);
            }
            drop(pool.allocate(SIZE_4MIB).unwrap());
            assert_eq!(pool.allocated_memory(), SIZE_4MIB);
            drop(pool);
            worker.join().unwrap().unwrap();
        }
    }

    #[test]
    fn managed_roots_scale_up_and_coalesce_only_within_each_registration() {
        let server = ArenaServer::new(Vec::new());
        let (local, remote) = UnixStream::pair().unwrap();
        let owner = server.clone();
        let worker = thread::spawn(move || owner.serve(remote));
        let pool = BufferPool::managed(local, 2 * SIZE_64MIB);
        let mut held = Vec::new();
        for (count, bytes, roots) in [
            (4, SIZE_4MIB, 1),
            (16, SIZE_16MIB, 4),
            (32, 2 * SIZE_16MIB, 5),
            (64, SIZE_64MIB, 7),
            (65, 2 * SIZE_64MIB, 8),
        ] {
            while held.len() < count {
                held.push(pool.allocate(SIZE_1MIB).unwrap());
            }
            assert_eq!(pool.allocated_memory(), bytes);
            assert_eq!(server.application.allocated_memory(), bytes);
            assert_eq!(server.arenas.read().unwrap().len(), roots);
        }
        drop(held);
        let buffers: Vec<_> = [
            SIZE_64MIB, SIZE_16MIB, SIZE_16MIB, SIZE_16MIB, SIZE_4MIB, SIZE_4MIB, SIZE_4MIB,
            SIZE_4MIB,
        ]
        .map(|size| pool.allocate(size).unwrap())
        .into();
        assert!(pool.allocate(1).is_err());
        let mut grant = WriteGrant::new(buffers).unwrap();
        drop(server.claim(grant.regions()).unwrap());
        drop(grant.try_recover().unwrap());
        drop(pool);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn sdk_limits_are_independent_and_exclude_grant_metadata() {
        let usage = Arc::new(ArenaUsage::default());
        let one = ArenaServer::with_usage(Vec::new(), usage.clone());
        let two = ArenaServer::with_usage(vec![Arc::new(Device(3))], usage.clone());
        let connect = |server: &Arc<ArenaServer>, limit| {
            let (local, remote) = UnixStream::pair().unwrap();
            let server = server.clone();
            (
                BufferPool::managed(local, limit),
                thread::spawn(move || server.serve(remote)),
            )
        };
        let (a, w1) = connect(&one, SIZE_4MIB);
        let (b, w2) = connect(&two, SIZE_1MIB);
        let large = a.allocate(SIZE_4MIB).unwrap();
        assert_eq!(a.allocate(1).unwrap_err().kind(), ErrorKind::OutOfMemory);
        let small = b.allocate(SIZE_1MIB).unwrap();
        assert_eq!(b.allocated_memory(), SIZE_1MIB);
        assert_eq!(b.allocate(1).unwrap_err().kind(), ErrorKind::OutOfMemory);
        assert_eq!(usage.allocated_memory(), SIZE_4MIB + SIZE_1MIB);
        let mut grant = WriteGrant::new(vec![small]).unwrap();
        let region = grant.regions()[0];
        for bad in [
            Region {
                offset: SIZE_1MIB as u64,
                len: 0,
                ..region
            },
            Region {
                len: region.len + 1,
                ..region
            },
        ] {
            assert!(two.regions(&[bad], 0).is_err());
            assert!(two.claim(&[bad]).is_err());
        }
        assert_eq!(two.regions(&[region], 0).unwrap()[0].len, SIZE_1MIB as u64);
        drop(two.claim(&[region]).unwrap());
        drop(grant.try_recover().unwrap());
        drop((large, a, b));
        w1.join().unwrap().unwrap();
        w2.join().unwrap().unwrap();
        drop((one, two));
        assert_eq!(usage.allocated_memory(), 0);
    }

    #[test]
    fn async_waits_only_for_a_root_that_can_return_the_requested_node() {
        use std::task::{Context, Poll, Waker};
        let server = ArenaServer::new(Vec::new());
        let (local, remote) = UnixStream::pair().unwrap();
        let worker = thread::spawn(move || server.serve(remote));
        let pool = BufferPool::managed(local, SIZE_4MIB + SIZE_1MIB);
        let big = pool.allocate(SIZE_4MIB).unwrap();
        let leaf = pool.allocate(SIZE_1MIB).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        {
            let mut impossible = std::pin::pin!(pool.async_allocate(SIZE_16MIB));
            assert!(matches!(impossible.as_mut().poll(&mut cx),
                Poll::Ready(Err(e)) if e.kind() == ErrorKind::OutOfMemory));
            let mut waiter = std::pin::pin!(pool.async_allocate(SIZE_4MIB));
            assert!(waiter.as_mut().poll(&mut cx).is_pending());
            drop(leaf);
            assert!(waiter.as_mut().poll(&mut cx).is_pending());
            drop(big);
            assert!(matches!(waiter.as_mut().poll(&mut cx),
                Poll::Ready(Ok(buffer)) if buffer.len() == SIZE_4MIB));
        }
        drop(pool);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn claims_require_the_original_complete_vector_and_generation() {
        let server = ArenaServer::new(Vec::new());
        let (pool, worker) = connect(&server);
        let foreign = BufferPool::new(Vec::new());
        let a = pool.allocate(1).unwrap();
        let b = pool.allocate(1).unwrap();
        let c = pool.allocate(1).unwrap();
        let (_, mut buffers) =
            WriteGrant::new(vec![a, b, c, foreign.allocate(1).unwrap()]).unwrap_err();
        assert!(!buffers.pop().unwrap().belongs_to(&pool));
        let mut grant = WriteGrant::new(buffers).unwrap();
        let regions = grant.regions().to_vec();
        let (a, b, c) = (regions[0], regions[1], regions[2]);
        for forged in [
            vec![a],
            vec![b, c, a],
            vec![a, c, b],
            vec![a, b, b],
            vec![a, b, Region { len: 0, ..c }],
            vec![a, b, Region { offset: 1, ..c }],
            vec![
                Region {
                    grant: a.grant | 1,
                    ..a
                },
                b,
                c,
            ],
        ] {
            assert!(server.claim(&forged).is_err());
        }
        drop(server.claim(&regions).unwrap());
        let mut other = WriteGrant::new(grant.try_recover().unwrap()).unwrap();
        assert!(server.claim(&regions).is_err());
        drop(server.claim(other.regions()).unwrap());
        other.seal();
        assert!(server.claim(other.regions()).is_err());
        drop(other);
        drop(pool);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn disconnect_retires_only_unclaimed_arenas_even_with_an_active_peer() {
        let usage = Arc::new(ArenaUsage::default());
        let one = ArenaServer::with_usage(vec![Arc::new(Device(1))], usage.clone());
        let two = ArenaServer::with_usage(vec![Arc::new(Device(2))], usage.clone());
        let (local, remote) = UnixStream::pair().unwrap();
        let shutdown = local.try_clone().unwrap();
        let a = BufferPool::managed(local, 2 * SIZE_4MIB);
        let (b, w2) = connect(&two);
        let owner = one.clone();
        let w1 = thread::spawn(move || owner.serve(remote));
        let mut grant = WriteGrant::new(vec![a.allocate(SIZE_4MIB).unwrap()]).unwrap();
        let spare = a.allocate(SIZE_4MIB).unwrap();
        let keep = b.allocate(SIZE_4MIB).unwrap();
        assert!(two.claim(grant.regions()).is_err());
        assert!(two.regions(grant.regions(), 0).is_err());
        assert!(one.regions(&[keep.managed_region().unwrap()], 0).is_err());
        let imported = one.claim(grant.regions()).unwrap();
        assert_eq!(usage.allocated_memory(), 3 * SIZE_4MIB);
        // The application process disappears while DMA retains one buffer.
        shutdown.shutdown(std::net::Shutdown::Both).unwrap();
        w1.join().unwrap().unwrap();
        one.retire();
        assert!(one.regions(grant.regions(), 0).is_err());
        assert!(one.claim(grant.regions()).is_err());
        drop((spare, a));
        assert_eq!(usage.allocated_memory(), 2 * SIZE_4MIB);
        assert!(grant.try_recover().is_none());
        drop(imported);
        drop(grant.try_recover().unwrap());
        assert_eq!(usage.allocated_memory(), SIZE_4MIB);
        assert!(two.regions(&[keep.managed_region().unwrap()], 0).is_ok());
        drop((keep, b, two));
        w2.join().unwrap().unwrap();
        assert_eq!(usage.allocated_memory(), 0);
    }

    #[test]
    fn seal_and_claim_are_mutually_exclusive() {
        let server = ArenaServer::new(Vec::new());
        let (pool, worker) = connect(&server);
        let mut buffer = pool.allocate(1).unwrap();
        for _ in 0..32 {
            let mut grant = WriteGrant::new(vec![buffer]).unwrap();
            let regions = grant.regions().to_vec();
            let start = Barrier::new(2);
            let (claim, recovered) = thread::scope(|scope| {
                let claimant = scope.spawn(|| {
                    start.wait();
                    server.claim(&regions)
                });
                start.wait();
                let recovered = grant.try_recover();
                (claimant.join().unwrap(), recovered)
            });
            assert_ne!(claim.is_ok(), recovered.is_some());
            drop(claim);
            assert!(server.claim(&regions).is_err());
            buffer = recovered
                .or_else(|| grant.try_recover())
                .unwrap()
                .pop()
                .unwrap();
        }
        drop(buffer);
        drop(pool);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn partial_registration_failure_releases_capacity_and_allows_retry() {
        #[derive(Debug)]
        struct FailOnce(AtomicBool);

        // SAFETY: this mock returns a key or an error without retaining memory.
        unsafe impl MemoryRegistrar for FailOnce {
            fn register(&self, _: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
                if self.0.swap(false, Ordering::Relaxed) {
                    Err(Error::other("registration refused"))
                } else {
                    Ok(Box::new(Device(7)))
                }
            }
        }

        let usage = Arc::new(ArenaUsage::default());
        let server = ArenaServer::with_usage(
            vec![
                Arc::new(Device(2)),
                Arc::new(FailOnce(AtomicBool::new(true))),
            ],
            usage.clone(),
        );
        let (pool, worker) = connect(&server);
        assert!(pool.allocate(1).is_err());
        assert_eq!(usage.allocated_memory(), 0);
        assert_eq!(pool.allocated_memory(), 0);
        let buffer = pool.allocate(1).unwrap();
        let region = buffer.managed_region().unwrap();
        assert_eq!(server.regions(&[region], 1).unwrap()[0].key.lkey, 7);
        drop(buffer);
        drop(pool);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn concurrent_growth_serializes_descriptors_and_keeps_claims_after_disconnect() {
        #[derive(Debug)]
        struct Provider(Arc<()>);
        #[derive(Debug)]
        struct Handle(std::sync::Weak<()>);
        impl Registration for Handle {
            fn memory_key(&self) -> MemoryKey {
                MemoryKey::default()
            }
        }
        impl Drop for Handle {
            fn drop(&mut self) {
                assert!(
                    self.0.upgrade().is_some(),
                    "provider dropped before registration"
                );
            }
        }
        // SAFETY: this mock observes provider lifetime without accessing memory.
        unsafe impl MemoryRegistrar for Provider {
            fn register(&self, _: &Arc<AlignedMemory>) -> Result<Box<dyn Registration>> {
                Ok(Box::new(Handle(Arc::downgrade(&self.0))))
            }
        }
        let usage = Arc::new(ArenaUsage::default());
        let server = ArenaServer::with_usage(vec![Arc::new(Provider(Arc::new(())))], usage.clone());
        let (local, remote) = UnixStream::pair().unwrap();
        let shutdown = local.try_clone().unwrap();
        let pool = BufferPool::managed(local, 4 * SIZE_64MIB);
        let worker = {
            let server = server.clone();
            thread::spawn(move || server.serve(remote))
        };
        let buffers: Vec<_> = thread::scope(|scope| {
            let workers: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| pool.allocate(SIZE_64MIB).unwrap()))
                .collect();
            workers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        let mut grant = WriteGrant::new(buffers).unwrap();
        let mut imported = server.claim(grant.regions()).unwrap();
        shutdown.shutdown(std::net::Shutdown::Both).unwrap();
        worker.join().unwrap().unwrap();
        drop(server);
        assert_eq!(usage.allocated_memory(), 4 * SIZE_64MIB);
        assert!(grant.try_recover().is_none());
        let mut taken = imported[0].take();
        drop(imported);
        assert!(grant.try_recover().is_none());
        taken[0] = b'R';
        drop(taken);
        assert_eq!(grant.try_recover().unwrap()[0][0], b'R');
        assert_eq!(usage.allocated_memory(), 0);
    }
}
