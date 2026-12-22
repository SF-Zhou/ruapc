//! Blocking descriptor transfer and aligned shared mappings.

use std::{
    ffi::c_void,
    io::{Error, ErrorKind, IoSlice, IoSliceMut, Read, Result, Write},
    mem::MaybeUninit,
    net::Shutdown,
    os::{
        fd::{AsFd, OwnedFd},
        unix::net::UnixStream,
    },
    ptr::{self, NonNull},
    slice,
    sync::Arc,
    time::{Duration, Instant},
};

use rustix::{
    fs::{self, FallocateFlags, MemfdFlags, SealFlags},
    io::{Errno, retry_on_intr},
    mm::{self, Advice, MapFlags, ProtFlags},
    net::{
        self, AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags,
        SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketType, sockopt,
    },
    param::page_size,
};

use super::{grant::slots_bytes, invalid};
use crate::{AlignedMemory, aligned::ALIGN, buddy::LEVEL_SIZES};

const STREAM: u8 = 1;
const REGISTER: u8 = 2;
const LIMIT: u8 = 3;
const FAILED: u8 = 4;
const ACCEPT: u8 = 5;
const REJECT: u8 = 6;
const RELEASE_STAGING: u8 = 8;
const PIDFD: u8 = 10;
const NO_PIDFD: u8 = 11;
const STAGING: u8 = 12;
const STAGING_BACKOFF: Duration = Duration::from_millis(50);

const fn map_len(size: usize) -> usize {
    size + slots_bytes(size)
}

// Older kernels reject MADV_POPULATE_WRITE on this writable memfd.
// Reserve the backing first so allocation errors can be returned before
// a store to a sparse page could raise SIGBUS.
fn populate_legacy(fd: &OwnedFd, bytes: &mut [u8], cause: Errno) -> Result<()> {
    if !matches!(cause, Errno::INVAL | Errno::NOSYS) {
        return Err(cause.into());
    }
    retry_on_intr(|| fs::fallocate(fd, FallocateFlags::empty(), 0, bytes.len() as u64))?;
    for page in bytes.chunks_mut(page_size()) {
        // SAFETY: each chunk is nonempty and exclusively writable. Keep
        // the faulting store even though the fresh mapping reads as zero.
        unsafe { ptr::write_volatile(&mut page[0], 0) };
    }
    Ok(())
}

pub(super) fn send_fd(socket: &UnixStream, tag: u8, fd: impl AsFd) -> Result<()> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    let fds = [fd.as_fd()];
    assert!(control.push(SendAncillaryMessage::ScmRights(&fds)));
    let sent = retry_on_intr(|| {
        net::sendmsg(
            socket,
            &[IoSlice::new(&[tag])],
            &mut control,
            SendFlags::NOSIGNAL,
        )
    })?;
    if sent != 1 {
        return Err(ErrorKind::WriteZero.into());
    }
    Ok(())
}

// A plain read of the tag would discard an attached descriptor.
fn recv_packet(socket: &UnixStream) -> Result<Option<(u8, Option<OwnedFd>)>> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut tag = [0];
    let msg = retry_on_intr(|| {
        net::recvmsg(
            socket,
            &mut [IoSliceMut::new(&mut tag)],
            &mut control,
            RecvFlags::CMSG_CLOEXEC,
        )
    })?;
    if msg.bytes == 0 {
        return Ok(None);
    }
    if msg.flags.contains(ReturnFlags::CTRUNC) {
        return Err(invalid("truncated ancillary data"));
    }
    let mut messages = control.drain();
    let fd = match messages.next() {
        None => None,
        Some(RecvAncillaryMessage::ScmRights(mut rights)) => {
            let fd = rights.next().ok_or_else(|| invalid("empty rights"))?;
            if rights.next().is_some() || messages.next().is_some() {
                return Err(invalid("too many descriptors"));
            }
            Some(fd)
        }
        Some(_) => return Err(invalid("unexpected ancillary data")),
    };
    Ok(Some((tag[0], fd)))
}

pub(super) fn recv_fd(socket: &UnixStream, expected: u8) -> Result<OwnedFd> {
    let (tag, fd) = recv_packet(socket)?.ok_or(ErrorKind::UnexpectedEof)?;
    if expected == STREAM && tag == LIMIT && fd.is_none() {
        return Err(ErrorKind::ResourceBusy.into());
    }
    if tag == expected
        && let Some(fd) = fd
    {
        return Ok(fd);
    }
    Err(invalid("expected exactly one file descriptor"))
}

/// Passes an established growth stream over the control connection.
/// This synchronous handshake writes one byte and one file descriptor.
pub fn send_stream(control: &UnixStream, stream: &UnixStream) -> Result<()> {
    send_fd(control, STREAM, stream)
}

/// Refuses a growth stream before allocating or transferring any descriptors.
pub fn refuse_stream(mut control: &UnixStream) -> Result<()> {
    control.write_all(&[LIMIT])
}

/// Receives a dedicated growth stream before starting buffered control I/O.
/// A peer refusing admission returns [`ErrorKind::ResourceBusy`].
pub fn recv_stream(control: &UnixStream) -> Result<UnixStream> {
    let fd = recv_fd(control, STREAM)?;
    if sockopt::socket_type(&fd)? != SocketType::STREAM
        || sockopt::socket_domain(&fd)? != AddressFamily::UNIX
    {
        return Err(invalid("expected a Unix stream"));
    }
    let stream = UnixStream::from(fd);
    stream.peer_addr()?;
    stream.set_nonblocking(false)?;
    Ok(stream)
}

enum Backing {
    // Owns the entire reservation, including alignment padding. Registration
    // covers only the data prefix. The unregistered tail holds grant slots.
    Mapping(*mut c_void),
    // An aligned RX buddy root retains its parent mapping and registration
    // budget through the last Buffer, including a buffer owned by the SQ.
    Window {
        _mapping: Arc<AlignedMemory>,
        _budget: super::Reservation,
    },
}

pub(crate) struct Mapping {
    pub(crate) id: u64,
    pub(crate) size: usize,
    backing: Backing,
    data: NonNull<u8>,
}

impl Mapping {
    fn map(id: u64, fd: &OwnedFd, size: usize) -> Result<AlignedMemory> {
        assert!(LEVEL_SIZES.contains(&size) || size == super::rx::MAPPING_SIZE);
        // SAFETY: let Linux choose a fresh, inaccessible reservation.
        let reservation = unsafe {
            mm::mmap_anonymous(
                ptr::null_mut(),
                map_len(size) + ALIGN,
                ProtFlags::empty(),
                MapFlags::PRIVATE,
            )?
        };
        let mut mapping = Self {
            id,
            size,
            backing: Backing::Mapping(reservation),
            data: NonNull::dangling(),
        };
        let address = reservation.map_addr(|addr| addr.next_multiple_of(ALIGN));
        // SAFETY: the fixed range lies entirely inside our private reservation.
        // This size-sealed memfd belongs to one cooperating client and manager.
        // No byte slices are created here. The pool and grants serialize access.
        let data = unsafe {
            mm::mmap(
                address,
                map_len(size),
                ProtFlags::READ | ProtFlags::WRITE,
                MapFlags::SHARED | MapFlags::FIXED,
                fd,
                0,
            )?
        };
        mapping.data = NonNull::new(data.cast()).ok_or_else(|| invalid("null arena mapping"))?;
        Ok(AlignedMemory::shared(mapping))
    }

    pub(crate) fn data(&self) -> NonNull<u8> {
        self.data
    }

    pub(crate) fn is_window(&self) -> bool {
        matches!(self.backing, Backing::Window { .. })
    }

    /// # Safety
    ///
    /// Only the exclusive RX grower may split the parent into windows.
    /// No two live windows can overlap. No other access to the parent data
    /// is permitted except via the RX publication protocol.
    pub(super) unsafe fn window(
        mapping: Arc<AlignedMemory>,
        offset: usize,
        budget: super::Reservation,
    ) -> AlignedMemory {
        assert!(offset.is_multiple_of(ALIGN) && offset <= mapping.size() - budget.size);
        let data = NonNull::new(mapping.as_mut_ptr().wrapping_add(offset)).unwrap();
        AlignedMemory::shared(Self {
            id: 0,
            size: budget.size,
            data,
            backing: Backing::Window {
                _mapping: mapping,
                _budget: budget,
            },
        })
    }

    pub(super) fn create(id: u64, size: usize) -> Result<(OwnedFd, AlignedMemory)> {
        let fd = fs::memfd_create(
            c"ruapc-arena",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )?;
        fs::ftruncate(&fd, map_len(size) as u64)?;
        fs::fcntl_add_seals(&fd, SealFlags::SHRINK | SealFlags::GROW)?;
        let memory = Self::map(id, &fd, size)?;
        Ok((fd, memory))
    }

    fn application(size: usize) -> Result<(OwnedFd, AlignedMemory)> {
        let (fd, memory) = Self::create(0, size)?;
        let len = map_len(size);
        // SAFETY: this fresh writable mapping includes the unregistered grant
        // slots. It has not yet been shared, registered or used by the pool.
        // Charge pages to the SDK before registration. Even a partial failure
        // discards the entire mapping and file.
        unsafe {
            let ptr = memory.as_mut_ptr();
            mm::madvise(ptr.cast(), len, Advice::LinuxDontFork)?;
            if let Err(error) = mm::madvise(ptr.cast(), len, Advice::LinuxPopulateWrite) {
                populate_legacy(&fd, slice::from_raw_parts_mut(ptr, len), error)?;
            }
        }
        Ok((fd, memory))
    }

    pub(super) fn receive(id: u64, fd: OwnedFd, sizes: &[usize]) -> Result<AlignedMemory> {
        Self::receive_mapping(id, fd, sizes, false)
    }

    pub(super) fn receive_application(id: u64, fd: OwnedFd) -> Result<AlignedMemory> {
        Self::receive_mapping(id, fd, &LEVEL_SIZES, true)
    }

    fn receive_mapping(
        id: u64,
        fd: OwnedFd,
        sizes: &[usize],
        populated: bool,
    ) -> Result<AlignedMemory> {
        if !fs::fcntl_get_seals(&fd)?.contains(SealFlags::SHRINK | SealFlags::GROW) {
            return Err(invalid("unsealed managed arena"));
        }
        let stat = fs::fstat(&fd)?;
        let Some(&size) = sizes.iter().find(|&&n| map_len(n) as i64 == stat.st_size) else {
            return Err(invalid("unexpected managed arena size"));
        };
        // Catch an SDK that skipped population before the daemon faults even
        // the grant slots. RX and staging may intentionally be sparse.
        if populated && stat.st_blocks < stat.st_size / 512 {
            return Err(invalid("application arena is not populated"));
        }
        let memory = Self::map(id, &fd, size)?;
        // Admit just one receiver. Existing mappings remain writable.
        // Even simultaneous recipients of a duplicate FD cannot both add SEAL.
        fs::fcntl_add_seals(&fd, SealFlags::FUTURE_WRITE | SealFlags::SEAL)?;
        Ok(memory)
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: we own this whole reservation, including the overlay.
        // No registrations, buffers or grant slot references survive its owner.
        if let Backing::Mapping(base) = self.backing {
            unsafe {
                let _ = mm::munmap(base, map_len(self.size) + ALIGN);
            }
        }
    }
}

/// In-order growth and retirement, shared by both allocation pools.
pub(crate) struct Growth {
    socket: UnixStream,
    staging_refused: Option<(usize, Instant)>,
}

impl Growth {
    pub(crate) fn new(stream: UnixStream) -> Self {
        Self {
            socket: stream,
            staging_refused: None,
        }
    }

    // Only a complete response authorizes the next operation. An interrupted
    // exchange could leave a delayed ID or an outstanding staging handshake.
    // Inner errors are explicit refusals, outer errors poison the stream.
    fn exchange<T>(&self, run: impl FnOnce(&UnixStream) -> Result<Result<T>>) -> Result<T> {
        run(&self.socket).inspect_err(|_| {
            let _ = self.socket.shutdown(Shutdown::Both);
        })?
    }

    pub(crate) fn release_staging(&mut self, bytes: usize) -> Result<bool> {
        let released = self.exchange(|mut socket| {
            let mut request = [RELEASE_STAGING; 9];
            request[1..].copy_from_slice(&(bytes as u64).to_le_bytes());
            socket.write_all(&request)?;
            let mut response = [0];
            socket.read_exact(&mut response)?;
            match response[0] {
                ACCEPT => Ok(Ok(true)),
                REJECT => Ok(Ok(false)),
                _ => Err(invalid("invalid staging release response")),
            }
        })?;
        if released {
            self.staging_refused = None;
        }
        Ok(released)
    }

    pub(crate) fn grow(&mut self, min: usize, max: usize, staging: bool) -> Result<AlignedMemory> {
        if !staging {
            return self.register(LEVEL_SIZES[max]);
        }
        // Optional staging falls back to ordinary IPC under pressure. Avoid
        // a blocking round trip on every miss. A smaller root may still fit.
        if let Some((level, retry)) = self.staging_refused
            && min >= level
            && Instant::now() < retry
        {
            return Err(ErrorKind::OutOfMemory.into());
        }
        self.exchange(|mut socket| {
            socket.write_all(&[STAGING, min as u8, max as u8])?;
            let fd = match recv_packet(socket)?.ok_or(ErrorKind::UnexpectedEof)? {
                (STAGING, Some(fd)) => fd,
                (LIMIT, None) => {
                    return Ok(Err(Error::new(
                        ErrorKind::OutOfMemory,
                        "staging budget exhausted",
                    )));
                }
                (FAILED, None) => {
                    return Ok(Err(Error::other(
                        "staging allocation or registration failed",
                    )));
                }
                _ => return Err(invalid("invalid staging offer")),
            };
            let mut id = [0; 8];
            socket.read_exact(&mut id)?;
            let memory = Mapping::receive(u64::from_le_bytes(id), fd, &LEVEL_SIZES[min..=max]);
            confirm(socket, memory.is_ok())?;
            if memory.is_ok() {
                let mut ready = [0];
                socket.read_exact(&mut ready)?;
                if ready != [ACCEPT] {
                    return Err(invalid("missing staging confirmation"));
                }
            }
            Ok(memory)
        })
        .inspect_err(|error| {
            if error.kind() == ErrorKind::OutOfMemory {
                self.staging_refused = Some((min, Instant::now() + STAGING_BACKOFF));
            }
        })
    }

    fn register(&self, size: usize) -> Result<AlignedMemory> {
        let (fd, mut memory) = Mapping::application(size)?;
        let id = self.exchange(|socket| {
            send_fd(socket, REGISTER, &fd)?;
            let result = read_registration(socket)?;
            if result.is_ok()
                && !fs::fcntl_get_seals(&fd)?.contains(SealFlags::FUTURE_WRITE | SealFlags::SEAL)
            {
                return Err(invalid("unsealed application arena"));
            }
            Ok(result)
        })?;
        memory
            .mapping
            .as_mut()
            .expect("fresh application mapping")
            .id = id;
        Ok(memory)
    }
}

// Success takes one fixed-width reply. An explicit rejection appends a
// bounded provider diagnostic and leaves the stream ready for another root.
pub(super) fn registration_reply(mut socket: &UnixStream, result: &Result<u64>) -> Result<()> {
    match result {
        Ok(id) => socket.write_all(&id.to_le_bytes()),
        Err(error) => {
            let message = error.to_string();
            let bytes = message.as_bytes();
            let len = bytes.len().min(u8::MAX as usize);
            let mut header = [0; 9];
            header[8] = len as u8;
            socket.write_all(&header)?;
            socket.write_all(&bytes[..len])
        }
    }
}

// Only the outer I/O error makes the result ambiguous.
fn read_registration(mut socket: &UnixStream) -> Result<Result<u64>> {
    let mut reply = [0; 8];
    socket.read_exact(&mut reply)?;
    let id = u64::from_le_bytes(reply);
    if id != 0 {
        return Ok(Ok(id));
    }
    let mut len = [0];
    socket.read_exact(&mut len)?;
    let mut message = vec![0; usize::from(len[0])];
    socket.read_exact(&mut message)?;
    Ok(Err(Error::other(format!(
        "managed application registration refused: {}",
        String::from_utf8_lossy(&message)
    ))))
}

#[derive(Debug)]
pub(super) enum Request {
    Register(OwnedFd),
    Staging(&'static [usize]),
    ReleaseStaging { bytes: u64 },
}

/// Application size comes from the sealed file, staging sizes from the request.
pub(super) fn requested(mut socket: &UnixStream) -> Result<Option<Request>> {
    match recv_packet(socket)? {
        None => Ok(None),
        Some((REGISTER, Some(fd))) => Ok(Some(Request::Register(fd))),
        Some((RELEASE_STAGING, None)) => {
            let mut bytes = [0; 8];
            socket.read_exact(&mut bytes)?;
            Ok(Some(Request::ReleaseStaging {
                bytes: u64::from_le_bytes(bytes),
            }))
        }
        Some((STAGING, None)) => {
            let mut levels = [0; 2];
            socket.read_exact(&mut levels)?;
            LEVEL_SIZES
                .get(levels[0] as usize..=levels[1] as usize)
                .filter(|sizes| !sizes.is_empty())
                .map(|sizes| Some(Request::Staging(sizes)))
                .ok_or_else(|| invalid("invalid arena size range"))
        }
        _ => Err(invalid("invalid growth request")),
    }
}

pub(super) fn refuse(mut socket: &UnixStream, error: &Error) -> Result<()> {
    socket.write_all(&[if error.kind() == ErrorKind::OutOfMemory {
        LIMIT
    } else {
        FAILED
    }])
}

pub(super) fn offer(mut socket: &UnixStream, id: u64, fd: OwnedFd) -> Result<bool> {
    send_fd(socket, STAGING, &fd)?;
    socket.write_all(&id.to_le_bytes())?;
    let mut response = [0];
    socket.read_exact(&mut response)?;
    match response[0] {
        ACCEPT if fs::fcntl_get_seals(&fd)?.contains(SealFlags::FUTURE_WRITE | SealFlags::SEAL) => {
            Ok(true)
        }
        ACCEPT => Err(invalid("unsealed client arena")),
        REJECT => Ok(false),
        _ => Err(invalid("invalid growth acknowledgement")),
    }
}

pub(super) fn confirm(mut socket: &UnixStream, accepted: bool) -> Result<()> {
    socket.write_all(&[if accepted { ACCEPT } else { REJECT }])
}

/// Passes a process exit notification descriptor if the SDK could open one.
pub fn send_pidfd(mut socket: &UnixStream, pidfd: Option<OwnedFd>) -> Result<()> {
    match pidfd {
        Some(fd) => send_fd(socket, PIDFD, fd),
        None => socket.write_all(&[NO_PIDFD]),
    }
}

/// Receives the cooperating SDK's optional process exit descriptor.
/// This is a liveness hint only. It does not authenticate a peer.
pub fn recv_pidfd(socket: &UnixStream) -> Result<Option<OwnedFd>> {
    match recv_packet(socket)? {
        Some((PIDFD, Some(fd))) => Ok(Some(fd)),
        Some((NO_PIDFD, None)) => Ok(None),
        None => Err(ErrorKind::UnexpectedEof.into()),
        _ => Err(invalid("invalid SDK process descriptor")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::managed::ArenaServer;

    #[test]
    fn legacy_population_covers_data_and_grant_slots_before_registration() {
        let size = LEVEL_SIZES[0];
        let len = map_len(size);
        let (fd, memory) = Mapping::create(0, size).unwrap();
        // SAFETY: the SDK still owns the entire fresh mapping exclusively.
        let bytes = unsafe { slice::from_raw_parts_mut(memory.as_mut_ptr(), len) };
        populate_legacy(&fd, bytes, Errno::INVAL).unwrap();
        let stat = fs::fstat(&fd).unwrap();
        assert_eq!(stat.st_size, len as i64);
        assert!(stat.st_blocks * 512 >= stat.st_size);
        assert!(bytes.iter().all(|&v| v == 0));
        let server = ArenaServer::new(Vec::new());
        assert_ne!(server.import(fd).unwrap(), 0);
        assert_eq!(server.mapped_bytes(), (size, 0));
    }

    #[test]
    fn legacy_population_touches_one_byte_per_page_including_a_partial_tail() {
        let page = page_size();
        let (fd, _mapping) = Mapping::create(0, LEVEL_SIZES[0]).unwrap();
        // A nonzero sentinel makes the otherwise invisible stores observable.
        let mut bytes = vec![42; 2 * page + 1];
        populate_legacy(&fd, &mut bytes, Errno::NOSYS).unwrap();
        for chunk in bytes.chunks(page) {
            assert_eq!(chunk[0], 0);
            assert!(chunk[1..].iter().all(|&v| v == 42));
        }
    }

    #[test]
    fn population_errors_do_not_touch_pages_or_mask_the_failure() {
        let (fd, _mapping) = Mapping::create(0, LEVEL_SIZES[0]).unwrap();
        let mut bytes = [42];
        for error in [Errno::NOMEM, Errno::FAULT, Errno::PERM, Errno::ACCESS] {
            let result = populate_legacy(&fd, &mut bytes, error).unwrap_err();
            assert_eq!(result.raw_os_error(), Some(error.raw_os_error()));
        }
        assert_eq!(fs::fstat(&fd).unwrap().st_blocks, 0);
        // A sealed, empty memfd cannot reserve even one byte.
        let empty = fs::memfd_create(c"empty", MemfdFlags::ALLOW_SEALING).unwrap();
        fs::fcntl_add_seals(&empty, SealFlags::GROW).unwrap();
        let result = populate_legacy(&empty, &mut bytes, Errno::INVAL).unwrap_err();
        assert_eq!(result.raw_os_error(), Some(Errno::PERM.raw_os_error()));
        assert_eq!(bytes, [42]);
    }

    #[test]
    fn application_registration_requires_fresh_populated_arenas() {
        let server = ArenaServer::new(vec![]);
        let size = LEVEL_SIZES[0];
        let (sparse, _) = Mapping::create(0, size).unwrap();
        assert_eq!(
            server.import(sparse).unwrap_err().kind(),
            ErrorKind::InvalidData
        );

        let (dirty, _) = Mapping::application(size).unwrap();
        // A grant published before acceptance must never become claimable.
        rustix::io::pwrite(&dirty, &4u64.to_ne_bytes(), size as u64).unwrap();
        assert_eq!(
            server.import(dirty).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(server.mapped_bytes(), (0, 0));

        let (fd, _sdk) = Mapping::application(size).unwrap();
        let stat = fs::fstat(&fd).unwrap();
        assert!(stat.st_blocks * 512 >= stat.st_size);
        let duplicate = fd.try_clone().unwrap();
        assert_ne!(server.import(fd).unwrap(), 0);
        let other = ArenaServer::new(vec![]);
        assert!(other.import(duplicate).is_err());
        assert_eq!(server.mapped_bytes(), (size, 0));
        assert_eq!(other.mapped_bytes(), (0, 0));
    }

    #[test]
    fn application_registration_rolls_back_if_the_reply_cannot_be_delivered() {
        let server = ArenaServer::new(vec![]);
        let (sdk, daemon) = UnixStream::pair().unwrap();
        let (fd, _mapping) = Mapping::application(LEVEL_SIZES[0]).unwrap();
        send_fd(&sdk, REGISTER, fd).unwrap();
        sdk.shutdown(Shutdown::Both).unwrap();
        assert_eq!(
            server.serve(daemon).unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        assert_eq!(server.mapped_bytes(), (0, 0));
        assert_eq!(server.application.allocated_memory(), 0);
    }

    #[test]
    fn failed_staging_confirmation_returns_budget_while_the_session_is_live() {
        let server = ArenaServer::new(vec![]);
        let owner = server.clone();
        let budget = crate::managed::ArenaBudget::new(LEVEL_SIZES[0]);
        let shared = budget.clone();
        let (mut sdk, daemon) = UnixStream::pair().unwrap();
        let worker = std::thread::spawn(move || owner.serve_with_staging(daemon, shared));
        let (fd, _app) = Mapping::application(LEVEL_SIZES[0]).unwrap();
        send_fd(&sdk, REGISTER, fd).unwrap();
        read_registration(&sdk).unwrap().unwrap();
        sdk.write_all(&[STAGING, 0, 0]).unwrap();
        let fd = recv_fd(&sdk, STAGING).unwrap();
        let mut id = [0; 8];
        sdk.read_exact(&mut id).unwrap();
        let _stage = Mapping::receive(u64::from_le_bytes(id), fd, &LEVEL_SIZES[..1]).unwrap();
        // The manager receives acceptance but cannot confirm installation.
        sdk.shutdown(Shutdown::Read).unwrap();
        confirm(&sdk, true).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        assert_eq!(budget.allocated_memory(), 0);
        assert_eq!(server.mapped_bytes(), (LEVEL_SIZES[0], 0));
    }

    #[test]
    fn ambiguous_registration_closes_growth_without_installing_an_arena() {
        let (sdk, mut daemon) = UnixStream::pair().unwrap();
        daemon.write_all(&[1; 4]).unwrap();
        daemon.shutdown(Shutdown::Write).unwrap();
        let mut growth = Growth::new(sdk);
        assert_eq!(
            growth.grow(0, 0, false).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        assert!(matches!(
            requested(&daemon).unwrap(),
            Some(Request::Register(_))
        ));
        assert!(requested(&daemon).unwrap().is_none());
        assert!(growth.grow(0, 0, true).is_err());
    }

    #[test]
    fn malformed_growth_wakes_the_peer_even_with_a_control_duplicate() {
        let (mut sdk, daemon) = UnixStream::pair().unwrap();
        let _control = daemon.try_clone().unwrap();
        sdk.write_all(&[REGISTER]).unwrap(); // no descriptor
        let result = ArenaServer::new(vec![]).serve(daemon);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
        sdk.set_nonblocking(true).unwrap();
        assert_eq!(sdk.read(&mut [0]).unwrap(), 0);

        let (sdk, mut daemon) = UnixStream::pair().unwrap();
        let mut growth = Growth::new(sdk);
        daemon.write_all(&[STAGING]).unwrap(); // no descriptor
        let result = growth.grow(0, 0, true);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
        daemon.set_nonblocking(true).unwrap();
        assert!(matches!(
            requested(&daemon).unwrap(),
            Some(Request::Staging(_))
        ));
        assert!(requested(&daemon).unwrap().is_none());
    }

    #[test]
    fn optional_pidfd_requires_a_matching_descriptor_and_consumes_one_byte() {
        let (mut sdk, mut daemon) = UnixStream::pair().unwrap();
        send_pidfd(&sdk, None).unwrap();
        sdk.write_all(&[42]).unwrap();
        assert!(recv_pidfd(&daemon).unwrap().is_none());
        let mut marker = [0];
        daemon.read_exact(&mut marker).unwrap();
        assert_eq!(marker, [42]);
        sdk.write_all(&[PIDFD]).unwrap();
        assert_eq!(
            recv_pidfd(&daemon).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        send_fd(&sdk, NO_PIDFD, &sdk).unwrap();
        assert_eq!(
            recv_pidfd(&daemon).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }

    #[test]
    fn staging_refusal_only_suppresses_growth_of_the_same_or_larger_roots() {
        let (client, server) = UnixStream::pair().unwrap();
        client.set_nonblocking(true).unwrap();
        server.set_nonblocking(true).unwrap();
        let mut growth = Growth::new(client);
        let limit = Error::from(ErrorKind::OutOfMemory);
        refuse(&server, &limit).unwrap();
        assert!(growth.grow(1, 1, true).is_err());
        assert!(matches!(
            requested(&server).unwrap().unwrap(),
            Request::Staging(_)
        ));
        let (level, retry) = growth.staging_refused.as_mut().unwrap();
        assert_eq!(*level, 1);
        // Avoid relying on test scheduling to fall within the backoff.
        *retry = Instant::now() + Duration::from_secs(60);
        for min in [1, 2] {
            assert!(growth.grow(min, min, true).is_err());
            assert_eq!(
                requested(&server).unwrap_err().kind(),
                ErrorKind::WouldBlock
            );
        }
        registration_reply(&server, &Err(Error::other("no MR"))).unwrap();
        assert!(growth.grow(1, 1, false).is_err());
        assert!(matches!(
            requested(&server).unwrap(),
            Some(Request::Register(_))
        ));
        refuse(&server, &limit).unwrap();
        assert!(growth.grow(0, 0, true).is_err());
        assert!(matches!(
            requested(&server).unwrap(),
            Some(Request::Staging(_))
        ));
        growth.staging_refused.as_mut().unwrap().1 = Instant::now();
        refuse(&server, &limit).unwrap();
        assert!(growth.grow(1, 1, true).is_err());
        assert!(matches!(
            requested(&server).unwrap().unwrap(),
            Request::Staging(_)
        ));
    }

    #[test]
    fn growth_protocol_checks_requested_levels_and_returned_size() {
        for levels in [[1, 0], [0, 4], [u8::MAX, u8::MAX]] {
            let (mut sender, receiver) = UnixStream::pair().unwrap();
            sender.write_all(&[STAGING, levels[0], levels[1]]).unwrap();
            assert_eq!(
                requested(&receiver).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        }
        let (fd, _manager) = Mapping::create(1, LEVEL_SIZES[1]).unwrap();
        for sizes in [&LEVEL_SIZES[..1], &LEVEL_SIZES[2..]] {
            assert!(Mapping::receive(1, fd.try_clone().unwrap(), sizes).is_err());
        }
        assert!(Mapping::receive(1, fd, &LEVEL_SIZES[..2]).is_ok());
    }

    #[test]
    fn only_one_client_can_install_an_arena() {
        let (fd, _manager) = Mapping::create(1, LEVEL_SIZES[1]).unwrap();
        let replay = fd.try_clone().unwrap();
        let _mapped = Mapping::receive(1, fd, &LEVEL_SIZES).unwrap();
        assert!(Mapping::receive(1, replay, &LEVEL_SIZES).is_err());

        let unsealed = fs::memfd_create(c"unsealed", MemfdFlags::ALLOW_SEALING).unwrap();
        fs::ftruncate(&unsealed, map_len(LEVEL_SIZES[0]) as u64).unwrap();
        assert!(Mapping::receive(2, unsealed, &LEVEL_SIZES).is_err());
    }

    #[test]
    fn rejects_malformed_ancillary_data() {
        let (sender, receiver) = UnixStream::pair().unwrap();
        let (fd, _manager) = Mapping::create(1, LEVEL_SIZES[1]).unwrap();
        send_fd(&sender, STREAM, &fd).unwrap();
        assert!(recv_stream(&receiver).is_err());
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
        let mut control = SendAncillaryBuffer::new(&mut space);
        let fds = [fd.as_fd(); 4];
        assert!(control.push(SendAncillaryMessage::ScmRights(&fds)));
        net::sendmsg(
            &sender,
            &[IoSlice::new(&[STAGING])],
            &mut control,
            SendFlags::NOSIGNAL,
        )
        .unwrap();
        assert!(recv_fd(&receiver, STAGING).is_err());
    }
}
