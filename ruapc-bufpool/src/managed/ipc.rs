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
    sync::Arc,
    time::{Duration, Instant},
};

use rustix::{
    fs::{self, MemfdFlags, SealFlags},
    io::retry_on_intr,
    mm::{self, MapFlags, ProtFlags},
    net::{
        self, AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags,
        SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketType, sockopt,
    },
};

use super::{grant::slots_bytes, invalid};
use crate::{AlignedMemory, aligned::ALIGN, buddy::LEVEL_SIZES};

const STREAM: u8 = 1;
const ARENA: u8 = 2;
const LIMIT: u8 = 3;
const FAILED: u8 = 4;
const ACCEPT: u8 = 5;
const REJECT: u8 = 6;
const STAGING: u8 = 7;
const RELEASE_STAGING: u8 = 8;
const STAGING_BACKOFF: Duration = Duration::from_millis(50);

const fn map_len(size: usize) -> usize {
    size + slots_bytes(size)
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

    pub(super) fn receive(id: u64, fd: OwnedFd, sizes: &[usize]) -> Result<AlignedMemory> {
        if !fs::fcntl_get_seals(&fd)?.contains(SealFlags::SHRINK | SealFlags::GROW) {
            return Err(invalid("unsealed managed arena"));
        }
        let len = fs::fstat(&fd)?.st_size;
        let Some(&size) = sizes.iter().find(|&&n| map_len(n) as i64 == len) else {
            return Err(invalid("unexpected managed arena size"));
        };
        let memory = Self::map(id, &fd, size)?;
        // Admit just one client allocator. Existing mappings remain writable.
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
        // Optional staging falls back to ordinary IPC under pressure. Avoid
        // a blocking round trip on every miss. A smaller root may still fit.
        if staging
            && let Some((level, retry)) = self.staging_refused
            && min >= level
            && Instant::now() < retry
        {
            return Err(ErrorKind::OutOfMemory.into());
        }
        self.exchange(|mut socket| {
            let tag = if staging { STAGING } else { ARENA };
            socket.write_all(&[tag, min as u8, max as u8])?;
            let fd = match recv_packet(socket)?.ok_or(ErrorKind::UnexpectedEof)? {
                (ARENA, Some(fd)) => fd,
                (LIMIT, None) => {
                    return Ok(Err(Error::new(
                        ErrorKind::OutOfMemory,
                        "managed arena budget exhausted",
                    )));
                }
                (FAILED, None) => {
                    return Ok(Err(Error::other(
                        "managed arena allocation or registration failed",
                    )));
                }
                _ => return Err(invalid("invalid arena offer")),
            };
            let mut id = [0; 8];
            socket.read_exact(&mut id)?;
            let memory = Mapping::receive(u64::from_le_bytes(id), fd, &LEVEL_SIZES[min..=max]);
            confirm(socket, memory.is_ok())?;
            if memory.is_ok() {
                let mut ready = [0];
                socket.read_exact(&mut ready)?;
                if ready != [ACCEPT] {
                    return Err(invalid("missing arena confirmation"));
                }
            }
            Ok(memory)
        })
        .inspect_err(|error| {
            if staging && error.kind() == ErrorKind::OutOfMemory {
                self.staging_refused = Some((min, Instant::now() + STAGING_BACKOFF));
            }
        })
    }
}

#[derive(Debug)]
pub(super) enum Request {
    Allocate {
        staging: bool,
        sizes: &'static [usize],
    },
    ReleaseStaging {
        bytes: u64,
    },
}

/// Returns only protocol-supported sizes, or None on a clean disconnect.
pub(super) fn requested(mut socket: &UnixStream) -> Result<Option<Request>> {
    match recv_packet(socket)? {
        None => Ok(None),
        Some((RELEASE_STAGING, None)) => {
            let mut bytes = [0; 8];
            socket.read_exact(&mut bytes)?;
            Ok(Some(Request::ReleaseStaging {
                bytes: u64::from_le_bytes(bytes),
            }))
        }
        Some((tag @ (ARENA | STAGING), None)) => {
            let mut levels = [0; 2];
            socket.read_exact(&mut levels)?;
            LEVEL_SIZES
                .get(levels[0] as usize..=levels[1] as usize)
                .filter(|sizes| !sizes.is_empty())
                .map(|sizes| {
                    Some(Request::Allocate {
                        staging: tag == STAGING,
                        sizes,
                    })
                })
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
    send_fd(socket, ARENA, &fd)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::managed::ArenaServer;

    #[test]
    fn failed_staging_confirmation_returns_budget_while_the_session_is_live() {
        let server = ArenaServer::new(vec![], LEVEL_SIZES[0]);
        let owner = server.clone();
        let budget = crate::managed::ArenaBudget::new(LEVEL_SIZES[0]);
        let shared = budget.clone();
        let (mut sdk, daemon) = UnixStream::pair().unwrap();
        let worker = std::thread::spawn(move || owner.serve_with_staging(daemon, shared));
        let mut growth = Growth::new(sdk.try_clone().unwrap());
        let _app = growth.grow(0, 0, false).unwrap();
        sdk.write_all(&[STAGING, 0, 0]).unwrap();
        let fd = recv_fd(&sdk, ARENA).unwrap();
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
    fn malformed_growth_wakes_the_peer_even_with_a_control_duplicate() {
        let (mut sdk, daemon) = UnixStream::pair().unwrap();
        let _control = daemon.try_clone().unwrap();
        sdk.write_all(&[0xff]).unwrap(); // unknown tag
        let result = ArenaServer::new(vec![], LEVEL_SIZES[0]).serve(daemon);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
        sdk.set_nonblocking(true).unwrap();
        assert_eq!(sdk.read(&mut [0]).unwrap(), 0);

        let (sdk, mut daemon) = UnixStream::pair().unwrap();
        let mut growth = Growth::new(sdk);
        daemon.write_all(&[ARENA]).unwrap(); // no descriptor
        let result = growth.grow(0, 0, true);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
        daemon.set_nonblocking(true).unwrap();
        assert!(matches!(
            requested(&daemon).unwrap(),
            Some(Request::Allocate { staging: true, .. })
        ));
        assert!(requested(&daemon).unwrap().is_none());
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
            Request::Allocate { staging: true, .. }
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
        for (min, staging) in [(1, false), (0, true)] {
            refuse(&server, &limit).unwrap();
            assert!(growth.grow(min, min, staging).is_err());
            assert!(
                matches!(requested(&server).unwrap().unwrap(), Request::Allocate {staging:s,..} if s==staging)
            );
        }
        growth.staging_refused.as_mut().unwrap().1 = Instant::now();
        refuse(&server, &limit).unwrap();
        assert!(growth.grow(1, 1, true).is_err());
        assert!(matches!(
            requested(&server).unwrap().unwrap(),
            Request::Allocate { staging: true, .. }
        ));
    }

    #[test]
    fn growth_protocol_checks_requested_levels_and_returned_size() {
        for levels in [[1, 0], [0, 4], [u8::MAX, u8::MAX]] {
            let (mut sender, receiver) = UnixStream::pair().unwrap();
            sender.write_all(&[ARENA, levels[0], levels[1]]).unwrap();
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
            &[IoSlice::new(&[ARENA])],
            &mut control,
            SendFlags::NOSIGNAL,
        )
        .unwrap();
        assert!(recv_fd(&receiver, ARENA).is_err());
    }
}
