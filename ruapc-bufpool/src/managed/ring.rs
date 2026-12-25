//! Independent bidirectional lanes in one sealed memfd. Each lane has
//! two single-producer, single-consumer byte rings, one per direction.
//! Both endpoints belong to the same trust domain as the shared buffer pool.
//! They must keep their descriptors private and cannot fork and reuse them.

use super::{
    ArenaOptions, invalid,
    ipc::{recv_fd, send_fd},
    mapping::SharedMapping,
};
use crate::aligned::advise_thp;
use bytes::BytesMut;
use rustix::fs::{self, MemfdFlags, SealFlags};
use std::{
    io::{Error, ErrorKind, Read, Result, Write},
    os::{fd::OwnedFd, unix::net::UnixStream},
    ptr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

const RINGS: u8 = 7;
/// Maximum number of bidirectional lanes in one mapping.
pub const MAX_LANES: usize = 16;
/// Payload capacity in each direction of a single-lane link, and an upper
/// bound per ring for any link. See [`Writer::capacity`] for the actual size.
pub const CAPACITY: usize = 1 << 20;
const CACHE_LINE: usize = 128;

// Round the number of lanes down to a power of two so each ring can wrap
// with a mask. Total payload capacity per direction is in [1 MiB, 2 MiB).
// Cursor bytes disambiguate equal payload totals in the sealed file size.
fn capacity(lanes: usize) -> usize {
    CAPACITY >> lanes.ilog2()
}

fn mapping_len(lanes: usize) -> usize {
    lanes * 2 * (2 * CACHE_LINE + capacity(lanes))
}

const WAIT: u64 = 1 << 63;
const POSITION: u64 = WAIT - 1;

// Only cursors are accessed concurrently. Producer publishes initialized
// bytes with release, consumer returns space with release. Each side acquires
// the other cursor before touching a range. The unused high bit arms the
// peer's next publication for a wakeup, on the very same atomic as progress.
struct Mapping {
    memory: SharedMapping,
    lanes: usize,
    ring: usize,
}

// SAFETY: the mapping is address-stable. Each disjoint ring has only one
// local endpoint and all access is serialized by the cursor protocol.
unsafe impl Send for Mapping {}
// SAFETY: references into shared memory are restricted to atomic cursors.
unsafe impl Sync for Mapping {}

impl Mapping {
    fn create(lanes: usize, options: ArenaOptions) -> Result<(OwnedFd, Self)> {
        if !(1..=MAX_LANES).contains(&lanes) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid IPC lane count",
            ));
        }
        let fd = fs::memfd_create(
            c"ruapc-ipc",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )?;
        fs::ftruncate(&fd, mapping_len(lanes) as u64)?;
        fs::fcntl_add_seals(&fd, SealFlags::SHRINK | SealFlags::GROW)?;
        let map = Self::map(&fd, options)?;
        Ok((fd, map))
    }

    fn map(fd: &OwnedFd, options: ArenaOptions) -> Result<Self> {
        if !fs::fcntl_get_seals(fd)?.contains(SealFlags::SHRINK | SealFlags::GROW) {
            return Err(invalid("unsealed IPC ring size"));
        }
        // The sealed length is the only source of the lane count. Reject
        // partial pairs and oversized files before converting or mapping.
        let size = fs::fstat(fd)?.st_size;
        let Some(lanes) = (1..=MAX_LANES).find(|&n| size == mapping_len(n) as i64) else {
            return Err(invalid("invalid IPC ring size"));
        };
        // The ring can still operate if a THP-aligned mapping is unavailable.
        let memory = if options.transparent_huge_pages
            && cfg!(target_pointer_width = "64")
            && let Ok(memory) = SharedMapping::new(fd, size as usize)
        {
            // SAFETY: this aligned mapping covers the entire sealed file.
            // Request THP before the receiver first inspects the cursors.
            unsafe { advise_thp(memory.data(), size as usize) };
            memory
        } else {
            SharedMapping::page_aligned(fd, size as usize)?
        };
        Ok(Self {
            memory,
            lanes,
            ring: 2 * CACHE_LINE + capacity(lanes),
        })
    }

    fn cursor(&self, offset: usize) -> &AtomicU64 {
        debug_assert!(
            offset < mapping_len(self.lanes) && matches!(offset % self.ring, 0 | CACHE_LINE)
        );
        // SAFETY: every ring starts with two aligned, zero-initialized
        // cursor words. All accesses to these words are atomic.
        unsafe { AtomicU64::from_ptr(self.memory.data().as_ptr().add(offset).cast()) }
    }

    fn split(self, client: bool) -> Vec<(Writer, Reader)> {
        let map = Arc::new(self);
        let lane = |base| Lane {
            map: map.clone(),
            base,
            pos: 0,
        };
        let (tx, rx) = if client { (map.ring, 0) } else { (0, map.ring) };
        (0..map.lanes)
            .map(|i| {
                let base = i * 2 * map.ring;
                (
                    Writer {
                        lane: lane(base + tx),
                        free: 0,
                    },
                    Reader(lane(base + rx)),
                )
            })
            .collect()
    }
}

/// Manager side of a blocking handshake for one bidirectional lane.
pub fn offer(socket: &UnixStream) -> Result<(Writer, Reader)> {
    Ok(offer_lanes(socket, 1)?.pop().unwrap())
}

/// Offer one to [`MAX_LANES`] independent bidirectional lanes in a single
/// blocking handshake. Each local writer connects to the peer reader at
/// the same index. Ordering and wakeup flags are local to each ring.
pub fn offer_lanes(socket: &UnixStream, lanes: usize) -> Result<Vec<(Writer, Reader)>> {
    offer_lanes_with_options(socket, lanes, ArenaOptions::default())
}

/// Like [`offer_lanes`], choosing whether to request THP for the local mapping.
pub fn offer_lanes_with_options(
    mut socket: &UnixStream,
    lanes: usize,
    options: ArenaOptions,
) -> Result<Vec<(Writer, Reader)>> {
    let (fd, map) = Mapping::create(lanes, options)?;
    send_fd(socket, RINGS, &fd)?;
    let mut ack = [0];
    socket.read_exact(&mut ack)?;
    if ack != [RINGS]
        || !fs::fcntl_get_seals(&fd)?.contains(SealFlags::FUTURE_WRITE | SealFlags::SEAL)
    {
        return Err(invalid("unsealed IPC ring"));
    }
    socket.write_all(&[RINGS])?;
    Ok(map.split(false))
}

/// Accept exactly one bidirectional lane, rejecting multi-lane offers.
pub fn accept(socket: &UnixStream) -> Result<(Writer, Reader)> {
    Ok(accept_up_to(socket, 1, ArenaOptions::default())?
        .pop()
        .unwrap())
}

/// Accept all lanes from [`offer_lanes`] in index order. A duplicate
/// descriptor cannot create a second set of endpoints.
pub fn accept_lanes(socket: &UnixStream) -> Result<Vec<(Writer, Reader)>> {
    accept_lanes_with_options(socket, ArenaOptions::default())
}

/// Like [`accept_lanes`], choosing whether to request THP for the local mapping.
pub fn accept_lanes_with_options(
    socket: &UnixStream,
    options: ArenaOptions,
) -> Result<Vec<(Writer, Reader)>> {
    accept_up_to(socket, MAX_LANES, options)
}

fn accept_up_to(
    mut socket: &UnixStream,
    limit: usize,
    options: ArenaOptions,
) -> Result<Vec<(Writer, Reader)>> {
    let fd = recv_fd(socket, RINGS)?;
    let map = Mapping::map(&fd, options)?;
    if map.lanes > limit {
        return Err(invalid("too many IPC lanes"));
    }
    fs::fcntl_add_seals(&fd, SealFlags::FUTURE_WRITE | SealFlags::SEAL)?;
    for base in (0..mapping_len(map.lanes)).step_by(map.ring) {
        if map.cursor(base).load(Ordering::Acquire) != 0
            || map.cursor(base + CACHE_LINE).load(Ordering::Acquire) != 0
        {
            return Err(invalid("IPC ring already in use"));
        }
    }
    socket.write_all(&[RINGS])?;
    let mut ready = [0];
    socket.read_exact(&mut ready)?;
    if ready != [RINGS] {
        return Err(invalid("missing IPC ring confirmation"));
    }
    Ok(map.split(true))
}

struct Lane {
    map: Arc<Mapping>,
    base: usize,
    pos: u64,
}

impl Lane {
    fn capacity(&self) -> usize {
        self.map.ring - 2 * CACHE_LINE
    }

    fn head(&self) -> &AtomicU64 {
        self.map.cursor(self.base)
    }

    fn tail(&self) -> &AtomicU64 {
        self.map.cursor(self.base + CACHE_LINE)
    }

    /// The next copy spans at most two contiguous ranges in this lane.
    fn ranges(&self, skip: usize, n: usize) -> [(*mut u8, usize); 2] {
        debug_assert!(skip + n <= self.capacity());
        let offset = (self.pos as usize).wrapping_add(skip) & (self.capacity() - 1);
        let first = n.min(self.capacity() - offset);
        // SAFETY: n is bounded by this lane's capacity after the cursors.
        let base = unsafe {
            self.map
                .memory
                .data()
                .as_ptr()
                .add(self.base + 2 * CACHE_LINE)
        };
        [(base.wrapping_add(offset), first), (base, n - first)]
    }

    fn advance(&mut self, n: usize) {
        self.pos = self.pos.wrapping_add(n as u64) & POSITION;
    }
}

fn distance(tail: u64, head: u64, capacity: usize) -> Result<usize> {
    let n = tail.wrapping_sub(head) & POSITION;
    if n > capacity as u64 {
        return Err(invalid("invalid IPC ring cursor"));
    }
    Ok(n as usize)
}

fn arm(cursor: &AtomicU64, expected: u64) -> bool {
    // Either publication already happened (retry now), or it must see WAIT.
    // An already-armed wait may be revisited after an unrelated wakeup.
    match cursor.compare_exchange(
        expected,
        expected | WAIT,
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => true,
        Err(actual) => actual == expected | WAIT,
    }
}

/// Non-cloneable producer. The runtime serializes concurrent local senders.
pub struct Writer {
    lane: Lane,
    // Conservative lower bound. Only this endpoint can consume free space.
    // Avoid reading the consumer's hot cursor until this credit runs out.
    free: usize,
}

impl Writer {
    /// Byte capacity of this ring, excluding cursor storage.
    pub fn capacity(&self) -> usize {
        self.lane.capacity()
    }

    /// Publishes both slices together or leaves the ring unchanged if space
    /// is insufficient. A successful publication returns the wakeup flag.
    pub fn try_write(&mut self, head: &[u8], data: &[u8]) -> Result<Option<bool>> {
        if head.len().saturating_add(data.len()) > self.free {
            self.refresh()?;
        }
        let mut batch = Batch { writer: self, n: 0 };
        if batch.try_write(head, data) {
            Ok(Some(batch.publish()))
        } else {
            Ok(None)
        }
    }

    fn refresh(&mut self) -> Result<()> {
        let head = self.lane.head().load(Ordering::Acquire);
        self.free = self.capacity() - distance(self.lane.pos, head, self.capacity())?;
        Ok(())
    }

    /// Writes as much of the concatenation as fits. The bool requests one
    /// wakeup after publishing both slices.
    pub fn write(&mut self, head: &[u8], data: &[u8]) -> Result<(usize, bool)> {
        let mut batch = self.batch()?;
        let n = batch.write(head, data);
        Ok((n, batch.publish()))
    }

    /// Acquire free space once for several writes. A batch dropped before
    /// publication leaves the shared cursors unchanged.
    pub fn batch(&mut self) -> Result<Batch<'_>> {
        self.refresh()?;
        Ok(Batch { writer: self, n: 0 })
    }

    /// Arms a wakeup only while the ring is still full.
    pub fn wait_for_space(&self) -> bool {
        let full = self.lane.pos.wrapping_sub(self.capacity() as u64) & POSITION;
        arm(self.lane.head(), full)
    }
}

/// Exclusive staging area for a FIFO prefix. Publish once after all writes.
#[must_use]
pub struct Batch<'a> {
    writer: &'a mut Writer,
    n: usize,
}

impl Batch<'_> {
    /// Append a whole frame or leave the batch unchanged.
    pub fn try_write(&mut self, head: &[u8], data: &[u8]) -> bool {
        if head.len().saturating_add(data.len()) > self.writer.free - self.n {
            return false;
        }
        self.copy(head);
        self.copy(data);
        true
    }

    /// Append the longest prefix of the two slices that fits.
    pub fn write(&mut self, head: &[u8], data: &[u8]) -> usize {
        let before = self.n;
        for part in [head, data] {
            let len = part.len().min(self.writer.free - self.n);
            self.copy(&part[..len]);
        }
        self.n - before
    }

    fn copy(&mut self, mut src: &[u8]) {
        debug_assert!(self.n + src.len() <= self.writer.free);
        for (dst, count) in self.writer.lane.ranges(self.n, src.len()) {
            if count == 0 {
                break;
            }
            // SAFETY: refresh acquired at least self.n + src.len() bytes of
            // exclusive free space. Neither ring exposes any borrowed slice.
            unsafe {
                ptr::copy_nonoverlapping(src.as_ptr(), dst, count);
            }
            self.n += count;
            src = &src[count..];
        }
    }

    /// Commit all staged bytes. Returns true when the reader needs a wakeup.
    pub fn publish(self) -> bool {
        self.writer.free -= self.n;
        let lane = &mut self.writer.lane;
        lane.advance(self.n);
        self.n != 0 && lane.tail().swap(lane.pos, Ordering::AcqRel) & WAIT != 0
    }
}

/// Non-cloneable consumer.
pub struct Reader(Lane);

impl Reader {
    /// Byte capacity of this ring, excluding cursor storage.
    pub fn capacity(&self) -> usize {
        self.0.capacity()
    }

    /// Appends published bytes directly into owned, uninitialized spare
    /// capacity. The bool requests a wakeup of a blocked writer.
    pub fn read(&mut self, dst: &mut BytesMut, limit: usize) -> Result<(usize, bool)> {
        let lane = &mut self.0;
        let n = distance(
            lane.tail().load(Ordering::Acquire),
            lane.pos,
            lane.capacity(),
        )?
        .min(limit);
        if n == 0 {
            return Ok((0, false));
        }
        dst.reserve(n);
        let mut spare = dst.spare_capacity_mut();
        for (src, count) in lane.ranges(0, n) {
            // SAFETY: the producer published this interval before our acquire.
            // The spare capacity is disjoint, writable, and at least n bytes.
            unsafe {
                ptr::copy_nonoverlapping(src, spare.as_mut_ptr().cast(), count);
            }
            spare = &mut spare[count..];
        }
        // SAFETY: the two copies initialized exactly n additional bytes.
        unsafe {
            dst.set_len(dst.len() + n);
        }
        lane.advance(n);
        Ok((n, lane.head().swap(lane.pos, Ordering::AcqRel) & WAIT != 0))
    }

    /// Arms a wakeup only while the ring is still empty.
    pub fn wait_for_data(&self) -> bool {
        arm(self.0.tail(), self.0.pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aligned::ALIGN;

    fn pair() -> ((Writer, Reader), (Writer, Reader)) {
        let (a, b) = UnixStream::pair().unwrap();
        let server = std::thread::spawn(move || offer(&a).unwrap());
        let client = accept(&b).unwrap();
        (server.join().unwrap(), client)
    }

    #[test]
    fn ring_mappings_choose_thp_independently() {
        let off = ArenaOptions::default();
        let on = ArenaOptions {
            transparent_huge_pages: true,
        };
        for (manager, sdk) in [(on, off), (off, on), (off, off)] {
            let (a, b) = UnixStream::pair().unwrap();
            let offer =
                std::thread::spawn(move || offer_lanes_with_options(&a, 3, manager).unwrap());
            let mut client = accept_lanes_with_options(&b, sdk).unwrap();
            let mut server = offer.join().unwrap();
            for (options, lanes) in [(manager, &server), (sdk, &client)] {
                let data = lanes[0].0.lane.map.memory.data();
                if options.transparent_huge_pages {
                    assert!(data.as_ptr().addr().is_multiple_of(ALIGN));
                }
            }
            let mut dst = BytesMut::new();
            assert_eq!(server[2].0.write(b"", b"ipc").unwrap(), (3, false));
            assert_eq!(client[2].1.read(&mut dst, CAPACITY).unwrap(), (3, false));
            assert_eq!(dst.as_ref(), b"ipc");
        }
    }

    #[test]
    fn one_handshake_pairs_independent_lanes_in_both_directions() {
        for count in 1..=MAX_LANES {
            let (a, b) = UnixStream::pair().unwrap();
            let offer = std::thread::spawn(move || offer_lanes(&a, count).unwrap());
            let mut client = accept_lanes(&b).unwrap();
            let mut server = offer.join().unwrap();
            assert_eq!(client.len(), count);
            assert_eq!(server.len(), count);

            // Publish every ring before consuming any. Even lanes arm one
            // direction, odd lanes the other.
            for (i, ((_, rx), (_, back))) in server.iter().zip(&client).enumerate() {
                let reader = if i.is_multiple_of(2) { rx } else { back };
                assert!(reader.wait_for_data());
            }
            for (i, ((tx, _), (reply, _))) in server.iter_mut().zip(&mut client).enumerate() {
                let even = i.is_multiple_of(2);
                assert_eq!(tx.try_write(b"a", &[i as u8]).unwrap(), Some(!even));
                assert_eq!(reply.try_write(b"b", &[i as u8]).unwrap(), Some(even));
            }
            let mut dst = BytesMut::new();
            for (i, ((_, rx), (_, back))) in server.iter_mut().zip(&mut client).enumerate().rev() {
                assert_eq!(rx.read(&mut dst, CAPACITY).unwrap(), (2, false));
                assert_eq!(back.read(&mut dst, CAPACITY).unwrap(), (2, false));
                assert_eq!(dst.as_ref(), &[b'b', i as u8, b'a', i as u8]);
                dst.clear();
            }

            // The last ring ends at the mapping boundary. Keep only its two
            // endpoints alive and wrap around from the previous offset.
            let (mut tx, _) = client.pop().unwrap();
            let (_, mut rx) = server.pop().unwrap();
            drop((client, server));
            let size = tx.capacity();
            assert_eq!(size, rx.capacity());
            assert!(size.is_power_of_two());
            assert!((CAPACITY..2 * CAPACITY).contains(&(size * count)));
            assert!(mapping_len(count) <= 4 << 20);
            let full = vec![0x55; size];
            assert_eq!(tx.try_write(&[], &full).unwrap(), Some(false));
            assert!(tx.wait_for_space());
            assert_eq!(rx.read(&mut dst, CAPACITY).unwrap(), (size, true));
            assert_eq!(dst, full);
        }
    }

    #[test]
    fn invalid_lane_counts_and_nonzero_last_cursor_are_rejected() {
        let (mut a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        for count in [0, MAX_LANES + 1, usize::MAX] {
            assert!(
                matches!(offer_lanes(&a, count), Err(e) if e.kind() == ErrorKind::InvalidInput)
            );
        }
        let (fd, map) = Mapping::create(2, ArenaOptions::default()).unwrap();
        send_fd(&a, RINGS, &fd).unwrap();
        assert!(matches!(accept(&b), Err(e) if e.kind() == ErrorKind::InvalidData));
        // A single-lane receiver must reject the offer before acknowledging
        // or sealing the file. A full receiver checks even the final tail.
        assert!(!fs::fcntl_get_seals(&fd).unwrap().contains(SealFlags::SEAL));
        map.cursor(mapping_len(2) - map.ring + CACHE_LINE)
            .store(WAIT, Ordering::Release);
        send_fd(&a, RINGS, &fd).unwrap();
        a.write_all(&[RINGS]).unwrap();
        assert!(matches!(accept_lanes(&b), Err(e) if e.kind() == ErrorKind::InvalidData));
    }

    #[test]
    fn multi_lane_handshake_requires_a_single_sealed_recipient() {
        let (a, mut b) = UnixStream::pair().unwrap();
        let offer = std::thread::spawn(move || offer_lanes(&a, 2));
        let _fd = recv_fd(&b, RINGS).unwrap();
        b.write_all(&[RINGS]).unwrap();
        assert!(offer.join().unwrap().is_err());

        let (fd, _map) = Mapping::create(2, ArenaOptions::default()).unwrap();
        let (mut a, b) = UnixStream::pair().unwrap();
        send_fd(&a, RINGS, &fd).unwrap();
        a.write_all(&[RINGS]).unwrap();
        let _client = accept_lanes(&b).unwrap();
        assert!(
            fs::fcntl_get_seals(&fd)
                .unwrap()
                .contains(SealFlags::FUTURE_WRITE | SealFlags::SEAL)
        );
        send_fd(&a, RINGS, &fd).unwrap();
        a.write_all(&[RINGS]).unwrap();
        assert!(accept_lanes(&b).is_err());
    }

    #[test]
    fn coalesces_wakes_and_closes_the_arm_race_in_both_directions() {
        let ((mut writer, _), (_, mut reader)) = pair();
        assert!(reader.wait_for_data());
        assert_eq!(writer.try_write(b"a", b"b").unwrap(), Some(true));
        assert!(
            writer
                .try_write(&[0; 16], &vec![0; CAPACITY])
                .unwrap()
                .is_none()
        );
        assert!(!reader.wait_for_data());
        assert_eq!(writer.write(b"", b"c").unwrap(), (1, false));
        let mut first = BytesMut::from(&b"previous"[..]);
        assert_eq!(reader.read(&mut first, CAPACITY).unwrap(), (3, false));
        assert_eq!(first.as_ref(), b"previousabc");

        // Wrap twice and hit exactly full at a nonzero offset.
        let src: Vec<u8> = (0..CAPACITY).map(|i| (i % 239) as u8).collect();
        for arm_first in [true, false] {
            assert_eq!(
                writer.write(&src[..11], &src[11..]).unwrap(),
                (CAPACITY, false)
            );
            assert_eq!(writer.write(b"blocked", b"").unwrap(), (0, false));
            assert!(!reader.wait_for_data());
            if arm_first {
                assert!(writer.wait_for_space());
            }
            let mut dst = BytesMut::new();
            assert_eq!(reader.read(&mut dst, 31).unwrap(), (31, arm_first));
            assert!(!writer.wait_for_space());
            assert_eq!(
                reader.read(&mut dst, CAPACITY).unwrap(),
                (CAPACITY - 31, false)
            );
            assert_eq!(dst, src);
        }
    }

    #[test]
    fn batch_publishes_one_prefix_across_wrap_and_partial_frame() {
        let ((mut tx, _), (_, mut rx)) = pair();
        let body = vec![7; CAPACITY - 2];
        assert_eq!(tx.try_write(&body, &[]).unwrap(), Some(false));
        let mut input = BytesMut::new();
        assert_eq!(rx.read(&mut input, CAPACITY).unwrap().0, body.len());
        input.clear();
        assert!(rx.wait_for_data());
        let mut batch = tx.batch().unwrap();
        assert!(batch.try_write(b"abc", b"d"));
        assert!(!batch.try_write(b"ef", &body));
        assert_eq!(batch.write(b"ef", &body), CAPACITY - 4);
        assert_eq!(rx.read(&mut input, CAPACITY).unwrap(), (0, false));
        assert!(batch.publish());
        assert!(tx.wait_for_space());
        assert_eq!(rx.read(&mut input, CAPACITY).unwrap(), (CAPACITY, true));
        assert_eq!(&input[..6], b"abcdef");
        assert_eq!(&input[6..], &body[..CAPACITY - 6]);
        assert_eq!(tx.try_write(b"x", &body).unwrap(), Some(false));
    }

    #[test]
    fn aborted_batch_does_not_publish_or_advance_its_prefix() {
        let ((mut tx, _), (_, mut rx)) = pair();
        {
            let mut batch = tx.batch().unwrap();
            assert!(batch.try_write(b"hidden", b"data"));
        }
        assert!(rx.wait_for_data());
        assert_eq!(tx.try_write(b"next", b"").unwrap(), Some(true));
        let mut input = BytesMut::new();
        assert_eq!(rx.read(&mut input, CAPACITY).unwrap(), (4, false));
        assert_eq!(input.as_ref(), b"next");
    }

    #[test]
    fn wraps_position_without_losing_wait_bit_or_crossing_lanes() {
        let ((mut tx, mut back), (mut other, mut rx)) = pair();
        let pos = POSITION - 1;
        tx.lane.pos = pos;
        rx.0.pos = pos;
        tx.lane.head().store(pos, Ordering::Release);
        tx.lane.tail().store(pos, Ordering::Release);
        assert!(rx.wait_for_data());
        assert_eq!(tx.write(b"1234", b"56").unwrap(), (6, true));
        assert_eq!(other.write(b"foo", b"bar").unwrap(), (6, false));
        let mut dst = BytesMut::new();
        assert_eq!(rx.read(&mut dst, 6).unwrap(), (6, false));
        assert_eq!(dst.as_ref(), b"123456");
        dst.clear();
        assert_eq!(back.read(&mut dst, 6).unwrap(), (6, false));
        assert_eq!(dst.as_ref(), b"foobar");
    }

    #[test]
    fn rejects_invalid_distance_and_unsealed_or_missized_files() {
        let ((mut tx, _), (_, mut rx)) = pair();
        tx.lane.tail().store(CAPACITY as u64 + 1, Ordering::Release);
        assert!(rx.read(&mut BytesMut::new(), CAPACITY).is_err());
        tx.lane.head().store(1, Ordering::Release);
        assert!(tx.write(&[1], &[]).is_err());
        let pair = mapping_len(1);
        for size in [pair, 0, pair - 1, pair + 1, mapping_len(MAX_LANES + 1)] {
            let fd = fs::memfd_create(c"bad", MemfdFlags::ALLOW_SEALING).unwrap();
            fs::ftruncate(&fd, size as u64).unwrap();
            if size != pair {
                fs::fcntl_add_seals(&fd, SealFlags::SHRINK | SealFlags::GROW).unwrap();
            }
            assert!(Mapping::map(&fd, ArenaOptions::default()).is_err());
        }
    }
}
