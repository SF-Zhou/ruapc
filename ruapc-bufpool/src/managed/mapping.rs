//! Owned mappings of size-sealed memfds shared by the SDK and manager.

use std::{
    io::{Error, ErrorKind, Result},
    os::fd::{AsRawFd, OwnedFd},
    ptr::{self, NonNull},
    sync::Mutex,
};

use rustix::mm::{self, MapFlags, ProtFlags};

use super::invalid;
use crate::aligned::ALIGN;

// Unrelated allocations (e.g. thread stacks) can take a hint. Bound retries
// in case the kernel consistently ignores it.
const MAX_PLACEMENT_ATTEMPTS: usize = 64;

/// Owns exactly the file mapping. The arena and ring protocols separately
/// govern access to the bytes.
pub(super) struct SharedMapping {
    data: NonNull<u8>,
    len: usize,
}

impl SharedMapping {
    /// Map the file at offset zero and an aligned virtual address.
    pub(super) fn new(fd: &OwnedFd, len: usize) -> Result<Self> {
        Self::place(fd, len, |addr| addr.is_multiple_of(ALIGN))
    }

    fn place(fd: &OwnedFd, len: usize, mut accept: impl FnMut(usize) -> bool) -> Result<Self> {
        // Concurrent probes otherwise repeatedly claim each other's hints.
        // Serialize only address selection and mmap, never IPC or registration.
        static PLACEMENT: Mutex<()> = Mutex::new(());
        let total = len
            .checked_add(ALIGN)
            .ok_or_else(|| invalid("oversized mapping"))?;
        // A failed MAP_FIXED can already have removed part of the reservation.
        // Cleaning up the whole range could unmap another thread's new stack.
        // Instead, release the probe first and use the address only as a hint.
        for _ in 0..MAX_PLACEMENT_ATTEMPTS {
            let _placement = PLACEMENT.lock().unwrap();
            // SAFETY: the temporary, inaccessible mapping is exclusively ours.
            // No pointer into it is used after munmap.
            let hint = unsafe {
                let base = mm::mmap_anonymous(
                    ptr::null_mut(),
                    total,
                    ProtFlags::empty(),
                    MapFlags::PRIVATE,
                )?;
                let hint = base.addr().next_multiple_of(ALIGN);
                mm::munmap(base, total)?;
                hint
            };
            let mapping = Self::map(fd, len, hint)?;
            if accept(mapping.data.as_ptr().addr()) {
                return Ok(mapping);
            }
            // Another mapping won the race. Drop only the range we received.
        }
        Err(Error::new(
            ErrorKind::AddrNotAvailable,
            "could not obtain an aligned memfd mapping",
        ))
    }

    /// The IPC ring only requires ordinary page alignment for its cursors.
    pub(super) fn page_aligned(fd: &OwnedFd, len: usize) -> Result<Self> {
        Self::map(fd, len, 0)
    }

    fn map(fd: &OwnedFd, len: usize, hint: usize) -> Result<Self> {
        // rustix::mm::mmap requires a non-null address to point to a range
        // we can mutate. This hint may already belong to another thread.
        // SAFETY: the caller validated the size-sealed file. No slices exist
        // into this fresh mapping and the kernel never replaces a live range.
        let base = unsafe {
            libc::mmap(
                ptr::without_provenance_mut(hint),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(Error::last_os_error());
        }
        let Some(data) = NonNull::new(base.cast()) else {
            // SAFETY: no caller has observed this mapping.
            unsafe { mm::munmap(base, len)? };
            return Err(invalid("null memfd mapping"));
        };
        Ok(Self { data, len })
    }

    pub(super) fn data(&self) -> NonNull<u8> {
        self.data
    }
}

impl Drop for SharedMapping {
    fn drop(&mut self) {
        // SAFETY: we own the exact range returned by mmap. No ring endpoints,
        // registrations or buffers can outlive their mapping.
        unsafe {
            let _ = mm::munmap(self.data.as_ptr().cast(), self.len);
        }
    }
}

#[cfg(test)]
mod tests {
    use rustix::{
        fs::{self, MemfdFlags, SealFlags},
        param::page_size,
    };

    use super::*;

    fn sealed_page() -> OwnedFd {
        let fd = fs::memfd_create(c"test", MemfdFlags::ALLOW_SEALING).unwrap();
        fs::ftruncate(&fd, page_size() as u64).unwrap();
        fs::fcntl_add_seals(&fd, SealFlags::SHRINK | SealFlags::GROW).unwrap();
        fd
    }

    #[test]
    fn placement_retries_are_bounded_and_release_rejected_mappings() {
        let fd = sealed_page();
        let len = page_size();
        // Control acceptance without relying on the kernel ignoring a hint.
        let mut attempts = 0;
        SharedMapping::place(&fd, len, |_| {
            attempts += 1;
            attempts == MAX_PLACEMENT_ATTEMPTS
        })
        .unwrap();
        assert_eq!(attempts, MAX_PLACEMENT_ATTEMPTS);

        let mut attempts = 0;
        let result = SharedMapping::place(&fd, len, |_| {
            attempts += 1;
            false
        });
        assert!(matches!(result, Err(e) if e.kind() == ErrorKind::AddrNotAvailable));
        assert_eq!(attempts, MAX_PLACEMENT_ATTEMPTS);

        // F_SEAL_WRITE fails if any writable shared mapping survived.
        fs::fcntl_add_seals(&fd, SealFlags::WRITE).unwrap();
        assert!(
            matches!(SharedMapping::new(&fd, len), Err(e) if e.kind() == ErrorKind::PermissionDenied)
        );
    }

    #[test]
    fn occupied_hint_survives_success_and_failure() {
        let fd = sealed_page();
        let len = page_size();

        // Simulate a thread taking the suggested address before mmap.
        // Both a successful mapping and a rejected one must leave it intact.
        let live = SharedMapping::new(&fd, len).unwrap();
        let hint = live.data().as_ptr().addr();
        assert!(hint.is_multiple_of(ALIGN));
        let other = SharedMapping::map(&fd, len, hint).unwrap();
        assert_ne!(live.data(), other.data());
        drop(other);

        fs::fcntl_add_seals(&fd, SealFlags::FUTURE_WRITE | SealFlags::SEAL).unwrap();
        assert!(SharedMapping::map(&fd, len, hint).is_err());
        let mut status = 0;
        // SAFETY: mincore queries one page and writes one byte to status.
        assert_eq!(
            unsafe { libc::mincore(live.data().as_ptr().cast(), len, &mut status) },
            0
        );
    }
}
