//! Owned mappings of size-sealed memfds shared by the SDK and manager.

use std::{
    ffi::c_void,
    io::Result,
    os::fd::OwnedFd,
    ptr::{self, NonNull},
};

use rustix::mm::{self, MapFlags, ProtFlags};

use super::invalid;
use crate::aligned::ALIGN;

/// Keeps any alignment padding reserved until the last user drops the mapping.
/// The arena and ring protocols separately govern access to the bytes.
pub(super) struct SharedMapping {
    base: *mut c_void,
    len: usize,
    data: NonNull<u8>,
}

impl SharedMapping {
    /// Map the file at offset zero and an aligned virtual address.
    pub(super) fn new(fd: &OwnedFd, len: usize) -> Result<Self> {
        let total = len
            .checked_add(ALIGN)
            .ok_or_else(|| invalid("oversized mapping"))?;
        // SAFETY: let Linux choose a fresh, inaccessible reservation.
        let base = unsafe {
            mm::mmap_anonymous(
                ptr::null_mut(),
                total,
                ProtFlags::empty(),
                MapFlags::PRIVATE,
            )?
        };
        let mut mapping = Self {
            base,
            len: total,
            data: NonNull::dangling(),
        };
        let address = base.map_addr(|addr| addr.next_multiple_of(ALIGN));
        // SAFETY: the fixed range lies entirely inside our private reservation.
        // The caller has validated the sealed file size. No slices are created.
        let data = unsafe {
            mm::mmap(
                address,
                len,
                ProtFlags::READ | ProtFlags::WRITE,
                MapFlags::SHARED | MapFlags::FIXED,
                fd,
                0,
            )?
        };
        mapping.data = NonNull::new(data.cast()).ok_or_else(|| invalid("null memfd mapping"))?;
        Ok(mapping)
    }

    /// The IPC ring only requires ordinary page alignment for its cursors.
    pub(super) fn page_aligned(fd: &OwnedFd, len: usize) -> Result<Self> {
        // SAFETY: map a fresh page-aligned range of an immutable-size file.
        let base = unsafe {
            mm::mmap(
                ptr::null_mut(),
                len,
                ProtFlags::READ | ProtFlags::WRITE,
                MapFlags::SHARED,
                fd,
                0,
            )?
        };
        let Some(data) = NonNull::new(base.cast()) else {
            // SAFETY: no caller has observed this mapping.
            unsafe { mm::munmap(base, len)? };
            return Err(invalid("null memfd mapping"));
        };
        Ok(Self { base, len, data })
    }

    pub(super) fn data(&self) -> NonNull<u8> {
        self.data
    }
}

impl Drop for SharedMapping {
    fn drop(&mut self) {
        // SAFETY: we own the entire range, including any overlay. No ring
        // endpoints, registrations or buffers can outlive their mapping.
        unsafe {
            let _ = mm::munmap(self.base, self.len);
        }
    }
}
