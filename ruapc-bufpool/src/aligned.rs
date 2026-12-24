//! Aligned memory block with automatic allocation and deallocation.

use std::alloc::{Allocator, Global, Layout};
use std::io::{Error, ErrorKind, Result};
use std::ptr::NonNull;

#[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
use rustix::mm::{Advice, madvise};

/// Alignment size: 2 MiB for huge page compatibility on 64-bit platforms.
#[cfg(target_pointer_width = "64")]
pub(crate) const ALIGN: usize = 2 * 1024 * 1024;

#[cfg(not(target_pointer_width = "64"))]
pub(crate) const ALIGN: usize = 4096;

/// Request huge pages only for complete 2 MiB spans. A kernel that declines
/// the hint must not prevent normal allocation or registration.
///
/// # Safety
///
/// On 64-bit Linux, `ptr` must start a live, 2 MiB-aligned range of at least
/// `size` bytes. The hint neither reads nor modifies its contents.
#[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
pub(crate) unsafe fn advise_thp(ptr: NonNull<u8>, size: usize) {
    debug_assert!(ptr.as_ptr().addr().is_multiple_of(ALIGN));
    let len = size & !(ALIGN - 1);
    if len != 0 {
        // SAFETY: the caller supplies the aligned range. Exclude partial pages.
        let _ = unsafe { madvise(ptr.as_ptr().cast(), len, Advice::LinuxHugepage) };
    }
}

#[cfg(not(all(target_os = "linux", target_pointer_width = "64", not(miri))))]
pub(crate) unsafe fn advise_thp(_ptr: NonNull<u8>, _size: usize) {}

/// An owned, zero-initialized, aligned memory block.
///
/// [`Self::new`] allocates through the stable [`Allocator`] API with the
/// platform alignment (2 MiB on 64-bit targets, 4 KiB otherwise), so allocation
/// needs no raw allocator call. The process global allocator supplies the
/// backing memory, so application allocator configuration and accounting apply
/// to ordinary pool growth. Linux managed pools use shared memory with the
/// same alignment. Pool reuse preserves previously written bytes.
pub struct AlignedMemory {
    ptr: NonNull<u8>,
    size: usize,
    #[cfg(target_os = "linux")]
    pub(crate) mapping: Option<crate::managed::Mapping>,
}

// SAFETY: the memory is owned by this block. Managed blocks transfer exclusive
// access to individual allocations through the shared grant protocol.
unsafe impl Send for AlignedMemory {}
// SAFETY: shared access only provides immutable slices/raw pointers; writing
// through a raw pointer requires the caller to enforce exclusive access.
unsafe impl Sync for AlignedMemory {}

impl AlignedMemory {
    /// Allocates a new zero-initialized, aligned memory block of the given size.
    ///
    /// The size is rounded up to a multiple of the alignment. The global
    /// allocator handles zeroing and page policy.
    /// Returns an error if size is zero or allocation fails.
    pub fn new(size: usize) -> Result<Self> {
        Self::with_thp(size, false)
    }

    pub(crate) fn with_thp(size: usize, enabled: bool) -> Result<Self> {
        if size == 0 {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "cannot allocate zero-sized memory",
            ));
        }

        let size = size
            .checked_add(ALIGN - 1)
            .map(|size| size & !(ALIGN - 1))
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "aligned size overflow"))?;
        let layout = Layout::from_size_align(size, ALIGN)
            .map_err(|e| Error::new(ErrorKind::InvalidInput, format!("bad layout: {e}")))?;
        let out_of_memory = |_| Error::new(ErrorKind::OutOfMemory, "aligned allocation failed");
        let ptr = if enabled && cfg!(all(target_os = "linux", target_pointer_width = "64")) {
            // System can fault in every page during allocate_zeroed. Advise
            // first so both System and jemalloc can use THP on first write.
            let ptr = Global.allocate(layout).map_err(out_of_memory)?.cast::<u8>();
            // SAFETY: the 2 MiB-aligned range covers whole, exclusively owned
            // pages. The hint does not read the bytes and may be refused.
            unsafe { advise_thp(ptr, size) };
            // SAFETY: the allocation has size writable bytes. Initialize all
            // of them before constructing Self, even if the hint failed.
            unsafe { ptr.write_bytes(0, size) };
            ptr
        } else {
            Global
                .allocate_zeroed(layout)
                .map_err(out_of_memory)?
                .cast()
        };

        Ok(Self {
            ptr,
            size,
            #[cfg(target_os = "linux")]
            mapping: None,
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn shared(mapping: crate::managed::Mapping) -> Self {
        Self {
            ptr: mapping.data(),
            size: mapping.size,
            mapping: Some(mapping),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn advise_shared_thp(&self) {
        // SAFETY: shared arenas and RX windows start at ALIGN boundaries.
        // The data length excludes the unregistered grant slots.
        unsafe { advise_thp(self.ptr, self.size) };
    }

    /// Returns the size of the allocation in bytes.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Returns a raw pointer to the memory.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    /// Returns a mutable raw pointer to the memory.
    pub fn as_mut_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// Returns the memory as a byte slice.
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the allocation contains `size` initialized bytes. Shared
        // access cannot mutate them through the safe interface.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.size) }
    }

    /// Returns the memory as a mutable byte slice.
    ///
    /// The mutable borrow prevents safe callers from creating overlapping
    /// mutable views. Shared registrations use raw pointers and must enforce
    /// their own access and lifetime rules.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: the allocation contains `size` initialized bytes and this
        // borrow provides exclusive access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.size) }
    }
}

impl Drop for AlignedMemory {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        if self.mapping.is_some() {
            return; // Mapping drops after deregistration, using munmap.
        }
        // SAFETY: `new` rounded `size` to `ALIGN` and validated the layout
        // before allocating the block.
        let layout = unsafe { Layout::from_size_align_unchecked(self.size, ALIGN) };
        // SAFETY: both allocation paths use Global with that exact layout.
        unsafe {
            Global.deallocate(self.ptr, layout);
        }
    }
}

impl std::fmt::Debug for AlignedMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlignedMemory")
            .field("ptr", &self.ptr)
            .field("size", &self.size)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aligned_memory_basic() {
        let mem = AlignedMemory::new(4096).unwrap();
        assert!(mem.size() >= 4096);
        assert_eq!(mem.as_ptr() as usize % ALIGN, 0);
    }

    #[test]
    fn test_aligned_memory_rounds_up() {
        let mem = AlignedMemory::new(1).unwrap();
        assert_eq!(mem.size(), ALIGN);
    }

    #[test]
    fn fresh_aligned_memory_is_zero_initialized() {
        for enabled in [true, false] {
            let memory = AlignedMemory::with_thp(ALIGN + 1, enabled).unwrap();
            assert_eq!(memory.size(), 2 * ALIGN);
            assert!(memory.as_ptr().addr().is_multiple_of(ALIGN));
            let bytes = memory.as_slice();
            for i in [0, ALIGN - 1, ALIGN, bytes.len() - 1] {
                assert_eq!(bytes[i], 0);
            }
        }
    }

    #[test]
    fn test_aligned_memory_zero_size() {
        assert!(AlignedMemory::new(0).is_err());
    }

    #[test]
    fn test_aligned_memory_read_write() {
        let mut mem = AlignedMemory::new(ALIGN).unwrap();
        let slice = mem.as_mut_slice();
        slice[0] = 0x42;
        slice[1] = 0x43;
        assert_eq!(mem.as_slice()[0], 0x42);
        assert_eq!(mem.as_slice()[1], 0x43);
    }

    #[test]
    fn test_aligned_memory_debug() {
        let mem = AlignedMemory::new(ALIGN).unwrap();
        let debug = format!("{mem:?}");
        assert!(debug.contains("AlignedMemory"));
        assert!(debug.contains("size"));
    }

    #[test]
    fn test_aligned_memory_mut_ptr() {
        let mem = AlignedMemory::new(ALIGN).unwrap();
        let ptr = mem.as_ptr();
        let mut_ptr = mem.as_mut_ptr();
        assert_eq!(ptr, mut_ptr as *const u8);
    }

    #[test]
    fn impossible_sizes_are_rejected_before_allocation() {
        for size in [usize::MAX, usize::MAX - ALIGN + 1, isize::MAX as usize] {
            assert_eq!(
                AlignedMemory::new(size).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
    }
}
