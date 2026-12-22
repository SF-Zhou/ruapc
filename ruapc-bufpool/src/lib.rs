//! Registered buffer pool with slab and buddy allocation.
//!
//! Allocations use 16 KiB, 64 KiB, and 256 KiB slab chunks or 1 MiB, 4 MiB,
//! 16 MiB, and 64 MiB buddy nodes. Small allocations use reclaimable thread
//! caches by default. [`Buffer`] returns its allocation to the pool on drop.
//!
//! Ordinary blocks come from the process global allocator. On Linux, managed
//! application pools allocate shared blocks and send them over a Unix
//! stream to a manager for registration.
//! Both paths zero-initialize new blocks. Reused buffers retain their contents.
//! [`BufferPool::allocate`] fails when capacity is unavailable, while
//! [`BufferPool::async_allocate`] can wait for a returned buffer. Growth and
//! registration block the calling thread.
//!
//! ## Example
//!
//! ```rust
//! use ruapc_bufpool::BufferPoolBuilder;
//!
//! # fn main() -> std::io::Result<()> {
//! // Create a buffer pool with 256MiB max memory
//! let pool = BufferPoolBuilder::new(Vec::new())
//!     .max_memory(256 * 1024 * 1024)
//!     .build();
//!
//! // Allocate a 1MiB buffer synchronously
//! let buffer = pool.allocate(1024 * 1024)?;
//! assert!(buffer.len() >= 1024 * 1024);
//!
//! // Buffer is automatically returned to the pool when dropped
//! drop(buffer);
//! # Ok(())
//! # }
//! ```

mod aligned;
mod buddy;
mod buffer;
#[doc(hidden)]
pub mod completion;
mod intrusive_list;
#[cfg(target_os = "linux")]
pub mod managed;
mod pool;
mod slab;
mod thread_cache;

pub use aligned::AlignedMemory;
pub use buffer::Buffer;
pub use pool::{BufferPool, BufferPoolBuilder, DEFAULT_BUFFER_POOL_MEMORY};

mod key;
pub use key::{MemoryKey, RemoteBufferInfo};

mod registration;
pub use registration::{MemoryRegistrar, Registration};
