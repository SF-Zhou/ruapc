//! Shared service contracts, setup, and data helpers for the examples.

#![forbid(unsafe_code)]

pub mod app;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod test_support;

use ruapc::{BufferReply, Context, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A string payload, encoded as a JSON string or a MessagePack string.
#[derive(Serialize, Deserialize, Debug, Clone, JsonSchema)]
pub struct Request(pub String);

#[ruapc::service]
pub trait EchoService {
    async fn echo(&self, ctx: &Context, request: &Request) -> Result<String>;
}

#[ruapc::service]
pub trait GreetService {
    async fn greet(&self, ctx: &Context, request: &Request) -> Result<String>;
}

#[derive(Serialize, Deserialize, Debug, Clone, JsonSchema)]
pub struct ReadCrcReq {}

#[derive(Serialize, Deserialize, Debug, Clone, JsonSchema)]
pub struct WriteCrcReq {
    /// Number of bytes the server should write into the client's buffers.
    pub len: usize,
}

/// Remote-memory benchmark service: exercises `remote_read` / `remote_write`
/// with CRC32C (CRC-32/iSCSI) end-to-end verification.
#[ruapc::service]
pub trait MemBenchService {
    /// Reads the client's attached read buffers and returns their CRC32C.
    async fn read_crc(&self, ctx: &Context, request: &ReadCrcReq) -> Result<u32>;

    /// Fills the client's pinned write buffers with `request.len` bytes of a
    /// varying pattern and returns the CRC32C of the written data.
    async fn write_crc(&self, ctx: &Context, request: &WriteCrcReq) -> Result<BufferReply<u32>>;
}

/// Computes the CRC32C (CRC-32/iSCSI) of a logical contiguous space made of
/// multiple buffers.
pub fn crc32c_of(bufs: impl IntoIterator<Item = impl AsRef<[u8]>>) -> u32 {
    let mut digest = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);
    for buf in bufs {
        digest.update(buf.as_ref());
    }
    digest.finalize() as u32
}

/// Fills `buf` with a cheap deterministic pattern derived from `seed`.
pub fn fill_pattern(buf: &mut [u8], seed: u64) {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut next_word = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.to_le_bytes()
    };
    // Keep the variable-length copy out of the full-word loop.
    let (words, tail) = buf.as_chunks_mut::<8>();
    for word in words {
        *word = next_word();
    }
    if !tail.is_empty() {
        tail.copy_from_slice(&next_word()[..tail.len()]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fill_pattern_preserves_every_prefix() {
        let seed = 0xFEDC_BA98_7654_3210;
        let words = [
            0x5F1C_2D13_33DE_A0A7,
            0xB4F7_5BF5_9E49_D426,
            0xA8EF_40E5_C198_8E0E,
        ];
        let expected = words.map(u64::to_le_bytes);
        let expected = expected.as_flattened();
        for len in 0..=expected.len() {
            let mut buf = [0; 25];
            let dst = &mut buf[1..][..len];
            fill_pattern(dst, seed);
            assert_eq!(dst, &expected[..len], "len={len}");
        }
    }
}
