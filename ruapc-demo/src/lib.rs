//! Shared service contracts, setup, and data helpers for the examples.

#![forbid(unsafe_code)]

pub mod app;

#[cfg(feature = "middleware-bench")]
pub mod middleware_bench;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod test_support;

use ruapc::{BufferReply, Context, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A string payload, encoded as a JSON string or a MessagePack string.
#[derive(Serialize, Deserialize, Debug, Clone, JsonSchema)]
#[schemars(example = &"hello")]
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

    /// Writes `request.len` bytes of a varying pattern to the client's
    /// destinations and returns their CRC32C.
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

const fn step(mut x: u64) -> u64 {
    x ^= x << 13;
    x ^= x >> 7;
    x ^ (x << 17)
}

const BLOCK_WORDS: usize = 512;

// The generator is linear over XOR. Advancing each basis vector by one
// block at compile time lets us skip a block without regenerating it.
const BLOCK_JUMP: [u64; 64] = {
    let mut table = [0; 64];
    let mut i = 0;
    while i < table.len() {
        let mut x = 1u64 << i;
        let mut n = 0;
        while n < BLOCK_WORDS {
            x = step(x);
            n += 1;
        }
        table[i] = x;
        i += 1;
    }
    table
};

fn jump_block(mut x: u64) -> u64 {
    let mut next = 0;
    while x != 0 {
        next ^= BLOCK_JUMP[x.trailing_zeros() as usize];
        x &= x - 1;
    }
    next
}

/// Fills `buf` with a cheap deterministic pattern derived from `seed`.
pub fn fill_pattern(buf: &mut [u8], seed: u64) {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let (words, tail) = buf.as_chunks_mut::<8>();
    // Generate four consecutive blocks independently. The resulting bytes
    // and next state are identical to running the original serial stream.
    let (blocks, rest) = words.as_chunks_mut::<BLOCK_WORDS>();
    let (groups, leftover) = blocks.as_chunks_mut::<4>();
    for [a, b, c, d] in groups {
        let mut y = jump_block(x);
        let mut z = jump_block(y);
        let mut w = jump_block(z);
        for i in 0..BLOCK_WORDS {
            x = step(x);
            y = step(y);
            z = step(z);
            w = step(w);
            a[i] = x.to_le_bytes();
            b[i] = y.to_le_bytes();
            c[i] = z.to_le_bytes();
            d[i] = w.to_le_bytes();
        }
        x = w;
    }
    for word in leftover.as_flattened_mut().iter_mut().chain(rest) {
        x = step(x);
        *word = x.to_le_bytes();
    }
    if !tail.is_empty() {
        tail.copy_from_slice(&step(x).to_le_bytes()[..tail.len()]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parallel_blocks_match_the_serial_stream() {
        const GROUP_BYTES: usize = 4 * BLOCK_WORDS * 8;
        for seed in [0u64, 1, 0xDEAD_BEEF_DEAD_BEEF, u64::MAX] {
            let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut expected = Vec::new();
            while expected.len() < 1 << 20 {
                x = step(x);
                expected.extend_from_slice(&x.to_le_bytes());
            }
            for n in [
                GROUP_BYTES - 1,
                GROUP_BYTES,
                GROUP_BYTES + 3,
                2 * GROUP_BYTES + 9,
                1 << 20,
            ] {
                let mut actual = vec![0; n + 1];
                fill_pattern(&mut actual[1..], seed);
                assert_eq!(actual[1..], expected[..n]);
            }
        }
    }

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
