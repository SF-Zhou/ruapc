//! The sorted MessagePack map is the backing store, including for IPC.
//! A compact index supports binary search without parsing values again.

use std::sync::Arc;

use rmp::encode;
use smallvec::SmallVec;

use super::{AppMetadata, PARENT, entry_size, map_header_size, validate_key_bytes};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Field {
    // Even with the reserved parent entry the map fits in u16 offsets.
    start: u16,
    key_len: u8,
    value_len: u16,
}

impl Field {
    fn new(start: usize, key: &str, value: &[u8]) -> Self {
        Self {
            start: start as u16,
            key_len: key.len() as u8,
            value_len: value.len() as u16,
        }
    }

    fn key(self, data: &[u8]) -> &[u8] {
        let start = usize::from(self.start) + 1 + usize::from(self.key_len >= 32);
        &data[start..start + usize::from(self.key_len)]
    }
}

// Reserve the widest map prefix. Growing from 15 fields to 16 never moves
// the entries or changes their offsets. Only the used prefix goes on the wire.
const PREFIX: usize = 3;
const INLINE: usize = 64;

#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Entries {
    data: SmallVec<[u8; INLINE]>,
    fields: SmallVec<[Field; 4]>,
    // The only reserved entry has a fixed size. Track its presence so ordinary
    // maps never need a second key search for quotas or IPC framing.
    pub(super) has_parent: bool,
}

impl Entries {
    // The first insertion needs neither a binary search nor a COW check.
    #[inline]
    pub(super) fn single(key: &str, value: &[u8]) -> Arc<Self> {
        let field = Field::new(PREFIX, key, value);
        let len = PREFIX + entry_size(key, value);
        let data = if len <= INLINE {
            let mut block = [0; INLINE];
            block[2] = 0x81;
            // The inline buffer only fits fixstr/str8 keys and bin8 values.
            const { assert!(INLINE <= u8::MAX as usize) }
            let start = if key.len() < 32 {
                block[PREFIX] = 0xa0 | key.len() as u8;
                PREFIX + 1
            } else {
                block[PREFIX..PREFIX + 2].copy_from_slice(&[0xd9, key.len() as u8]);
                PREFIX + 2
            };
            let end = start + key.len();
            block[start..end].copy_from_slice(key.as_bytes());
            block[end..end + 2].copy_from_slice(&[0xc4, value.len() as u8]);
            block[end + 2..len].copy_from_slice(value);
            SmallVec::from_buf_and_len(block, len)
        } else {
            let mut block = Vec::with_capacity(len);
            block.extend_from_slice(&[0, 0, 0x81]);
            encode::write_str(&mut block, key).expect("validated key");
            encode::write_bin(&mut block, value).expect("validated value");
            SmallVec::from_vec(block)
        };
        Arc::new(Self {
            data,
            fields: SmallVec::from_slice(&[field]),
            has_parent: key == PARENT,
        })
    }

    #[inline]
    pub(super) fn get(&self, key: &str) -> Option<&[u8]> {
        if let [field] = self.fields.as_slice() {
            if usize::from(field.key_len) != key.len() {
                return None;
            }
            let data = self.data.as_slice();
            let start = PREFIX + 1 + usize::from(key.len() >= 32);
            return data[start..]
                .starts_with(key.as_bytes())
                .then(|| &data[data.len() - usize::from(field.value_len)..]);
        }
        self.find(key).ok().map(|i| self.value(i))
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.fields.len()
    }

    #[inline]
    pub(super) fn app_len(&self) -> usize {
        self.len() - usize::from(self.has_parent)
    }

    #[inline]
    pub(super) fn app_body_len(&self) -> usize {
        const PARENT_SIZE: usize = entry_size(PARENT, &[0; size_of::<u64>()]);
        self.data.len() - PREFIX - usize::from(self.has_parent) * PARENT_SIZE
    }

    #[inline]
    pub(super) fn encoded(&self) -> &[u8] {
        &self.data[PREFIX - map_header_size(self.len())..]
    }

    pub(super) fn find(&self, key: &str) -> Result<usize, usize> {
        let bytes = self.data.as_slice();
        // Each comparison decodes a variable-length key, so stop on a hit.
        let fields = self.fields.as_slice();
        let (mut lo, mut hi) = (0, fields.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            match fields[mid].key(bytes).cmp(key.as_bytes()) {
                std::cmp::Ordering::Equal => return Ok(mid),
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
            }
        }
        Err(lo)
    }

    fn start(&self, index: usize) -> usize {
        self.fields
            .get(index)
            .map_or(self.data.len(), |f| usize::from(f.start))
    }

    pub(super) fn value(&self, index: usize) -> &[u8] {
        let end = self.start(index + 1);
        &self.data[end - usize::from(self.fields[index].value_len)..end]
    }

    pub(super) fn entry(&self, index: usize) -> (&str, &[u8]) {
        let key = self.fields[index].key(&self.data);
        (
            str::from_utf8(key).expect("validated ASCII key"),
            self.value(index),
        )
    }

    pub(super) fn size(&self, index: usize) -> usize {
        self.start(index + 1) - self.start(index)
    }

    // Shift the suffix only for size-changing edits in the middle of the map.
    fn resize(&mut self, index: usize, old: usize, new: usize) -> usize {
        let start = self.start(index);
        let len = self.data.len();
        if old != new {
            if new > old {
                self.data.resize(len + new - old, 0);
            }
            if start + old < len {
                self.data.copy_within(start + old..len, start + new);
                for field in &mut self.fields[index + usize::from(old != 0)..] {
                    field.start = (usize::from(field.start) + new - old) as u16;
                }
            }
            self.data.truncate(len + new - old);
        }
        start
    }

    fn update_header(&mut self) {
        let n = self.len() as u8;
        self.data[..PREFIX].copy_from_slice(&if n < 16 {
            [0, 0, 0x80 | n]
        } else {
            [0xde, 0, n]
        });
    }

    #[inline]
    pub(super) fn insert(&mut self, index: usize, old: usize, key: &str, value: &[u8]) {
        if self.data.is_empty() {
            self.data.extend_from_slice(&[0; PREFIX]);
        }
        let size = entry_size(key, value);
        let start = self.resize(index, old, size);
        let field = Field::new(start, key, value);
        if old == 0 {
            self.fields.insert(index, field);
            if key == PARENT {
                self.has_parent = true;
            }
            self.update_header();
        } else {
            self.fields[index] = field;
        }
        let mut dst = &mut self.data[start..start + size];
        encode::write_str(&mut dst, key).expect("reserved key space");
        encode::write_bin(&mut dst, value).expect("reserved value space");
        debug_assert!(dst.is_empty());
    }

    pub(super) fn remove(&mut self, index: usize) {
        if self.has_parent && self.fields[index].key(&self.data) == PARENT.as_bytes() {
            self.has_parent = false;
        }
        self.resize(index, self.size(index), 0);
        self.fields.remove(index);
        self.update_header();
    }

    /// Accept only sorted, unique keys and the minimal widths emitted above.
    /// The caller can fall back to Serde for other field orders and encodings.
    #[inline]
    pub(super) fn decode(bytes: &[u8]) -> Option<Arc<Self>> {
        if bytes.len() > AppMetadata::MAX_ENCODED_LEN {
            return None;
        }
        let (count, mut rest) = match bytes {
            [n @ 0x81..=0x8f, tail @ ..] => (n - 0x80, tail),
            [0xde, 0, n @ 16..=32, tail @ ..] => (*n, tail),
            _ => return None,
        };
        let count = usize::from(count);
        let mut fields = SmallVec::with_capacity(count);
        let mut previous: &[u8] = &[];
        let mut pos = PREFIX;
        for _ in 0..count {
            let (len, tail) = match rest {
                [n @ 0xa1..=0xbf, tail @ ..] => (n - 0xa0, tail),
                [0xd9, n @ 32..=64, tail @ ..] => (*n, tail),
                _ => return None,
            };
            let (key, tail) = tail.split_at_checked(usize::from(len))?;
            // Keys are nonempty. A single-entry map needs no ordering comparison.
            if (!previous.is_empty() && key <= previous) || validate_key_bytes(key).is_err() {
                return None;
            }
            let (value_len, tail) = match tail {
                [0xc4, n, tail @ ..] => (u16::from(*n), tail),
                [0xc5, hi @ 1..=255, lo, tail @ ..] => (u16::from_be_bytes([*hi, *lo]), tail),
                _ => return None,
            };
            if usize::from(value_len) > AppMetadata::MAX_VALUE_LEN {
                return None;
            }
            let next = tail.get(usize::from(value_len)..)?;
            fields.push(Field {
                start: pos as u16,
                key_len: len,
                value_len,
            });
            pos += rest.len() - next.len();
            previous = key;
            rest = next;
        }
        if !rest.is_empty() {
            return None;
        }
        let data = if pos <= INLINE {
            let mut block = [0; INLINE];
            block[pos - bytes.len()..pos].copy_from_slice(bytes);
            SmallVec::from_buf_and_len(block, pos)
        } else {
            let mut block = Vec::with_capacity(pos);
            block.resize(pos - bytes.len(), 0);
            block.extend_from_slice(bytes);
            SmallVec::from_vec(block)
        };
        // validate_key_bytes rejects all reserved keys on this path.
        Some(Arc::new(Self {
            data,
            fields,
            has_parent: false,
        }))
    }
}
