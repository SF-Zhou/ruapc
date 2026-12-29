//! Bounded application metadata carried by request headers.

mod packed;

use std::{fmt, sync::Arc};

use bytes::Bytes;
use packed::Entries;
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, MapAccess, Visitor},
    ser::SerializeMap,
};

use crate::{CodecError, CodecErrorKind, CodecResult};

pub(crate) const FIELD: &[u8] = b"\xa8metadata";

/// Application metadata for a single RPC.
///
/// Keys are 1–64 bytes long and accept lowercase ASCII letters, digits and
/// [HTTP token punctuation](https://www.rfc-editor.org/rfc/rfc9110#section-5.6.2).
/// The prefix `ruapc-` is reserved. Values can contain arbitrary bytes.
/// The size limit counts the canonical MessagePack map, including its
/// string and binary headers.
///
/// An empty map takes one pointer and allocates nothing. Cloning shares an
/// immutable snapshot until a mutation. Debug output hides all values.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AppMetadata(Option<Arc<Entries>>);

impl AppMetadata {
    /// Maximum number of distinct keys.
    pub const MAX_ENTRIES: usize = 32;
    /// Maximum length of a key in bytes.
    pub const MAX_KEY_LEN: usize = 64;
    /// Maximum length of a single value in bytes.
    pub const MAX_VALUE_LEN: usize = 4096;
    /// Maximum canonical encoded map size in bytes.
    pub const MAX_ENCODED_LEN: usize = 8192;

    /// Creates an empty map.
    #[must_use]
    pub const fn new() -> Self {
        Self(None)
    }

    /// Whether a key is valid for insertion, including the reserved prefix check.
    #[must_use]
    pub const fn is_valid_key(key: &str) -> bool {
        validate_key(key).is_ok()
    }

    /// Number of key/value pairs.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.as_deref().map_or(0, Entries::len)
    }

    /// Returns whether this map contains no entries.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// The size of the canonical MessagePack map, or zero if omitted.
    #[must_use]
    #[inline]
    pub fn encoded_len(&self) -> usize {
        self.encoded().len()
    }

    #[inline]
    pub(crate) fn encoded(&self) -> &[u8] {
        self.0.as_deref().map_or(&[], Entries::encoded)
    }

    pub(crate) fn decode_canonical(bytes: &[u8]) -> Option<Self> {
        Entries::decode(bytes).map(|data| Self(Some(data)))
    }

    #[inline]
    pub(crate) fn field_size(&self, prefix: usize) -> usize {
        self.0.as_ref().map_or(0, |e| prefix + e.encoded().len())
    }

    /// Whether `key` is present, including an empty value.
    #[must_use]
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Borrows the value for `key`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&[u8]> {
        self.0.as_ref()?.get(key)
    }

    /// Borrows a UTF-8 value. Invalid UTF-8 returns [`CodecErrorKind::InvalidArgument`].
    pub fn get_str(&self, key: &str) -> CodecResult<Option<&str>> {
        self.get(key)
            .map(str::from_utf8)
            .transpose()
            .map_err(|_| invalid("metadata value is not UTF-8"))
    }

    /// Iterates over borrowed entries in ascending key order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &[u8])> {
        (0..self.len()).map(|i| self.0.as_ref().unwrap().entry(i))
    }

    /// Inserts or replaces one value.
    ///
    /// Invalid keys or exceeded limits return [`CodecErrorKind::InvalidArgument`]
    /// and leave the original map unchanged.
    pub fn insert(&mut self, key: &str, value: impl AsRef<[u8]>) -> CodecResult<()> {
        let value = value.as_ref();
        validate_key(key).map_err(invalid)?;
        validate_value(value).map_err(invalid)?;
        let Some(entries) = &mut self.0 else {
            // One maximum-size pair always fits, even including all headers.
            self.0 = Some(Entries::single(key, value));
            return Ok(());
        };
        let (index, old) = match entries.find(key) {
            Ok(i) => (i, entries.size(i)),
            Err(i) if entries.len() < Self::MAX_ENTRIES => (i, 0),
            Err(_) => return Err(invalid("too many metadata entries")),
        };
        let count = entries.len() + usize::from(old == 0);
        if map_header_size(count) + entries.body_len() - old + entry_size(key, value)
            > Self::MAX_ENCODED_LEN
        {
            return Err(invalid("metadata exceeds encoded size limit"));
        }
        Arc::make_mut(entries).insert(index, old, key, value);
        Ok(())
    }

    /// Removes and returns a value, or returns `None` if the key is absent.
    pub fn remove(&mut self, key: &str) -> Option<Bytes> {
        let entries = self.0.as_mut()?;
        let index = entries.find(key).ok()?;
        let value = Bytes::copy_from_slice(entries.value(index));
        if entries.len() == 1 {
            self.0 = None;
        } else {
            Arc::make_mut(entries).remove(index);
        }
        Some(value)
    }
}

impl fmt::Debug for AppMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.iter().map(|(key, _)| (key, "[REDACTED]")))
            .finish()
    }
}

fn invalid(msg: &'static str) -> CodecError {
    CodecError::new(CodecErrorKind::InvalidArgument, msg.into())
}

const fn validate_key(key: &str) -> Result<(), &'static str> {
    validate_key_bytes(key.as_bytes())
}

const fn validate_key_bytes(mut key: &[u8]) -> Result<(), &'static str> {
    // Use the same byte table in const allowlists and both map decoders.
    const TOKEN: [bool; 256] = {
        let mut table = [false; 256];
        let mut chars: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789!#$%&'*+-.^_`|~";
        while let [ch, rest @ ..] = chars {
            table[*ch as usize] = true;
            chars = rest;
        }
        table
    };
    const INVALID: &str = "invalid or reserved metadata key";
    if key.is_empty()
        || key.len() > AppMetadata::MAX_KEY_LEN
        || matches!(key.first_chunk(), Some(b"ruapc-"))
    {
        return Err(INVALID);
    }
    while let [ch, rest @ ..] = key {
        if !TOKEN[*ch as usize] {
            return Err(INVALID);
        }
        key = rest;
    }
    Ok(())
}

// The limits above restrict the canonical encoding to fixmap/map16,
// fixstr/str8 and bin8/bin16.
fn map_header_size(count: usize) -> usize {
    if count < 16 { 1 } else { 3 }
}

fn validate_value(value: &[u8]) -> Result<(), &'static str> {
    if value.len() > AppMetadata::MAX_VALUE_LEN {
        return Err("metadata value exceeds size limit");
    }
    Ok(())
}

fn entry_size(key: &str, value: &[u8]) -> usize {
    let key_header = if key.len() < 32 { 1 } else { 2 };
    let value_header = if value.len() < 256 { 2 } else { 3 };
    key_header + key.len() + value_header + value.len()
}

struct Binary<'a>(&'a [u8]);

impl Serialize for Binary<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

impl Serialize for AppMetadata {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.len()))?;
        for (key, value) in self.iter() {
            map.serialize_entry(key, &Binary(value))?;
        }
        map.end()
    }
}

// The wire readers decode headers from slices. Borrow both keys and values
// until the whole map has passed validation, including duplicate detection.
struct Key<'a>(&'a str);

impl<'de> Deserialize<'de> for Key<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Text;
        impl<'de> Visitor<'de> for Text {
            type Value = Key<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a metadata key")
            }
            fn visit_borrowed_str<E: de::Error>(self, key: &'de str) -> Result<Self::Value, E> {
                validate_key(key).map_err(E::custom)?;
                Ok(Key(key))
            }
        }
        deserializer.deserialize_str(Text)
    }
}

impl<'de> Deserialize<'de> for Binary<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BytesValue;
        impl<'de> Visitor<'de> for BytesValue {
            type Value = Binary<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a binary metadata value")
            }
            fn visit_borrowed_bytes<E: de::Error>(
                self,
                bytes: &'de [u8],
            ) -> Result<Self::Value, E> {
                validate_value(bytes).map_err(E::custom)?;
                Ok(Binary(bytes))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Err(E::custom("expected a binary metadata value"))
            }
        }
        deserializer.deserialize_bytes(BytesValue)
    }
}

impl<'de> Deserialize<'de> for AppMetadata {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Map;
        impl<'de> Visitor<'de> for Map {
            type Value = AppMetadata;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an application metadata map")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<AppMetadata, A::Error> {
                if map
                    .size_hint()
                    .is_some_and(|n| n > AppMetadata::MAX_ENTRIES)
                {
                    return Err(de::Error::custom("too many metadata entries"));
                }
                let mut entries = [("", &[][..]); AppMetadata::MAX_ENTRIES];
                let mut len = 0;
                let mut size = 0;
                while let Some(Key(key)) = map.next_key()? {
                    if len == entries.len() {
                        return Err(de::Error::custom("too many metadata entries"));
                    }
                    let index = match entries[..len].binary_search_by_key(&key, |e| e.0) {
                        Ok(_) => return Err(de::Error::custom("duplicate metadata key")),
                        Err(i) => i,
                    };
                    let Binary(value) = map.next_value()?;
                    size += entry_size(key, value);
                    if map_header_size(len + 1) + size > AppMetadata::MAX_ENCODED_LEN {
                        return Err(de::Error::custom("metadata exceeds encoded size limit"));
                    }
                    entries.copy_within(index..len, index + 1);
                    entries[index] = (key, value);
                    len += 1;
                }
                if len == 0 {
                    return Ok(AppMetadata::new());
                }
                let mut packed = Entries::default();
                for (index, &(key, value)) in entries[..len].iter().enumerate() {
                    packed.insert(index, 0, key, value);
                }
                Ok(AppMetadata(Some(Arc::new(packed))))
            }
        }
        deserializer.deserialize_map(Map)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MsgMeta, PayloadFormat, ReplyKind, frame, parse_body, parse_body_segments_with};

    #[test]
    fn packed_edits_match_an_independently_serialized_sorted_map() {
        use std::collections::BTreeMap;

        let mut actual = AppMetadata::new();
        let mut expected = BTreeMap::<String, Vec<u8>>::new();
        // Visit every slot in a different order on each pass. Cross both
        // sides of the fixmap, fixstr, bin8 and inline storage boundaries.
        for pass in 0..4 {
            for i in 0..32 {
                let id = (i * 13 + pass * 7) % 32;
                let key = format!("{id:0width$}", width = [2, 31, 32, 64][id % 4]);
                let original = actual.clone();
                let before = actual.encoded().to_vec();
                if pass == 3 {
                    assert_eq!(actual.remove(&key), expected.remove(&key).map(Bytes::from));
                } else {
                    let len = [0, 1, 55, 56, 63, 127, 255, 256][(id + pass * 3) % 8];
                    let value = vec![(id + pass) as u8; len];
                    actual.insert(&key, &value).unwrap();
                    expected.insert(key, value);
                }
                assert_eq!(original.encoded(), before);
                assert_eq!(actual.len(), expected.len());
                if expected.is_empty() {
                    assert_eq!(actual.encoded_len(), 0);
                    continue;
                }
                let map = expected
                    .iter()
                    .map(|(k, v)| (k, Binary(v)))
                    .collect::<BTreeMap<_, _>>();
                let encoded = rmp_serde::to_vec_named(&map).unwrap();
                assert_eq!(actual.encoded(), encoded);
                assert_eq!(AppMetadata::decode_canonical(&encoded).unwrap(), actual);
                for (k, v) in &expected {
                    assert_eq!(actual.get(k), Some(v.as_slice()));
                }
            }
        }
    }

    #[test]
    fn single_entry_and_packed_map_agree_at_header_and_inline_boundaries() {
        for n in [1, 31, 32, 64] {
            let key = "x".repeat(n);
            for m in [0, 1, 55, 56, 57, 58, 61, 62, 63, 64, 255, 256, 4096] {
                let value = vec![0xff; m];
                let mut map = AppMetadata::new();
                map.insert(&key, &value).unwrap();
                let bytes = rmp_serde::to_vec_named(&map).unwrap();
                assert_eq!(map.encoded(), bytes);
                assert_eq!(AppMetadata::decode_canonical(&bytes).unwrap(), map);
                let copy = map.clone();
                map.insert("a", []).unwrap();
                map.remove("a").unwrap();
                assert_eq!(map, copy);
            }
        }
    }

    #[test]
    fn snapshots_are_shared_until_mutation_and_values_are_redacted() {
        assert_eq!(size_of::<AppMetadata>(), size_of::<usize>());
        let mut map = AppMetadata::new();
        assert!(map.is_empty());
        assert_eq!(map.get_str("missing"), Ok(None));
        map.insert("trace.id-1_a", "secret-value").unwrap();
        map.insert("binary", [0, 0xff]).unwrap();
        assert_eq!(
            map.get_str("binary").unwrap_err().kind,
            CodecErrorKind::InvalidArgument
        );
        assert!(!format!("{map:?}").contains("secret-value"));
        assert!(!format!("{map:?}").contains("255"));
        let snapshot = map.clone();
        assert!(Arc::ptr_eq(
            map.0.as_ref().unwrap(),
            snapshot.0.as_ref().unwrap()
        ));
        map.insert("trace.id-1_a", "").unwrap();
        assert_eq!(snapshot.get_str("trace.id-1_a"), Ok(Some("secret-value")));
        assert!(map.contains_key("trace.id-1_a"));
        assert_eq!(map.get_str("trace.id-1_a"), Ok(Some("")));
        assert_eq!(map.remove("binary").unwrap().as_ref(), &[0, 0xff]);
        assert_eq!(map.remove("binary"), None);
        assert_eq!(map.remove("trace.id-1_a"), Some(Bytes::new()));
        assert_eq!(map, AppMetadata::default());
        assert_eq!(map.field_size(9), 0);
        assert_eq!(snapshot.len(), 2);
    }

    #[test]
    fn lowercase_http_tokens_roundtrip_in_both_map_decoders() {
        let key = "abcdefghijklmnopqrstuvwxyz0123456789!#$%&'*+-.^_`|~";
        let mut map = AppMetadata::new();
        map.insert(key, [0, 255]).unwrap();
        assert_eq!(AppMetadata::decode_canonical(map.encoded()).unwrap(), map);
        assert_eq!(
            rmp_serde::from_slice::<AppMetadata>(map.encoded()).unwrap(),
            map
        );
        for byte in 0..=u8::MAX {
            let raw = [0x81, 0xa1, byte, 0xc4, 0x00];
            let valid = key.as_bytes().contains(&byte);
            assert_eq!(
                AppMetadata::decode_canonical(&raw).is_some(),
                valid,
                "{byte}"
            );
            assert_eq!(
                rmp_serde::from_slice::<AppMetadata>(&raw).is_ok(),
                valid,
                "{byte}"
            );
        }
    }

    #[test]
    fn key_value_and_count_limits_apply_to_mutations_and_wire_input() {
        let mut map = AppMetadata::new();
        for key in [
            "",
            "UPPER",
            "a b",
            "é",
            "x:y",
            "ruapc-",
            "ruapc-id",
            &"x".repeat(65),
        ] {
            assert!(!AppMetadata::is_valid_key(key));
            assert_eq!(
                map.insert(key, []).unwrap_err().kind,
                CodecErrorKind::InvalidArgument
            );
            let raw =
                rmp_serde::to_vec_named(&std::collections::BTreeMap::from([(key, Binary(&[]))]))
                    .unwrap();
            assert!(rmp_serde::from_slice::<AppMetadata>(&raw).is_err());
        }
        assert!(map.is_empty());
        let long = "x".repeat(64);
        assert!(AppMetadata::is_valid_key(&long));
        map.insert(&long, [0; 4096]).unwrap();
        assert!(map.insert(&long, [0; 4097]).is_err());
        assert_eq!(map.get(&long).unwrap().len(), 4096);
        for i in 1..AppMetadata::MAX_ENTRIES {
            map.insert(&i.to_string(), []).unwrap();
        }
        assert_eq!(map.len(), 32);
        assert!(map.insert("extra", []).is_err());
        map.insert(&long, "ok").unwrap();
        let mut encoded = rmp_serde::to_vec_named(&map).unwrap();
        assert_eq!(rmp_serde::from_slice::<AppMetadata>(&encoded).unwrap(), map);
        assert_eq!(&encoded[..3], b"\xde\x00\x20");
        encoded[2] += 1;
        encoded.extend_from_slice(b"\xa5extra\xc4\x00");
        assert!(rmp_serde::from_slice::<AppMetadata>(&encoded).is_err());
        map.remove(&long);
        map.insert("extra", []).unwrap();
        assert_eq!(map.len(), 32);
    }

    #[test]
    fn exact_map_budget_includes_map_key_and_value_headers() {
        let mut map = AppMetadata::new();
        map.insert("b", [0; 4096]).unwrap();
        // One fixmap byte, two 2-byte keys and two 3-byte bin16 headers.
        map.insert("a", [1; 4085]).unwrap();
        let bytes = rmp_serde::to_vec_named(&map).unwrap();
        assert_eq!(bytes.len(), AppMetadata::MAX_ENCODED_LEN);
        let mut decoded = rmp_serde::from_slice::<AppMetadata>(&bytes).unwrap();
        assert_eq!(decoded, map);
        assert!(decoded.insert("a", [1; 4086]).is_err());
        assert!(decoded.insert("c", []).is_err());
        assert_eq!(decoded, map);
        decoded.remove("b").unwrap();
        decoded.insert("a", [1; 4086]).unwrap();
        decoded.insert("b", [0; 4095]).unwrap();
        assert_eq!(
            rmp_serde::to_vec_named(&decoded).unwrap().len(),
            bytes.len()
        );
        let over = std::collections::BTreeMap::from([
            ("a", Binary(&[1; 4086])),
            ("b", Binary(&[0; 4096])),
        ]);
        let too_large = rmp_serde::to_vec_named(&over).unwrap();
        assert_eq!(too_large.len(), 8193);
        assert!(rmp_serde::from_slice::<AppMetadata>(&too_large).is_err());
    }

    #[test]
    fn named_map_is_deterministic_binary_and_omitted_when_empty() {
        let mut meta = MsgMeta::request("Echo/run".into(), 7, PayloadFormat::Json);
        let original = frame::encode(&meta, &42).unwrap();
        let mut empty = meta.clone();
        empty.metadata.insert("t", "abc").unwrap();
        empty.metadata.remove("t");
        assert_eq!(frame::encode(&empty, &42).unwrap(), original);
        meta.metadata.insert("z", [0xff, 0]).unwrap();
        meta.metadata.insert("a", "hi").unwrap();
        assert_eq!(
            rmp_serde::to_vec_named(&meta.metadata).unwrap(),
            b"\x82\xa1a\xc4\x02hi\xa1z\xc4\x02\xff\x00"
        );
        let frame = frame::encode(&meta, &42).unwrap();
        assert_eq!(frame.len() - original.len(), meta.metadata.field_size(9));
        let body = &frame[frame::HEADER_LEN..];
        let (decoded, offset) = parse_body(body).unwrap();
        assert_eq!(decoded, meta);
        assert_eq!(&body[offset..], b"42");
        let split = [&body[..offset - 1], &body[offset - 1..]];
        let segmented = parse_body_segments_with(&split, |method| method.into()).unwrap();
        assert_eq!(segmented, (decoded, offset));
        assert!(meta.response_to(ReplyKind::Application).metadata.is_empty());
    }

    #[test]
    fn decoding_sorts_an_unordered_map_and_rejects_nonadjacent_duplicates() {
        let encoded = b"\x82\xa1z\xc4\x00\xa1a\xc4\x01x";
        let map = rmp_serde::from_slice::<AppMetadata>(encoded).unwrap();
        assert_eq!(map.iter().map(|(k, _)| k).collect::<Vec<_>>(), ["a", "z"]);
        let duplicate = b"\x83\xa1z\xc4\x00\xa1a\xc4\x01x\xa1z\xc4\x01x";
        assert!(rmp_serde::from_slice::<AppMetadata>(duplicate).is_err());
    }

    #[test]
    fn malformed_metadata_is_rejected_on_both_decode_paths() {
        let oversized = rmp_serde::to_vec_named(&std::collections::BTreeMap::from([(
            "a",
            Binary(&[0; 4097]),
        )]))
        .unwrap();
        for raw in [
            &b"\x82\xa1k\xc4\x01a\xa1k\xc4\x01b"[..], // Duplicate.
            b"\x81\xc4\x01k\xc4\x00",                 // Key must be a string.
            b"\x81\xa1k\xa1a",                        // Value must be binary.
            b"\x81\xa1k\x91\x01",
            b"\x81\xa1k\xc6\xff\xff\xff\xff",
            b"\xdf\xff\xff\xff\xff",
            b"\x90",
            &oversized,
        ] {
            let encoded = [b"\x81\xa8metadata".as_slice(), raw].concat();
            assert_eq!(
                MsgMeta::decode(&encoded).unwrap_err().kind,
                CodecErrorKind::DeserializeFailed
            );
            let body = [(encoded.len() as u32).to_be_bytes().as_slice(), &encoded].concat();
            assert_eq!(
                parse_body(&body).unwrap_err().kind,
                CodecErrorKind::DeserializeFailed
            );
        }
    }

    #[test]
    fn reservation_estimate_matches_canonical_size_at_header_transitions() {
        let mut map = AppMetadata::new();
        for n in 0..32 {
            let key = format!("{n:0width$}", width = 31 + n % 2);
            if n < 20 {
                map.insert(&key, vec![0; 255 + n % 2]).unwrap();
            } else {
                map.insert(&key, []).unwrap();
            }
            let actual = rmp_serde::to_vec_named(&map).unwrap();
            assert_eq!(map.field_size(0), actual.len());
        }
    }
}
