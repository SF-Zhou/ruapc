//! Named-field MessagePack encoding for messages without memory attachments.
//! Reserved keys and noncanonical inputs use the normal Serde decoder.

use super::Metadata;
use crate::{AppMetadata, CodecError, CodecErrorKind, CodecResult, app_metadata::FIELD};
use rmp::{decode, encode};
use std::io::{self, Write};

const METHOD: &[u8] = b"\xa6method";
const FLAGS: &[u8] = b"\xa5flags";
const ID: &[u8] = b"\xa5msgid";
const TIMEOUT: &[u8] = b"\xaatimeout_ms";

// A map marker, three keys, and the widest possible field values.
const MAX_SUFFIX: usize = 1 + FLAGS.len() + 2 + ID.len() + 9 + TIMEOUT.len() + 5;
// Frame sizing accounts for the method bytes and application field separately.
pub(crate) const MAX_PLAIN_OVERHEAD: usize = MAX_SUFFIX + METHOD.len() + 5;
// A fixstr method fits in the same write as the numeric fields.
const MAX_FIXSTR: usize = 31;
const SCRATCH: usize = MAX_PLAIN_OVERHEAD + MAX_FIXSTR + FIELD.len();

#[inline]
fn map_header(method: bool, timeout: bool, metadata: bool) -> u8 {
    0x82 + u8::from(method) + u8::from(timeout) + u8::from(metadata)
}

#[inline]
pub(super) fn encode(
    method: &str,
    flags: u8,
    msgid: u64,
    timeout_ms: u32,
    metadata: &[u8],
    mut out: impl Write,
) -> CodecResult<()> {
    let named = !method.is_empty();
    let timed = timeout_ms != 0;
    let header = map_header(named, timed, !metadata.is_empty());
    let io_error = |e: io::Error| CodecError::new(CodecErrorKind::SerializeFailed, e.to_string());

    // Long names and the metadata map are written directly from their source.
    let mut buf = [0; SCRATCH];
    let mut remaining = &mut buf[..];
    remaining.write_all(&[header]).map_err(io_error)?;
    if named {
        remaining.write_all(METHOD).map_err(io_error)?;
        if method.len() <= MAX_FIXSTR {
            remaining
                .write_all(&[0xa0 | method.len() as u8])
                .map_err(io_error)?;
            remaining.write_all(method.as_bytes()).map_err(io_error)?;
        } else {
            encode::write_str_len(&mut remaining, u32::try_from(method.len())?)
                .map_err(rmp_serde::encode::Error::from)?;
            let n = SCRATCH - remaining.len();
            out.write_all(&buf[..n]).map_err(io_error)?;
            out.write_all(method.as_bytes()).map_err(io_error)?;
            remaining = &mut buf;
        }
    }
    remaining.write_all(FLAGS).map_err(io_error)?;
    encode::write_uint8(&mut remaining, flags).map_err(rmp_serde::encode::Error::from)?;
    remaining.write_all(ID).map_err(io_error)?;
    encode::write_uint(&mut remaining, msgid).map_err(rmp_serde::encode::Error::from)?;
    if timed {
        remaining.write_all(TIMEOUT).map_err(io_error)?;
        encode::write_uint(&mut remaining, timeout_ms.into())
            .map_err(rmp_serde::encode::Error::from)?;
    }
    if !metadata.is_empty() {
        remaining.write_all(FIELD).map_err(io_error)?;
    }
    let n = SCRATCH - remaining.len();
    out.write_all(&buf[..n]).map_err(io_error)?;
    if !metadata.is_empty() {
        out.write_all(metadata).map_err(io_error)?;
    }
    Ok(())
}

#[inline]
pub(super) fn decode(bytes: &[u8]) -> Option<Metadata<&str>> {
    let (&header, mut fields) = bytes.split_first()?;
    if !(0x82..=0x85).contains(&header) {
        return None;
    }
    let name = fields.strip_prefix(METHOD);
    let method = if let Some(value) = name {
        let (method, tail) = decode::read_str_from_slice(value).ok()?;
        fields = tail;
        method
    } else {
        ""
    };
    fields = fields.strip_prefix(FLAGS)?;
    let flags = decode::read_int(&mut fields).ok()?;
    fields = fields.strip_prefix(ID)?;
    let msgid = decode::read_int(&mut fields).ok()?;
    let timeout = fields.strip_prefix(TIMEOUT);
    let timeout_ms = if let Some(value) = timeout {
        fields = value;
        decode::read_int(&mut fields).ok()?
    } else {
        0
    };
    if header != map_header(name.is_some(), timeout.is_some(), !fields.is_empty()) {
        return None;
    }
    let metadata = if fields.is_empty() {
        AppMetadata::new()
    } else {
        AppMetadata::decode_canonical(fields.strip_prefix(FIELD)?)?
    };
    Some(Metadata {
        method,
        flags,
        msgid,
        timeout_ms,
        metadata,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MsgMeta;

    fn assert_native(owned: &MsgMeta, field_size: usize) {
        let expected = rmp_serde::to_vec_named(owned).unwrap();
        let mut actual = Vec::new();
        owned.encode_to(&mut actual).unwrap();
        assert_eq!(actual, expected);
        assert!(actual.len() <= MAX_PLAIN_OVERHEAD + owned.method.len() + field_size);
        let got = decode(&actual).unwrap();
        assert_eq!(got, Metadata::<&str>::decode(&expected).unwrap());
        assert_eq!(got.into_owned_with(|name| name.into()), *owned);
    }

    #[test]
    fn native_maps_match_serde_for_all_integer_widths_and_method_encodings() {
        // Include map16, str8 and bin16 alongside empty and binary values.
        let mut app = AppMetadata::new();
        for i in 0..15 {
            app.insert(&format!("k{i}"), []).unwrap();
        }
        app.insert("binary", [0, 255]).unwrap();
        app.insert(&"x".repeat(64), [42; 256]).unwrap();
        let field_size = FIELD.len() + rmp_serde::to_vec_named(&app).unwrap().len();
        for name in [
            "".to_owned(),
            "s".repeat(31),
            "méthode".repeat(4),
            "t".repeat(32),
            "u".repeat(256),
            "v".repeat(65536),
        ] {
            for (flags, id, timeout_ms) in [
                (0, 0, 0),
                (1, 127, 1),
                (127, 128, 128),
                (128, 255, 256),
                (255, 256, 65535),
                (5, 65536, 65536),
                (6, (1u64 << 32) - 1, u32::MAX),
                (9, 1u64 << 32, 0),
                (255, u64::MAX, u32::MAX),
            ] {
                let mut owned = MsgMeta {
                    method: name.as_str().into(),
                    flags,
                    msgid: id,
                    timeout_ms,
                    ..Default::default()
                };
                assert_native(&owned, 0);
                owned.metadata = app.clone();
                assert_native(&owned, field_size);
            }
        }
    }

    #[test]
    fn application_fields_use_serde_for_noncanonical_layouts() {
        let canonical = b"\x83\xa5flags\x05\xa5msgid\x01\xa8metadata\x81\xa1a\xc4\x01x";
        let expected = decode(canonical).unwrap();
        assert_eq!(expected.metadata.get("a"), Some(b"x".as_slice()));
        let reordered = b"\x83\xa5flags\x05\xa8metadata\x81\xa1a\xc4\x01x\xa5msgid\x01";
        let wide_map = b"\x83\xa5flags\x05\xa5msgid\x01\xa8metadata\xde\x00\x01\xa1a\xc4\x01x";
        let wide_key = b"\x83\xa5flags\x05\xa5msgid\x01\xd9\x08metadata\x81\xa1a\xc4\x01x";
        for bytes in [&reordered[..], wide_map, wide_key] {
            assert!(decode(bytes).is_none());
            assert_eq!(Metadata::<&str>::decode_borrowed(bytes).unwrap(), expected);
        }
        let duplicate = b"\x83\xa5flags\x05\xa5msgid\x01\xa8metadata\x82\xa1a\xc4\x00\xa1a\xc4\x00";
        let text = b"\x83\xa5flags\x05\xa5msgid\x01\xa8metadata\x81\xa1a\xa1x";
        for bytes in [&duplicate[..], text] {
            assert!(decode(bytes).is_none());
            assert!(Metadata::<&str>::decode_borrowed(bytes).is_err());
        }
        for n in 0..canonical.len() {
            assert!(decode(&canonical[..n]).is_none());
            assert!(Metadata::<&str>::decode_borrowed(&canonical[..n]).is_err());
        }
    }

    #[test]
    fn metadata_ends_after_one_map_including_unknown_fields() {
        let plain = b"\x82\xa5flags\x05\xa5msgid\x01";
        let app = b"\x83\xa5flags\x05\xa5msgid\x01\xa8metadata\x81\xa1a\xc4\x01x";
        let unknown = b"\x84\xa5flags\x05\xa5msgid\x01\xa8metadata\x81\xa1a\xc4\x01x\xa1z\x91\xc0";
        assert!(decode(unknown).is_none());
        assert_eq!(
            Metadata::<&str>::decode_borrowed(unknown).unwrap(),
            decode(app).unwrap()
        );
        for map in [&plain[..], app, unknown] {
            for tail in [&b"\xc0"[..], b"\xc5", b"\xc1", b"\xa8metadata\x80"] {
                let bytes = [map, tail].concat();
                assert!(decode(&bytes).is_none());
                let err = Metadata::<&str>::decode_borrowed(&bytes).unwrap_err();
                assert_eq!(err.kind, CodecErrorKind::DeserializeFailed);
                assert_eq!(MsgMeta::decode(&bytes).unwrap_err(), err);
            }
        }
    }

    #[test]
    fn application_fields_coexist_with_parent_and_memory_attachments() {
        let mut meta = MsgMeta::default();
        meta.metadata.insert("trace", [255, 0]).unwrap();
        let mut parent = meta.clone();
        parent.set_parent_msgid(1);
        let mut read = meta.clone();
        read.read_regions.push(Default::default());
        meta.write_len = 16;
        for extended in [parent, read, meta] {
            let mut encoded = Vec::new();
            extended.encode_to(&mut encoded).unwrap();
            assert_eq!(encoded, rmp_serde::to_vec_named(&extended).unwrap());
            assert!(decode(&encoded).is_none());
            let decoded = Metadata::<&str>::decode_borrowed(&encoded).unwrap();
            assert_eq!(decoded.into_owned_with(|name| name.into()), extended);
        }
    }

    #[test]
    fn noncanonical_or_extended_metadata_uses_the_standard_decoder() {
        let mut extended = MsgMeta {
            flags: 5,
            msgid: 1024,
            ..Default::default()
        };
        extended.set_parent_msgid(1);
        extended.write_len = 20;
        let encoded = rmp_serde::to_vec_named(&extended).unwrap();
        let canonical = b"\x82\xa5flags\x05\xa5msgid\xcd\x04\x00";
        let reordered = b"\x82\xa5msgid\xcd\x04\x00\xa5flags\x05";
        let overrange = b"\x82\xa5flags\xcd\x01\x00\xa5msgid\x00";
        let duplicate = b"\x83\xa5flags\x05\xa5flags\x05\xa5msgid\x01";
        let unknown = b"\x83\xa5flags\x05\xa5msgid\x01\xa3new\x83\x01\x90\x02\x90\x03\x90";
        for bytes in [&encoded[..], reordered, overrange, duplicate, unknown] {
            assert!(decode(bytes).is_none());
            assert_eq!(
                Metadata::<&str>::decode_borrowed(bytes),
                Metadata::<&str>::decode(bytes)
            );
        }
        for n in 0..canonical.len() {
            assert!(decode(&canonical[..n]).is_none());
            assert!(Metadata::<&str>::decode_borrowed(&canonical[..n]).is_err());
        }
    }
}
