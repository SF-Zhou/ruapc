//! Named-field MessagePack encoding of the common metadata without a parent
//! or memory attachments. Noncanonical inputs use the normal Serde decoder.

use super::Metadata;
use crate::{CodecError, CodecErrorKind, CodecResult};
use rmp::{decode, encode};
use std::io::{self, Write};

const METHOD: &[u8] = b"\xa6method";
const FLAGS: &[u8] = b"\xa5flags";
const ID: &[u8] = b"\xa5msgid";
const TIMEOUT: &[u8] = b"\xaatimeout_ms";

// A map marker, three keys, and the widest possible field values.
const MAX_SUFFIX: usize = 1 + FLAGS.len() + 2 + ID.len() + 9 + TIMEOUT.len() + 5;
// Include the method key and str32 header, excluding the method itself.
pub(crate) const MAX_PLAIN_OVERHEAD: usize = MAX_SUFFIX + METHOD.len() + 5;

#[inline]
fn map_header(method: bool, timeout: bool) -> u8 {
    0x82 + u8::from(method) + u8::from(timeout)
}

#[inline]
pub(super) fn encode(
    method: &str,
    flags: u8,
    msgid: u64,
    timeout_ms: u32,
    mut out: impl Write,
) -> CodecResult<()> {
    let named = !method.is_empty();
    let timed = timeout_ms != 0;
    let header = map_header(named, timed);
    let io_error = |e: io::Error| CodecError::new(CodecErrorKind::SerializeFailed, e.to_string());

    // Emit each dynamic field directly from its source; the numeric suffix
    // is bounded regardless of the method name or integer widths.
    let mut buf = [0; MAX_SUFFIX];
    let mut remaining = &mut buf[..];
    remaining.write_all(&[header]).map_err(io_error)?;
    if named {
        remaining.write_all(METHOD).map_err(io_error)?;
        encode::write_str_len(&mut remaining, u32::try_from(method.len())?)
            .map_err(rmp_serde::encode::Error::from)?;
        let n = MAX_SUFFIX - remaining.len();
        out.write_all(&buf[..n]).map_err(io_error)?;
        out.write_all(method.as_bytes()).map_err(io_error)?;
        remaining = &mut buf;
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
    let n = MAX_SUFFIX - remaining.len();
    out.write_all(&buf[..n]).map_err(io_error)
}

#[inline]
pub(super) fn decode(bytes: &[u8]) -> Option<Metadata<&str>> {
    let (&header, mut fields) = bytes.split_first()?;
    if !(0x82..=0x84).contains(&header) {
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
    let timed = !fields.is_empty();
    if header != map_header(name.is_some(), timed) {
        return None;
    }
    let timeout_ms = if timed {
        let mut value = fields.strip_prefix(TIMEOUT)?;
        let timeout = decode::read_int(&mut value).ok()?;
        if !value.is_empty() {
            return None;
        }
        timeout
    } else {
        0
    };
    Some(Metadata {
        method,
        flags,
        msgid,
        timeout_ms,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MsgMeta;
    use std::num::NonZeroU64;

    #[test]
    fn native_maps_match_serde_for_all_integer_widths_and_method_encodings() {
        for name in [
            "".to_owned(),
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
                let owned = MsgMeta {
                    method: name.as_str().into(),
                    flags,
                    msgid: id,
                    timeout_ms,
                    ..Default::default()
                };
                let expected = rmp_serde::to_vec_named(&owned).unwrap();
                let mut actual = Vec::new();
                owned.encode_to(&mut actual).unwrap();
                assert_eq!(actual, expected);
                assert!(actual.len() <= MAX_PLAIN_OVERHEAD + name.len());
                let got = decode(&actual).unwrap();
                assert_eq!(got, Metadata::<&str>::decode(&expected).unwrap());
                assert_eq!(got.into_owned_with(|name| name.into()), owned);
            }
        }
    }

    #[test]
    fn noncanonical_or_extended_metadata_uses_the_standard_decoder() {
        let mut extended = MsgMeta {
            flags: 5,
            msgid: 1024,
            parent_msgid: NonZeroU64::new(1),
            ..Default::default()
        };
        extended.write_len = 20;
        let encoded = rmp_serde::to_vec_named(&extended).unwrap();
        let canonical = b"\x82\xa5flags\x05\xa5msgid\xcd\x04\x00";
        let reordered = b"\x82\xa5msgid\xcd\x04\x00\xa5flags\x05";
        let overrange = b"\x82\xa5flags\xcd\x01\x00\xa5msgid\x00";
        let duplicate = b"\x82\xa5flags\x05\xa5flags\x05";
        let unknown = b"\x82\xa5flags\x05\xa3new\x83\x01\x90\x02\x90\x03\x90";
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
