use std::io::{self, Read};

use serde::Deserialize;

use crate::{CodecError, CodecErrorKind, CodecResult, MAX_DECODE_DEPTH, PayloadFormat};

/// Decodes a borrowed payload using its declared format.
///
/// An empty payload is decoded as JSON `null` for either format, allowing
/// body-less requests. This function does not take ownership of the storage.
///
/// MessagePack payloads enforce [`MAX_DECODE_DEPTH`]. `serde_json` applies
/// the same nesting limit to JSON payloads.
///
/// # Errors
///
/// Returns an error if the payload cannot be decoded into `P`.
#[inline(always)]
pub fn deserialize_payload<P: for<'de> Deserialize<'de>>(
    payload: &[u8],
    format: PayloadFormat,
) -> CodecResult<P> {
    if payload.is_empty() {
        return Ok(serde_json::from_value(serde_json::Value::Null)?);
    }
    match format {
        // The built-in serde_json limit matches MAX_DECODE_DEPTH.
        PayloadFormat::Json => Ok(serde_json::from_slice(payload)?),
        PayloadFormat::MessagePack => {
            decode_msgpack(rmp_serde::Deserializer::from_read_ref(payload))
        }
    }
}

/// Decodes one value across ordered byte segments. Segment boundaries can
/// fall anywhere in the encoding. Empty input and nesting limits follow
/// [`deserialize_payload`]. The reader borrows the segments and never joins
/// the whole message. Codecs and decoded values can own individual fields.
pub fn deserialize_payload_segments<P: for<'de> Deserialize<'de>>(
    segments: &[impl AsRef<[u8]>],
    format: PayloadFormat,
) -> CodecResult<P> {
    let reader = SegmentReader::new(segments);
    if reader.current.is_empty() || reader.remaining.is_empty() {
        return deserialize_payload(reader.current, format);
    }
    match format {
        PayloadFormat::Json => Ok(serde_json::from_reader(reader)?),
        PayloadFormat::MessagePack => decode_msgpack(rmp_serde::Deserializer::new(reader)),
    }
}

#[inline]
pub(crate) fn decode_msgpack<'de, P: Deserialize<'de>, R: rmp_serde::decode::ReadSlice<'de>>(
    mut decoder: rmp_serde::Deserializer<R>,
) -> CodecResult<P> {
    decoder.set_max_depth(MAX_DECODE_DEPTH);
    let value = P::deserialize(&mut decoder)?;
    // The borrowed decoder exposes its original slice, not its remaining bytes.
    // Probe for a scalar so both readers preserve their fast paths and never
    // allocate for a trailing container or string. Only EOF *at the marker*
    // is success; even a truncated second value has trailing bytes.
    match u8::deserialize(&mut decoder) {
        Err(rmp_serde::decode::Error::InvalidMarkerRead(e))
            if e.kind() == io::ErrorKind::UnexpectedEof =>
        {
            Ok(value)
        }
        _ => Err(CodecError::new(
            CodecErrorKind::DeserializeFailed,
            "trailing bytes after MessagePack value".into(),
        )),
    }
}

pub(crate) struct SegmentReader<'a, B> {
    current: &'a [u8],
    remaining: &'a [B],
}

impl<'a, B: AsRef<[u8]>> SegmentReader<'a, B> {
    pub(crate) fn new(segments: &'a [B]) -> Self {
        let mut reader = Self {
            current: &[],
            remaining: segments,
        };
        reader.chunk();
        reader
    }

    #[inline]
    pub(crate) fn chunk(&mut self) -> &[u8] {
        while self.current.is_empty() {
            let Some((next, rest)) = self.remaining.split_first() else {
                break;
            };
            self.current = next.as_ref();
            self.remaining = rest;
        }
        self.current
    }
}

impl<B: AsRef<[u8]>> Read for SegmentReader<'_, B> {
    #[inline]
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        self.chunk();
        self.current.read(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_payload_is_json_null_for_both_formats() {
        for format in [PayloadFormat::Json, PayloadFormat::MessagePack] {
            assert_eq!(
                deserialize_payload::<Option<String>>(&[], format).unwrap(),
                None
            );
            assert_eq!(
                deserialize_payload::<String>(&[], format).unwrap_err().kind,
                CodecErrorKind::Json
            );
        }
    }

    #[test]
    fn json_and_messagepack_payloads_decode_to_their_values() {
        let json = serde_json::to_vec(&"hello json").unwrap();
        assert_eq!(
            deserialize_payload::<String>(&json, PayloadFormat::Json).unwrap(),
            "hello json"
        );
        let msgpack = rmp_serde::to_vec_named(&42u64).unwrap();
        assert_eq!(
            deserialize_payload::<u64>(&msgpack, PayloadFormat::MessagePack).unwrap(),
            42
        );
    }

    #[test]
    fn malformed_payloads_report_the_selected_codec() {
        assert_eq!(
            deserialize_payload::<String>(b"not valid json!", PayloadFormat::Json)
                .unwrap_err()
                .kind,
            CodecErrorKind::Json
        );
        assert_eq!(
            deserialize_payload::<String>(&[0xc1], PayloadFormat::MessagePack)
                .unwrap_err()
                .kind,
            CodecErrorKind::DeserializeFailed
        );
    }

    #[test]
    fn messagepack_payload_must_end_after_its_first_value() {
        let format = PayloadFormat::MessagePack;
        let value = [0xcd, 0x12, 0x34];
        assert_eq!(deserialize_payload::<u16>(&value, format).unwrap(), 0x1234);
        assert_eq!(
            deserialize_payload_segments::<u16>(&[&value[..1], &value[1..], &[]], format).unwrap(),
            0x1234
        );
        for tail in [
            &[0x2a][..],
            &[0xc1],
            &[0xcd],
            &[0xdb, 0xff, 0xff, 0xff, 0xff],
        ] {
            let joined = [value.as_slice(), tail].concat();
            let error = deserialize_payload::<u16>(&joined, format).unwrap_err();
            assert_eq!(error.kind, CodecErrorKind::DeserializeFailed);
            for split in 0..=joined.len() {
                let parts = [&joined[..split], &[], &joined[split..], &[]];
                assert_eq!(
                    deserialize_payload_segments::<u16>(&parts, format).unwrap_err(),
                    error
                );
            }
        }
    }

    #[test]
    fn payload_decoders_share_the_configured_nesting_limit() {
        // MessagePack enforces MAX_DECODE_DEPTH directly; serde_json's matching
        // built-in limit bounds JSON at the same depth.
        let shallow = crate::MAX_DECODE_DEPTH - 1;
        let too_deep = crate::MAX_DECODE_DEPTH;

        let mut msgpack_ok = vec![0x91u8; shallow]; // array(1) * n
        msgpack_ok.push(0x01);
        assert!(
            deserialize_payload::<serde_json::Value>(&msgpack_ok, PayloadFormat::MessagePack)
                .is_ok()
        );
        let mut msgpack_deep = vec![0x91u8; too_deep];
        msgpack_deep.push(0x01);
        assert_eq!(
            deserialize_payload::<serde_json::Value>(&msgpack_deep, PayloadFormat::MessagePack)
                .unwrap_err()
                .kind,
            CodecErrorKind::DeserializeFailed
        );

        let json_ok = format!("{}1{}", "[".repeat(shallow), "]".repeat(shallow));
        assert!(
            deserialize_payload::<serde_json::Value>(json_ok.as_bytes(), PayloadFormat::Json)
                .is_ok()
        );
        let json_deep = format!("{}1{}", "[".repeat(too_deep), "]".repeat(too_deep));
        assert_eq!(
            deserialize_payload::<serde_json::Value>(json_deep.as_bytes(), PayloadFormat::Json)
                .unwrap_err()
                .kind,
            CodecErrorKind::Json
        );
        for (format, bytes, kind) in [
            (
                PayloadFormat::Json,
                json_deep.as_bytes(),
                CodecErrorKind::Json,
            ),
            (
                PayloadFormat::MessagePack,
                msgpack_deep.as_slice(),
                CodecErrorKind::DeserializeFailed,
            ),
        ] {
            let parts = bytes.chunks(3).collect::<Vec<_>>();
            assert_eq!(
                deserialize_payload_segments::<serde_json::Value>(&parts, format)
                    .unwrap_err()
                    .kind,
                kind
            );
        }
    }

    #[test]
    fn segments_can_split_markers_lengths_strings_and_escapes() {
        let value = ("水🚀\n\u{001f}".repeat(72), u64::MAX);
        for (format, bytes) in [
            (PayloadFormat::Json, serde_json::to_vec(&value).unwrap()),
            (
                PayloadFormat::MessagePack,
                rmp_serde::to_vec_named(&value).unwrap(),
            ),
        ] {
            let parts = bytes
                .chunks(1)
                .flat_map(|byte| [&[][..], byte])
                .collect::<Vec<_>>();
            assert_eq!(
                deserialize_payload_segments::<(String, u64)>(&parts, format).unwrap(),
                value
            );
            assert!(
                deserialize_payload_segments::<(String, u64)>(&parts[..parts.len() - 1], format)
                    .is_err()
            );
            assert_eq!(
                deserialize_payload_segments::<Option<String>>(&[&[][..], &[][..]], format)
                    .unwrap(),
                None
            );
        }
    }
}
