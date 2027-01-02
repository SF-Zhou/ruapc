//! Metadata decoding from a borrowed message body.

use std::io::{self, Read};

use crate::{
    CodecError, CodecErrorKind, CodecResult, Metadata, MethodName, MsgMeta, payload::SegmentReader,
};

/// Decodes metadata and returns the start of the payload in `body`.
///
/// The body is `[meta_len: 4B][named-field MessagePack metadata][payload]`.
/// The returned offset is within `body`; the payload bytes are neither copied
/// nor decoded. Storage ownership and the lifetime of any payload view remain
/// with the caller.
///
/// # Errors
///
/// Returns an error for a missing length prefix, empty or out-of-bounds
/// metadata, or invalid MessagePack metadata.
#[inline]
pub fn parse_body(body: &[u8]) -> CodecResult<(MsgMeta, usize)> {
    parse_body_with(body, |name| name.into())
}

/// Decodes a body as in [`parse_body`], resolving the method name before
/// allocating storage for it.
///
/// After decoding succeeds, a nonempty name is borrowed directly from
/// `body` and passed once to `resolve`. Return a shared handle to a matching
/// method, or `name.into()` on a miss. Empty and omitted names skip lookup.
/// The returned metadata owns its name independently of the frame.
///
/// # Errors
///
/// Returns the same framing and metadata errors as [`parse_body`].
#[inline]
pub fn parse_body_with(
    body: &[u8],
    resolve: impl FnOnce(&str) -> MethodName,
) -> CodecResult<(MsgMeta, usize)> {
    let offset = metadata_end(body, body.len())?;
    let meta = Metadata::<&str>::decode_borrowed(&body[4..offset])?;
    Ok((meta.into_owned_with(resolve), offset))
}

/// Parses the metadata prefix across ordered segments. Only metadata that
/// crosses segment boundaries needs temporary contiguous storage.
pub fn parse_body_segments_with(
    segments: &[impl AsRef<[u8]>],
    resolve: impl FnOnce(&str) -> MethodName,
) -> CodecResult<(MsgMeta, usize)> {
    let len = segments.iter().try_fold(0usize, |total, part| {
        total
            .checked_add(part.as_ref().len())
            .ok_or(CodecErrorKind::InvalidArgument)
    })?;
    let mut reader = SegmentReader::new(segments);
    let mut prefix = [0; 4];
    let count = prefix.len().min(len);
    let read_error =
        |e: io::Error| CodecError::new(CodecErrorKind::DeserializeFailed, e.to_string());
    reader
        .read_exact(&mut prefix[..count])
        .map_err(read_error)?;
    let offset = metadata_end(&prefix[..count], len)?;
    let meta_len = offset - prefix.len();
    let available = reader.chunk();
    let mut temporary;
    let bytes = if available.len() >= meta_len {
        &available[..meta_len]
    } else {
        temporary = vec![0; meta_len];
        reader.read_exact(&mut temporary).map_err(read_error)?;
        &temporary
    };
    let meta = Metadata::<&str>::decode_borrowed(bytes)?;
    Ok((meta.into_owned_with(resolve), offset))
}

#[inline]
fn metadata_end(prefix: &[u8], len: usize) -> CodecResult<usize> {
    const S: usize = std::mem::size_of::<u32>();
    let meta_len = if let Some(bytes) = prefix.get(..S).and_then(|bytes| bytes.try_into().ok()) {
        u32::from_be_bytes(bytes) as usize
    } else {
        return Err(CodecError::new(
            CodecErrorKind::DeserializeFailed,
            format!("invalid msg length: {len}"),
        ));
    };

    if meta_len == 0 {
        return Err(CodecError::new(
            CodecErrorKind::DeserializeFailed,
            format!("invalid meta length: {meta_len}"),
        ));
    }

    if meta_len > len - S {
        return Err(CodecError::new(
            CodecErrorKind::DeserializeFailed,
            format!("invalid meta length: {meta_len}, msg length: {len}"),
        ));
    }

    Ok(S + meta_len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PayloadFormat, ReplyKind, SendMsg, deserialize_payload};
    use bytes::Bytes;
    use bytes::BytesMut;
    use ruapc_bufpool::BufferPoolBuilder;
    use serde::Serialize;

    /// Serialize `meta` + `payload` into a `BytesMut` and return the bytes.
    fn serialize_to_bytes<P: serde::Serialize>(meta: &MsgMeta, payload: &P) -> BytesMut {
        let mut buf = BytesMut::new();
        meta.serialize_to(payload, &mut buf).unwrap();
        buf
    }

    #[test]
    fn request_and_response_markers_are_distinct() {
        let meta = MsgMeta::default();
        assert!(!meta.is_req());
        assert!(!meta.is_rsp());

        let request = MsgMeta::request("Svc/m".into(), 42, PayloadFormat::Json);
        assert!(request.is_req());
        assert!(!request.is_rsp());

        let response = request.response_to(ReplyKind::Application);
        assert!(!response.is_req());
        assert!(response.is_rsp());
    }

    #[test]
    fn test_meta_roundtrip_with_read_regions_and_write_len() {
        let region = ruapc_bufpool::RemoteBufferInfo {
            key: ruapc_bufpool::MemoryKey {
                lkey: 0x1122_3344,
                rkey: 0x5566_7788,
            },
            addr: 0xdead_beef_cafe_f00d,
            len: 1 << 40,
        };
        let mut meta = MsgMeta::request(
            "MemoryService/read_into_target".into(),
            u64::MAX - 1,
            PayloadFormat::MessagePack,
        )
        .with_timeout_ms(1500);
        meta.set_parent_msgid(0);
        meta.read_regions = [region, region].into();
        meta.write_len = 1 << 41;
        for kind in [ReplyKind::Application, ReplyKind::FrameworkError] {
            assert_eq!(
                meta.response_to(kind),
                MsgMeta::response(meta.msgid, PayloadFormat::MessagePack, kind)
            );
        }
        let buf = serialize_to_bytes(&meta, &serde_json::json!({"x": 1}));
        let (decoded, offset) = parse_body(&buf).unwrap();
        assert_eq!(decoded, meta);
        let registered = MethodName::from(meta.method.as_str());
        let resolved = parse_body_with(&buf, |name| {
            assert!(buf.as_ptr_range().contains(&name.as_ptr()));
            assert_eq!(name, registered.as_str());
            registered.clone()
        })
        .unwrap();
        drop(buf);
        assert!(MethodName::ptr_eq(&resolved.0.method, &registered));
        assert_eq!(resolved, (decoded, offset));
    }

    #[test]
    fn resolving_a_method_can_reuse_a_literal_or_own_an_unknown_name() {
        let registered = crate::__method_name!("回声服务/调用");
        for name in ["回声服务/调用", "OtherService/method"] {
            let meta = MsgMeta::request(name.into(), 42, PayloadFormat::MessagePack);
            let buf = serialize_to_bytes(&meta, &());
            let (decoded, _) = parse_body_with(&buf, |name| {
                if name == registered.as_str() {
                    registered.clone()
                } else {
                    name.into()
                }
            })
            .unwrap();
            drop(buf);
            assert_eq!(decoded, meta);
            assert_eq!(
                MethodName::ptr_eq(&decoded.method, &registered),
                name == registered.as_str()
            );
        }
    }

    #[test]
    fn resolver_skips_empty_names_and_invalid_metadata() {
        let parse = |body: &[u8]| parse_body_with(body, |_| panic!("unexpected lookup"));
        for body in [
            &b"\0\0\0\x08\x81\xa5msgid\x00"[..],
            b"\0\0\0\x10\x82\xa5msgid\x00\xa6method\xa0",
        ] {
            assert_eq!(parse(body).unwrap(), (MsgMeta::default(), body.len()));
        }
        for body in [
            &b"\0\0\0\x11\x82\xa5msgid\x00\xa6method\xa1\xff"[..], // Invalid UTF-8.
            b"\0\0\0\x11\x83\xa5msgid\x00\xa6method\xa1x",         // Missing third field.
            b"\0\0\0\x0a\x81\xa6method\xa1x",                      // Missing msgid.
        ] {
            assert_eq!(
                parse(body).unwrap_err().kind,
                parse_body(body).unwrap_err().kind
            );
        }
    }

    #[test]
    fn test_meta_decode_rejects_garbage() {
        // Empty and truncated inputs are not valid MessagePack maps.
        assert!(MsgMeta::decode(&[]).is_err());
        // 0xc1 is reserved ("never used") in MessagePack.
        assert!(MsgMeta::decode(&[0xc1]).is_err());
        // A msgpack array is not a named struct map.
        assert!(MsgMeta::decode(&[0x93, 0x01, 0x02, 0x03]).is_err());
    }

    #[test]
    fn minimal_requests_use_the_same_named_fields_for_both_payload_formats() {
        #[derive(Serialize)]
        struct MinimalRequest {
            method: &'static str,
            flags: u8,
            msgid: u64,
        }

        for (format, flags) in [(PayloadFormat::Json, 1), (PayloadFormat::MessagePack, 5)] {
            let encoded = rmp_serde::to_vec_named(&MinimalRequest {
                method: "Svc/m",
                flags,
                msgid: 1,
            })
            .unwrap();
            let meta = MsgMeta::request("Svc/m".into(), 1, format);
            assert_eq!(MsgMeta::decode(&encoded).unwrap(), meta);
            let mut bytes = Vec::new();
            meta.encode_to(&mut bytes).unwrap();
            assert_eq!(bytes, encoded);
        }
    }

    #[test]
    fn malformed_callback_parents_fail_owned_and_borrowed_decoding() {
        let valid = b"\xacruapc-parent\xc4\x08\0\0\0\0\0\0\0\x01";
        let duplicate = [b"\x82".as_slice(), valid, valid].concat();
        for map in [
            b"\x81\xacruapc-parent\xc4\x07\0\0\0\0\0\0\x01".as_slice(),
            b"\x81\xacruapc-parent\xc4\x09\0\0\0\0\0\0\0\0\x01",
            b"\x81\xacruapc-parent\xa8abcdefgh",
            b"\x81\xacruapc-parent\x01",
            b"\x81\xacruapc-parent\xc0",
            b"\x81\xabruapc-other\xc4\x00",
            &duplicate,
        ] {
            let bytes = [
                b"\x83\xa5flags\x05\xa5msgid\x01\xa8metadata".as_slice(),
                map,
            ]
            .concat();
            assert_eq!(
                MsgMeta::decode(&bytes).unwrap_err().kind,
                CodecErrorKind::DeserializeFailed
            );
            assert_eq!(
                Metadata::<&str>::decode_borrowed(&bytes).unwrap_err().kind,
                CodecErrorKind::DeserializeFailed
            );
        }
    }

    #[test]
    fn test_minimal_response_meta_roundtrip() {
        let meta = MsgMeta::response(42, PayloadFormat::Json, ReplyKind::Application);
        let buf = serialize_to_bytes(&meta, &serde_json::json!({"ok": true}));
        let (decoded, _) = parse_body(&buf).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn test_serialize_parse_json_roundtrip() {
        let meta = MsgMeta::request("TestService/hello".into(), 42, PayloadFormat::Json);
        let payload_value = serde_json::json!({"key": "value", "num": 123});

        let buf = serialize_to_bytes(&meta, &payload_value);

        let (meta, offset) = parse_body(&buf).unwrap();
        assert_eq!(meta.method, "TestService/hello");
        assert_eq!(meta.msgid, 42);
        assert!(meta.is_req());
        assert_eq!(meta.payload_format(), PayloadFormat::Json);

        let recovered: serde_json::Value =
            deserialize_payload(&buf[offset..], meta.payload_format()).unwrap();
        assert_eq!(recovered, payload_value);
    }

    #[test]
    fn test_serialize_parse_msgpack_roundtrip() {
        let meta = MsgMeta::request("TestService/hello".into(), 42, PayloadFormat::MessagePack);
        let payload_str = "hello msgpack";

        let buf = serialize_to_bytes(&meta, &payload_str);

        let (meta, offset) = parse_body(&buf).unwrap();
        assert_eq!(meta.method, "TestService/hello");
        assert_eq!(meta.payload_format(), PayloadFormat::MessagePack);

        let recovered: String = deserialize_payload(&buf[offset..], meta.payload_format()).unwrap();
        assert_eq!(recovered, payload_str);
    }

    #[test]
    fn test_parse_too_short_returns_error() {
        for len in 0..4 {
            let truncated = Bytes::from(vec![0; len]);
            assert!(parse_body(&truncated).is_err(), "length {len}");
        }
    }

    #[test]
    fn test_parse_zero_meta_len_returns_error() {
        // 4 bytes of zeros => meta_len == 0, which is invalid.
        let buf = Bytes::from_static(&[0u8, 0, 0, 0]);
        assert!(parse_body(&buf).is_err());
    }

    #[test]
    fn test_parse_meta_len_exceeds_payload_returns_error() {
        // meta_len says 100, but total is only 8 bytes.
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&100u32.to_be_bytes()); // meta_len = 100
        buf.extend_from_slice(b"short");
        assert!(parse_body(&buf).is_err());
    }

    #[test]
    fn parsing_leaves_raw_payload_bytes_untouched() {
        let meta = MsgMeta::request("Svc/method".into(), 7, PayloadFormat::Json);
        let metadata = rmp_serde::to_vec_named(&meta).unwrap();
        let mut body = u32::try_from(metadata.len())
            .unwrap()
            .to_be_bytes()
            .to_vec();
        body.extend_from_slice(&metadata);
        body.extend_from_slice(b"data");
        let original = body.clone();
        let (decoded, offset) = parse_body(&body).unwrap();
        assert_eq!(decoded, meta);
        assert_eq!(offset, 4 + metadata.len());
        assert_eq!(&body[offset..], b"data");
        assert_eq!(body, original);
    }

    #[test]
    fn msgid_is_required_even_when_zero() {
        for missing in [
            b"\x80".as_slice(),
            b"\x82\xa6method\xa3S/m\xa5flags\x05",
            b"\x81\xa5flags\x02",
        ] {
            assert_eq!(
                MsgMeta::decode(missing).unwrap_err().kind,
                CodecErrorKind::DeserializeFailed
            );
            assert_eq!(
                Metadata::<&str>::decode_borrowed(missing).unwrap_err().kind,
                CodecErrorKind::DeserializeFailed
            );
        }
        let zero = b"\x81\xa5msgid\x00";
        assert_eq!(MsgMeta::decode(zero).unwrap(), MsgMeta::default());
        assert_eq!(
            Metadata::<&str>::decode_borrowed(zero).unwrap(),
            Metadata::default()
        );
    }

    #[test]
    fn test_bytesmut_sendmsg_prepare_clears_without_reallocating() {
        let mut buf = BytesMut::from(&b"existing"[..]);
        let pointer = buf.as_ptr();
        let capacity = buf.capacity();
        buf.prepare().unwrap();
        assert!(buf.is_empty());
        assert_eq!(buf.as_ptr(), pointer);
        assert_eq!(buf.capacity(), capacity);
    }

    #[test]
    fn test_bytesmut_writer_write_and_flush() {
        use std::io::Write as _;
        let mut bm = BytesMut::new();
        {
            let mut w = bm.writer();
            // `write()` calls `write_all()` internally.
            assert_eq!(w.write(b"hello").unwrap(), 5);
            // `flush()` is a no-op but must be reachable.
            w.flush().unwrap();
        }
        assert_eq!(&bm[..], b"hello");
    }

    #[test]
    fn test_buffer_sendmsg_serialize() {
        let pool = BufferPoolBuilder::new(Vec::new()).build();
        let mut buf = pool.allocate(1024 * 1024).unwrap();

        let meta = MsgMeta::request("SomeService/rpc".into(), 42, PayloadFormat::Json);
        // serialize_to exercises Buffer::prepare, Buffer::writer, and Buffer::finish.
        meta.serialize_to(&serde_json::json!({"x": 1}), &mut buf)
            .unwrap();
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_buffer_sendmsg_writer_write_and_flush() {
        use std::io::Write as _;
        let pool = BufferPoolBuilder::new(Vec::new()).build();
        let mut buf = pool.allocate(1024 * 1024).unwrap();
        buf.set_len(0);
        {
            let mut w = buf.writer();
            // Explicitly call `write()` (not `write_all()`).
            assert_eq!(w.write(b"test").unwrap(), 4);
            // Explicitly call `flush()` (no-op but must be reachable).
            w.flush().unwrap();
        }
        assert_eq!(buf.len(), 4);
    }

    fn assert_finish_rejects_invalid_offsets<
        M: SendMsg<Error = CodecError> + std::ops::Deref<Target = [u8]>,
    >(
        storage: &mut M,
    ) {
        let original = storage.to_vec();
        for (meta_offset, payload_offset) in [
            (0, 3),
            (0, 4),
            (4, 8),
            (12, 16),
            (8, 4),
            (13, 16),
            (0, 17),
            (20, 24),
            (usize::MAX - 3, usize::MAX),
            (usize::MAX, usize::MAX),
        ] {
            assert_eq!(
                storage
                    .finish(meta_offset, payload_offset)
                    .unwrap_err()
                    .kind,
                CodecErrorKind::InvalidArgument,
                "offsets ({meta_offset}, {payload_offset})"
            );
            assert_eq!(&**storage, original.as_slice());
        }

        storage.finish(4, 12).unwrap();
        assert_eq!(&storage[..4], &original[..4]);
        assert_eq!(&storage[4..8], &4u32.to_be_bytes());
        assert_eq!(&storage[8..], &original[8..]);
    }

    #[test]
    fn public_finish_validates_offsets_without_mutating_invalid_frames() {
        let mut bytes = BytesMut::from(&[42; 16][..]);
        assert_finish_rejects_invalid_offsets(&mut bytes);

        let pool = BufferPoolBuilder::new(Vec::new()).build();
        let mut buffer = pool.allocate(16).unwrap();
        buffer.set_len(0);
        buffer.extend_from_slice(&[42; 16]).unwrap();
        assert_finish_rejects_invalid_offsets(&mut buffer);
    }

    #[test]
    fn metadata_decode_rejects_nesting_beyond_the_shared_limit() {
        // Unknown fields are ignored but still walked, so a deeply nested value
        // must hit the shared decode limit instead of recursing without bound.
        let mut metadata = b"\x83\xa5flags\x02\xa5msgid\x00\xa1x".to_vec();
        metadata.extend_from_slice(&[0x91u8; crate::MAX_DECODE_DEPTH + 8]); // array(1) * n
        metadata.push(0x01);
        let mut body = u32::try_from(metadata.len())
            .unwrap()
            .to_be_bytes()
            .to_vec();
        body.extend_from_slice(&metadata);
        assert_eq!(
            parse_body(&body).unwrap_err().kind,
            CodecErrorKind::DeserializeFailed
        );
    }
}
