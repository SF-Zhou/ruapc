use std::io::Write;

use bytes::{Buf, Bytes, BytesMut};
use ruapc_wire::{CodecResult, EncodePayload, EncodedPayload, EncodedSegments, PayloadFormat};
use serde::Deserialize;

use crate::{MsgMeta, Result};

#[cfg(feature = "rdma")]
use crate::Buffer;

/// Encoded request or response bytes.
#[derive(Debug)]
pub struct Payload(Storage);

#[derive(Debug)]
enum Storage {
    /// A view into a received frame, a pool buffer or ordinary owned bytes.
    Contiguous(Bytes),
    /// At least two nonempty pieces in wire order.
    Segmented(Box<SegmentedPayload>),
}

impl Default for Payload {
    fn default() -> Self {
        Self::empty()
    }
}

/// Storage for a segmented RPC payload. Use [`Payload::from_segments`] to
/// construct one. Borrow its slices with [`Payload::segments`].
#[derive(Debug)]
struct SegmentedPayload {
    parts: std::vec::IntoIter<Bytes>,
    len: usize,
}

impl Payload {
    /// Creates an empty payload.
    pub const fn empty() -> Self {
        Self(Storage::Contiguous(Bytes::new()))
    }

    /// Takes ownership of the segments in wire order. A single nonempty
    /// segment keeps its original allocation and contiguous representation.
    ///
    /// # Panics
    ///
    /// Panics if the combined length exceeds `usize::MAX`.
    pub fn from_segments(mut parts: Vec<Bytes>) -> Self {
        parts.retain(|part| !part.is_empty());
        match parts.len() {
            0 => Self::empty(),
            1 => Self::from(parts.pop().unwrap()),
            _ => {
                let len = parts
                    .iter()
                    .try_fold(0usize, |len, part| len.checked_add(part.len()))
                    .expect("payload length exceeds usize::MAX");
                Self(Storage::Segmented(Box::new(SegmentedPayload {
                    parts: parts.into_iter(),
                    len,
                })))
            }
        }
    }

    /// Bind an admitted receive reservation to its completed blocks. Each block
    /// returns its own charge after its last byte view drops.
    #[cfg(any(feature = "rdma", target_os = "linux"))]
    pub(crate) fn from_reserved_segments<B: AsRef<[u8]> + Send + 'static>(
        blocks: Vec<B>,
        mut reservation: tokio::sync::OwnedSemaphorePermit,
        charge: impl Fn(&B) -> usize,
    ) -> Self {
        struct Segment<B> {
            bytes: B,
            _permit: tokio::sync::OwnedSemaphorePermit,
        }
        impl<B: AsRef<[u8]>> AsRef<[u8]> for Segment<B> {
            fn as_ref(&self) -> &[u8] {
                self.bytes.as_ref()
            }
        }

        let mut blocks = blocks.into_iter();
        if blocks.len() == 1 {
            let block = blocks.next().unwrap();
            debug_assert_eq!(reservation.num_permits(), charge(&block));
            return Self::from(Bytes::from_owner(Segment {
                bytes: block,
                _permit: reservation,
            }));
        }
        let parts = blocks
            .map(|block| {
                let permit = reservation
                    .split(charge(&block))
                    .expect("whole-body reservation covers every block");
                Bytes::from_owner(Segment {
                    bytes: block,
                    _permit: permit,
                })
            })
            .collect();
        debug_assert_eq!(reservation.num_permits(), 0);
        Self::from_segments(parts)
    }

    /// Returns the length of the payload in bytes.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use ruapc::Payload;
    /// # use bytes::Bytes;
    /// let payload = Payload::from(Bytes::from("hello"));
    /// assert_eq!(payload.len(), 5);
    /// ```
    #[inline]
    pub fn len(&self) -> usize {
        match &self.0 {
            Storage::Contiguous(bytes) => bytes.len(),
            Storage::Segmented(body) => body.len,
        }
    }

    /// Checks if the payload is empty.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use ruapc::Payload;
    /// let payload = Payload::default();
    /// assert!(payload.is_empty());
    /// ```
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Borrows the payload as a single slice when its storage is contiguous.
    #[inline]
    pub fn contiguous(&self) -> Option<&[u8]> {
        match &self.0 {
            Storage::Contiguous(bytes) => Some(bytes),
            Storage::Segmented(_) => None,
        }
    }

    /// Iterates over the payload's byte slices in wire order without copying.
    pub fn segments(&self) -> impl Iterator<Item = &[u8]> {
        let parts = match &self.0 {
            Storage::Contiguous(bytes) if bytes.is_empty() => &[][..],
            Storage::Contiguous(bytes) => std::slice::from_ref(bytes),
            Storage::Segmented(body) => body.parts.as_slice(),
        };
        parts.iter().map(Bytes::as_ref)
    }

    /// Transfers each nonempty segment into owned bytes without copying.
    pub fn into_segments(self) -> Vec<Bytes> {
        match self.0 {
            Storage::Contiguous(bytes) if bytes.is_empty() => Vec::new(),
            Storage::Contiguous(bytes) => vec![bytes],
            Storage::Segmented(body) => body.parts.collect(),
        }
    }

    /// Consumes the payload and returns contiguous bytes. A shared slice
    /// keeps its backing storage, including any pool buffer, until the last
    /// view drops. Segmented input allocates its logical length and copies
    /// each segment once.
    pub fn into_bytes(self) -> Bytes {
        match self.0 {
            Storage::Contiguous(bytes) => bytes,
            Storage::Segmented(body) => {
                let mut joined = BytesMut::with_capacity(body.len);
                for part in body.parts {
                    joined.extend_from_slice(&part);
                }
                joined.freeze()
            }
        }
    }

    /// Skips `offset` bytes.
    ///
    /// # Panics
    ///
    /// Panics if `offset` exceeds [`Self::len`].
    #[inline]
    pub fn advance(&mut self, offset: usize) {
        match &mut self.0 {
            // Advancing to the end must keep the owner. A zero-byte view
            // can still hold a queued frame's recovery permit.
            Storage::Contiguous(bytes) => bytes.advance(offset),
            Storage::Segmented(body) => {
                assert!(offset <= body.len, "offset exceeds payload length");
                if offset == 0 {
                    return;
                }
                body.len -= offset;
                let mut remaining = offset;
                while remaining != 0 {
                    let part = &mut body.parts.as_mut_slice()[0];
                    if remaining < part.len() {
                        part.advance(remaining);
                        break;
                    }
                    remaining -= part.len();
                    body.parts.next();
                }
                if body.parts.len() < 2 {
                    *self = Self::from(body.parts.next().unwrap_or_default());
                }
            }
        }
    }

    /// Decodes JSON or MessagePack according to [`MsgMeta::payload_format`].
    /// An empty payload decodes as JSON `null` in either format.
    ///
    /// # Errors
    ///
    /// Returns an error if deserialization fails.
    pub fn deserialize<P: for<'c> Deserialize<'c>>(&self, meta: &MsgMeta) -> Result<P> {
        match &self.0 {
            Storage::Contiguous(bytes) => {
                ruapc_wire::deserialize_payload(bytes, meta.payload_format())
            }
            Storage::Segmented(body) => ruapc_wire::deserialize_payload_segments(
                body.parts.as_slice(),
                meta.payload_format(),
            ),
        }
        .map_err(Into::into)
    }

    pub(super) fn parse_meta(
        &self,
        resolve: impl FnOnce(&str) -> crate::MethodName,
    ) -> Result<(MsgMeta, usize)> {
        match &self.0 {
            Storage::Contiguous(bytes) => ruapc_wire::parse_body_with(bytes, resolve),
            Storage::Segmented(body) => {
                ruapc_wire::parse_body_segments_with(body.parts.as_slice(), resolve)
            }
        }
        .map_err(Into::into)
    }
}

impl EncodePayload for &Payload {
    fn encode_payload(self, format: PayloadFormat, writer: impl Write) -> CodecResult<()> {
        match &self.0 {
            Storage::Contiguous(bytes) => EncodedPayload(bytes).encode_payload(format, writer),
            Storage::Segmented(body) => {
                EncodedSegments(body.parts.as_slice()).encode_payload(format, writer)
            }
        }
    }
}

impl From<Bytes> for Payload {
    #[inline]
    fn from(value: Bytes) -> Self {
        Self(Storage::Contiguous(value))
    }
}

impl From<BytesMut> for Payload {
    #[inline]
    fn from(value: BytesMut) -> Self {
        Self::from(value.freeze())
    }
}

impl From<Payload> for Bytes {
    #[inline]
    fn from(value: Payload) -> Self {
        value.into_bytes()
    }
}

#[cfg(feature = "rdma")]
impl From<Buffer> for Payload {
    #[inline]
    fn from(value: Buffer) -> Self {
        Self::from(Bytes::from_owner(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn json_meta() -> MsgMeta {
        MsgMeta::default()
    }

    fn msgpack_meta() -> MsgMeta {
        MsgMeta::request(Default::default(), 0, PayloadFormat::MessagePack)
    }

    #[test]
    fn advancing_contiguous_payloads_preserves_the_owner_even_for_empty_views() {
        for len in [0, 1, 31, 32, 33, 64, 4096] {
            let backing = std::sync::Arc::<[u8]>::from(vec![7u8; len + 16]);
            let mut payload = Payload::from(Bytes::from_owner(backing.clone()));
            payload.advance(16);
            assert_eq!(payload.len(), len);
            if len != 0 {
                assert_eq!(
                    payload.contiguous().unwrap().as_ptr(),
                    backing[16..].as_ptr()
                );
                payload.advance(len);
            }
            let bytes = payload.into_bytes();
            assert!(bytes.is_empty());
            assert_eq!(std::sync::Arc::strong_count(&backing), 2);
            drop(bytes);
            assert_eq!(std::sync::Arc::strong_count(&backing), 1);
        }
    }

    #[test]
    fn test_empty_payload_properties() {
        let p = Payload::default();
        assert!(p.is_empty());
        assert_eq!(p.len(), 0);
        assert_eq!(p.contiguous().unwrap(), b"");
    }

    #[test]
    fn test_normal_payload_from_bytes() {
        let p = Payload::from(Bytes::from_static(b"hello"));
        assert!(!p.is_empty());
        assert_eq!(p.len(), 5);
        assert_eq!(p.contiguous().unwrap(), b"hello");
    }

    #[test]
    fn test_normal_payload_from_bytes_mut() {
        let mut bm = BytesMut::new();
        bm.extend_from_slice(b"world");
        let p = Payload::from(bm);
        assert_eq!(p.len(), 5);
        assert_eq!(p.contiguous().unwrap(), b"world");
    }

    #[test]
    fn test_payload_into_bytes_empty() {
        let p = Payload::empty();
        let b: Bytes = p.into();
        assert!(b.is_empty());
    }

    #[test]
    fn test_payload_into_bytes_normal() {
        let p = Payload::from(Bytes::from_static(b"data"));
        let b: Bytes = p.into();
        assert_eq!(&b[..], b"data");
    }

    #[test]
    fn test_advance_normal() {
        let mut p = Payload::from(Bytes::from_static(b"abcdef"));
        p.advance(3);
        assert_eq!(p.contiguous().unwrap(), b"def");
        assert_eq!(p.len(), 3);
    }

    #[test]
    fn test_advance_empty_is_noop() {
        let mut p = Payload::empty();
        p.advance(0); // should not panic
        assert!(p.is_empty());
    }

    #[test]
    fn advancing_past_the_end_preserves_the_payload() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        fn check(mut payload: Payload) {
            let len = payload.len();
            let original = payload.segments().flatten().copied().collect::<Vec<_>>();
            assert!(catch_unwind(AssertUnwindSafe(|| payload.advance(len + 1))).is_err());
            assert_eq!(payload.len(), len);
            assert!(payload.segments().flatten().copied().eq(original));
        }

        check(Payload::empty());
        check(Payload::from(Bytes::from_static(b"abc")));
        check(Payload::from_segments(vec![
            Bytes::from_static(b"a"),
            Bytes::from_static(b"bc"),
        ]));
        #[cfg(feature = "rdma")]
        {
            let pool = ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build();
            let mut buffer = pool.allocate(4).unwrap();
            buffer.set_len(4);
            buffer.copy_from_slice(b"xabc");
            let mut payload = Payload::from(buffer);
            payload.advance(1);
            check(payload);
        }
    }

    #[test]
    fn test_deserialize_empty_payload_as_null() {
        // Empty payload is treated as JSON null (→ Option<String>::None etc.)
        let p = Payload::empty();
        let v: Option<String> = p.deserialize(&json_meta()).unwrap();
        assert!(v.is_none());
    }

    #[test]
    fn test_deserialize_json() {
        let data = serde_json::to_vec(&"hello json").unwrap();
        let p = Payload::from(Bytes::from(data));
        let s: String = p.deserialize(&json_meta()).unwrap();
        assert_eq!(s, "hello json");
    }

    #[test]
    fn test_deserialize_msgpack() {
        let data = rmp_serde::to_vec_named(&42u64).unwrap();
        let p = Payload::from(Bytes::from(data));
        let n: u64 = p.deserialize(&msgpack_meta()).unwrap();
        assert_eq!(n, 42);
    }

    #[test]
    fn test_deserialize_invalid_json_returns_error() {
        let p = Payload::from(Bytes::from_static(b"not valid json!"));
        let result: Result<String> = p.deserialize(&json_meta());
        assert!(result.is_err());
    }

    #[test]
    fn consuming_contiguous_bytes_preserves_the_allocation() {
        let p = Payload::from(Bytes::from_static(b"deref"));
        let ptr = p.contiguous().unwrap().as_ptr();
        assert_eq!(p.into_bytes().as_ptr(), ptr);
    }

    #[cfg(feature = "rdma")]
    #[test]
    fn advanced_pool_payload_keeps_the_buffer_until_the_last_view_drops() {
        let pool = ruapc_bufpool::BufferPoolBuilder::new(Vec::new()).build();
        let owner = std::sync::Arc::downgrade(&pool);
        let mut buffer = pool.allocate(6).unwrap();
        buffer.set_len(6);
        buffer.copy_from_slice(b"abcdef");
        let suffix = buffer[3..].as_ptr();
        drop(pool);

        let mut payload = Payload::from(buffer);
        payload.advance(1);
        payload.advance(2);
        let bytes = payload.into_bytes();
        assert_eq!(bytes.as_ptr(), suffix);
        assert_eq!(bytes.as_ref(), b"def");
        let tail = bytes.slice(1..);
        drop(bytes);
        assert!(owner.upgrade().is_some());
        assert_eq!(tail.as_ref(), b"ef");
        drop(tail);
        assert!(owner.upgrade().is_none());
    }

    #[test]
    fn segmented_decode_and_relay_keep_the_original_storage() {
        for meta in [json_meta(), msgpack_meta()] {
            let value = Ok::<String, String>("river 水 🚀".into());
            let mut encoded = Vec::new();
            value
                .encode_payload(meta.payload_format(), &mut encoded)
                .unwrap();
            let parts = encoded
                .chunks(2)
                .map(Bytes::copy_from_slice)
                .collect::<Vec<_>>();
            let first = parts[0].as_ptr();
            let payload = Payload::from_segments(parts);
            assert_eq!(
                payload
                    .deserialize::<std::result::Result<String, String>>(&meta)
                    .unwrap(),
                value
            );
            let mut relayed = Vec::new();
            (&payload)
                .encode_payload(meta.payload_format(), &mut relayed)
                .unwrap();
            assert_eq!(relayed, encoded);
            assert!(payload.contiguous().is_none());
            assert_eq!(payload.segments().next().unwrap().as_ptr(), first);
            assert_eq!(payload.into_segments()[0].as_ptr(), first);
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn four_gibibytes_of_segments_forward_without_narrowing_or_coalescing() {
        #[derive(Default)]
        struct Count(u64);

        impl Write for Count {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 += bytes.len() as u64;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let part = Bytes::from(vec![0; ruapc_wire::BODY_CHUNK_SIZE]);
        let mut body = Payload::from_segments(vec![part.clone(); 1024]);
        let mut count = Count::default();
        (&body)
            .encode_payload(PayloadFormat::MessagePack, &mut count)
            .unwrap();
        assert_eq!(count.0, 1_u64 << 32);
        assert_eq!(body.len() as u64, count.0);
        assert!(body.contiguous().is_none());
        body.advance(body.len() - 1);
        assert_eq!(
            body.contiguous().unwrap().as_ptr(),
            part[part.len() - 1..].as_ptr()
        );
    }

    #[test]
    fn advancing_segments_joins_only_on_explicit_conversion() {
        let mut payload = Payload::from_segments(vec![
            Bytes::from_static(b"abc"),
            Bytes::new(),
            Bytes::from_static(b"de"),
            Bytes::from_static(b"fgh"),
        ]);
        assert!(payload.contiguous().is_none());
        payload.advance(4);
        assert_eq!(payload.len(), 4);
        assert!(payload.contiguous().is_none());
        assert_eq!(
            payload.segments().collect::<Vec<_>>(),
            [b"e".as_slice(), b"fgh"]
        );
        payload.advance(1);
        assert!(payload.contiguous().is_some());
        assert_eq!(payload.contiguous().unwrap(), b"fgh");
        payload.advance(3);
        assert!(payload.is_empty());
    }

    #[test]
    fn consuming_a_segmented_payload_collects_its_remaining_bytes() {
        let mut payload =
            Payload::from_segments(vec![Bytes::from_static(b"abc"), Bytes::from_static(b"def")]);
        payload.advance(2);
        assert!(payload.contiguous().is_none());
        assert_eq!(payload.into_bytes(), b"cdef"[..]);
    }

    #[test]
    fn parsing_segmented_messages_leaves_payload_segments_in_place() {
        let mut body = BytesMut::new();
        let meta = MsgMeta::request("Example/method".into(), 7, PayloadFormat::MessagePack);
        meta.serialize_to(&"payload", &mut body).unwrap();
        let last = Bytes::copy_from_slice(&body[body.len() - 3..]);
        let mut parts = body[..body.len() - 3]
            .chunks(1)
            .map(Bytes::copy_from_slice)
            .collect::<Vec<_>>();
        parts.push(last.clone());
        let msg = crate::Message::parse(Payload::from_segments(parts)).unwrap();
        assert_eq!(msg.meta, meta);
        assert_eq!(
            msg.payload.deserialize::<String>(&msg.meta).unwrap(),
            "payload"
        );
        assert!(msg.payload.contiguous().is_none());
        assert_eq!(
            msg.payload.segments().last().unwrap().as_ptr(),
            last.as_ptr()
        );
    }
}
