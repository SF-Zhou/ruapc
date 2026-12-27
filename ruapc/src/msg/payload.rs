use std::io::Write;

use bytes::{Buf, Bytes, BytesMut};
use ruapc_wire::{CodecResult, EncodePayload, EncodedPayload, EncodedSegments, PayloadFormat};
use serde::Deserialize;

use crate::{MsgMeta, Result};

#[cfg(feature = "rdma")]
use crate::Buffer;

/// Encoded request or response bytes.
#[derive(Debug, Default)]
pub struct Payload(Storage);

#[derive(Debug, Default)]
enum Storage {
    /// Empty payload (no data).
    #[default]
    Empty,
    /// Short owned bytes stored directly in the payload.
    Inline(InlinePayload),
    /// A shared byte slice.
    Shared(Bytes),
    /// A buffer and the byte offset where the payload starts.
    #[cfg(feature = "rdma")]
    Registered { buffer: Buffer, start: usize },
    /// Disjoint owned pieces of one encoded payload.
    Segmented(Box<SegmentedPayload>),
}

/// Short owned bytes whose storage fits within the other payload variants.
#[derive(Debug)]
struct InlinePayload {
    bytes: [u8; 32],
    len: u8,
}

impl InlinePayload {
    fn as_slice(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }
}

/// Storage for a segmented RPC payload. Use [`Payload::from_segments`] to
/// construct one. Borrow its slices with [`Payload::segments`].
#[derive(Debug)]
struct SegmentedPayload {
    parts: std::vec::IntoIter<Bytes>,
    len: usize,
}

enum View<'a> {
    Contiguous(&'a [u8]),
    Segmented(&'a [Bytes]),
}

impl Payload {
    /// Creates an empty payload.
    pub const fn empty() -> Self {
        Self(Storage::Empty)
    }

    /// Move the body of a complete IPC frame out of its receive batch. Keeping
    /// short values inline lets the reader reclaim storage as soon as it drains.
    #[cfg(target_os = "linux")]
    pub(crate) fn take_frame(buf: &mut BytesMut, body: std::ops::Range<usize>) -> Self {
        let len = body.len();
        if len > 32 {
            buf.advance(body.start);
            return Self::from(buf.split_to(len).freeze());
        }
        if len == 0 {
            buf.advance(body.end);
            return Self::empty();
        }
        let mut bytes = [0; 32];
        bytes[..len].copy_from_slice(&buf[body.clone()]);
        buf.advance(body.end);
        Self(Storage::Inline(InlinePayload {
            bytes,
            len: len as u8,
        }))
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
            Storage::Empty => 0,
            Storage::Inline(p) => usize::from(p.len),
            Storage::Shared(bytes) => bytes.len(),
            #[cfg(feature = "rdma")]
            Storage::Registered { buffer, start } => buffer.len() - start,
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

    fn view(&self) -> View<'_> {
        match &self.0 {
            Storage::Empty => View::Contiguous(&[]),
            Storage::Inline(p) => View::Contiguous(p.as_slice()),
            Storage::Shared(bytes) => View::Contiguous(bytes),
            #[cfg(feature = "rdma")]
            Storage::Registered { buffer, start } => View::Contiguous(&buffer[*start..]),
            Storage::Segmented(body) => View::Segmented(body.parts.as_slice()),
        }
    }

    /// Borrows the payload as a single slice when its storage is contiguous.
    #[inline]
    pub fn contiguous(&self) -> Option<&[u8]> {
        match self.view() {
            View::Contiguous(bytes) => Some(bytes),
            View::Segmented(_) => None,
        }
    }

    /// Iterates over the payload's byte slices in wire order without copying.
    pub fn segments(&self) -> impl Iterator<Item = &[u8]> {
        let (single, parts): (_, &[Bytes]) = match self.view() {
            View::Contiguous(bytes) => ((!bytes.is_empty()).then_some(bytes), &[]),
            View::Segmented(parts) => (None, parts),
        };
        single.into_iter().chain(parts.iter().map(Bytes::as_ref))
    }

    /// Transfers each segment into owned bytes. Shared and registered segments
    /// keep their backing storage. An inline payload copies its bytes out.
    pub fn into_segments(self) -> Vec<Bytes> {
        match self.0 {
            Storage::Segmented(body) => body.parts.collect(),
            #[cfg(feature = "rdma")]
            Storage::Registered { buffer, start } => vec![Bytes::from_owner(buffer).slice(start..)],
            Storage::Inline(p) => vec![Bytes::copy_from_slice(p.as_slice())],
            Storage::Shared(bytes) => vec![bytes],
            Storage::Empty => Vec::new(),
        }
    }

    /// Consumes the payload and returns contiguous bytes. For segmented input
    /// this allocates its logical length and copies each segment once.
    pub fn into_bytes(self) -> Bytes {
        match self.0 {
            Storage::Empty => Bytes::new(),
            Storage::Inline(p) => Bytes::copy_from_slice(p.as_slice()),
            Storage::Shared(bytes) => bytes,
            #[cfg(feature = "rdma")]
            Storage::Registered { buffer, start } => Bytes::copy_from_slice(&buffer[start..]),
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
            Storage::Empty => assert_eq!(offset, 0, "offset exceeds payload length"),
            Storage::Inline(p) => {
                let len = usize::from(p.len);
                p.bytes.copy_within(offset..len, 0);
                p.len = (len - offset) as u8;
            }
            Storage::Shared(bytes) => bytes.advance(offset),
            #[cfg(feature = "rdma")]
            Storage::Registered { buffer, start } => {
                assert!(
                    offset <= buffer.len() - *start,
                    "offset exceeds payload length"
                );
                *start += offset;
            }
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
                    self.0 = body.parts.next().map_or(Storage::Empty, Storage::Shared);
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
        match self.view() {
            View::Contiguous(bytes) => {
                ruapc_wire::deserialize_payload(bytes, meta.payload_format())
            }
            View::Segmented(parts) => {
                ruapc_wire::deserialize_payload_segments(parts, meta.payload_format())
            }
        }
        .map_err(Into::into)
    }

    pub(super) fn parse_meta(
        &self,
        resolve: impl FnOnce(&str) -> crate::MethodName,
    ) -> Result<(MsgMeta, usize)> {
        match self.view() {
            View::Contiguous(bytes) => ruapc_wire::parse_body_with(bytes, resolve),
            View::Segmented(parts) => ruapc_wire::parse_body_segments_with(parts, resolve),
        }
        .map_err(Into::into)
    }
}

impl EncodePayload for &Payload {
    fn encode_payload(self, format: PayloadFormat, writer: impl Write) -> CodecResult<()> {
        match self.view() {
            View::Contiguous(bytes) => EncodedPayload(bytes).encode_payload(format, writer),
            View::Segmented(parts) => EncodedSegments(parts).encode_payload(format, writer),
        }
    }
}

impl From<Bytes> for Payload {
    #[inline]
    fn from(value: Bytes) -> Self {
        Self(Storage::Shared(value))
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
        Self(Storage::Registered {
            buffer: value,
            start: 0,
        })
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

    #[cfg(target_os = "linux")]
    #[test]
    fn short_ipc_payloads_detach_from_the_batch_at_the_storage_boundary() {
        for len in [0, 1, 17, 31, 32, 33] {
            let data: Vec<u8> = (0..len as u8).collect();
            let mut buf = BytesMut::from(&b"head"[..]);
            buf.extend_from_slice(&data);
            buf.extend_from_slice(b"next");
            let mut p = Payload::take_frame(&mut buf, 4..4 + len);
            assert_eq!(buf.as_ref(), b"next");
            assert_eq!(p.contiguous(), Some(data.as_slice()));
            assert_eq!(p.len(), len);
            assert_eq!(p.is_empty(), len == 0);
            if len != 0 {
                assert_eq!(matches!(p.0, Storage::Inline(_)), len <= 32);
                p.advance(1);
                assert_eq!(p.contiguous(), Some(&data[1..]));
                assert_eq!(p.into_bytes().as_ref(), &data[1..]);
            }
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
        #[cfg(target_os = "linux")]
        check(Payload::take_frame(&mut BytesMut::from(&b"abc"[..]), 0..3));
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
