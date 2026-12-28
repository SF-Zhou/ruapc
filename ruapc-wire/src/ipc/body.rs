//! An extended manager frame carries a regular operation header with zero
//! inline bytes, followed by the declared number of raw body bytes.
use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::de::DeserializeOwned;

use super::{Descriptor, decode_frame};
use crate::{BODY_CHUNK_SIZE, CodecErrorKind, CodecResult, MAX_BODY_BYTES};

const TAG: [u8; 8] = [0x88, 0, 0, 0, 0, 0, 0, 0];
const PREFIX_LEN: usize = 16;

fn check_len(len: u64) -> CodecResult<usize> {
    if len <= BODY_CHUNK_SIZE as u64 || len > MAX_BODY_BYTES {
        return Err(CodecErrorKind::InvalidFrame.into());
    }
    usize::try_from(len).map_err(|_| CodecErrorKind::InvalidFrame.into())
}

/// Prefix a zero-inline operation header with the length of a segmented body.
pub fn segmented_header(op: &[u8], len: usize) -> CodecResult<Bytes> {
    check_len(len as u64)?;
    let mut bytes = BytesMut::with_capacity(PREFIX_LEN + op.len());
    bytes.put_slice(&TAG);
    bytes.put_u64(len as u64);
    bytes.put_slice(op);
    Ok(bytes.freeze())
}

/// A decoded local IPC payload. Ordinary operations retain the slice fast path.
pub enum Body<G> {
    Inline(Bytes),
    Segmented(Vec<Bytes>, G),
    /// Admission declined this body. Its bytes have been drained.
    Refused,
}

struct Pending<T, G> {
    control: Option<T>,
    grant: Option<G>,
    remaining: usize,
    chunks: Vec<Bytes>,
    // The decoder provisioned input for the current admitted block.
    filling: bool,
}

/// Incrementally decode manager frames, retaining at most one partial
/// extended operation on each FIFO. Raw chunks are never parsed as controls.
pub struct BodyDecoder<T, G> {
    pending: Option<Pending<T, G>>,
}

impl<T, G> Default for BodyDecoder<T, G> {
    fn default() -> Self {
        Self { pending: None }
    }
}

impl<T: DeserializeOwned + From<Descriptor>, G> BodyDecoder<T, G> {
    /// True when the next frame can be decoded directly with [`decode_frame`].
    /// A pending segmented body must first be drained with [`Self::next_frame`].
    #[inline]
    pub fn is_inline(&self, input: &[u8]) -> bool {
        self.pending.is_none() && input.first() != Some(&TAG[0])
    }

    /// Bound a transport read following an incomplete frame. Filling exactly the
    /// admitted block keeps the next bytes from growing its backing allocation.
    /// Headers and refused bodies use the transport's ordinary read quota.
    #[inline]
    pub fn read_limit(&self, buffered: usize, quota: usize) -> usize {
        match self.pending.as_ref() {
            Some(state) if state.grant.is_some() => {
                let next = state.remaining.min(BODY_CHUNK_SIZE);
                quota.min(next.saturating_sub(buffered))
            }
            _ => quota,
        }
    }

    /// Extract the next complete operation. An incomplete extended frame can
    /// consume its prefix and full blocks, bounding the contiguous input buffer.
    /// The receiver grants space before retaining any body blocks. A refusal
    /// drains the declared bytes without allocating room for the whole body.
    #[inline]
    pub fn next_frame(
        &mut self,
        input: &mut BytesMut,
        admit: impl FnOnce(&T, usize) -> CodecResult<Option<G>>,
    ) -> CodecResult<Option<(T, Body<G>)>> {
        if self.is_inline(input) {
            return Ok(decode_frame(input)?.map(|(op, data)| (op, Body::Inline(data))));
        }
        self.next_segmented(input, admit)
    }

    fn next_segmented(
        &mut self,
        input: &mut BytesMut,
        admit: impl FnOnce(&T, usize) -> CodecResult<Option<G>>,
    ) -> CodecResult<Option<(T, Body<G>)>> {
        if self.pending.is_none() {
            if input.len() < PREFIX_LEN {
                return Ok(None);
            }
            if input[..TAG.len()] != TAG {
                return Err(CodecErrorKind::InvalidFrame.into());
            }
            let len = check_len((&input[TAG.len()..PREFIX_LEN]).get_u64())?;
            input.advance(PREFIX_LEN);
            self.pending = Some(Pending {
                control: None,
                grant: None,
                remaining: len,
                chunks: Vec::new(),
                filling: false,
            });
        }
        let state = self.pending.as_mut().unwrap();
        if state.control.is_none() {
            if input.len() < super::PREFIX {
                return Ok(None);
            }
            // Both fixed and named operations use bytes 4..8 for inline length.
            if input[4..8] != [0; 4] {
                return Err(CodecErrorKind::InvalidFrame.into());
            }
            let Some((op, _)) = decode_frame(input)? else {
                return Ok(None);
            };
            state.grant = admit(&op, state.remaining)?;
            if state.grant.is_some() {
                state
                    .chunks
                    .reserve_exact(state.remaining.div_ceil(BODY_CHUNK_SIZE));
            }
            state.control = Some(op);
        }
        if state.grant.is_none() {
            let discard = state.remaining.min(input.len());
            input.advance(discard);
            state.remaining -= discard;
            if state.remaining != 0 {
                return Ok(None);
            }
        }
        while state.remaining != 0 {
            let next = state.remaining.min(BODY_CHUNK_SIZE);
            if input.len() < next {
                // Start each block in its own allocation. Input may be a view
                // into a much larger batch, even when its visible capacity fits.
                if !state.filling {
                    let mut block = BytesMut::with_capacity(next);
                    block.extend_from_slice(input);
                    *input = block;
                    state.filling = true;
                }
                return Ok(None);
            }
            let block = if state.filling && input.len() == next && input.capacity() == next {
                std::mem::take(input).freeze()
            } else {
                // A caller can supply already coalesced bytes or read beyond
                // the suggested limit. Keep retained blocks independently owned.
                let block = Bytes::copy_from_slice(&input[..next]);
                input.advance(next);
                block
            };
            state.chunks.push(block);
            state.filling = false;
            state.remaining -= next;
        }
        let state = self.pending.take().unwrap();
        let body = match state.grant {
            Some(grant) => Body::Segmented(state.chunks, grant),
            None => Body::Refused,
        };
        Ok(Some((state.control.unwrap(), body)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PayloadFormat, ReplyHeader, ReplyKind};

    #[derive(serde::Deserialize)]
    enum Operation {
        #[serde(skip)]
        Fixed(Descriptor),
    }
    impl From<Descriptor> for Operation {
        fn from(value: Descriptor) -> Self {
            Self::Fixed(value)
        }
    }

    fn header() -> Bytes {
        let item = Descriptor::Reply {
            id: 9,
            header: ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::Application),
        };
        let mut buf = [0; 16];
        Bytes::copy_from_slice(item.encode(0, &mut buf).unwrap())
    }

    #[test]
    fn fragmented_extended_frame_preserves_blocks_and_the_following_operation() {
        let mut decoder = BodyDecoder::<Operation, usize>::default();
        let head = header();
        let mut bytes = BytesMut::from(&segmented_header(&head, BODY_CHUNK_SIZE + 2).unwrap()[..]);
        let mut calls = 0;
        let mut grant = |_: &Operation, len| {
            calls += 1;
            assert_eq!(len, BODY_CHUNK_SIZE + 2);
            Ok(Some(42))
        };
        for n in [7, 11, BODY_CHUNK_SIZE - 18] {
            bytes.resize(bytes.len() + n, 0xaa);
            assert!(
                decoder
                    .next_frame(&mut bytes, &mut grant)
                    .unwrap()
                    .is_none()
            );
        }
        assert!(bytes.is_empty());
        bytes.extend_from_slice(b"xy");
        bytes.extend_from_slice(&head);
        let (Operation::Fixed(Descriptor::Reply { id: 9, .. }), Body::Segmented(chunks, 42)) =
            decoder.next_frame(&mut bytes, &mut grant).unwrap().unwrap()
        else {
            panic!()
        };
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].len(), BODY_CHUNK_SIZE);
        assert!(chunks[0].iter().all(|&b| b == 0xaa));
        assert_eq!(&chunks[1][..], b"xy");
        assert!(
            matches!(decoder.next_frame(&mut bytes, &mut grant).unwrap(), Some((_, Body::Inline(b))) if b.is_empty())
        );
        assert_eq!(calls, 1);
        assert!(bytes.is_empty());
    }

    #[test]
    fn admitted_body_owns_each_block_and_preserves_the_read_quota() {
        let head = header();
        let mut input = BytesMut::with_capacity(3 * BODY_CHUNK_SIZE);
        let backing = input.as_ptr();
        input.extend_from_slice(&segmented_header(&head, BODY_CHUNK_SIZE + 3).unwrap());
        input.extend_from_slice(b"start");
        let mut decoder = BodyDecoder::<Operation, ()>::default();
        assert!(
            decoder
                .next_frame(&mut input, |_, _| Ok(Some(())))
                .unwrap()
                .is_none()
        );
        assert_eq!(input.capacity(), BODY_CHUNK_SIZE);
        assert_ne!(backing, input.as_ptr());
        let full = input.as_ptr();
        const QUOTA: usize = 64 << 10;
        while input.len() < BODY_CHUNK_SIZE {
            let n = decoder.read_limit(input.len(), QUOTA);
            assert_eq!(n, QUOTA.min(BODY_CHUNK_SIZE - input.len()));
            input.resize(input.len() + n, 0x42);
        }
        assert!(
            decoder
                .next_frame(&mut input, |_, _| unreachable!())
                .unwrap()
                .is_none()
        );
        assert_eq!(decoder.read_limit(0, QUOTA), 3);
        let tail = input.as_ptr();
        input.extend_from_slice(b"end");
        let (_, Body::Segmented(chunks, ())) = decoder
            .next_frame(&mut input, |_, _| unreachable!())
            .unwrap()
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(chunks[0].as_ptr(), full);
        assert_eq!(&chunks[0][..5], b"start");
        assert_eq!(chunks[1].as_ptr(), tail);
        assert_eq!(&chunks[1][..], b"end");
        assert_eq!(input.capacity(), 0);
        assert_eq!(decoder.read_limit(0, QUOTA), QUOTA);
    }

    #[test]
    fn coalesced_input_does_not_pin_neighboring_bytes() {
        let head = header();
        let len = BODY_CHUNK_SIZE + 2;
        let mut input = BytesMut::from(&segmented_header(&head, len).unwrap()[..]);
        input.resize(input.len() + len, 0xaa);
        input.extend_from_slice(&head);
        let backing = input.as_ptr_range();
        let mut decoder = BodyDecoder::<Operation, ()>::default();
        let (_, Body::Segmented(chunks, ())) = decoder
            .next_frame(&mut input, |_, _| Ok(Some(())))
            .unwrap()
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(input.as_ref(), head.as_ref());
        assert_eq!(chunks.len(), 2);
        for part in chunks {
            assert!(!backing.contains(&part.as_ptr()));
            assert!(part.iter().all(|&byte| byte == 0xaa));
        }
    }

    #[test]
    fn refused_body_drains_fragments_without_retaining_them() {
        let head = header();
        let mut bytes = BytesMut::from(&segmented_header(&head, BODY_CHUNK_SIZE + 1).unwrap()[..]);
        let mut decoder = BodyDecoder::<Operation, ()>::default();
        let mut run = |bytes: &mut BytesMut| decoder.next_frame(bytes, |_, _| Ok(None)).unwrap();
        for _ in 0..64 {
            bytes.resize(bytes.len() + (64 << 10), 0);
            assert!(run(&mut bytes).is_none());
            assert!(bytes.is_empty());
        }
        bytes.extend_from_slice(b"z");
        bytes.extend_from_slice(&head);
        assert!(matches!(run(&mut bytes), Some((_, Body::Refused))));
        assert!(matches!(run(&mut bytes), Some((_, Body::Inline(_)))));
    }

    #[test]
    fn extended_bounds_are_checked_before_reading_an_operation_or_body() {
        for len in [0, BODY_CHUNK_SIZE as u64, MAX_BODY_BYTES + 1, u64::MAX] {
            let mut input = BytesMut::from(&TAG[..]);
            input.put_u64(len);
            let result = BodyDecoder::<Operation, ()>::default()
                .next_frame(&mut input, |_, _| unreachable!());
            assert!(result.is_err());
        }
        let mut ordinary = BytesMut::from(&header()[..]);
        ordinary[4..8].copy_from_slice(&(BODY_CHUNK_SIZE as u32 + 1).to_be_bytes());
        assert!(
            BodyDecoder::<Operation, ()>::default()
                .next_frame(&mut ordinary, |_, _| unreachable!())
                .is_err()
        );
        #[cfg(target_pointer_width = "64")]
        assert!(segmented_header(&header(), MAX_BODY_BYTES as usize).is_ok());
    }
}
