//! Framing for a local RuaPC manager stream. Linux rings carry fixed submission
//! and completion descriptors alongside named MessagePack controls. The payload
//! is relayed verbatim with its original codec.

use crate::{CodecError, CodecErrorKind, CodecResult, MAX_DECODE_DEPTH, frame::MAX_MSG_SIZE};
use bytes::{Buf, Bytes, BytesMut};
use serde::{Serialize, de::DeserializeOwned};

#[cfg(target_os = "linux")]
mod descriptor;
#[cfg(target_os = "linux")]
pub use descriptor::{
    Descriptor, INLINE_DESCRIPTOR, IPC_REGIONS, Memory, Submission, decode_frame,
};

const PREFIX: usize = 8;
const MAX_CONTROL: usize = 1 << 20;
/// Maximum space occupied by one frame on a manager stream.
pub const MAX_FRAME: usize = PREFIX + MAX_CONTROL + MAX_MSG_SIZE;

fn check(control: usize, payload: usize) -> CodecResult<()> {
    if control == 0 || control > MAX_CONTROL || payload > MAX_MSG_SIZE {
        return Err(CodecError::new(
            CodecErrorKind::InvalidArgument,
            "invalid IPC envelope or payload length".into(),
        ));
    }
    Ok(())
}

/// Encodes a header for the supplied number of following payload bytes.
pub fn header(control: &impl Serialize, payload: usize) -> CodecResult<Bytes> {
    // Leave room for a typical named-field call without repeated growth.
    let mut bytes = Vec::with_capacity(256);
    bytes.resize(PREFIX, 0);
    rmp_serde::encode::write_named(&mut bytes, control)?;
    let len = bytes.len() - PREFIX;
    check(len, payload)?;
    bytes[..4].copy_from_slice(&(len as u32).to_be_bytes());
    bytes[4..PREFIX].copy_from_slice(&(payload as u32).to_be_bytes());
    Ok(bytes.into())
}

/// Decodes one complete frame, leaving incomplete or subsequent frames buffered.
pub fn decode<T: DeserializeOwned>(input: &mut BytesMut) -> CodecResult<Option<(T, Bytes)>> {
    if input.len() < PREFIX {
        return Ok(None);
    }
    let mut prefix = &input[..PREFIX];
    let control = prefix.get_u32() as usize;
    let payload = prefix.get_u32() as usize;
    check(control, payload)?;
    let head = PREFIX + control;
    if !complete(input, head + payload) {
        return Ok(None);
    }
    let mut decoder = rmp_serde::Deserializer::from_read_ref(&input[PREFIX..head]);
    decoder.set_max_depth(MAX_DECODE_DEPTH);
    let meta = T::deserialize(&mut decoder)?;
    Ok(Some((meta, take_payload(input, head, payload))))
}

fn complete(input: &mut BytesMut, total: usize) -> bool {
    if input.len() < total {
        input.reserve((total - input.len()).min(64 << 10));
        return false;
    }
    true
}

fn take_payload(input: &mut BytesMut, head: usize, payload: usize) -> Bytes {
    input.advance(head);
    if payload == 0 {
        // Even split_to(0) can promote the receive allocation to shared
        // storage and retain an entire batch until the forwarded RPC returns.
        Bytes::new()
    } else {
        input.split_to(payload).freeze()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MsgMeta, PayloadFormat};
    use std::num::NonZeroU64;

    #[test]
    fn nested_unknown_fields_respect_the_shared_depth_limit() {
        let mut frame = BytesMut::zeroed(PREFIX);
        frame.extend_from_slice(&[0x81, 0xa1, b'x']); // map(1) with an unknown key
        frame.extend_from_slice(&[0x91; MAX_DECODE_DEPTH]); // nested single-element arrays
        frame.extend_from_slice(&[0xc0]);
        let len = (frame.len() - PREFIX) as u32;
        frame[..4].copy_from_slice(&len.to_be_bytes());
        let before = frame.clone();
        assert_eq!(
            decode::<MsgMeta>(&mut frame).unwrap_err().kind,
            CodecErrorKind::DeserializeFailed
        );
        assert_eq!(frame, before);
    }

    #[test]
    fn fragmented_and_concatenated_forwarded_calls_preserve_parent_id() {
        let mut meta = MsgMeta::request("Callback/run".into(), 1, PayloadFormat::MessagePack);
        meta.parent_msgid = Some(NonZeroU64::MAX);
        let bytes = [header(&meta, 4).unwrap().as_ref(), b"body"].concat();
        for split in 0..bytes.len() {
            let mut buf = BytesMut::from(&bytes[..split]);
            assert!(decode::<MsgMeta>(&mut buf).unwrap().is_none());
            buf.extend_from_slice(&bytes[split..]);
            buf.extend_from_slice(&bytes);
            for _ in 0..2 {
                let (decoded, payload) = decode::<MsgMeta>(&mut buf).unwrap().unwrap();
                assert_eq!(decoded, meta);
                assert_eq!(payload, b"body"[..]);
            }
            assert!(buf.is_empty());
        }
        assert!(header(&meta, MAX_MSG_SIZE + 1).is_err());
        for invalid in [[0u8; PREFIX], [255; PREFIX]] {
            assert!(decode::<MsgMeta>(&mut BytesMut::from(invalid.as_slice())).is_err());
        }
    }
}
