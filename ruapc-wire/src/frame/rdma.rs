//! Ordinary path-bound RPC frames for delivering an encoded body by RDMA READ.

use std::io::Cursor;

use bytes::BufMut;
use ruapc_bufpool::RemoteBufferInfo;
use ruapc_memory::MAX_REGIONS;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned};

use super::{HEADER_LEN, MAX_MSG_SIZE, encode_header};
use crate::{
    CodecError, CodecErrorKind, CodecResult, MAX_BODY_BYTES, MethodName, MsgMeta, PayloadFormat,
    RdmaBinding, ReplyKind, deserialize_payload,
};

pub const DELIVER_METHOD: &str = "RdmaDelivery/deliver";
pub const VALIDATE_METHOD: &str = "RdmaDelivery/validate";
/// Space sufficient for any delivery or validation receipt, including a full-width ID.
pub const MAX_DELIVERY_TERMINAL_LEN: usize = 128;
const PREFIX: usize = HEADER_LEN + size_of::<u32>();

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryRequest {
    pub delivery_id: u64,
    pub payload_len: u64,
    pub regions: Vec<RemoteBufferInfo>,
    pub meta: MsgMeta,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum PayloadReject {
    Overloaded,
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryRpc {
    Deliver(DeliveryRequest),
    Validate {
        delivery_id: u64,
    },
    Validated {
        delivery_id: u64,
        valid: bool,
    },
    Delivered {
        delivery_id: u64,
    },
    Discarded {
        delivery_id: u64,
    },
    Rejected {
        delivery_id: u64,
        reason: PayloadReject,
    },
}

// The ordinary MsgMeta fields used on a deliver request. Keeping msgid first
// gives publication a fixed patch offset without cloning the source descriptors.
#[derive(Serialize)]
#[serde(rename = "MsgMeta")]
struct DeliveryMetadata<'a> {
    msgid: u64,
    method: &'static str,
    flags: u8,
    #[serde(serialize_with = "serialize_sources")]
    read_regions: &'a [RemoteBufferInfo],
}

fn serialize_sources<S: Serializer>(
    regions: &[RemoteBufferInfo],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(regions.iter().copied().map(|mut region| {
        region.key.lkey = 0;
        region
    }))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body<M> {
    meta: M,
    payload_len: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Validation {
    valid: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    status: Status,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Delivered,
    Discarded,
    Overloaded,
    Expired,
}

/// The control SEND queue can hold these inline without a heap allocation.
#[derive(Clone, Debug)]
pub struct DeliveryTerminal {
    bytes: [u8; MAX_DELIVERY_TERMINAL_LEN],
    len: usize,
}

impl AsRef<[u8]> for DeliveryTerminal {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

#[inline]
pub fn is_delivery_method(method: &str) -> bool {
    matches!(method, DELIVER_METHOD | VALIDATE_METHOD)
}

fn invalid() -> CodecError {
    CodecError::new(
        CodecErrorKind::InvalidFrame,
        "invalid RDMA delivery RPC".into(),
    )
}

fn inline_limit() -> CodecError {
    CodecError::new(
        CodecErrorKind::SerializeFailed,
        "delivery descriptor exceeds inline limit".into(),
    )
}

fn envelope(method: MethodName, id: u64, request: bool) -> MsgMeta {
    let mut meta = if request {
        MsgMeta::request(method, id, PayloadFormat::MessagePack)
    } else {
        let mut meta = MsgMeta::response(id, PayloadFormat::MessagePack, ReplyKind::Application);
        meta.method = method;
        meta
    };
    meta.set_rdma_binding(RdmaBinding::Path);
    meta
}

fn check_body(meta: &MsgMeta, len: u64, regions: &[RemoteBufferInfo]) -> CodecResult<()> {
    if meta.is_req() == meta.is_rsp()
        || (meta.is_req() && (meta.method.is_empty() || meta.is_framework_error()))
        || is_delivery_method(&meta.method)
        || !(1..=MAX_BODY_BYTES).contains(&len)
        || regions.is_empty()
        || regions.len() > MAX_REGIONS
    {
        return Err(invalid());
    }
    let chunk = crate::BODY_CHUNK_SIZE as u64;
    if len > chunk && regions.len() as u64 != len.div_ceil(chunk) {
        return Err(invalid());
    }
    let mut total = 0;
    for (i, region) in regions.iter().enumerate() {
        if !(1..=chunk).contains(&region.len)
            || (len > chunk && i + 1 < regions.len() && region.len != chunk)
            || region.addr.checked_add(region.len).is_none()
        {
            return Err(invalid());
        }
        // At most MAX_REGIONS lengths, each at most one chunk.
        total += region.len;
    }
    if total != len {
        return Err(invalid());
    }
    Ok(())
}

fn frame_prefix(frame: &mut [u8], payload_offset: usize) -> CodecResult<()> {
    let length = frame.len() - HEADER_LEN;
    frame[..HEADER_LEN].copy_from_slice(&encode_header(length)?);
    frame[HEADER_LEN..PREFIX]
        .copy_from_slice(&u32::try_from(payload_offset - PREFIX)?.to_be_bytes());
    Ok(())
}

/// The descriptor encodes one ordinary named-field MsgMeta and one named-field
/// MessagePack payload. Only the outer attachment space describes body storage.
/// A private prepared frame has a zero msgid until its owner publishes it.
pub fn prepare_delivery(
    meta: &MsgMeta,
    payload_len: u64,
    regions: &[RemoteBufferInfo],
    limit: usize,
) -> CodecResult<Vec<u8>> {
    check_body(meta, payload_len, regions)?;
    let limit = limit.min(MAX_MSG_SIZE - 1);
    if limit <= PREFIX + regions.len() {
        return Err(inline_limit());
    }
    // MAX forces a uint64 marker even for the smallest eventual QP-local ID.
    let outer = DeliveryMetadata {
        msgid: u64::MAX,
        method: DELIVER_METHOD,
        flags: crate::meta::PATH_MSGPACK_REQUEST,
        read_regions: regions,
    };
    let mut frame = Vec::with_capacity(128.min(limit));
    frame.resize(PREFIX, 0);
    rmp_serde::encode::write_named(&mut (&mut frame).limit(limit - PREFIX).writer(), &outer)?;
    let payload_offset = frame.len();
    rmp_serde::encode::write_named(
        &mut (&mut frame).limit(limit - payload_offset).writer(),
        &Body { meta, payload_len },
    )?;
    frame_prefix(&mut frame, payload_offset)?;
    id_bytes(&mut frame)?.fill(0);
    Ok(frame)
}

// The private encoder above writes a four-field map starting with a uint64
// msgid and the reserved method. Validate that exact prefix before patching.
fn id_bytes(frame: &mut [u8]) -> CodecResult<&mut [u8]> {
    const ID_FIELD: &[u8] = b"\x84\xa5msgid\xcf";
    const METHOD_FIELD: &[u8] = b"\xa6method";
    const _: () = assert!(DELIVER_METHOD.len() < 32);
    let wire_len = frame.len().checked_sub(HEADER_LEN).ok_or_else(invalid)?;
    let (header, body) = frame.split_at_mut_checked(PREFIX).ok_or_else(invalid)?;
    if header[..HEADER_LEN] != encode_header(wire_len)? {
        return Err(invalid());
    }
    let meta_len = u32::from_be_bytes(header[HEADER_LEN..].try_into().unwrap()) as usize;
    let meta = body.get_mut(..meta_len).ok_or_else(invalid)?;
    let (field, rest) = meta
        .split_at_mut_checked(ID_FIELD.len())
        .ok_or_else(invalid)?;
    let (id, after_id) = rest
        .split_at_mut_checked(size_of::<u64>())
        .ok_or_else(invalid)?;
    let method = after_id
        .strip_prefix(METHOD_FIELD)
        .and_then(|s| s.strip_prefix(&[0xa0 | DELIVER_METHOD.len() as u8]));
    if field != ID_FIELD || !method.is_some_and(|s| s.starts_with(DELIVER_METHOD.as_bytes())) {
        return Err(invalid());
    }
    Ok(id)
}

/// Bind an ID once, without reserializing the descriptor or copying its regions.
pub fn bind_delivery(frame: &mut [u8], id: u64) -> CodecResult<()> {
    let slot = id_bytes(frame)?;
    if id == 0 || slot != [0; 8] {
        return Err(invalid());
    }
    slot.copy_from_slice(&id.to_be_bytes());
    Ok(())
}

fn terminal(meta: MsgMeta, payload: &impl Serialize) -> CodecResult<DeliveryTerminal> {
    if meta.msgid == 0 {
        return Err(invalid());
    }
    let mut frame = DeliveryTerminal {
        bytes: [0; MAX_DELIVERY_TERMINAL_LEN],
        len: 0,
    };
    let mut writer = Cursor::new(&mut frame.bytes[..]);
    writer.set_position(PREFIX as u64);
    meta.encode_to(&mut writer)?;
    let payload_offset = writer.position() as usize;
    rmp_serde::encode::write_named(&mut writer, payload)?;
    frame.len = writer.position() as usize;
    frame_prefix(&mut frame.bytes[..frame.len], payload_offset)?;
    Ok(frame)
}

/// Encode one control request or response into fixed-capacity local storage.
pub fn encode_delivery_terminal(rpc: &DeliveryRpc) -> CodecResult<DeliveryTerminal> {
    use DeliveryRpc::*;
    let (delivery_id, status) = match *rpc {
        Deliver(_) => return Err(invalid()),
        Validate { delivery_id } => {
            return terminal(
                envelope(crate::__method_name!(VALIDATE_METHOD), delivery_id, true),
                &(),
            );
        }
        Validated { delivery_id, valid } => {
            return terminal(
                envelope(crate::__method_name!(VALIDATE_METHOD), delivery_id, false),
                &Validation { valid },
            );
        }
        Delivered { delivery_id } => (delivery_id, Status::Delivered),
        Discarded { delivery_id } => (delivery_id, Status::Discarded),
        Rejected {
            delivery_id,
            reason,
        } => (
            delivery_id,
            match reason {
                PayloadReject::Overloaded => Status::Overloaded,
                PayloadReject::Expired => Status::Expired,
            },
        ),
    };
    terminal(
        envelope(crate::__method_name!(DELIVER_METHOD), delivery_id, false),
        &Receipt { status },
    )
}

fn named_payload<P: DeserializeOwned>(payload: &[u8]) -> CodecResult<P> {
    if !matches!(payload.first(), Some(0x80..=0x8f | 0xde | 0xdf)) {
        return Err(invalid());
    }
    deserialize_payload(payload, PayloadFormat::MessagePack)
}

/// Decode the reserved RPC after normal message framing and metadata parsing.
pub fn decode_delivery_rpc(mut meta: MsgMeta, payload: &[u8]) -> CodecResult<DeliveryRpc> {
    let delivery_id = meta.msgid;
    let regions = std::mem::take(&mut meta.read_regions);
    let request = meta.is_req();
    if delivery_id == 0
        || !is_delivery_method(&meta.method)
        || meta != envelope(meta.method.clone(), delivery_id, request)
        || (!(request && meta.method == DELIVER_METHOD) && !regions.is_empty())
    {
        return Err(invalid());
    }
    match (meta.method.as_str(), request) {
        (DELIVER_METHOD, true) => {
            let body: Body<MsgMeta> = named_payload(payload)?;
            check_body(&body.meta, body.payload_len, &regions)?;
            Ok(DeliveryRpc::Deliver(DeliveryRequest {
                delivery_id,
                payload_len: body.payload_len,
                regions: regions.into(),
                meta: body.meta,
            }))
        }
        (VALIDATE_METHOD, true) if payload == [0xc0] => Ok(DeliveryRpc::Validate { delivery_id }),
        (VALIDATE_METHOD, false) => {
            let Validation { valid } = named_payload(payload)?;
            Ok(DeliveryRpc::Validated { delivery_id, valid })
        }
        (DELIVER_METHOD, false) => {
            let Receipt { status } = named_payload(payload)?;
            Ok(match status {
                Status::Delivered => DeliveryRpc::Delivered { delivery_id },
                Status::Discarded => DeliveryRpc::Discarded { delivery_id },
                Status::Expired => DeliveryRpc::Rejected {
                    delivery_id,
                    reason: PayloadReject::Expired,
                },
                Status::Overloaded => DeliveryRpc::Rejected {
                    delivery_id,
                    reason: PayloadReject::Overloaded,
                },
            })
        }
        _ => Err(invalid()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{frame, parse_body};
    use bytes::Bytes;
    use ruapc_bufpool::MemoryKey;

    fn request() -> MsgMeta {
        MsgMeta::request("Echo/run".into(), 42, PayloadFormat::Json).with_timeout_ms(500)
    }

    fn region(len: u64) -> RemoteBufferInfo {
        RemoteBufferInfo {
            addr: 0x100000000,
            len,
            key: MemoryKey {
                lkey: u32::MAX,
                rkey: u32::MAX,
            },
        }
    }

    fn decode_frame(bytes: &[u8]) -> CodecResult<DeliveryRpc> {
        let mut result = None;
        frame::decode_owned_frames::<CodecError>(Bytes::copy_from_slice(bytes), |body| {
            let (meta, offset) = parse_body(&body)?;
            result = Some(decode_delivery_rpc(meta, &body[offset..])?);
            Ok(())
        })?;
        result.ok_or_else(invalid)
    }

    #[test]
    fn full_delivery_uses_ordinary_framing_and_independent_attachment_spaces() {
        let source = region(crate::BODY_CHUNK_SIZE as u64);
        let regions = vec![source; MAX_REGIONS];
        let mut inner = request();
        // Only the outer delivery ID reserves zero for an unpublished frame.
        inner.msgid = 0;
        inner.set_parent_msgid(0);
        inner.read_regions = vec![region(1024); MAX_REGIONS].into();
        inner.write_len = 1024;
        // A full application map must fit in the inner descriptor and leave
        // the QP-local envelope and its fixed patch offset intact.
        inner.metadata.insert("a", [0xff; 4096]).unwrap();
        inner.metadata.insert("b", [0; 4085]).unwrap();
        let mut frame = prepare_delivery(&inner, MAX_BODY_BYTES, &regions, 256 << 10).unwrap();
        assert_eq!(&frame[..4], b"RUA!");
        assert!(prepare_delivery(&inner, MAX_BODY_BYTES, &regions, frame.len() - 1).is_err());
        assert!(prepare_delivery(&inner, MAX_BODY_BYTES, &regions, frame.len()).is_ok());
        assert!(decode_frame(&frame).is_err());
        assert!(bind_delivery(&mut frame, 0).is_err());
        let mut damaged = frame.clone();
        damaged[PREFIX] = 0x83; // mismatched metadata map length
        assert!(bind_delivery(&mut damaged, 42).is_err());
        bind_delivery(&mut frame, u64::MAX).unwrap();
        assert!(bind_delivery(&mut frame, 2).is_err());

        let (outer, offset) = parse_body(&frame[HEADER_LEN..]).unwrap();
        assert!(outer.is_req());
        assert_eq!(outer.method, DELIVER_METHOD);
        assert_eq!(outer.msgid, u64::MAX);
        assert_eq!(outer.rdma_binding(), RdmaBinding::Path);
        assert_eq!(outer.payload_format(), PayloadFormat::MessagePack);
        assert_eq!(outer.write_len, 0);
        assert!(outer.metadata.is_empty());
        assert_eq!(outer.read_regions.len(), MAX_REGIONS);
        let DeliveryRpc::Deliver(delivery) =
            decode_delivery_rpc(outer, &frame[HEADER_LEN + offset..]).unwrap()
        else {
            panic!("expected delivery");
        };
        assert_eq!(delivery.delivery_id, u64::MAX);
        assert_eq!(delivery.meta, inner);
        assert_eq!(delivery.payload_len, MAX_BODY_BYTES);
        assert!(delivery.regions.iter().all(|r| r.key.lkey == 0
            && r.key.rkey == source.key.rkey
            && r.addr == source.addr
            && r.len == source.len));
    }

    #[test]
    fn packed_ordinary_messages_and_terminal_rpcs_keep_order() {
        use DeliveryRpc::*;
        let id = u64::MAX;
        let terminals = [
            Validate { delivery_id: id },
            Validated {
                delivery_id: id,
                valid: true,
            },
            Validated {
                delivery_id: id,
                valid: false,
            },
            Delivered { delivery_id: id },
            Discarded { delivery_id: id },
            Rejected {
                delivery_id: id,
                reason: PayloadReject::Overloaded,
            },
            Rejected {
                delivery_id: id,
                reason: PayloadReject::Expired,
            },
        ];
        let normal = frame::encode(&request(), &()).unwrap();
        let mut packed = normal.to_vec();
        for rpc in &terminals {
            let terminal = encode_delivery_terminal(rpc).unwrap();
            let bytes = terminal.as_ref();
            assert!(bytes.len() <= MAX_DELIVERY_TERMINAL_LEN);
            packed.extend_from_slice(bytes);
        }
        let mut seen = Vec::new();
        frame::decode_owned_frames::<CodecError>(packed.into(), |body| {
            let (outer, offset) = parse_body(&body)?;
            if is_delivery_method(&outer.method) {
                seen.push(decode_delivery_rpc(outer, &body[offset..])?);
            } else {
                assert!(seen.is_empty());
                assert_eq!(outer, request());
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, terminals);
        let mut old = normal.to_vec();
        old[..4].copy_from_slice(b"RUAL");
        assert!(decode_frame(&old).is_err());
    }

    #[test]
    fn invalid_directions_routing_fields_payloads_and_nested_delivery_are_rejected() {
        let hdr = envelope(crate::__method_name!(VALIDATE_METHOD), 5, true);
        let nil = [0xc0];
        let mutations: &[fn(&mut MsgMeta)] = &[
            |m| m.msgid = 0,
            |m| m.set_rdma_binding(RdmaBinding::Session),
            |m| m.set_prefer_rdma_ingress(true),
            |m| m.write_len = 3,
            |m| m.read_regions.push(region(1)),
            |m| m.timeout_ms = 3,
            |m| m.metadata.insert("t", "x").unwrap(),
            |m| m.set_parent_msgid(0),
        ];
        for mutate in mutations {
            let mut meta = hdr.clone();
            mutate(&mut meta);
            assert!(decode_delivery_rpc(meta, &nil).is_err());
        }
        assert!(decode_delivery_rpc(hdr.clone(), &[]).is_err());
        assert!(decode_delivery_rpc(hdr.clone(), &[0xc0, 0]).is_err());
        let mut json = MsgMeta::request(hdr.method.clone(), 5, PayloadFormat::Json);
        json.set_rdma_binding(RdmaBinding::Path);
        assert!(decode_delivery_rpc(json, &nil).is_err());
        let mut response =
            MsgMeta::response(5, PayloadFormat::MessagePack, ReplyKind::FrameworkError);
        response.method = hdr.method.clone();
        response.set_rdma_binding(RdmaBinding::Path);
        let mut valid = rmp_serde::to_vec_named(&Validation { valid: true }).unwrap();
        assert!(decode_delivery_rpc(response, &valid).is_err());
        let reply = envelope(hdr.method.clone(), 5, false);
        valid.push(0xcd);
        assert!(decode_delivery_rpc(reply.clone(), &valid).is_err());
        assert!(decode_delivery_rpc(reply, &[0x91, 0xc3]).is_err());
        assert!(prepare_delivery(&hdr, 1, &[region(1)], 4096).is_err());
        assert!(encode_delivery_terminal(&DeliveryRpc::Delivered { delivery_id: 0 }).is_err());
    }

    #[test]
    fn invalid_body_sizes_and_region_layouts_are_rejected_before_publication() {
        let meta = request();
        let chunk = crate::BODY_CHUNK_SIZE as u64;
        let mut overflow = region(8);
        overflow.addr = u64::MAX - 3;
        for (len, regions) in [
            (0, vec![]),
            (1, vec![]),
            (1, vec![region(0), region(1)]),
            (2, vec![region(1)]),
            (8, vec![overflow]),
            (chunk + 1, vec![region(2), region(chunk - 1)]),
            (chunk + 1, vec![region(chunk + 1)]),
            (MAX_BODY_BYTES + 1, vec![region(1)]),
        ] {
            assert!(prepare_delivery(&meta, len, &regions, 4096).is_err());
        }
        assert!(prepare_delivery(&meta, 3, &[region(1), region(2)], 4096).is_ok());
        let mut too_many = vec![region(1); MAX_REGIONS];
        too_many.push(region(1));
        assert!(prepare_delivery(&meta, too_many.len() as u64, &too_many, 256 << 10).is_err());
        // Parsing an ordinary peer's request performs the same checks
        // as local preparation; the receiver cannot assume our encoder ran.
        let mut outer = envelope(crate::__method_name!(DELIVER_METHOD), 7, true);
        outer.read_regions = vec![region(1), region(chunk)].into();
        let body = rmp_serde::to_vec_named(&Body {
            meta: &meta,
            payload_len: chunk + 1,
        })
        .unwrap();
        assert!(decode_delivery_rpc(outer, &body).is_err());
        let inner = MsgMeta::response(0, PayloadFormat::MessagePack, ReplyKind::Application);
        let mut frame =
            prepare_delivery(&inner, chunk + 1, &[region(chunk), region(1)], 4096).unwrap();
        bind_delivery(&mut frame, 8).unwrap();
        let DeliveryRpc::Deliver(decoded) = decode_frame(&frame).unwrap() else {
            panic!("expected a delivered reply");
        };
        assert_eq!(decoded.meta, inner);
        // Any trailing value in the RPC payload is an error, including an incomplete marker.
        frame.push(0xcd);
        let len = (frame.len() - HEADER_LEN) as u32;
        frame[4..8].copy_from_slice(&len.to_be_bytes());
        assert!(decode_frame(&frame).is_err());
    }
}
