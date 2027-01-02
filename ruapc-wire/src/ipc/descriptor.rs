//! The high bit of the first byte is unused by the bounded MessagePack
//! envelope length. Set it for fixed operations on the same ordered stream.
//! All integers are big endian. The common 16 bytes are opcode, options,
//! operation data (u16), inline payload length (u32) and local request ID (u64).
//! Only Submit uses the high options nibble for SL and splits operation data
//! into the traffic class byte and the lane-local template index.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use ruapc_bufpool::managed::Region;
use serde::de::DeserializeOwned;

use super::{PREFIX, check, complete, parse_control, take_payload};
use crate::{AppMetadata, CodecErrorKind, CodecResult, ReplyHeader};

const SUBMIT: u8 = 0x80;
const REPLY: u8 = 0x81;
const SHARED_REPLY: u8 = 0x82;
const CANCEL: u8 = 0x83;

const PROBE: u8 = 0x84;
const CONFIRM: u8 = 0x85;
const CLOSE_READ: u8 = 0x86;
const MEMORY: u8 = 4;
const METADATA: u8 = 8;
const DEADLINE: u8 = 1;
const SHARED: u8 = 2;
const SL_SHIFT: u32 = 4;
const RX_REPLY: u8 = 0x87;
const RX_GROUP: u8 = 0x89;
const REGION_BYTES: usize = 32;

/// Stack space for common submissions including one memory region.
pub const INLINE_DESCRIPTOR: usize = 32 + 2 * REGION_BYTES;

/// Maximum number of regions in each space of a memory submission.
pub const IPC_REGIONS: usize = ruapc_memory::MAX_REGIONS;

/// The charge can differ from the total length for partial reads.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Memory {
    pub read: Vec<Region>,
    pub write: Vec<Region>,
    pub charge: u64,
    /// Transport-owned serialized body, independent of both application spaces.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Region>,
}

fn extension(read: usize, write: usize, body: usize) -> CodecResult<usize> {
    if read > IPC_REGIONS || write > IPC_REGIONS || body > IPC_REGIONS {
        return Err(CodecErrorKind::InvalidFrame.into());
    }
    Ok(16 + (read + write + body) * REGION_BYTES)
}

fn is_zero(value: &u8) -> bool {
    *value == 0
}

/// The per-call part of both template and fully described calls. All
/// timestamps refer to the same monotonic clock on the local host.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Submission {
    pub id: u64,
    pub connect_by: u64,
    /// Native InfiniBand service level, in 0..=15.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub service_level: u8,
    /// RoCE GRH traffic class, including ECN.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub traffic_class: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_deadline: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared: Option<Region>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<Box<Memory>>,
    /// Application fields for this submission only, independent of the template.
    #[serde(default, skip_serializing_if = "AppMetadata::is_empty")]
    pub metadata: AppMetadata,
}

/// Per-call data on a manager ring. Descriptor fields never contain virtual
/// addresses or NIC keys. The runtime validates templates and grant ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Descriptor {
    /// Invoke an installed template with an index in 0..=255.
    Submit { template: u16, request: Submission },
    /// The response body follows the descriptor.
    Reply { id: u64, header: ReplyHeader },
    /// The response is in the caller's grant. No inline bytes follow.
    SharedReply {
        id: u64,
        header: ReplyHeader,
        grant: u64,
        len: u32,
    },
    /// A daemon-owned RX allocation. The generation can be consumed once.
    RxReply {
        id: u64,
        header: ReplyHeader,
        generation: u64,
        slot: u32,
        len: u32,
    },
    /// One atomic publication of ordered RX blocks.
    RxGroup {
        id: u64,
        header: ReplyHeader,
        generation: u64,
        parts: Vec<ruapc_bufpool::managed::rx::Part>,
    },
    /// Revoke a pending call.
    Cancel { id: u64 },
    /// Check liveness through the original borrowing future.
    Probe { id: u64, token: u64, by: u64 },
    /// Reply to one validation probe.
    Confirm { token: u64, ok: bool },
    /// Request teardown of a stalled READ.
    CloseRead { id: u64 },
}

fn put_region(dst: &mut &mut [u8], region: Region) {
    dst.put_u64(region.arena);
    dst.put_u64(region.offset);
    dst.put_u64(region.len);
    dst.put_u64(region.grant);
}

fn get_region(src: &mut &[u8]) -> Region {
    Region {
        arena: src.get_u64(),
        offset: src.get_u64(),
        len: src.get_u64(),
        grant: src.get_u64(),
    }
}

// Only an RPC snapshot containing a reserved route needs re-encoding.
#[cold]
fn write_application_fields(dst: &mut &mut [u8], metadata: &AppMetadata) -> CodecResult<()> {
    rmp_serde::encode::write_named(dst, metadata)?;
    Ok(())
}

impl Descriptor {
    /// Number of bytes required for this header, excluding inline payload.
    #[inline]
    pub fn header_len(&self) -> CodecResult<usize> {
        Ok(match self {
            Self::Submit {
                template,
                request:
                    Submission {
                        service_level,
                        shared,
                        memory,
                        metadata,
                        ..
                    },
            } => {
                if *service_level > 15 || *template > u16::from(u8::MAX) {
                    return Err(CodecErrorKind::InvalidArgument.into());
                }
                let mut fixed = 32 + usize::from(shared.is_some()) * REGION_BYTES;
                let len = metadata.encoded_len();
                if len != 0 {
                    fixed += size_of::<u16>() + len;
                }
                match memory {
                    None => fixed,
                    Some(m) => fixed + extension(m.read.len(), m.write.len(), m.body.len())?,
                }
            }
            Self::RxGroup { parts, .. } => {
                if !(2..=IPC_REGIONS).contains(&parts.len()) {
                    return Err(CodecErrorKind::InvalidArgument.into());
                }
                24 + 8 * parts.len()
            }
            Self::SharedReply { .. } | Self::RxReply { .. } | Self::Probe { .. } => 32,
            _ => 16,
        })
    }

    /// Writes only the header into caller-owned scratch storage. The caller
    /// publishes it followed by exactly `payload` inline bytes.
    #[inline]
    pub fn encode<'a>(&self, payload: usize, scratch: &'a mut [u8]) -> CodecResult<&'a [u8]> {
        let head = self.header_len()?;
        check(head - PREFIX, payload)?;
        let scratch = scratch
            .get_mut(..head)
            .ok_or(CodecErrorKind::InvalidArgument)?;
        let mut dst = &mut scratch[PREFIX..];
        let (op, options, template) = match *self {
            Self::Submit {
                template,
                request:
                    Submission {
                        id,
                        connect_by,
                        service_level,
                        traffic_class,
                        parent_deadline: deadline,
                        shared,
                        ref memory,
                        ref metadata,
                    },
            } => {
                dst.put_u64(id);
                dst.put_u64(connect_by);
                dst.put_u64(deadline.unwrap_or_default());
                let mut options = service_level << SL_SHIFT;
                if deadline.is_some() {
                    options |= DEADLINE;
                }
                if let Some(m) = memory {
                    options |= MEMORY;
                    dst.put_u16(m.read.len() as u16);
                    dst.put_u16(m.write.len() as u16);
                    dst.put_u16(m.body.len() as u16);
                    dst.put_u16(0);
                    dst.put_u64(m.charge);
                }
                if let Some(region) = shared {
                    options |= SHARED;
                    put_region(&mut dst, region);
                }
                if let Some(m) = memory {
                    for &region in m.read.iter().chain(&m.write).chain(&m.body) {
                        put_region(&mut dst, region);
                    }
                }
                // Metadata is the last field in the pre-sized descriptor.
                if !dst.is_empty() {
                    options |= METADATA;
                    let len = dst.len() - size_of::<u16>();
                    dst.put_u16(len as u16);
                    let bytes = metadata.header_bytes();
                    if bytes.len() == len {
                        dst.put_slice(bytes);
                    } else {
                        write_application_fields(&mut dst, metadata)?;
                    }
                }
                (SUBMIT, options, u16::from(traffic_class) << 8 | template)
            }
            Self::Reply { id, header } => {
                dst.put_u64(id);
                (REPLY, header.options(), 0)
            }
            Self::SharedReply {
                id,
                header,
                grant,
                len,
            } => {
                dst.put_u64(id);
                dst.put_u64(grant);
                dst.put_u32(len);
                dst.put_u32(0);
                (SHARED_REPLY, header.options(), 0)
            }
            Self::RxGroup {
                id,
                header,
                generation,
                ref parts,
            } => {
                dst.put_u64(id);
                dst.put_u64(generation);
                for part in parts {
                    dst.put_u32(part.slot);
                    dst.put_u32(part.len);
                }
                (RX_GROUP, header.options(), parts.len() as u16)
            }
            Self::RxReply {
                id,
                header,
                generation,
                slot,
                len,
            } => {
                dst.put_u64(id);
                dst.put_u64(generation);
                dst.put_u32(slot);
                dst.put_u32(len);
                (RX_REPLY, header.options(), 0)
            }
            Self::Probe { id, token, by } => {
                dst.put_u64(id);
                dst.put_u64(token);
                dst.put_u64(by);
                (PROBE, 0, 0)
            }
            Self::Confirm { token, ok } => {
                dst.put_u64(token);
                (CONFIRM, u8::from(ok), 0)
            }
            Self::CloseRead { id } => {
                dst.put_u64(id);
                (CLOSE_READ, 0, 0)
            }
            Self::Cancel { id } => {
                dst.put_u64(id);
                (CANCEL, 0, 0)
            }
        };
        debug_assert!(dst.is_empty());
        if payload != 0 && !matches!(op, SUBMIT | REPLY) {
            return Err(CodecErrorKind::InvalidArgument.into());
        }
        let mut prefix = &mut scratch[..PREFIX];
        prefix.put_u8(op);
        prefix.put_u8(options);
        prefix.put_u16(template);
        prefix.put_u32(payload as u32);
        Ok(&scratch[..head])
    }
}

/// Decode one operation in FIFO order, accepting ordinary named controls and
/// fixed descriptors. A partial frame consumes no bytes.
#[inline]
pub fn decode_frame<T>(input: &mut BytesMut) -> CodecResult<Option<(T, Bytes)>>
where
    T: DeserializeOwned + From<Descriptor>,
{
    Ok(parse_frame(input)?.map(|(item, body)| (item, take_payload(input, body.start, body.len()))))
}

/// Parse the next complete frame without consuming it. The range identifies
/// the payload inside `input`; its end is the number of bytes in the frame.
/// A receiver can copy a short payload or retain a slice of a longer one.
#[inline]
pub fn parse_frame<T>(input: &mut BytesMut) -> CodecResult<Option<(T, std::ops::Range<usize>)>>
where
    T: DeserializeOwned + From<Descriptor>,
{
    if input.len() < PREFIX {
        return Ok(None);
    }
    if input[0] < SUBMIT {
        return parse_control(input);
    }

    let mut prefix = &input[..PREFIX];
    let op = prefix.get_u8();
    let options = prefix.get_u8();
    let template = prefix.get_u16();
    let payload = prefix.get_u32() as usize;
    let mut counts = None;
    let mut metadata_len = 0;
    let head = match op {
        SUBMIT => {
            let regions = usize::from(options & SHARED != 0);
            let mut size = 32 + regions * REGION_BYTES;
            if options & MEMORY != 0 {
                check(size - PREFIX, payload)?;
                if input.len() < 40 {
                    return Ok(None);
                }
                let mut src = &input[32..40];
                let read = src.get_u16() as usize;
                let write = src.get_u16() as usize;
                let body = src.get_u16() as usize;
                if src.get_u16() != 0 {
                    return Err(CodecErrorKind::InvalidFrame.into());
                }
                size += extension(read, write, body)?;
                counts = Some((read, write, body));
            }
            if options & METADATA != 0 {
                check(size - PREFIX + size_of::<u16>(), payload)?;
                let Some(mut length) = input.get(size..size + size_of::<u16>()) else {
                    return Ok(None);
                };
                let len = usize::from(length.get_u16());
                if !(1..=AppMetadata::MAX_ENCODED_LEN).contains(&len) {
                    return Err(CodecErrorKind::InvalidFrame.into());
                }
                metadata_len = size_of::<u16>() + len;
            }
            size
        }
        REPLY if template == 0 => 16,
        RX_GROUP if (2..=IPC_REGIONS as u16).contains(&template) && payload == 0 => {
            24 + 8 * usize::from(template)
        }
        SHARED_REPLY | RX_REPLY if template == 0 && payload == 0 => 32,
        PROBE if template == 0 && options == 0 && payload == 0 => 32,
        CONFIRM if template == 0 && options <= 1 && payload == 0 => 16,
        CANCEL | CLOSE_READ if template == 0 && options == 0 && payload == 0 => 16,
        _ => return Err(CodecErrorKind::InvalidFrame.into()),
    };
    let payload_start = head + metadata_len;
    check(payload_start - PREFIX, payload)?;
    if !complete(input, payload_start + payload) {
        return Ok(None);
    }

    let mut src = &input[PREFIX..head];
    let id = src.get_u64();
    let reply_header = || ReplyHeader::from_options(options).ok_or(CodecErrorKind::InvalidFrame);
    let item = match op {
        SUBMIT => {
            let connect_by = src.get_u64();
            let deadline = src.get_u64();
            if options & DEADLINE == 0 && deadline != 0 {
                return Err(CodecErrorKind::InvalidFrame.into());
            }
            // Validate the extension before allocating any memory-region lists.
            let metadata = if metadata_len != 0 {
                let bytes = &input[head + size_of::<u16>()..payload_start];
                AppMetadata::decode_canonical(bytes).ok_or(CodecErrorKind::InvalidFrame)?
            } else {
                AppMetadata::new()
            };
            let spaces = counts.map(|(r, w, b)| {
                src.advance(8);
                (r, w, b, src.get_u64())
            });
            let [traffic_class, index] = template.to_be_bytes();
            Descriptor::Submit {
                template: u16::from(index),
                request: Submission {
                    id,
                    connect_by,
                    service_level: options >> SL_SHIFT,
                    traffic_class,
                    metadata,
                    parent_deadline: (options & DEADLINE != 0).then_some(deadline),
                    shared: (options & SHARED != 0).then(|| get_region(&mut src)),
                    memory: spaces.map(|(r, w, b, charge)| {
                        Box::new(Memory {
                            read: (0..r).map(|_| get_region(&mut src)).collect(),
                            write: (0..w).map(|_| get_region(&mut src)).collect(),
                            body: (0..b).map(|_| get_region(&mut src)).collect(),
                            charge,
                        })
                    }),
                },
            }
        }
        RX_GROUP => Descriptor::RxGroup {
            id,
            header: reply_header()?,
            generation: src.get_u64(),
            parts: (0..template)
                .map(|_| ruapc_bufpool::managed::rx::Part {
                    slot: src.get_u32(),
                    len: src.get_u32(),
                })
                .collect(),
        },
        RX_REPLY => Descriptor::RxReply {
            id,
            header: reply_header()?,
            generation: src.get_u64(),
            slot: src.get_u32(),
            len: src.get_u32(),
        },
        REPLY => Descriptor::Reply {
            id,
            header: reply_header()?,
        },
        SHARED_REPLY => {
            let grant = src.get_u64();
            let len = src.get_u32();
            if src.get_u32() != 0 {
                return Err(CodecErrorKind::InvalidFrame.into());
            }
            Descriptor::SharedReply {
                id,
                header: reply_header()?,
                grant,
                len,
            }
        }
        CANCEL => Descriptor::Cancel { id },
        PROBE => Descriptor::Probe {
            id,
            token: src.get_u64(),
            by: src.get_u64(),
        },
        CONFIRM => Descriptor::Confirm {
            token: id,
            ok: options == 1,
        },
        CLOSE_READ => Descriptor::CloseRead { id },
        _ => unreachable!("validated descriptor opcode"),
    };
    debug_assert!(src.is_empty());
    Ok(Some((item.into(), payload_start..payload_start + payload)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BODY_CHUNK_SIZE;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    enum Control {
        Named {
            id: u64,
        },
        #[serde(skip)]
        Fixed(Descriptor),
    }

    impl From<Descriptor> for Control {
        fn from(value: Descriptor) -> Self {
            Self::Fixed(value)
        }
    }

    fn submit(shared: Option<Region>) -> Descriptor {
        Descriptor::Submit {
            template: u16::from(u8::MAX),
            request: Submission {
                id: u64::MAX,
                connect_by: 0x1020_3040,
                service_level: 0,
                traffic_class: 0,
                parent_deadline: Some(0),
                shared,
                memory: None,
                metadata: AppMetadata::new(),
            },
        }
    }

    fn roundtrip(item: Descriptor, head_len: usize, data: &[u8]) {
        assert_eq!(item.header_len().unwrap(), head_len);
        let mut scratch = vec![0xff; head_len];
        let header = item.encode(data.len(), &mut scratch).unwrap();
        assert_eq!(header.len(), head_len);
        let frame = [header, data].concat();
        let named = Control::Named { id: 3 };
        let next = crate::ipc::header(&named, 0).unwrap();
        for split in 0..frame.len() {
            let mut buf = BytesMut::from(&frame[..split]);
            assert!(decode_frame::<Control>(&mut buf).unwrap().is_none());
            assert_eq!(buf, frame[..split]);
            buf.extend_from_slice(&frame[split..]);
            buf.extend_from_slice(&next);
            let (decoded, body) = decode_frame::<Control>(&mut buf).unwrap().unwrap();
            assert_eq!(decoded, Control::Fixed(item.clone()));
            assert_eq!(body, data);
            let (decoded, body) = decode_frame::<Control>(&mut buf).unwrap().unwrap();
            assert_eq!(decoded, named);
            assert!(body.is_empty() && buf.is_empty());
        }
    }

    #[test]
    fn submit_packs_qos_without_truncating_the_template_or_flags() {
        let mut scratch = [0; INLINE_DESCRIPTOR];
        for (slot, sl, tc) in [(0, 0, 255), (71, 3, 104), (255, 15, 0), (255, 15, 255)] {
            let mut item = submit(None);
            let Descriptor::Submit { template, request } = &mut item else {
                unreachable!()
            };
            *template = slot;
            request.service_level = sl;
            request.traffic_class = tc;
            let header = item.encode(0, &mut scratch).unwrap();
            assert_eq!(&header[..4], &[SUBMIT, sl << 4 | DEADLINE, tc, slot as u8]);
            roundtrip(item, 32, b"");
        }
        for (slot, sl) in [(256, 0), (u16::MAX, 15), (0, 16), (1, 255)] {
            let mut item = submit(None);
            let Descriptor::Submit { template, request } = &mut item else {
                unreachable!()
            };
            *template = slot;
            request.service_level = sl;
            assert_eq!(
                item.encode(0, &mut scratch).unwrap_err().kind,
                CodecErrorKind::InvalidArgument,
            );
        }
    }

    #[test]
    fn metadata_is_per_submission_and_omitted_completely_when_empty() {
        let plain = submit(None);
        let mut tagged = plain.clone();
        let Descriptor::Submit { request, .. } = &mut tagged else {
            unreachable!()
        };
        request.metadata.insert("trace", [0xff; 16]).unwrap();
        let map = rmp_serde::to_vec_named(&request.metadata).unwrap();
        let mut scratch = [0; INLINE_DESCRIPTOR];
        let head = tagged.encode(3, &mut scratch).unwrap();
        assert_eq!(head[1], DEADLINE | METADATA);
        assert_eq!(&head[32..34], &(map.len() as u16).to_be_bytes());
        assert_eq!(&head[34..], map);
        let mut bytes = BytesMut::from(head);
        bytes.extend_from_slice(b"one");
        let head = plain.encode(3, &mut scratch).unwrap();
        assert_eq!(head.len(), 32);
        assert_eq!(head[1], DEADLINE);
        assert_eq!(head[0], SUBMIT);
        assert_eq!(&head[2..], &bytes[2..32]);
        bytes.extend_from_slice(head);
        bytes.extend_from_slice(b"two");
        let (op, body) = decode_frame::<Control>(&mut bytes).unwrap().unwrap();
        assert_eq!(op, Control::Fixed(tagged.clone()));
        assert_eq!(body, b"one"[..]);
        let (op, body) = decode_frame::<Control>(&mut bytes).unwrap().unwrap();
        assert_eq!(op, Control::Fixed(plain));
        assert_eq!(body, b"two"[..]);
        assert!(bytes.is_empty());
        roundtrip(tagged, 34 + map.len(), b"one");
    }

    #[test]
    fn submission_from_a_wire_snapshot_only_encodes_application_fields() {
        for count in [0, 1, 15, AppMetadata::MAX_ENTRIES] {
            let mut meta = crate::MsgMeta::default();
            for i in 0..count {
                meta.metadata.insert(&format!("k{i}"), [i as u8]).unwrap();
            }
            let mut plain = submit(None);
            let Descriptor::Submit { request, .. } = &mut plain else {
                unreachable!()
            };
            request.metadata = meta.metadata.clone();
            meta.set_parent_msgid(0);
            let mut routed = submit(None);
            let Descriptor::Submit { request, .. } = &mut routed else {
                unreachable!()
            };
            request.metadata = meta.metadata;
            let len = plain.header_len().unwrap();
            assert_eq!(routed.header_len().unwrap(), len);
            assert_eq!(
                routed.encode(3, &mut vec![0; len]).unwrap(),
                plain.encode(3, &mut vec![0; len]).unwrap()
            );
        }
    }

    #[test]
    fn metadata_follows_all_regions_and_preserves_the_inline_tail() {
        let region = Region {
            arena: 3,
            offset: 7,
            len: 12,
            grant: 19,
        };
        let mut item = submit(Some(region));
        let Descriptor::Submit { request, .. } = &mut item else {
            unreachable!()
        };
        request.memory = Some(Box::new(Memory {
            read: vec![region],
            write: vec![region, region],
            charge: 7,
            body: Vec::new(),
        }));
        request.service_level = 15;
        request.traffic_class = 104;
        request.metadata.insert("b+tag~v1", "two").unwrap();
        request.metadata.insert("a", [0, 255]).unwrap();
        let map = rmp_serde::to_vec_named(&request.metadata).unwrap();
        let length = 32 + 16 + 4 * REGION_BYTES + 2 + map.len();
        let mut scratch = vec![0; length];
        assert!(item.encode(0, &mut scratch[..length - 1]).is_err());
        let head = item.encode(0, &mut scratch).unwrap();
        assert_eq!(head[1], 0xf0 | DEADLINE | SHARED | MEMORY | METADATA);
        assert!(head.ends_with(&map));
        roundtrip(item, length, b"tail");
    }

    #[test]
    fn segmented_submission_admits_only_after_the_complete_metadata_map() {
        use crate::ipc::{Body, BodyDecoder, segmented_header};

        let mut item = submit(None);
        let Descriptor::Submit { request, .. } = &mut item else {
            unreachable!()
        };
        request.metadata.insert("trace", [0, 255]).unwrap();
        let mut scratch = [0; INLINE_DESCRIPTOR];
        let len = BODY_CHUNK_SIZE + 1;
        let header = segmented_header(item.encode(0, &mut scratch).unwrap(), len).unwrap();
        let expected = Control::Fixed(item);
        let mut decoder = BodyDecoder::<Control, ()>::default();
        let mut input = BytesMut::new();
        for byte in &header[..header.len() - 1] {
            input.put_u8(*byte);
            assert!(
                decoder
                    .next_frame(&mut input, |_, _| panic!("early admission"))
                    .unwrap()
                    .is_none()
            );
        }
        input.put_u8(*header.last().unwrap());
        input.resize(input.len() + len, 0x5a);
        let (decoded, Body::Segmented(parts, ())) = decoder
            .next_frame(&mut input, |op, bytes| {
                assert_eq!(op, &expected);
                assert_eq!(bytes, len);
                Ok(Some(()))
            })
            .unwrap()
            .unwrap()
        else {
            panic!("expected a segmented body")
        };
        assert_eq!(decoded, expected);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].len(), BODY_CHUNK_SIZE);
        assert_eq!(&parts[1][..], &[0x5a]);
        assert!(input.is_empty());
    }

    #[test]
    fn invalid_metadata_is_rejected_without_consuming_the_next_frame() {
        let mut scratch = [0; INLINE_DESCRIPTOR];
        let mut prefix = BytesMut::from(submit(None).encode(0, &mut scratch).unwrap());
        prefix[1] |= METADATA;
        let next = Descriptor::Cancel { id: 8 }
            .encode(0, &mut scratch)
            .unwrap();
        let mut oversized = b"\x81\xa1k\xc5\x10\x01".to_vec();
        oversized.resize(oversized.len() + AppMetadata::MAX_VALUE_LEN + 1, 1);
        for bytes in [
            &b""[..],
            b"\x80",                           // Empty metadata must be omitted.
            b"\x81\xa1k\xc4\x01",              // Truncated value in a complete field.
            b"\x81\xa1k\xc4\x00\xc0",          // Trailing value.
            b"\x81\xa1k\xc4\x00\xc5",          // Partial trailing marker.
            b"\xde\x00\x01\xa1k\xc4\x00",      // Non-minimal map header.
            b"\x81\xa1k\xc5\x00\x00",          // Non-minimal binary header.
            b"\x81\xa1A\xc4\x00",              // Invalid key.
            b"\x82\xa1k\xc4\x00\xa1k\xc4\x00", // Duplicate.
            b"\x82\xa1z\xc4\x00\xa1a\xc4\x00", // Unsorted.
            b"\x81\xd9\x01k\xc4\x00",          // Non-minimal key length.
            b"\x81\xa1k\xa1x",                 // A string instead of binary.
            &oversized,
        ] {
            let mut input = prefix.clone();
            input.put_u16(bytes.len() as u16);
            input.extend_from_slice(bytes);
            input.extend_from_slice(next);
            let before = input.clone();
            assert_eq!(
                decode_frame::<Control>(&mut input).unwrap_err().kind,
                CodecErrorKind::InvalidFrame
            );
            assert_eq!(input, before);
        }
        // No body or map bytes are needed to reject an invalid declared size.
        let mut oversized = prefix.clone();
        oversized.put_u16(AppMetadata::MAX_ENCODED_LEN as u16 + 1);
        assert_eq!(
            parse_frame::<Control>(&mut oversized).unwrap_err().kind,
            CodecErrorKind::InvalidFrame
        );
        prefix[4..8].copy_from_slice(&(BODY_CHUNK_SIZE as u32 + 1).to_be_bytes());
        assert!(parse_frame::<Control>(&mut prefix).is_err());
    }

    #[test]
    fn named_submissions_default_and_roundtrip_the_same_map() {
        let Descriptor::Submit { mut request, .. } = submit(None) else {
            unreachable!()
        };
        let legacy = serde_json::json!({
            "id": request.id,
            "connect_by": request.connect_by,
            "parent_deadline": 0,
        });
        let encoded = rmp_serde::to_vec_named(&request).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<serde_json::Value>(&encoded).unwrap(),
            legacy
        );
        assert_eq!(
            rmp_serde::from_slice::<Submission>(&encoded).unwrap(),
            request
        );
        request.service_level = 3;
        request.traffic_class = 104;
        request.metadata.insert("key", [0, 0xff]).unwrap();
        let encoded = rmp_serde::to_vec_named(&request).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<Submission>(&encoded).unwrap(),
            request
        );
    }

    #[test]
    fn fixed_inline_body_limit_matches_named_frames() {
        let request = submit(None);
        let mut scratch = [0; INLINE_DESCRIPTOR];
        let header = request.encode(BODY_CHUNK_SIZE, &mut scratch).unwrap();
        let mut input = BytesMut::from(header);
        input.resize(header.len() + BODY_CHUNK_SIZE, 0xab);
        let (op, body) = decode_frame::<Control>(&mut input).unwrap().unwrap();
        assert_eq!(op, Control::Fixed(request.clone()));
        assert_eq!(body.len(), BODY_CHUNK_SIZE);
        assert!(input.is_empty());

        let over = BODY_CHUNK_SIZE + 1;
        input.extend_from_slice(&header[..PREFIX]);
        input[4..8].copy_from_slice(&(over as u32).to_be_bytes());
        assert!(decode_frame::<Control>(&mut input).is_err());
        assert_eq!(input.len(), PREFIX);
        assert!(request.encode(over, &mut scratch).is_err());
    }

    #[test]
    fn reply_header_keeps_wire_options_and_unknown_bits() {
        // A MessagePack framework error from a newer peer with extension bit 7.
        let bytes = [0x81, 0x8e, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42];
        let mut input = BytesMut::from(bytes.as_slice());
        let (Control::Fixed(Descriptor::Reply { id, header }), _) =
            decode_frame(&mut input).unwrap().unwrap()
        else {
            panic!("expected an inline reply")
        };
        let meta = header.into_meta(id);
        assert!(meta.is_rsp() && !meta.is_req() && meta.is_framework_error());
        assert_eq!(meta.payload_format(), crate::PayloadFormat::MessagePack);
        let reply = Descriptor::Reply {
            id: meta.msgid,
            header: meta.reply_header().unwrap(),
        };
        assert_eq!(reply.encode(0, &mut [0; 16]).unwrap(), bytes);
    }

    #[test]
    fn all_reply_descriptors_require_an_unambiguous_response_direction() {
        for op in [REPLY, SHARED_REPLY, RX_REPLY] {
            for flags in [0, 1, 3, 4, 0xff] {
                let mut input = BytesMut::zeroed(32);
                input[0] = op;
                input[1] = flags;
                let before = input.clone();
                assert_eq!(
                    decode_frame::<Control>(&mut input).unwrap_err().kind,
                    CodecErrorKind::InvalidFrame
                );
                assert_eq!(input, before);
            }
        }
    }

    #[test]
    fn fixed_and_named_frames_share_boundaries_at_every_fragment() {
        let source = Region {
            arena: 1,
            offset: 2,
            len: 3,
            grant: 4,
        };
        let target = Region {
            arena: 9,
            offset: 10,
            len: 11,
            grant: 12,
        };
        roundtrip(
            Descriptor::Probe {
                id: 0,
                token: 1,
                by: u64::MAX,
            },
            32,
            b"",
        );
        roundtrip(
            Descriptor::Confirm {
                token: 3,
                ok: false,
            },
            16,
            b"",
        );
        roundtrip(Descriptor::Confirm { token: 4, ok: true }, 16, b"");
        roundtrip(Descriptor::CloseRead { id: 0 }, 16, b"");
        let mut request = submit(Some(source));
        let Descriptor::Submit {
            request: Submission { memory, .. },
            ..
        } = &mut request
        else {
            unreachable!()
        };
        *memory = Some(Box::new(Memory {
            body: vec![],
            read: vec![source, target],
            write: vec![target],
            charge: 7,
        }));
        roundtrip(request, 176, b"suffix");
        roundtrip(submit(None), 32, b"tiny");
        roundtrip(submit(Some(source)), 64, b"tail");

        let header = ReplyHeader::new(
            crate::PayloadFormat::MessagePack,
            crate::ReplyKind::Application,
        );
        roundtrip(Descriptor::Reply { id: 0, header }, 16, b"reply");
        roundtrip(
            Descriptor::RxReply {
                id: 8,
                header,
                generation: 9,
                slot: 4096,
                len: 15,
            },
            32,
            b"",
        );
        roundtrip(
            Descriptor::RxGroup {
                id: 9,
                header,
                generation: 14,
                parts: vec![
                    ruapc_bufpool::managed::rx::Part {
                        slot: 2,
                        len: 4 << 20,
                    },
                    ruapc_bufpool::managed::rx::Part {
                        slot: u32::MAX,
                        len: 15,
                    },
                ],
            },
            40,
            b"",
        );
        roundtrip(Descriptor::Cancel { id: 12 }, 16, b"");
        roundtrip(
            Descriptor::SharedReply {
                id: 3,
                header,
                grant: u64::MAX,
                len: 17,
            },
            32,
            b"",
        );
    }

    #[test]
    fn a_submission_can_carry_full_body_and_attachment_vectors() {
        let regions: Vec<_> = (0..IPC_REGIONS as u64)
            .map(|i| Region {
                arena: 1,
                offset: i << 14,
                len: i + 1,
                grant: 0,
            })
            .collect();
        let mut item = submit(None);
        let Descriptor::Submit { request, .. } = &mut item else {
            unreachable!()
        };
        request.memory = Some(Box::new(Memory {
            write: regions.iter().rev().copied().collect(),
            body: (0..IPC_REGIONS as u64)
                .map(|arena| Region {
                    arena: 2 + arena,
                    offset: 0,
                    len: crate::BODY_CHUNK_SIZE as u64,
                    grant: 4,
                })
                .collect(),
            read: regions,
            charge: 1 << 32,
        }));
        request.metadata.insert("a", [0; 4096]).unwrap();
        request.metadata.insert("b", [0; 4085]).unwrap();
        let len = 32 + 16 + 3 * IPC_REGIONS * REGION_BYTES + 2 + AppMetadata::MAX_ENCODED_LEN;
        assert_eq!(item.header_len().unwrap(), len);
        assert!(len - PREFIX <= crate::ipc::MAX_CONTROL);
        let mut scratch = vec![0; len];
        let head = item.encode(0, &mut scratch).unwrap();
        assert_eq!(head.len(), len);
        let split = head.len() - 1;
        let mut input = BytesMut::from(&head[..split]);
        assert!(decode_frame::<Control>(&mut input).unwrap().is_none());
        input.extend_from_slice(&head[split..]);
        let (decoded, payload) = decode_frame::<Control>(&mut input).unwrap().unwrap();
        assert_eq!(decoded, Control::Fixed(item));
        assert!(payload.is_empty());
        assert!(input.is_empty());
    }

    #[test]
    fn region_counts_are_checked_before_allocation_or_consumption() {
        let mut request = submit(None);
        let Descriptor::Submit {
            request: Submission { memory, .. },
            ..
        } = &mut request
        else {
            unreachable!()
        };
        *memory = Some(Box::default());
        let mut scratch = [0; INLINE_DESCRIPTOR];
        assert!(request.encode(0, &mut scratch[..47]).is_err());
        let head = request.encode(0, &mut scratch).unwrap();
        for index in [32, 34, 36, 38] {
            let mut input = BytesMut::from(head);
            input[index..index + 2].copy_from_slice(&(IPC_REGIONS as u16 + 1).to_be_bytes());
            let before = input.clone();
            assert!(decode_frame::<Control>(&mut input).is_err());
            assert_eq!(before, input);
        }
    }

    #[test]
    fn malformed_descriptors_do_not_consume_or_overread_the_stream() {
        let mut scratch = [0; INLINE_DESCRIPTOR];
        let cancel = Descriptor::Cancel { id: 7 };
        let reply = Descriptor::SharedReply {
            id: 1,
            header: ReplyHeader::new(crate::PayloadFormat::Json, crate::ReplyKind::Application),
            grant: 8,
            len: 20,
        };
        assert!(cancel.encode(1, &mut scratch).is_err());
        assert!(reply.encode(1, &mut scratch).is_err());
        for (desc, index, byte) in [
            (cancel.clone(), 0, 0xff),
            (cancel.clone(), 1, 1),
            (cancel.clone(), 2, 1),
            (cancel.clone(), 7, 1),
            (reply.clone(), 7, 1),
            (reply.clone(), 31, 1),
            (submit(None), 4, 0xff),
        ] {
            let mut bytes = BytesMut::from(desc.encode(0, &mut scratch).unwrap());
            bytes[index] = byte;
            let before = bytes.clone();
            assert!(decode_frame::<Control>(&mut bytes).is_err());
            assert_eq!(bytes, before);
        }
    }
}
