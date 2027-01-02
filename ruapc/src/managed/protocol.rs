use std::{
    io,
    time::{Duration, Instant},
};

use crate::{CopyOp, Endpoint, Error, ErrorKind, MsgMeta, Result};
pub(super) use Control::Op;
use bytes::Bytes;
use ruapc_bufpool::managed::Region;
use ruapc_wire::EncodePayload;
pub(super) use ruapc_wire::ipc::{Descriptor, Submission};
use ruapc_wire::{MethodName, PayloadFormat, ReplyHeader, ReplyKind};
use serde::{Deserialize, Serialize};

pub(super) const HELLO: &[u8; 8] = b"RUAIPC22";
/// A successful callback READ has an empty inline response. Failures use Control::Failed.
pub(super) const READ_ACK: ReplyHeader =
    ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::Application);
pub(super) type ProcessNonce = [u8; 16];
pub(super) const HANDSHAKE: Duration = Duration::from_secs(5);
pub(super) const MAX_CALLS: usize = 4096;
pub(super) const SLOT_BYTES: usize = 64 * 1024;
pub(super) const SHARE_AT: usize = 4 * 1024;
// Inline replies still need a demultiplexing copy. For short SENDs copying
// through the ring was cheaper than a second grant transaction.
#[cfg(feature = "rdma")]
pub(super) const SHARE_SEND_REPLY_AT: usize = 64 * 1024;
// A request awaiting a reverse call must never tie up its application's pool.
pub(super) const MAX_STAGING: usize = (u32::MAX as usize).saturating_add(1 + (64 << 20));
pub(super) const STAGING_IDLE: Duration = Duration::from_secs(30);
// The daemon chooses the QP and writes the frame header after publication.
pub(super) const HEADROOM: usize = 256;

// Both processes derive the same payload offset from the immutable map.
// Keep the existing reservation for small maps. Beyond it allow 128 bytes
// for framing, the method and the widest ordinary routing fields. A longer
// method or attachments can still use the copying fallback.
pub(crate) fn request_headroom(metadata: &crate::Metadata) -> usize {
    HEADROOM.max(128 + metadata.encoded_len())
}

// A few bytes of framing can push a large request into a 4x larger slab.
// Keep a short overflow in the ring for the final rendezvous region.
pub(super) const MIN_SPLIT: usize = 256 << 10;
const BASE_TAIL: usize = 4096;

// Move the extra prefix bytes to the tail allowance. This preserves
// the payload size at which a large slab must be promoted (even for a
// length-prefixed value filling a slab). At most 12,160 bytes per call.
pub(super) fn tail_limit(headroom: usize) -> usize {
    BASE_TAIL + (headroom - HEADROOM)
}

// Charge at least one slot, limiting both outstanding work and
// the aggregate serialized payload retained by the data workers.
pub(super) fn request_slots(bytes: usize) -> u32 {
    if bytes as u64 > ruapc_wire::MAX_BODY_BYTES {
        return (MAX_CALLS + 1) as u32;
    }
    // Up to 64 MiB retain the existing small-call weights. Larger bodies
    // pay a slot per additional block, leaving room for nested progress.
    const SMALL: usize = 64 << 20;
    (bytes.min(SMALL).div_ceil(SLOT_BYTES).max(1)
        + bytes
            .saturating_sub(SMALL)
            .div_ceil(ruapc_wire::BODY_CHUNK_SIZE)) as u32
}

// Derive admission from the received descriptors. The SDK charges the length
// measured by its serializer. The claim verifies membership and exact lengths.
#[cfg(any(feature = "rdma", test))]
pub(super) fn request_len(
    shared: Option<(&Region, &crate::Metadata)>,
    body: &[Region],
    inline: usize,
) -> Result<usize> {
    if let Some((last, full)) = body.split_last() {
        let chunk = ruapc_wire::BODY_CHUNK_SIZE as u64;
        if body.len() < 2
            || body.len() > crate::MAX_REGIONS
            || inline != 0
            || shared.is_some()
            || last.grant == 0
            || last.len == 0
            || last.len > chunk
            || full
                .iter()
                .any(|region| region.len != chunk || region.grant != last.grant)
        {
            return Err(invalid("invalid shared body vector"));
        }
        return usize::try_from(full.len() as u64 * chunk + last.len).map_err(invalid);
    }
    let Some((region, metadata)) = shared else {
        return (inline as u64 <= ruapc_wire::MAX_BODY_BYTES)
            .then_some(inline)
            .ok_or_else(|| invalid("request exceeds the maximum encoded body length"));
    };
    let headroom = request_headroom(metadata);
    if inline > tail_limit(headroom)
        || (inline != 0 && region.len < MIN_SPLIT as u64)
        || region.grant == 0
        || region.len <= headroom as u64
        || region.len > ruapc_wire::frame::MAX_MSG_SIZE as u64
    {
        return Err(invalid("invalid shared payload descriptor"));
    }
    let len = region.len as usize - headroom + inline;
    if len > ruapc_wire::frame::MAX_MSG_SIZE {
        return Err(invalid("shared payload exceeds IPC limit"));
    }
    Ok(len)
}

// Both processes run on the same node. Include IPC queuing in the budget,
// without depending on wall-clock adjustments or the representation of Instant.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) struct Deadline(pub(super) u64);

fn now_ns() -> u64 {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

// Sample the IPC clock first so translation can only shorten a budget, even
// if this task is preempted between reads. One pair translates every deadline
// derived from the same local call start.
pub(super) struct ClockSample {
    pub(super) instant: Instant,
    wire_ns: u64,
}

impl ClockSample {
    pub(super) fn now() -> Self {
        let wire_ns = now_ns();
        Self {
            instant: Instant::now(),
            wire_ns,
        }
    }

    pub(super) fn deadline(&self, end: Instant) -> Deadline {
        let remaining = end.saturating_duration_since(self.instant);
        Deadline(
            self.wire_ns
                .saturating_add(remaining.as_nanos().try_into().unwrap_or(u64::MAX)),
        )
    }
}

impl Deadline {
    #[cfg(any(feature = "rdma", test))]
    pub(super) fn new(end: Instant) -> Self {
        ClockSample::now().deadline(end)
    }

    // Connect admission and worker handoff only need a remaining duration.
    // Compare on the IPC clock directly, including all time spent in transit.
    pub(super) fn remaining(self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(now_ns()))
    }

    pub(super) fn instant(self) -> Instant {
        Instant::now() + self.remaining()
    }
}

// Only complete, immutable peer routes can be installed. Bound both the
// number and size of definitions independently of the IPC frame limit.
// The low byte of the Submit operation data selects a template. The high
// byte carries the traffic class for that particular call.
pub(super) const TEMPLATES: usize = u8::MAX as usize + 1;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Template {
    pub endpoint: Endpoint,
    pub method: MethodName,
    pub timeout: Duration,
    pub max_retries: u32,
    pub use_msgpack: bool,
}

impl Template {
    pub(super) fn fits(endpoint: &Endpoint, method: &str) -> bool {
        endpoint.addrs().len() <= 16 && method.len() <= 256
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum Route {
    Peer(Endpoint),
    Callback(u64),
}

#[derive(Serialize, Deserialize)]
pub(super) struct Call {
    pub request: Submission,
    pub route: Route,
    pub method: MethodName,
    pub timeout: Duration,
    pub max_retries: u32,
    pub use_msgpack: bool,
}

#[derive(Serialize, Deserialize)]
pub(super) struct RxGroup {
    pub generation: u64,
    pub parts: Vec<ruapc_bufpool::managed::rx::Part>,
}

#[derive(Serialize, Deserialize)]
pub(super) enum Control {
    Call(Call),
    Define {
        template: u16,
        spec: Template,
    },
    #[serde(skip)]
    Op(Descriptor),
    Read {
        id: u64,
        token: u64,
        regions: Vec<Region>,
        ops: Vec<CopyOp>,
    },
    Failed {
        id: u64,
        error: Error,
    },
    Callback {
        id: u64,
        token: u64,
        meta: MsgMeta,
        by: Deadline,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        shared: Option<RxGroup>,
    },
    Respond {
        token: u64,
        #[serde(rename = "flags")]
        header: ReplyHeader,
    },
    /// The SDK holds this grant until acceptance by the callback's network path.
    RespondBlocks {
        token: u64,
        id: u64,
        header: ReplyHeader,
        blocks: Vec<Region>,
    },
    /// A local receive decision. The decoder has drained this submission.
    #[cfg(feature = "rdma")]
    #[serde(skip)]
    RejectedSubmission {
        id: u64,
    },
    /// Either side can decline storage for a callback body.
    CallbackOverloaded {
        token: u64,
    },
    RenewIds {
        start: u64,
    },
    Ids {
        start: u64,
    },
}

impl From<Descriptor> for Control {
    fn from(value: Descriptor) -> Self {
        Self::Op(value)
    }
}

pub(super) fn payload(value: &impl Serialize, format: PayloadFormat) -> Result<Bytes> {
    let mut bytes = Vec::new();
    value.encode_payload(format, &mut bytes)?;
    Ok(bytes.into())
}

pub(super) fn invalid(reason: impl ToString) -> Error {
    Error::new(ErrorKind::InvalidArgument, reason.to_string())
}
pub(super) fn configure(
    socket: &std::os::unix::net::UnixStream,
    timeout: Option<Duration>,
) -> io::Result<()> {
    socket.set_nonblocking(timeout.is_none())?;
    socket.set_read_timeout(timeout)?;
    socket.set_write_timeout(timeout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_body_requires_canonical_blocks_and_excludes_other_body_representations() {
        let block = Region {
            arena: 3,
            offset: 0,
            len: ruapc_wire::BODY_CHUNK_SIZE as u64,
            grant: 4,
        };
        let tail = Region {
            offset: block.len,
            len: 3,
            ..block
        };
        assert_eq!(
            request_len(None, &[block, tail], 0).unwrap(),
            ruapc_wire::BODY_CHUNK_SIZE + 3
        );
        for (shared, regions, inline) in [
            (None, vec![block], 0),
            (
                Some((&block, &crate::Metadata::new())),
                vec![block, tail],
                0,
            ),
            (None, vec![block, tail], 1),
            (None, vec![tail, block], 0),
            (None, vec![block, Region { grant: 8, ..tail }], 0),
            (None, vec![block; crate::MAX_REGIONS + 1], 0),
        ] {
            assert!(request_len(shared, &regions, inline).is_err());
        }
    }

    #[test]
    fn callback_response_keeps_the_named_flags_byte() {
        let header = ReplyHeader::new(PayloadFormat::MessagePack, ReplyKind::FrameworkError);
        let bytes = b"\x81\xa7Respond\x82\xa5token\x2a\xa5flags\x0e";
        let control = Control::Respond { token: 42, header };
        assert_eq!(rmp_serde::to_vec_named(&control).unwrap(), bytes);
        let Control::Respond {
            token,
            header: decoded,
        } = rmp_serde::from_slice(bytes).unwrap()
        else {
            panic!("expected a callback response");
        };
        assert_eq!(token, 42);
        assert_eq!(decoded, header);
    }

    #[test]
    fn admission_accounts_for_large_payloads_and_empty_controls() {
        assert_eq!(request_slots(0), 1);
        assert_eq!(request_slots(65536), 1);
        assert_eq!(request_slots(65537), 2);
        assert_eq!(request_slots(64 << 20), 1024);
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(request_slots(1 << 32), 2032);
            assert!(request_slots((1 << 32) + 1) as usize > MAX_CALLS);
        }
    }

    #[test]
    fn shared_admission_counts_the_granted_body_and_bounded_tail() {
        let mut region = Region {
            arena: 1,
            offset: 0,
            len: MIN_SPLIT as u64,
            grant: 4,
        };
        let slots = |region: &Region, inline| {
            request_len(Some((region, &crate::Metadata::new())), &[], inline).map(request_slots)
        };
        assert_eq!(slots(&region, HEADROOM).unwrap(), 4);
        assert_eq!(slots(&region, HEADROOM + 1).unwrap(), 5);
        assert!(slots(&region, BASE_TAIL + 1).is_err());
        region.len = 4096;
        assert!(slots(&region, 1).is_err());
        region.grant = 0;
        assert!(slots(&region, 0).is_err());
        region.grant = 4;
        for len in [0, HEADROOM as u64, u64::MAX] {
            region.len = len;
            assert!(slots(&region, 0).is_err());
        }
        region.len = ruapc_wire::frame::MAX_MSG_SIZE as u64;
        assert!(slots(&region, HEADROOM + 1).is_err());
    }

    #[test]
    fn the_map_determines_both_the_prefix_and_the_split_limit() {
        let mut metadata = crate::Metadata::new();
        metadata.insert("a", [0; 123]).unwrap();
        assert_eq!(metadata.encoded_len(), 128);
        assert_eq!(request_headroom(&metadata), HEADROOM);
        metadata.insert("a", [0; 124]).unwrap();
        assert_eq!(request_headroom(&metadata), HEADROOM + 1);
        let metadata = crate::managed::full_metadata();
        let prefix = request_headroom(&metadata);
        let tail = tail_limit(prefix);
        assert_eq!((prefix, tail), (8320, 12160));
        let length = |len: usize, inline| {
            let region = Region {
                arena: 1,
                offset: 0,
                len: len as u64,
                grant: 42,
            };
            request_len(Some((&region, &metadata)), &[], inline)
        };
        assert!(length(prefix, 0).is_err());
        assert_eq!(length(prefix + 1, 0).unwrap(), 1);
        assert!(length(MIN_SPLIT - 1, 1).is_err());
        assert_eq!(
            length(MIN_SPLIT, tail).unwrap(),
            MIN_SPLIT + BASE_TAIL - HEADROOM
        );
        assert!(length(MIN_SPLIT, tail + 1).is_err());
    }

    #[test]
    fn one_clock_sample_preserves_the_spacing_between_parent_and_connect_deadlines() {
        let start = ClockSample::now();
        let parent = start.instant + Duration::from_millis(10);
        let connect = parent + Duration::from_millis(20);
        assert_eq!(
            start.deadline(connect).0 - start.deadline(parent).0,
            20_000_000
        );
        assert_eq!(
            start.deadline(start.instant - Duration::from_millis(1)).0,
            start.wire_ns
        );
    }

    #[test]
    fn relaying_a_monotonic_deadline_cannot_restart_the_timeout() {
        let end = Instant::now() + Duration::from_secs(1);
        let wire = Deadline::new(end);
        let remaining = end.saturating_duration_since(Instant::now());
        assert!(wire.remaining() <= remaining);
        assert!(wire.instant() <= end);
        let expired = Deadline::new(Instant::now() - Duration::from_millis(10));
        assert!(expired.remaining().is_zero());
        assert!(expired.instant() <= Instant::now());
    }
}
