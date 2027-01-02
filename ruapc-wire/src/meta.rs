//! Routing metadata and payload-format selection.

use crate::{AppMetadata, CodecResult, MethodName, app_metadata::header, payload::decode_msgpack};
use ruapc_bufpool::RemoteBufferInfo;
use serde::{Deserialize, Serialize};
use std::{io::Write, ops::Deref};
use thin_vec::ThinVec;

mod plain;
pub(crate) use plain::MAX_PLAIN_OVERHEAD;

// Inline RPCs and the inner message of a body delivery share this attachment limit.
mod read_regions {
    use super::{RemoteBufferInfo, ThinVec};
    use ruapc_memory::MAX_REGIONS;
    use serde::{Deserializer, Serializer, de};
    use std::fmt;

    pub(super) fn serialize<S: Serializer>(
        regions: &[RemoteBufferInfo],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if regions.len() > MAX_REGIONS {
            return Err(serde::ser::Error::custom("too many read regions"));
        }
        serializer.collect_seq(regions)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ThinVec<RemoteBufferInfo>, D::Error> {
        struct Regions;

        impl<'de> de::Visitor<'de> for Regions {
            type Value = ThinVec<RemoteBufferInfo>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "at most {MAX_REGIONS} read regions")
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let count = seq.size_hint().unwrap_or(0);
                if count > MAX_REGIONS {
                    return Err(de::Error::invalid_length(count, &self));
                }
                let mut regions = ThinVec::with_capacity(count);
                while let Some(region) = seq.next_element()? {
                    if regions.len() == MAX_REGIONS {
                        return Err(de::Error::invalid_length(MAX_REGIONS + 1, &self));
                    }
                    regions.push(region);
                }
                Ok(regions)
            }
        }
        deserializer.deserialize_seq(Regions)
    }
}

// The named metadata field and IPC reply descriptors share this byte.
// Preserve unknown bits when forwarding or deriving a response.
const REQUEST: u8 = 1 << 0;
const RESPONSE: u8 = 1 << 1;
const MESSAGE_PACK: u8 = 1 << 2;
const FRAMEWORK_ERROR: u8 = 1 << 3;
const RDMA_PATH_BOUND: u8 = 1 << 4;
const RDMA_PREFER_INGRESS: u8 = 1 << 5;
const RDMA_READ_CREDIT_REQUIRED: u8 = 1 << 6;

/// Flags of the borrowed metadata view for the internal delivery request.
pub(crate) const PATH_MSGPACK_REQUEST: u8 = REQUEST | MESSAGE_PACK | RDMA_PATH_BOUND;

fn set_flag(flags: &mut u8, mask: u8, enabled: bool) {
    if enabled {
        *flags |= mask;
    } else {
        *flags &= !mask;
    }
}

/// Encoding of the RPC payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PayloadFormat {
    Json,
    MessagePack,
}

impl PayloadFormat {
    const fn flag(self) -> u8 {
        match self {
            Self::Json => 0,
            Self::MessagePack => MESSAGE_PACK,
        }
    }

    fn from_flags(flags: u8) -> Self {
        Self::from_use_msgpack(flags & MESSAGE_PACK != 0)
    }

    /// Map the client codec setting to its wire format.
    #[inline]
    pub fn from_use_msgpack(use_msgpack: bool) -> Self {
        if use_msgpack {
            Self::MessagePack
        } else {
            Self::Json
        }
    }
}

/// Whether the response carries the application's result or a runtime error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplyKind {
    /// The handler returned a value or an application error.
    Application,
    /// The runtime generated the error in the response envelope.
    FrameworkError,
}

/// Compact response metadata with the response bit set and the request bit clear.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ReplyHeader(u8);

impl<'de> Deserialize<'de> for ReplyHeader {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::from_options(u8::deserialize(deserializer)?)
            .ok_or_else(|| serde::de::Error::custom("invalid reply direction"))
    }
}

impl ReplyHeader {
    #[inline]
    pub(crate) fn from_options(options: u8) -> Option<Self> {
        (options & (REQUEST | RESPONSE) == RESPONSE).then_some(Self(options))
    }

    pub(crate) fn options(self) -> u8 {
        self.0
    }

    /// Create a response header without routing hints or extensions.
    #[inline]
    pub const fn new(format: PayloadFormat, kind: ReplyKind) -> Self {
        Self::for_response(format.flag(), kind)
    }

    const fn for_response(flags: u8, kind: ReplyKind) -> Self {
        let error = match kind {
            ReplyKind::Application => 0,
            ReplyKind::FrameworkError => FRAMEWORK_ERROR,
        };
        Self((flags & !(REQUEST | FRAMEWORK_ERROR)) | RESPONSE | error)
    }

    /// Encoding of the response payload.
    #[inline]
    pub fn payload_format(self) -> PayloadFormat {
        PayloadFormat::from_flags(self.0)
    }

    /// How the receiver should interpret the result envelope.
    #[inline]
    pub fn kind(self) -> ReplyKind {
        if self.0 & FRAMEWORK_ERROR != 0 {
            ReplyKind::FrameworkError
        } else {
            ReplyKind::Application
        }
    }

    /// Restore the response metadata with the supplied correlation ID.
    #[inline]
    pub fn into_meta(self, msgid: u64) -> MsgMeta {
        MsgMeta {
            flags: self.options(),
            msgid,
            ..Default::default()
        }
    }
}

/// Correlation domain of an RPC delivered on an RDMA connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RdmaBinding {
    /// Business requests and replies can use any active member of the session.
    Session,
    /// Physical control requests and their replies use one QP.
    Path,
}

/// Routing, request identity, memory regions, and time budget.
///
/// Always encoded as named-field MessagePack. [`MsgMeta::payload_format`]
/// selects the codec for the payload bytes. The `msgid` field is required,
/// including when its value is zero. Other fields default when omitted.
/// Unknown fields are ignored. The metadata length must cover exactly one
/// MessagePack value.
/// [`crate::parse_body_with`] can reuse a registered [`MethodName`] when decoding.
pub type MsgMeta = Metadata<MethodName>;

/// The wire fields shared by owned [`MsgMeta`] and metadata with a borrowed
/// method name. Use [`MsgMeta`] for messages retained after decoding.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Eq, Clone)]
#[serde(rename = "MsgMeta")]
pub struct Metadata<M: Deref<Target = str>> {
    /// The fully qualified method name (e.g., "ServiceName/method_name").
    /// Business responses omit the name. Internal RDMA delivery replies keep
    /// their method to identify the QP-local operation and direction.
    #[serde(default, skip_serializing_if = "str::is_empty")]
    pub method: M,
    /// Bits 0 and 1 mark requests and responses, respectively. Bit 2 selects
    /// MessagePack when set and JSON when clear. Bit 3 marks framework errors.
    /// RDMA uses bit 4 to bind the RPC to one QP, bit 5 to prefer the ingress
    /// QP, and bit 6 to require READ credits. Bit 7 is reserved and must be
    /// preserved when forwarding or replying.
    #[serde(default)]
    flags: u8,
    /// Message ID for correlating requests and responses. Allocated IDs start at zero.
    pub msgid: u64,
    /// Ordered source regions forming one logical read space. Streams use
    /// the lengths for reverse copies. RDMA also uses registration details.
    /// Both `Client::with_read_buffers` and the reverse
    /// `MemoryService/read_into_target` request advertise sources here.
    #[serde(
        default,
        with = "read_regions",
        skip_serializing_if = "ThinVec::is_empty"
    )]
    pub read_regions: ThinVec<RemoteBufferInfo>,
    /// Total logical length in bytes of the sender's write destinations.
    /// The sender keeps the destination layout and registration keys locally.
    /// Zero is omitted and indicates no writable bytes.
    #[serde(default, skip_serializing_if = "is_default")]
    pub write_len: u64,
    /// Remaining request budget in milliseconds. On arrival the server
    /// derives a deadline that also caps nested calls. Generated handlers
    /// skip requests that expire before execution. Zero means an expired
    /// request. Messages without timeout semantics also use zero.
    #[serde(default, skip_serializing_if = "is_default")]
    pub timeout_ms: u32,
    /// Application fields and optional internal routing metadata. The
    /// application map API excludes the reserved callback parent.
    #[serde(default, with = "header", skip_serializing_if = "header::is_empty")]
    pub metadata: AppMetadata,
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

impl<M: Deref<Target = str>> Metadata<M> {
    #[inline]
    pub(super) fn decode<'de>(buf: &'de [u8]) -> CodecResult<Self>
    where
        Self: Deserialize<'de>,
    {
        decode_msgpack(rmp_serde::Deserializer::from_read_ref(buf))
    }
}

impl<'a> Metadata<&'a str> {
    #[inline]
    pub(super) fn decode_borrowed(bytes: &'a [u8]) -> CodecResult<Self> {
        match plain::decode(bytes) {
            Some(meta) => Ok(meta),
            None => Self::decode(bytes),
        }
    }

    #[inline]
    pub(super) fn into_owned_with(self, resolve: impl FnOnce(&str) -> MethodName) -> MsgMeta {
        MsgMeta {
            method: if self.method.is_empty() {
                MethodName::default()
            } else {
                resolve(self.method)
            },
            flags: self.flags,
            msgid: self.msgid,
            read_regions: self.read_regions,
            write_len: self.write_len,
            timeout_ms: self.timeout_ms,
            metadata: self.metadata,
        }
    }
}

impl MsgMeta {
    /// Start a request with the given wire identity and payload encoding.
    #[inline]
    pub fn request(method: MethodName, msgid: u64, format: PayloadFormat) -> Self {
        Self {
            method,
            flags: REQUEST | format.flag(),
            msgid,
            ..Default::default()
        }
    }

    /// Start a response with the given identity, encoding and result kind.
    #[inline]
    pub fn response(msgid: u64, format: PayloadFormat, kind: ReplyKind) -> Self {
        ReplyHeader::new(format, kind).into_meta(msgid)
    }

    /// Writes the named-field MessagePack header without its length or payload.
    /// Discard partial output if the writer fails.
    pub fn encode_to<W: Write>(&self, mut w: W) -> CodecResult<()> {
        // Match every field so a new metadata field requires choosing its
        // encoding before this path can be used for it.
        if let Self {
            method,
            flags,
            msgid,
            read_regions,
            write_len: 0,
            timeout_ms,
            metadata,
        } = self
            && read_regions.is_empty()
        {
            return plain::encode(
                method,
                *flags,
                *msgid,
                *timeout_ms,
                metadata.header_bytes(),
                w,
            );
        }
        rmp_serde::encode::write_named(&mut w, self)?;
        Ok(())
    }
}

impl<M: Deref<Target = str>> Metadata<M> {
    /// Wire ID of the request that triggered this managed reverse RPC.
    /// Zero is a valid ID. Only an absent entry yields `None`.
    #[inline]
    pub fn parent_msgid(&self) -> Option<u64> {
        self.metadata.parent_msgid()
    }

    /// Insert or replace the reserved route outside the application quota.
    #[inline]
    pub fn set_parent_msgid(&mut self, id: u64) {
        self.metadata.set_parent_msgid(id);
    }

    /// Remove this hop's routing entry, if present.
    #[inline]
    pub fn clear_parent_msgid(&mut self) {
        self.metadata.clear_parent_msgid();
    }

    /// Keep the request ID, codec, routing and extension bits in a fresh response.
    #[inline]
    pub fn response_to(&self, kind: ReplyKind) -> MsgMeta {
        self.make_reply_header(kind).into_meta(self.msgid)
    }

    /// Derive a new response header from this request and the result's origin.
    #[inline]
    pub fn make_reply_header(&self, kind: ReplyKind) -> ReplyHeader {
        ReplyHeader::for_response(self.flags, kind)
    }

    /// Copy an existing reply's header verbatim for forwarding.
    /// Returns `None` for requests, missing or conflicting direction bits.
    /// Use [`Self::make_reply_header`] to answer a request.
    #[inline]
    pub fn reply_header(&self) -> Option<ReplyHeader> {
        ReplyHeader::from_options(self.flags)
    }

    /// Whether the payload carries a runtime-generated error.
    #[inline]
    pub fn is_framework_error(&self) -> bool {
        self.flags & FRAMEWORK_ERROR != 0
    }

    /// Encoding selected for the payload bytes.
    #[inline]
    pub fn payload_format(&self) -> PayloadFormat {
        PayloadFormat::from_flags(self.flags)
    }

    /// Attach the remaining request budget in milliseconds.
    #[inline]
    pub fn with_timeout_ms(mut self, timeout_ms: u32) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Decode the correlation domain on an RDMA receive.
    #[inline]
    pub fn rdma_binding(&self) -> RdmaBinding {
        if self.flags & RDMA_PATH_BOUND != 0 {
            RdmaBinding::Path
        } else {
            RdmaBinding::Session
        }
    }

    /// Encode the binding selected by the sending RDMA transport.
    #[inline]
    pub fn set_rdma_binding(&mut self, binding: RdmaBinding) {
        set_flag(
            &mut self.flags,
            RDMA_PATH_BOUND,
            binding == RdmaBinding::Path,
        );
    }

    /// Whether replies and reverse RPCs should prefer the healthy ingress QP.
    #[inline]
    pub fn prefer_rdma_ingress(&self) -> bool {
        self.flags & RDMA_PREFER_INGRESS != 0
    }

    /// Set the ingress scheduling hint independently of the RDMA binding.
    #[inline]
    pub fn set_prefer_rdma_ingress(&mut self, prefer: bool) {
        set_flag(&mut self.flags, RDMA_PREFER_INGRESS, prefer);
    }

    /// Whether a remote reader must request source admission before each READ batch.
    #[inline]
    pub fn requires_read_credit(&self) -> bool {
        self.is_req() && self.flags & RDMA_READ_CREDIT_REQUIRED != 0
    }

    /// Advertise per-batch RDMA source admission for this request's read regions.
    #[inline]
    pub fn set_read_credit_required(&mut self, required: bool) {
        set_flag(&mut self.flags, RDMA_READ_CREDIT_REQUIRED, required);
    }

    /// Checks if this message is a request.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use ruapc_wire::{MsgMeta, PayloadFormat};
    /// let meta = MsgMeta::request("Test/run".into(), 1, PayloadFormat::Json);
    /// assert!(meta.is_req());
    /// ```
    #[must_use]
    #[inline]
    pub fn is_req(&self) -> bool {
        self.flags & REQUEST != 0
    }

    /// Checks if this message is a response.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use ruapc_wire::{MsgMeta, ReplyKind, PayloadFormat};
    /// let meta = MsgMeta::response(1, PayloadFormat::Json, ReplyKind::Application);
    /// assert!(meta.is_rsp());
    /// ```
    #[must_use]
    #[inline]
    pub fn is_rsp(&self) -> bool {
        self.flags & RESPONSE != 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_read_regions_obey_the_memory_space_limit_in_both_directions() {
        #[derive(Serialize)]
        struct PeerMetadata {
            msgid: u64,
            read_regions: Vec<RemoteBufferInfo>,
        }

        let mut peer = PeerMetadata {
            msgid: 0,
            read_regions: vec![RemoteBufferInfo::default(); ruapc_memory::MAX_REGIONS],
        };
        let full = rmp_serde::to_vec_named(&peer).unwrap();
        let mut owned = MsgMeta::decode(&full).unwrap();
        assert_eq!(owned.read_regions.len(), ruapc_memory::MAX_REGIONS);
        let encoded = rmp_serde::to_vec_named(&owned).unwrap();
        assert_eq!(MsgMeta::decode(&encoded).unwrap(), owned);
        peer.read_regions.push(RemoteBufferInfo::default());
        let excess = rmp_serde::to_vec_named(&peer).unwrap();
        assert!(MsgMeta::decode(&excess).is_err());
        assert!(Metadata::<&str>::decode(&excess).is_err());
        owned.read_regions.push(RemoteBufferInfo::default());
        assert!(rmp_serde::to_vec_named(&owned).is_err());
    }

    #[test]
    fn static_method_serializes_as_an_ordinary_utf8_string() {
        let meta = MsgMeta::request(
            crate::__method_name!("回声服务/调用"),
            1,
            PayloadFormat::Json,
        );
        assert!(MethodName::is_static(&meta.method));
        let bytes = rmp_serde::to_vec_named(&meta).unwrap();
        let decoded = Metadata::<&str>::decode(&bytes).unwrap();
        assert_eq!(decoded.method, "回声服务/调用");
        assert_eq!(MsgMeta::decode(&bytes).unwrap(), meta);
    }

    #[test]
    fn only_replies_can_be_forwarded_and_all_their_bits_survive() {
        for flags in 0..=u8::MAX {
            let meta = MsgMeta {
                flags,
                msgid: 42,
                ..Default::default()
            };
            let bytes = rmp_serde::to_vec(&flags).unwrap();
            let decoded = rmp_serde::from_slice::<ReplyHeader>(&bytes);
            if flags & 0x03 == 0x02 {
                let header = meta.reply_header().unwrap();
                assert_eq!(decoded.unwrap(), header);
                assert_eq!(rmp_serde::to_vec(&header).unwrap(), bytes);
                assert_eq!(header.into_meta(42), meta);
                assert_eq!(header.payload_format(), meta.payload_format());
                assert_eq!(
                    header.kind() == ReplyKind::FrameworkError,
                    meta.is_framework_error()
                );
            } else {
                assert!(meta.reply_header().is_none());
                assert!(decoded.is_err());
            }

            // Preserve the codec, routing hints, credit flag and reserved bits.
            for (kind, expected) in [
                (ReplyKind::Application, 0x02),
                (ReplyKind::FrameworkError, 0x0a),
            ] {
                let reply = meta.response_to(kind);
                assert_eq!(reply.flags, (flags & 0xf4) | expected);
                assert_eq!(reply.msgid, 42);
                assert_eq!(reply.reply_header().unwrap().kind(), kind);
            }
        }
    }

    #[test]
    fn read_credit_requirement_round_trips_independently() {
        let mut meta = MsgMeta::request("Test/run".into(), 9, PayloadFormat::MessagePack);
        meta.set_prefer_rdma_ingress(true);
        let original = meta.clone();
        assert!(!meta.requires_read_credit());
        meta.set_read_credit_required(true);
        let mut bytes = Vec::new();
        meta.encode_to(&mut bytes).unwrap();
        let mut decoded = MsgMeta::decode(&bytes).unwrap();
        assert!(decoded.requires_read_credit());
        assert!(
            !decoded
                .response_to(ReplyKind::Application)
                .requires_read_credit()
        );
        decoded.set_read_credit_required(false);
        assert_eq!(decoded, original);
    }

    #[test]
    fn rdma_binding_preserves_other_flags_across_wire_round_trip() {
        let mut meta = MsgMeta::response(42, PayloadFormat::MessagePack, ReplyKind::FrameworkError);
        meta.flags |= 0x80; // Unknown extension from a newer peer.
        let original = meta.clone();
        assert_eq!(meta.rdma_binding(), RdmaBinding::Session);
        for (binding, path_bit) in [(RdmaBinding::Path, 0x10), (RdmaBinding::Session, 0)] {
            meta.set_rdma_binding(binding);
            meta.set_prefer_rdma_ingress(true);
            let mut bytes = Vec::new();
            meta.encode_to(&mut bytes).unwrap();
            let decoded = MsgMeta::decode(&bytes).unwrap();
            assert_eq!(decoded.rdma_binding(), binding);
            assert!(decoded.prefer_rdma_ingress());
            assert_eq!(decoded.flags, 0x8e | 0x20 | path_bit);
            meta.set_prefer_rdma_ingress(false);
            assert!(!meta.prefer_rdma_ingress());
            assert_eq!(meta.rdma_binding(), binding);
        }
        assert_eq!(meta, original);
    }
}
