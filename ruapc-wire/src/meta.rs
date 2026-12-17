//! Routing metadata and payload-format selection.

use crate::{CodecResult, MAX_DECODE_DEPTH};
use bitflags::bitflags;
use ruapc_bufpool::RemoteBufferInfo;
use serde::{Deserialize, Serialize};
use std::io::Write;
use thin_vec::ThinVec;

/// Request/response markers and payload-format selection.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Eq, Clone, Copy)]
#[repr(transparent)]
#[serde(transparent)]
pub struct MsgFlags(u8);

bitflags! {
    impl MsgFlags: u8 {
        /// Message is a request.
        const IsReq = 1;
        /// Message is a response.
        const IsRsp = 2;
        /// Encode the payload as MessagePack; otherwise use JSON.
        const UseMessagePack = 4;
        /// Response carries a framework-generated error in its `Result::Err`
        /// payload. The runtime decodes it as `ruapc::Error` before converting
        /// it to the application's error type. Never set on requests or
        /// application-returned errors.
        const IsFrameworkError = 8;
        /// RDMA session scheduling hint. Prefer the ingress path for replies and
        /// reverse requests while it remains healthy. Does not bind a QP.
        const PreferRdmaIngress = 32;
        // Reserved for the typed RDMA binding encoded by MsgMeta.
        const _ = MsgMeta::PATH_CONTROL.bits();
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
/// Always encoded as named-field MessagePack. [`MsgFlags::UseMessagePack`]
/// selects only the payload format: metadata must be decodable before reading
/// that flag. New fields use `#[serde(default)]` for missing values and
/// `skip_serializing_if` where appropriate; unknown fields are ignored.
#[derive(Deserialize, Serialize, Debug, Default, PartialEq, Eq, Clone)]
pub struct MsgMeta {
    /// The fully qualified method name (e.g., "ServiceName/method_name").
    /// Empty for responses, which transports route by binding and `msgid`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub method: String,
    /// Message flags controlling behavior and format.
    #[serde(default)]
    pub flags: MsgFlags,
    /// Message ID for correlating requests and responses.
    #[serde(default)]
    pub msgid: u64,
    /// Request on the same session that caused this reverse RPC.
    /// Zero is a valid parent. Absent on top-level calls and responses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_msgid: Option<u64>,
    /// Regions of the sender's registered memory the receiver may *read*
    /// (RDMA READ or reverse-RPC copy). In order, they form one logical
    /// contiguous space. Attached by `Client::with_read_buffers`; also
    /// used by the reverse `MemoryService/read_into_target` request to advertise the
    /// server's source buffers.
    #[serde(default, skip_serializing_if = "ThinVec::is_empty")]
    pub read_regions: ThinVec<RemoteBufferInfo>,
    /// Regions of the sender's registered memory the receiver may *write*
    /// (through the internal remote-memory protocol). In order, they form one logical
    /// contiguous space. Attached by `Client::with_write_buffers`; active RDMA
    /// retains the destination even if the request has already resolved.
    #[serde(default, skip_serializing_if = "ThinVec::is_empty")]
    pub write_regions: ThinVec<RemoteBufferInfo>,
    /// Remaining time budget of the request in milliseconds, set by the
    /// client. The server derives a deadline from it on arrival (relative
    /// budgets avoid clock-skew issues of absolute timestamps), drops the
    /// request if it expires before execution, and shrinks the budget of
    /// nested RPCs issued while handling it. Zero means the request is
    /// already expired; messages without timeout semantics also use zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub timeout_ms: u32,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

impl MsgMeta {
    // Kept inside wire encoding so transports choose a typed binding at send or receive.
    const PATH_CONTROL: MsgFlags = MsgFlags::from_bits_retain(16);

    /// Decode the correlation domain on an RDMA receive.
    pub fn rdma_binding(&self) -> RdmaBinding {
        if self.flags.contains(Self::PATH_CONTROL) {
            RdmaBinding::Path
        } else {
            RdmaBinding::Session
        }
    }

    /// Encode the binding selected by the sending RDMA transport.
    pub fn set_rdma_binding(&mut self, binding: RdmaBinding) {
        self.flags
            .set(Self::PATH_CONTROL, binding == RdmaBinding::Path);
    }

    /// Encodes named-field MessagePack metadata.
    pub(super) fn encode_to<W: Write>(&self, mut w: W) -> CodecResult<()> {
        rmp_serde::encode::write_named(&mut w, self)?;
        Ok(())
    }

    /// Decodes metadata encoded by [`encode_to`](Self::encode_to).
    ///
    /// Unknown fields are walked and ignored, so decoding enforces
    /// [`MAX_DECODE_DEPTH`] before recursion can exhaust the stack.
    #[inline]
    pub(super) fn decode(buf: &[u8]) -> CodecResult<Self> {
        let mut deserializer = rmp_serde::Deserializer::from_read_ref(buf);
        deserializer.set_max_depth(MAX_DECODE_DEPTH);
        Ok(Self::deserialize(&mut deserializer)?)
    }

    /// Checks if this message is a request.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use ruapc_wire::{MsgMeta, MsgFlags};
    /// let mut meta = MsgMeta::default();
    /// meta.flags = MsgFlags::IsReq;
    /// assert!(meta.is_req());
    /// ```
    #[must_use]
    #[inline]
    pub fn is_req(&self) -> bool {
        self.flags.contains(MsgFlags::IsReq)
    }

    /// Checks if this message is a response.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use ruapc_wire::{MsgMeta, MsgFlags};
    /// let mut meta = MsgMeta::default();
    /// meta.flags = MsgFlags::IsRsp;
    /// assert!(meta.is_rsp());
    /// ```
    #[must_use]
    #[inline]
    pub fn is_rsp(&self) -> bool {
        self.flags.contains(MsgFlags::IsRsp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rdma_binding_preserves_other_flags_across_wire_round_trip() {
        let flags = MsgFlags::IsRsp
            | MsgFlags::UseMessagePack
            | MsgFlags::IsFrameworkError
            | MsgFlags::PreferRdmaIngress;
        let mut meta = MsgMeta {
            flags,
            ..Default::default()
        };
        assert_eq!(meta.rdma_binding(), RdmaBinding::Session);
        for binding in [RdmaBinding::Path, RdmaBinding::Session] {
            meta.set_rdma_binding(binding);
            let mut bytes = Vec::new();
            meta.encode_to(&mut bytes).unwrap();
            let decoded = MsgMeta::decode(&bytes).unwrap();
            assert_eq!(decoded.rdma_binding(), binding);
            assert!(decoded.flags.contains(flags));
            assert_eq!(
                MsgFlags::from_bits(decoded.flags.bits()),
                Some(decoded.flags)
            );
        }
        assert_eq!(meta.flags, flags);

        let extension = MsgFlags::from_bits_retain(0x80);
        meta.flags.insert(extension);
        meta.set_rdma_binding(RdmaBinding::Path);
        meta.set_rdma_binding(RdmaBinding::Session);
        assert_eq!(meta.flags, flags | extension);
    }
}
