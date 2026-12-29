//! RuaPC message metadata, codecs and transport framing.
//!
//! Metadata always uses named-field MessagePack. [`MsgMeta::payload_format`]
//! selects MessagePack or JSON for the payload.
//! [`MsgMeta::serialize_to`] writes directly into storage supplied by a
//! statically dispatched [`SendMsg`] implementation. [`parse_body`] returns
//! metadata and a payload offset, leaving storage ownership with the caller;
//! [`deserialize_payload`] decodes a borrowed payload slice.
//!
//! [`frame`] implements framing shared by TCP, HTTP/2, WebSocket binary messages
//! and RDMA SENDs. [`ipc`] encodes local manager controls and, on Linux, ring
//! descriptors. Codec failures use [`CodecError`].
//! Storage hooks and frame callbacks retain the caller's error type through
//! static dispatch. RPC errors, connection policy and registered-memory
//! completion authority belong to the runtime.
//! No RDMA libraries, device or async executor are required.
//!
//! Message metadata and MessagePack payloads are decoded
//! with one explicit nesting-depth limit, [`MAX_DECODE_DEPTH`], so every
//! transport and both payload codecs use the same bound. JSON payloads are
//! bounded internally by `serde_json` at the same depth.

#![forbid(unsafe_code)]

/// Maximum nesting depth for structure that this crate decodes.
///
/// MessagePack decoders apply this bound to metadata, payloads, data heads
/// and IPC controls. Deeply nested application values can also reach the
/// limit. `serde_json` enforces the same depth internally for JSON payloads.
pub const MAX_DECODE_DEPTH: usize = 128;

/// Size of a full encoded body chunk. The final chunk may be shorter.
pub const BODY_CHUNK_SIZE: usize = 4 << 20;

/// Inclusive wire limit for the encoded payload of a segmented message.
/// Metadata and framing have separate limits.
pub const MAX_BODY_BYTES: u64 = 1 << 32;

mod error;
pub use error::{CodecError, CodecErrorKind, CodecResult};

mod message;
pub use message::{parse_body, parse_body_segments_with, parse_body_with};

mod app_metadata;
pub use app_metadata::AppMetadata;

mod meta;
/// Shared method name, backed by a static literal or an owned string.
pub use arcstr::ArcStr as MethodName;
#[doc(hidden)]
pub use arcstr::literal as __method_name;
pub use meta::{Metadata, MsgMeta, PayloadFormat, RdmaBinding, ReplyHeader, ReplyKind};

mod payload;
pub use payload::{deserialize_payload, deserialize_payload_segments};

mod encode;
mod msgpack;
pub use encode::{EncodePayload, EncodedPayload, EncodedSegments, PatchablePayload, SendMsg};

pub mod frame;
pub mod ipc;

pub(crate) use ruapc_bufpool::Buffer;
