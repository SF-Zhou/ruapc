//! Decoding a message body without copying its payload.

use super::MsgMeta;
use crate::{MethodName, Payload, Result};

/// RPC metadata and encoded payload.
///
/// The message body starts with a big-endian `u32` metadata length, followed
/// by named-field MessagePack metadata. [`MsgMeta::payload_format`] selects
/// JSON or MessagePack for the remaining payload bytes.
#[derive(Debug, Default)]
pub struct Message {
    /// Message metadata.
    pub meta: MsgMeta,
    /// Message payload data.
    pub payload: Payload,
}

impl Message {
    /// Creates a new message with the given metadata and payload.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use ruapc::{Message, MsgMeta, Payload};
    /// let meta = MsgMeta::default();
    /// let payload = Payload::default();
    /// let msg = Message::new(meta, payload);
    /// ```
    #[inline]
    pub fn new(meta: MsgMeta, payload: Payload) -> Self {
        Self { meta, payload }
    }

    /// Parses a message body after the transport has removed the frame header.
    /// Decodes the metadata and advances the payload view without copying it.
    ///
    /// # Errors
    ///
    /// Returns an error for missing, truncated or invalid metadata.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use bytes::BytesMut;
    /// use ruapc::{Message, MsgMeta, PayloadFormat};
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let meta = MsgMeta::request("Echo/echo".into(), 1, PayloadFormat::Json)
    ///     .with_timeout_ms(1_000);
    /// let mut body = BytesMut::new();
    /// meta.serialize_to(&"hello", &mut body)?;
    /// let msg = Message::parse(body)?;
    /// assert_eq!(msg.payload.deserialize::<String>(&msg.meta)?, "hello");
    /// # Ok(())
    /// # }
    /// ```
    pub fn parse(payload: impl Into<Payload>) -> Result<Self> {
        Self::parse_with(payload.into(), |name| name.into())
    }

    /// Delivery controls must fit in one inline RPC frame.
    #[cfg(feature = "rdma")]
    pub(crate) fn into_delivery_rpc(self) -> Result<ruapc_wire::frame::DeliveryRpc> {
        let payload = self
            .payload
            .contiguous()
            .ok_or(crate::ErrorKind::RdmaRecvFailed)?;
        Ok(ruapc_wire::frame::decode_delivery_rpc(self.meta, payload)?)
    }

    pub(crate) fn parse_with(
        mut payload: Payload,
        resolve: impl FnOnce(&str) -> MethodName,
    ) -> Result<Self> {
        let (meta, offset) = payload.parse_meta(resolve)?;
        payload.advance(offset);
        Ok(Message { meta, payload })
    }
}
