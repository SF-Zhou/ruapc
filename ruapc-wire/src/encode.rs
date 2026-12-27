//! Serialization directly into transport-owned storage.

use super::{MsgMeta, PayloadFormat};
use crate::{Buffer, CodecError, CodecErrorKind, CodecResult};
use bytes::BytesMut;
use serde::Serialize;
use std::io::Write;

/// Transport-owned storage with framing hooks for direct serialization.
///
/// Each serialization starts a new message through [`prepare`](Self::prepare).
/// The serializer uses exclusive mutable access to the storage and statically
/// dispatches these hooks. Writers append bytes and update the size reported by
/// [`size`](Self::size). Implementations may reserve or grow storage, but these
/// hooks do not submit a transport operation or certify transmission or DMA
/// completion. Buffer ownership remains with the storage implementation.
///
/// An error can leave partially encoded bytes in the storage. The caller must
/// discard or reset that content before treating it as a complete message.
pub trait SendMsg {
    /// Storage errors, including conversion from codec failures.
    ///
    /// Hooks return this type directly, so transport-specific errors retain
    /// their identity without boxing or conversion through a codec error.
    type Error: From<CodecError>;

    /// Returns the current size of the message buffer.
    fn size(&self) -> usize;

    /// Resets storage for a new message, discarding any previous message or
    /// partial serialization, then prepares any transport-specific header.
    ///
    /// On success, only that header may precede the bytes appended by the
    /// serializer. The built-in `Buffer` and `BytesMut` implementations clear
    /// their contents while retaining capacity and write no header.
    fn prepare(&mut self) -> Result<(), Self::Error>;

    /// Marks the boundary between metadata and payload before any payload
    /// bytes are written. Segmented storage can use it to account for or
    /// expose the encoded payload independently of the header.
    #[inline]
    fn begin_payload(
        &mut self,
        _meta_offset: usize,
        _payload_offset: usize,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Backfills lengths: `meta_offset` points to the metadata length prefix,
    /// and `payload_offset` marks the first payload byte.
    ///
    /// The serializer supplies offsets within the current storage, with a
    /// four-byte length prefix followed by nonempty metadata before
    /// `payload_offset`. The `Buffer` and `BytesMut` implementations reject
    /// invalid offsets or empty metadata with [`CodecErrorKind::InvalidArgument`]
    /// and leave the bytes unchanged. They check the structure and representable
    /// length only; they do not decode or validate the metadata contents.
    fn finish(&mut self, meta_offset: usize, payload_offset: usize) -> Result<(), Self::Error>;

    /// Returns a writer for appending data to the message.
    fn writer(&mut self) -> impl std::io::Write;

    /// Encodes the body after `begin_payload`. Storage that can revisit bytes
    /// may use [`EncodePayload::encode_patchable`] to stream unknown-length
    /// MessagePack containers directly into its own allocations.
    #[inline]
    fn write_payload(
        &mut self,
        payload: impl EncodePayload,
        format: PayloadFormat,
    ) -> CodecResult<()> {
        payload.encode_payload(format, self.writer())
    }
}

/// An unpublished payload writer that can fill a reserved four-byte count.
/// Offsets are measured from the start of this payload, across all its pieces.
pub trait PatchablePayload: Write {
    /// Number of payload bytes already appended.
    fn position(&self) -> usize;
    /// Returns the already written suffix of the piece containing `offset`,
    /// starting at that logical byte. An out-of-bounds offset returns `None`.
    fn chunk_mut_at(&mut self, offset: usize) -> Option<&mut [u8]>;
}

/// A typed value or the encoded bytes of a value relayed by a transport.
pub trait EncodePayload {
    /// Writes just the payload, without metadata or lengths.
    fn encode_payload(self, format: PayloadFormat, writer: impl Write) -> CodecResult<()>;

    /// Writes into a destination able to backfill unknown MessagePack lengths.
    /// Already-encoded payloads can use the ordinary append-only implementation.
    #[inline]
    fn encode_patchable(
        self,
        format: PayloadFormat,
        writer: &mut impl PatchablePayload,
    ) -> CodecResult<()>
    where
        Self: Sized,
    {
        self.encode_payload(format, writer)
    }
}

impl<P: Serialize> EncodePayload for &P {
    fn encode_payload(self, format: PayloadFormat, mut writer: impl Write) -> CodecResult<()> {
        match format {
            PayloadFormat::Json => serde_json::to_writer(writer, self)?,
            PayloadFormat::MessagePack => rmp_serde::encode::write_named(&mut writer, self)?,
        }
        Ok(())
    }

    #[inline]
    fn encode_patchable(
        self,
        format: PayloadFormat,
        writer: &mut impl PatchablePayload,
    ) -> CodecResult<()> {
        match format {
            PayloadFormat::Json => Ok(serde_json::to_writer(writer, self)?),
            PayloadFormat::MessagePack => Ok(super::msgpack::write(writer, self)?),
        }
    }
}

/// An RPC payload already serialized with the codec selected by its metadata.
#[derive(Clone, Copy)]
pub struct EncodedPayload<'a>(pub &'a [u8]);

impl EncodePayload for EncodedPayload<'_> {
    fn encode_payload(self, _: PayloadFormat, mut writer: impl Write) -> CodecResult<()> {
        writer
            .write_all(self.0)
            .map_err(|e| CodecError::new(CodecErrorKind::SerializeFailed, e.to_string()))
    }
}

/// Ordered fragments of one already encoded payload, for verbatim forwarding.
pub struct EncodedSegments<'a, B>(pub &'a [B]);

impl<B> Copy for EncodedSegments<'_, B> {}

impl<B> Clone for EncodedSegments<'_, B> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<B: AsRef<[u8]>> EncodePayload for EncodedSegments<'_, B> {
    fn encode_payload(self, format: PayloadFormat, mut writer: impl Write) -> CodecResult<()> {
        for segment in self.0 {
            EncodedPayload(segment.as_ref()).encode_payload(format, &mut writer)?;
        }
        Ok(())
    }
}

// A relayed payload can span disjoint shared and inline storage.
impl<const N: usize> EncodePayload for [EncodedPayload<'_>; N] {
    fn encode_payload(self, format: PayloadFormat, mut writer: impl Write) -> CodecResult<()> {
        for segment in self {
            segment.encode_payload(format, &mut writer)?;
        }
        Ok(())
    }
}

impl MsgMeta {
    /// Starts a new message with [`SendMsg::prepare`], writes named-field
    /// MessagePack metadata and the payload in [`Self::payload_format`], then
    /// backfills lengths.
    /// Propagates storage, encoding and framing errors.
    ///
    /// Reusing `msg` replaces its previous message, including after a failed
    /// serialization. Failure can leave partially encoded content in `msg`.
    /// Success only completes serialization; it does not send the message or
    /// certify DMA completion.
    pub fn serialize_to<M: SendMsg>(
        &self,
        payload: impl EncodePayload,
        msg: &mut M,
    ) -> Result<(), M::Error> {
        msg.prepare()?;

        let meta_offset = msg.size();
        // Reserve the metadata length; `finish` backfills it after encoding.
        msg.writer()
            .write_all(&0u32.to_be_bytes())
            .map_err(|e| CodecError::new(CodecErrorKind::SerializeFailed, e.to_string()))?;
        self.encode_to(msg.writer())?;

        let payload_offset = msg.size();
        msg.begin_payload(meta_offset, payload_offset)?;
        msg.write_payload(payload, self.payload_format())?;

        msg.finish(meta_offset, payload_offset)?;

        Ok(())
    }
}

#[inline]
fn finish_metadata(bytes: &mut [u8], meta_offset: usize, payload_offset: usize) -> CodecResult<()> {
    let prefix_end = meta_offset
        .checked_add(std::mem::size_of::<u32>())
        .filter(|&end| end < payload_offset && payload_offset <= bytes.len())
        .ok_or_else(|| CodecError::kind(CodecErrorKind::InvalidArgument))?;
    let meta_len = u32::try_from(payload_offset - prefix_end)?;
    bytes[meta_offset..prefix_end].copy_from_slice(&meta_len.to_be_bytes());
    Ok(())
}

// Keep the ordinary storage's append and admission logic. Limit backpatches
// to the body currently being encoded, even when several frames share storage.
struct ContiguousWriter<'a, M> {
    msg: &'a mut M,
    start: usize,
}

impl<M: SendMsg> Write for ContiguousWriter<'_, M> {
    #[inline]
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.msg.writer().write(bytes)
    }

    #[inline]
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.msg.writer().write_all(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.msg.writer().flush()
    }
}

impl<M: SendMsg + AsMut<[u8]>> PatchablePayload for ContiguousWriter<'_, M> {
    fn position(&self) -> usize {
        self.msg.size() - self.start
    }

    fn chunk_mut_at(&mut self, offset: usize) -> Option<&mut [u8]> {
        self.msg.as_mut()[self.start..].get_mut(offset..)
    }
}

#[inline]
pub(crate) fn write_contiguous<M: SendMsg + AsMut<[u8]>>(
    msg: &mut M,
    payload: impl EncodePayload,
    format: PayloadFormat,
) -> CodecResult<()> {
    let start = msg.size();
    payload.encode_patchable(format, &mut ContiguousWriter { msg, start })
}

impl SendMsg for Buffer {
    type Error = CodecError;

    #[inline]
    fn size(&self) -> usize {
        self.len()
    }

    #[inline]
    fn prepare(&mut self) -> CodecResult<()> {
        self.set_len(0);
        Ok(())
    }

    #[inline]
    fn finish(&mut self, meta_offset: usize, payload_offset: usize) -> CodecResult<()> {
        finish_metadata(self, meta_offset, payload_offset)
    }

    #[inline]
    fn write_payload(
        &mut self,
        payload: impl EncodePayload,
        format: PayloadFormat,
    ) -> CodecResult<()> {
        write_contiguous(self, payload, format)
    }

    #[inline]
    fn writer(&mut self) -> impl std::io::Write {
        #[repr(transparent)]
        struct Writer<'a>(&'a mut Buffer);

        impl std::io::Write for Writer<'_> {
            #[inline]
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.write_all(buf)?;
                Ok(buf.len())
            }

            #[inline]
            fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
                self.0.extend_from_slice(buf).map_err(std::io::Error::other)
            }

            #[inline]
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        Writer(self)
    }
}

impl SendMsg for BytesMut {
    type Error = CodecError;

    #[inline]
    fn size(&self) -> usize {
        self.len()
    }

    #[inline]
    fn prepare(&mut self) -> CodecResult<()> {
        self.clear();
        Ok(())
    }

    #[inline]
    fn finish(&mut self, meta_offset: usize, payload_offset: usize) -> CodecResult<()> {
        finish_metadata(self, meta_offset, payload_offset)
    }

    #[inline]
    fn write_payload(
        &mut self,
        payload: impl EncodePayload,
        format: PayloadFormat,
    ) -> CodecResult<()> {
        write_contiguous(self, payload, format)
    }

    #[inline]
    fn writer(&mut self) -> impl std::io::Write {
        #[repr(transparent)]
        struct Writer<'a>(&'a mut BytesMut);

        impl std::io::Write for Writer<'_> {
            #[inline]
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.write_all(buf)?;
                Ok(buf.len())
            }

            #[inline]
            fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
                self.0.extend_from_slice(buf);
                Ok(())
            }

            #[inline]
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        Writer(self)
    }
}
