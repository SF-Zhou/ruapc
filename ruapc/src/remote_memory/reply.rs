//! Completed writes and shared RPC replies with local buffer recovery.

use crate::{Buffer, Error};

/// Whether an attached buffer set can be recovered locally.
///
/// `Available` includes an explicitly attached empty set. `Unavailable` does
/// not assert that DMA is still active: buffers may also have been recycled.
/// Recovery after an error permits reuse, but does not establish valid contents.
#[derive(Debug, Default)]
pub enum BufferAvailability {
    /// No owned set is present. Lent buffers return through their original
    /// slots and report this state, as does an owned set after it is taken.
    #[default]
    NotAttached,
    /// The complete set is locally owned and available for reuse.
    Available(Vec<Buffer>),
    /// An attached set cannot be recovered at this point.
    Unavailable,
}

impl BufferAvailability {
    /// Borrows an available set, preserving the distinction from no attachment.
    #[must_use]
    pub fn available(&self) -> Option<&[Buffer]> {
        match self {
            Self::Available(buffers) => Some(buffers),
            Self::NotAttached | Self::Unavailable => None,
        }
    }

    /// Consumes the state and returns the set only when it is available.
    #[must_use]
    pub fn into_available(self) -> Option<Vec<Buffer>> {
        match self {
            Self::Available(buffers) => Some(buffers),
            Self::NotAttached | Self::Unavailable => None,
        }
    }

    /// Takes the current recovery state, leaving `NotAttached` in its place.
    #[must_use]
    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}

/// Receipt for a completed remote write, or an explicit no-transfer result.
///
/// This receipt does not prove how much of the destination was filled or
/// associate the completed write with a particular application response.
#[derive(Debug)]
pub struct WriteReceipt(());

impl WriteReceipt {
    pub(super) fn new() -> Self {
        Self(())
    }

    /// Pairs a completed write or explicit no-transfer result with a response.
    pub fn into_reply<T>(self, response: T) -> BufferReply<T> {
        BufferReply::new(response, BufferAvailability::NotAttached)
    }
}

/// RPC response with the recovery state of locally attached destinations.
///
/// A service declares `Result<BufferReply<T>, E>` and both its handler and client
/// return that exact type through the same service trait. The handler constructs
/// the reply from a [`WriteReceipt`]. The client adds the recovery state of
/// any owned destinations after decoding the response.
///
/// Only `T` is serialized. Local buffers are never part of the wire payload.
/// This type does not implement `Deserialize`: client calls attach their own
/// destination recovery state after decoding `T`.
#[derive(Debug)]
pub struct BufferReply<T> {
    response: T,
    destinations: BufferAvailability,
}

impl<T: serde::Serialize> serde::Serialize for BufferReply<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.response.serialize(serializer)
    }
}

impl<T: schemars::JsonSchema> schemars::JsonSchema for BufferReply<T> {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        T::schema_name()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        T::schema_id()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        T::json_schema(generator)
    }

    fn inline_schema() -> bool {
        T::inline_schema()
    }
}

impl<T> BufferReply<T> {
    pub(crate) fn new(response: T, destinations: BufferAvailability) -> Self {
        Self {
            response,
            destinations,
        }
    }

    /// The application response.
    #[must_use]
    pub fn response(&self) -> &T {
        &self.response
    }

    /// Recovery of this call's locally attached destination set.
    ///
    /// The client reports the availability of owned destinations. Lent buffers
    /// return to their original slots and report [`BufferAvailability::NotAttached`],
    /// as do replies constructed on the server.
    #[must_use]
    pub fn destinations(&self) -> &BufferAvailability {
        &self.destinations
    }

    /// Separates the response from destination recovery.
    #[must_use]
    pub fn into_parts(self) -> (T, BufferAvailability) {
        (self.response, self.destinations)
    }
}

/// Shared service and client result type for responses with destination recovery.
pub type ResultBufferReply<T, E = Error> = Result<BufferReply<T>, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_write_builds_a_wire_reply() {
        let reply = WriteReceipt::new().into_reply(17_u32);
        assert_eq!(*reply.response(), 17);
        assert!(matches!(
            reply.destinations(),
            BufferAvailability::NotAttached
        ));
        assert_eq!(
            rmp_serde::to_vec_named(&reply).unwrap(),
            rmp_serde::to_vec_named(&17_u32).unwrap()
        );
        assert_eq!(
            schemars::schema_for!(BufferReply<u32>),
            schemars::schema_for!(u32)
        );
    }

    #[test]
    fn local_destination_recovery_is_not_serialized() {
        for destinations in [
            BufferAvailability::NotAttached,
            BufferAvailability::Available(Vec::new()),
            BufferAvailability::Unavailable,
        ] {
            let reply = BufferReply::new(23_u32, destinations);
            assert_eq!(serde_json::to_value(&reply).unwrap(), 23);
            assert_eq!(
                rmp_serde::to_vec_named(&reply).unwrap(),
                rmp_serde::to_vec_named(&23_u32).unwrap()
            );
        }
    }
}
