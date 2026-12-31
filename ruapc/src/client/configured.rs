//! Initial request state shared by typed calls, JSON and buffer attachments.

use super::{Client, ClientWithBuffers};
use crate::{Buffer, Metadata, Middleware, RdmaQos};

/// A borrowed client with initial request fields and optional RDMA QoS.
/// See [`Client::with_metadata`] and [`Client::with_rdma_qos`].
///
/// Implements the same service traits as [`Client`]. Calls can share a request
/// concurrently. Each call gets its own copy-on-write metadata snapshot.
pub struct ClientRequest<'a, M = ()> {
    pub(super) client: &'a Client<M>,
    pub(super) metadata: Metadata,
    pub(super) rdma_qos: Option<RdmaQos>,
}

impl<'a, M> From<&'a Client<M>> for ClientRequest<'a, M> {
    fn from(client: &'a Client<M>) -> Self {
        Self {
            client,
            metadata: Metadata::new(),
            rdma_qos: None,
        }
    }
}

// Cloning the request never needs M: Clone.
impl<M> Clone for ClientRequest<'_, M> {
    fn clone(&self) -> Self {
        Self {
            client: self.client,
            metadata: self.metadata.clone(),
            rdma_qos: self.rdma_qos,
        }
    }
}

impl<'a, M> From<&ClientRequest<'a, M>> for ClientRequest<'a, M> {
    fn from(request: &ClientRequest<'a, M>) -> Self {
        request.clone()
    }
}

impl<'a, M: Middleware> ClientRequest<'a, M> {
    /// Replace both QoS values as in [`Client::with_rdma_qos`].
    #[must_use]
    pub fn with_rdma_qos(mut self, qos: RdmaQos) -> Self {
        self.rdma_qos = Some(qos);
        self
    }

    /// Replace the initial metadata, preserving any RDMA QoS override.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Attach a read source as in [`Client::with_read_buffer`].
    #[must_use]
    pub fn with_read_buffer<'b>(self, buffer: &'b Buffer) -> ClientWithBuffers<'b, M>
    where
        'a: 'b,
    {
        self.with_read_buffers(std::slice::from_ref(buffer))
    }

    /// Attach read sources as in [`Client::with_read_buffers`].
    #[must_use]
    pub fn with_read_buffers<'b>(self, buffers: &'b [Buffer]) -> ClientWithBuffers<'b, M>
    where
        'a: 'b,
    {
        ClientWithBuffers::new(self).with_read_buffers(buffers)
    }

    /// Attach owned destinations as in [`Client::with_write_buffers`].
    #[must_use]
    pub fn with_write_buffers(self, buffers: Vec<Buffer>) -> ClientWithBuffers<'a, M> {
        ClientWithBuffers::new(self).with_write_buffers(buffers)
    }

    /// Lend a destination as in [`Client::with_write_buffer_mut`].
    #[must_use]
    pub fn with_write_buffer_mut<'b>(self, buffer: &'b mut Buffer) -> ClientWithBuffers<'b, M>
    where
        'a: 'b,
    {
        self.with_write_buffers_mut(std::slice::from_mut(buffer))
    }

    /// Lend destinations as in [`Client::with_write_buffers_mut`].
    #[must_use]
    pub fn with_write_buffers_mut<'b>(self, buffers: &'b mut [Buffer]) -> ClientWithBuffers<'b, M>
    where
        'a: 'b,
    {
        ClientWithBuffers::new(self).with_write_buffers_mut(buffers)
    }
}
