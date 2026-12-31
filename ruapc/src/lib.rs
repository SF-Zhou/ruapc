//! Typed, bidirectional RPC over TCP, WebSocket, HTTP and optional RDMA.
//!
//! Define an async trait with [`service`], implement it, and register the
//! implementation in a [`Router`]. A [`Server`] hosts that router; generated
//! methods on [`Client`] use a [`Context`] and [`Endpoint`] to reach it.
//! Add [`Middleware`] to outgoing calls with [`Client::with_middleware`],
//! to all generated RPCs with [`Router::new`], or to selected services
//! with [`Router::with_middleware`].
//!
//! ## Configuration
//!
//! [`SocketPoolConfig`] controls listeners, connection resources and handler
//! admission. TCP is the default listener; combine [`ListenMode`] flags with
//! `|` to select protocols on one port, or use [`ListenMode::UNIFIED`] for all
//! three. HTTP routes and WebSocket upgrades are enabled independently.
//! [`Client`] controls connection/response budgets, retries and payload format.
//! Payloads default to MessagePack;
//! setting [`Client::use_msgpack`] to `false` selects JSON. Without the service
//! trait, use [`fetch_openapi`] to discover methods over RPC and [`call_json`]
//! to call them by name over framed streams, direct RDMA or `ruapcd`.
//!
//! The optional `rdma` feature requires libibverbs development files.
//! With it enabled, [`SocketPoolConfig::default`] enables direct RDMA.
//! Use [`SocketPoolConfig::stream_only`] to skip local RDMA initialization.
//! In JSON, set `"rdma": {}` to enable direct RDMA with default settings.
//! The default `metrics` feature enables RPC and transport instrumentation.
//! Applications install a recorder before traffic. See the [metrics guide]
//! for the instrument names and exporter configuration.
//!
//! ## Remote memory
//!
//! [`ClientWithBuffers`] borrows read sources and takes write destinations by
//! value or from caller-owned slots.
//! Handlers use [`Context::remote_read`] and [`Context::remote_write`] with
//! logical [`CopyOp`] ranges. Handlers and clients share the declared service
//! trait and [`BufferReply`] result type, with explicit local destination availability.
//! Writes borrow their sources. [`RemoteIoError`] describes destination recovery
//! after a failed [`Context::remote_read`].
//!
//! See the [quick start] for a complete service and the [documentation index]
//! for architecture, ownership contracts and runnable workloads.
//!
//! [quick start]: https://github.com/SF-Zhou/ruapc/blob/main/ruapc/README.md#quick-start
//! [documentation index]: https://github.com/SF-Zhou/ruapc/blob/main/docs/README.md
//! [metrics guide]: https://github.com/SF-Zhou/ruapc/blob/main/docs/metrics.md

#![forbid(unsafe_code)]
// Transport enums and client call glue use statically dispatched futures.
// Their concrete implementations determine Send; user service traits instead
// receive an explicit `impl Future + Send` contract from `#[service]`.
#![allow(async_fn_in_trait)]

// Generated code spells the crate as `::ruapc`; this alias makes that path
// resolve during in-crate expansion (unit tests and built-in services).
// Doctest snippets are separate crates that receive `ruapc` via `--extern`,
// so they resolve the same path without this alias.
extern crate self as ruapc;

pub use ruapc_macro::service;

/// Features of the linked core library for CLI and benchmark reports.
/// A caller's own features can differ after Cargo unifies dependencies.
#[doc(hidden)]
pub const BUILD_FEATURES: &[&str] = &[
    #[cfg(feature = "default")]
    "default",
    #[cfg(feature = "jemalloc")]
    "jemalloc",
    #[cfg(feature = "metrics")]
    "metrics",
    #[cfg(feature = "rdma")]
    "rdma",
    #[cfg(feature = "rdma-ibv-query-gid-ex")]
    "rdma-ibv-query-gid-ex",
    #[cfg(feature = "test-support")]
    "test-support",
];

mod error;
pub use error::{Error, ErrorKind, RemoteIoError, Result};

mod msg;
pub use msg::{Message, MsgMeta, Payload, PayloadFormat, ReplyHeader, ReplyKind};
#[doc(hidden)]
pub use ruapc_wire::__method_name;
pub use ruapc_wire::{AppMetadata as Metadata, MethodName};

mod middleware;
pub use middleware::{
    Call, Extensions, Middleware, Next, Outcome, OutcomeExt, Propagate, Side, Status,
};

mod client;
#[cfg(target_os = "linux")]
pub mod managed;
pub use client::{Client, ClientRequest, ClientWithBuffers, JsonMethod, JsonReply, call_json};

mod core;
#[doc(hidden)]
pub use client::{RawCall, ResponseContract};
#[doc(hidden)]
pub use core::spawn_handler_with_status;
pub use core::{Context, Listener, MethodSchema, Router, Routes, Server, State, fetch_openapi};

mod remote_memory;
pub use remote_memory::{
    BufferAvailability, BufferReply, CopyOp, MAX_COPY_OPS, MAX_REGIONS, RemoteSpace,
    ResultBufferReply, WriteReceipt,
};

#[cfg(feature = "metrics")]
mod metrics;
#[cfg(feature = "metrics")]
#[doc(hidden)]
pub mod metrics_export;
#[cfg(feature = "metrics")]
#[doc(hidden)]
pub use metrics::CallStatus;
#[cfg(not(feature = "metrics"))]
#[doc(hidden)]
pub type CallStatus = ();

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod bench_support;

#[cfg(all(feature = "metrics", any(test, feature = "test-support")))]
#[doc(hidden)]
pub mod test_utils;

mod task;
pub(crate) use task::Receiver;
pub use task::{TaskSupervisor, TaskSupervisorHandle, Waiter, WaiterCleaner};

mod sockets;
pub use sockets::*;

pub mod units;

pub use ruapc_bufpool::Buffer;
pub use ruapc_bufpool::BufferPool;
pub use ruapc_bufpool::DEFAULT_BUFFER_POOL_MEMORY;

#[cfg(feature = "rdma")]
pub mod rdma;

#[cfg(any(feature = "rdma", target_os = "linux"))]
mod rdma_report;

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
struct RootReadmeDoctests;

#[cfg(doctest)]
#[doc = include_str!("../../docs/middleware.md")]
struct MiddlewareDoctests;
