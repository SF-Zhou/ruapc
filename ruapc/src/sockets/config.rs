//! Transport-independent socket pool configuration.

use serde::{Deserialize, Serialize};

#[cfg(feature = "rdma")]
use crate::rdma::RdmaSocketPoolConfig;
use crate::{DEFAULT_BUFFER_POOL_MEMORY, Error, ErrorKind, ListenMode, Result};

/// Network QoS for an outbound RDMA session.
///
/// The initiator selects both values for the session. Native InfiniBand uses
/// the service level and RoCE uses the traffic class. Both values default to
/// zero. Linux applications using `ruapcd` can set them without the `rdma`
/// feature.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize, schemars::JsonSchema,
)]
#[serde(default, deny_unknown_fields)]
pub struct RdmaQos {
    /// Native InfiniBand service level (0..=15).
    pub service_level: u8,
    /// RoCE GRH traffic class, including DSCP and ECN bits.
    pub traffic_class: u8,
}

impl RdmaQos {
    /// Checks that the InfiniBand service level fits in four bits.
    pub fn validate(&self) -> Result<()> {
        if self.service_level > 15 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "RDMA service_level must be in 0..=15, got {}",
                    self.service_level
                ),
            ));
        }
        Ok(())
    }

    pub(crate) fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Socket pool configuration.
///
/// Configures listener behavior and transport resources.
/// Use sizes such as `"256MiB"` and durations
/// such as `"30s"`. Time keys omit the Rust field's `_ms` or `_us` suffix.
///
/// # Examples
///
/// ```rust
/// use ruapc::{ListenMode, SocketPoolConfig};
///
/// let config = SocketPoolConfig {
///     listen_mode: ListenMode::TCP | ListenMode::HTTP,
///     ..Default::default()
/// };
/// ```
#[derive(Deserialize, Serialize, Debug, PartialEq, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct SocketPoolConfig {
    /// Nonempty set of accepted protocols, combined with `|`. Defaults to TCP.
    /// Outbound transport is part of each [`Endpoint`](crate::Endpoint), not
    /// this configuration.
    pub listen_mode: ListenMode,
    /// Buffer pool capacity in bytes. Ordinary pools grow in whole 64 MiB
    /// blocks. Each managed client sizes its own application pool. On the
    /// daemon this sizes transport, staging and RX.
    #[serde(with = "crate::units::size")]
    pub buffer_pool_memory: usize,
    /// Request transparent huge pages on 64-bit Linux (default false).
    /// Enabling this eagerly zeroes each new ordinary block. The SDK and
    /// daemon independently hint their shared arenas and IPC rings without
    /// extra zeroing. The kernel decides whether to use huge pages.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub buffer_pool_thp: bool,
    /// Default for new outbound RDMA calls, direct or through `ruapcd`.
    /// A [client setting](crate::Client::rdma_qos) or a
    /// [request override](crate::Client::with_rdma_qos) replaces the pair.
    #[serde(default, skip_serializing_if = "RdmaQos::is_default")]
    pub default_rdma_qos: RdmaQos,
    /// With [`Self::rdma_manager_sock`], allocate and register the entire
    /// application pool during context creation. The size must be a multiple
    /// of 1 MiB. Staging and replies still grow on demand. Defaults to false.
    #[cfg(target_os = "linux")]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub buffer_pool_preallocate: bool,
    /// Linux client-side RDMA manager socket. The client allocates shared
    /// application memory and the daemon registers it and runs RDMA calls.
    /// No local RDMA device is opened.
    #[cfg(target_os = "linux")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rdma_manager_sock: Option<std::path::PathBuf>,
    /// Number of independent submission/completion ring pairs that ruapcd
    /// offers to each SDK. Zero chooses 1–10 based on the QP target for
    /// one QoS session on one remote NIC and the Tokio thread count.
    /// Set 1–16 to override this on the daemon.
    #[cfg(target_os = "linux")]
    pub rdma_manager_lanes: usize,
    /// Number of ruapcd data workers shared by all clients. Zero uses the
    /// smallest of twice the startup QP estimate for one QoS session,
    /// the lane count and the number of Tokio runtime threads.
    /// Set 1–64 on the daemon to override the automatic count.
    #[cfg(target_os = "linux")]
    pub rdma_manager_workers: usize,
    /// Maximum concurrent SDK States per daemon, including handshakes.
    /// Each connected State needs its own arena thread and lane sockets.
    /// Defaults to 256. The daemon also checks descriptor headroom.
    #[cfg(target_os = "linux")]
    pub rdma_manager_max_clients: usize,
    /// Maximum concurrent SDK handshakes and local diagnostic queries. Defaults to 32.
    /// Both admission limits must be positive.
    #[cfg(target_os = "linux")]
    pub rdma_manager_max_handshakes: usize,
    /// Daemon-wide IPC worker progress timeout in milliseconds. The daemon
    /// supplies it to each SDK during connection setup. Missing heartbeats
    /// make live clients exit with status 70. Defaults to 30 s. Set zero
    /// on the daemon to disable probing and the extra SDK watchdog thread.
    #[cfg(target_os = "linux")]
    #[serde(rename = "rdma_manager_watchdog", with = "crate::units::millis")]
    pub rdma_manager_watchdog_ms: u32,
    /// Concurrent handler limit shared by generated services and built-in
    /// RPCs. Zero disables the cap. Excess calls are rejected with
    /// `Overloaded`. Allow room for nested calls and attachment validation.
    /// Custom [`Router::add_method`](crate::Router::add_method) callbacks
    /// manage their own admission.
    pub max_inflight_requests: usize,
    /// Base path for HTTP RPC, streaming, and documentation endpoints.
    /// Empty or `/` serves HTTP endpoints at the root.
    pub http_base_path: String,
    /// Headers to expose as [request metadata](crate::Metadata) on
    /// unary HTTP POSTs. Defaults to `["authorization"]`. An empty list
    /// disables all header imports. Names are case-insensitive and
    /// must be valid metadata keys after lowercasing. `x-ruapc-*` is reserved.
    /// A configured list replaces the default. The timeout header is
    /// processed independently.
    pub http_metadata_headers: Vec<String>,
    /// Direct RDMA settings. With the `rdma` feature, [`Self::default`] enables
    /// direct RDMA. Deserialization treats a missing field or JSON `null` as
    /// `None`. Use `"rdma": {}` for the default RDMA settings in JSON.
    /// A Linux manager socket disables local device discovery and registration.
    #[cfg(feature = "rdma")]
    #[serde(default)]
    pub rdma: Option<RdmaSocketPoolConfig>,
}

impl Default for SocketPoolConfig {
    fn default() -> Self {
        let config = Self::stream_only();
        #[cfg(feature = "rdma")]
        let config = Self {
            rdma: Some(RdmaSocketPoolConfig::default()),
            ..config
        };
        config
    }
}

impl SocketPoolConfig {
    /// Returns the default configuration with direct RDMA disabled.
    ///
    /// This skips local device discovery and registration even when another
    /// dependency enables RuaPC's `rdma` feature. The listener defaults to TCP.
    #[must_use]
    pub fn stream_only() -> Self {
        Self {
            listen_mode: ListenMode::TCP,
            buffer_pool_memory: DEFAULT_BUFFER_POOL_MEMORY,
            buffer_pool_thp: false,
            default_rdma_qos: RdmaQos::default(),
            #[cfg(target_os = "linux")]
            buffer_pool_preallocate: false,
            #[cfg(target_os = "linux")]
            rdma_manager_sock: None,
            #[cfg(target_os = "linux")]
            rdma_manager_lanes: 0,
            #[cfg(target_os = "linux")]
            rdma_manager_workers: 0,
            #[cfg(target_os = "linux")]
            rdma_manager_max_clients: 256,
            #[cfg(target_os = "linux")]
            rdma_manager_max_handshakes: 32,
            #[cfg(target_os = "linux")]
            rdma_manager_watchdog_ms: 30_000,
            max_inflight_requests: 0,
            http_base_path: String::new(),
            http_metadata_headers: vec!["authorization".into()],
            #[cfg(feature = "rdma")]
            rdma: None,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.default_rdma_qos.validate()?;
        if self.listen_mode.is_empty() || !ListenMode::UNIFIED.contains(self.listen_mode) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "listen_mode must contain at least one of TCP, HTTP or WS and no unknown bits"
                    .into(),
            ));
        }
        if self.buffer_pool_memory == 0 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "buffer_pool_memory must be nonzero".into(),
            ));
        }
        #[cfg(target_os = "linux")]
        if self.rdma_manager_sock.is_some()
            && self.buffer_pool_preallocate
            && !self.buffer_pool_memory.is_multiple_of(1 << 20)
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "buffer_pool_preallocate requires buffer_pool_memory to be a multiple of 1 MiB"
                    .into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn normalized_http_base_path(&self) -> Result<String> {
        if self.http_base_path.contains(['?', '#']) {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "http_base_path must not contain a query or fragment".into(),
            ));
        }

        let path = self.http_base_path.trim_matches('/');
        if path.is_empty() {
            return Ok(String::new());
        }

        let path = format!("/{path}");
        format!("http://localhost{path}/_rpc")
            .parse::<hyper::Uri>()
            .map_err(|error| {
                Error::new(
                    ErrorKind::InvalidArgument,
                    format!("invalid http_base_path: {error}"),
                )
            })?;
        Ok(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_uses_transport_defaults() {
        let config = SocketPoolConfig::default();
        assert_eq!(config.listen_mode, ListenMode::TCP);
        assert_eq!(config.buffer_pool_memory, DEFAULT_BUFFER_POOL_MEMORY);
        assert!(!config.buffer_pool_thp);
        assert!(!SocketPoolConfig::stream_only().buffer_pool_thp);
        assert!(config.http_base_path.is_empty());
        #[cfg(feature = "rdma")]
        assert_eq!(config.rdma, Some(RdmaSocketPoolConfig::default()));
    }

    #[test]
    fn rdma_qos_defaults_and_validation_do_not_require_local_devices() {
        let config = SocketPoolConfig::stream_only();
        assert_eq!(config.default_rdma_qos, RdmaQos::default());
        assert!(
            serde_json::to_value(&config)
                .unwrap()
                .get("default_rdma_qos")
                .is_none()
        );
        let mut config: SocketPoolConfig = serde_json::from_str(
            r#"{"default_rdma_qos":{"service_level":15,"traffic_class":255}}"#,
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.default_rdma_qos,
            RdmaQos {
                service_level: 15,
                traffic_class: 255
            }
        );
        assert_eq!(
            serde_json::from_value::<SocketPoolConfig>(serde_json::to_value(&config).unwrap())
                .unwrap(),
            config,
        );
        config.default_rdma_qos.service_level = 16;
        let err = config.validate().unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidArgument);
        assert!(err.msg.contains("service_level"));
    }

    #[test]
    fn http_metadata_headers_default_and_explicit_empty_list_roundtrip() {
        let mut config: SocketPoolConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(config.http_metadata_headers, ["authorization"]);
        config.http_metadata_headers.clear();
        let json = serde_json::to_value(&config).unwrap();
        assert_eq!(json["http_metadata_headers"], serde_json::json!([]));
        assert_eq!(
            serde_json::from_value::<SocketPoolConfig>(json).unwrap(),
            config
        );
    }

    #[test]
    fn buffer_pool_thp_defaults_off_and_roundtrips_opt_in() {
        let config: SocketPoolConfig = serde_json::from_str("{}").unwrap();
        assert!(!config.buffer_pool_thp);
        let json = serde_json::to_value(&config).unwrap();
        assert!(json.get("buffer_pool_thp").is_none());

        let config: SocketPoolConfig = serde_json::from_str(r#"{"buffer_pool_thp":true}"#).unwrap();
        assert!(config.buffer_pool_thp);
        let json = serde_json::to_value(&config).unwrap();
        assert_eq!(json["buffer_pool_thp"], true);
        assert_eq!(
            serde_json::from_value::<SocketPoolConfig>(json).unwrap(),
            config
        );
    }

    #[test]
    fn listen_mode_requires_known_nonempty_protocols() {
        for listen_mode in [
            ListenMode::empty(),
            ListenMode::from_bits_retain(0x80),
            ListenMode::TCP | ListenMode::from_bits_retain(0x80),
        ] {
            let config = SocketPoolConfig {
                listen_mode,
                ..Default::default()
            };
            assert_eq!(
                config.validate().unwrap_err().kind,
                ErrorKind::InvalidArgument
            );
        }
        let config: SocketPoolConfig =
            serde_json::from_str(r#"{"listen_mode":"http|ws"}"#).unwrap();
        assert_eq!(config.listen_mode, ListenMode::HTTP | ListenMode::WS);
        config.validate().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn only_managed_preallocation_requires_whole_mib() {
        let mut config = SocketPoolConfig {
            rdma_manager_sock: Some("/run/ruapc/manager.sock".into()),
            buffer_pool_memory: (1 << 20) + 1,
            ..Default::default()
        };
        assert!(!config.buffer_pool_preallocate);
        config.validate().unwrap();
        config.buffer_pool_preallocate = true;
        assert_eq!(
            config.validate().unwrap_err().kind,
            ErrorKind::InvalidArgument
        );
        config.rdma_manager_sock = None;
        config.validate().unwrap();
        let config: SocketPoolConfig = serde_json::from_str(
            r#"{"rdma_manager_sock":"manager.sock","buffer_pool_preallocate":true}"#,
        )
        .unwrap();
        assert!(config.buffer_pool_preallocate);
        config.validate().unwrap();
    }

    #[test]
    fn normalizes_http_base_path() {
        for (input, expected) in [("", ""), ("/", ""), ("api", "/api"), ("/api/", "/api")] {
            let config = SocketPoolConfig {
                http_base_path: input.to_string(),
                ..Default::default()
            };
            assert_eq!(config.normalized_http_base_path().unwrap(), expected);
        }

        for input in ["/api?version=1", "/api#docs", "/not valid"] {
            let config = SocketPoolConfig {
                http_base_path: input.to_string(),
                ..Default::default()
            };
            assert!(config.normalized_http_base_path().is_err());
        }
    }

    #[test]
    fn config_serde_roundtrip() {
        let config = SocketPoolConfig {
            listen_mode: ListenMode::UNIFIED,
            ..Default::default()
        };
        let json = serde_json::to_string(&config).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap()["buffer_pool_memory"],
            "256MiB"
        );
        let recovered: SocketPoolConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(recovered, config);
        assert!(serde_json::from_str::<SocketPoolConfig>(r#"{"socket_type":"UNIFIED"}"#).is_err());
        assert_eq!(
            serde_json::from_str::<SocketPoolConfig>("{}")
                .unwrap()
                .buffer_pool_memory,
            DEFAULT_BUFFER_POOL_MEMORY
        );
        let invalid = SocketPoolConfig {
            buffer_pool_memory: 0,
            ..Default::default()
        };
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn pool_sizes_preserve_exact_limits() {
        let config: SocketPoolConfig =
            serde_json::from_str(r#"{"buffer_pool_memory":"1.5 MiB"}"#).unwrap();
        assert_eq!(config.buffer_pool_memory, 1_572_864);
        assert_eq!(
            serde_json::to_value(&config).unwrap()["buffer_pool_memory"],
            "1536KiB"
        );
        for bad in ["1.5B", "1ms", "18446744073709551616B", "16EiB"] {
            let json = serde_json::json!({"buffer_pool_memory":bad});
            assert!(serde_json::from_value::<SocketPoolConfig>(json).is_err());
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn manager_watchdog_uses_whole_milliseconds_with_or_without_local_rdma() {
        let config: SocketPoolConfig =
            serde_json::from_str(r#"{"rdma_manager_watchdog":"1.5s"}"#).unwrap();
        assert_eq!(config.rdma_manager_watchdog_ms, 1500);
        assert_eq!(
            serde_json::to_value(&config).unwrap()["rdma_manager_watchdog"],
            "1s 500ms"
        );
        for bad in ["500us", "4294967296ms", "1MiB"] {
            let json = serde_json::json!({"rdma_manager_watchdog":bad});
            assert!(serde_json::from_value::<SocketPoolConfig>(json).is_err());
        }
    }
}
