//! Framed streams and RDMA endpoints, direct or through a local ruapcd.

use std::time::Duration;

use ruapc::{Client, Context, Endpoint, RdmaQos, SocketPoolConfig, Transport};
use tokio::net::lookup_host;

use super::{Network, PreparedRequest, Result};

fn url_parts(url: &str) -> Result<(&str, &str)> {
    if url.contains(['?', '#']) {
        return Err("server URLs cannot contain a query or fragment".into());
    }
    url.split_once("://")
        .ok_or_else(|| "expected a server URL such as tcp://localhost:8000".into())
}

/// Split off /Service/method. A trailing slash keeps an entire HTTP base
/// path (for example /api/v1/) on the server.
pub(super) fn split_target(url: &str) -> Result<(&str, Option<&str>)> {
    let (scheme, address) = url_parts(url)?;
    let Some((_, path)) = address.split_once('/') else {
        return Ok((url, None));
    };
    if path.is_empty() {
        return Ok((url, None));
    }
    let http = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("http+rdma");
    let method = if http {
        if path.ends_with('/') || !path.contains('/') {
            return Ok((url, None));
        }
        // An HTTP prefix can itself contain any number of slashes.
        match path.rsplitn(3, '/').nth(2) {
            Some(base) => &path[base.len() + 1..],
            None => path,
        }
    } else {
        path
    };
    if !super::schema::is_method(method) {
        return Err(super::METHOD_REQUIRED.into());
    }
    Ok((&url[..url.len() - method.len() - 1], Some(method)))
}

enum Address<'a> {
    Numeric(Endpoint),
    Host {
        transport: Transport,
        rdma: bool,
        name: &'a str,
        port: u16,
    },
}

impl<'a> Address<'a> {
    fn parse(url: &'a str) -> Result<(Self, &'a str)> {
        let (scheme, address) = url_parts(url)?;
        let (base, rdma) = match scheme.split_once('+') {
            Some((base, suffix)) if suffix.eq_ignore_ascii_case("rdma") => (base, true),
            _ => (scheme, false),
        };
        let (address, base_path) = match address.split_once('/') {
            Some((address, path)) if path.is_empty() || base.eq_ignore_ascii_case("http") => {
                (address, path)
            }
            Some(_) => return Err("only http:// and http+rdma:// accept a base path".into()),
            None => (address, ""),
        };
        if let Ok(endpoint) = format!("{scheme}://{address}").parse() {
            return Ok((Self::Numeric(endpoint), base_path));
        }
        // Only the CLI resolves names. Explicit groups retain Endpoint's
        // numeric-only syntax and represent one equivalent set of addresses.
        let transport = match base.parse() {
            Ok(transport @ (Transport::TCP | Transport::WS | Transport::HTTP)) => transport,
            _ => return Err(
                "expected tcp://, ws://, http:// or a +rdma endpoint such as tcp+rdma://HOST:PORT"
                    .into(),
            ),
        };
        if let Some((name, port)) = address.rsplit_once(':')
            && !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
            && let Ok(port) = port.parse()
        {
            return Ok((
                Self::Host {
                    transport,
                    rdma,
                    name,
                    port,
                },
                base_path,
            ));
        }
        Err(format!(
            "expected {scheme}://HOST:PORT or a comma-separated group of numeric IP:PORT addresses"
        )
        .into())
    }

    fn is_rdma(&self) -> bool {
        match self {
            Self::Numeric(endpoint) => endpoint.transport() == Transport::RDMA,
            Self::Host { rdma, .. } => *rdma,
        }
    }

    async fn resolve(self) -> Result<Endpoint> {
        match self {
            Self::Numeric(endpoint) => Ok(endpoint),
            Self::Host {
                transport,
                rdma,
                name,
                port,
            } => {
                let addrs = lookup_host((name, port))
                    .await
                    .map_err(|err| format!("cannot resolve {name}: {err}"))?;
                Ok(if rdma {
                    Endpoint::rdma(transport, addrs)?
                } else {
                    Endpoint::new(transport, addrs)?
                })
            }
        }
    }
}

impl Network {
    fn check_stream_options(&self) -> Result<()> {
        for (set, flag) in [
            (self.rdma_config.is_some(), "--rdma-config"),
            (self.ruapcd.is_some(), "--ruapcd"),
            (self.service_level.is_some(), "--service-level"),
            (self.traffic_class.is_some(), "--traffic-class"),
        ] {
            if set {
                return Err(
                    format!("{flag} requires a +rdma URL, e.g. tcp+rdma://localhost:8000").into(),
                );
            }
        }
        Ok(())
    }

    async fn pool_config(&self, rdma: bool, base_path: &str) -> Result<SocketPoolConfig> {
        let mut config = SocketPoolConfig {
            http_base_path: base_path.into(),
            ..SocketPoolConfig::stream_only()
        };
        if self.pool_mem_bytes != 0 {
            config.buffer_pool_memory = self.pool_mem_bytes;
        }
        if !rdma {
            self.check_stream_options()?;
            return Ok(config);
        }
        config.default_rdma_qos = RdmaQos {
            service_level: self.service_level.unwrap_or_default(),
            traffic_class: self.traffic_class.unwrap_or_default(),
        };

        // An explicit direct configuration takes precedence over an ambient
        // manager. Never try the other backend when the selected one fails.
        let socket = self
            .ruapcd
            .clone()
            .or_else(|| super::ruapcd_from_env().filter(|_| self.rdma_config.is_none()));
        if let Some(path) = socket {
            if !base_path.is_empty() {
                return Err(
                    "configure the HTTP bootstrap base path on ruapcd when using a manager".into(),
                );
            }
            #[cfg(target_os = "linux")]
            return Ok(SocketPoolConfig {
                rdma_manager_sock: Some(path),
                ..config
            });
            #[cfg(not(target_os = "linux"))]
            return Err("ruapcd requires Linux".into());
        }

        #[cfg(feature = "rdma")]
        {
            let rdma = match self.rdma_config.as_deref() {
                Some("-") => return Err("--rdma-config requires a file path".into()),
                Some(path) => {
                    // A slow filesystem or FIFO must not block the setup timer.
                    let path = path.to_owned();
                    tokio::task::spawn_blocking(move || -> Result<_> {
                        serde_json::from_str(&super::read_file(&path)?)
                            .map_err(|err| format!("invalid --rdma-config {path}: {err}").into())
                    })
                    .await??
                }
                None => Default::default(),
            };
            Ok(SocketPoolConfig {
                rdma: Some(rdma),
                ..config
            })
        }
        #[cfg(not(feature = "rdma"))]
        Err(
            "direct RDMA requires a build with --features rdma. To use ruapcd, pass \
             --ruapcd PATH or set RUAPC_RUAPCD"
                .into(),
        )
    }

    async fn context(&self, url: &str) -> Result<Context> {
        let (address, base_path) = Address::parse(url)?;
        let rdma = address.is_rdma();
        let config = self.pool_config(rdma, base_path).await?;
        let endpoint = address.resolve().await?;
        let ctx = if rdma {
            // Device discovery and the local manager handshake are blocking.
            tokio::task::spawn_blocking(move || Context::create(&config)).await??
        } else {
            Context::create(&config)?
        };
        Ok(ctx.with_endpoint(endpoint))
    }
}

/// Reuse one SDK state and its pool across all benchmark workers.
pub(super) struct Peer {
    client: Client,
    ctx: Context,
}

impl Peer {
    pub(super) async fn open(url: &str, network: &Network) -> Result<Self> {
        let budget = Duration::from_millis(network.timeout_ms.get().into());
        // DNS and local setup run before the SDK's RPC deadlines start.
        let ctx = tokio::time::timeout(budget, network.context(url))
            .await
            .map_err(|_| format!("setup timed out after {} ms", network.timeout_ms))??;
        let client = Client {
            timeout: budget,
            connect_timeout: budget,
            max_retries: 0,
            ..Client::default()
        };
        Ok(Self { ctx, client })
    }

    fn rpc_result<T>(&self, result: ruapc::Result<T>) -> Result<T> {
        match result {
            Err(err) if err.kind == ruapc::ErrorKind::Timeout => Err(format!(
                "RPC timed out ({} ms per stage)",
                self.client.timeout.as_millis()
            )
            .into()),
            other => Ok(other?),
        }
    }

    pub(super) async fn openapi(&self, metadata: ruapc::Metadata) -> Result<String> {
        let client = self.client.with_metadata(metadata);
        self.rpc_result(ruapc::fetch_openapi(client, &self.ctx).await)
    }

    pub(super) async fn call(
        &self,
        method: &ruapc::JsonMethod,
        request: &PreparedRequest,
    ) -> Result<ruapc::JsonReply> {
        let client = self.client.with_metadata(request.metadata.clone());
        self.rpc_result(method.call(client, &self.ctx, &request.body).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn method_urls_preserve_the_complete_server_address() {
        for server in [
            "tcp+rdma://[::1]:8000,127.0.0.1:8000",
            "ws://db.local:80",
            "HTTP://localhost:8000",
            "http+rdma://[::1]:8000/api/v1",
        ] {
            let target = format!("{server}/Catalog.v1/get");
            assert_eq!(
                split_target(&target).unwrap(),
                (server, Some("Catalog.v1/get"))
            );
            let root = format!("{server}/");
            assert_eq!(split_target(&root).unwrap(), (root.as_str(), None));
        }
        let prefix = "http://localhost:8000/api";
        assert_eq!(split_target(prefix).unwrap(), (prefix, None));
    }

    #[test]
    fn addresses_distinguish_rdma_bootstrap_from_streams() {
        for scheme in ["tcp", "ws", "HTTP"] {
            let url = format!("{scheme}+rdma://db.local:80");
            let (host, _) = Address::parse(&url).unwrap();
            assert!(host.is_rdma());
            assert!(matches!(
                host,
                Address::Host {
                    name: "db.local",
                    port: 80,
                    ..
                }
            ));
            let group = format!("{scheme}+rdma://[::1]:8000,127.0.0.1:8000");
            let (peer, _) = Address::parse(&group).unwrap();
            assert!(peer.is_rdma());
            assert!(matches!(peer, Address::Numeric(_)));
        }
        for scheme in ["tcp", "ws", "HTTP"] {
            let url = format!("{scheme}://localhost:80");
            let (address, path) = Address::parse(&url).unwrap();
            assert!(!address.is_rdma());
            assert!(path.is_empty());
        }
    }

    #[test]
    fn http_base_path_belongs_to_the_pool_not_the_endpoint() {
        let (address, path) = Address::parse("http://[::1]:8000,127.0.0.1:8000/api/v1").unwrap();
        assert!(
            matches!(address, Address::Numeric(ep) if ep.transport() == Transport::HTTP && ep.addrs().len() == 2)
        );
        assert_eq!(path, "api/v1");
    }

    #[tokio::test]
    async fn network_options_require_units_and_check_limits() {
        use clap::Parser as _;

        let base = ["ruapc", "tcp://localhost:8000"];
        let network = crate::Cli::try_parse_from(base).unwrap().network;
        assert_eq!(network.timeout_ms.get(), 30_000);
        assert_eq!(
            network.pool_config(false, "").await.unwrap(),
            SocketPoolConfig::stream_only()
        );
        let flags = ["--timeout=2s", "--pool-mem=1GiB"];
        let cli = crate::Cli::try_parse_from(base.into_iter().chain(flags)).unwrap();
        assert_eq!(cli.network.timeout_ms.get(), 2000);
        let config = cli.network.pool_config(false, "").await.unwrap();
        assert_eq!(config.buffer_pool_memory, 1 << 30);
        for flag in [
            "--timeout=0s",
            "--timeout=1us",
            "--timeout=4294967296ms",
            "--timeout=2000",
            "--pool-mem=1024",
            "--pool-mem=18446744073709551616B",
        ] {
            assert!(crate::Cli::try_parse_from(base.into_iter().chain([flag])).is_err());
        }
    }

    #[tokio::test]
    async fn qos_flags_require_rdma_and_respect_field_widths() {
        use clap::Parser as _;

        for flag in ["--service-level=0", "--traffic-class=0"] {
            let cli = crate::Cli::try_parse_from(["ruapc", "tcp://localhost:8000", flag]).unwrap();
            let error = cli.network.pool_config(false, "").await.unwrap_err();
            assert!(error.to_string().contains("requires a +rdma URL"));
        }
        for flag in ["--service-level=16", "--traffic-class=256"] {
            assert!(
                crate::Cli::try_parse_from(["ruapc", "tcp+rdma://localhost:8000", flag]).is_err()
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_client_sets_both_qos_values_without_direct_rdma() {
        use clap::Parser as _;

        let cli = crate::Cli::try_parse_from([
            "ruapc",
            "tcp+rdma://localhost:8000/Store/get",
            "--service-level=15",
            "call",
            "--ruapcd=demo.sock",
            "--traffic-class=255",
        ])
        .unwrap();
        let config = cli.network.pool_config(true, "").await.unwrap();
        assert_eq!(config.rdma_manager_sock, Some("demo.sock".into()));
        assert_eq!(
            config.default_rdma_qos,
            RdmaQos {
                service_level: 15,
                traffic_class: 255
            }
        );
    }

    #[cfg(feature = "rdma")]
    #[tokio::test]
    async fn qos_flags_work_with_direct_rdma_config() {
        use clap::Parser as _;

        let path =
            std::env::temp_dir().join(format!("ruapc-sl-{}.json", getrandom::u64().unwrap()));
        std::fs::write(
            &path,
            r#"{
                "connection":{"recv_queue_len":16,"max_msg_size":"32KiB"},
                "polling":{"poll_spin":"150us"}
            }"#,
        )
        .unwrap();
        let cli = crate::Cli::try_parse_from([
            "ruapc",
            "tcp+rdma://localhost:8000",
            "--rdma-config",
            path.to_str().unwrap(),
            "--service-level=3",
        ])
        .unwrap();
        let pool = cli.network.pool_config(true, "").await;
        std::fs::remove_file(path).unwrap();
        let pool = pool.unwrap();
        let rdma = pool.rdma.unwrap();
        assert_eq!(rdma.connection.recv_queue_len, 16);
        assert_eq!(rdma.connection.max_msg_size, 32 << 10);
        assert_eq!(rdma.polling.poll_spin_us, 150);
        assert_eq!(
            pool.default_rdma_qos,
            RdmaQos {
                service_level: 3,
                traffic_class: 0
            }
        );
    }

    #[test]
    fn invalid_addresses_are_rejected() {
        for url in [
            "localhost:80",
            "http://localhost",
            "http://localhost:8000/api?query",
            "http://localhost:8000/api#frag",
            "ws+rdma://127.0.0.1:8000/api",
            "tcp://localhost:80,localhost:81",
            "tcp://localhost:80/base",
            "tcp://localhost",
            "ws://user@host:80",
            "ws://localhost:65536",
            "rdma://127.0.0.1:80",
            "https://localhost",
        ] {
            assert!(Address::parse(url).is_err(), "{url}");
        }
    }
}
