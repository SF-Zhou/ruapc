//! Exercise the URL-based CLI against real RPC listeners.
#![forbid(unsafe_code)]

use std::{
    fs,
    io::Write,
    net::SocketAddr,
    process::{Output, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use ruapc::{Context, Error, ErrorKind, ListenMode, Router, Server, SocketPoolConfig};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

const STREAMS: [(ListenMode, &str, &str); 3] = [
    (ListenMode::HTTP, "http", "/api/v1"),
    (ListenMode::TCP, "tcp", ""),
    (ListenMode::WS, "ws", ""),
];

const ECHO_JSON: &str = r#""xxxxxxxxxxxxxxxx""#;

#[derive(serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
struct Text(String);

#[derive(Debug, serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
enum Rejection {
    Zero,
    Framework(Error),
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for Rejection {}

impl From<Error> for Rejection {
    fn from(value: Error) -> Self {
        Self::Framework(value)
    }
}

#[derive(Clone, serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
struct Query {
    #[schemars(example = 42)]
    id: u64,
    #[schemars(example = &"alice")]
    name: String,
    enabled: bool,
    tags: Vec<String>,
    limit: Option<u32>,
}

#[ruapc::service]
trait Lookup {
    async fn get(&self, ctx: &Context, id: &Option<u64>) -> ruapc::Result<u64>;
    async fn budget(&self, ctx: &Context, req: &()) -> ruapc::Result<u32>;
    async fn echo(&self, ctx: &Context, text: &Text) -> ruapc::Result<String>;
    async fn search(&self, ctx: &Context, query: &Query) -> ruapc::Result<Query>;
    async fn wide(&self, ctx: &Context, id: &u128) -> Result<u128, Rejection>;
}

#[derive(Default)]
struct Service {
    echoes: AtomicUsize,
    echo_delay: Duration,
}

impl Lookup for Service {
    async fn get(&self, _: &Context, id: &Option<u64>) -> ruapc::Result<u64> {
        id.ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "missing id".into()))
    }

    async fn budget(&self, ctx: &Context, _: &()) -> ruapc::Result<u32> {
        Ok(ctx.msg_meta().timeout_ms)
    }

    async fn echo(&self, _: &Context, text: &Text) -> ruapc::Result<String> {
        self.echoes.fetch_add(1, Ordering::Relaxed);
        if !self.echo_delay.is_zero() {
            tokio::time::sleep(self.echo_delay).await;
        }
        Ok(text.0.clone())
    }

    async fn search(&self, _: &Context, query: &Query) -> ruapc::Result<Query> {
        Ok(query.clone())
    }

    async fn wide(&self, _: &Context, id: &u128) -> Result<u128, Rejection> {
        (*id != 0).then_some(*id).ok_or(Rejection::Zero)
    }
}

async fn listen(listen_mode: ListenMode) -> (Server, SocketAddr) {
    listen_with(listen_mode, Arc::default()).await
}

async fn listen_with(listen_mode: ListenMode, service: Arc<Service>) -> (Server, SocketAddr) {
    let mut router = Router::default();
    service.ruapc_export(&mut router);
    let config = SocketPoolConfig {
        listen_mode,
        http_base_path: "/api/v1".into(),
        ..SocketPoolConfig::stream_only()
    };
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    (server, addr)
}

async fn serve_http() -> (Server, String) {
    let (server, addr) = listen(ListenMode::HTTP).await;
    (server, format!("http://{addr}/api/v1/"))
}

async fn run(args: &[&str], input: &[u8], exit_code: i32) -> Vec<u8> {
    run_with_url(args, input, exit_code, "").await
}

async fn execute(
    args: &[&str],
    input: &[u8],
    exit_code: i32,
    url: &str,
    manager: Option<&str>,
) -> Output {
    let output = timeout(Duration::from_secs(10), async {
        let mut child = Command::new(env!("CARGO_BIN_EXE_ruapc"))
            .args(args)
            .env("RUAPC_URL", url)
            .env_remove("RUAPC_RUAPCD")
            .envs(manager.map(|sock| ("RUAPC_RUAPCD", sock)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).await.unwrap();
        child.wait_with_output().await.unwrap()
    })
    .await
    .unwrap();
    assert_eq!(output.status.code(), Some(exit_code), "{args:?} {output:?}");
    output
}

async fn run_with_url(args: &[&str], input: &[u8], exit_code: i32, url: &str) -> Vec<u8> {
    let output = execute(args, input, exit_code, url, None).await;
    match exit_code {
        0 | 3 => assert!(output.stderr.is_empty(), "{output:?}"),
        _ => {
            assert!(output.stdout.is_empty(), "{output:?}");
            assert!(!output.stderr.is_empty(), "{output:?}");
            return output.stderr;
        }
    }
    output.stdout
}

#[tokio::test]
async fn schema_prints_the_server_document_or_a_method_with_its_components() {
    let (server, url) = serve_http().await;
    // The trailing slash keeps both HTTP prefix segments in the server URL.
    let schema = run(&[&url, "--schema"], b"", 0).await;
    assert_eq!(
        schema.trim_ascii(),
        serde_json::to_vec(&server.state().router.openapi).unwrap()
    );
    assert_eq!(run_with_url(&["--schema"], b"", 0, &url).await, schema);
    let document: Value = serde_json::from_slice(&schema).unwrap();
    assert_eq!(document["servers"][0]["url"], "/api/v1");
    let post = &document["paths"]["/Lookup/get"]["post"];
    let output = run_with_url(&["Lookup/get", "--schema"], b"", 0, &url).await;
    assert_eq!(
        run(&[&format!("{url}Lookup/get"), "--schema"], b"", 0).await,
        output
    );
    let missing = run(&[&format!("{url}Missing/get")], b"", 1).await;
    assert!(String::from_utf8_lossy(&missing).contains("Missing/get"));
    assert!(String::from_utf8_lossy(&missing).contains("Lookup/get"));
    server.stop();
    server.join().await;

    let description: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(description["method"], "Lookup/get");
    assert_eq!(description["request"]["nullable"], true);
    let reference = description["response"]["$ref"].as_str().unwrap();
    assert!(
        description
            .pointer(reference.strip_prefix('#').unwrap())
            .is_some()
    );
    assert_eq!(
        description["request"],
        post["requestBody"]["content"]["application/json"]["schema"]
    );
    assert_eq!(
        description["response"],
        post["responses"]["200"]["content"]["application/json"]["schema"]
    );
}

#[tokio::test]
async fn a_url_alone_describes_the_server_or_method_without_calling_it() {
    let service = Arc::new(Service::default());
    let (server, addr) = listen_with(ListenMode::TCP, service.clone()).await;
    let url = format!("tcp://{addr}");
    let text = run(&[&url], b"", 0).await;
    assert_eq!(text, run(&[&format!("{url}/")], b"", 0).await);
    assert_eq!(text, run_with_url(&[], b"", 0, &url).await);
    let text = std::str::from_utf8(&text).unwrap();
    assert!(text.contains("Lookup\n  budget\n  echo\n  get\n  search\n  wide\n"));
    assert!(text.contains("SchemaService\n  openapi\n"));
    assert!(text.contains("MemoryService"));

    let method = format!("{url}/Lookup/echo");
    let summary = run_with_url(&[&method], b"", 0, "invalid://host").await;
    assert!(summary.starts_with(b"Lookup/echo\n  Request"));
    assert_eq!(summary, run_with_url(&["Lookup/echo"], b"", 0, &url).await);
    let description = run(&[&method, "--schema"], b"", 0).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&description).unwrap()["method"],
        "Lookup/echo"
    );
    run(&[&method, "--example"], b"", 0).await;
    // A request body or a misplaced/unknown action must never invoke the method.
    for args in [
        &["call", &method, "-d", ECHO_JSON][..],
        &["call", "-d", ECHO_JSON],
        &[&method, "-d", ECHO_JSON],
        &[&method, "invoke", "-d", ECHO_JSON],
        &[&method, "--schema", "call", "-d", ECHO_JSON],
        &[&method, "call", "--schema", "-d", ECHO_JSON],
    ] {
        run_with_url(args, b"", 2, &url).await;
    }
    assert_eq!(service.echoes.load(Ordering::Relaxed), 0);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn request_examples_can_be_reused_for_calls_from_files() {
    let (server, url) = serve_http().await;
    let example = run_with_url(&["Lookup/search", "--example"], b"", 0, &url).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&example).unwrap(),
        json!({"id": 42, "name": "alice", "enabled": false, "tags": []})
    );
    let path = std::env::temp_dir().join(format!("ruapc-request-{}.json", std::process::id()));
    let mut file = fs::File::create_new(&path).unwrap();
    file.write_all(&example).unwrap();
    let name = path.to_str().unwrap();
    let target = format!("{url}Lookup/search");
    let result = run(&[&target, "call", "--file", name], b"", 0).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&result).unwrap()["Ok"]["id"],
        42
    );
    file.set_len(1).unwrap();
    drop(file);
    let invalid = run(&[&target, "call", "--file", name], b"", 1).await;
    assert!(String::from_utf8_lossy(&invalid).contains("invalid JSON"));
    fs::remove_file(path).unwrap();
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn fields_match_the_registered_service() {
    let (server, url) = serve_http().await;
    let result = run_with_url(
        &[
            "Lookup/search",
            "call",
            "-f",
            "id=18446744073709551615",
            "--field",
            "name=a=b",
            "-f",
            "enabled=true",
            "-f",
            r#"tags=["rust","rpc"]"#,
        ],
        b"",
        0,
        &url,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&result).unwrap(),
        json!({"Ok":{"id":u64::MAX,"name":"a=b","enabled":true,"tags":["rust","rpc"],"limit":null}})
    );
    let target = format!("{url}Lookup/search");
    let duplicate = run(&[&target, "call", "-f", "id=1", "-f", "id=2"], b"", 1).await;
    assert!(String::from_utf8_lossy(&duplicate).contains("duplicate field"));
    run(&[&target, "call", "-f", "tags=["], b"", 1).await;
    run(&[&target, "call", "-f", "id=1", "-d", "{}"], b"", 2).await;
    run(&[&target, "--example", "--schema"], b"", 2).await;
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn call_preserves_the_result_envelope_and_reports_rpc_errors() {
    let (server, url) = serve_http().await;
    let echo = run(
        &[&format!("{url}Lookup/echo"), "call", "-d", ECHO_JSON],
        b"",
        0,
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&echo).unwrap(),
        json!({"Ok": "x".repeat(16)})
    );
    // A manager configured in the shell must not affect stream calls.
    let target = format!("{url}Lookup/get");
    let args = [&target, "call", "-d", "42"];
    let direct = execute(&args, b"", 0, "", Some("unused.sock")).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&direct.stdout).unwrap(),
        json!({"Ok": 42})
    );

    let args = [&target, "call", "--data", "-"];
    let piped = run(&args, b"18446744073709551615\n", 0).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&piped).unwrap(),
        json!({"Ok": u64::MAX})
    );

    // Omitting --data sends null, which the handler explicitly rejects.
    let rejected = run(&[&target, "call"], b"", 3).await;
    assert_eq!(
        serde_json::from_slice::<ruapc::Result<u64>>(&rejected).unwrap(),
        Err(Error::new(ErrorKind::InvalidArgument, "missing id".into()))
    );
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn framed_calls_preserve_json_errors_and_budgets_on_each_transport() {
    for (mode, scheme, path) in STREAMS {
        let (server, addr) = listen(mode).await;
        let url = format!("{scheme}://{addr}{path}");

        let id = u128::MAX.to_string();
        let reply = run_with_url(&["Lookup/wide", "call", "-d", "-"], id.as_bytes(), 0, &url).await;
        assert_eq!(reply, format!("{{\"Ok\":{id}}}\n").as_bytes());

        let rejected = run(&[&format!("{url}/Lookup/wide"), "call", "-d", "0"], b"", 3).await;
        assert_eq!(rejected, b"{\"Err\":\"Zero\"}\n");
        let missing = run(&[&format!("{url}/Missing/get"), "call"], b"", 3).await;
        let error = serde_json::from_slice::<ruapc::Result<()>>(&missing)
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidArgument);
        assert!(error.msg.contains("Missing/get"));

        let budget = run(
            &[
                &format!("{url}/Lookup/budget"),
                "call",
                "--timeout-ms",
                "5500",
            ],
            b"",
            0,
        )
        .await;
        let remaining = serde_json::from_slice::<ruapc::Result<u32>>(&budget)
            .unwrap()
            .unwrap();
        assert!((1..=5500).contains(&remaining));
        server.stop();
        server.join().await;
    }
}

#[tokio::test]
#[cfg(all(target_os = "linux", feature = "rdma"))]
async fn discovery_and_calls_use_direct_and_managed_rdma() {
    use ruapc::managed::test_utils::{Daemon, config};

    let mut config = config();
    config.http_base_path = "/bootstrap".into();
    let daemon = Daemon::start(env!("CARGO_BIN_EXE_ruapcd"), &config).await;
    let sock = daemon.sock.to_str().unwrap();
    let file = daemon.sock.with_file_name("rdma.json");
    let rdma = serde_json::to_vec(config.rdma.as_ref().unwrap()).unwrap();
    fs::write(&file, rdma).unwrap();
    let path = file.to_str().unwrap();
    let service = Arc::new(Service::default());
    let mut router = Router::default();
    service.clone().ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let http = format!("http+rdma://{addr}");
    let tcp = format!("tcp+rdma://{addr}");
    let manager = "--ruapcd";
    let direct = "--rdma-config";

    // The daemon supplies its own HTTP prefix. An explicit config selects
    // direct bootstrap even with an unusable manager socket in the environment.
    let managed_schema = execute(&[&http, "--schema"], b"", 0, "", Some(sock))
        .await
        .stdout;
    let document: Value = serde_json::from_slice(&managed_schema).unwrap();
    assert!(document["paths"]["/Lookup/echo"].is_object());
    let http_path = format!("{http}/bootstrap");
    let args = [&http_path, "--schema", direct, path];
    let direct_schema = execute(&args, b"", 0, "", Some("unused.sock")).await;
    assert_eq!(direct_schema.stdout, managed_schema);
    let error = run(&[&http_path, manager, sock], b"", 1).await;
    assert!(String::from_utf8_lossy(&error).contains("ruapcd"));
    let native = format!("{http_path}/Lookup/echo");
    let managed = format!("{http}/Lookup/echo");
    assert_eq!(
        run(&[&native, direct, path], b"", 0).await,
        run(&[&managed, manager, sock], b"", 0).await
    );

    // Without either option the CLI opens a direct RDMA client.
    let echo = format!("{tcp}/Lookup/echo");
    let call = [&echo, "call", "-d", ECHO_JSON];
    let reply = run(&call, b"", 0).await;
    assert_eq!(reply, b"{\"Ok\":\"xxxxxxxxxxxxxxxx\"}\n");
    let managed = [&echo, manager, sock, "call", "-d", ECHO_JSON];
    let explicit = execute(&managed, b"", 0, "", Some("unused.sock")).await;
    assert_eq!(explicit.stdout, reply);
    assert!(explicit.stderr.is_empty());

    assert_eq!(service.echoes.load(Ordering::Relaxed), 2);
    // Direct configuration takes the RDMA settings without a pool wrapper.
    fs::write(&file, r#"{"rdma":{}}"#).unwrap();
    let error = run(&[&tcp, direct, path], b"", 1).await;
    assert!(String::from_utf8_lossy(&error).contains("unknown field"));
    fs::remove_file(file).unwrap();
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn call_validates_inputs_before_sending() {
    let url = "tcp://127.0.0.1:1";
    let target = "tcp://127.0.0.1:1/Lookup/get";
    for args in [&[][..], &["--schema"]] {
        let error = run(args, b"", 2).await;
        assert!(String::from_utf8_lossy(&error).contains("ruapc <URL> [ACTION]"));
    }
    for args in [&["--help"][..], &[target, "call", "--help"]] {
        let help = run(args, b"", 0).await;
        let help = String::from_utf8(help).unwrap();
        assert!(help.contains("/EchoService/echo"), "{help}");
        assert!(!help.contains("--payload-size"));
    }
    run(&[url, "call", "Lookup/get", "-d", "1"], b"", 2).await;
    run(&[target, "call", "--payload-size=16"], b"", 2).await;
    run(&[target, "call", "--file=-", "-d", "1"], b"", 2).await;
    for args in [
        &[target, "call", "--file=-", "-t", "hello"][..],
        &[target, "call", "--file=-", "-f", "id=1"],
    ] {
        run(args, b"", 2).await;
    }
    for (data, hint) in [
        ("request.json", "--file PATH"),
        ("hello", "Quote JSON strings"),
        ("@", "expected a file path"),
        ("--json", "after --data"),
    ] {
        let message = run(&[target, "call", "-d", data], b"", 1).await;
        assert!(String::from_utf8_lossy(&message).contains(hint));
    }
}

#[tokio::test]
async fn malformed_or_missing_method_paths_fail_before_connecting() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("tcp://{}", listener.local_addr().unwrap());
    for path in [
        "Lookup",
        "/echo",
        "Lookup/echo/extra",
        "Lookup/echo?x",
        "Lookup/echo#fragment",
    ] {
        let target = format!("{url}/{path}");
        run(&[&target, "call", "--timeout-ms=100"], b"", 1).await;
    }
    run(&[&url, "--example", "--timeout-ms=100"], b"", 1).await;
    let method = format!("{url}/Lookup/echo");
    for args in [
        &["list", &url][..],
        &["list", "api.json"],
        &["describe", &method],
        &["schema", "export", &url],
        &[&url, "list"],
        &[&method, "describe"],
        &[&url, "schema", "export"],
        &[&url, "Lookup/echo"],
        &[&url, "--json"],
        &[&method, "--json"],
        &[&method, "--schema", "api.json"],
        &[&method, "--schema", "-"],
    ] {
        run(args, b"", 2).await;
    }
    let message = run(&[&url, "call", "-d", "null", "--timeout-ms=100"], b"", 1).await;
    assert!(String::from_utf8_lossy(&message).contains("Service/method"));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn rdma_options_must_match_the_transport_and_client_mode() {
    let url = "tcp+rdma://127.0.0.1:1";
    let direct = "--rdma-config";
    let manager = "--ruapcd";
    #[cfg(not(feature = "rdma"))]
    {
        let missing = run(&[url], b"", 1).await;
        assert!(String::from_utf8_lossy(&missing).contains("--features rdma"));
    }
    let method = format!("{url}/Lookup/echo");
    for conflict in [
        &[url, direct, "config.json", manager, "unused.sock"][..],
        &[
            &method,
            direct,
            "config.json",
            "call",
            manager,
            "unused.sock",
        ],
    ] {
        let message = run(conflict, b"", 2).await;
        assert!(String::from_utf8_lossy(&message).contains(manager));
    }
    let empty = run(&[url, "--schema", "--ruapcd="], b"", 2).await;
    assert!(String::from_utf8_lossy(&empty).contains(manager));
    for flag in [manager, direct] {
        let args = ["Lookup/get", "call", "-d", "1", flag, "unused"];
        let mismatch = run_with_url(&args, b"", 1, "tcp://127.0.0.1:1").await;
        assert!(String::from_utf8_lossy(&mismatch).contains("+rdma"));
    }
    #[cfg(feature = "rdma")]
    {
        let invalid = run(&[url, direct, "-"], b"", 1).await;
        assert!(String::from_utf8_lossy(&invalid).contains("file path"));
    }
}

#[tokio::test]
#[cfg(all(target_os = "linux", feature = "rdma"))]
async fn stalled_rdma_config_read_respects_the_setup_timeout() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_ruapc"))
        .args([
            "tcp+rdma://127.0.0.1:1",
            "--rdma-config",
            "/dev/stdin",
            "--timeout-ms=200",
        ])
        .env("RUAPC_RUAPCD", "unused.sock")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    // Keep the pipe open without supplying any configuration or EOF.
    let _writer = child.stdin.take().unwrap();
    let output = timeout(Duration::from_secs(2), child.wait_with_output())
        .await
        .expect("CLI did not exit after the setup timeout")
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("setup timed out after 200 ms"), "{error}");
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn stalled_ruapcd_handshake_respects_the_setup_timeout() {
    let sock = std::env::temp_dir().join(format!("ruapc-setup-{}.sock", std::process::id()));
    // Let the CLI connect but never answer its setup handshake.
    let _listener = tokio::net::UnixListener::bind(&sock).unwrap();
    let args = [
        "tcp+rdma://127.0.0.1:1/Lookup/get",
        "call",
        "--ruapcd",
        sock.to_str().unwrap(),
        "--timeout-ms=200",
    ];
    let result = timeout(Duration::from_secs(2), run(&args, b"", 1)).await;
    fs::remove_file(sock).unwrap();
    let stderr = result.expect("CLI did not exit after the setup timeout");
    let error = String::from_utf8_lossy(&stderr);
    assert!(error.contains("setup timed out after 200 ms"), "{error}");
}

#[tokio::test]
async fn discovery_exports_the_server_document_on_each_transport() {
    for (mode, scheme, path) in STREAMS {
        let (server, addr) = listen(mode).await;
        let url = format!("{scheme}://{addr}{path}");
        let host = format!("{scheme}://localhost:{}{path}", addr.port());
        let services = run_with_url(&[], b"", 0, &host).await;
        let services = std::str::from_utf8(&services).unwrap();
        assert!(services.lines().any(|name| name == "SchemaService"));
        assert!(services.lines().any(|name| name == "Lookup"));

        let exported = run(&[&format!("{url}/"), "--schema"], b"", 0).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&exported).unwrap(),
            serde_json::to_value(&server.state().router.openapi).unwrap()
        );
        let target = format!("{host}/Lookup/search");
        let live = run(&[&target, "--example"], b"", 0).await;
        let result = run(&[&target, "call", "-d", "-"], &live, 0).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&result).unwrap()["Ok"]["id"],
            42
        );
        server.stop();
        server.join().await;
    }
}

#[tokio::test]
async fn discovery_respects_the_network_timeout() {
    // A stalled peer should not consume the full default timeout.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tcp = format!("tcp://{addr}");
    let ws = format!("ws://{addr}/Lookup/get");
    let http = format!("http://{addr}");
    for args in [
        &[tcp.as_str(), "--timeout-ms", "100"][..],
        &[&ws, "--timeout-ms", "100"],
        &[&http, "--schema", "--timeout-ms", "100"],
    ] {
        let stderr = run(args, b"", 1).await;
        let error = String::from_utf8_lossy(&stderr);
        assert!(
            error.contains("RPC timed out (100 ms per stage)"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn call_gets_a_fresh_response_budget_after_a_slow_connection() {
    // The WebSocket upgrade and the handler each fit within one second.
    // A timer covering the whole command would expire before the reply.
    let delay = Duration::from_millis(600);
    let service = Arc::new(Service {
        echo_delay: delay,
        ..Service::default()
    });
    let (server, addr) = listen_with(ListenMode::WS, service).await;
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/Lookup/echo", proxy.local_addr().unwrap());
    let forward = tokio::spawn(async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        tokio::time::sleep(delay).await;
        let mut upstream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
    });
    let reply = run(&[&url, "call", "--text", "ok", "--timeout-ms=1000"], b"", 0).await;
    assert_eq!(reply, b"{\"Ok\":\"ok\"}\n");
    forward.abort();
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn tcp_and_http2_export_the_same_schema_service_response() {
    let (server, addr) = listen(ListenMode::UNIFIED).await;
    let rpc = format!("tcp://{addr}");
    let http = format!("http://{addr}/api/v1/");
    let export = |url| async move { run(&[url, "--schema"], b"", 0).await };
    assert_eq!(export(&rpc).await, export(&http).await);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn native_timeout_does_not_reconnect_or_fall_back_to_http() {
    // Leave every connection unanswered until the client has exited.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("tcp://{}/Lookup/get", listener.local_addr().unwrap());
    run(&[&url, "call", "--timeout-ms", "500"], b"", 1).await;
    listener.accept().unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn input_http_and_timeout_errors_leave_stdout_empty() {
    let (server, url) = serve_http().await;
    let target = format!("{url}Lookup/get");
    run(&[&target, "call", "--text", "--help"], b"", 2).await;
    let usage = run(&[&url, "call"], b"", 1).await;
    assert!(String::from_utf8_lossy(&usage).contains("Service/method"));
    run(&[&format!("{target}#frag"), "call"], b"", 1).await;
    let invalid = run(&[&target, "call", "-d", "{"], b"", 1).await;
    assert!(String::from_utf8_lossy(&invalid).contains("invalid JSON"));
    run(&[&target, "call", "--timeout-ms", "0"], b"", 2).await;
    server.stop();
    server.join().await;

    // A TCP handshake can complete, but this listener never sends a reply.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stalled = format!("http://{}/Lookup/get", listener.local_addr().unwrap());
    let timeout = run(&[&stalled, "call", "--timeout-ms", "50"], b"", 1).await;
    assert!(String::from_utf8_lossy(&timeout).contains("timed out"));
}

#[tokio::test]
async fn server_addresses_require_a_scheme_even_with_environment_defaults() {
    let (server, addr) = listen(ListenMode::HTTP).await;
    let url = format!("http://{addr}/api/v1/");
    let bare = &addr.to_string();
    let target = format!("{bare}/Lookup/get");
    run_with_url(&[&target, "call", "-d", "1"], b"", 1, &url).await;
    let error = run(&[bare], b"", 1).await;
    assert!(String::from_utf8_lossy(&error).contains("tcp://"));
    run_with_url(&["Lookup/get"], b"", 1, bare).await;
    let summary = run_with_url(&["Lookup/get"], b"", 0, &url).await;
    assert_eq!(
        String::from_utf8(summary).unwrap(),
        "Lookup/get\n  Request   uint64 | null\n  Response  { Ok: uint64 } | { Err: Error }\n"
    );
    let value = "-1 \"hello\"";
    let text = format!("--text={value}");
    let echo = format!("{url}Lookup/echo");
    for (args, default_url) in [
        (&["Lookup/echo", "call", &text][..], url.as_str()),
        (&[&echo, "call", &text], "invalid://host"),
    ] {
        let reply = run_with_url(args, b"", 0, default_url).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&reply).unwrap(),
            json!({"Ok": value})
        );
    }
    server.stop();
    server.join().await;
}
