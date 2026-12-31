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
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    time::timeout,
};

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
        &["bench", &method, "-d", ECHO_JSON, "-n", "1"],
        &[&method, "-d", ECHO_JSON],
        &[&method, "invoke", "-d", ECHO_JSON],
        &[&method, "--schema", "call", "-d", ECHO_JSON],
        &[&method, "call", "--schema", "-d", ECHO_JSON],
        &[&method, "bench", "--example", "-d", ECHO_JSON, "-n", "1"],
    ] {
        run_with_url(args, b"", 2, &url).await;
    }
    assert_eq!(service.echoes.load(Ordering::Relaxed), 0);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn request_examples_can_be_reused_for_calls_and_benchmarks() {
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
    let at_file = format!("@{name}");
    for (flag, source) in [
        ("-d", std::str::from_utf8(&example).unwrap()),
        ("--file", name),
        ("-d", at_file.as_str()),
        ("--file", "-"),
        ("--data", "-"),
    ] {
        // Each benchmark reads its input once, including non-seekable stdin.
        let stdin = if source == "-" {
            example.as_slice()
        } else {
            &[]
        };
        let args = ["Lookup/search", "bench", flag, source, "-n", "3", "--json"];
        let raw = run_with_url(&args, stdin, 0, &url).await;
        let report: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(report["method"], "Lookup/search");
        assert_eq!(report["request_bytes"], example.trim_ascii().len());
        assert_eq!(report["ok"], 3);
    }
    file.set_len(1).unwrap();
    drop(file);
    for command in ["call", "bench"] {
        let invalid = run(&[&target, command, "--file", name], b"", 1).await;
        assert!(String::from_utf8_lossy(&invalid).contains("invalid JSON"));
    }
    fs::remove_file(path).unwrap();
    server.stop();
    server.join().await;
}

async fn authorize_discovery(call: &mut ruapc::Call<'_>) -> ruapc::Result<()> {
    if call.method() == "SchemaService/openapi" {
        if call.metadata().get_str("authorization")? != Some("Bearer secret") {
            return Err(ErrorKind::Unauthenticated.into());
        }
    } else {
        // RDMA setup and maintenance use their own internal clients.
        assert!(call.metadata().is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn discovery_sends_metadata_to_the_protected_schema_service() {
    let mut router = Router::new(authorize_discovery);
    Arc::new(Service::default()).ruapc_export(&mut router);
    let config = SocketPoolConfig {
        listen_mode: ListenMode::UNIFIED,
        ..SocketPoolConfig::stream_only()
    };
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let tcp = format!("tcp://{addr}");
    let ws = format!("ws://{addr}/Lookup/echo");
    let http = format!("http://{addr}");

    // A rejection must not trigger a fallback to the public GET document.
    let invalid = "authorization=wrong-secret";
    for args in [
        &[http.as_str()][..],
        &[&http, "--schema", "--metadata", invalid],
    ] {
        let error = run(args, b"", 1).await;
        let error = String::from_utf8_lossy(&error);
        assert!(error.contains("Unauthenticated"), "{error}");
        assert!(!error.contains("wrong-secret"));
    }

    let token = "authorization=Bearer secret";
    let credentials = br#"{"authorization":"Bearer secret"}"#;
    let list = run(&[&tcp, "--metadata", token], b"", 0).await;
    assert!(String::from_utf8_lossy(&list).contains("Lookup\n"));
    let summary = run(&[&ws, "--metadata", token], b"", 0).await;
    assert!(summary.starts_with(b"Lookup/echo\n  Request"));
    let method = run(&[&ws, "--schema", "--metadata", token], b"", 0).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&method).unwrap()["method"],
        "Lookup/echo"
    );
    let schema = run(&[&http, "--schema", "--metadata-file", "-"], credentials, 0).await;
    assert_eq!(
        schema.trim_ascii(),
        serde_json::to_vec(&server.state().router.openapi).unwrap()
    );
    let args = ["Lookup/search", "--example", "--metadata-file", "-"];
    let example = run_with_url(&args, credentials, 0, &tcp).await;
    assert_eq!(serde_json::from_slice::<Value>(&example).unwrap()["id"], 42);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn call_and_bench_send_metadata_to_protected_methods() {
    async fn authorize(call: &mut ruapc::Call<'_>) -> ruapc::Result<()> {
        let fields = call.metadata();
        if fields.get_str("authorization")? != Some("Bearer secret")
            || fields.get_str("tenant")? != Some("a=b")
            || fields.get_str("empty")? != Some("")
        {
            return Err(ErrorKind::Unauthenticated.into());
        }
        Ok(())
    }

    let mut router = Router::default();
    let service = Arc::new(Service::default());
    service
        .clone()
        .ruapc_export(router.with_middleware(authorize));
    let server = Server::create(router, &SocketPoolConfig::stream_only()).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let url = format!("tcp://{addr}/Lookup/echo");
    let denied = run(&[&url, "call", "--text", "hello"], b"", 3).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&denied).unwrap(),
        json!({"Err": Error::from(ErrorKind::Unauthenticated)})
    );

    let credentials = br#"{"authorization":"Bearer secret"}"#;
    let path = std::env::temp_dir().join(format!("ruapc-metadata-{}.json", std::process::id()));
    fs::File::create_new(&path)
        .unwrap()
        .write_all(credentials)
        .unwrap();
    // Metadata on both sides of the action belongs to the same request.
    let call = [
        url.as_str(),
        "--metadata-file",
        path.to_str().unwrap(),
        "--metadata",
        "tenant=a=b",
        "call",
        "--text",
        "hello",
        "--metadata",
        "empty=",
    ];
    let reply = run(&call, b"", 0).await;
    fs::remove_file(path).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reply).unwrap(),
        json!({"Ok": "hello"})
    );

    // Non-seekable input is consumed once and shared across workers.
    let bench = [
        url.as_str(),
        "bench",
        "-d",
        ECHO_JSON,
        "-c",
        "2",
        "-n",
        "5",
        "--json",
        "--metadata",
        "tenant=a=b",
        "--metadata",
        "empty=",
        "--metadata-file",
        "-",
    ];
    let raw = run(&bench, credentials, 0).await;
    assert!(!String::from_utf8_lossy(&raw).contains("secret"));
    let report: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(report["ok"], 5);
    assert_eq!(report["request_bytes"], ECHO_JSON.len());
    assert_eq!(service.echoes.load(Ordering::Relaxed), 6);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn invalid_metadata_is_rejected_before_connecting_without_echoing_values() {
    let url = "tcp://127.0.0.1:1/Lookup/echo";
    let oversized = format!("x=secret{}", "x".repeat(ruapc::Metadata::MAX_VALUE_LEN));
    for (args, input, hint) in [
        (&["--metadata", "secret"][..], "", "KEY=VALUE"),
        (&["--metadata", "Bad=secret"], "", "metadata key"),
        (&["--metadata", &oversized], "", "size limit"),
        (
            &["--metadata", "x=secret", "--metadata", "x=2"],
            "",
            "duplicate",
        ),
        (
            &["--metadata-file", "-"],
            r#"{"x":"secret","\u0078":"2"}"#,
            "duplicate",
        ),
        (
            &["--metadata", "x=1", "--metadata-file", "-"],
            r#"{"x":"secret"}"#,
            "duplicate",
        ),
        (&["--metadata-file", "-"], r#""secret""#, "JSON object"),
        (
            &["--metadata-file", "-"],
            r#"{"x":"secret","y":1}"#,
            "JSON object",
        ),
        (
            &["--metadata-file", "-"],
            r#"{"x":"secret"}{}"#,
            "metadata-file",
        ),
    ] {
        for option in ["call", "--schema"] {
            let mut command = vec![url, option];
            command.extend_from_slice(args);
            let message = run(&command, input.as_bytes(), 1).await;
            let message = String::from_utf8_lossy(&message);
            assert!(message.contains(hint), "{message}");
            assert!(!message.contains("secret"));
        }
    }
    for (flag, value) in [("-d", "-"), ("-d", "@-"), ("--file", "-")] {
        let args = [url, "bench", flag, value, "--metadata-file", "-"];
        let message = run(&args, b"", 1).await;
        assert!(String::from_utf8_lossy(&message).contains("stdin"));
    }
    let duplicate = [url, "--metadata", "x=secret", "call", "--metadata", "x=2"];
    let error = run(&duplicate, b"", 1).await;
    let error = String::from_utf8_lossy(&error);
    assert!(error.contains("duplicate"), "{error}");
    assert!(!error.contains("secret"));

    let files = [
        url,
        "--metadata-file",
        "-",
        "bench",
        "-d",
        "null",
        "--metadata-file",
        "-",
    ];
    let error = run(&files, b"", 2).await;
    assert!(String::from_utf8_lossy(&error).contains("--metadata-file"));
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
                "--timeout",
                "5s500ms",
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
async fn discovery_calls_and_bench_use_direct_and_managed_rdma() {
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
    let mut router = Router::new(authorize_discovery);
    service.clone().ruapc_export(&mut router);
    let server = Server::create(router, &config).unwrap();
    let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let http = format!("http+rdma://{addr}");
    let ws = format!("ws+rdma://{addr}");
    let tcp = format!("tcp+rdma://{addr}");
    let manager = "--ruapcd";
    let direct = "--rdma-config";

    // The daemon supplies its own HTTP prefix. An explicit config selects
    // direct bootstrap even with an unusable manager socket in the environment.
    let token = "authorization=Bearer secret";
    let args = [&http, "--schema", "--metadata", token];
    let managed_schema = execute(&args, b"", 0, "", Some(sock)).await.stdout;
    let document: Value = serde_json::from_slice(&managed_schema).unwrap();
    assert!(document["paths"]["/Lookup/echo"].is_object());
    let http_path = format!("{http}/bootstrap");
    let args = [&http_path, "--schema", direct, path, "--metadata", token];
    let direct_schema = execute(&args, b"", 0, "", Some("unused.sock")).await;
    assert_eq!(direct_schema.stdout, managed_schema);
    let error = run(&[&http_path, manager, sock], b"", 1).await;
    assert!(String::from_utf8_lossy(&error).contains("ruapcd"));
    let native = format!("{http_path}/Lookup/echo");
    let managed = format!("{http}/Lookup/echo");
    assert_eq!(
        run(&[&native, direct, path, "--metadata", token], b"", 0).await,
        run(&[&managed, manager, sock, "--metadata", token], b"", 0).await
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

    let target = format!("{ws}/Lookup/echo");
    for (flag, value) in [(manager, sock), (direct, path)] {
        let args = [
            &target, "bench", flag, value, "-d", ECHO_JSON, "-c", "2", "-n", "5", "--json",
        ];
        let raw = run(&args, b"", 0).await;
        let report: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(report["ok"], 5);
        assert_eq!(report["request_bytes"], 18);
    }
    assert_eq!(service.echoes.load(Ordering::Relaxed), 12);
    // Direct configuration takes the RDMA settings without a pool wrapper.
    fs::write(&file, r#"{"rdma":{}}"#).unwrap();
    let error = run(&[&tcp, direct, path], b"", 1).await;
    assert!(String::from_utf8_lossy(&error).contains("unknown field"));
    fs::remove_file(file).unwrap();
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn bench_divides_the_request_count_across_workers_on_each_transport() {
    for (mode, scheme, path) in STREAMS {
        let service = Arc::new(Service::default());
        let (server, addr) = listen_with(mode, service.clone()).await;
        let url = format!("{scheme}://{addr}{path}/Lookup/echo");
        let args = [
            &url,
            "bench",
            "-d",
            ECHO_JSON,
            "-c",
            "3",
            "-n",
            "17",
            "--threads=2",
            "--warmup=0s",
            "--json",
        ];
        let raw = run(&args, b"", 0).await;
        server.stop();
        server.join().await;

        assert_eq!(service.echoes.load(Ordering::Relaxed), 17);
        let report: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(report["method"], "Lookup/echo");
        assert_eq!(report["concurrency"], 3);
        assert_eq!(report["worker_threads"], 2);
        assert_eq!(report["request_bytes"], 18); // Includes JSON quotes.
        assert_eq!(report["requests"], 17);
        assert_eq!(report["ok"], 17);
        assert_eq!(report["failed"], 0);
        assert!(report["rps"].as_f64().unwrap() > 0.0);
        assert!(report["elapsed_secs"].as_f64().unwrap() > 0.0);
        let latency = &report["latency_us"];
        assert!(
            ["p50", "p95", "p99"]
                .map(|p| latency[p].as_f64().unwrap())
                .is_sorted()
        );
    }
}

#[tokio::test]
async fn bench_counts_completions_when_many_tasks_share_a_thread() {
    let service = Arc::new(Service::default());
    let (server, addr) = listen_with(ListenMode::TCP, service.clone()).await;
    let url = format!("tcp://{addr}/Lookup/echo");
    for (concurrency, requests, progress) in [("256", 513, false), ("4096", 1, true)] {
        let count = requests.to_string();
        let mut args = vec![
            url.as_str(),
            "bench",
            "-d",
            ECHO_JSON,
            "-c",
            concurrency,
            "-n",
            &count,
            "--threads=2",
            "--json",
        ];
        if progress {
            args.push("--progress");
        }
        let raw = run(&args, b"", 0).await;
        let report: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(service.echoes.swap(0, Ordering::Relaxed), requests);
        assert_eq!(report["requests"], requests);
        assert_eq!(report["ok"], requests);
        assert_eq!(report["failed"], 0);
    }
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn bench_progress_keeps_stdout_for_the_complete_json_report() {
    let service = Arc::new(Service {
        echo_delay: Duration::from_millis(100),
        ..Service::default()
    });
    let (server, addr) = listen_with(ListenMode::TCP, service.clone()).await;
    let url = format!("tcp://{addr}/Lookup/echo");
    let args = |count, warmup| {
        [
            url.as_str(),
            "bench",
            "-d",
            ECHO_JSON,
            "--progress",
            "-c",
            "2",
            "--json",
            "-n",
            count,
            warmup,
        ]
    };
    // Concurrent calls span a full sampling interval and a partial one.
    let output = execute(&args("28", "--warmup=0s"), b"", 0, "", None).await;
    let progress = std::str::from_utf8(&output.stderr).unwrap();
    assert!(
        progress.lines().any(|line| {
            ["QPS", "failed", "mean", "p50", "p95", "p99", "max"]
                .into_iter()
                .all(|field| line.contains(field))
                && !line.contains("n/a")
        }),
        "{progress}"
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(service.echoes.swap(0, Ordering::Relaxed), 28);
    assert_eq!(report["requests"], 28);
    assert_eq!(report["ok"], 28);
    assert_eq!(report["failed"], 0);

    // Neither warmup nor a short measured run should write progress to stderr.
    let raw = run(&args("1", "--warmup=1s"), b"", 0).await;
    let report: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(report["warmup_secs"], 1);
    assert_eq!(report["requests"], 1);
    assert!(service.echoes.load(Ordering::Relaxed) > 1);
    server.stop();
    server.join().await;
}

#[tokio::test]
async fn bench_prints_progress_while_waiting_for_the_first_reply() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("tcp://{}/Lookup/get", listener.local_addr().unwrap());
    let mut child = Command::new(env!("CARGO_BIN_EXE_ruapc"))
        .args([
            &url,
            "bench",
            "-d",
            "1",
            "--duration=1s",
            "--progress",
            "--json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(8), async {
        let (stream, _) = listener.accept().await.unwrap();
        // The second tick occurs while draining the one outstanding call.
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        for _ in 0..2 {
            let line = lines.next_line().await.unwrap().unwrap();
            assert!(
                line.contains("QPS 0.0") && line.contains("0 failed") && line.contains("n/a"),
                "{line}"
            );
        }
        // The pending call fails only once we close the connection.
        drop(stream);
        let output = child.wait_with_output().await.unwrap();
        assert_eq!(output.status.code(), Some(1));
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["requests"], 1);
        assert_eq!(report["failed"], 1);
    })
    .await
    .expect("progress must not wait for a completed RPC");
}

#[tokio::test]
async fn bench_keeps_the_report_on_stdout_when_all_calls_fail() {
    let (server, url) = serve_http().await;
    // Lookup/get returns an application error for a null request.
    let target = format!("{url}Lookup/get");
    let args = [
        &target,
        "bench",
        "-d",
        "null",
        "--requests",
        "3",
        "--worker-threads=1",
        "--warmup=0s",
        "--json",
    ];
    let output = execute(&args, b"", 1, "", None).await;
    server.stop();
    server.join().await;
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing id"));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["requests"], 3);
    assert_eq!(report["failed"], 3);
    assert_eq!(report["ok"], 0);
    assert_eq!(report.get("latency_us"), Some(&Value::Null));
}

#[tokio::test]
async fn bench_reports_timeouts_for_stalled_rpc_connections() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // Leave both peers unanswered. TCP waits for the RPC reply, HTTP/2 for stream setup.
    for url in [format!("tcp://{addr}"), format!("http://{addr}/api/v1")] {
        let args = [
            "Lookup/get",
            "bench",
            "-d",
            "1",
            "-n",
            "1",
            "--timeout=250ms",
            "--json",
        ];
        let output = execute(&args, b"", 1, &url, None).await;
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["requests"], 1);
        assert_eq!(report["failed"], 1);
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(err.contains("RPC timed out (250 ms per stage)"), "{err}");
        let (mut stream, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        if url.starts_with("http://") {
            let mut preface = [0; 24];
            stream.read_exact(&mut preface).await.unwrap();
            assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        }
    }
}

#[tokio::test]
async fn call_and_bench_validate_inputs_before_sending() {
    let url = "tcp://127.0.0.1:1";
    let target = "tcp://127.0.0.1:1/Lookup/get";
    for args in [&[][..], &["--schema"]] {
        let error = run(args, b"", 2).await;
        assert!(String::from_utf8_lossy(&error).contains("ruapc <URL> [ACTION]"));
    }
    for args in [
        &["--help"][..],
        &[target, "bench", "--help"],
        &[target, "call", "--help"],
    ] {
        let help = run(args, b"", 0).await;
        let help = String::from_utf8(help).unwrap();
        assert!(help.contains("/EchoService/echo"), "{help}");
        assert!(!help.contains("--payload-size"));
    }
    for action in ["call", "bench"] {
        run(&[url, action, "Lookup/get", "-d", "1"], b"", 2).await;
        run(&[target, action, "--payload-size=16B"], b"", 2).await;
        run(&[target, action, "--file=-", "-d", "1"], b"", 2).await;
    }
    for args in [
        &[target, "bench", "--json"][..],
        &[target, "bench", "-t", "hello"],
        &[target, "bench", "-f", "id=1"],
        &[target, "call", "--file=-", "-t", "hello"],
        &[target, "call", "--file=-", "-f", "id=1"],
        &[target, "bench", "-d", "1", "-n", "1", "--duration=1s"],
        &[target, "bench", "-d", "1", "--duration=0s"],
        &[target, "bench", "-d", "1", "--duration=1"],
        &[target, "bench", "-d", "1", "--warmup=500ms"],
    ] {
        run(args, b"", 2).await;
    }
    for (data, hint) in [
        ("request.json", "--file PATH"),
        ("hello", "Quote JSON strings"),
        ("@", "expected a file path"),
        ("--json", "after --data"),
    ] {
        let message = run(&[target, "bench", "-d", data], b"", 1).await;
        assert!(String::from_utf8_lossy(&message).contains(hint));
    }
    let invalid = run(&[target, "bench", "--duration=1m", "-d", "{"], b"", 1).await;
    assert!(String::from_utf8_lossy(&invalid).contains("invalid JSON"));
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
        run(&[&target, "call", "--timeout=100ms"], b"", 1).await;
    }
    run(&[&url, "--example", "--timeout=100ms"], b"", 1).await;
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
    for command in ["call", "bench"] {
        let message = run(&[&url, command, "-d", "null", "--timeout=100ms"], b"", 1).await;
        assert!(String::from_utf8_lossy(&message).contains("Service/method"));
    }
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
        &[
            &method,
            manager,
            "unused.sock",
            "bench",
            direct,
            "config.json",
            "-d",
            "null",
        ],
    ] {
        let message = run(conflict, b"", 2).await;
        assert!(String::from_utf8_lossy(&message).contains(manager));
    }
    let empty = run(&[url, "--schema", "--ruapcd="], b"", 2).await;
    assert!(String::from_utf8_lossy(&empty).contains(manager));
    for flag in [manager, direct] {
        let args = ["Lookup/get", "bench", "-d", "1", flag, "unused"];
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
            "--timeout=200ms",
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
        "--timeout=200ms",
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
        &[tcp.as_str(), "--timeout", "100ms"][..],
        &[&ws, "--timeout", "100ms"],
        &[&http, "--schema", "--timeout", "100ms"],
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
    let reply = run(&[&url, "call", "--text", "ok", "--timeout=1s"], b"", 0).await;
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
    run(&[&url, "call", "--timeout", "500ms"], b"", 1).await;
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
    run(&[&target, "call", "--timeout", "0ms"], b"", 2).await;
    server.stop();
    server.join().await;

    // A TCP handshake can complete, but this listener never sends a reply.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stalled = format!("http://{}/Lookup/get", listener.local_addr().unwrap());
    let timeout = run(&[&stalled, "call", "--timeout", "50ms"], b"", 1).await;
    assert!(String::from_utf8_lossy(&timeout).contains("timed out"));
}

#[tokio::test]
async fn server_addresses_require_a_scheme_even_with_environment_defaults() {
    let (server, addr) = listen(ListenMode::HTTP).await;
    let url = format!("http://{addr}/api/v1/");
    let bare = &addr.to_string();
    let target = format!("{bare}/Lookup/get");
    run_with_url(&[&target, "call", "-d", "1"], b"", 1, &url).await;
    run_with_url(&[&target, "bench", "-d", "1", "-n", "1"], b"", 1, &url).await;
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
