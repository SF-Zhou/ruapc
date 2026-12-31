//! Discover and call RuaPC services, or inspect a local Linux daemon.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod admin;
mod bench;
mod example;
mod metadata;
mod native;
mod schema;

use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read, Write},
    num::NonZeroU32,
    path::PathBuf,
    process::ExitCode,
};

use clap::{ArgGroup, Args, CommandFactory, Parser, Subcommand, error::ErrorKind};
use ruapc_wire::frame::MAX_MSG_SIZE;
use serde::de::IgnoredAny;
use serde_json::{Value, value::RawValue};
use tokio::runtime::Builder;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn ruapcd_from_env() -> Option<PathBuf> {
    std::env::var_os("RUAPC_RUAPCD")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

#[derive(Parser)]
#[command(
    version,
    about = "Inspect a server or method by default. Add call or bench to send requests.",
    override_usage = "ruapc <URL> [ACTION] [OPTIONS]",
    subcommand_value_name = "ACTION",
    subcommand_help_heading = "Actions",
    disable_help_subcommand = true,
    after_help = r#"Examples
  ruapc tcp://localhost:8000
  ruapc tcp://localhost:8000 --schema > api.json
  ruapc tcp://localhost:8000 --metadata-file credentials.json
  ruapc tcp://localhost:8000/EchoService/echo
  ruapc tcp://localhost:8000/EchoService/echo --example > request.json
  ruapc tcp://localhost:8000/EchoService/echo call --file request.json
  ruapc tcp://localhost:8000/EchoService/echo bench -d '"hello"' -c 32

Use tcp://, ws:// or http:// for RPC. Add +rdma for direct RDMA (--features rdma)
or pass --ruapcd PATH with a +rdma URL to use a local daemon.
For HTTP, end a multi-segment server base path with / to see all services.
On Linux, use ruapc admin --help to inspect a local daemon."#
)]
struct Cli {
    /// Server URL or URL ending in /Service/method. With RUAPC_URL, omit the server.
    #[arg(value_name = "URL", required = std::env::var_os("RUAPC_URL").is_none_or(|v| v.is_empty()))]
    url: Option<String>,
    /// Print the complete server OpenAPI document or method schemas as JSON.
    #[arg(long, conflicts_with = "example")]
    schema: bool,
    /// Print an editable JSON request without calling the method.
    #[arg(long)]
    example: bool,
    #[command(flatten)]
    metadata: metadata::Args,
    #[command(flatten)]
    network: Network,
    #[command(subcommand)]
    action: Option<Action>,
}

#[derive(Subcommand)]
enum Action {
    /// Call the method once. An RPC Err exits with status 3.
    #[command(
        override_usage = "ruapc <URL> call [OPTIONS]",
        group(ArgGroup::new("body").args(["data", "file", "text", "field"])),
        after_help = r#"Examples
  ruapc tcp://localhost:8000/EchoService/echo call --text hello
  ruapc ws://localhost:8000/Users/get call -d '{"id":42}' --metadata tenant=demo
  ruapc http://localhost:8000/api/Users/get call --file request.json --metadata-file credentials.json

Omit the request to send null."#
    )]
    Call {
        #[command(flatten)]
        request: Request,
        /// Encode a literal string. Use --text=-value for a leading dash.
        #[arg(short, long, help_heading = "Request")]
        text: Option<String>,
        /// Build a JSON object. Repeat for each field.
        #[arg(short, long, value_name = "KEY=VALUE", help_heading = "Request")]
        field: Vec<String>,
    },
    /// Repeat one JSON request and report throughput and latency.
    #[command(
        override_usage = "ruapc <URL> bench [OPTIONS] (-d <JSON> | --file <PATH>)",
        group(ArgGroup::new("body").args(["data", "file"]).required(true)),
        after_help = r#"Examples
  ruapc tcp://localhost:8000/Users/get bench -d '{"id":42}' -c 16 -n 1000 --metadata tenant=demo
  ruapc tcp://localhost:8000/EchoService/echo bench -d '"0123456789abcdef"' -c 256
  ruapc tcp+rdma://192.0.2.10:8000/Users/get bench --file request.json --warmup 2s --duration 10s

Use -d null for a method with no input.
Warmup also executes real calls."#
    )]
    Bench {
        #[command(flatten)]
        request: Request,
        #[command(flatten)]
        options: bench::Options,
    },
}

#[derive(Args)]
#[command(next_help_heading = "Connection")]
struct Network {
    /// Timeout for each of setup, connection acquisition and response, e.g. 500ms.
    #[arg(
        long = "timeout", global = true, value_name = "DURATION",
        default_value = "30s", value_parser = parse_timeout
    )]
    timeout_ms: NonZeroU32,
    /// Client buffer pool limit, e.g. 1GiB. Use 0B for the SDK default.
    #[arg(
        long = "pool-mem", global = true, value_name = "SIZE",
        default_value = "0B", value_parser = ruapc::units::bytes::<usize>
    )]
    pool_mem_bytes: usize,
    /// Tune direct +rdma with a JSON file (requires --features rdma).
    #[arg(long, global = true, value_name = "PATH")]
    rdma_config: Option<String>,
    /// Use the ruapcd control socket for +rdma. Defaults to RUAPC_RUAPCD.
    #[arg(long, global = true, value_name = "PATH")]
    ruapcd: Option<PathBuf>,
    /// Native InfiniBand service level for +rdma (0–15, default 0).
    #[arg(long, global = true, value_name = "SL", value_parser = clap::value_parser!(u8).range(0..=15))]
    service_level: Option<u8>,
    /// RoCE GRH traffic class for +rdma (DSCP/ECN byte, default 0).
    #[arg(long, global = true, value_name = "TC")]
    traffic_class: Option<u8>,
}

fn parse_timeout(value: &str) -> std::result::Result<NonZeroU32, String> {
    NonZeroU32::new(ruapc::units::milliseconds(value)?)
        .ok_or_else(|| "timeout must be positive".into())
}

const METHOD_REQUIRED: &str =
    "expected a URL ending in /Service/method, e.g. tcp://localhost:8000/EchoService/echo";

fn target<'a>(
    url: Option<&'a str>,
    default: Option<&'a str>,
) -> Result<(&'a str, Option<&'a str>)> {
    match url {
        Some(url) if url.contains("://") => native::split_target(url),
        Some(name) if !schema::is_method(name) => {
            Err("expected a server or method URL, e.g. tcp://localhost:8000 or tcp://localhost:8000/EchoService/echo".into())
        }
        method => {
            let server = default
                .filter(|s| !s.is_empty())
                .ok_or("pass a URL such as tcp://localhost:8000 or set RUAPC_URL")?;
            Ok((server, method))
        }
    }
}

fn read_file(path: &str) -> Result<String> {
    let mut text = String::new();
    let limit = MAX_MSG_SIZE as u64 + 1;
    if path == "-" {
        io::stdin().lock().take(limit).read_to_string(&mut text)?;
    } else {
        File::open(path)
            .map_err(|err| format!("cannot open {path}: {err}"))?
            .take(limit)
            .read_to_string(&mut text)?;
    }
    if text.len() > MAX_MSG_SIZE {
        return Err(format!("input exceeds {MAX_MSG_SIZE} bytes").into());
    }
    Ok(text)
}

fn object_body(fields: &[String]) -> Result<String> {
    let mut keys = BTreeSet::new();
    let mut entries = Vec::with_capacity(fields.len());
    for field in fields {
        let (key, value) = field
            .split_once('=')
            .filter(|(key, _)| !key.is_empty())
            .ok_or("expected --field KEY=VALUE, e.g. -f id=42")?;
        if !keys.insert(key) {
            return Err(format!("duplicate field {key:?}").into());
        }
        // Preserve numeric spelling, including integers wider than u64.
        let value = match serde_json::from_str::<IgnoredAny>(value) {
            Ok(_) => value.to_owned(),
            Err(err) if value.trim_start().starts_with(['[', '{', '"']) => {
                return Err(format!("invalid JSON for field {key:?}: {err}").into());
            }
            Err(_) => serde_json::to_string(value)?,
        };
        entries.push(format!("{}:{value}", serde_json::to_string(key)?));
    }
    Ok(format!("{{{}}}", entries.join(",")))
}

#[derive(Args)]
#[command(next_help_heading = "Request")]
struct Request {
    /// One JSON value, e.g. '{"id":42}'. Use - for stdin or @PATH for a file.
    #[arg(short, long, value_name = "JSON", allow_hyphen_values = true)]
    data: Option<String>,
    /// Read one JSON value from a file or - for stdin.
    #[arg(long, value_name = "PATH")]
    file: Option<String>,
    #[command(flatten)]
    metadata: metadata::Args,
}

struct PreparedRequest {
    body: Box<RawValue>,
    metadata: ruapc::Metadata,
}

impl Request {
    fn prepare(self) -> Result<PreparedRequest> {
        let path = match self.data.as_deref() {
            Some("-") => Some("-"),
            Some(value) => value.strip_prefix('@'),
            None => self.file.as_deref(),
        };
        if path == Some("-") && self.metadata.path.as_deref() == Some("-") {
            return Err("request and --metadata-file cannot both read stdin".into());
        }
        let metadata = self.metadata.load()?;
        let inline = path.is_none();
        let body = match path {
            Some("") => return Err("expected a file path, e.g. --file request.json".into()),
            Some(path) => read_file(path)?,
            None => self.data.unwrap_or_else(|| "null".into()),
        };
        if body.len() > MAX_MSG_SIZE {
            return Err(format!("request exceeds {MAX_MSG_SIZE} bytes").into());
        }
        // Validate once, before connecting. RawValue preserves wide integers
        // and lets every iteration reuse the same serialized JSON.
        let hint = match body.trim() {
            "" => ". Expected one JSON value",
            s if !inline || s.starts_with(['{', '[', '"']) => "",
            s if s.starts_with("--") => ". Expected a JSON value after --data",
            s if s.ends_with(".json") => ". Use --file PATH to read a JSON file",
            _ => r#". Quote JSON strings, e.g. -d '"hello"'"#,
        };
        let body = RawValue::from_string(body)
            .map_err(|err| format!("invalid JSON request: {err}{hint}"))?;
        Ok(PreparedRequest { body, metadata })
    }
}

impl Cli {
    fn parse_args() -> Self {
        let mut cli = Self::parse();
        // Clap validates each subcommand separately. Check combinations that
        // can straddle the action after global options have been propagated.
        let invalid = |kind, message: &str| Self::command().error(kind, message).exit();
        if cli.network.rdma_config.is_some() && cli.network.ruapcd.is_some() {
            invalid(
                ErrorKind::ArgumentConflict,
                "--rdma-config and --ruapcd are mutually exclusive",
            );
        }
        if let Some(Action::Call { request, .. } | Action::Bench { request, .. }) = &mut cli.action
        {
            if cli.url.is_none() {
                invalid(
                    ErrorKind::MissingRequiredArgument,
                    "put the method URL before call or bench",
                );
            }
            if cli.schema || cli.example {
                invalid(
                    ErrorKind::ArgumentConflict,
                    "--schema and --example only apply when inspecting a URL without an action",
                );
            }
            // Clap's global options would discard entries before the action
            // when --metadata also occurs after it. Validate all keys together.
            request.metadata.entries.append(&mut cli.metadata.entries);
            if let Some(path) = cli.metadata.path.take()
                && request.metadata.path.replace(path).is_some()
            {
                invalid(
                    ErrorKind::ArgumentConflict,
                    "--metadata-file can only be used once",
                );
            }
        }
        cli
    }

    fn inspect(&self, method: Option<&str>, text: &str) -> Result<()> {
        let doc: Value =
            serde_json::from_str(text).map_err(|err| format!("invalid OpenAPI JSON: {err}"))?;
        let mut out = io::stdout().lock();
        match method {
            Some(method) if self.example => {
                let request = example::request(&doc, method)?;
                writeln!(out, "{request:#}")?;
            }
            Some(method) => {
                let description = schema::describe(&doc, method)?;
                if self.schema {
                    writeln!(out, "{description:#}")?;
                } else {
                    writeln!(out, "{}", schema::summary(&description))?;
                }
            }
            None if self.schema => {
                schema::validate(&doc)?;
                writeln!(out, "{}", text.trim())?;
            }
            None => {
                for (service, methods) in schema::services(&doc)? {
                    writeln!(out, "{service}")?;
                    for method in methods {
                        writeln!(out, "  {method}")?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn run(self) -> Result<ExitCode> {
        let default = std::env::var("RUAPC_URL").ok();
        let (server, method) = target(self.url.as_deref(), default.as_deref())?;
        let prepare = native::Peer::open(server, &self.network);
        let Some(action) = self.action else {
            if self.example && method.is_none() {
                return Err(
                    "--example requires a method, e.g. tcp://localhost:8000/EchoService/echo"
                        .into(),
                );
            }
            let metadata = self.metadata.load()?;
            let text = prepare.await?.openapi(metadata).await?;
            self.inspect(method, &text)?;
            return Ok(ExitCode::SUCCESS);
        };

        let method = method.ok_or(METHOD_REQUIRED)?;
        match action {
            Action::Call {
                mut request,
                text,
                field,
            } => {
                let method = ruapc::JsonMethod::new(method)?;
                if let Some(text) = text {
                    request.data = Some(serde_json::to_string(&text)?);
                } else if !field.is_empty() {
                    request.data = Some(object_body(&field)?);
                }
                let request = request.prepare()?;
                let reply = prepare.await?.call(&method, &request).await?;
                writeln!(io::stdout().lock(), "{}", reply.body.trim())?;
                Ok(if reply.is_ok() {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(3)
                })
            }
            Action::Bench { request, options } => {
                let request = request.prepare()?;
                let peer = prepare.await?;
                options.run(peer, method.to_owned(), request).await
            }
        }
    }
}

fn main() -> io::Result<ExitCode> {
    // Local daemon inspection has its own arguments and never takes an RPC URL.
    #[cfg(target_os = "linux")]
    if std::env::args_os().nth(1).is_some_and(|arg| arg == "admin") {
        let args = admin::Args::parse_from(std::env::args_os().skip(1));
        return execute(Builder::new_current_thread(), async {
            args.run().await?;
            Ok(ExitCode::SUCCESS)
        });
    }

    let cli = Cli::parse_args();
    let runtime = if let Some(Action::Bench { options, .. }) = &cli.action {
        let mut runtime = Builder::new_multi_thread();
        runtime.worker_threads(options.worker_threads as usize);
        runtime
    } else {
        Builder::new_current_thread()
    };
    execute(runtime, cli.run())
}

fn execute(
    mut builder: Builder,
    task: impl Future<Output = Result<ExitCode>>,
) -> io::Result<ExitCode> {
    let runtime = builder.enable_all().build()?;
    let result = runtime.block_on(task);
    // A timed-out DNS lookup can still be blocking in the system resolver.
    // Do not wait for it a second time when this one-shot process exits.
    runtime.shutdown_background();
    Ok(match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("ruapc: {error}");
            ExitCode::FAILURE
        }
    })
}
