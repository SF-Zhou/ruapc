//! Optional, statically composed layers for the demo Echo benchmark.

use ruapc::{Call, Client, Context, Error, ErrorKind, PayloadFormat, Result};
use std::hint::black_box;

use crate::{EchoService, Request};

const TRACE: [u8; 16] = *b"0123456789abcdef";
const MISSING_TRACE: &str = "Echo requires the benchmark trace-id";

/// Open the connection the same way for all modes and catch a mismatched
/// server before starting the workers. The probe never sends metadata.
pub async fn probe(client: &Client, ctx: &Context, expect_verifier: bool) -> Result<()> {
    let request = Request("middleware-probe".into());
    let message = match client.echo(ctx, &request).await {
        Err(e) if e.kind == ErrorKind::InvalidArgument && e.msg == MISSING_TRACE => {
            if expect_verifier {
                return Ok(());
            }
            "start the server without --verify-echo-metadata"
        }
        Err(e) => return Err(e),
        Ok(reply) if reply != request.0 => "echo probe response does not match the request",
        Ok(_) if expect_verifier => "start the server with --verify-echo-metadata",
        Ok(_) => return Ok(()),
    };
    Err(Error::new(ErrorKind::InvalidArgument, message.into()))
}

pub async fn check(call: &mut Call<'_>) -> Result<()> {
    if black_box(call.method()) != "EchoService/echo"
        || black_box(call.format()) != PayloadFormat::MessagePack
    {
        return Err(ErrorKind::InvalidArgument.into());
    }
    Ok(())
}

pub async fn attach_trace(call: &mut Call<'_>) -> Result<()> {
    call.outgoing_metadata_mut()
        .expect("first client layer")
        .insert("trace-id", TRACE)?;
    Ok(())
}

pub async fn verify_trace(call: &mut Call<'_>) -> Result<()> {
    if call.metadata().get("trace-id") != Some(TRACE.as_slice()) {
        return Err(Error::new(ErrorKind::InvalidArgument, MISSING_TRACE.into()));
    }
    Ok(())
}

pub async fn extensions(call: &mut Call<'_>) -> Result<()> {
    call.extensions_mut().insert(black_box(TRACE));
    if black_box(call.extensions().get::<[u8; 16]>()) != Some(&TRACE) {
        return Err(ErrorKind::InvalidArgument.into());
    }
    Ok(())
}
