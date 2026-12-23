//! Shared collector setup for the bundled binaries. Library users own their recorder.

use std::{env, error::Error, process, time::Duration};

use metrics_exporter_summary::{Builder, Control, SummaryRecorder};
use metrics_summary_sink_remote::{Endpoint, RemoteConfig, RemoteSink};

/// Build the recorder before creating any RPC state. The daemon may combine
/// it with its local diagnostics before installing the global recorder.
pub fn from_env(application: &str) -> Option<(SummaryRecorder, Control)> {
    match build(application) {
        Ok(pair) => Some(pair),
        Err(error) => {
            tracing::warn!(%error, "{application} metrics export disabled");
            None
        }
    }
}

fn build(application: &str) -> Result<(SummaryRecorder, Control), Box<dyn Error>> {
    // Never include the environment values in diagnostics, even for invalid UTF-8.
    let read = |name| env::var(name).ok().filter(|s| !s.trim().is_empty());
    let url = read("METRICS_COLLECTOR_URL").ok_or("missing METRICS_COLLECTOR_URL")?;
    let token = read("METRICS_COLLECTOR_TOKEN").ok_or("missing METRICS_COLLECTOR_TOKEN")?;
    let endpoint = match url.strip_prefix("tcp://") {
        Some(address) => Endpoint::Tcp(address.parse()?),
        None => Endpoint::Http(url),
    };
    let mut remote = RemoteConfig::new(endpoint);
    remote.bearer_token = Some(token);
    let sink = RemoteSink::new(remote)?;
    // The summary recorder collects every second on its own sampler thread.
    Ok(Builder::for_service(application, format!("pid-{}", process::id()))?.build(sink)?)
}

/// Close the last sampling window after the runtime has stopped its producers.
pub fn shutdown(control: Control) {
    match control.shutdown(Duration::from_secs(2)) {
        Ok(report) if report.is_success() => {}
        Ok(report) => tracing::warn!(?report, "metrics delivery incomplete"),
        Err(error) => tracing::warn!(%error, "metrics shutdown failed"),
    }
}
