//! `wrkspc healthcheck` — the container-healthcheck probe.
//!
//! Exits 0 when the running surface answers its health endpoint with the
//! operator credential the surface expects, and nonzero otherwise. It
//! needs no shell and no external utilities, so the same probe works in
//! the distroless hub image the lab runs.

use clap::Args;
use std::path::PathBuf;
use std::time::Duration;

/// Probes a running wrkspc surface and reports whether it answers.
#[derive(Debug, Args)]
pub struct HealthcheckArgs {
    /// The health endpoint to probe. Defaults to the hub's loopback UI.
    #[arg(long, default_value = "http://127.0.0.1:8083/api/health")]
    pub url: String,
    /// Reads the operator token from this file and presents it as a
    /// bearer credential. Optional; the WRKSPC_UI_TOKEN environment
    /// override is honored when the flag is omitted.
    #[arg(long)]
    pub token_file: Option<PathBuf>,
    /// Per-probe timeout in seconds. Zero is rejected at parse time: a
    /// zero budget would report every healthy surface as unreachable.
    #[arg(
        long = "timeout",
        default_value_t = 3,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub timeout_secs: u64,
}

/// Why the probe failed, with a line the operator can act on.
#[derive(Debug)]
pub enum HealthcheckError {
    /// The surface answered with a non-success status: 401/403 mean the
    /// token was missing or wrong; 5xx mean the surface is unhealthy.
    Status(u16),
    /// The request never completed: dial or timeout failure.
    Transport(reqwest::Error),
    /// The file named with --token-file could not be read.
    TokenFile(std::io::Error),
}

impl std::fmt::Display for HealthcheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Status(status) => write!(f, "probe answered {status}"),
            Self::Transport(error) => write!(f, "probe failed: {error}"),
            Self::TokenFile(error) => write!(f, "token file: {error}"),
        }
    }
}

impl std::error::Error for HealthcheckError {}

/// Runs the probe once; `Ok(())` means the surface answered.
pub async fn run_healthcheck(args: HealthcheckArgs) -> Result<(), HealthcheckError> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(args.timeout_secs))
        .build()
        .map_err(HealthcheckError::Transport)?;
    let mut request = client.get(&args.url);
    if let Some(token) = resolve_token(&args.token_file)? {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(HealthcheckError::Transport)?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(HealthcheckError::Status(response.status().as_u16()))
    }
}

/// The explicit --token-file wins; the environment override is the same
/// channel the hub reads; neither means an unauthenticated probe.
fn resolve_token(token_file: &Option<PathBuf>) -> Result<Option<String>, HealthcheckError> {
    if let Some(path) = token_file {
        return std::fs::read_to_string(path)
            .map(|token| Some(token.trim().to_string()))
            .map_err(HealthcheckError::TokenFile);
    }
    Ok(std::env::var("WRKSPC_UI_TOKEN")
        .ok()
        .filter(|token| !token.is_empty()))
}
