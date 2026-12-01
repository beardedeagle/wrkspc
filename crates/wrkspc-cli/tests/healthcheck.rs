//! `wrkspc healthcheck` tests: a raw loopback responder plays the
//! operator surface so the probe's exit semantics are exercised without
//! a full server.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::task::JoinHandle;
use wrkspc_cli::healthcheck::{HealthcheckArgs, HealthcheckError, run_healthcheck};

/// Standard probe args against the given URL; the token flag is set by
/// the tests that exercise it.
fn args(url: String) -> HealthcheckArgs {
    HealthcheckArgs {
        url,
        token_file: None,
        timeout_secs: 3,
    }
}

/// Binds a loopback responder that serves `status_line` to the first
/// request. With `require_token`, a request that does not carry a
/// bearer credential gets a 401 instead; `token_seen` reports whether
/// one was presented.
fn serve(
    status_line: &'static str,
    require_token: bool,
) -> (String, Arc<AtomicBool>, JoinHandle<()>) {
    let token_seen = Arc::new(AtomicBool::new(false));
    let seen = token_seen.clone();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::task::spawn_blocking(move || {
        let mut incoming = listener.incoming();
        let Some(Ok(mut stream)) = incoming.next() else {
            return;
        };
        let mut buffer = [0u8; 4096];
        let read = stream.read(&mut buffer).unwrap_or(0);
        let request = String::from_utf8_lossy(&buffer[..read]);
        let presented = request.lines().any(|line| {
            line.to_ascii_lowercase().starts_with("authorization:") && line.contains("Bearer ")
        });
        if presented {
            seen.store(true, Ordering::SeqCst);
        }
        if require_token && !presented {
            stream
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 12\r\n\
                      Connection: close\r\n\r\nunauthorized",
                )
                .ok();
        } else {
            stream.write_all(status_line.as_bytes()).ok();
        }
        stream.flush().ok();
    });
    (format!("http://{addr}/api/health"), token_seen, handle)
}

const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 15\r\nContent-Type: \
                  application/json\r\nConnection: close\r\n\r\n{\"status\":\"ok\"}";

#[tokio::test]
async fn healthy_when_probe_answers_200() {
    let (url, _, handle) = serve(OK, false);
    let outcome = run_healthcheck(args(url)).await;
    handle.await.unwrap();
    assert!(outcome.is_ok());
}

#[tokio::test]
async fn unhealthy_when_surface_returns_500() {
    let (url, _, handle) = serve(
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\
         Connection: close\r\n\r\n",
        false,
    );
    let outcome = run_healthcheck(args(url)).await;
    handle.await.unwrap();
    assert!(matches!(outcome, Err(HealthcheckError::Status(500))));
}

#[tokio::test]
async fn unhealthy_on_401_when_no_token_presented() {
    let (url, seen, handle) = serve(OK, true);
    let outcome = run_healthcheck(args(url)).await;
    handle.await.unwrap();
    assert!(matches!(outcome, Err(HealthcheckError::Status(401))));
    assert!(!seen.load(Ordering::SeqCst));
}

#[tokio::test]
async fn healthy_when_token_file_presented() {
    let token_path =
        std::env::temp_dir().join(format!("wrkspc-healthcheck-token-{}", std::process::id()));
    std::fs::write(&token_path, "probe-token\n").unwrap();
    let (url, seen, handle) = serve(OK, true);
    let mut probe = args(url);
    probe.token_file = Some(token_path.clone());
    let outcome = run_healthcheck(probe).await;
    handle.await.unwrap();
    std::fs::remove_file(token_path).ok();
    assert!(outcome.is_ok());
    assert!(seen.load(Ordering::SeqCst));
}

#[tokio::test]
async fn unhealthy_when_nothing_listens() {
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let outcome = run_healthcheck(args(format!("http://127.0.0.1:{port}/api/health"))).await;
    assert!(matches!(outcome, Err(HealthcheckError::Transport(_))));
}

#[tokio::test]
async fn unhealthy_when_token_file_is_missing() {
    let missing: PathBuf =
        std::env::temp_dir().join(format!("wrkspc-healthcheck-absent-{}", std::process::id()));
    let mut probe = args("http://127.0.0.1:1/api/health".to_string());
    probe.token_file = Some(missing);
    let outcome = run_healthcheck(probe).await;
    assert!(matches!(outcome, Err(HealthcheckError::TokenFile(_))));
}

/// The probe deadline bounds a hung surface; the responder accepts the
/// connection and never answers, so the request times out instead of
/// hanging the healthcheck.
#[tokio::test]
async fn unhealthy_when_surface_never_answers() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::task::spawn_blocking(move || {
        let mut incoming = listener.incoming();
        let Some(Ok(_stream)) = incoming.next() else {
            return;
        };
        // Hold the connection open past the probe deadline (1s).
        std::thread::sleep(Duration::from_secs(3));
    });
    let mut probe = args(format!("http://{addr}/api/health"));
    probe.timeout_secs = 1;
    let outcome = run_healthcheck(probe).await;
    handle.abort();
    assert!(matches!(outcome, Err(HealthcheckError::Transport(_))));
}
