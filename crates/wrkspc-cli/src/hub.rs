//! The hub role: coordinator without harness control.
//!
//! Runs the A2A surface over a hub-owned store, plain TCP for single-machine
//! parity or mutual TLS (rustls `WebPkiClientVerifier`, optional serial
//! deny-list) for team mode, plus an optional operator UI. No ACP, no
//! dispatcher, no harness spawning: remote coordination, never remote
//! execution.

use std::collections::HashSet;
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use clap::Args;
use rustls_pki_types::pem::PemObject;
use tokio::net::TcpListener;
use wrkspc_a2a::{A2aSurface, cert_serial_hex};
use wrkspc_core::{CancelOutcome, Store};
use wrkspc_ui::{UiConfig, UiServer};

use crate::util::canonical_db_path;

/// Hub run arguments.
#[derive(Debug, Args)]
pub struct HubRunArgs {
    /// Database file (the hub owns it exclusively).
    #[arg(long)]
    pub db: PathBuf,
    /// A2A surface bind address.
    #[arg(long, default_value = "0.0.0.0:8082")]
    pub a2a: String,
    /// Write the bound A2A address to this file (used by supervisors and
    /// tests to discover ephemeral ports without parsing logs).
    #[arg(long)]
    pub a2a_addr_file: Option<PathBuf>,
    /// Optional UI bind address.
    #[arg(long)]
    pub ui: Option<String>,
    /// External card URL for TLS mode (e.g. `https://hub.example:8443`);
    /// defaults to the bound address.
    #[arg(long)]
    pub card_url: Option<String>,
    /// TLS server certificate chain in PEM. Enables mTLS serving and
    /// requires `--tls-key` and `--tls-ca`.
    #[arg(long)]
    pub tls_cert: Option<PathBuf>,
    /// TLS server private key in PEM.
    #[arg(long)]
    pub tls_key: Option<PathBuf>,
    /// CA root(s) in PEM; client certificates must chain to this.
    #[arg(long)]
    pub tls_ca: Option<PathBuf>,
    /// Serial deny-list file: one hex serial per line. TLS mode only.
    #[arg(long)]
    pub revoke_list: Option<PathBuf>,
    /// Explicit operator-token file (the deploy wrapper's tmpfs
    /// handoff). Read-only and fail-closed: a missing or empty file is
    /// an error, never a silently generated credential. Wins over the
    /// environment override and the platform secret store.
    #[arg(long)]
    pub ui_token_file: Option<PathBuf>,
}

/// Runs the hub until ctrl-c.
///
/// Takes `args`, the parsed hub arguments.
///
/// # Errors
///
/// Returns a boxed error on store, bind, or TLS-material failures.
// The default bind address is a compile-time constant (same
// reviewed allowance as the UiConfig Default impl).
#[expect(clippy::expect_used)]
pub async fn run_hub(args: HubRunArgs) -> Result<(), Box<dyn std::error::Error>> {
    let db = canonical_db_path(&args.db)?;
    let store = Store::open(&db, "wrkspc-hub").await?;
    store.ensure_peer("operator", "operator", "human").await?;
    // The operator is the one peer with no node: the hub self-reports
    // its presence at startup (HLD rev0.9).
    let _ = store
        .upsert_roster_presence(
            "operator",
            "operator",
            "human",
            wrkspc_core::LOCAL_HOST_ID,
            "connected",
        )
        .await?;

    let tls = match (&args.tls_cert, &args.tls_key, &args.tls_ca) {
        (Some(cert), Some(key), Some(ca)) => Some((cert, key, ca)),
        (None, None, None) => None,
        _ => return Err("--tls-cert, --tls-key, and --tls-ca must be provided together".into()),
    };
    if args.revoke_list.is_some() && tls.is_none() {
        return Err("--revoke-list requires TLS mode".into());
    }

    // Repair any partially completed remote fan-out from a previous
    // run: delivery-task ids are deterministic in (message, recipient),
    // so re-creating missing rows is idempotent and never duplicates
    // A crash between acceptance and fan-out must not lose the
    // delivery. This runs AFTER the configuration checks above: a
    // misconfigured start must fail without mutating the store.
    let repaired = store
        .repair_remote_fanout(wrkspc_core::LOCAL_HOST_ID)
        .await?;
    if repaired > 0 {
        tracing::warn!(repaired, "repaired incomplete remote fan-out at startup");
    }

    // The live revocation service: ONE set shared by every operator
    // surface and the TLS per-request gate: a ban through any
    // listener must bite, and an established connection must re-check
    // per request. The `--revoke-list` file is the floor; store-
    // persisted per-peer bans ride on top.
    let revocation = match tls.as_ref() {
        Some(_) => {
            let floor = load_deny_list(args.revoke_list.as_deref())?;
            let mut live = floor.clone();
            live.extend(store.cert_revocations().await?);
            Some(wrkspc_ui::RevocationSet {
                live: Arc::new(std::sync::RwLock::new(live)),
                floor: Arc::new(floor),
            })
        }
        None => None,
    };

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let shutdown_future = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    };
    let mut tasks = Vec::new();

    // Operator UI (optional): same surface as the node role; the cancel
    // seam is a no-op here, the hub has no local sessions to interrupt.
    // It shares the TLS surface's revocation set, so bans/restores
    // through EITHER listener update the same live deny set.
    if let Some(bind) = args.ui {
        let token = resolve_ui_token(&db, args.ui_token_file.as_deref()).await?;
        let ui = UiServer::new(
            store.clone(),
            Arc::new(HubCancel {
                store: store.clone(),
            }),
            UiConfig {
                bind: bind.parse()?,
                cookie_secure: false,
                token: Some(token),
                queue_remote_deliveries: true,
                hub_role: true,
                hub_connected: true,
            },
            revocation.clone(),
        );
        let listener = TcpListener::bind(&bind).await?;
        tracing::info!(%bind, "hub UI bound");
        let rx = shutdown_rx.clone();
        tasks.push(tokio::spawn(async move {
            let _ = ui.serve_on(listener, shutdown_future(rx)).await;
        }));
    }

    // A2A surface.
    let listener = TcpListener::bind(&args.a2a).await?;
    let addr = listener.local_addr()?;
    if let Some(path) = &args.a2a_addr_file {
        tokio::fs::write(path, addr.to_string())
            .await
            .map_err(|e| format!("cannot write bound address to {}: {e}", path.display()))?;
    }
    // The mTLS declaration is decided by the transport: serve_tls
    // always publishes it, the plaintext path never does.
    let surface = A2aSurface::new(store.clone());
    let a2a_task = match tls {
        Some((cert, key, ca)) => {
            let acceptor = build_acceptor(cert, key, ca)?;
            // The live deny set: the operator's --revoke-list file plus
            // The shared revocation service built above: the handshake
            // drops denied serials pre-HTTP, and the per-request gate
            // below re-checks established connections.
            // The revocation service is always built in TLS mode; this
            // branch IS the TLS mode, so absence would be a bug in the
            // arm's setup.
            let Some(denied) = revocation.clone() else {
                unreachable!("TLS mode always builds the revocation service")
            };
            // For the handshake callback's fire-and-forget serial
            // recording.
            let store_for_serial = store.clone();
            // A blank card URL would advertise relative interface
            // paths on every served card, and a trailing slash would
            // double the path separator in each one: sanitize both,
            // falling back to the bound address.
            let base_url = args
                .card_url
                .clone()
                .map(|url| url.trim().trim_end_matches('/').to_string())
                .filter(|url| !url.is_empty())
                .unwrap_or_else(|| format!("https://{addr}"));
            let acceptance = crate::acceptance::AcceptanceState::new(
                store.clone(),
                wrkspc_core::LOCAL_HOST_ID.to_string(),
            );
            let delivery = crate::delivery::DeliveryState::new(store.clone());
            let presence =
                crate::presence::PresenceState::new(store.clone(), base_url.clone(), tls.is_some());
            // The UI router joins the TLS surface: the browser (no client
            // certificate) reaches `/` and `/api/*` behind the bearer
            // gate, while the A2A routes stay behind the stamp gate.
            let ui_token = resolve_ui_token(&db, args.ui_token_file.as_deref()).await?;
            let ui_app = UiServer::new(
                store.clone(),
                Arc::new(HubCancel {
                    store: store.clone(),
                }),
                UiConfig {
                    bind: "127.0.0.1:0".parse().expect("static address parses"),
                    // The embedded UI serves on the TLS surface: the
                    // browser stores the Secure login cookie here.
                    cookie_secure: true,
                    token: Some(ui_token.clone()),
                    queue_remote_deliveries: true,
                    hub_role: true,
                    hub_connected: true,
                },
                Some(match revocation.clone() {
                    Some(denied) => denied,
                    None => unreachable!("TLS mode always builds the revocation service"),
                }),
            )
            .into_app(ui_token);
            tokio::spawn(async move {
                let denied_for_requests = denied.clone();
                let _ = surface
                    .serve_tls(
                        listener,
                        acceptor,
                        base_url,
                        shutdown_future(shutdown_rx.clone()),
                        move |certs| {
                            // With the optional verifier a connection may
                            // present no certificate (the browser); allow
                            // it unstamped, the stamp gate keeps it off
                            // the A2A routes. Presented chains that
                            // resolve to a serial on the deny-list are
                            // still dropped. The stamped identity is the
                            // certificate's first DNS SAN alone (never
                            // text parsed out of the CN), and is stamped
                            // as `x-wrkspc-peer` on every request a
                            // stamped connection makes.
                            let Some(identity) = certs.first().and_then(wrkspc_a2a::host_identity)
                            else {
                                return wrkspc_a2a::PeerDecision::Unstamped;
                            };
                            // Remember the presented serial so a later
                            // operator ban can revoke the certificate the
                            // hub has actually seen. The connection is
                            // host-stamped (one cert serves every peer the
                            // node hosts), so the serial is recorded under
                            // the host the handshake knows; latest wins so
                            // short-TTL renewals keep the ban working.
                            if let Some(serial) = certs.first().and_then(cert_serial_hex) {
                                let store = store_for_serial.clone();
                                let host_for_serial = identity.clone();
                                let identity_for_serial = identity.clone();
                                tokio::spawn(async move {
                                    let result = store
                                        .record_host_cert_serial(&host_for_serial, &serial)
                                        .await;
                                    if let Err(error) = result {
                                        tracing::warn!(%error, %identity_for_serial, "cert serial recording failed");
                                    }
                                });
                            }
                            let denied = certs
                                .first()
                                .and_then(cert_serial_hex)
                                .is_some_and(|serial| serial_denied(&denied, &serial));
                            if denied {
                                wrkspc_a2a::PeerDecision::Deny
                            } else {
                                wrkspc_a2a::PeerDecision::Stamped(identity)
                            }
                        },
                        move |router| {
                            ui_app.merge(
                                router
                                    .layer(axum::middleware::from_fn_with_state(
                                        acceptance,
                                        crate::acceptance::accept_translation,
                                    ))
                                    .route(
                                        "/delivery-claim",
                                        axum::routing::post(crate::delivery::delivery_claim)
                                            .with_state(delivery.clone()),
                                    )
                                    .route(
                                        "/delivery-ack",
                                        axum::routing::post(crate::delivery::delivery_ack)
                                            .with_state(delivery.clone()),
                                    )
                                    .route(
                                        "/delivery-report",
                                        axum::routing::post(crate::delivery::delivery_report)
                                            .with_state(delivery.clone()),
                                    )
                                    .route(
                                        "/reconciliation-decisions",
                                        axum::routing::get(
                                            crate::delivery::reconciliation_decisions,
                                        )
                                        .with_state(delivery.clone()),
                                    )
                                    .route(
                                        "/presence",
                                        axum::routing::post(crate::presence::presence_upsert)
                                            .with_state(presence.clone()),
                                    )
                                    .route(
                                        "/roster",
                                        axum::routing::get(crate::presence::roster_get)
                                            .with_state(presence.clone()),
                                    )
                                    .route(
                                        "/conversations",
                                        axum::routing::get(crate::presence::conversations_get)
                                            .with_state(presence.clone()),
                                    )
                                    .route(
                                        "/peers/{peer}/agent-card.json",
                                        axum::routing::get(crate::presence::peer_card)
                                            .with_state(presence),
                                    )
                                    // Per-request revocation: an established
                                    // connection re-checks its serial against
                                    // the live deny set on EVERY request, so a
                                    // ban bites without waiting for the next
                                    // handshake.
                                    .layer(axum::middleware::from_fn(
                                        move |request: axum::extract::Request,
                                              next: axum::middleware::Next| {
                                            let revoked = denied_for_requests.clone();
                                            async move {
                                                if let Some(serial) = request
                                                    .headers()
                                                    .get("x-wrkspc-serial")
                                                    .and_then(|value| value.to_str().ok())
                                                    && serial_denied(&revoked, serial)
                                                {
                                                    return match axum::response::Response::builder()
                                                        .status(axum::http::StatusCode::FORBIDDEN)
                                                        .body(axum::body::Body::from(
                                                            "client certificate required",
                                                        ))
                                                    {
                                                        Ok(response) => response,
                                                        // Static status and body cannot
                                                        // fail; guards misuse.
                                                        Err(error) => unreachable!(
                                                            "static forbidden response failed: {error}"
                                                        ),
                                                    };
                                                }
                                                next.run(request).await
                                            }
                                        },
                                    ))
                                    // Outermost on the A2A subtree: cert-less
                                    // connections (the browser) must not
                                    // reach any A2A route.
                                    .layer(axum::middleware::from_fn(require_peer_stamp)),
                            )
                        },
                    )
                    .await;
            })
        }
        None => tokio::spawn(async move {
            let _ = surface
                .serve(listener, shutdown_future(shutdown_rx.clone()))
                .await;
        }),
    };
    tasks.push(a2a_task);

    tracing::info!("wrkspc hub running; ctrl-c to stop");
    tokio::signal::ctrl_c().await?;
    tracing::info!("shutdown requested");
    let _ = shutdown_tx.send(true);
    for task in tasks {
        let _ = task.await;
    }
    Ok(())
}

/// Builds the hub TLS acceptor: server cert + optional client certs
/// chained to `ca`. Client authentication is requested but not
/// required, the browser UI joins the same listener; the A2A routes
/// enforce the client-certificate stamp themselves.
///
/// `cert`/`key` are the server material in PEM; `ca` holds the trusted
/// CA roots in PEM.
///
/// # Returns
///
/// The configured acceptor.
///
/// # Errors
///
/// Returns an error when PEM material cannot be loaded or the rustls
/// config cannot be built.
/// Reads the live deny set.
///
/// Poison here is an unrecoverable invariant violation, a writer
/// panicked mid-update, and reading possibly torn set state could
/// Fails CLOSED on a poisoned deny lock: a torn set must never let a
/// revoked serial through, so poison means deny-all plus a loud log,
/// never a panic. The next re-sync clears the poison (self-healing).
fn serial_denied(denied: &wrkspc_ui::RevocationSet, serial: &str) -> bool {
    match denied.live.read() {
        Ok(guard) => guard.contains(serial),
        Err(poisoned) => {
            tracing::error!(
                %poisoned,
                "deny lock poisoned: denying all certificate clients until the next re-sync",
            );
            true
        }
    }
}

fn build_acceptor(
    cert: &Path,
    key: &Path,
    ca: &Path,
) -> Result<tokio_rustls::TlsAcceptor, Box<dyn std::error::Error>> {
    let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
        rustls_pki_types::CertificateDer::pem_file_iter(cert)?.collect::<Result<_, _>>()?;
    let key = rustls_pki_types::PrivateKeyDer::from_pem_file(key)?;

    let mut roots = rustls::RootCertStore::empty();
    for root in rustls_pki_types::CertificateDer::pem_file_iter(ca)? {
        roots.add(root?)?;
    }
    // Requests but does not require client certificates: presented
    // chains are verified against the CA roots, and connections with
    // none complete unauthenticated. Route-level policy (the hub's
    // stamp gate) still decides what those may reach.
    let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
        .allow_unauthenticated()
        .build()?;
    let config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)?;
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

/// Resolves the operator bearer token: an explicit token file (the
/// deploy wrapper's tmpfs handoff), then `WRKSPC_UI_TOKEN`, then the
/// stable token derived from the hub database.
///
/// `db` is the hub database path; `file` is the optional explicit
/// token file.
///
/// # Returns
///
/// The token.
///
/// # Errors
///
/// Returns a boxed error when the token cannot be resolved.
async fn resolve_ui_token(
    db: &Path,
    file: Option<&Path>,
) -> Result<String, Box<dyn std::error::Error>> {
    // The hub's identity doubles as its file-store key on non-macOS.
    crate::secrets::resolve_ui_token(&db.display().to_string(), db, file)
        .await
        .map_err(Into::into)
}

/// Rejects requests without the `x-wrkspc-peer` identity stamp.
///
/// The TLS accept loop stamps every request from a certificate-bearing
/// connection; cert-less connections (the browser UI) carry no stamp
/// and must not reach the A2A surface.
async fn require_peer_stamp(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if request.headers().contains_key("x-wrkspc-peer") {
        next.run(request).await
    } else {
        match axum::response::Response::builder()
            .status(axum::http::StatusCode::FORBIDDEN)
            .body(axum::body::Body::from("client certificate required"))
        {
            Ok(response) => response,
            // Static status and body cannot fail; guards misuse.
            Err(error) => unreachable!("static forbidden response failed: {error}"),
        }
    }
}

/// Loads the serial deny-list file (one lowercase hex serial per line).
///
/// The file must be a REGULAR file (a symlink, FIFO, or device is
/// refused, a FIFO would block the open indefinitely), bounded in
/// size, and every line must be hex: a malformed line fails the load,
/// since a typo that silently vanished would leave a peer allowed.
/// Entries are normalized exactly like a presented leaf serial
/// (lowercased, whole leading zero bytes stripped, never nibbles), so
/// a padded or uppercase entry still matches the form the TLS accept
/// loop checks.
///
/// `path` is the optional file path.
///
/// # Returns
///
/// The set of denied serials (empty when `path` is `None`).
///
/// # Errors
///
/// Returns an error when the file exists but is not a readable,
/// bounded, regular file, or when a line is not hex, the deny-list
/// fails CLOSED, never open.
fn load_deny_list(path: Option<&Path>) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
    let Some(path) = path else {
        return Ok(HashSet::new());
    };
    // Checked with symlink_metadata BEFORE opening: a FIFO would block
    // the open, a symlink or directory must not be followed into the
    // deny set, and a multi-GB file must not be materialized before
    // the hub starts listening.
    const MAX_DENY_LIST_BYTES: u64 = 1 << 20; // 1 MiB
    const MAX_DENY_LIST_LINES: usize = 10_000;
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| format!("cannot stat revoke list {}: {error}", path.display()))?;
    if !metadata.is_file() {
        return Err(format!(
            "revoke list {} is not a regular file: refusing to load it",
            path.display()
        )
        .into());
    }
    if metadata.len() > MAX_DENY_LIST_BYTES {
        return Err(format!(
            "revoke list {} exceeds {} bytes: refusing to load it",
            path.display(),
            MAX_DENY_LIST_BYTES
        )
        .into());
    }
    let mut set = HashSet::new();
    for line in std::io::BufReader::new(std::fs::File::open(path)?).lines() {
        let line = line?.trim().to_ascii_lowercase();
        if line.is_empty() {
            continue;
        }
        if !line.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!(
                "revoke list line `{line}` is not a hex serial: refusing to load it"
            )
            .into());
        }
        // Normalize exactly like a presented leaf serial: lowercased,
        // whole leading zero bytes are stripped (never nibbles), so a
        // padded or uppercase entry matches the form the TLS accept
        // loop checks.
        let normalized = line
            .to_ascii_lowercase()
            .trim_start_matches("00")
            .to_string();
        set.insert(if normalized.is_empty() {
            "0".to_string()
        } else {
            normalized
        });
        if set.len() > MAX_DENY_LIST_LINES {
            return Err(format!(
                "revoke list {} exceeds {MAX_DENY_LIST_LINES} entries: refusing to load it",
                path.display()
            )
            .into());
        }
    }
    tracing::info!(count = set.len(), "serial deny-list loaded");
    Ok(set)
}

/// Cancel seam for the hub UI: cancellation is enforced where
/// the hub holds authority, the hub-side execution intent (the
/// operator's record of the turn) and the delivery task the recipient's
/// node polls. A canceled task is terminal, so an unclaimed delivery
/// never mirrors or executes on the node; work the node has ALREADY
/// claimed is beyond the poll-only channel (the hub never calls
/// nodes) and falls to the node-side gates.
#[derive(Clone, Debug)]
struct HubCancel {
    store: Store,
}

impl wrkspc_ui::CancelRequester for HubCancel {
    fn request_cancel<'a>(
        &'a self,
        message_id: &'a str,
        recipient_id: &'a str,
        set_by: &'a str,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<CancelOutcome, String>> + Send + 'a>> {
        let store = self.store.clone();
        Box::pin(async move {
            // The hub-side intent (queued → canceled, with the feed
            // event). A mail-only message has no intent and nothing to
            // cancel here.
            let outcome = match store.request_cancel(message_id, recipient_id, set_by).await {
                Ok(outcome) => outcome,
                Err(wrkspc_core::StoreError::NotFound { .. }) => {
                    // No intent to cancel; fall through to the task.
                    wrkspc_core::CancelOutcome::IntentCanceled
                }
                Err(error) => return Err(error.to_string()),
            };
            // The delivery task the node polls: canceling it stops an
            // unclaimed delivery from ever executing.
            let task_id = wrkspc_core::tasks::delivery_task_id(message_id, recipient_id);
            store
                .task_mark_canceled(&task_id)
                .await
                .map_err(|error| error.to_string())?;
            Ok(outcome)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::load_deny_list;
    use std::path::PathBuf;

    /// Writes a deny-list file into a unique scratch directory.
    fn write_deny_list(tag: &str, contents: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "wrkspc-deny-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("revoke.txt");
        std::fs::write(&path, contents).unwrap();
        path
    }

    /// Padded serials normalize like presented leaf serials: whole
    /// leading zero bytes are stripped, never nibbles, and entries are
    /// lowercased, so a padded or uppercase entry still matches what
    /// the TLS accept loop checks.
    #[test]
    fn deny_list_strips_whole_leading_zero_bytes_only() {
        let path = write_deny_list("padded", "00A1B2C3\naabb\n0a\n");
        let set = load_deny_list(Some(&path)).unwrap();
        assert!(set.contains("a1b2c3"), "a padded serial must normalize");
        assert!(set.contains("aabb"), "an unpadded serial must survive");
        assert!(set.contains("0a"), "a half-byte prefix is never stripped");
        assert!(
            !set.contains("00a1b2c3") && !set.contains("A1B2C3"),
            "the padded or uppercase form itself must not survive"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// A non-hex line fails the load (fail closed): a typo must never
    /// silently leave a peer allowed.
    #[test]
    fn deny_list_refuses_non_hex_lines() {
        let path = write_deny_list("nonhex", "aabb\nzzzz\n");
        assert!(
            load_deny_list(Some(&path)).is_err(),
            "a non-hex line must fail"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// An empty file is an empty deny set, and a missing path is an
    /// empty set (the revoke list is optional).
    #[test]
    fn deny_list_accepts_an_empty_file_and_no_path() {
        let path = write_deny_list("empty", "");
        assert!(
            load_deny_list(Some(&path)).unwrap().is_empty(),
            "an empty file is an empty deny set"
        );
        assert!(
            load_deny_list(None).unwrap().is_empty(),
            "no revoke list is an empty deny set"
        );
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
