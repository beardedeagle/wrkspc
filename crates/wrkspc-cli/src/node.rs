//! The wrkspc node: one process running the store, the ACP session
//! supervisor, the harness-facing MCP bridge, the dispatcher, the A2A
//! surface, and the operator UI.
//!
//! Bindings are declared in a TOML file (one entry per harness peer); the
//! MCP bridge is injected into each `session/new` as a stdio server, so
//! harness agents see the wrkspc tools from their first turn.

use crate::bindings::BindingsFile;
use crate::util::{canonical_db_path, stable_token};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use wrkspc_core::Store;
use wrkspc_dispatcher::{Dispatcher, DispatcherConfig};

use crate::poll::{PollLoopConfig, build_hub_client, run_poll_loop};

/// `wrkspc node run` arguments.
#[derive(Debug, clap::Args)]
pub struct NodeRunArgs {
    /// Database file (created if absent).
    #[arg(long)]
    pub db: PathBuf,
    /// Bindings TOML (one \[\[binding\]\] per harness peer).
    #[arg(long)]
    pub bindings: PathBuf,
    /// UI bind address (default 127.0.0.1:8081).
    #[arg(long, default_value = "127.0.0.1:8081")]
    pub ui: String,
    /// Optional A2A surface bind address.
    #[arg(long)]
    pub a2a: Option<String>,
    /// Hub URL to poll for deliveries (team mode; node dials the hub).
    /// Requires `--host-id` and the client TLS flags.
    #[arg(long)]
    pub hub: Option<String>,
    /// This node's host id (its certificate SAN); required with `--hub`.
    /// A blank value is rejected at parse time: an empty host id would
    /// be assigned to the bindings and stick there, the team-mode
    /// cutover only rewrites the local marker host, so it would never
    /// run again for those peers.
    #[arg(long, requires = "hub", value_parser = parse_host_id)]
    pub host_id: Option<String>,
    /// CA PEM to verify the hub's certificate (required with `--hub`).
    #[arg(long, requires = "hub")]
    pub tls_ca: Option<PathBuf>,
    /// Client certificate PEM identifying this node (required with `--hub`).
    #[arg(long, requires = "hub")]
    pub tls_cert: Option<PathBuf>,
    /// Client private key PEM (required with `--hub`).
    #[arg(long, requires = "hub")]
    pub tls_key: Option<PathBuf>,
    /// Seconds between hub polls. Zero is rejected at parse time: a
    /// silently clamped zero would hammer the hub with no warning.
    #[arg(long = "poll-interval", default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..))]
    pub poll_interval_secs: u64,
    /// Seconds one session lookup may take (spawn, initialize, model
    /// pin) before the dispatcher records an unknown attempt. Harness
    /// cold start differs by harness and machine, so the default is a
    /// generous guess; lower it on fast local drills. Too low a value
    /// produces unknown attempts that block the recipient until
    /// reconciliation. Zero is rejected at parse time.
    #[arg(long = "lookup-timeout", default_value_t = 45, value_parser = clap::value_parser!(u64).range(1..))]
    pub lookup_timeout_secs: u64,
    /// This node's operator-identity name: the Keychain account key for
    /// its UI token (`wrkspc.<name>`). Defaults to the bare host name,
    /// or `default`. Distinct nodes on one machine need distinct names
    /// or they share one operator token.
    #[arg(long)]
    pub node_name: Option<String>,
    /// Explicit operator-token file (the deploy wrapper's tmpfs
    /// handoff). Read-only and fail-closed: a missing or empty file is
    /// an error, never a silently generated credential. Wins over the
    /// environment override and the platform secret store.
    #[arg(long)]
    pub ui_token_file: Option<PathBuf>,
}

/// Parses `--host-id`: rejects blank values so an empty host id can
/// never be assigned to the bindings by the team-mode cutover.
fn parse_host_id(value: &str) -> Result<String, String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err("host id must not be empty".to_string());
    }
    Ok(trimmed.to_string())
}

/// The node's keychain identity: `--node-name` when given, otherwise the
/// host id (its certificate SAN, with the `.mtls.devlocal.home.arpa`
/// suffix trimmed), otherwise `default`.
///
/// `node_name` is the explicit `--node-name` value; `host_id` is the
/// node's `--host-id` value.
fn node_identity(node_name: Option<&str>, host_id: Option<&str>) -> String {
    if let Some(name) = node_name.filter(|name| !name.is_empty()) {
        return name.to_string();
    }
    match host_id {
        Some(host) => host
            .trim_end_matches(".mtls.devlocal.home.arpa")
            .to_string(),
        None => "default".to_string(),
    }
}

/// Runs the node until ctrl-c.
///
/// Takes `args`, the parsed run arguments.
///
/// # Errors
///
/// Returns a boxed error on any wiring failure.
pub async fn run_node(args: NodeRunArgs) -> Result<(), Box<dyn std::error::Error>> {
    let bindings = BindingsFile::load(&args.bindings)?;
    if bindings.binding.is_empty() {
        return Err("bindings file declares no [[binding]] entries".into());
    }
    let db = canonical_db_path(&args.db)?;

    // One node per database: a second process would clear the running
    // node's readiness marker below and then fail at bind, leaving the
    // healthy node unreadable. Take an exclusive pid lock first, a
    // live owner refuses, a stale pid from a crashed run is replaced.
    // (The lock is released with the readiness marker at shutdown.)
    let db_lock = acquire_db_lock(&db)?;

    // The readiness marker announces a serving node; a previous run
    // that crashed before its clean shutdown leaves a stale marker
    // that would look ready during this run's startup window. Clear
    // a regular stale marker now; a symlink at the path is left
    // alone for the write-time refusal below.
    let ready_marker = format!("{}.ready", db.display());
    match std::fs::symlink_metadata(&ready_marker) {
        Ok(metadata) if metadata.file_type().is_symlink() => {}
        Ok(_) => tokio::fs::remove_file(&ready_marker)
            .await
            .map_err(|e| format!("cannot remove stale readiness marker {ready_marker}: {e}"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!("cannot stat readiness marker {ready_marker}: {error}").into());
        }
    }

    let store = Store::open(&db, "wrkspc-node").await?;

    // Enrol the operator and the harness bindings. Conversations are
    // never auto-created: a room exists only when it is explicitly
    // requested through the hub.
    store.ensure_peer("operator", "operator", "human").await?;
    for binding in &bindings.binding {
        store
            .ensure_peer(&binding.peer_id, &binding.harness, "harness")
            .await?;
    }

    // Components share one shutdown signal; ctrl-c flips it and the
    // process joins each component's task.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let shutdown_future = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    };

    // Team mode: the node's BINDING peers cut over from the local host
    // marker to the node's real host id (append-only host assignment;
    // idempotent, the local assignment stays as history). The operator
    // is NOT a local peer: its host stays the hub's, or the node would
    // treat every hub-originated operator message as locally owned and
    // re-send it back to the hub forever. Runs before any mirroring so
    // mirrored REMOTE hosts are never rewritten.
    if let Some(host_id) = args.host_id.as_deref() {
        for binding in &bindings.binding {
            let peer_id = &binding.peer_id;
            if store.peer_host(peer_id).await?.as_deref() == Some(wrkspc_core::LOCAL_HOST_ID) {
                let assigned = store.assign_peer_host(peer_id, host_id).await?;
                tracing::info!(%peer_id, %host_id, %assigned, "team-mode host cutover");
            }
        }
    }

    // Sessions spawn on demand (team-mode supervision): a dead local
    // harness degrades execution into visible unknown attempts instead
    // of killing the node.
    let configs = bindings
        .binding
        .iter()
        .map(|binding| crate::sessions::SessionConfig {
            peer_id: binding.peer_id.clone(),
            name: binding.harness.clone(),
            command: binding.command.clone(),
            cwd: binding.cwd.clone(),
            model: binding.model.clone(),
            permission_mode: binding.permission_mode.clone(),
            mcp_http: binding.mcp_http,
        })
        .collect();
    let provider = Arc::new(crate::sessions::SessionRegistry::new(
        configs,
        store.clone(),
        db.clone(),
        shutdown_rx.clone(),
        // Team mode: the injected MCP surfaces mirror this so harness
        // posts never create local execution intents, execution waits
        // for hub acceptance and the echoed delivery claim.
        args.hub.is_some(),
    ));
    let (dispatcher, dispatcher_handle) = Dispatcher::new(
        store.clone(),
        provider.clone(),
        DispatcherConfig {
            lookup_timeout: std::time::Duration::from_secs(args.lookup_timeout_secs),
            ..DispatcherConfig::default()
        },
    );

    // Operator token: an explicit `--ui-token-file` wins (the deploy
    // wrapper's tmpfs handoff), then WRKSPC_UI_TOKEN, then the
    // platform secret store (macOS Keychain, keyed by the node's host
    // identity; 0600 file elsewhere). The browser session survives node
    // restarts; the token never sits in plaintext on disk on macOS.
    // Retrieval: `wrkspc ui-token` (copies to the clipboard and clears
    // it after 30s, only when it still holds the token).
    let identity = node_identity(args.node_name.as_deref(), args.host_id.as_deref());
    let token =
        crate::secrets::resolve_ui_token(&identity, &db, args.ui_token_file.as_deref()).await?;
    tracing::info!(
        "operator token ready (platform secret store; set WRKSPC_UI_TOKEN to override; copy it with `wrkspc ui-token`)",
    );

    // The harness skill is how a harness-resident agent learns wrkspc is
    // available and how to use its tool surface. Missing it is not
    // fatal, but it gets a visible reminder before sessions start.
    if let Some(home) = std::env::var_os("HOME") {
        let home = std::path::PathBuf::from(home);
        for entry in crate::skill::detect(&home) {
            match crate::skill::status(&home, entry) {
                Ok(crate::skill::SkillStatus::Installed) => {}
                Ok(crate::skill::SkillStatus::Stale) => {
                    tracing::warn!(
                        harness = entry.name,
                        "wrkspc skill is stale; run `wrkspc skill install`"
                    );
                }
                Ok(crate::skill::SkillStatus::Missing) => {
                    tracing::warn!(
                        harness = entry.name,
                        "wrkspc skill is not installed; run `wrkspc skill install` before starting conversations"
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        harness = entry.name,
                        %error,
                        "wrkspc skill state could not be read"
                    );
                }
            }
        }
    }

    let ui = wrkspc_ui::UiServer::new(
        store.clone(),
        Arc::new(dispatcher_handle),
        wrkspc_ui::UiConfig {
            bind: args.ui.parse()?,
            cookie_secure: false,
            token: Some(token),
            queue_remote_deliveries: false,
            hub_role: false,
            hub_connected: args.hub.is_some(),
        },
        None,
    );
    let ui_listener = TcpListener::bind(&args.ui).await?;
    let ui_task = tokio::spawn(ui.serve_on(ui_listener, shutdown_future(shutdown_rx.clone())));

    let a2a_task = match args.a2a {
        Some(addr) => {
            // Bind BEFORE announcing readiness: a requested A2A endpoint
            // that cannot bind must not leave the node looking ready
            let listener = TcpListener::bind(&addr)
                .await
                .map_err(|error| format!("A2A bind on {addr} failed before startup: {error}"))?;
            let store = store.clone();
            let mut rx = shutdown_rx.clone();
            Some(tokio::spawn(async move {
                let surface = wrkspc_a2a::A2aSurface::new(store);
                let _ = surface
                    .serve(listener, async move {
                        while !*rx.borrow() {
                            if rx.changed().await.is_err() {
                                break;
                            }
                        }
                    })
                    .await;
            }))
        }
        None => None,
    };

    let dispatcher_task = tokio::spawn(dispatcher.run(shutdown_future(shutdown_rx.clone())));

    // Team mode: dial the hub over mTLS and pull this host's delivery
    // queue into the local store. Mirrors + records + acks; the local
    // dispatcher then drives execution exactly as in single-machine mode.
    let poll_task = match &args.hub {
        Some(hub_url) => {
            let host_id = args
                .host_id
                .as_deref()
                .ok_or("--host-id is required with --hub")?
                .to_string();
            let ca = args
                .tls_ca
                .as_deref()
                .ok_or("--tls-ca is required with --hub")?;
            let cert = args
                .tls_cert
                .as_deref()
                .ok_or("--tls-cert is required with --hub")?;
            let key = args
                .tls_key
                .as_deref()
                .ok_or("--tls-key is required with --hub")?;
            let client = build_hub_client(ca, cert, key)?;
            // The node's stable local identity: delivery claims are
            // exclusive per INSTANCE, so a copied cert+key on a second
            // machine loses the claim instead of double-executing.
            let instance_id = stable_token(&db, "node-id").await?;
            let hub_url = hub_url.trim_end_matches('/').to_string();
            let poll_store = store.clone();
            let shutdown = shutdown_rx.clone();
            let interval = std::time::Duration::from_secs(args.poll_interval_secs);
            let host = host_id.clone();
            let presence: Option<std::sync::Arc<dyn crate::poll::PresenceSource>> =
                Some(provider.clone());
            Some(tokio::spawn(async move {
                run_poll_loop(
                    PollLoopConfig {
                        client,
                        hub_url,
                        store: poll_store,
                        host_id: host,
                        instance_id,
                        interval,
                        presence,
                    },
                    shutdown,
                )
                .await;
            }))
        }
        None => None,
    };

    // Readiness marker: integration tests (and operators) wait for this
    // file instead of parsing logs or polling the UI port. It carries no
    // secret, the token lives in the platform store, never in a file on
    // macOS. A pre-planted symlink at the marker path must not redirect
    // the truncating write at an arbitrary file: it is refused, exactly
    // like the token-file policy (CU-02).
    let ready_marker = format!("{}.ready", db.display());
    match std::fs::symlink_metadata(&ready_marker) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(format!(
                "readiness marker {ready_marker} is a symlink: refusing to write through it"
            )
            .into());
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!("cannot stat readiness marker {ready_marker}: {error}").into());
        }
    }
    tokio::fs::write(&ready_marker, b"ready")
        .await
        .map_err(|e| format!("cannot write readiness marker: {e}"))?;

    tracing::info!("wrkspc node running; ctrl-c to stop");

    tokio::signal::ctrl_c().await?;
    tracing::info!("shutdown requested");
    let _ = shutdown_tx.send(true);

    // Component supervision at teardown: the dispatcher's result is
    // observed (a restart reconciliation failure is surfaced, never
    // silently discarded), and the readiness marker is removed so
    // a stale marker can never outlive this process.
    match dispatcher_task.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "dispatcher exited with an error"),
        Err(error) => tracing::warn!(%error, "dispatcher task aborted"),
    }
    let _ = ui_task.await;
    if let Some(task) = poll_task {
        let _ = task.await;
    }
    if let Some(task) = a2a_task {
        let _ = task.await;
    }
    if let Err(error) = tokio::fs::remove_file(&ready_marker).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%error, "readiness marker removal failed");
    }
    if let Err(error) = tokio::fs::remove_file(db_lock).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%error, "database lock removal failed");
    }
    Ok(())
}

/// Acquires the exclusive per-database owner lock, refusing a live
/// owner and replacing a stale one. The lock file records the owning
/// pid; liveness is a `kill(pid, 0)` probe, so a crashed run's lock
/// never wedges the next start.
fn acquire_db_lock(db: &std::path::Path) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    use std::io::Write;
    let lock_path = std::path::PathBuf::from(format!("{}.lock", db.display()));
    loop {
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock_path)
        {
            Ok(mut file) => {
                writeln!(file, "{}", std::process::id())?;
                return Ok(lock_path);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let pid = std::fs::read_to_string(&lock_path)
                    .ok()
                    .and_then(|contents| contents.trim().parse::<i32>().ok());
                match pid {
                    Some(pid) if pid > 0 && pid_alive(pid) => {
                        return Err(format!(
                            "another node (pid {pid}) owns {}: refusing to start a second node on one database",
                            lock_path.display(),
                        )
                        .into());
                    }
                    _ => {
                        // A stale lock from a crashed run: replace it.
                        std::fs::remove_file(&lock_path).ok();
                    }
                }
            }
            Err(error) => {
                return Err(format!("cannot create {}: {error}", lock_path.display()).into());
            }
        }
    }
}

/// The raw `kill(pid, 0)` result: 0 when the process exists and is
/// signal-able, the errno otherwise.
#[allow(unsafe_code)]
fn pid_probe(pid: i32) -> i32 {
    // SAFETY: `pid` is a parsed positive integer and the signal is 0
    // (probe-only); no memory is touched.
    unsafe {
        if libc::kill(pid, 0) == 0 {
            0
        } else {
            std::io::Error::last_os_error().raw_os_error().unwrap_or(-1)
        }
    }
}

/// A probe errno means dead ONLY when the process does not exist
/// (ESRCH). EPERM — the process exists but is owned by another user —
/// counts as alive: a cross-user owner must never be misread as a
/// stale lock, or two processes could open one database. Unknown
/// errnos fail closed (alive) too.
fn pid_alive_from_errno(errno: i32) -> bool {
    errno != libc::ESRCH
}

/// Whether a pid names a live process, via a `kill(pid, 0)` existence
/// probe that never signals. Only "no such process" reads as dead.
fn pid_alive(pid: i32) -> bool {
    pid_alive_from_errno(pid_probe(pid))
}

#[cfg(test)]
mod tests {
    use super::{acquire_db_lock, pid_alive, pid_alive_from_errno};

    fn scratch_db() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "wrkspc-node-lock-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ))
    }

    #[test]
    fn live_owner_is_refused() {
        let db = scratch_db();
        let lock = acquire_db_lock(&db).expect("first acquire wins");
        let error =
            acquire_db_lock(&db).expect_err("a second node on the same database must be refused");
        assert!(error.to_string().contains("another node"), "got: {error}");
        std::fs::remove_file(lock).ok();
    }

    #[test]
    fn stale_owner_is_replaced() {
        let db = scratch_db();
        let stale = std::path::PathBuf::from(format!("{}.lock", db.display()));
        std::fs::write(&stale, b"999999").expect("stale pid lock");
        let lock = acquire_db_lock(&db).expect("a stale lock must be replaced");
        let pid = std::fs::read_to_string(&stale).expect("rewritten lock");
        assert_eq!(pid.trim(), std::process::id().to_string());
        std::fs::remove_file(lock).ok();
    }

    #[test]
    fn impossible_pid_is_dead_and_own_pid_is_alive() {
        assert!(!pid_alive(999_999), "an impossible pid is not alive");
        assert!(pid_alive(std::process::id() as i32), "our own pid is alive");
    }

    /// The fail-closed contract: only no-such-process reads as dead.
    /// EPERM (a live cross-user owner) and unknown errnos read alive,
    /// so a stale-lock takeover can never open a database twice.
    #[test]
    fn eperm_and_unknown_errnos_read_alive_not_stale() {
        assert!(pid_alive_from_errno(0), "probe success is alive");
        assert!(
            pid_alive_from_errno(libc::EPERM),
            "a cross-user live owner is alive"
        );
        assert!(
            !pid_alive_from_errno(libc::ESRCH),
            "only no-such-process is dead"
        );
        assert!(
            pid_alive_from_errno(libc::EINVAL),
            "unknown errnos fail closed"
        );
    }
}
