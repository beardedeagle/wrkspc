//! The session handle: a tokio task owning one ACP connection and
//! serializing all session operations over it (direct tokio tasks plus
//! the `SessionHandle`).
//!
//! Commands flow in over an mpsc channel; `session/update` notifications
//! flow out as [`SessionEvent`]s. Prompts are serialized because the loop
//! awaits each prompt response before servicing the next command, the
//! HLD's "serialize executable delivery per ACP session". Cancellation is
//! the `session/cancel` notification; confirmation arrives as the in-flight
//! prompt's response with `StopReason::Cancelled` (HLD round-2 fix H2).

use crate::error::{AcpError, Result};
use crate::transport::AcpTransport;
use agent_client_protocol::Agent;
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    CancelNotification, ContentBlock, InitializeRequest, McpServer, NewSessionRequest,
    PromptRequest, SessionConfigId, SessionConfigOptionValue, SessionUpdate,
    SetSessionConfigOptionRequest, SetSessionModeRequest, StopReason,
};
use std::path::PathBuf;
use tokio::sync::{mpsc, oneshot};

/// A session update delivered by the adapter (`session/update`).
#[derive(Debug, Clone)]
pub struct SessionEvent {
    /// Owning session.
    pub session_id: String,
    /// The update payload.
    pub update: SessionUpdate,
}

enum Command {
    NewSession {
        cwd: PathBuf,
        mcp_servers: Vec<McpServer>,
        respond: oneshot::Sender<Result<String>>,
    },
    Prompt {
        session_id: String,
        blocks: Vec<ContentBlock>,
        respond: oneshot::Sender<Result<StopReason>>,
    },
    SetConfigOption {
        session_id: String,
        config_id: String,
        value: SessionConfigOptionValue,
        respond: oneshot::Sender<Result<()>>,
    },
    SetMode {
        session_id: String,
        mode_id: String,
        respond: oneshot::Sender<Result<()>>,
    },
    Cancel {
        session_id: String,
    },
    Shutdown,
}

/// The admission bound shared by the serialized unit queue and the
/// pre-handshake command queue: beyond it a request is rejected as
/// definitely unsent instead of growing memory without limit.
const ADMISSION_BOUND: usize = 64;

/// Owns the adapter connection task; cheap to clone, safe to share.
#[derive(Debug)]
pub struct SessionHandle {
    cmd_tx: mpsc::Sender<Command>,
    ev_rx: tokio::sync::broadcast::Receiver<SessionEvent>,
    /// The transport task's terminal state: `None` while running,
    /// `Some(reason)` once the connection has ended, the registry
    /// evicts dead cached sessions on this signal.
    closed: tokio::sync::watch::Receiver<Option<String>>,
}

impl Clone for SessionHandle {
    fn clone(&self) -> Self {
        Self {
            cmd_tx: self.cmd_tx.clone(),
            ev_rx: self.ev_rx.resubscribe(),
            closed: self.closed.clone(),
        }
    }
}

impl SessionHandle {
    /// Spawns the session task on `transport`.
    ///
    /// * `transport`: the ACP transport (stdio today, HTTP later).
    ///
    /// # Returns
    ///
    /// The handle plus a receiver of [`SessionEvent`]s for the lifetime of
    /// the connection.
    pub fn spawn(
        transport: impl AcpTransport,
    ) -> (Self, tokio::sync::broadcast::Receiver<SessionEvent>) {
        let (cmd_tx, cmd_rx) = mpsc::channel::<Command>(64);
        let (ev_tx, ev_rx) = tokio::sync::broadcast::channel::<SessionEvent>(256);
        let task: crate::transport::ConnectionTask = Box::new(move |connection| {
            Box::pin(async move { run_session_loop(connection, cmd_rx).await })
        });
        let (closed_tx, closed_rx) = tokio::sync::watch::channel::<Option<String>>(None);
        tokio::spawn(async move {
            let outcome = transport.with_connection(ev_tx, task).await;
            let reason = match outcome {
                Ok(()) => "transport ended".to_string(),
                Err(error) => format!("transport failed: {error}"),
            };
            let _ = closed_tx.send(Some(reason));
        });
        (
            Self {
                cmd_tx,
                ev_rx: ev_rx.resubscribe(),
                closed: closed_rx,
            },
            ev_rx,
        )
    }

    /// Returns a fresh receiver of this session's events (the dispatcher
    /// drive task subscribes per turn).
    ///
    /// # Returns
    ///
    /// A broadcast receiver; it sees only events emitted after
    /// subscription.
    pub fn events(&self) -> tokio::sync::broadcast::Receiver<SessionEvent> {
        self.ev_rx.resubscribe()
    }

    /// Subscribes to this session's terminal state: `None` while the
    /// transport is alive, `Some(reason)` once it has ended. A session
    /// whose transport died must be evicted, never re-promoted.
    ///
    /// # Returns
    ///
    /// The terminal-state watch.
    pub fn closed(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        self.closed.clone()
    }

    /// Creates a new session with the given working directory.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Protocol`] when the adapter
    /// rejects the request and [`AcpError::NotRunning`]
    /// when the session task is gone.
    pub async fn new_session(&self, cwd: PathBuf) -> Result<String> {
        self.new_session_with_mcp(cwd, Vec::new()).await
    }

    /// Creates a new session with the given working directory and MCP
    /// server injection (ACP `session/new` `mcpServers`, the harness
    /// sees the wrkspc tools from its first turn).
    ///
    /// * `cwd`: the session's working directory; relative paths are
    ///   resolved against the client process cwd before the request is
    ///   sent (the ACP contract requires an absolute path).
    /// * `mcp_servers`: the MCP servers to inject (stdio today; HTTP when
    ///   the harness advertises `mcp_capabilities.http`).
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Protocol`] when the adapter
    /// rejects the request and [`AcpError::NotRunning`]
    /// when the session task is gone.
    pub async fn new_session_with_mcp(
        &self,
        cwd: PathBuf,
        mcp_servers: Vec<McpServer>,
    ) -> Result<String> {
        // ACP NewSessionRequest.cwd must be absolute; anchor relative
        // paths at the client process cwd instead of leaking a bare
        // relative path to the adapter.
        let cwd = std::path::absolute(cwd).map_err(|error| {
            AcpError::Protocol(format!("failed to resolve session cwd: {error}"))
        })?;
        let (respond, rx) = oneshot::channel();
        round_trip(
            &self.cmd_tx,
            Command::NewSession {
                cwd,
                mcp_servers,
                respond,
            },
            rx,
        )
        .await
    }

    /// Sends a prompt and waits for the turn's stop reason.
    ///
    /// * `session_id`: the target session.
    /// * `blocks`: the prompt content blocks.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Protocol`] on adapter error,
    /// [`AcpError::NotRunning`] when the session task is gone, and
    /// [`AcpError::QueueFull`] when the serialized prompt queue is at its
    /// admission bound and the prompt was definitely not sent.
    pub async fn prompt(
        &self,
        session_id: impl Into<String>,
        blocks: Vec<ContentBlock>,
    ) -> Result<StopReason> {
        let (respond, rx) = oneshot::channel();
        round_trip(
            &self.cmd_tx,
            Command::Prompt {
                session_id: session_id.into(),
                blocks,
                respond,
            },
            rx,
        )
        .await
    }

    /// Sets a session configuration option to a string value id (ACP
    /// `session/set_config_option`).
    ///
    /// The antigravity binding uses `config_id = "model"` for the
    /// mandatory per-session model pinning.
    ///
    /// * `session_id`: the target session.
    /// * `config_id`: the option's config id (e.g. `"model"`).
    /// * `value`: the option's value id.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Protocol`] when the adapter
    /// rejects the request and [`AcpError::NotRunning`]
    /// when the session task is gone.
    pub async fn set_config_option(
        &self,
        session_id: impl Into<String>,
        config_id: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<()> {
        self.set_config_option_value(
            session_id,
            config_id,
            SessionConfigOptionValue::value_id(value.into()),
        )
        .await
    }

    /// Sets a session configuration option to a typed value (ACP
    /// `session/set_config_option`).
    ///
    /// * `session_id`: the target session.
    /// * `config_id`: the option's config id.
    /// * `value`: the typed option value; [`SessionConfigOptionValue::Boolean`]
    ///   reaches boolean options that the string form cannot express.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Protocol`] when the adapter
    /// rejects the request and [`AcpError::NotRunning`]
    /// when the session task is gone.
    pub async fn set_config_option_value(
        &self,
        session_id: impl Into<String>,
        config_id: impl Into<String>,
        value: SessionConfigOptionValue,
    ) -> Result<()> {
        let (respond, rx) = oneshot::channel();
        round_trip(
            &self.cmd_tx,
            Command::SetConfigOption {
                session_id: session_id.into(),
                config_id: config_id.into(),
                value,
                respond,
            },
            rx,
        )
        .await
    }

    /// Sets the session's mode (ACP `session/set_mode`).
    ///
    /// Permission modes are adapter vocabulary: the operator pins one
    /// per binding (e.g. `bypassPermissions` for headless harnesses
    /// whose mid-turn tool-approval asks have no interactive approver).
    /// Adapters without the method reject the call, so a binding must
    /// not carry a mode its adapter cannot honor.
    ///
    /// * `session_id`: the target session.
    /// * `mode_id`: the mode to select (adapter-defined).
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::Protocol`] when the adapter
    /// rejects the request and [`AcpError::NotRunning`]
    /// when the session task is gone.
    pub async fn set_mode(
        &self,
        session_id: impl Into<String>,
        mode_id: impl Into<String>,
    ) -> Result<()> {
        let (respond, rx) = oneshot::channel();
        round_trip(
            &self.cmd_tx,
            Command::SetMode {
                session_id: session_id.into(),
                mode_id: mode_id.into(),
                respond,
            },
            rx,
        )
        .await
    }

    /// Requests cancellation of the session's in-flight turn.
    ///
    /// This is the `session/cancel` notification, it has no response.
    /// Confirmation arrives as the in-flight prompt's response with
    /// `StopReason::Cancelled`; its absence (disconnect before turn end)
    /// leaves the attempt unknown.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::NotRunning`] when the
    /// session task is gone.
    pub async fn cancel(&self, session_id: impl Into<String>) -> Result<()> {
        self.cmd_tx
            .send(Command::Cancel {
                session_id: session_id.into(),
            })
            .await
            .map_err(|_| AcpError::NotRunning)
    }

    /// Shuts the session task down and tears down the adapter connection.
    ///
    /// Takes `&self`, so shared handles shut down without an extra clone
    /// and the handle stays usable to observe [`SessionHandle::closed`]
    /// after the teardown is ordered.
    ///
    /// # Errors
    ///
    /// Returns [`AcpError::NotRunning`] when the
    /// session task is already gone.
    pub async fn shutdown(&self) -> Result<()> {
        self.cmd_tx
            .send(Command::Shutdown)
            .await
            .map_err(|_| AcpError::NotRunning)
    }
}

/// Sends one command and awaits its oneshot reply; a channel failure on
/// either leg means the session task is gone, so the request was
/// definitely not sent.
async fn round_trip<T>(
    cmd_tx: &mpsc::Sender<Command>,
    command: Command,
    rx: oneshot::Receiver<Result<T>>,
) -> Result<T> {
    cmd_tx
        .send(command)
        .await
        .map_err(|_| AcpError::NotRunning)?;
    rx.await.map_err(|_| AcpError::NotRunning)?
}

/// One serialized unit of work on the connection. Prompts, session
/// creation, and config updates share the single in-flight slot: the
/// loop never awaits an adapter future inline, so Shutdown and Cancel
/// stay serviceable even while an adapter stalls mid-request, a hung
/// session/new or session/set_config_option must not wedge teardown
/// the way a hung prompt previously could not.
enum Unit {
    Prompt {
        session_id: String,
        blocks: Vec<ContentBlock>,
        respond: oneshot::Sender<Result<StopReason>>,
    },
    NewSession {
        cwd: PathBuf,
        mcp_servers: Vec<McpServer>,
        respond: oneshot::Sender<Result<String>>,
    },
    SetConfig {
        session_id: String,
        config_id: String,
        value: SessionConfigOptionValue,
        respond: oneshot::Sender<Result<()>>,
    },
    SetMode {
        session_id: String,
        mode_id: String,
        respond: oneshot::Sender<Result<()>>,
    },
}

async fn run_session_loop(
    connection: ConnectionTo<Agent>,
    mut cmd_rx: mpsc::Receiver<Command>,
) -> std::result::Result<(), agent_client_protocol::Error> {
    // Initialize once, before serving any session command. A refused
    // initialize FAILS THE CONNECTION: the loop returns the error, the
    // transport task tears the child down, and closed() carries the
    // reason, a half-alive session that answers NotRunning forever
    // would look connected to the registry and never be evicted.
    //
    // A HUNG adapter (one that never answers the handshake) must not
    // park the loop on it: the initialize races the command channel,
    // so shutdown is serviced while the handshake is pending. A
    // command arriving before the handshake completes is queued and
    // replayed after it, initialize still precedes every command.
    let mut pre_handshake: Vec<Command> = Vec::new();
    {
        let initialize = connection
            .send_request(InitializeRequest::new(ProtocolVersion::V1))
            .block_task();
        tokio::pin!(initialize);
        loop {
            tokio::select! {
                result = &mut initialize => {
                    if let Err(error) = result {
                        tracing::error!(%error, "adapter initialize failed");
                        return Err(error);
                    }
                    break;
                }
                command = cmd_rx.recv() => match command {
                    Some(Command::Shutdown) | None => return Ok(()),
                    Some(command) => {
                        if pre_handshake.len() >= ADMISSION_BOUND {
                            // The pre-handshake queue shares the serialized
                            // queue's admission bound: a stalled handshake
                            // must not accumulate an unbounded Vec while
                            // submit_unit is rejecting at 64.
                            reject_queued_command(command);
                        } else {
                            pre_handshake.push(command);
                        }
                    }
                },
            }
        }
    }

    // Serialization: one unit in flight at a time; the unit runs as a
    // subtask while the loop keeps receiving commands (cancel and
    // shutdown are serviced mid-turn). The pending queue is BOUNDED
    // Beyond the admission bound a unit is rejected as
    // definitely unsent instead of growing the queue without limit.
    let mut pending: std::collections::VecDeque<Unit> = std::collections::VecDeque::new();
    let mut in_flight = false;
    let mut done_rx: Option<oneshot::Receiver<()>> = None;

    // Commands queued while the handshake was pending replay now, in
    // order, before the live channel is served.
    for command in pre_handshake {
        if !dispatch_command(
            &connection,
            &mut done_rx,
            &mut pending,
            &mut in_flight,
            command,
        ) {
            return Ok(());
        }
    }

    loop {
        tokio::select! {
            // The SDK resolves incoming_closed on clean EOF, the
            // adapter child exiting closes its stdout even when no
            // request is in flight. Observing it here is the SDK's
            // documented pattern for main_fn in connect_with mode;
            // without it a dead cached adapter stays connected in
            // presence (decls) until a command or eviction touches it.
            _ = connection.incoming_closed() => {
                tracing::info!("ACP adapter connection closed; ending the session loop");
                break;
            }
            _ = async {
                if let Some(rx) = &mut done_rx {
                    let _ = rx.await;
                }
            }, if done_rx.is_some() => {
                done_rx = None;
                in_flight = false;
                // Skip queued units whose caller has abandoned them:
                // a dropped receiver means the request was never sent,
                // so it must not start later.
                while let Some(unit) = pending.pop_front() {
                    if unit_abandoned(&unit) {
                        continue;
                    }
                    start_unit(&connection, &mut done_rx, unit);
                    in_flight = true;
                    break;
                }
            }
            command = cmd_rx.recv() => {
                let Some(command) = command else { break };
                if !dispatch_command(
                    &connection,
                    &mut done_rx,
                    &mut pending,
                    &mut in_flight,
                    command,
                ) {
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Serves one command into the session's serialization machinery.
/// Returns `false` for [`Command::Shutdown`], which ends the loop.
fn dispatch_command(
    connection: &ConnectionTo<Agent>,
    done_rx: &mut Option<oneshot::Receiver<()>>,
    pending: &mut std::collections::VecDeque<Unit>,
    in_flight: &mut bool,
    command: Command,
) -> bool {
    match command {
        Command::Shutdown => false,
        Command::NewSession {
            cwd,
            mcp_servers,
            respond,
        } => {
            submit_unit(
                connection,
                done_rx,
                pending,
                in_flight,
                Unit::NewSession {
                    cwd,
                    mcp_servers,
                    respond,
                },
            );
            true
        }
        Command::Prompt {
            session_id,
            blocks,
            respond,
        } => {
            submit_unit(
                connection,
                done_rx,
                pending,
                in_flight,
                Unit::Prompt {
                    session_id,
                    blocks,
                    respond,
                },
            );
            true
        }
        Command::SetConfigOption {
            session_id,
            config_id,
            value,
            respond,
        } => {
            submit_unit(
                connection,
                done_rx,
                pending,
                in_flight,
                Unit::SetConfig {
                    session_id,
                    config_id,
                    value,
                    respond,
                },
            );
            true
        }
        Command::SetMode {
            session_id,
            mode_id,
            respond,
        } => {
            submit_unit(
                connection,
                done_rx,
                pending,
                in_flight,
                Unit::SetMode {
                    session_id,
                    mode_id,
                    respond,
                },
            );
            true
        }
        Command::Cancel { session_id } => {
            if let Err(error) = connection.send_notification(CancelNotification::new(session_id)) {
                tracing::warn!(%error, "session/cancel notification failed");
            }
            true
        }
    }
}

/// Whether the caller of a queued unit has gone away.
fn unit_abandoned(unit: &Unit) -> bool {
    match unit {
        Unit::Prompt { respond, .. } => respond.is_closed(),
        Unit::NewSession { respond, .. } => respond.is_closed(),
        Unit::SetConfig { respond, .. } => respond.is_closed(),
        Unit::SetMode { respond, .. } => respond.is_closed(),
    }
}

/// Rejects a command that overflowed the pre-handshake bound as
/// definitely unsent. A cancel carries no reply channel, and nothing
/// can be in flight before the handshake completes, so dropping it is
/// equivalent.
fn reject_queued_command(command: Command) {
    match command {
        Command::Prompt { respond, .. } => {
            let _ = respond.send(Err(AcpError::QueueFull));
        }
        Command::NewSession { respond, .. } => {
            let _ = respond.send(Err(AcpError::QueueFull));
        }
        Command::SetConfigOption { respond, .. } => {
            let _ = respond.send(Err(AcpError::QueueFull));
        }
        Command::SetMode { respond, .. } => {
            let _ = respond.send(Err(AcpError::QueueFull));
        }
        Command::Cancel { .. } | Command::Shutdown => {}
    }
}

/// Routes one unit into the serialization slot: starts it immediately
/// when the slot is free, queues it (bounded), or rejects it as
/// definitely unsent when the queue is full.
fn submit_unit(
    connection: &ConnectionTo<Agent>,
    done_slot: &mut Option<oneshot::Receiver<()>>,
    pending: &mut std::collections::VecDeque<Unit>,
    in_flight: &mut bool,
    unit: Unit,
) {
    if *in_flight {
        if pending.len() >= ADMISSION_BOUND {
            match unit {
                Unit::Prompt { respond, .. } => {
                    let _ = respond.send(Err(AcpError::QueueFull));
                }
                Unit::NewSession { respond, .. } => {
                    let _ = respond.send(Err(AcpError::QueueFull));
                }
                Unit::SetConfig { respond, .. } => {
                    let _ = respond.send(Err(AcpError::QueueFull));
                }
                Unit::SetMode { respond, .. } => {
                    let _ = respond.send(Err(AcpError::QueueFull));
                }
            }
        } else {
            pending.push_back(unit);
        }
    } else {
        // Fast path: the slot is free. A caller that dropped its
        // oneshot between enqueueing the command and this dispatch
        // must not have the request sent, a sent bid with no waiter
        // would duplicate on timeout-retry.
        if unit_abandoned(&unit) {
            return;
        }
        *in_flight = true;
        start_unit(connection, done_slot, unit);
    }
}

/// Spawns one unit as a subtask. On completion the caller's channel
/// receives the outcome and the serialization slot is released via
/// `done_tx`.
fn start_unit(
    connection: &ConnectionTo<Agent>,
    done_slot: &mut Option<oneshot::Receiver<()>>,
    unit: Unit,
) {
    let connection = connection.clone();
    let (done_tx, done_rx) = oneshot::channel();
    *done_slot = Some(done_rx);
    tokio::spawn(async move {
        match unit {
            Unit::Prompt {
                session_id,
                blocks,
                respond,
            } => {
                let outcome = connection
                    .send_request(PromptRequest::new(session_id, blocks))
                    .block_task()
                    .await
                    .map(|r| r.stop_reason)
                    .map_err(AcpError::from);
                let _ = respond.send(outcome);
            }
            Unit::NewSession {
                cwd,
                mcp_servers,
                respond,
            } => {
                let outcome = connection
                    .send_request(NewSessionRequest::new(cwd).mcp_servers(mcp_servers))
                    .block_task()
                    .await
                    .map(|r| r.session_id.to_string())
                    .map_err(AcpError::from);
                let _ = respond.send(outcome);
            }
            Unit::SetConfig {
                session_id,
                config_id,
                value,
                respond,
            } => {
                let outcome = connection
                    .send_request(SetSessionConfigOptionRequest::new(
                        session_id,
                        SessionConfigId::new(config_id),
                        value,
                    ))
                    .block_task()
                    .await
                    .map(|_| ())
                    .map_err(AcpError::from);
                let _ = respond.send(outcome);
            }
            Unit::SetMode {
                session_id,
                mode_id,
                respond,
            } => {
                let outcome = connection
                    .send_request(SetSessionModeRequest::new(session_id, mode_id))
                    .block_task()
                    .await
                    .map(|_| ())
                    .map_err(AcpError::from);
                let _ = respond.send(outcome);
            }
        }
        let _ = done_tx.send(());
    });
}
