//! Bindings configuration: which harness each enrolled peer runs.
//!
//! `command` is a shell-style command line (program + args), matching the
//! ACP stdio transport's spawn shape. The MCP bridge is injected as a
//! stdio `McpServer` pointing at this same binary's `mcp-bridge`
//! subcommand, so the harness sees the wrkspc tools from its first turn.

use agent_client_protocol::v1::schema::{McpServer, McpServerStdio};
use std::path::PathBuf;

/// The bindings file: one entry per enrolled harness peer.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct BindingsFile {
    /// The bindings.
    pub binding: Vec<BindingConfig>,
}

/// One harness peer's wiring.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct BindingConfig {
    /// Peer id (the identity the store and dispatcher use).
    pub peer_id: String,
    /// Display name.
    pub harness: String,
    /// Session working directory.
    pub cwd: PathBuf,
    /// Shell-style command that spawns the ACP adapter
    /// (e.g. `npx -y @agentclientprotocol/codex-acp@2.1.1`).
    pub command: String,
    /// Optional model pin: applied via ACP
    /// `session/set_config_option` with `configId = "model"` right after
    /// `session/new`. Adapters without the method reject the call, the
    /// binding must not carry a pin they cannot honor.
    #[serde(default)]
    pub model: Option<String>,
    /// Optional session mode: applied via ACP `session/set_mode` right
    /// after `session/new` (and after any model pin). Modes are adapter
    /// vocabulary (e.g. claude-agent-acp's `bypassPermissions`); a
    /// headless harness whose mid-turn tool approvals have no
    /// interactive approver stalls on the client's refusal unless its
    /// binding selects a mode that does not ask. Adapters without the
    /// method reject the call, the binding must not carry a mode they
    /// cannot honor.
    #[serde(default)]
    pub permission_mode: Option<String>,
    /// Serve this peer's wrkspc MCP tools over loopback HTTP and register
    /// them with the harness's native MCP config (agy path). Adapters
    /// without ACP `mcpServers` injection need this: the tools reach the
    /// harness through its own config instead of `session/new`.
    #[serde(default)]
    pub mcp_http: bool,
}

impl BindingsFile {
    /// Parses a bindings TOML file.
    ///
    /// `path` is the file to read.
    ///
    /// # Returns
    ///
    /// The parsed bindings.
    ///
    /// # Errors
    ///
    /// Returns an `io::Error` on read failure or a `toml` error on parse
    /// failure.
    pub fn load(path: &std::path::Path) -> Result<Self, Box<dyn std::error::Error>> {
        let text = std::fs::read_to_string(path)?;
        let bindings: BindingsFile = toml::from_str(&text)?;
        // Validate before anything is wired: empty identifiers or
        // commands create junk rows that fail confusingly later, and a
        // duplicate peer_id (case-insensitively, peer matching is
        // case-insensitive across the hub surface) silently collapses
        // in the registry's config map, both are operator mistakes
        // the file itself should refuse.
        let mut seen = std::collections::HashSet::new();
        for binding in &bindings.binding {
            if binding.peer_id.trim().is_empty() {
                return Err("binding entry has an empty peer_id".into());
            }
            if binding.harness.trim().is_empty() {
                return Err(format!(
                    "binding for peer `{}` has an empty harness name",
                    binding.peer_id
                )
                .into());
            }
            if binding.command.trim().is_empty() {
                return Err(format!(
                    "binding for peer `{}` has an empty command",
                    binding.peer_id
                )
                .into());
            }
            if binding.cwd.as_os_str().is_empty() {
                return Err(
                    format!("binding for peer `{}` has an empty cwd", binding.peer_id).into(),
                );
            }
            if binding
                .model
                .as_deref()
                .is_some_and(|model| model.trim().is_empty())
            {
                return Err(format!(
                    "binding for peer `{}` has a blank model pin",
                    binding.peer_id
                )
                .into());
            }
            if binding
                .permission_mode
                .as_deref()
                .is_some_and(|mode| mode.trim().is_empty())
            {
                return Err(format!(
                    "binding for peer `{}` has a blank permission mode",
                    binding.peer_id
                )
                .into());
            }
            if !seen.insert(binding.peer_id.to_lowercase()) {
                return Err(format!("duplicate binding peer_id `{}`", binding.peer_id).into());
            }
        }
        Ok(bindings)
    }
}

/// Builds the stdio MCP injection config for a peer: this binary's
/// `mcp-bridge` subcommand pointed at the node's database.
///
/// `db_path` is the node's database file; `peer_id` is the peer whose
/// surface the bridge serves; `hub_connected` mirrors whether the node
/// runs against a hub so hub-mode posts never create local execution
/// intents.
///
/// # Returns
///
/// The ACP `McpServer` to inject at `session/new`.
///
/// # Errors
///
/// Returns an error when the running binary path cannot be resolved.
/// The injection NEVER falls back to a PATH-resolved name: a PATH
/// entry could point the harness bridge at a different (older, or
/// attacker-controlled) binary than the one that wrote the session.
pub fn bridge_injection(
    db_path: &std::path::Path,
    peer_id: &str,
    hub_connected: bool,
) -> std::io::Result<McpServer> {
    let exe = std::env::current_exe()?;
    let mut args = vec![
        "mcp-bridge".to_string(),
        "--db".to_string(),
        db_path.display().to_string(),
        "--peer".to_string(),
        peer_id.to_string(),
    ];
    if hub_connected {
        args.push("--hub-connected".to_string());
    }
    Ok(McpServer::Stdio(
        McpServerStdio::new("wrkspc", exe).args(args),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bindings_toml() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("wrkspc-bindings-{}.toml", std::process::id()));
        std::fs::write(
            &path,
            r#"
[[binding]]
peer_id = "codex"
harness = "codex-acp"
cwd = "/tmp/project"
command = "npx -y @agentclientprotocol/codex-acp@2.1.1"

[[binding]]
peer_id = "agy"
harness = "antigravity-acp"
cwd = "/tmp/project"
command = "npx -y antigravity-acp@1.2.0"
model = "gemini-3.6-flash-medium"

[[binding]]
peer_id = "claude-1"
harness = "claude-agent-acp"
cwd = "/tmp/project"
command = "npx -y @agentclientprotocol/claude-agent-acp@0.100.0"
permission_mode = "bypassPermissions"
"#,
        )
        .expect("write");
        let bindings = BindingsFile::load(&path).expect("parse");
        assert_eq!(bindings.binding.len(), 3);
        assert_eq!(bindings.binding[0].peer_id, "codex");
        assert_eq!(bindings.binding[0].harness, "codex-acp");
        assert_eq!(
            bindings.binding[0].command,
            "npx -y @agentclientprotocol/codex-acp@2.1.1"
        );
        assert!(bindings.binding[0].model.is_none(), "codex carries no pin");
        assert_eq!(
            bindings.binding[1].model.as_deref(),
            Some("gemini-3.6-flash-medium")
        );
        assert_eq!(
            bindings.binding[2].permission_mode.as_deref(),
            Some("bypassPermissions")
        );
        let _ = std::fs::remove_file(&path);
    }

    /// An empty cwd or a blank model pin is refused at load: both would
    /// fail confusingly later, at session spawn or at the config call.
    #[test]
    fn blank_cwd_and_model_pin_are_refused() {
        let dir = std::env::temp_dir();
        let empty_cwd = dir.join(format!("wrkspc-bindings-cwd-{}.toml", std::process::id()));
        std::fs::write(
            &empty_cwd,
            r#"
[[binding]]
peer_id = "codex"
harness = "codex-acp"
cwd = ""
command = "codex-acp"
"#,
        )
        .expect("write");
        assert!(
            BindingsFile::load(&empty_cwd).is_err(),
            "empty cwd must fail"
        );
        let _ = std::fs::remove_file(&empty_cwd);

        let blank_model = dir.join(format!("wrkspc-bindings-model-{}.toml", std::process::id()));
        std::fs::write(
            &blank_model,
            r#"
[[binding]]
peer_id = "codex"
harness = "codex-acp"
cwd = "/tmp/project"
command = "codex-acp"
model = "   "
"#,
        )
        .expect("write");
        assert!(
            BindingsFile::load(&blank_model).is_err(),
            "a blank model pin must fail"
        );
        let _ = std::fs::remove_file(&blank_model);

        let blank_mode = dir.join(format!("wrkspc-bindings-mode-{}.toml", std::process::id()));
        std::fs::write(
            &blank_mode,
            r#"
[[binding]]
peer_id = "codex"
harness = "codex-acp"
cwd = "/tmp/project"
command = "codex-acp"
permission_mode = "   "
"#,
        )
        .expect("write");
        assert!(
            BindingsFile::load(&blank_mode).is_err(),
            "a blank permission mode must fail"
        );
        let _ = std::fs::remove_file(&blank_mode);
    }

    #[test]
    fn duplicate_bindings_refused_case_insensitively() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("wrkspc-bindings-case-{}.toml", std::process::id()));
        std::fs::write(
            &path,
            r#"
[[binding]]
peer_id = "Codex"
harness = "codex-acp"
cwd = "/tmp/project"
command = "codex-acp"

[[binding]]
peer_id = "codex"
harness = "codex-acp"
cwd = "/tmp/project"
command = "codex-acp"
"#,
        )
        .expect("write");
        let error = BindingsFile::load(&path).unwrap_err();
        assert!(
            error.to_string().contains("duplicate binding peer_id"),
            "a case-only duplicate must be refused: {error}"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn injection_points_at_the_bridge_subcommand() {
        let server =
            bridge_injection(std::path::Path::new("/tmp/wrkspc.db"), "codex", false).unwrap();
        let McpServer::Stdio(stdio) = server else {
            panic!("expected stdio injection");
        };
        assert_eq!(stdio.name, "wrkspc");
        assert!(stdio.command.to_string_lossy().contains("wrkspc"));
        assert_eq!(
            stdio.args,
            vec!["mcp-bridge", "--db", "/tmp/wrkspc.db", "--peer", "codex"]
        );
    }

    /// Hub-connected nodes inject the flag: the bridge mirrors hub mode,
    /// so harness posts never create local execution intents.
    #[test]
    fn hub_connected_injection_carries_the_flag() {
        let server =
            bridge_injection(std::path::Path::new("/tmp/wrkspc.db"), "codex", true).unwrap();
        let McpServer::Stdio(stdio) = server else {
            panic!("expected stdio injection");
        };
        assert_eq!(
            stdio.args,
            vec![
                "mcp-bridge",
                "--db",
                "/tmp/wrkspc.db",
                "--peer",
                "codex",
                "--hub-connected"
            ]
        );
    }
}
