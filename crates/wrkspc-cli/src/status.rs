//! `wrkspc status`: one command that answers the questions an outside
//! session asks: is a node running on this machine, is the hub
//! reachable, who is enrolled here, and what is the exact command that
//! connects a harness session?
//!
//! Read-only: it probes loopback surfaces, reads the bindings file and
//! (on macOS) the launchd job's argument list, and prints a report. It
//! writes nothing and never changes the node's state.

use clap::Args;
use std::error::Error as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// `wrkspc status` arguments. Every path and address is optional: the
/// resolved value is the explicit flag when given, otherwise the
/// launchd job's own arguments on macOS, otherwise the launcher
/// convention under `~/.local/share/wrkspc`.
#[derive(Debug, Args)]
pub struct StatusArgs {
    /// Node database path (created by `wrkspc node run --db`).
    #[arg(long)]
    pub db: Option<PathBuf>,
    /// Bindings TOML (one [[binding]] per harness peer).
    #[arg(long)]
    pub bindings: Option<PathBuf>,
    /// Node UI address to probe (host:port).
    #[arg(long)]
    pub ui: Option<String>,
    /// Hub URL to probe. Omitted and not discoverable: reported as
    /// unprobed rather than guessed.
    #[arg(long)]
    pub hub: Option<String>,
    /// CA PEM to trust when probing an https hub.
    #[arg(long)]
    pub tls_ca: Option<PathBuf>,
    /// Per-probe timeout in seconds. Zero is rejected at parse time:
    /// the budget only matters on hung dials, and a zero budget would
    /// report every healthy surface as unreachable.
    #[arg(
        long = "timeout",
        default_value_t = 10,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub timeout_secs: u64,
}

/// The resolved picture status reports on: concrete paths and
/// addresses plus the probe results. Pure data so the rendering is
/// unit-testable without any network.
#[derive(Debug, Default)]
struct Resolved {
    db: Option<PathBuf>,
    bindings: Option<PathBuf>,
    ui: String,
    hub: Option<String>,
    tls_ca: Option<PathBuf>,
}

/// One loopback probe's outcome.
#[derive(Debug, PartialEq, Eq)]
enum Probe {
    /// The surface answered; the status is whatever its token gate
    /// returned (401 is a healthy, gated surface).
    Answering(u16),
    /// The request never completed (dial, timeout, or TLS failure).
    Unreachable(String),
}

/// The launcher convention directory: `~/.local/share/wrkspc/node`.
/// `None` only when HOME is unset, in which case every flag must be
/// explicit.
fn default_node_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share/wrkspc/node"))
}

/// Parses the flag pairs wrkspc passes to `node run` out of a program
/// argument list (the launchd plist's `ProgramArguments`, or anything
/// shaped like them). Unknown flags are ignored; the last occurrence
/// of a known flag wins, matching how the process itself parsed them.
/// Both `--db /path` and `--db=/path` forms are read.
fn flags_from_argv(argv: &[String]) -> Resolved {
    let mut resolved = Resolved::default();
    let mut index = 0;
    while index < argv.len() {
        let arg = &argv[index];
        let (flag, inline_value) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") && !value.is_empty() => {
                (flag, Some(value))
            }
            _ => (arg.as_str(), None),
        };
        let value = match inline_value {
            Some(value) => Some(value.to_string()),
            None => argv.get(index + 1).cloned(),
        };
        match flag {
            "--db" => resolved.db = value.map(PathBuf::from),
            "--bindings" => resolved.bindings = value.map(PathBuf::from),
            "--ui" => resolved.ui = value.unwrap_or_default(),
            "--hub" => resolved.hub = value,
            "--tls-ca" => resolved.tls_ca = value.map(PathBuf::from),
            _ => {}
        }
        index += 1;
    }
    resolved
}

/// The launchd job's `ProgramArguments` for a job whose arguments look
/// like `wrkspc node run …` (the node's supervisor configuration on
/// macOS). `None` when there is no such job or its plist cannot be
/// read, the caller then falls back to its defaults.
#[cfg(target_os = "macos")]
fn launchd_node_argv(home: &Path) -> Option<Vec<String>> {
    let agents = home.join("Library/LaunchAgents");
    for entry in std::fs::read_dir(agents).ok()? {
        // One unreadable direntry must not abort the whole scan: skip
        // it, the node's own plist is read independently.
        let Ok(entry) = entry else {
            continue;
        };
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("plist") {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Some(argv) = plist_program_arguments(&text) else {
            continue;
        };
        if argv.len() >= 3 && argv[1] == "node" && argv[2] == "run" {
            return Some(argv);
        }
    }
    None
}

#[cfg(not(target_os = "macos"))]
fn launchd_node_argv(_home: &Path) -> Option<Vec<String>> {
    None
}

/// Extracts the `ProgramArguments` string values from a launchd XML
/// plist without a plist parser: find the key, then collect every
/// `<string>` until the enclosing `</array>`. Fail-closed, any
/// unexpected shape yields `None` so a parse surprise can never
/// fabricate a wrong path or address. launchd is macOS-only, so the
/// function exists only there.
#[cfg(target_os = "macos")]
fn plist_program_arguments(text: &str) -> Option<Vec<String>> {
    let key = text.find("<key>ProgramArguments</key>")?;
    let tail = &text[key + "<key>ProgramArguments</key>".len()..];
    let array_end = tail.find("</array>")?;
    let body = &tail[..array_end];
    let mut values = Vec::new();
    let mut rest = body;
    while let Some(open) = rest.find("<string>") {
        let after_open = &rest[open + "<string>".len()..];
        let close = after_open.find("</string>")?;
        let raw = &after_open[..close];
        // The two entities a path or URL can contain in practice.
        let decoded = raw
            .replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">");
        values.push(decoded);
        rest = &after_open[close + "</string>".len()..];
    }
    if values.is_empty() {
        None
    } else {
        Some(values)
    }
}

/// Merges the three resolution layers, most specific first: explicit
/// flags, the launchd job's arguments, the launcher convention. HOME is
/// only required when a default that depends on it is actually needed:
/// fully explicit flags work on hosts without HOME set.
fn resolve(args: &StatusArgs) -> Result<Resolved, String> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let mut resolved = home
        .as_deref()
        .and_then(launchd_node_argv)
        .as_deref()
        .map(flags_from_argv)
        .unwrap_or_default();
    if let Some(db) = &args.db {
        resolved.db = Some(db.clone());
    }
    if let Some(bindings) = &args.bindings {
        resolved.bindings = Some(bindings.clone());
    }
    if let Some(ui) = &args.ui {
        resolved.ui = ui.clone();
    }
    if let Some(hub) = &args.hub {
        resolved.hub = Some(hub.clone());
    }
    if let Some(tls_ca) = &args.tls_ca {
        resolved.tls_ca = Some(tls_ca.clone());
    }
    if resolved.ui.is_empty() {
        resolved.ui = "127.0.0.1:8081".to_string();
    }
    if resolved.db.is_none() {
        resolved.db = default_node_dir().map(|dir| dir.join("node.db"));
    }
    if resolved.bindings.is_none() {
        resolved.bindings = default_node_dir().map(|dir| dir.join("bindings.toml"));
    }
    if resolved.db.is_none() || resolved.bindings.is_none() {
        return Err(
            "HOME is not set and no launchd job provides --db/--bindings; pass them explicitly"
                .to_string(),
        );
    }
    Ok(resolved)
}

/// Probes one health endpoint. Any HTTP answer counts as serving,
/// 401 is the token gate doing its job, not a failure.
async fn probe(url: &str, tls_ca: Option<&Path>, timeout_secs: u64) -> Probe {
    let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(timeout_secs));
    if let Some(ca) = tls_ca {
        let Ok(pem) = std::fs::read(ca) else {
            return Probe::Unreachable(format!("cannot read --tls-ca {}", ca.display()));
        };
        let Ok(cert) = reqwest::Certificate::from_pem(&pem) else {
            return Probe::Unreachable(format!("cannot parse --tls-ca {}", ca.display()));
        };
        builder = builder.add_root_certificate(cert);
    }
    let Ok(client) = builder.build() else {
        return Probe::Unreachable("cannot build the probe client".to_string());
    };
    match client.get(url).send().await {
        Ok(response) => Probe::Answering(response.status().as_u16()),
        // Chain the underlying causes: reqwest's own Display hides the
        // reason (TLS trust, DNS, refusal), and an agent quoting this
        // report needs the real one to act on.
        Err(error) => {
            let mut chain = error.to_string();
            let mut source = error.source();
            while let Some(cause) = source {
                chain.push_str(": ");
                chain.push_str(&cause.to_string());
                source = cause.source();
            }
            Probe::Unreachable(chain)
        }
    }
}

/// One rendered line pair of a surface's state.
fn surface_line(name: &str, address: &str, state: &Probe) -> String {
    match state {
        Probe::Answering(status) => format!("{name}: {address}; answers {status} (serving)"),
        Probe::Unreachable(error) => format!("{name}: {address}; unreachable ({error})"),
    }
}

/// The bindings summary: the enrolled peers, one per line, or the
/// absent-file truth. A missing bindings file is normal (no peers
/// enrolled on this machine) and must not read as an error.
fn bindings_block(path: &Path, bindings: Option<&crate::bindings::BindingsFile>) -> String {
    let mut lines = vec![format!("bindings: {}", path.display())];
    match bindings {
        Some(file) if !file.binding.is_empty() => {
            lines.push(format!("enrolled here ({}):", file.binding.len()));
            for binding in &file.binding {
                lines.push(format!(
                    "  {} ({}) → {}",
                    binding.peer_id,
                    binding.harness,
                    binding.cwd.display()
                ));
            }
        }
        Some(_) => lines.push("enrolled here: none".to_string()),
        None => lines.push("enrolled here: no bindings file (none read)".to_string()),
    }
    lines.join("\n")
}

/// The exact connect command for a harness session started outside
/// wrkspc's control, with the database path this machine's node uses.
/// The database path is shell-quoted only when it needs it, so the
/// common flat path prints unchanged.
fn connect_line(resolved: &Resolved, bindings: Option<&crate::bindings::BindingsFile>) -> String {
    let db = resolved
        .db
        .as_deref()
        .map(|path| shell_quote(&path.display().to_string()))
        .unwrap_or_else(|| "<node db>".to_string());
    let hub_flag = if resolved.hub.is_some() {
        " --hub-connected"
    } else {
        ""
    };
    let taken = bindings
        .map(|file| {
            file.binding
                .iter()
                .map(|binding| binding.peer_id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .filter(|ids| !ids.is_empty());
    let fresh = match taken {
        Some(ids) => format!(" (use a fresh peer id, not one of: {ids})"),
        None => String::new(),
    };
    format!("wrkspc mcp-bridge --db {db} --peer <fresh peer id>{hub_flag}{fresh}")
}

/// Quotes `value` for POSIX shell use when it contains characters a
/// shell would split or expand; otherwise returns it unchanged.
fn shell_quote(value: &str) -> String {
    let safe = value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/' | ':' | '@' | '='));
    if safe {
        value.to_string()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

/// Runs the report: resolves the configuration, probes, reads the
/// bindings, and prints everything an unenrolled session needs to
/// quote back to the operator. Always exits 0: this is a diagnostic,
/// not a health gate, a stopped node is a reportable state, not a
/// failure.
///
/// `args` is the parsed `status` command line.
///
/// # Errors
///
/// Returns an error only when the configuration cannot be resolved
/// (no HOME and no explicit flags).
pub async fn run_status(args: StatusArgs) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve(&args)?;
    let timeout = args.timeout_secs;

    let node_state = probe(&format!("http://{}/api/health", resolved.ui), None, timeout).await;
    let hub_line = match &resolved.hub {
        Some(hub) => surface_line(
            "hub",
            hub,
            &probe(
                &format!("{hub}/api/health"),
                resolved.tls_ca.as_deref(),
                timeout,
            )
            .await,
        ),
        None => "hub: not configured; pass --hub (and --tls-ca for https) to probe it".to_string(),
    };

    // A missing bindings file is a reportable state (nothing enrolled
    // here), not an error. A file that exists but cannot be parsed is
    // a loud failure: the node would refuse it too, and a diagnostic
    // must not paper over a broken configuration.
    let bindings = resolved
        .bindings
        .as_deref()
        .filter(|path| path.exists())
        .map(|path| crate::bindings::BindingsFile::load(path))
        .transpose()?;
    let bindings_file = resolved
        .bindings
        .clone()
        .unwrap_or_else(|| PathBuf::from("(no bindings path resolved)"));

    println!(
        "{}",
        surface_line("node", &format!("http://{}", resolved.ui), &node_state)
    );
    if let Some(db) = &resolved.db {
        println!("node db: {}", db.display());
    }
    println!("{}", bindings_block(&bindings_file, bindings.as_ref()));
    println!("{hub_line}");
    println!("connect an outside harness session:");
    println!("  {}", connect_line(&resolved, bindings.as_ref()));
    println!("harness skill state: `wrkspc skill status` (installed copies vs the shipped skill)");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_from_argv_reads_known_pairs_and_last_wins() {
        let argv: Vec<String> = [
            "/usr/local/bin/wrkspc",
            "node",
            "run",
            "--db",
            "/data/one.db",
            "--db",
            "/data/two.db",
            "--bindings",
            "/data/bindings.toml",
            "--ui",
            "127.0.0.1:8083",
            "--hub",
            "https://hub.example:8443",
            "--tls-ca",
            "/ca/server-ca.pem",
            "--host-id",
            "ignored.example",
        ]
        .iter()
        .map(|value| value.to_string())
        .collect();
        let resolved = flags_from_argv(&argv);
        assert_eq!(resolved.db.as_deref(), Some(Path::new("/data/two.db")));
        assert_eq!(
            resolved.bindings.as_deref(),
            Some(Path::new("/data/bindings.toml"))
        );
        assert_eq!(resolved.ui, "127.0.0.1:8083");
        assert_eq!(resolved.hub.as_deref(), Some("https://hub.example:8443"));
        assert_eq!(
            resolved.tls_ca.as_deref(),
            Some(Path::new("/ca/server-ca.pem"))
        );
    }

    #[test]
    fn flags_from_argv_reads_the_equals_form() {
        let argv: Vec<String> = [
            "wrkspc",
            "node",
            "run",
            "--db=/data/one.db",
            "--bindings=/data/bindings.toml",
            "--ui=127.0.0.1:8083",
            "--hub=https://hub.example:8443",
        ]
        .iter()
        .map(|value| value.to_string())
        .collect();
        let resolved = flags_from_argv(&argv);
        assert_eq!(resolved.db.as_deref(), Some(Path::new("/data/one.db")));
        assert_eq!(
            resolved.bindings.as_deref(),
            Some(Path::new("/data/bindings.toml"))
        );
        assert_eq!(resolved.ui, "127.0.0.1:8083");
        assert_eq!(resolved.hub.as_deref(), Some("https://hub.example:8443"));
    }

    #[test]
    fn shell_quote_quotes_only_unsafe_paths() {
        assert_eq!(shell_quote("/data/node.db"), "/data/node.db");
        assert_eq!(
            shell_quote("/data/my node/node.db"),
            "'/data/my node/node.db'"
        );
        assert_eq!(
            shell_quote("/data/it's/node.db"),
            "'/data/it'\\''s/node.db'"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn plist_program_arguments_extracts_strings_and_fails_closed() {
        let plist = r#"<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>io.example.node</string>
    <key>ProgramArguments</key>
    <array>
        <string>/home/me/.local/bin/wrkspc</string>
        <string>node</string>
        <string>run</string>
        <string>--db</string>
        <string>/home/me/.local/share/wrkspc/node/node.db</string>
        <string>--hub</string>
        <string>https://hub.example:8443</string>
    </array>
</dict>
</plist>"#;
        let argv = plist_program_arguments(plist).expect("extract argv");
        assert_eq!(argv.len(), 7);
        assert_eq!(argv[0], "/home/me/.local/bin/wrkspc");
        assert_eq!(argv[5], "--hub");
        assert_eq!(argv[6], "https://hub.example:8443");

        // No ProgramArguments key, no values, or a truncated array:
        // every shape that cannot be read safely is None.
        assert!(
            plist_program_arguments("<dict><key>Label</key><string>x</string></dict>").is_none()
        );
        assert!(plist_program_arguments(r#"<key>ProgramArguments</key><array></array>"#).is_none());
        assert!(
            plist_program_arguments(r#"<key>ProgramArguments</key><array><string>wrkspc</string>"#)
                .is_none()
        );
    }

    #[test]
    fn surface_line_distinguishes_serving_from_unreachable() {
        assert_eq!(
            surface_line("node", "http://127.0.0.1:8083", &Probe::Answering(401)),
            "node: http://127.0.0.1:8083; answers 401 (serving)"
        );
        assert_eq!(
            surface_line(
                "hub",
                "https://hub.example:8443",
                &Probe::Unreachable("tls".into())
            ),
            "hub: https://hub.example:8443; unreachable (tls)"
        );
    }

    #[test]
    fn bindings_block_reports_enrolled_and_absent_states() {
        let file = crate::bindings::BindingsFile {
            binding: vec![crate::bindings::BindingConfig {
                peer_id: "codex".into(),
                harness: "codex".into(),
                cwd: PathBuf::from("/work"),
                command: "codex-acp".into(),
                model: None,
                permission_mode: None,
                mcp_http: false,
            }],
        };
        let block = bindings_block(Path::new("/b.toml"), Some(&file));
        assert!(block.contains("enrolled here (1):"));
        assert!(block.contains("codex (codex) → /work"));

        let empty = crate::bindings::BindingsFile { binding: vec![] };
        assert!(bindings_block(Path::new("/b.toml"), Some(&empty)).contains("enrolled here: none"));
        assert!(bindings_block(Path::new("/b.toml"), None).contains("no bindings file"));
    }

    #[test]
    fn connect_line_names_the_db_the_fresh_id_rule_and_the_hub_flag() {
        let with_hub = Resolved {
            db: Some(PathBuf::from("/data/node.db")),
            hub: Some("https://hub.example:8443".into()),
            ..Resolved::default()
        };
        let file = crate::bindings::BindingsFile {
            binding: vec![crate::bindings::BindingConfig {
                peer_id: "codex".into(),
                harness: "codex".into(),
                cwd: PathBuf::from("/work"),
                command: "codex-acp".into(),
                model: None,
                permission_mode: None,
                mcp_http: false,
            }],
        };
        let line = connect_line(&with_hub, Some(&file));
        assert!(line.contains("--db /data/node.db"));
        assert!(line.contains("--hub-connected"));
        assert!(line.contains("not one of: codex"));

        let standalone = Resolved::default();
        let line = connect_line(&standalone, None);
        assert!(line.contains("--db <node db>"));
        assert!(!line.contains("--hub-connected"));
        assert!(!line.contains("not one of"));
    }
}
