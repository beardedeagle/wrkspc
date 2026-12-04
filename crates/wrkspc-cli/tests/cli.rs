//! Smoke tests for the wrkspc binary: the subcommand surface parses and
//! help text renders. Component behavior is covered by the crate-level
//! integration tests; these prove the CLI shell is intact.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use assert_cmd::Command;

/// The binary renders --version and --help without a config, database, or network.
#[test]
fn version_and_help_render() {
    let version = Command::cargo_bin("wrkspc")
        .unwrap()
        .arg("--version")
        .output()
        .unwrap();
    assert!(version.status.success());
    let stdout = String::from_utf8_lossy(&version.stdout);
    assert!(stdout.contains("wrkspc"), "got: {stdout}");

    let help = Command::cargo_bin("wrkspc")
        .unwrap()
        .arg("--help")
        .output()
        .unwrap();
    assert!(help.status.success());
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("mcp-bridge"), "got: {stdout}");
    assert!(stdout.contains("node"), "got: {stdout}");

    let node_help = Command::cargo_bin("wrkspc")
        .unwrap()
        .args(["node", "run", "--help"])
        .output()
        .unwrap();
    assert!(node_help.status.success());
    let stdout = String::from_utf8_lossy(&node_help.stdout);
    assert!(stdout.contains("--db"), "got: {stdout}");
    assert!(stdout.contains("--bindings"), "got: {stdout}");
    assert!(stdout.contains("--ui"), "got: {stdout}");
    assert!(stdout.contains("--a2a"), "got: {stdout}");

    let hub_help = Command::cargo_bin("wrkspc")
        .unwrap()
        .args(["hub", "run", "--help"])
        .output()
        .unwrap();
    assert!(hub_help.status.success());
    let stdout = String::from_utf8_lossy(&hub_help.stdout);
    assert!(stdout.contains("--tls-ca"), "got: {stdout}");
    assert!(stdout.contains("--revoke-list"), "got: {stdout}");
    assert!(stdout.contains("--a2a-addr-file"), "got: {stdout}");
}

/// CU-12: `--all` and `--harness` conflict at parse time — the
/// previous silent precedence (explicit list wins, --all ignored) is
/// now a loud refusal.
#[test]
fn all_and_harness_conflict_at_parse_time() {
    use clap::Parser;
    let error = wrkspc_cli::Cli::try_parse_from([
        "wrkspc",
        "skill",
        "install",
        "--all",
        "--harness",
        "codex",
    ])
    .unwrap_err();
    assert!(
        error.to_string().contains("cannot be used with"),
        "the conflict must be reported: {error}"
    );
}

// The negative path the smoke test above cannot reach: an unknown
// flag must exit nonzero and put the usage on stderr — the CLI shell
// rejects bad input instead of ignoring it.
#[test]
fn unknown_flag_exits_nonzero_with_usage_on_stderr() {
    let output = Command::cargo_bin("wrkspc")
        .unwrap()
        .args(["node", "run", "--no-such-flag"])
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "an unknown flag must exit nonzero"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("--no-such-flag") && stderr.contains("Usage:"),
        "stderr must carry the offending flag and the usage: {stderr}"
    );
}

/// A blank `--host-id` would be assigned to the bindings by the
/// team-mode cutover and stick there (the cutover never re-runs once
/// the local marker host is gone) — parse time rejects it.
#[test]
fn blank_host_id_is_rejected_at_parse_time() {
    use clap::Parser;
    for value in ["", "   "] {
        let error = wrkspc_cli::Cli::try_parse_from([
            "wrkspc",
            "node",
            "run",
            "--hub",
            "https://hub.example:8443",
            "--host-id",
            value,
            "--bindings",
            "/tmp/wrkspc-test/bindings.toml",
            "--db",
            "/tmp/wrkspc-test/node.db",
        ])
        .unwrap_err();
        assert!(
            error.to_string().contains("host id must not be empty"),
            "the blank host id must be refused: {error}"
        );
    }
}

/// The process terminator prints errors through Display, not Debug: a
/// failing command must exit 1 with a bare `Error: ` line on stderr —
/// Debug rendering would quote the message into `Error: "…"` and
/// escape any embedded newlines. Regression pin for the escaped-`\n`
/// ui-token output.
#[test]
fn failures_print_display_not_debug() {
    let output = Command::cargo_bin("wrkspc")
        .unwrap()
        .args(["ui-token", "--db", "/nonexistent/wrkspc-test/no-token.db"])
        .output()
        .unwrap();
    assert!(!output.status.success(), "a missing store must fail");
    assert_eq!(
        output.status.code(),
        Some(1),
        "the terminator exits 1, got {:?}",
        output.status.code()
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("Error: "),
        "stderr must carry the Display rendering, got: {stderr:?}"
    );
    assert!(
        !stderr.contains("Error: \""),
        "the message must not be Debug-quoted, got: {stderr:?}"
    );
    assert!(output.stdout.is_empty(), "errors never write to stdout");
}
