//! The status subcommand's end-to-end contract: read-only, truthful
//! when everything is down, and carrying the exact connect command.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use assert_cmd::Command;

/// Against a machine with no wrkspc surfaces, `status` must still
/// exit 0 and report the down state, the explicit paths it was given,
/// and the connect command built from them — it is a diagnostic, not
/// a health gate.
#[test]
fn status_reports_down_state_without_failing() {
    let output = Command::cargo_bin("wrkspc")
        .unwrap()
        .args([
            "status",
            "--db",
            "/nonexistent/wrkspc-test/node.db",
            "--bindings",
            "/nonexistent/wrkspc-test/bindings.toml",
            "--ui",
            "127.0.0.1:1",
            "--timeout-secs",
            "1",
        ])
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "status must exit 0; stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("node: http://127.0.0.1:1"),
        "must name the probed address: {stdout}"
    );
    assert!(
        stdout.contains("unreachable"),
        "must say the surface is down: {stdout}"
    );
    assert!(
        stdout.contains("node db: /nonexistent/wrkspc-test/node.db"),
        "must echo the resolved database: {stdout}"
    );
    assert!(
        stdout.contains("mcp-bridge --db /nonexistent/wrkspc-test/node.db --peer <fresh peer id>"),
        "must print the connect command with the resolved database: {stdout}"
    );
    assert!(
        stdout.contains("no bindings file"),
        "a missing bindings file is a reportable state, not an error: {stdout}"
    );
}
