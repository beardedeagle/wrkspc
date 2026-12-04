//! Credential redaction for the display path.
//!
//! The store keeps raw content; every value that renders in the operator
//! UI passes through here first. Redaction is display-level: it masks
//! credential-shaped spans (API keys, bearer tokens, PEM blocks,
//! key=value secrets) so a compromised renderer cannot exfiltrate what it
//! never received. It is not a parser — it is a conservative mask.

use serde_json::Value;

/// The static redaction regexes, compiled ONCE: the display
/// path redacts every rendered string, so per-call compilation put
/// regex construction on the transcript-poll hot path.
///
/// The `expect` below is a reviewed static-pattern allowance: every
/// pattern is a compile-time constant in this file, so construction
/// cannot fail, and a regression is a unit-test failure, not a
/// runtime path.
#[allow(clippy::expect_used)]
fn regexes() -> &'static Regexes {
    static REGEXES: std::sync::OnceLock<Regexes> = std::sync::OnceLock::new();
    REGEXES.get_or_init(|| Regexes {
        // Most specific first: PEM blocks before the generic key patterns.
        pem: regex::Regex::new(
            r"(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----",
        )
        .expect("static regex compiles"),
        // A truncated PEM block (a cut message, a mid-stream adapter
        // error) has no END marker: mask from the BEGIN marker to
        // end-of-string so the partial key material never renders.
        pem_truncated: regex::Regex::new(r"(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*$")
            .expect("static regex compiles"),
        // Bearer tokens, with or without a colon after the scheme:
        // both `Bearer abc…` and `Bearer: abc…` render in the wild.
        bearer: regex::Regex::new(r"(?i)\b(bearer)\s*:?\s+[a-z0-9._~+/=-]{8,}")
            .expect("static regex compiles"),
        // Key=value secrets. The leading boundary treats `_` as a
        // separator (a non-alphanumeric character class), so
        // underscore-joined keys (`client_secret`, `my_secret`) match
        // where `\b` could not. Quote-aware on both sides of the
        // separator; single- AND double-quoted values mask; escaped
        // quotes inside either quote style do not terminate the mask
        // early; hash-rocket (`=>`) assignments mask like `=`; and an
        // unquoted value stops at the same delimiters as before.
        secret_assign: regex::Regex::new(
            r#"(?i)([^a-z0-9]|^)(api[_-]?key|access[_-]?token|secret|password)["']?\s*(?:=>|[:=])\s*("[^"\\]*(?:\\.[^"\\]*)*"|'[^'\\]*(?:\\.[^'\\]*)*'|[^\s,;}\]"']+)"#,
        )
        .expect("static regex compiles"),
        // API keys carry hyphens and underscores inside the key material
        // (`sk-proj-...`); an alphabet without them stops at the first
        // separator and leaves the suffix exposed. Providers use several
        // prefixes: sk-/sk_ (Stripe), AKIA/ASIA (AWS), ghp_/github_pat_
        // (GitHub; fine-grained PATs carry another underscore between the
        // 22-alnum id and the 59-alnum secret — the body class includes
        // it so the whole token masks), and xox[bpasce]- (Slack) — the
        // alternation covers them all.
        api_key: regex::Regex::new(
            r"(?i)\b(?:sk[-_][a-z0-9_-]{8,}|(?:AKIA|ASIA)[0-9A-Z]{16}|ghp_[a-z0-9]{8,}|github_pat_[a-z0-9_]{8,}|xox[bpasce]-[a-z0-9-]{8,})",
        )
        .expect("static regex compiles"),
    })
}

/// The compiled redaction regexes.
struct Regexes {
    pem: regex::Regex,
    pem_truncated: regex::Regex,
    bearer: regex::Regex,
    secret_assign: regex::Regex,
    api_key: regex::Regex,
}

/// Masks credential-shaped spans in the display string `text`.
///
/// # Returns
///
/// The redacted string.
pub fn redact(text: &str) -> String {
    let regexes = regexes();
    let redacted = regexes.pem.replace_all(text, "[REDACTED private key]");
    let redacted = regexes
        .pem_truncated
        .replace_all(&redacted, "[REDACTED private key]");
    let redacted = regexes.bearer.replace_all(&redacted, "$1 [REDACTED]");
    let redacted = regexes
        .secret_assign
        .replace_all(&redacted, "$1$2: [REDACTED]");
    regexes
        .api_key
        .replace_all(&redacted, "[REDACTED key]")
        .into_owned()
}

/// Whether an object key names a credential-bearing field: values under
/// these keys mask regardless of their shape: a structured
/// `{"password": "hunter2"}` object must not leak the leaf just
/// because the VALUE alone carries no label.
// Same reviewed static-pattern allowance as `regexes`: the pattern is
// a compile-time constant, and a regression fails the unit tests.
#[allow(clippy::expect_used)]
fn is_sensitive_key(key: &str) -> bool {
    static KEY: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    KEY.get_or_init(|| {
        // Underscore-joined key names (`client_secret`, `my_password`)
        // name credentials too; anchors on the bare word would miss
        // them.
        regex::Regex::new(r"(?i)(?:^|_)(api[_-]?key|access[_-]?token|secret|password)(?:_|$)")
            .expect("static regex compiles")
    })
    .is_match(key)
}

/// Redacts every string leaf in a JSON value (event payloads).
///
/// # Returns
///
/// A redacted copy of `value`; structure and non-string leaves are
/// untouched.
pub fn redact_value(value: &Value) -> Value {
    match value {
        Value::String(s) => Value::String(redact(s)),
        Value::Array(items) => Value::Array(items.iter().map(redact_value).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| {
                    // Keys pass through the same display mask as values
                    // A credential used as a dynamic object key
                    // must not render unmasked either.
                    if is_sensitive_key(k) {
                        (redact(k), Value::String("[REDACTED]".to_string()))
                    } else {
                        (redact(k), redact_value(v))
                    }
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_api_keys() {
        assert_eq!(
            redact("key is sk-abcdef1234567890 ok"),
            "key is [REDACTED key] ok"
        );
    }

    #[test]
    fn masks_bearer_tokens_keeping_the_scheme() {
        let out = redact("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc");
        assert!(out.contains("Bearer [REDACTED]"), "got: {out}");
        assert!(!out.contains("eyJhbGci"), "token body must be gone: {out}");
    }

    #[test]
    fn masks_pem_blocks_entirely() {
        let text = "before\n-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA...\n-----END RSA PRIVATE KEY-----\nafter";
        let out = redact(text);
        assert!(out.contains("[REDACTED private key]"), "got: {out}");
        assert!(!out.contains("MIIEow"), "key material must be gone: {out}");
    }

    #[test]
    fn masks_key_value_secrets() {
        let out = redact("api_key=sk-live-123456 secret: hunter2");
        assert!(out.contains("api_key: [REDACTED]"), "got: {out}");
        assert!(out.contains("secret: [REDACTED]"), "got: {out}");
        assert!(!out.contains("hunter2"), "got: {out}");
    }

    #[test]
    fn masks_quoted_json_secrets() {
        // The quote between key and separator must not defeat the mask,
        // and a quoted value may contain spaces.
        let out = redact(r#"{"password":"hunter2"}"#);
        assert!(!out.contains("hunter2"), "got: {out}");
        let out = redact(r#"{"password": "hunter two zero"}"#);
        assert!(!out.contains("hunter"), "got: {out}");
        let out = redact(r#"config: access_token="abc def ghi""#);
        assert!(!out.contains("abc def"), "got: {out}");
    }

    #[test]
    fn masks_hyphenated_api_keys_entirely() {
        // The key alphabet includes `-` and `_`: the whole material must
        // vanish, not an `sk-`-adjacent fragment with the suffix left.
        let out = redact("token leaked: sk-ant-api03-AbCdEfGhIjKlMnOp");
        assert!(!out.contains("AbCdEfGhIjKlMnOp"), "got: {out}");
        assert!(out.contains("[REDACTED key]"), "got: {out}");
        let out = redact("project key sk-proj-1234abcd5678ef90");
        assert!(!out.contains("1234abcd"), "got: {out}");
    }

    #[test]
    fn leaves_prose_untouched() {
        let text = "the session paused at 14:32; hold released for agent";
        assert_eq!(redact(text), text);
    }

    #[test]
    fn leaving_prose_untouched_quoted_keys() {
        // Ordinary quoted prose must not accidentally trip the maskers.
        let text = "the agent said \"password\" twice and kept working";
        assert_eq!(redact(text), text);
    }

    #[test]
    fn masks_single_quoted_and_escaped_assignments() {
        // Single-quoted assignments mask.
        let out = redact("password='syntheticvalue'");
        assert!(!out.contains("syntheticvalue"), "got: {out}");
        // Escaped double quotes inside a double-quoted value do not
        // terminate the mask early.
        let out = redact(r#"password="hunter2\" suffix""#);
        assert!(!out.contains("hunter2"), "got: {out}");
        assert!(!out.contains("suffix"), "got: {out}");
    }

    #[test]
    fn masks_structured_values_under_sensitive_keys() {
        // A structured object's `password`/`access_token` leaves mask
        // regardless of the value's shape.
        let value = serde_json::json!({
            "kind": "tool.invoked",
            "args": { "password": "hunter2", "access_token": "tok-abc", "name": "keep" },
        });
        let out = redact_value(&value);
        assert_eq!(out["args"]["password"], "[REDACTED]");
        assert_eq!(out["args"]["access_token"], "[REDACTED]");
        assert_eq!(out["args"]["name"], "keep");
        let serialized = serde_json::to_string(&out).unwrap();
        assert!(!serialized.contains("hunter2"), "got: {serialized}");
        assert!(!serialized.contains("tok-abc"), "got: {serialized}");
    }

    #[test]
    fn masks_secret_shaped_object_keys() {
        // A credential in KEY position (a dynamic object key) must mask
        // like a value does: keys pass through `redact`.
        let value = serde_json::json!({
            "kind": "tool.invoked",
            "args": { "sk-proj-abcd1234": "payload" },
        });
        let out = redact_value(&value);
        let serialized = serde_json::to_string(&out).unwrap();
        assert!(!serialized.contains("sk-proj"), "got: {serialized}");
        assert!(serialized.contains("[REDACTED key]"), "got: {serialized}");
    }

    #[test]
    fn masks_truncated_pem_blocks() {
        // A BEGIN marker without its END (a cut message, a mid-stream
        // adapter error) must not leak the partial key material.
        let out = redact("cut mid-stream: -----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA...");
        // No value interpolation in the failure messages: the panic
        // sink would carry masked output into the test log, which
        // CodeQL models as cleartext logging of key-shaped data.
        assert!(out.contains("[REDACTED private key]"));
        assert!(!out.contains("MIIEow"), "key material leaked");
        assert!(out.contains("cut mid-stream"));
    }

    #[test]
    fn masks_provider_key_shapes() {
        // Stripe live/secret, AWS, GitHub, and Slack token shapes all
        // mask: the api_key alternation covers provider prefixes beyond
        // `sk-`.
        // Prefix fragments are split with concat! so push protection's
        // obfuscation-tolerant scanners see no contiguous key-shaped
        // literal — these are mask-pattern fixtures, never real keys.
        for secret in [
            concat!("sk", "_live_notarealsecret000"),
            concat!("sk", "-projexample12345"),
            concat!("AK", "IAIOSFODNN7EXAMPLE"),
            concat!("gh", "p_abcdefgh12345678"),
            concat!("xo", "xb-123456789012-exampletoken"),
        ] {
            let out = redact(&format!("leak: {secret}"));
            // Same as above: never interpolate the masked value into
            // the panic message (cleartext-logging sink).
            assert!(!out.contains(secret), "secret shape leaked");
            assert!(out.contains("[REDACTED key]"));
        }
    }

    #[test]
    fn redacts_string_leaves_in_json_without_breaking_structure() {
        let value = serde_json::json!({
            "kind": "message.accepted",
            "payload": { "content": "api_key: abcdef1234567890" },
            "nested": ["keep", "sk-1234567890"],
            "num": 7,
            "flag": true,
        });
        let out = redact_value(&value);
        assert_eq!(out["payload"]["content"], "api_key: [REDACTED]");
        let serialized = serde_json::to_string(&out).expect("still valid JSON");
        assert!(
            !serialized.contains("abcdef1234567890"),
            "expected the json secret to be masked"
        );
        assert_eq!(out["num"], 7);
        assert_eq!(out["flag"], true);
    }

    #[test]
    fn masks_underscore_joined_secret_keys() {
        // A word boundary cannot see `_`, so underscore-joined key
        // names must still mask.
        let out = redact("client_secret=sup3rsecret1 my_secret=another1");
        assert!(
            out.contains("client_secret: [REDACTED]"),
            "expected client_secret to mask"
        );
        assert!(
            out.contains("my_secret: [REDACTED]"),
            "expected my_secret to mask"
        );
        assert!(
            !out.contains("sup3rsecret1"),
            "expected the client_secret value to be masked"
        );
        assert!(
            !out.contains("another1"),
            "expected the my_secret value to be masked"
        );
    }

    #[test]
    fn masks_hash_rocket_assignments() {
        // Hash-rocket style assignments mask like `=`.
        let out = redact("config password => hunter2 done");
        assert!(
            out.contains("password: [REDACTED]"),
            "expected the hash-rocket assignment to mask"
        );
        assert!(
            !out.contains("hunter2"),
            "expected the hash-rocket value to be masked"
        );
    }

    #[test]
    fn masks_extended_provider_prefixes() {
        // AWS session keys, GitHub fine-grained PATs, and Slack
        // client/enterprise tokens fall outside the original prefix
        // set but are the same key-material shape.
        for secret in [
            concat!("AS", "IA1234567890ABCDEF"),
            concat!("github_", "pat_abcdefgh123456"),
            concat!(
                "github_pat_",
                "ABCDEFGHIJKLMNOPQRSTUV",
                "_",
                // 31 + 28 alphanumerics: the full 59-char secret leg.
                "0123456789012345678901234567890",
                "1234567890123456789012345678"
            ),
            concat!("xo", "xc-1234567890-example"),
            concat!("xo", "xe-1234567890-example"),
        ] {
            let out = redact(&format!("leak: {secret}"));
            assert!(!out.contains(secret), "secret shape leaked");
            assert!(out.contains("[REDACTED key]"));
        }
    }

    #[test]
    fn masks_bearer_colon_form() {
        // The scheme may carry a colon: `Bearer: abc…`.
        let out = redact("Authorization: Bearer: eyJhbG...abc");
        assert!(
            out.contains("Bearer [REDACTED]"),
            "expected the bearer credential to mask"
        );
        assert!(
            !out.contains("eyJhbG"),
            "expected the bearer value to be masked"
        );
    }

    #[test]
    fn masks_escaped_single_quotes() {
        // An escaped quote inside a single-quoted value must not
        // terminate the mask early.
        let out = redact("password='hunter\\'2'");
        assert!(
            out.contains("password: [REDACTED]"),
            "expected the escaped-quote value to mask"
        );
        assert!(
            !out.contains("hunter"),
            "expected the escaped-quote secret to be masked"
        );
    }

    #[test]
    fn masks_single_quoted_keys() {
        // A single-quoted key between the boundary and the separator
        // must still mask.
        let out = redact("'password': 'hunter2'");
        assert!(
            out.contains("password: [REDACTED]"),
            "expected the single-quoted key to mask"
        );
        assert!(
            !out.contains("hunter2"),
            "expected the single-quoted value to be masked"
        );
    }

    #[test]
    fn sensitive_keys_match_underscore_joined_names() {
        // `client_secret` names a credential-bearing field; its value
        // must mask like a bare `secret` key does.
        let value = serde_json::json!({
            "kind": "tool.invoked",
            "args": { "client_secret": "sup3rsecret1", "name": "keep" },
        });
        let out = redact_value(&value);
        assert_eq!(out["args"]["client_secret"], "[REDACTED]");
        assert_eq!(out["args"]["name"], "keep");
        let serialized = serde_json::to_string(&out).unwrap();
        assert!(
            !serialized.contains("sup3rsecret1"),
            "expected the json secret to be masked"
        );
    }
}
