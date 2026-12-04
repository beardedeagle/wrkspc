//! Integration tests for the harness-facing MCP server: tool behavior over
//! an in-process duplex transport (the same protocol path as stdio), store
//! integration, and the HTTP token gate.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rmcp::handler::client::ClientHandler;
use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig};
use rmcp::{ServiceExt, service::RoleClient, service::RunningService};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;
use wrkspc_core::Store;
use wrkspc_mcp::{HttpListener, HttpListenerConfig, McpServer};

/// Minimal MCP client handler for in-process tests.
#[derive(Debug, Clone, Default)]
struct TestClient;

impl ClientHandler for TestClient {
    fn get_info(&self) -> ClientConfig {
        ClientConfig::default()
    }
}

type TestClientService = RunningService<RoleClient, TestClient>;

/// Seeds a store with an operator and an agent in one conversation, and
/// builds an MCP server for the agent.
async fn seeded() -> (Store, String, String, String, McpServer) {
    let store = Store::open_in_memory("mcp-test").await.unwrap();
    let operator = format!("human-{}", Uuid::new_v4());
    let agent = format!("agent-{}", Uuid::new_v4());
    store
        .ensure_peer(&operator, "operator", "human")
        .await
        .unwrap();
    store.ensure_peer(&agent, "agent", "harness").await.unwrap();
    let conversation = store
        .create_conversation(&[&operator, &agent])
        .await
        .unwrap();
    let server = McpServer::new(store.clone(), agent.clone(), false);
    (store, operator, agent, conversation, server)
}

/// Connects a test client to the server over an in-process duplex transport.
async fn connect(server: McpServer) -> TestClientService {
    let (server_transport, client_transport) = tokio::io::duplex(8192);
    tokio::spawn(async move {
        let running = server
            .serve(server_transport)
            .await
            .expect("server must serve");
        running
            .waiting()
            .await
            .expect("server must run to completion");
    });
    TestClient
        .serve(client_transport)
        .await
        .expect("client must serve")
}

/// Extracts the first text content from a tool result.
fn text_of(result: &CallToolResult) -> String {
    result
        .content
        .first()
        .and_then(|content| match content {
            rmcp::model::ContentBlock::Text(text) => Some(text.text.clone()),
            _ => None,
        })
        .expect("expected text content")
}

async fn call(
    client: &TestClientService,
    name: &str,
    arguments: serde_json::Value,
) -> CallToolResult {
    call_result(client, name, arguments)
        .await
        .expect("tool call must complete")
}

/// Calls a tool and returns the raw result envelope. Tool-level
/// failures arrive as `Ok(CallToolResult { is_error: Some(true), .. })`
/// (the SDK's tool-failure contract. P06); a JSON-RPC protocol error is the only
/// `Err` this helper surfaces.
async fn call_result(
    client: &TestClientService,
    name: &str,
    arguments: serde_json::Value,
) -> Result<CallToolResult, String> {
    client
        .call_tool(
            CallToolRequestParams::new(name.to_string())
                .with_arguments(arguments.as_object().unwrap().clone()),
        )
        .await
        .map_err(|error| error.to_string())
}

/// Asserts a call returned the tool-level failure envelope and reads
/// its content text.
fn error_text(result: &CallToolResult, context: &str) -> String {
    assert_eq!(
        result.is_error,
        Some(true),
        "operational failure must be an is_error envelope, not a protocol error: {context}"
    );
    text_of(result)
}

/// MCP post-message accepts a message and replays the same key idempotently (same message id, no duplicate commit).
#[tokio::test]
async fn post_message_accepts_and_replays_idempotently() {
    let (_store, _operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    let args = || {
        serde_json::json!({
            "conversation_id": conversation,
            "idempotency_key": "key-1",
            "content": "hello from harness",
        })
    };

    let first = call(&client, "post-message", args()).await;
    assert_ne!(first.is_error, Some(true), "accept must not be an error");
    let accepted = text_of(&first);
    let message_id = accepted.strip_prefix("accepted ").expect("accepted prefix");

    // Same key + same content: replay with the same message id.
    let second = call(&client, "post-message", args()).await;
    assert_eq!(text_of(&second), format!("replay {message_id}"));

    // Same key + different content: rejected via the is_error envelope.
    let mut conflicting = args();
    conflicting["content"] = serde_json::json!("different content");
    let conflict = call_result(&client, "post-message", conflicting)
        .await
        .expect("the conflict must arrive as an is_error envelope");
    let conflict_text = error_text(&conflict, "idempotency conflict");
    assert!(
        conflict_text.contains("idempotency"),
        "the store's conflict message must surface: {conflict_text}"
    );
}

/// Blank content is refused before it can commit an empty turn.
#[tokio::test]
async fn post_message_refuses_blank_content() {
    let (_store, _operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    let result = call_result(
        &client,
        "post-message",
        serde_json::json!({
            "conversation_id": conversation,
            "idempotency_key": "key-blank",
            "content": "   ",
        }),
    )
    .await
    .expect("the refusal must arrive as an is_error envelope");
    let refusal = error_text(&result, "blank content refusal");
    assert!(
        refusal.contains("blank"),
        "the blank-content refusal must surface: {refusal}"
    );
}

/// With no explicit recipients, the post wakes nobody.
///
/// Fan-out by default turned four agents in one room into a broadcast storm:
/// every reply woke every peer, every peer replied, and nothing terminated.
/// A harness post names its recipients explicitly; unaddressed posts are
/// room-visible and dispatch nothing.
#[tokio::test]
async fn post_message_without_recipients_wakes_nobody() {
    let (store, _operator, agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    let result = call(
        &client,
        "post-message",
        serde_json::json!({
            "conversation_id": conversation,
            "idempotency_key": "key-unaddressed",
            "content": "into the room, addressed to nobody",
            "execution_requested": true,
        }),
    )
    .await;
    let text = text_of(&result);
    assert!(
        text.contains("no deliveries raised"),
        "the sender must be told that nothing was addressed: {text}"
    );
    let message_id = text
        .trim_start_matches("accepted ")
        .split(';')
        .next()
        .expect("message id")
        .trim()
        .to_string();

    assert!(
        store.claim_intent(&message_id, &agent).await.is_err(),
        "an unaddressed post must not raise an intent for the agent either"
    );
    assert!(
        store
            .message_recipients(&message_id)
            .await
            .expect("recipients")
            .is_empty(),
        "an unaddressed post must not fan out to any recipient"
    );
}

/// A post that names its recipient in prose reaches it, and the tool says so.
/// The reply is the only feedback a harness gets, so silence there meant a
/// message that looked delivered and woke nobody.
#[tokio::test]
async fn post_message_resolves_a_prose_mention_and_reports_it() {
    // Post as the operator: a peer that names itself wakes nobody, by design.
    let (store, operator, agent, conversation, _server) = seeded().await;
    let client = connect(McpServer::new(store.clone(), operator.clone(), false)).await;

    let result = call(
        &client,
        "post-message",
        serde_json::json!({
            "conversation_id": conversation,
            "idempotency_key": "key-mention",
            "content": format!("@{agent} take a look at this"),
            "execution_requested": true,
        }),
    )
    .await;

    let text = text_of(&result);
    assert!(
        text.contains(&format!("delivered to {agent}")),
        "the resolved recipient must be named in the reply: {text}"
    );
    assert!(
        text.contains("execution starts for"),
        "a harness recipient must be told execution starts: {text}"
    );
}

/// Posts and reads outside the caller's membership are rejected with a clean error result.
#[tokio::test]
async fn non_member_is_rejected() {
    let (store, _operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    // The caller peer (agent) is a member; a post referencing a
    // non-existent conversation must fail cleanly.
    let result = call_result(
        &client,
        "post-message",
        serde_json::json!({
            "conversation_id": "missing-conversation",
            "idempotency_key": "key-3",
            "content": "into the void",
        }),
    )
    .await
    .expect("the rejection must arrive as an is_error envelope");
    let error = error_text(&result, "non-member post");
    assert!(
        error.contains("not found") || error.contains("not a member"),
        "the rejection reason must surface: {error}"
    );
    let _ = store;
    let _ = conversation;
}

/// read-conversation enforces membership and resumes from the cursor (only new messages after the bound).
#[tokio::test]
async fn read_conversation_enforces_membership_and_cursor() {
    let (store, operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    // Two messages committed by the operator, then the agent reads them.
    for key in ["key-a", "key-b"] {
        store
            .accept_message(&conversation, &operator, key, "ping", false, &[])
            .await
            .unwrap();
    }

    let all = call(
        &client,
        "read-conversation",
        serde_json::json!({ "conversation_id": conversation }),
    )
    .await;
    let events: serde_json::Value = serde_json::from_str(&text_of(&all)).expect("valid json");
    let events = events.as_array().expect("array");
    assert_eq!(events.len(), 2, "both accepted events visible");

    // Cursor: after the first seq, only the second event returns.
    let first_seq = events[0]["seq"].as_i64().unwrap();
    let tail = call(
        &client,
        "read-conversation",
        serde_json::json!({
            "conversation_id": conversation,
            "after_seq": first_seq,
        }),
    )
    .await;
    let tail: serde_json::Value = serde_json::from_str(&text_of(&tail)).expect("valid json");
    assert_eq!(
        tail.as_array().unwrap().len(),
        1,
        "cursor skips seen events"
    );
}

/// report-work appends a committed feed event the conversation can observe.
#[tokio::test]
async fn report_work_appends_a_committed_event() {
    let (_store, _operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    let result = call(
        &client,
        "report-work",
        serde_json::json!({
            "conversation_id": conversation,
            "summary": "fixed the thing",
        }),
    )
    .await;
    assert!(text_of(&result).starts_with("reported at event "));

    let read = call(
        &client,
        "read-conversation",
        serde_json::json!({ "conversation_id": conversation }),
    )
    .await;
    let events: serde_json::Value = serde_json::from_str(&text_of(&read)).expect("valid json");
    let events = events.as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["kind"], "work.report");
    assert_eq!(events[0]["payload"]["summary"], "fixed the thing");
}

/// Reads a JSON-RPC packet from either supported HTTP response encoding.
fn http_packet(body: &str) -> serde_json::Value {
    if let Ok(packet) = serde_json::from_str(body) {
        return packet;
    }
    body.lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .find_map(|data| serde_json::from_str(data.trim()).ok())
        .expect("HTTP response contains a JSON-RPC packet")
}

/// Waits (bounded) until the HTTP listener accepts a TCP connection.
///
/// The listener socket is already bound before `serve_on` is spawned, so
/// a connect goes into the kernel backlog even while the accept loop is
/// still starting. A fixed sleep guesses at that interleave and flakes
/// under load; a bounded connect poll observes readiness directly.
async fn wait_until_reachable(addr: SocketAddr) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr).await {
            Ok(_stream) => return,
            Err(error) if tokio::time::Instant::now() >= deadline => {
                panic!("listener at {addr} never became reachable: {error}");
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
}

/// The HTTP listener gates access and serves an authenticated MCP session.
#[tokio::test]
async fn http_listener_enforces_token_gate() {
    let (store, _operator, _agent, conversation, server) = seeded().await;
    let tokens = HashSet::from(["good-token".to_string()]);
    let listener = HttpListener::new(
        server,
        HttpListenerConfig {
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            tokens,
        },
    );
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let serve_task = tokio::spawn(async move {
        listener
            .serve_on(tcp, async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Wait for the accept loop, not for a guessed wall-clock delay.
    wait_until_reachable(addr).await;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let base = format!("http://{addr}");

    // No token → 401 on the MCP route (GET and POST).
    let no_token = client.get(format!("{base}/mcp")).send().await.unwrap();
    assert_eq!(no_token.status(), reqwest::StatusCode::UNAUTHORIZED);
    let no_token_post = client.post(format!("{base}/mcp")).send().await.unwrap();
    assert_eq!(no_token_post.status(), reqwest::StatusCode::UNAUTHORIZED);

    // The gate body must tell a misconfigured client what it expects:
    // name the service and the credential, so a harness missing its
    // bearer token can self-diagnose instead of reading a bare
    // "unauthorized".
    let gate_body = client.get(format!("{base}/mcp")).send().await.unwrap();
    let gate_body = gate_body.text().await.unwrap();
    assert!(
        gate_body.contains("wrkspc MCP listener"),
        "gate body must name the service: {gate_body}"
    );
    assert!(
        gate_body.contains("bearer token"),
        "gate body must name the expected credential: {gate_body}"
    );

    // Wrong token → 401.
    let wrong_token = client
        .get(format!("{base}/mcp"))
        .bearer_auth("bad-token")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_token.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Valid token passes the gate. Assert the concrete transport answer,
    // not merely "not 401": a bare GET has no session to replay, so the
    // streamable-HTTP transport answers 406 NOT_ACCEPTABLE, that exact
    // status proves the request reached MCP and not some stray route.
    let good_token = client
        .get(format!("{base}/mcp"))
        .bearer_auth("good-token")
        .send()
        .await
        .unwrap();
    assert_eq!(good_token.status(), reqwest::StatusCode::NOT_ACCEPTABLE);

    // Auth-scheme is case-insensitive (RFC 9110 §11.1): a lowercase
    // `bearer` header must pass the gate exactly like `Bearer`.
    let lowercase_scheme = client
        .get(format!("{base}/mcp"))
        .header(reqwest::header::AUTHORIZATION, "bearer good-token")
        .send()
        .await
        .unwrap();
    assert_eq!(
        lowercase_scheme.status(),
        reqwest::StatusCode::NOT_ACCEPTABLE
    );

    // Exercise the transport, not only the gate: negotiate, acknowledge
    // initialization, then call a membership-scoped tool in the same session.
    let initialize = client
        .post(format!("{base}/mcp"))
        .bearer_auth("good-token")
        .header("Accept", "application/json, text/event-stream")
        .json(&serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26", "capabilities": {},
                "clientInfo": { "name": "wrkspc-http-test", "version": "0.0.0" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert!(initialize.status().is_success());
    let session_id = initialize.headers()["mcp-session-id"]
        .to_str()
        .unwrap()
        .to_string();
    let initialized = http_packet(&initialize.text().await.unwrap());
    let version = initialized["result"]["protocolVersion"].as_str().unwrap();
    let acknowledgement = client
        .post(format!("{base}/mcp"))
        .bearer_auth("good-token")
        .header("Accept", "application/json, text/event-stream")
        .header("mcp-session-id", &session_id)
        .header("mcp-protocol-version", version)
        .json(&serde_json::json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
        .send()
        .await
        .unwrap();
    assert!(acknowledgement.status().is_success());
    let response = client
        .post(format!("{base}/mcp"))
        .bearer_auth("good-token")
        .header("Accept", "application/json, text/event-stream")
        .header("mcp-session-id", &session_id)
        .header("mcp-protocol-version", version)
        .json(&serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "read-conversation", "arguments": { "conversation_id": conversation } }
        }))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let packet = http_packet(&response.text().await.unwrap());
    assert!(
        packet.get("error").is_none(),
        "tool call is not a protocol error"
    );
    assert_ne!(packet["result"]["isError"], true);
    let events: serde_json::Value =
        serde_json::from_str(packet["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(events, serde_json::json!([]));

    let _ = shutdown_tx.send(());
    serve_task
        .await
        .unwrap()
        .expect("listener must shut down cleanly");
    let _ = store;
}

/// list-peers serves the roster mirror the node's poll loop maintains.
#[tokio::test]
async fn list_peers_returns_the_mirrored_roster() {
    let (store, _operator, _agent, _conversation, server) = seeded().await;
    // Seed the roster the way the node's poll loop would mirror it.
    store
        .replace_roster(&[wrkspc_core::RosterEntry {
            peer_id: "codex".to_string(),
            name: "codex".to_string(),
            alias: None,
            class: "harness".to_string(),
            host_id: "node-test-1".to_string(),
            status: "enrolled".to_string(),
            state: "connected".to_string(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            enrolled_at: "2026-01-01T00:00:00Z".to_string(),
        }])
        .await
        .unwrap();
    let client = connect(server).await;

    let result = call(&client, "list-peers", serde_json::json!({})).await;
    assert_ne!(
        result.is_error,
        Some(true),
        "list-peers must not be an error"
    );
    let text = text_of(&result);
    let roster: Vec<serde_json::Value> = serde_json::from_str(&text).expect("roster json");
    assert_eq!(roster.len(), 1);
    assert_eq!(roster[0]["peer_id"], "codex");
    assert_eq!(roster[0]["state"], "connected");
}

/// P07: out-of-range read limits are rejected loudly instead of
/// becoming unbounded fetches (the store clamps defensively; the tool
/// teaches the harness the contract).
#[tokio::test]
async fn read_conversation_rejects_out_of_range_limits() {
    let (_store, _operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    for bad in [-1i64, 0, 501] {
        let result = call_result(
            &client,
            "read-conversation",
            serde_json::json!({
                "conversation_id": conversation,
                "after_seq": 0,
                "limit": bad,
            }),
        )
        .await
        .expect("the rejection must arrive as an is_error envelope");
        let text = error_text(&result, &format!("limit {bad}"));
        assert!(
            text.contains("limit must be between"),
            "the limit contract must surface: {text}"
        );
    }
}

/// A negative cursor is rejected loudly instead of silently meaning
/// "from the start": a harness computing a bad cursor must learn the
/// contract, not get a full replay it did not ask for.
#[tokio::test]
async fn read_conversation_rejects_negative_cursor() {
    let (_store, _operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;

    let result = call_result(
        &client,
        "read-conversation",
        serde_json::json!({
            "conversation_id": conversation,
            "after_seq": -1,
        }),
    )
    .await
    .expect("the rejection must arrive as an is_error envelope");
    let text = error_text(&result, "negative cursor");
    assert!(
        text.contains("after_seq must be"),
        "the cursor contract must surface: {text}"
    );
}

/// A hub-connected node mirrors posts without raising local execution
/// intents: the message is accepted, committed, and visible in the
/// conversation, but nothing is locally claimable, execution happens
/// only when the hub echoes a delivery this node claims.
#[tokio::test]
async fn hub_connected_post_mirrors_without_local_execution_intent() {
    let (store, operator, agent, conversation, _server) = seeded().await;
    let client = connect(McpServer::new(store.clone(), agent.clone(), true)).await;

    let result = call(
        &client,
        "post-message",
        serde_json::json!({
            "conversation_id": conversation,
            "idempotency_key": "key-hub",
            "content": "mirrored until the hub accepts",
            "execution_requested": true,
            "recipients": [operator],
        }),
    )
    .await;
    assert_ne!(
        result.is_error,
        Some(true),
        "a hub-connected post must be accepted (mirrored), not failed"
    );
    let text = text_of(&result);
    let message_id = text
        .trim_start_matches("accepted ")
        .split(';')
        .next()
        .expect("message id")
        .trim()
        .to_string();

    // The mirror is committed and visible through the normal read path.
    let read = call(
        &client,
        "read-conversation",
        serde_json::json!({ "conversation_id": conversation }),
    )
    .await;
    let events: serde_json::Value = serde_json::from_str(&text_of(&read)).expect("valid json");
    let events = events.as_array().expect("array");
    assert!(
        events
            .iter()
            .any(|event| event["payload"]["message_id"] == message_id),
        "the mirrored message must be visible via read-conversation: {events:?}"
    );

    // No local execution intent exists: claiming fails and nothing is due.
    assert!(
        store.claim_intent(&message_id, &operator).await.is_err(),
        "a mirrored post must not raise a claimable execution intent"
    );
    assert!(
        store.due_intents().await.expect("due intents").is_empty(),
        "a mirrored post must not raise any local execution intent"
    );
}

/// The per-room recipient ceiling surfaces as the MCP error envelope:
/// 33 recipients are refused with the limit AND the actual count named
/// (the harness learns the contract instead of guessing the bound).
#[tokio::test]
async fn post_message_rejects_recipient_lists_over_the_room_cap() {
    let (store, operator, agent, _conversation, server) = seeded().await;
    // The seeded room carries the default cap (128); a room capped at 32
    // proves the refusal names the room's own limit.
    let conversation = store
        .create_conversation_with_cap(&[&operator, &agent], 32)
        .await
        .unwrap();
    let client = connect(server).await;

    let recipients: Vec<String> = (1..=33).map(|i| format!("peer-{i}")).collect();
    let result = call_result(
        &client,
        "post-message",
        serde_json::json!({
            "conversation_id": conversation,
            "idempotency_key": "key-fanout",
            "content": "to everyone",
            "recipients": recipients,
        }),
    )
    .await
    .expect("the refusal must arrive as an is_error envelope");
    let text = error_text(&result, "recipient ceiling");
    assert!(
        text.contains("too many recipients"),
        "the ceiling refusal must surface: {text}"
    );
    assert!(
        text.contains("33") && text.contains("max 32"),
        "the envelope must name the actual count and the limit: {text}"
    );
}

/// A blank idempotency key is refused: every blank-key post would
/// dedupe against the first one, conflating distinct messages behind
/// one empty key.
#[tokio::test]
async fn post_message_rejects_a_blank_idempotency_key() {
    let (_store, _operator, _agent, conversation, server) = seeded().await;
    let client = connect(server).await;
    let args = serde_json::json!({
        "conversation_id": conversation,
        "idempotency_key": "   ",
        "content": "hello",
    });
    let result = call_result(&client, "post-message", args)
        .await
        .expect("the refusal must arrive as an is_error envelope");
    let text = error_text(&result, "blank idempotency key");
    assert!(text.contains("idempotency_key"), "got: {text}");
}

/// In hub mode the reply must not claim local execution: the node
/// creates no local intents; the hub gates and raises the delivery.
#[tokio::test]
async fn hub_mode_summary_does_not_claim_local_execution() {
    let store = Store::open_in_memory("hub-mode-summary").await.unwrap();
    store
        .ensure_peer("operator", "operator", "human")
        .await
        .unwrap();
    store
        .ensure_peer("agent", "agent", "harness")
        .await
        .unwrap();
    store
        .ensure_peer("agent-2", "agent-2", "harness")
        .await
        .unwrap();
    let conversation = store
        .create_conversation(&["operator", "agent", "agent-2"])
        .await
        .unwrap();
    let client = connect(McpServer::new(store, "agent".to_string(), true)).await;
    let args = serde_json::json!({
        "conversation_id": conversation,
        "idempotency_key": "hub-mode-key",
        "content": "hello",
        "execution_requested": true,
        "recipients": ["agent-2"],
    });
    let first = call(&client, "post-message", args).await;
    let text = text_of(&first);
    assert!(text.contains("execution requested"), "got: {text}");
    assert!(
        !text.contains("execution starts for"),
        "hub mode must not claim local execution: {text}"
    );
}
