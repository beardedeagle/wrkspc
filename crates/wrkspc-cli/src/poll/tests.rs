use super::*;
use crate::poll::delivery::ClaimOutcome;
use std::sync::Arc;

/// Builds a hub-side delivery task row payload for tests.
fn hub_delivery_row(task_id: &str) -> TaskRow {
    TaskRow {
        task_id: task_id.to_string(),
        context_id: "node-test-1".to_string(),
        state: "submitted".to_string(),
        terminal: false,
        version: 1,
        task_json: serde_json::json!({
            "id": task_id,
            "contextId": "node-test-1",
            "status": {"state": "TASK_STATE_SUBMITTED"},
            "metadata": {
                "delivery": {
                    "kind": "delivery",
                    "message_id": "hub-msg-1",
                    "conversation_id": "hub-conv-1",
                    "sender_peer": "operator",
                    "sender_name": "operator",
                    "sender_class": "human",
                    "sender_host": "hub-real-host",
                    "recipient_peer": "codex",
                    "recipient_name": "codex",
                    "recipient_class": "harness",
                    "content": "hello from the hub",
                    "execution_requested": true,
                    "guidance": [],
                },
            },
        })
        .to_string(),
        created_at: String::new(),
        updated_at: String::new(),
    }
}

#[tokio::test]
async fn delivery_is_mirrored_dispatched_and_acked() {
    let store = Store::open_in_memory("poll-test").await.unwrap();
    store
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    // The sender is pre-enrolled under the local marker: the mirror
    // must replay the hub's real host assignment instead of leaving
    // the stale projection.
    store
        .ensure_peer("operator", "operator", "human")
        .await
        .unwrap();

    let row = hub_delivery_row("task-1");
    let mut acked = Vec::new();
    let outcome = process_deliveries(
        &store,
        "node-test-1",
        std::slice::from_ref(&row),
        |_| std::future::ready(ClaimOutcome::Claimed),
        |task_id| {
            acked.push(task_id.to_string());
            std::future::ready(true)
        },
    )
    .await;
    assert_eq!(
        outcome,
        PollOutcome {
            processed: 1,
            failed: 0,
            gated: 0,
        }
    );
    assert_eq!(acked, vec!["task-1"]);

    // The mirror preserved the hub ids: conversation + sender peer
    // exist locally.
    assert!(store.task_get("task-1").await.unwrap().is_some());
    let members = store.conversation_members("hub-conv-1").await.unwrap();
    assert!(members.contains(&"operator".to_string()));
    assert!(members.contains(&"codex".to_string()));
    let sender = store.peer_details("operator").await.unwrap().unwrap();
    assert_eq!(
        sender,
        ("operator".into(), "human".into(), "hub-real-host".into())
    );

    // Exactly one local record; the execution intent it raised is
    // claimable by the local dispatcher.
    let events = store.events_since("hub-conv-1", 0, 100).await.unwrap();
    let accepted: Vec<_> = events
        .iter()
        .filter(|event| event.kind == "message.accepted")
        .collect();
    assert_eq!(accepted.len(), 1);
    let message_id = accepted[0].payload["message_id"]
        .as_str()
        .unwrap()
        .to_string();
    let attempt_id = store.claim_intent(&message_id, "codex").await.unwrap();
    assert!(!attempt_id.is_empty());
}

#[tokio::test]
async fn failed_ack_leaves_delivery_pollable_and_replayable() {
    let store = Store::open_in_memory("poll-retry-test").await.unwrap();
    store
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();

    let row = hub_delivery_row("task-2");
    let outcome = process_deliveries(
        &store,
        "node-test-1",
        std::slice::from_ref(&row),
        |_| std::future::ready(ClaimOutcome::Claimed),
        |_| std::future::ready(false),
    )
    .await;
    assert_eq!(
        outcome,
        PollOutcome {
            processed: 0,
            failed: 1,
            gated: 0,
        }
    );
    // No processed marker: the hub task stays pollable.
    assert!(store.task_get("task-2").await.unwrap().is_none());

    // A later poll (ack healthy) converges without duplicating the
    // local record.
    let mut acked = Vec::new();
    let outcome = process_deliveries(
        &store,
        "node-test-1",
        &[row],
        |_| std::future::ready(ClaimOutcome::Claimed),
        |task_id| {
            acked.push(task_id.to_string());
            std::future::ready(true)
        },
    )
    .await;
    assert_eq!(
        outcome,
        PollOutcome {
            processed: 1,
            failed: 0,
            gated: 0,
        }
    );
    assert!(store.task_get("task-2").await.unwrap().is_some());
    // The replay path wrote no duplicate local record or intents.
    let events = store.events_since("hub-conv-1", 0, 100).await.unwrap();
    let accepted = events
        .iter()
        .filter(|event| event.kind == "message.accepted")
        .count();
    assert_eq!(accepted, 1);
}

#[tokio::test]
async fn terminal_and_non_delivery_rows_are_skipped() {
    let store = Store::open_in_memory("poll-skip-test").await.unwrap();
    let mut terminal = hub_delivery_row("task-done");
    terminal.terminal = true;
    let not_delivery = TaskRow {
        task_id: "task-other".to_string(),
        context_id: "node-test-1".to_string(),
        state: "submitted".to_string(),
        terminal: false,
        version: 1,
        task_json: r#"{"id":"task-other","contextId":"node-test-1","status":{"state":"TASK_STATE_SUBMITTED"},"metadata":{"other":{}}}"#.to_string(),
        created_at: String::new(),
        updated_at: String::new(),
    };
    let outcome = process_deliveries(
        &store,
        "node-test-1",
        &[terminal, not_delivery],
        |_| std::future::ready(ClaimOutcome::Claimed),
        |_| std::future::ready(true),
    )
    .await;
    assert_eq!(
        outcome,
        PollOutcome {
            processed: 0,
            failed: 0,
            gated: 0,
        }
    );
}
#[tokio::test]
async fn two_nodes_sharing_one_cert_cannot_double_dispatch() {
    // The hub's claim table, simulated as a shared in-flight set:
    // `insert` returns true only for the FIRST claimant.
    let claims: Arc<tokio::sync::Mutex<std::collections::HashSet<String>>> =
        Arc::new(tokio::sync::Mutex::new(std::collections::HashSet::new()));

    // Node A claims and processes the delivery.
    let store_a = Store::open_in_memory("poll-double-a").await.unwrap();
    store_a
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    let outcome_a = process_deliveries(
        &store_a,
        "node-test-1",
        &[hub_delivery_row("task-double")],
        |task_id| {
            let claims = Arc::clone(&claims);
            let task_id = task_id.to_string();
            async move {
                if claims.lock().await.insert(task_id) {
                    ClaimOutcome::Claimed
                } else {
                    ClaimOutcome::ForeignClaimed
                }
            }
        },
        |_| std::future::ready(true),
    )
    .await;
    assert_eq!(outcome_a.processed, 1);

    // Node B (same host id, same cert, the double-attach shape)
    // loses the claim and mirrors NOTHING.
    let store_b = Store::open_in_memory("poll-double-b").await.unwrap();
    store_b
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    let outcome_b = process_deliveries(
        &store_b,
        "node-test-1",
        &[hub_delivery_row("task-double")],
        |task_id| {
            let claims = Arc::clone(&claims);
            let task_id = task_id.to_string();
            async move {
                if claims.lock().await.insert(task_id) {
                    ClaimOutcome::Claimed
                } else {
                    ClaimOutcome::ForeignClaimed
                }
            }
        },
        |_| std::future::ready(true),
    )
    .await;
    assert_eq!(
        outcome_b,
        PollOutcome {
            processed: 0,
            failed: 0,
            gated: 0,
        }
    );
    assert!(store_b.task_get("task-double").await.unwrap().is_none());
    assert!(
        store_b
            .events_since("hub-conv-1", 0, 100)
            .await
            .unwrap()
            .is_empty()
    );
}

/// C-2 (node half): a hub moderation gate refuses the claim, and the
/// node skips WITHOUT mirroring, nothing becomes locally executable
/// against the hub's verdict, and the ack never runs.
#[tokio::test]
async fn gated_delivery_never_mirrors_or_acks() {
    let store = Store::open_in_memory("poll-gated").await.unwrap();
    store
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    store
        .ensure_peer("operator", "operator", "human")
        .await
        .unwrap();

    let row = hub_delivery_row("task-gated");
    let mut acked = Vec::new();
    let outcome = process_deliveries(
        &store,
        "node-test-1",
        std::slice::from_ref(&row),
        |_| std::future::ready(ClaimOutcome::Gated),
        |task_id| {
            acked.push(task_id.to_string());
            std::future::ready(true)
        },
    )
    .await;
    assert_eq!(
        outcome,
        PollOutcome {
            processed: 0,
            failed: 0,
            gated: 1,
        }
    );
    // Nothing mirrored: no local task marker, no message record, no
    // execution intent, and the ack callback never ran.
    assert!(store.task_get("task-gated").await.unwrap().is_none());
    assert!(
        store
            .events_since("hub-conv-1", 0, 100)
            .await
            .unwrap()
            .is_empty(),
        "a gated delivery must leave the local store untouched"
    );
    assert!(acked.is_empty(), "a gated delivery is never acked");
}

/// A co-hosted echo, a message this node propagated upward
/// returning as a hub delivery, maps back onto the ORIGINAL local
/// row: no second message, no second execution intent.
#[tokio::test]
async fn cohosted_echo_maps_back_to_the_original_local_message() {
    let store = Store::open_in_memory("poll-echo").await.unwrap();
    store
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    store.ensure_peer("agy", "agy", "harness").await.unwrap();
    store
        .ensure_peer("operator", "operator", "human")
        .await
        .unwrap();
    let conversation = store
        .create_conversation(&["codex", "agy", "operator"])
        .await
        .unwrap();

    // The local origin: codex posts to agy with execution, one
    // eligible intent.
    let origin_id = match store
        .accept_message(
            &conversation,
            "codex",
            "local-origin-key",
            "hello agy",
            true,
            &[wrkspc_core::RecipientRequest {
                peer_id: "agy".to_string(),
                execution_requested: true,
            }],
        )
        .await
        .unwrap()
    {
        wrkspc_core::AcceptOutcome::Accepted { message_id }
        | wrkspc_core::AcceptOutcome::Replay { message_id } => message_id,
    };
    assert_eq!(store.due_intents().await.unwrap().len(), 1);

    // The hub echo: a delivery for the same conversation carrying the
    // origin id (the local message id) and the hub's own message id.
    let row = TaskRow {
        task_id: "task-echo".to_string(),
        context_id: "node-test-1".to_string(),
        state: "submitted".to_string(),
        terminal: false,
        version: 1,
        task_json: serde_json::json!({
            "id": "task-echo",
            "contextId": "node-test-1",
            "status": {"state": "TASK_STATE_SUBMITTED"},
            "metadata": {
                "delivery": {
                    "kind": "delivery",
                    "message_id": "hub-assigned-uuid",
                    "origin_message_id": origin_id,
                    "conversation_id": conversation,
                    "sender_peer": "codex",
                    "sender_name": "codex",
                    "sender_class": "harness",
                    "sender_host": "node-test-1",
                    "recipient_peer": "agy",
                    "recipient_name": "agy",
                    "recipient_class": "harness",
                    "content": "hello agy",
                    "execution_requested": true,
                    "guidance": [],
                },
            },
        })
        .to_string(),
        created_at: String::new(),
        updated_at: String::new(),
    };
    let outcome = process_deliveries(
        &store,
        "node-test-1",
        std::slice::from_ref(&row),
        |_| std::future::ready(ClaimOutcome::Claimed),
        |_| std::future::ready(true),
    )
    .await;
    assert_eq!(outcome.processed, 1);

    // Still exactly ONE eligible intent, one accepted message, the
    // echo did not mint a second execution.
    assert_eq!(
        store.due_intents().await.unwrap().len(),
        1,
        "the echo must not create a second execution intent"
    );
    let events = store.events_since(&conversation, 0, 100).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "message.accepted")
            .count(),
        1,
        "the echo must not create a second message record"
    );
}
/// Seeds a node store with one harness-originated message and
/// returns its id.
async fn seed_local_message(store: &Store) -> String {
    store
        .ensure_peer_on_host("codex", "codex", "harness", "node-test-1")
        .await
        .unwrap();
    let conversation = store.create_conversation(&["codex"]).await.unwrap();
    match store
        .accept_message(
            &conversation,
            "codex",
            "k-1",
            "hello from codex",
            false,
            &[],
        )
        .await
        .unwrap()
    {
        wrkspc_core::AcceptOutcome::Accepted { message_id }
        | wrkspc_core::AcceptOutcome::Replay { message_id } => message_id,
    }
}

#[tokio::test]
async fn outbound_messages_reach_the_hub_and_are_ledgered() {
    let node_store = Store::open_in_memory("sync-node").await.unwrap();
    seed_local_message(&node_store).await;
    assert_eq!(
        node_store
            .hub_pending_outbound("node-test-1")
            .await
            .unwrap()
            .len(),
        1
    );

    // A real hub: the A2A surface over a loopback listener. The
    // request is unstamped, so the acceptance middleware passes it
    // through, this test pins the WIRE contract (the SDK's own
    // parser accepts the send) and the ledger behavior.
    let hub_store = Store::open_in_memory("sync-hub").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let surface = wrkspc_a2a::A2aSurface::new(hub_store.clone());
    let router = surface.into_router("https://hub.test");
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });

    let client = reqwest::Client::new();
    let a2a = a2a_client::A2AClient::new(a2a_client::jsonrpc::JsonRpcTransport::new(
        client,
        format!("http://{addr}/jsonrpc"),
    ));
    let sent = sync_outbound(&a2a, &node_store, "node-test-1").await;
    assert_eq!(sent, 1);
    assert!(
        node_store
            .hub_pending_outbound("node-test-1")
            .await
            .unwrap()
            .is_empty()
    );

    // The hub's SDK accepted the send: one task carrying the content.
    let (tasks, total) = hub_store
        .task_list(None, None, None, None, 10)
        .await
        .unwrap();
    assert_eq!(total, 1);
    assert!(tasks[0].task_json.contains("hello from codex"));

    tx.send(()).ok();
    let _ = server.await;
}

/// Terminal rows are skipped before serialization: they cost no
/// serialization work and never count toward the per-tick walk cap,
/// while the pending rows around them survive.
#[test]
fn task_rows_from_page_skips_terminal_rows_before_serialization() {
    fn hub_task(id: &str, state: a2a::TaskState) -> a2a::Task {
        a2a::Task {
            id: id.to_string(),
            context_id: "node-test-1".to_string(),
            status: a2a::TaskStatus {
                state,
                message: None,
                timestamp: None,
            },
            artifacts: None,
            history: None,
            metadata: None,
        }
    }
    let terminal = hub_task("task-terminal", a2a::TaskState::Completed);
    let pending = hub_task("task-pending", a2a::TaskState::Submitted);

    let rows = super::poll_loop::task_rows_from_page(&[terminal, pending]);

    assert_eq!(rows.len(), 1, "terminal rows are not serialized");
    assert_eq!(rows[0].task_id, "task-pending");
    assert!(!rows[0].terminal, "surviving rows are never terminal");
}

/// A shutdown landing mid-tick stops the remaining legs: the leg
/// after the one in flight must never start.
#[tokio::test]
async fn shutdown_landing_mid_tick_stops_the_remaining_legs() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    let roster_hit = Arc::new(AtomicBool::new(false));
    let conversations_hit = Arc::new(AtomicBool::new(false));
    let roster_release = Arc::new(tokio::sync::Notify::new());

    let roster_hit_route = roster_hit.clone();
    let roster_release_route = roster_release.clone();
    let conversations_hit_route = conversations_hit.clone();
    let router = axum::Router::new()
        .route(
            "/jsonrpc",
            axum::routing::post(|body: axum::body::Bytes| async move {
                let request: serde_json::Value =
                    serde_json::from_slice(&body).expect("jsonrpc request parses");
                axum::Json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "result": {
                        "tasks": [],
                        "nextPageToken": "",
                        "pageSize": 0,
                        "totalSize": 0,
                    },
                }))
            }),
        )
        .route(
            "/roster",
            axum::routing::get(move || {
                let roster_hit = roster_hit_route.clone();
                let roster_release = roster_release_route.clone();
                async move {
                    roster_hit.store(true, Ordering::SeqCst);
                    // Stall the leg so the shutdown can land mid-tick.
                    roster_release.notified().await;
                    axum::Json(serde_json::json!([]))
                }
            }),
        )
        .route(
            "/conversations",
            axum::routing::get(move || {
                let conversations_hit = conversations_hit_route.clone();
                async move {
                    conversations_hit.store(true, Ordering::SeqCst);
                    axum::Json(serde_json::json!([]))
                }
            }),
        )
        .route(
            "/reconciliation-decisions",
            axum::routing::get(|| async { axum::Json(serde_json::json!([])) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });

    let store = Store::open_in_memory("shutdown-mid-tick").await.unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let poll = tokio::spawn(super::poll_loop::run_poll_loop(
        super::poll_loop::PollLoopConfig {
            client: reqwest::Client::new(),
            hub_url: format!("http://{addr}"),
            store,
            host_id: "node-test-1".to_string(),
            instance_id: "shutdown-instance".to_string(),
            interval: Duration::from_millis(50),
            presence: None,
        },
        shutdown_rx,
    ));

    // Wait until the roster leg is in flight (stalled), then signal
    // the shutdown and release the leg.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !roster_hit.load(Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < deadline,
            "the poll loop never reached the roster leg"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = shutdown_tx.send(true);
    roster_release.notify_waiters();
    tokio::time::timeout(Duration::from_secs(10), poll)
        .await
        .expect("the loop exits after shutdown")
        .unwrap();

    assert!(
        !conversations_hit.load(Ordering::SeqCst),
        "no leg may start after a shutdown lands mid-tick"
    );

    tx.send(()).ok();
    let _ = server.await;
}

/// A shutdown landing during the presence upload must not let the
/// roster leg start a fresh request behind its back: the check sits
/// between the two legs.
#[tokio::test]
async fn shutdown_during_presence_upload_skips_the_roster_leg() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    struct StubPresence;
    impl super::presence::PresenceSource for StubPresence {
        fn decls(
            &self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Vec<super::presence::PresenceDecl>> + Send + '_>,
        > {
            Box::pin(async {
                vec![super::presence::PresenceDecl {
                    peer_id: "codex".into(),
                    name: "codex".into(),
                    class: "harness".into(),
                    state: "connected".into(),
                }]
            })
        }
    }

    let presence_hit = Arc::new(AtomicBool::new(false));
    let roster_hit = Arc::new(AtomicBool::new(false));
    let presence_release = Arc::new(tokio::sync::Notify::new());

    let presence_hit_route = presence_hit.clone();
    let presence_release_route = presence_release.clone();
    let roster_hit_route = roster_hit.clone();
    let router = axum::Router::new()
        .route(
            "/jsonrpc",
            axum::routing::post(|body: axum::body::Bytes| async move {
                let request: serde_json::Value =
                    serde_json::from_slice(&body).expect("jsonrpc request parses");
                axum::Json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "result": {
                        "tasks": [],
                        "nextPageToken": "",
                        "pageSize": 0,
                        "totalSize": 0,
                    },
                }))
            }),
        )
        .route(
            "/presence",
            axum::routing::post(move || {
                let presence_hit = presence_hit_route.clone();
                let presence_release = presence_release_route.clone();
                async move {
                    presence_hit.store(true, Ordering::SeqCst);
                    // Stall the upload so the shutdown can land mid-leg.
                    presence_release.notified().await;
                    axum::Json(serde_json::json!({"accepted": 1}))
                }
            }),
        )
        .route(
            "/roster",
            axum::routing::get(move || {
                let roster_hit = roster_hit_route.clone();
                async move {
                    roster_hit.store(true, Ordering::SeqCst);
                    axum::Json(serde_json::json!([]))
                }
            }),
        )
        .route(
            "/conversations",
            axum::routing::get(|| async { axum::Json(serde_json::json!([])) }),
        )
        .route(
            "/reconciliation-decisions",
            axum::routing::get(|| async { axum::Json(serde_json::json!([])) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });

    let store = Store::open_in_memory("shutdown-presence-upload")
        .await
        .unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let poll = tokio::spawn(super::poll_loop::run_poll_loop(
        super::poll_loop::PollLoopConfig {
            client: reqwest::Client::new(),
            hub_url: format!("http://{addr}"),
            store,
            host_id: "node-test-1".to_string(),
            instance_id: "shutdown-presence-instance".to_string(),
            interval: Duration::from_millis(50),
            presence: Some(std::sync::Arc::new(StubPresence)),
        },
        shutdown_rx,
    ));

    // Wait until the presence upload is in flight (stalled), then signal
    // the shutdown and release the leg.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !presence_hit.load(Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < deadline,
            "the poll loop never reached the presence leg"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = shutdown_tx.send(true);
    presence_release.notify_waiters();
    tokio::time::timeout(Duration::from_secs(10), poll)
        .await
        .expect("the loop exits after shutdown")
        .unwrap();

    assert!(
        !roster_hit.load(Ordering::SeqCst),
        "no roster request may start after a shutdown lands during the presence upload"
    );

    tx.send(()).ok();
    let _ = server.await;
}

/// A shutdown landing during the conversations leg stops the outcome
/// leg: no delivery-report may leave the node after the shutdown.
#[tokio::test]
async fn shutdown_during_conversations_skips_the_outcome_leg() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    let conversations_entered = Arc::new(tokio::sync::Notify::new());
    let conversations_entered_route = conversations_entered.clone();
    let conversations_release = Arc::new(tokio::sync::Notify::new());
    let conversations_release_route = conversations_release.clone();
    let report_hit = Arc::new(AtomicBool::new(false));
    let report_hit_route = report_hit.clone();
    let router = axum::Router::new()
        .route(
            "/jsonrpc",
            axum::routing::post(|body: axum::body::Bytes| async move {
                let request: serde_json::Value =
                    serde_json::from_slice(&body).expect("jsonrpc request parses");
                axum::Json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "result": {
                        "tasks": [],
                        "nextPageToken": "",
                        "pageSize": 0,
                        "totalSize": 0,
                    },
                }))
            }),
        )
        .route(
            "/roster",
            axum::routing::get(|| async { axum::Json(serde_json::json!([])) }),
        )
        .route(
            "/conversations",
            axum::routing::get(move || {
                let entered = conversations_entered_route.clone();
                let release = conversations_release_route.clone();
                async move {
                    // Report the stall so the shutdown can land
                    // mid-tick, deterministically.
                    entered.notify_waiters();
                    release.notified().await;
                    axum::Json(serde_json::json!([]))
                }
            }),
        )
        .route(
            "/delivery-report",
            axum::routing::post(move |body: axum::body::Bytes| {
                let report_hit = report_hit_route.clone();
                async move {
                    let _ = body;
                    report_hit.store(true, Ordering::SeqCst);
                    axum::Json(serde_json::json!({"ok": true}))
                }
            }),
        )
        .route(
            "/reconciliation-decisions",
            axum::routing::get(|| async { axum::Json(serde_json::json!([])) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });

    // Seed one hub-originated delivery whose terminal outcome is
    // pending: without the shutdown gate, the outcome leg would post
    // it to /delivery-report on the very next tick.
    let store = Store::open_in_memory("shutdown-conversations")
        .await
        .unwrap();
    store
        .ensure_peer("operator", "operator", "human")
        .await
        .unwrap();
    store
        .ensure_peer_on_host("codex", "codex", "harness", "far-host")
        .await
        .unwrap();
    let conversation = store
        .create_conversation(&["operator", "codex"])
        .await
        .unwrap();
    let mirrored_id = store
        .accept_message(
            &conversation,
            "operator",
            "key-seed-outcome",
            "seed",
            true,
            &[wrkspc_core::RecipientRequest {
                peer_id: "codex".to_string(),
                execution_requested: true,
            }],
        )
        .await
        .map(|outcome| match outcome {
            wrkspc_core::AcceptOutcome::Accepted { message_id } => message_id,
            other => panic!("expected fresh acceptance, got {other:?}"),
        })
        .unwrap();
    let hub_task_id = wrkspc_core::tasks::delivery_task_id("hub-msg-1", "codex");
    let mut task = wrkspc_core::DeliveryEnvelope {
        kind: "delivery".to_string(),
        message_id: "hub-msg-1".to_string(),
        origin_message_id: None,
        conversation_id: conversation.clone(),
        sender_peer: "operator".to_string(),
        sender_name: "operator".to_string(),
        sender_class: "human".to_string(),
        sender_host: "hub".to_string(),
        recipient_peer: "codex".to_string(),
        recipient_name: "codex".to_string(),
        recipient_class: "harness".to_string(),
        content: String::new(),
        execution_requested: true,
        guidance: Vec::new(),
    }
    .to_task_json(&hub_task_id, "node-work-mac");
    task["status"]["state"] = "TASK_STATE_COMPLETED".into();
    store
        .task_create(
            &hub_task_id,
            "node-work-mac",
            "completed",
            true,
            &task.to_string(),
        )
        .await
        .unwrap();
    let attempt_id = store.claim_intent(&mirrored_id, "codex").await.unwrap();
    store
        .mark_terminal(
            &attempt_id,
            wrkspc_core::AttemptState::Completed,
            None,
            None,
        )
        .await
        .unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let poll = tokio::spawn(super::poll_loop::run_poll_loop(
        super::poll_loop::PollLoopConfig {
            client: reqwest::Client::new(),
            hub_url: format!("http://{addr}"),
            store,
            host_id: "node-test-1".to_string(),
            instance_id: "shutdown-instance".to_string(),
            interval: Duration::from_millis(50),
            presence: None,
        },
        shutdown_rx,
    ));

    // Wait until the conversations leg is stalled, then land the
    // shutdown there and release the leg.
    tokio::time::timeout(Duration::from_secs(10), conversations_entered.notified())
        .await
        .expect("the poll loop never reached the conversations leg");
    let _ = shutdown_tx.send(true);
    conversations_release.notify_waiters();
    tokio::time::timeout(Duration::from_secs(10), poll)
        .await
        .expect("the loop exits after shutdown")
        .unwrap();

    assert!(
        !report_hit.load(Ordering::SeqCst),
        "no delivery-report may leave after the shutdown"
    );

    tx.send(()).ok();
    let _ = server.await;
}

#[tokio::test]
async fn failed_hub_send_leaves_the_message_pending() {
    let store = Store::open_in_memory("sync-fail").await.unwrap();
    seed_local_message(&store).await;

    // Nothing listens on port 1: the send fails and the ledger
    // stays untouched for the next tick's retry.
    let client = reqwest::Client::new();
    let a2a = a2a_client::A2AClient::new(a2a_client::jsonrpc::JsonRpcTransport::new(
        client,
        "http://127.0.0.1:1/jsonrpc".to_string(),
    ));
    let sent = sync_outbound(&a2a, &store, "node-test-1").await;
    assert_eq!(sent, 0);
    assert_eq!(
        store
            .hub_pending_outbound("node-test-1")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn roster_sync_and_presence_upload_ride_the_stamped_routes() {
    // Hub side: the discovery routes behind the accept-loop stamp
    // (the middleware writes the same header the TLS accept loop
    // writes per connection).
    let hub_store = Store::open_in_memory("presence-poll-hub").await.unwrap();
    let presence_state = crate::presence::PresenceState::new(
        hub_store.clone(),
        "https://hub.test".to_string(),
        true,
    );
    let router = axum::Router::new()
        .route(
            "/presence",
            axum::routing::post(crate::presence::presence_upsert)
                .with_state(presence_state.clone()),
        )
        .route(
            "/roster",
            axum::routing::get(crate::presence::roster_get).with_state(presence_state),
        )
        .layer(axum::middleware::from_fn(
            |mut request: axum::extract::Request, next: axum::middleware::Next| async move {
                request.headers_mut().insert(
                    "x-wrkspc-peer",
                    axum::http::HeaderValue::from_static("node-test-1"),
                );
                next.run(request).await
            },
        ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });

    let client = reqwest::Client::new();
    let hub_url = format!("http://{addr}");
    let node_store = Store::open_in_memory("presence-poll-node").await.unwrap();

    // Upload one peer's declaration; the hub enrols it.
    let accepted = upload_presence(
        &client,
        &hub_url,
        &[PresenceDecl {
            peer_id: "codex".to_string(),
            name: "codex".to_string(),
            class: "harness".to_string(),
            state: "connected".to_string(),
        }],
    )
    .await;
    assert_eq!(accepted, 1);
    assert!(hub_store.roster_entry("codex").await.unwrap().is_some());

    // Mirror the hub roster into the node store.
    assert!(sync_roster(&client, &hub_url, &node_store).await);
    let mirror = node_store.roster().await.unwrap();
    assert_eq!(mirror.len(), 1);
    assert_eq!(mirror[0].peer_id, "codex");
    assert_eq!(mirror[0].state, "connected");

    // A dead hub keeps the last-known mirror (freshness decision:
    // stale-but-visible, never a lie-free wipe).
    assert!(!sync_roster(&client, "http://127.0.0.1:1", &node_store).await);
    assert_eq!(node_store.roster().await.unwrap().len(), 1);

    tx.send(()).ok();
    let _ = server.await;
}

#[tokio::test]
async fn conversation_mirror_carries_room_names_and_members() {
    // Hub side: a named room behind the stamped discovery routes.
    let hub_store = Store::open_in_memory("conversation-mirror-hub")
        .await
        .unwrap();
    hub_store
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    hub_store
        .ensure_peer("operator", "operator", "human")
        .await
        .unwrap();
    let room = hub_store
        .create_conversation(&["codex", "operator"])
        .await
        .unwrap();
    assert!(
        hub_store
            .set_conversation_name(&room, Some("Veritas design"))
            .await
            .unwrap()
    );
    let presence_state = crate::presence::PresenceState::new(
        hub_store.clone(),
        "https://hub.test".to_string(),
        true,
    );
    let router = axum::Router::new()
        .route(
            "/conversations",
            axum::routing::get(crate::presence::conversations_get).with_state(presence_state),
        )
        .layer(axum::middleware::from_fn(
            |mut request: axum::extract::Request, next: axum::middleware::Next| async move {
                request.headers_mut().insert(
                    "x-wrkspc-peer",
                    axum::http::HeaderValue::from_static("node-test-1"),
                );
                next.run(request).await
            },
        ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::new();
    let hub_url = format!("http://{addr}");

    // Node side: it has never seen the room, and knows only one of its members.
    let node_store = Store::open_in_memory("conversation-mirror-node")
        .await
        .unwrap();
    node_store
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    assert!(node_store.list_conversations().await.unwrap().is_empty());

    assert!(sync_conversations(&client, &hub_url, &node_store).await);
    let rows = node_store.list_conversations().await.unwrap();
    let mirrored = rows
        .iter()
        .find(|row| row.id == room)
        .expect("the hub's room is mirrored");
    assert_eq!(mirrored.name.as_deref(), Some("Veritas design"));
    assert_eq!(mirrored.members, vec!["codex".to_string()]);
    assert!(
        !mirrored.members.contains(&"operator".to_string()),
        "a member this node has never enrolled is not fabricated locally"
    );

    // A dead hub keeps the last-known mirror.
    assert!(!sync_conversations(&client, "http://127.0.0.1:1", &node_store).await);
    assert_eq!(node_store.list_conversations().await.unwrap().len(), 1);

    tx.send(()).ok();
    let _ = server.await;
}
