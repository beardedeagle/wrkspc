//! Fresh-store startup invariant: the node must never fabricate
//! conversations at boot. Rooms exist only when explicitly requested
//! through the hub — this pins the removal of the auto-created starter
//! room, whose presence confused the local surface against the hub's
//! authority.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
use common::*;

/// A node booted against a brand-new store serves its UI but creates
/// zero conversations: peer enrolment is not room creation.
#[test]
fn fresh_store_startup_creates_no_conversations() {
    let dir = scratch_dir("no-starter-room");
    let db = dir.join("node.db");
    let port = free_port();
    // `sleep 60` keeps the binding's harness alive long enough for the
    // node to reach readiness; the binding itself is irrelevant to the
    // invariant under test.
    let node = spawn_node(&dir, &db, "sleep 60", port);
    wait_ready(&db);
    let client = api_client(DRILL_TOKEN);
    wait_ui(&client, port);
    drop(node);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = wrkspc_core::Store::open(&db, "no-starter-assert")
            .await
            .expect("reopen store");
        let conversations = store.list_conversations().await.expect("list");
        assert!(
            conversations.is_empty(),
            "startup fabricated conversations: {conversations:?}"
        );
        store.release_lock().await.expect("lock released");
    });
    cleanup(&dir);
}
