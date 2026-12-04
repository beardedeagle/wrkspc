//! The event feed cursor, the fence set/ack/clear lifecycle, and
//! the seeded local host row.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use common::{key, pool_for, seeded, temp_db_path};
use sqlx::Row;
use uuid::Uuid;
use wrkspc_core::{FenceKind, LOCAL_HOST_ID, Store};

/// The event feed resumes from a cursor with monotonic sequence numbers.
#[tokio::test]
async fn events_feed_supports_resumable_cursor() {
    let store = Store::open_in_memory("test").await.unwrap();
    let (operator, agent, conversation) = seeded(&store).await;

    store
        .accept_message(&conversation, &operator, &key(), "one", false, &[])
        .await
        .unwrap();
    store
        .accept_message(&conversation, &operator, &key(), "two", false, &[])
        .await
        .unwrap();

    let events = store.events_since(&conversation, 1, 100).await.unwrap();
    assert_eq!(
        events.len(),
        1,
        "only the second accept event after cursor 1"
    );
    assert_eq!(events[0].kind, "message.accepted");

    let all = store.events_since(&conversation, 0, 100).await.unwrap();
    assert_eq!(all.len(), 2);
    assert!(all[0].seq < all[1].seq, "seq must be monotonic");
    let _ = agent;
}

/// Fence set is idempotent; ack stamps the fence; clear removes it.
#[tokio::test]
async fn fence_set_ack_clear_lifecycle() {
    let store = Store::open_in_memory("test").await.unwrap();
    let (operator, agent, conversation) = seeded(&store).await;

    let fence = store
        .set_fence(&conversation, &agent, FenceKind::Block, &operator)
        .await
        .unwrap();

    // Idempotent set returns the same fence.
    let again = store
        .set_fence(&conversation, &agent, FenceKind::Block, &operator)
        .await
        .unwrap();
    assert_eq!(fence, again);

    let active = store.active_fences(&conversation, &agent).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].acked_at, None);

    store.ack_fence(&fence).await.unwrap();
    let active = store.active_fences(&conversation, &agent).await.unwrap();
    assert!(active[0].acked_at.is_some(), "ack must be recorded");

    store.clear_fence(&fence, &operator).await.unwrap();
    assert!(
        store
            .active_fences(&conversation, &agent)
            .await
            .unwrap()
            .is_empty()
    );

    // The clear is committed into the feed: the fence no longer reads
    // as applied forever, and the release names who performed it.
    let events = store.events_since(&conversation, 0, 100).await.unwrap();
    let cleared: Vec<_> = events
        .iter()
        .filter(|event| event.kind == "fence.cleared")
        .collect();
    assert_eq!(cleared.len(), 1, "one fence.cleared event: {events:?}");
    assert_eq!(cleared[0].payload["fence_id"], fence);
    assert_eq!(cleared[0].payload["cleared_by"], operator);

    // Clearing again is idempotent and emits no second event.
    store.clear_fence(&fence, &operator).await.unwrap();
    let events = store.events_since(&conversation, 0, 100).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "fence.cleared")
            .count(),
        1,
        "re-clearing must not duplicate the event"
    );
}

/// A fresh database seeds the local host row.
#[tokio::test]
async fn local_host_is_seeded() {
    let path = temp_db_path();
    let store = Store::open(&path, "proc-a").await.unwrap();
    let pool = pool_for(&path).await;
    let row = sqlx::query("SELECT host_id FROM hosts WHERE host_id = ?")
        .bind(LOCAL_HOST_ID)
        .fetch_one(&pool)
        .await
        .unwrap();
    let host_id: String = row.get("host_id");
    assert_eq!(host_id, LOCAL_HOST_ID);
    store.release_lock().await.unwrap();
    std::fs::remove_file(&path).ok();
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

/// The member-checked event read and append refuse a non-member
/// in the SAME transaction as the data access, so a kicked peer can
/// never observe or write one page of feed events.
#[tokio::test]
async fn member_checked_events_refuse_non_members() {
    let path = temp_db_path();
    let store = Store::open(&path, "proc-a").await.unwrap();
    let (operator, agent, conversation) = seeded(&store).await;
    let outsider = format!("human-{}", Uuid::new_v4());
    store
        .ensure_peer(&outsider, "outsider", "human")
        .await
        .unwrap();

    // A member appends and reads through the checked surfaces.
    let seq = store
        .append_event_as_member(
            &conversation,
            &agent,
            "work.report",
            &serde_json::json!({ "summary": "done" }),
        )
        .await
        .unwrap();
    let events = store
        .events_since_for_member(&conversation, &agent, seq - 1, 10)
        .await
        .unwrap();
    assert!(events.iter().any(|event| event.kind == "work.report"));

    // The non-member is refused by both, transactionally.
    let read = store
        .events_since_for_member(&conversation, &outsider, 0, 10)
        .await;
    assert!(matches!(
        read,
        Err(wrkspc_core::StoreError::NotFound { .. })
    ));
    let write = store
        .append_event_as_member(
            &conversation,
            &outsider,
            "work.report",
            &serde_json::json!({ "summary": "intruder" }),
        )
        .await;
    assert!(matches!(
        write,
        Err(wrkspc_core::StoreError::NotFound { .. })
    ));
    // Nothing leaked: the member's view is unchanged.
    let after = store.events_since(&conversation, seq, 100).await.unwrap();
    assert!(after.is_empty());

    let _ = operator;
    store.release_lock().await.unwrap();
    std::fs::remove_file(&path).ok();
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

/// A fence for an unknown conversation or peer reports NotFound — not
/// a bare foreign-key failure surfaced as an internal error.
#[tokio::test]
async fn fence_for_unknown_room_or_peer_is_not_found() {
    let store = Store::open_in_memory("fence-unknown").await.unwrap();
    store
        .ensure_peer("codex", "codex", "harness")
        .await
        .unwrap();
    let err = store
        .set_fence(
            "no-such-room",
            "codex",
            wrkspc_core::FenceKind::Pause,
            "operator",
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, wrkspc_core::StoreError::NotFound { entity, .. } if entity == "conversation"),
        "an unknown room must be NotFound: {err:?}"
    );
    let room = store.create_conversation(&["codex"]).await.unwrap();
    let err = store
        .set_fence(
            &room,
            "no-such-peer",
            wrkspc_core::FenceKind::Pause,
            "operator",
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, wrkspc_core::StoreError::NotFound { entity, .. } if entity == "peer"),
        "an unknown peer must be NotFound: {err:?}"
    );
}
