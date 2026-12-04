use crate::{AcceptOutcome, RecipientRequest, Store};

#[tokio::test]
async fn pending_outbound_keeps_replayed_recipients_together_when_timestamps_tie() {
    let store = Store::open_in_memory("outbound-replayed-recipients")
        .await
        .unwrap();
    let peers = ["sender", "first-recipient", "second-recipient"];
    for peer in peers {
        store
            .ensure_peer_on_host(peer, peer, "harness", "test-node")
            .await
            .unwrap();
    }
    let conversation = store.create_conversation(&peers).await.unwrap();
    let accept = |key, recipient: &str| {
        let store = &store;
        let conversation = &conversation;
        let recipient = RecipientRequest {
            peer_id: recipient.to_owned(),
            execution_requested: false,
        };
        async move {
            store
                .accept_message(conversation, "sender", key, "message", false, &[recipient])
                .await
                .unwrap()
        }
    };
    let AcceptOutcome::Accepted {
        message_id: first_message,
    } = accept("first-key", "first-recipient").await
    else {
        panic!("first message should be accepted");
    };
    let AcceptOutcome::Accepted {
        message_id: second_message,
    } = accept("second-key", "first-recipient").await
    else {
        panic!("second message should be accepted");
    };
    accept("first-key", "second-recipient").await;
    sqlx::query("UPDATE messages SET created_at = ? WHERE conversation_id = ?")
        .bind("2026-01-01T00:00:00Z")
        .bind(&conversation)
        .execute(store.pool())
        .await
        .unwrap();

    let pending = store.hub_pending_outbound("test-node").await.unwrap();
    let grouped: Vec<_> = pending
        .iter()
        .map(|message| (&message.message_id, message.recipients.as_slice()))
        .collect();
    assert_eq!(
        grouped,
        [
            (
                &first_message,
                &["first-recipient".into(), "second-recipient".into()][..]
            ),
            (&second_message, &["first-recipient".into()][..]),
        ]
    );
}
