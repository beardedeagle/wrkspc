//! Read views for the operator surface: conversations, transcripts
//! (messages with per-recipient delivery state), active fences, and
//! unknown attempts awaiting reconciliation.
//!
//! These are pure queries over the committed state, the UI consumes them
//! read-only; every mutation goes through the moderation ops so fences and
//! events stay on the single committed path.

use crate::error::Result;
use crate::store::Store;
use sqlx::Row;

/// A conversation with its members.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConversationView {
    /// Conversation id.
    pub id: String,
    /// The operator's vanity name for the room, when one is set. Nullable by
    /// design: rooms are usable unnamed, and the id is the key everywhere.
    pub name: Option<String>,
    /// RFC 3339 UTC creation time.
    pub created_at: String,
    /// Member peer ids.
    pub members: Vec<String>,
    /// The room's recipient cap: the largest number of distinct
    /// recipients a single post may target. Chosen at creation; the
    /// default cap (128) when none was chosen.
    pub max_recipients: u32,
}

/// A message's delivery to one recipient.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DeliveryView {
    /// Recipient peer id.
    pub peer_id: String,
    /// Delivery state literal (`stored`/`held`/`eligible`/`delivered`/…).
    pub state: String,
}

/// A transcript message with its deliveries.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MessageView {
    /// Message id.
    pub id: String,
    /// Sender peer id.
    pub sender_id: String,
    /// Message content.
    pub content: String,
    /// RFC 3339 UTC creation time.
    pub created_at: String,
    /// Whether the message requested execution.
    pub execution_requested: bool,
    /// Per-recipient delivery states.
    pub deliveries: Vec<DeliveryView>,
}

/// An attempt in the `unknown` state, shown for operator reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct UnknownAttemptView {
    /// Attempt id.
    pub attempt_id: String,
    /// Owning intent.
    pub intent_id: String,
    /// Owning message.
    pub message_id: String,
    /// Target peer.
    pub recipient_id: String,
    /// Owning conversation.
    pub conversation_id: String,
    /// Recorded reason (why the outcome is undeterminable).
    pub stop_reason: Option<String>,
    /// RFC 3339 UTC claim time.
    pub claimed_at: Option<String>,
    /// Whether a cancel request is recorded on the attempt.
    pub cancel_requested: bool,
}

impl Store {
    /// Lists conversations with their members, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::StoreError::Db`] on failure.
    pub async fn list_conversations(&self) -> Result<Vec<ConversationView>> {
        let rows = sqlx::query(
            "SELECT c.id AS id, c.name AS name, c.created_at AS created_at,
                    c.max_recipients AS max_recipients,
                    cm.peer_id AS member_id
             FROM conversations c
             LEFT JOIN conversation_members cm ON cm.conversation_id = c.id
             ORDER BY c.created_at ASC, cm.joined_at ASC",
        )
        .fetch_all(self.pool())
        .await?;
        // Members are assembled in Rust in enrolment (joined_at) order:
        // GROUP_CONCAT's member order is unspecified, so the same room
        // serialized differently run to run, and the LEFT JOIN keeps
        // zero-member rooms (freshly created, or fully removed by the
        // authoritative mirror) visible in the operator list.
        let mut conversations: Vec<ConversationView> = Vec::new();
        let mut current: Option<ConversationView> = None;
        for row in rows {
            let id: String = row.get("id");
            if current.as_ref().is_none_or(|view| view.id != id) {
                if let Some(done) = current.take() {
                    conversations.push(done);
                }
                current = Some(ConversationView {
                    id,
                    name: row.get("name"),
                    created_at: row.get("created_at"),
                    max_recipients: row.get("max_recipients"),
                    members: Vec::new(),
                });
            }
            if let Some(member) = row.get::<Option<String>, _>("member_id")
                && let Some(view) = current.as_mut()
            {
                view.members.push(member);
            }
        }
        if let Some(done) = current {
            conversations.push(done);
        }
        Ok(conversations)
    }

    /// Fetches ONE conversation with its members, in enrolment
    /// (joined_at) order: the single-get counterpart of
    /// [`Store::list_conversations`] that scopes the query to the room
    /// instead of scanning every room and filtering in memory.
    ///
    /// * `conversation_id`: the room to fetch.
    ///
    /// # Returns
    ///
    /// `None` when no such conversation exists.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Db`] on failure.
    pub async fn conversation_view(
        &self,
        conversation_id: &str,
    ) -> Result<Option<ConversationView>> {
        let rows = sqlx::query(
            "SELECT c.name AS name, c.created_at AS created_at,
                    c.max_recipients AS max_recipients,
                    cm.peer_id AS member_id
             FROM conversations c
             LEFT JOIN conversation_members cm ON cm.conversation_id = c.id
             WHERE c.id = ?
             ORDER BY cm.joined_at ASC",
        )
        .bind(conversation_id)
        .fetch_all(self.pool())
        .await?;
        // Members are assembled in Rust in enrolment (joined_at) order:
        // GROUP_CONCAT's member order is unspecified, and the LEFT JOIN
        // keeps a zero-member room visible as an empty member list.
        let mut view: Option<ConversationView> = None;
        for row in rows {
            if view.is_none() {
                view = Some(ConversationView {
                    id: conversation_id.to_string(),
                    name: row.get("name"),
                    created_at: row.get("created_at"),
                    max_recipients: row.get("max_recipients"),
                    members: Vec::new(),
                });
            }
            if let Some(member) = row.get::<Option<String>, _>("member_id")
                && let Some(current) = view.as_mut()
            {
                current.members.push(member);
            }
        }
        Ok(view)
    }

    /// Lists a conversation's transcript, oldest first, with per-recipient
    /// delivery states.
    ///
    /// * `conversation_id`: the conversation.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::StoreError::Db`] on failure.
    pub async fn list_messages(&self, conversation_id: &str) -> Result<Vec<MessageView>> {
        let messages = sqlx::query(
            "SELECT id, sender_id, content, created_at, execution_requested
             FROM messages
             WHERE conversation_id = ?
             ORDER BY created_at ASC",
        )
        .bind(conversation_id)
        .fetch_all(self.pool())
        .await?;

        // The explicitly requested FULL-history read fetches the full
        // delivery history too; the bounded window below scopes its own
        // fetch to the selected message ids.
        let deliveries = sqlx::query(
            "SELECT r.message_id, r.peer_id, r.delivery_state
             FROM message_recipients r
             JOIN messages m ON m.id = r.message_id
             WHERE m.conversation_id = ?",
        )
        .bind(conversation_id)
        .fetch_all(self.pool())
        .await?;

        self.assemble_messages(messages, deliveries)
    }

    /// The latest `window` messages of a conversation, oldest first,
    /// with their delivery rows, the transcript's initial bounded
    /// load. A client that would otherwise page an entire
    /// room into memory at startup only ever sees this window, and
    /// can request the full list on demand.
    ///
    /// * `conversation_id`: the room.
    /// * `window`: the maximum number of most recent messages.
    pub async fn list_messages_window(
        &self,
        conversation_id: &str,
        window: u32,
    ) -> Result<Vec<MessageView>> {
        if window == 0 {
            return Ok(Vec::new());
        }
        let messages = sqlx::query(
            "SELECT id, sender_id, content, created_at, execution_requested
             FROM (SELECT id, sender_id, content, created_at, execution_requested
                   FROM messages
                   WHERE conversation_id = ?
                   ORDER BY created_at DESC
                   LIMIT ?)
             ORDER BY created_at ASC",
        )
        .bind(conversation_id)
        .bind(window)
        .fetch_all(self.pool())
        .await?;

        // The window bounds the DELIVERY fetch too: recipient rows are
        // read for the SELECTED message ids only, so a long-lived room
        // with years of delivery history costs the window, not the whole
        // conversation. (The old conversation-wide fetch built a
        // per-message index for every historical row and then discarded
        // the out-of-window entries, unbounded work behind a bounded
        // API.) The exact selected ids are bound (not a second ORDER/LIMIT
        // projection), so a created_at tie can never fetch rows for a
        // message the outer query did not return. Chunked so a huge
        // window stays under SQLite's variable limit.
        let selected_ids: Vec<String> = messages.iter().map(|row| row.get("id")).collect();
        let mut deliveries: Vec<sqlx::sqlite::SqliteRow> = Vec::new();
        for chunk in selected_ids.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT message_id, peer_id, delivery_state
                 FROM message_recipients
                 WHERE message_id IN ({placeholders})"
            );
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
            for id in chunk {
                query = query.bind(id);
            }
            deliveries.extend(query.fetch_all(self.pool()).await?);
        }

        self.assemble_messages(messages, deliveries)
    }

    /// Joins delivery rows onto fetched message rows. The CALLER decides
    /// the delivery fetch's scope, the full-history list passes the
    /// conversation-wide rows, the bounded window passes only the rows
    /// for its selected ids, so no delivery row outside the caller's
    /// message set is ever materialized here.
    fn assemble_messages(
        &self,
        messages: Vec<sqlx::sqlite::SqliteRow>,
        deliveries: Vec<sqlx::sqlite::SqliteRow>,
    ) -> Result<Vec<MessageView>> {
        // One pass into a per-message index, then O(1) lookups: the
        // transcript assembly is O(M + R), not O(M × R), with large
        // rooms the quadratic filter made the view 15× slower.
        let mut deliveries_by_message: std::collections::HashMap<String, Vec<DeliveryView>> =
            std::collections::HashMap::new();
        for row in deliveries {
            deliveries_by_message
                .entry(row.get("message_id"))
                .or_default()
                .push(DeliveryView {
                    peer_id: row.get("peer_id"),
                    state: row.get("delivery_state"),
                });
        }

        Ok(messages
            .into_iter()
            .map(|m| {
                let id: String = m.get("id");
                let deliveries = deliveries_by_message.remove(&id).unwrap_or_default();
                MessageView {
                    id,
                    sender_id: m.get("sender_id"),
                    content: m.get("content"),
                    created_at: m.get("created_at"),
                    execution_requested: m.get("execution_requested"),
                    deliveries,
                }
            })
            .collect())
    }

    /// Lists a conversation's active moderation fences.
    ///
    /// * `conversation_id`: the conversation.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::StoreError::Db`] on failure.
    pub async fn conversation_fences(&self, conversation_id: &str) -> Result<Vec<crate::Fence>> {
        let rows = sqlx::query(
            "SELECT id, conversation_id, peer_id, kind, set_by, set_at, acked_at
             FROM fences
             WHERE conversation_id = ? AND active = 1
             ORDER BY set_at ASC",
        )
        .bind(conversation_id)
        .fetch_all(self.pool())
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| crate::Fence {
                id: r.get("id"),
                conversation_id: r.get("conversation_id"),
                peer_id: r.get("peer_id"),
                kind: r.get("kind"),
                set_by: r.get("set_by"),
                set_at: r.get("set_at"),
                acked_at: r.get("acked_at"),
            })
            .collect())
    }

    /// Lists attempts awaiting operator reconciliation.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::StoreError::Db`] on failure.
    pub async fn unknown_attempts(&self) -> Result<Vec<UnknownAttemptView>> {
        let rows = sqlx::query(
            "SELECT a.id AS attempt_id, a.intent_id, a.state, a.stop_reason,
                    a.claimed_at, a.cancel_requested,
                    i.message_id, i.recipient_id, m.conversation_id
             FROM attempts a
             JOIN execution_intents i ON i.id = a.intent_id
             JOIN messages m ON m.id = i.message_id
             WHERE a.state = 'unknown'
             ORDER BY a.claimed_at ASC",
        )
        .fetch_all(self.pool())
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| UnknownAttemptView {
                attempt_id: r.get("attempt_id"),
                intent_id: r.get("intent_id"),
                message_id: r.get("message_id"),
                recipient_id: r.get("recipient_id"),
                conversation_id: r.get("conversation_id"),
                stop_reason: r.get("stop_reason"),
                claimed_at: r.get("claimed_at"),
                cancel_requested: r.get::<i64, _>("cancel_requested") != 0,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::Store;
    use sqlx::Row;

    /// The single-get conversation query must drive on the primary
    /// key, never scan every room: the plan pin keeps it scoped.
    #[tokio::test]
    async fn conversation_view_plan_drives_on_the_primary_key() {
        let store = Store::open_in_memory("perf-plan-conversation")
            .await
            .unwrap();
        let plan: Vec<String> = sqlx::query(
            "EXPLAIN QUERY PLAN
             SELECT c.name, c.created_at, c.max_recipients, cm.peer_id
             FROM conversations c
             LEFT JOIN conversation_members cm ON cm.conversation_id = c.id
             WHERE c.id = 'room'",
        )
        .fetch_all(store.pool())
        .await
        .unwrap()
        .iter()
        .map(|row| row.get::<String, _>(3))
        .collect();
        let plan = plan.join("\n");
        assert!(
            !plan.contains("SCAN conversations"),
            "the single-get must drive on the primary key: {plan}"
        );
    }
}
