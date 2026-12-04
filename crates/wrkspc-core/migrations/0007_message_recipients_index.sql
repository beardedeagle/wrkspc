-- Index for the outbound leg's second query: recipients for the
-- pending message ids. Before this, the query scanned every
-- message_recipients row on each tick.
CREATE INDEX IF NOT EXISTS message_recipients_message ON message_recipients(message_id);
