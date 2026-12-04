-- Query-plan indexes for the per-tick poll queries. Before these,
-- the outcome leg scanned a2a_tasks (terminal markers) and attempts
-- (terminal outcomes) in full on every tick, and the outbound leg
-- scanned messages in full because the host filter could not drive
-- the join. Each index turns the corresponding query into an
-- index-driven seek.
CREATE INDEX IF NOT EXISTS a2a_tasks_terminal ON a2a_tasks(terminal);
CREATE INDEX IF NOT EXISTS attempts_state ON attempts(state, terminal_at);
CREATE INDEX IF NOT EXISTS peers_host ON peers(host_id);
CREATE INDEX IF NOT EXISTS messages_sender ON messages(sender_id);
