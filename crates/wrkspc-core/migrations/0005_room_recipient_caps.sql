-- Per-room recipient caps: every conversation carries the ceiling on
-- the number of distinct recipients a single post in it may target (an
-- explicit directed list or the implied whole-room fan-out), chosen by
-- the operator at creation between 1 and the system ceiling
-- (SYSTEM_MAX_ROOM_RECIPIENTS, 1024). Rows created before this
-- migration, and rooms created without an explicit cap, default to the
-- ceiling, so no pre-existing room gains a tighter limit.
ALTER TABLE conversations
    ADD COLUMN max_recipients INTEGER NOT NULL DEFAULT 1024
    CHECK (max_recipients BETWEEN 1 AND 1024);
