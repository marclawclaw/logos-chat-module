-- What an account made of a message since: edited or deleted. It counts only on
-- the account's own messages, and can come before the message itself.
CREATE TABLE revisions (
    convo_id     TEXT NOT NULL,
    message_id   TEXT NOT NULL,
    address      TEXT NOT NULL,
    is_deleted   INTEGER NOT NULL,
    at_ms        INTEGER NOT NULL,
    -- The new text, only until the message it is for is here, and until when to
    -- wait for that.
    pending_text TEXT,
    wait_until_ms INTEGER,
    -- The message shown in place of this one: itself, or the first of those that
    -- were deleted together.
    stand_in     TEXT NOT NULL,
    -- The id of the message of this installation that carried it.
    sent_as      TEXT,
    delivered    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (convo_id, message_id, address)
) WITHOUT ROWID;
CREATE INDEX revisions_by_carrier ON revisions (convo_id, sent_as);
-- How long messages of a conversation stay once they are read, 0 for ever, and
-- when somebody chose that.
CREATE TABLE timers (
    convo_id  TEXT PRIMARY KEY,
    seconds   INTEGER NOT NULL,
    set_at_ms INTEGER NOT NULL
) WITHOUT ROWID;
-- The messages that disappear. seq is that of message_store_messages, or of
-- typed_messages where is_typed is set.
CREATE TABLE disappearing (
    is_typed   INTEGER NOT NULL,
    seq        INTEGER NOT NULL,
    convo_id   TEXT NOT NULL,
    message_id TEXT,
    from_self  INTEGER NOT NULL,
    seconds    INTEGER NOT NULL,
    -- When it goes. NULL until it was read, or sent.
    at_ms      INTEGER,
    PRIMARY KEY (is_typed, seq)
) WITHOUT ROWID;
CREATE INDEX disappearing_by_message ON disappearing (convo_id, message_id);
CREATE INDEX disappearing_by_time ON disappearing (at_ms) WHERE at_ms IS NOT NULL;
