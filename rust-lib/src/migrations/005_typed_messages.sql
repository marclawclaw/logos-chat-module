-- Messages of a content type other than text, apart from the chat history that
-- get_messages reads. AUTOINCREMENT, so a reader's seq never names another one.
CREATE TABLE typed_messages (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id             TEXT NOT NULL,
    convo_id            TEXT NOT NULL,
    from_self           INTEGER NOT NULL,
    sender_account      TEXT,
    sender_installation TEXT,
    message_id          TEXT,
    timestamp_ms        INTEGER NOT NULL,
    -- The message-types envelope, as it was sent.
    content             BLOB NOT NULL,
    delivered           INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX typed_messages_by_chat ON typed_messages (chat_id, seq);
CREATE INDEX typed_messages_by_id ON typed_messages (convo_id, message_id);
