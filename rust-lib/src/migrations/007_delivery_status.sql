-- The sent messages that the network has not taken: still being sent, or failed.
-- One that is not here was sent.
CREATE TABLE unsent (
    convo_id   TEXT NOT NULL,
    message_id TEXT NOT NULL,
    failed     INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (convo_id, message_id)
) WITHOUT ROWID;
-- The accounts known to have received a sent message.
CREATE TABLE deliveries (
    convo_id   TEXT NOT NULL,
    message_id TEXT NOT NULL,
    address    TEXT NOT NULL,
    PRIMARY KEY (convo_id, message_id, address)
) WITHOUT ROWID;
