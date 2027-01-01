-- The last word of each account on each emoji on a message. One taken back is
-- kept, so that an older one arriving late doesn't bring it back.
CREATE TABLE reactions (
    convo_id   TEXT NOT NULL,
    message_id TEXT NOT NULL,
    address    TEXT NOT NULL,
    emoji      TEXT NOT NULL,
    is_on      INTEGER NOT NULL,
    at_ms      INTEGER NOT NULL,
    PRIMARY KEY (convo_id, message_id, address, emoji)
) WITHOUT ROWID;
