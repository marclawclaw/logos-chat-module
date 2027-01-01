-- Until when this account heard everything published for it, in milliseconds
-- since the Unix epoch. What came later and before the next start is fetched
-- from Store.
CREATE TABLE listened (
    id       INTEGER PRIMARY KEY CHECK (id = 0),
    until_ms INTEGER NOT NULL
);
-- The name the account's log gave it when it was last read, for a start without
-- the contact registry.
ALTER TABLE account ADD COLUMN display_name TEXT NOT NULL DEFAULT '';
