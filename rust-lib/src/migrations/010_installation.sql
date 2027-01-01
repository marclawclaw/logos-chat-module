-- The key of the installation this profile runs as, so that the one whose state is
-- lost is revoked, and no other computer's. Empty in a profile made from a backup,
-- which has none yet, and NULL in one from before this was kept.
ALTER TABLE account ADD COLUMN installation BLOB;
