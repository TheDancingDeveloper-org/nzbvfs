-- SABnzbd intake and history.
--
-- One release shares a `sab_nzo_id` across its member rows, so the API groups
-- by this column instead of keeping a second, in-memory job table. A history
-- delete that must not remove the published files only needs to hide the nzo:
-- the rows stay in place, and the file stays visible on the mount for Plex.
CREATE INDEX IF NOT EXISTS members_sab_nzo_idx ON members (sab_nzo_id);

CREATE TABLE sab_forgotten (
    nzo_id TEXT PRIMARY KEY NOT NULL,
    forgotten_at INTEGER NOT NULL
);
