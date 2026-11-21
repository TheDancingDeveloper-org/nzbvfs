-- Rows a startup rebind dropped because two rows became the same path once the
-- host mount prefix was stripped. One row per dropped member, written once:
-- the dropped member no longer exists, so a later boot cannot record it again.
CREATE TABLE rebind_conflicts (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL,
    kept_member_id INTEGER NOT NULL,
    dropped_member_id INTEGER NOT NULL,
    recorded_at INTEGER NOT NULL
);
