-- WI-4552: GUI-edited settings. A value set by environment or config file
-- wins over this table; the app runs with the table empty.
CREATE TABLE settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
