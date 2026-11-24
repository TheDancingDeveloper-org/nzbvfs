-- WI-4539: sync swap state. Applied only when the sync master flag is on
-- (`Catalog::enable_sync_schema`), never by the regular migrations, so a
-- catalogue that has never run with sync on holds no sync table.
-- One row per episode swap: the last step recorded as done. A restart, or the
-- flag going off and on, resumes at the step after it.
CREATE TABLE sync_swaps (
    series_key TEXT NOT NULL,
    season INTEGER NOT NULL CHECK (season >= 0),
    episode INTEGER NOT NULL CHECK (episode >= 0),
    direction TEXT NOT NULL CHECK (direction IN ('to_disk', 'to_nzb', 'fail_back')),
    step TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'done', 'cancelled')),
    last_error TEXT,
    started_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (series_key, season, episode)
);

CREATE INDEX sync_swaps_state_idx ON sync_swaps (state);
