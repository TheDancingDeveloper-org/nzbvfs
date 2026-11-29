-- WI-4940: the library import's mirror set (design library-import-2026-11-29,
-- L2 and I2). One row per title the import added to the nzb arr. The planner
-- skips these titles, so the one-owner rule does not unmonitor them. Like the
-- other sync migrations this runs only with the sync master flag on.
CREATE TABLE mirror_item (
    arr TEXT NOT NULL CHECK (arr IN ('sonarr', 'radarr')),
    external_source TEXT NOT NULL CHECK (external_source IN ('tvdb', 'tmdb')),
    external_id INTEGER NOT NULL CHECK (external_id > 0),
    nzb_arr_id INTEGER NOT NULL CHECK (nzb_arr_id > 0),
    state TEXT NOT NULL CHECK (state IN ('added', 'searched', 'blocked')),
    block_reason TEXT,
    added_at INTEGER NOT NULL,
    searched_at INTEGER,
    PRIMARY KEY (arr, external_id),
    CHECK ((arr = 'sonarr' AND external_source = 'tvdb')
        OR (arr = 'radarr' AND external_source = 'tmdb')),
    CHECK (state <> 'blocked' OR block_reason IS NOT NULL)
);

CREATE INDEX mirror_item_pending_idx ON mirror_item (arr, state, added_at);

-- Searches started per arr on each UTC day (`day` = unix seconds / 86400),
-- for the daily cap. Kept apart from mirror_item so removing a title does not
-- give back a search that already ran.
CREATE TABLE mirror_search_day (
    day INTEGER NOT NULL,
    arr TEXT NOT NULL CHECK (arr IN ('sonarr', 'radarr')),
    count INTEGER NOT NULL CHECK (count >= 0),
    PRIMARY KEY (day, arr)
);
