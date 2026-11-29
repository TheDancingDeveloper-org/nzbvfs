-- WI-4953: the library import's tombstones and follow-new baseline (B4).
-- A title removed from the mirror set is kept here, so neither the import nor
-- follow-new adds it back. Like the other sync migrations this runs only with
-- the sync master flag on.
CREATE TABLE mirror_tombstone (
    arr TEXT NOT NULL CHECK (arr IN ('sonarr', 'radarr')),
    external_id INTEGER NOT NULL CHECK (external_id > 0),
    removed_at INTEGER NOT NULL,
    PRIMARY KEY (arr, external_id)
);

-- The baseline per arr: when the import first ran in apply mode, and the
-- external ids on disk at that moment. Follow-new adds only disk titles that
-- are not in the baseline, so it adds only titles that appeared after it.
CREATE TABLE mirror_baseline (
    arr TEXT PRIMARY KEY CHECK (arr IN ('sonarr', 'radarr')),
    run_at INTEGER NOT NULL
);

CREATE TABLE mirror_baseline_title (
    arr TEXT NOT NULL CHECK (arr IN ('sonarr', 'radarr')),
    external_id INTEGER NOT NULL CHECK (external_id > 0),
    PRIMARY KEY (arr, external_id)
);
