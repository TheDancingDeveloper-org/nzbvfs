-- WI-4540: what a swap needs to resume (the episode and file ids, the re-grab
-- deadline, the outcome), the 30-day episode lock, and the daily start count.
-- Like 0001 this runs only with the sync master flag on.
ALTER TABLE sync_swaps ADD COLUMN ctx TEXT NOT NULL DEFAULT '{}';

CREATE TABLE sync_locks (
    series_key TEXT NOT NULL,
    season INTEGER NOT NULL CHECK (season >= 0),
    episode INTEGER NOT NULL CHECK (episode >= 0),
    locked_until INTEGER NOT NULL,
    PRIMARY KEY (series_key, season, episode)
);

CREATE TABLE sync_swap_starts (
    day INTEGER NOT NULL,
    direction TEXT NOT NULL,
    count INTEGER NOT NULL CHECK (count >= 0),
    PRIMARY KEY (day, direction)
);
