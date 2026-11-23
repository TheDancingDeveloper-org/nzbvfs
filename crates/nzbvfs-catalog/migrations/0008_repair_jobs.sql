-- WI-4531: background repairs a Degraded intake queued, recorded so a restart
-- can re-drive them and a failure carries a structured kind instead of only
-- free text. One row per release (nzo id): the article the repair starts at
-- and where the repair stands.
CREATE TABLE repair_jobs (
    nzo_id TEXT PRIMARY KEY,
    volume INTEGER NOT NULL CHECK (volume >= 0),
    segment INTEGER NOT NULL CHECK (segment >= 0),
    state TEXT NOT NULL CHECK (state IN ('queued', 'repaired', 'failed')),
    -- The failure kind (`RepairFailure::kind`, or `aborted`) when state is
    -- 'failed'; NULL otherwise.
    failure TEXT,
    detail TEXT,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    updated_at INTEGER NOT NULL
);

CREATE INDEX repair_jobs_state_idx ON repair_jobs (state);
