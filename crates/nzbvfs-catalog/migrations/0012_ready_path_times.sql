-- GH-167: a published path keeps its Last-Modified. The ready tree's mtime was
-- whatever the feed said at each bind, so a re-bind, a slot refresh or a
-- failover to a standby moved it and Plex re-analysed every file it already
-- knew. One row per path keeps the time the path's current content was first
-- published, with that content's identity; a bind of the same content reuses
-- it, a bind of other content replaces it once. Rows outlive their slot, so
-- an unbind and a later bind of the same content keeps the time too.
CREATE TABLE ready_path_times (
    path TEXT PRIMARY KEY,
    nzb_sha256 TEXT NOT NULL,
    member_index INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime INTEGER NOT NULL
);

-- Freeze what is published now, so the first run of this build does not move
-- any mtime.
INSERT INTO ready_path_times (path, nzb_sha256, member_index, size, mtime)
SELECT path, nzb_sha256, member_index, size, mtime FROM ready_slots;
