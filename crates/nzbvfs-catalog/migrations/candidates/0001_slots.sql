-- WI-4576: candidate sets. Applied only when `candidates.enabled` is on
-- (`Catalog::enable_candidates_schema`), never by the regular migrations, so
-- a catalogue that has never run with the flag on holds none of these tables.
--
-- A slot is one watchable thing and owns the library path. Its candidates are
-- ranked; exactly one ingested candidate is active, held as a single pointer
-- on the slot so a reader can never see zero or two.
CREATE TABLE candidate_slots (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('episode', 'movie')),
    title TEXT NOT NULL DEFAULT '',
    season INTEGER CHECK (season IS NULL OR season >= 0),
    episode INTEGER CHECK (episode IS NULL OR episode >= 0),
    active_candidate_id INTEGER REFERENCES candidates (id) ON DELETE SET NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE candidates (
    id INTEGER PRIMARY KEY,
    slot_id INTEGER NOT NULL REFERENCES candidate_slots (id) ON DELETE CASCADE,
    -- Explicit order inside the slot, lowest first; ties break by id.
    rank INTEGER NOT NULL CHECK (rank >= 0),
    kind TEXT NOT NULL CHECK (kind IN ('ingested', 'remembered')),
    release_name TEXT NOT NULL DEFAULT '',
    quality TEXT,
    size INTEGER CHECK (size IS NULL OR size >= 0),
    indexer TEXT,
    -- Ingested: the member the path resolves to. NULL once that member is gone.
    main_member_id INTEGER REFERENCES members (id) ON DELETE SET NULL,
    grabbed_at INTEGER,
    -- Remembered: the search result, kept for a later grab.
    guid TEXT,
    age_days INTEGER CHECK (age_days IS NULL OR age_days >= 0),
    demoted_at INTEGER,
    demote_reason TEXT,
    created_at INTEGER NOT NULL,
    CHECK (kind = 'ingested' OR main_member_id IS NULL),
    CHECK ((demoted_at IS NULL) = (demote_reason IS NULL))
);

CREATE INDEX candidates_slot_rank_idx ON candidates (slot_id, rank, id);

CREATE TABLE candidate_members (
    candidate_id INTEGER NOT NULL REFERENCES candidates (id) ON DELETE CASCADE,
    member_id INTEGER NOT NULL REFERENCES members (id) ON DELETE CASCADE,
    PRIMARY KEY (candidate_id, member_id)
);

-- The active candidate must belong to the slot and be ingested.
CREATE TRIGGER candidate_slots_active_belongs
BEFORE UPDATE OF active_candidate_id ON candidate_slots
WHEN NEW.active_candidate_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM candidates
    WHERE id = NEW.active_candidate_id AND slot_id = NEW.id AND kind = 'ingested')
BEGIN
    SELECT RAISE(ABORT, 'active candidate must be an ingested candidate of the slot');
END;
