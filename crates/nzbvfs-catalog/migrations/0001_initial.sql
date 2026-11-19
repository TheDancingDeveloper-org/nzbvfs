CREATE TABLE members (
    id INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE,
    nzb_blob BLOB NOT NULL CHECK (length(nzb_blob) > 0),
    member_index INTEGER NOT NULL CHECK (member_index >= 0),
    size INTEGER NOT NULL CHECK (size >= 0),
    mtime INTEGER NOT NULL,
    layout_json TEXT,
    state TEXT NOT NULL CHECK (state IN ('pending', 'ready', 'failed')),
    sab_nzo_id TEXT,
    category TEXT,
    error TEXT,
    CHECK ((state = 'ready') = (layout_json IS NOT NULL)),
    CHECK (state <> 'failed' OR (error IS NOT NULL AND length(trim(error)) > 0)),
    CHECK (state <> 'ready' OR error IS NULL),
    CHECK (state <> 'pending' OR error IS NULL)
);

CREATE INDEX members_state_idx ON members (state);

-- Only explicit directories live here: root and `mkdir`. Every other
-- directory is derived from the paths of ready members.
CREATE TABLE directories (
    path TEXT PRIMARY KEY,
    mtime INTEGER NOT NULL
);

INSERT INTO directories (path, mtime) VALUES ('/', 0);

-- A member and a directory may not share a path. `members.path`'s UNIQUE and
-- this table's PRIMARY KEY enforce uniqueness within each namespace; these
-- triggers enforce it across both, so no caller can bypass it.
CREATE TRIGGER members_path_is_directory
BEFORE INSERT ON members
WHEN EXISTS (SELECT 1 FROM directories WHERE path = NEW.path)
BEGIN
    SELECT RAISE(ABORT, 'catalogue path is already a directory');
END;

CREATE TRIGGER members_path_is_directory_on_update
BEFORE UPDATE OF path ON members
WHEN EXISTS (SELECT 1 FROM directories WHERE path = NEW.path)
BEGIN
    SELECT RAISE(ABORT, 'catalogue path is already a directory');
END;

CREATE TRIGGER directories_path_is_member
BEFORE INSERT ON directories
WHEN EXISTS (SELECT 1 FROM members WHERE path = NEW.path)
BEGIN
    SELECT RAISE(ABORT, 'catalogue path is already a member');
END;

CREATE TRIGGER directories_path_is_member_on_update
BEFORE UPDATE OF path ON directories
WHEN EXISTS (SELECT 1 FROM members WHERE path = NEW.path)
BEGIN
    SELECT RAISE(ABORT, 'catalogue path is already a member');
END;
