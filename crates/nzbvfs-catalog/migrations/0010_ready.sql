-- WI-5512 (ED-1): the ready tree, fed by nzbvault's Ready API. A slot is one
-- playable title (a movie, or one episode) bound to one NZB; the tree is
-- slot -> nzb sha -> member. It is its own namespace, served by nzbvfs-http
-- under /ready, and never mixes with the SAB `members` rows.

-- One opened NZB: its bytes (for the archive password on a reopen) and the
-- layout that lets a restart serve it without asking NNTP anything. Shared by
-- every slot bound to the same NZB; removed when no slot references it.
CREATE TABLE ready_nzbs (
    sha256 TEXT PRIMARY KEY,
    nzb_blob BLOB NOT NULL,
    layout_json TEXT NOT NULL,
    release_name TEXT NOT NULL,
    opened_at INTEGER NOT NULL
);

-- One bound slot. `path` is relative to the ready root (`/Movies/...`,
-- `/TV/...`). `title_key` names the title the top directory belongs to, so two
-- different titles with the same display name get distinct directories.
CREATE TABLE ready_slots (
    slot TEXT PRIMARY KEY,
    path TEXT NOT NULL UNIQUE,
    title_key TEXT NOT NULL,
    release_id TEXT NOT NULL,
    nzb_sha256 TEXT NOT NULL REFERENCES ready_nzbs(sha256),
    member_index INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime INTEGER NOT NULL,
    binding_rev INTEGER NOT NULL
);
CREATE INDEX ready_slots_nzb ON ready_slots(nzb_sha256);

-- A binding that could not be published. A final failure (unrecoverable,
-- unusable NZB, no playable member) is remembered so a restart or a full
-- resync does not re-open it; a new binding for the slot (another sha or rev)
-- is tried afresh. A transient one (`retry` = 1: nzbvault or the provider did
-- not answer) keeps the item as JSON and is retried, across restarts too.
CREATE TABLE ready_failures (
    slot TEXT PRIMARY KEY,
    nzb_sha256 TEXT NOT NULL,
    binding_rev INTEGER NOT NULL,
    error TEXT NOT NULL,
    failed_at INTEGER NOT NULL,
    retry INTEGER NOT NULL DEFAULT 0,
    item_json TEXT
);

-- Where the sync stands: the last applied /ready/changes sequence. A single
-- row; absent until the first full sync completes.
CREATE TABLE ready_sync (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    seq INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
