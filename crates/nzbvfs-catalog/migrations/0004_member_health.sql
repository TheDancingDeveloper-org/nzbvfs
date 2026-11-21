-- Playability audit (WI-4449). One row per member the auditor has looked at.
--
-- The row follows its member: a rename keeps the member id, and an unlink
-- removes the member, which cascades to this row. The verdict columns are
-- what /api/health/members publishes (WI-4450).
CREATE TABLE member_health (
    member_id INTEGER PRIMARY KEY REFERENCES members (id) ON DELETE CASCADE,
    state TEXT NOT NULL CHECK (state IN ('unchecked', 'healthy', 'degraded', 'suspect', 'unplayable')),
    checked_at INTEGER,
    full_checked_at INTEGER,
    next_due_at INTEGER NOT NULL,
    next_full_at INTEGER NOT NULL,
    segments_total INTEGER NOT NULL DEFAULT 0 CHECK (segments_total >= 0),
    segments_missing INTEGER NOT NULL DEFAULT 0 CHECK (segments_missing >= 0),
    damaged_blocks INTEGER NOT NULL DEFAULT 0 CHECK (damaged_blocks >= 0),
    recovery_present INTEGER NOT NULL DEFAULT 0 CHECK (recovery_present >= 0),
    consecutive_bad INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_bad >= 0),
    first_bad_at INTEGER,
    clean_full_audits INTEGER NOT NULL DEFAULT 0 CHECK (clean_full_audits >= 0),
    first_clean_at INTEGER,
    reason TEXT
);

CREATE INDEX member_health_due_idx ON member_health (next_due_at);
CREATE INDEX member_health_full_idx ON member_health (next_full_at);
CREATE INDEX member_health_state_idx ON member_health (state);
CREATE INDEX member_health_checked_idx ON member_health (checked_at);
CREATE INDEX member_health_bad_idx ON member_health (first_bad_at);

-- The circuit breaker's latch: at most one row. Present means tripped; a
-- person clears it.
CREATE TABLE audit_breaker (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    tripped_at INTEGER NOT NULL
);
