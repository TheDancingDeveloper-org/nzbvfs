-- WI-4507: the backfill's completeness verdict. `member_health.state` gains
-- 'unrecoverable' (articles missing that the PAR2 set cannot rebuild) and a
-- `backfilled_at` column records which members the one-off backfill has
-- visited. SQLite cannot alter a CHECK, so the table is rebuilt.
CREATE TABLE member_health_new (
    member_id INTEGER PRIMARY KEY REFERENCES members (id) ON DELETE CASCADE,
    state TEXT NOT NULL CHECK (state IN ('unchecked', 'healthy', 'degraded', 'suspect', 'unplayable', 'unrecoverable')),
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
    reason TEXT,
    backfilled_at INTEGER
);

INSERT INTO member_health_new (
    member_id, state, checked_at, full_checked_at, next_due_at, next_full_at,
    segments_total, segments_missing, damaged_blocks, recovery_present,
    consecutive_bad, first_bad_at, clean_full_audits, first_clean_at, reason)
SELECT member_id, state, checked_at, full_checked_at, next_due_at, next_full_at,
    segments_total, segments_missing, damaged_blocks, recovery_present,
    consecutive_bad, first_bad_at, clean_full_audits, first_clean_at, reason
FROM member_health;

DROP TABLE member_health;
ALTER TABLE member_health_new RENAME TO member_health;

CREATE INDEX member_health_due_idx ON member_health (next_due_at);
CREATE INDEX member_health_full_idx ON member_health (next_full_at);
CREATE INDEX member_health_state_idx ON member_health (state);
CREATE INDEX member_health_checked_idx ON member_health (checked_at);
CREATE INDEX member_health_bad_idx ON member_health (first_bad_at);
