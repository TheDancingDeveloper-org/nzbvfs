//! Persistence for the playability auditor: the `member_health` rows and the
//! circuit breaker's latch. The decisions are made in `nzbvfs_engine::audit`;
//! this file only reads and writes them.

use nzbvfs_engine::Layout;
use nzbvfs_engine::audit::{AuditStore, BackfillDue, Due, Health, HealthState, Job};
use rusqlite::{Row, params};

use crate::catalog::Catalog;
use crate::error::{CatalogError, Result};

const HEALTH_COLUMNS: &str = "h.state, h.checked_at, h.full_checked_at, h.next_due_at,
    h.next_full_at, h.segments_total, h.segments_missing, h.damaged_blocks,
    h.recovery_present, h.consecutive_bad, h.first_bad_at, h.clean_full_audits,
    h.first_clean_at, h.reason";

fn count(value: i64, what: &str) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Integer,
            format!("negative {what}").into(),
        )
    })
}

/// A `member_health` row starting at column `base`, or `None` when the left
/// join found no row.
fn read_health(row: &Row<'_>, base: usize) -> rusqlite::Result<Option<Health>> {
    let Some(state) = row.get::<_, Option<String>>(base)? else {
        return Ok(None);
    };
    let state = HealthState::parse(&state).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            base,
            rusqlite::types::Type::Text,
            format!("unknown health state {state:?}").into(),
        )
    })?;
    let consecutive_bad: i64 = row.get(base + 9)?;
    let clean: i64 = row.get(base + 11)?;
    Ok(Some(Health {
        state,
        checked_at: row.get(base + 1)?,
        full_checked_at: row.get(base + 2)?,
        next_due_at: row.get(base + 3)?,
        next_full_at: row.get(base + 4)?,
        segments_total: count(row.get(base + 5)?, "segments_total")?,
        segments_missing: count(row.get(base + 6)?, "segments_missing")?,
        damaged_blocks: count(row.get(base + 7)?, "damaged_blocks")?,
        recovery_present: count(row.get(base + 8)?, "recovery_present")?,
        consecutive_bad: u32::try_from(consecutive_bad).unwrap_or(u32::MAX),
        first_bad_at: row.get(base + 10)?,
        clean_full_audits: u32::try_from(clean).unwrap_or(u32::MAX),
        first_clean_at: row.get(base + 12)?,
        reason: row.get(base + 13)?,
    }))
}

/// One ready title in the library list.
#[derive(Clone, Debug)]
pub struct LibraryRow {
    pub id: i64,
    pub path: String,
    pub size: u64,
    pub nzo_id: Option<String>,
    pub health: Option<Health>,
}

fn text(error: CatalogError) -> String {
    error.to_string()
}

impl Catalog {
    /// The auditor's row for one member, if it has been checked.
    pub fn member_health(&self, member_id: i64) -> Result<Option<Health>> {
        let connection = self.lock()?;
        let sql = format!("SELECT {HEALTH_COLUMNS} FROM member_health h WHERE h.member_id = ?1");
        let mut statement = connection.prepare(&sql)?;
        let mut rows = statement.query([member_id])?;
        match rows.next()? {
            Some(row) => Ok(read_health(row, 0)?),
            None => Ok(None),
        }
    }

    /// Clear the circuit breaker's latch after a person has looked at why it
    /// tripped. Until then no new unplayable verdict is published.
    pub fn reset_audit_breaker(&self) -> Result<()> {
        let connection = self.lock()?;
        connection.execute("DELETE FROM audit_breaker", [])?;
        Ok(())
    }

    /// Whether the circuit breaker is latched.
    pub fn audit_tripped(&self) -> Result<bool> {
        let connection = self.lock()?;
        let tripped: i64 =
            connection.query_row("SELECT COUNT(*) FROM audit_breaker", [], |row| row.get(0))?;
        Ok(tripped > 0)
    }

    /// Every member that has an audit row, with its absolute-to-catalogue
    /// path, optionally filtered to one health state and to rows checked at
    /// or after `since` (unix seconds). Sorted by path.
    pub fn published_health(
        &self,
        state: Option<&str>,
        since: Option<i64>,
    ) -> Result<Vec<(String, String, Health)>> {
        let connection = self.lock()?;
        let sql = format!(
            "SELECT m.path, m.release_name, {HEALTH_COLUMNS}
             FROM members m
             JOIN member_health h ON h.member_id = m.id
             WHERE h.state <> 'unchecked'
               AND (?1 IS NULL OR h.state = ?1)
               AND (?2 IS NULL OR h.checked_at >= ?2)
             ORDER BY m.path"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params![state, since], |row| {
            let path: String = row.get(0)?;
            let release = release_of_row(&path, row.get(1)?);
            let health = read_health(row, 2)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            Ok((path, release, health))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(CatalogError::from)
    }

    /// Ready members for the status API's library list, newest id first,
    /// optionally filtered to one health state (`unchecked` also matches a
    /// member with no audit row). Returns the page and the filtered total.
    pub fn library_page(
        &self,
        state: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<(Vec<LibraryRow>, u64)> {
        let connection = self.lock()?;
        let filter = "m.state = 'ready' AND (?1 IS NULL
             OR (?1 = 'unchecked' AND (h.member_id IS NULL OR h.state = 'unchecked'))
             OR h.state = ?1)";
        let total: i64 = connection.query_row(
            &format!(
                "SELECT COUNT(*) FROM members m
                 LEFT JOIN member_health h ON h.member_id = m.id WHERE {filter}"
            ),
            params![state],
            |row| row.get(0),
        )?;
        let sql = format!(
            "SELECT m.id, m.path, m.size, m.sab_nzo_id, {HEALTH_COLUMNS}
             FROM members m LEFT JOIN member_health h ON h.member_id = m.id
             WHERE {filter} ORDER BY m.id DESC LIMIT ?2 OFFSET ?3"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params![state, limit, offset], |row| {
            Ok(LibraryRow {
                id: row.get(0)?,
                path: row.get(1)?,
                size: u64::try_from(row.get::<_, i64>(2)?).unwrap_or(0),
                nzo_id: row.get(3)?,
                health: read_health(row, 4)?,
            })
        })?;
        let rows = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(CatalogError::from)?;
        Ok((rows, total.max(0) as u64))
    }

    /// How many audited members sit in each health state. States with no
    /// member are reported as zero, so the set is always complete.
    pub fn health_state_counts(&self) -> Result<Vec<(&'static str, u64)>> {
        let connection = self.lock()?;
        let mut statement =
            connection.prepare("SELECT state, COUNT(*) FROM member_health GROUP BY state")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        let mut counts = Vec::new();
        for state in [
            "unchecked",
            "healthy",
            "degraded",
            "suspect",
            "unplayable",
            "unrecoverable",
        ] {
            counts.push((state, 0u64));
        }
        for row in rows {
            let (state, count) = row?;
            if let Some(slot) = counts.iter_mut().find(|(name, _)| *name == state) {
                slot.1 = u64::try_from(count).unwrap_or(0);
            }
        }
        Ok(counts)
    }

    /// Audit coverage (WI-4507): ready members that have an audit record
    /// (a recorded check), and all ready members.
    pub fn audit_coverage(&self) -> Result<(u64, u64)> {
        let connection = self.lock()?;
        let (audited, total): (i64, i64) = connection.query_row(
            "SELECT COALESCE(SUM(h.checked_at IS NOT NULL), 0), COUNT(*)
             FROM members m LEFT JOIN member_health h ON h.member_id = m.id
             WHERE m.state = 'ready'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok((audited.max(0) as u64, total.max(0) as u64))
    }

    /// Ready members due for an audit at `now` (WI-4507): the auditor's queue.
    pub fn audit_queue_len(&self, now: i64) -> Result<u64> {
        let connection = self.lock()?;
        let n: i64 = connection.query_row(
            "SELECT COUNT(*) FROM members m
             LEFT JOIN member_health h ON h.member_id = m.id
             WHERE m.state = 'ready'
               AND (h.member_id IS NULL OR h.next_due_at <= ?1 OR h.next_full_at <= ?1)",
            [now],
            |row| row.get(0),
        )?;
        Ok(n.max(0) as u64)
    }

    /// A playback read ended in a missing article (WI-4450). The member
    /// becomes `suspect` (an `unplayable` verdict stays until two full audits
    /// settle it) and is due now for a full audit. Returns false when the
    /// member is gone, so there is nothing to mark.
    pub fn mark_suspect(&self, member_id: i64, now: i64, reason: &str) -> Result<bool> {
        let connection = self.lock()?;
        let changed = connection.execute(
            "INSERT INTO member_health (
                member_id, state, checked_at, full_checked_at, next_due_at, next_full_at, reason)
             SELECT ?1, 'suspect', NULL, NULL, ?2, ?2, ?3
             WHERE EXISTS (SELECT 1 FROM members WHERE id = ?1)
             ON CONFLICT (member_id) DO UPDATE SET
                state = CASE WHEN member_health.state = 'unplayable'
                             THEN member_health.state ELSE 'suspect' END,
                next_due_at = excluded.next_due_at,
                next_full_at = excluded.next_full_at,
                reason = excluded.reason",
            params![member_id, now, reason],
        )?;
        Ok(changed > 0)
    }
}

impl AuditStore for Catalog {
    fn due(&self, now: i64, limit: usize) -> std::result::Result<Vec<Due>, String> {
        let connection = self.lock().map_err(text)?;
        let sql = format!(
            "SELECT m.id, m.member_index, m.layout_json, m.path, m.release_name, {HEALTH_COLUMNS}
             FROM members m
             LEFT JOIN member_health h ON h.member_id = m.id
             WHERE m.state = 'ready'
               AND (h.member_id IS NULL OR h.next_due_at <= ?1 OR h.next_full_at <= ?1)
             ORDER BY (h.checked_at IS NOT NULL), COALESCE(h.checked_at, 0),
                      COALESCE(h.next_full_at, 0), COALESCE(h.next_due_at, 0), m.id
             LIMIT ?2"
        );
        let mut statement = connection.prepare(&sql).map_err(|e| e.to_string())?;
        let rows = statement
            .query_map(params![now, limit as i64], |row| {
                let member_id: i64 = row.get(0)?;
                let member_index: i64 = row.get(1)?;
                let layout_json: Option<String> = row.get(2)?;
                let path: String = row.get(3)?;
                let release = release_of_row(&path, row.get(4)?);
                let health = read_health(row, 5)?.unwrap_or_else(Health::unchecked);
                Ok((member_id, member_index, layout_json, release, health))
            })
            .map_err(|e| e.to_string())?;

        let mut due = Vec::new();
        for row in rows {
            let (member_id, member_index, layout_json, release, health) =
                row.map_err(|e| e.to_string())?;
            let Some(json) = layout_json else { continue };
            let layout = Layout::from_json(&json).map_err(|e| e.to_string())?;
            let Ok(member_index) = usize::try_from(member_index) else {
                continue;
            };
            // A layout that no longer matches its row cannot be audited; skip
            // it so it does not hold up the batch.
            let Some(job) = Job::for_member(&layout, member_index) else {
                continue;
            };
            due.push(Due {
                member_id,
                job,
                health,
                release,
            });
        }
        Ok(due)
    }

    fn save(&self, member_id: i64, health: &Health) -> std::result::Result<(), String> {
        let connection = self.lock().map_err(text)?;
        // A member unlinked while it was being audited has no row to write.
        connection
            .execute(
                "INSERT INTO member_health (
                    member_id, state, checked_at, full_checked_at, next_due_at, next_full_at,
                    segments_total, segments_missing, damaged_blocks, recovery_present,
                    consecutive_bad, first_bad_at, clean_full_audits, first_clean_at, reason)
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15
                 WHERE EXISTS (SELECT 1 FROM members WHERE id = ?1)
                 ON CONFLICT (member_id) DO UPDATE SET
                    state = excluded.state,
                    checked_at = excluded.checked_at,
                    full_checked_at = excluded.full_checked_at,
                    next_due_at = excluded.next_due_at,
                    next_full_at = excluded.next_full_at,
                    segments_total = excluded.segments_total,
                    segments_missing = excluded.segments_missing,
                    damaged_blocks = excluded.damaged_blocks,
                    recovery_present = excluded.recovery_present,
                    consecutive_bad = excluded.consecutive_bad,
                    first_bad_at = excluded.first_bad_at,
                    clean_full_audits = excluded.clean_full_audits,
                    first_clean_at = excluded.first_clean_at,
                    reason = excluded.reason",
                params![
                    member_id,
                    health.state.as_str(),
                    health.checked_at,
                    health.full_checked_at,
                    health.next_due_at,
                    health.next_full_at,
                    health.segments_total as i64,
                    health.segments_missing as i64,
                    health.damaged_blocks as i64,
                    health.recovery_present as i64,
                    health.consecutive_bad as i64,
                    health.first_bad_at,
                    health.clean_full_audits as i64,
                    health.first_clean_at,
                    health.reason,
                ],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn audited_since(&self, since: i64) -> std::result::Result<u64, String> {
        let connection = self.lock().map_err(text)?;
        let n: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM member_health WHERE checked_at >= ?1",
                [since],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        Ok(n as u64)
    }

    fn newly_bad_since(&self, since: i64) -> std::result::Result<u64, String> {
        let connection = self.lock().map_err(text)?;
        let n: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM member_health WHERE first_bad_at >= ?1",
                [since],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        Ok(n as u64)
    }

    fn breaker_tripped(&self) -> std::result::Result<bool, String> {
        let connection = self.lock().map_err(text)?;
        let n: i64 = connection
            .query_row("SELECT COUNT(*) FROM audit_breaker", [], |row| row.get(0))
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    fn backfill_due(&self, limit: usize) -> std::result::Result<Vec<BackfillDue>, String> {
        let connection = self.lock().map_err(text)?;
        let sql = format!(
            "SELECT m.id, m.layout_json, m.path, m.release_name, {HEALTH_COLUMNS}
             FROM members m
             LEFT JOIN member_health h ON h.member_id = m.id
             WHERE m.state = 'ready' AND h.backfilled_at IS NULL
             ORDER BY (h.checked_at IS NOT NULL), COALESCE(h.checked_at, 0), m.id
             LIMIT ?1"
        );
        let mut statement = connection.prepare(&sql).map_err(|e| e.to_string())?;
        let rows = statement
            .query_map(params![limit as i64], |row| {
                let member_id: i64 = row.get(0)?;
                let layout_json: Option<String> = row.get(1)?;
                let path: String = row.get(2)?;
                let release = release_of_row(&path, row.get(3)?);
                let health = read_health(row, 4)?.unwrap_or_else(Health::unchecked);
                Ok((member_id, layout_json, release, health))
            })
            .map_err(|e| e.to_string())?;
        let mut due = Vec::new();
        for row in rows {
            let (member_id, layout_json, release, health) = row.map_err(|e| e.to_string())?;
            let Some(json) = layout_json else { continue };
            let Ok(layout) = Layout::from_json(&json) else {
                continue;
            };
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            std::hash::Hash::hash(&json, &mut hasher);
            due.push(BackfillDue {
                member_id,
                layout,
                layout_key: std::hash::Hasher::finish(&hasher),
                health,
                release,
            });
        }
        Ok(due)
    }

    fn save_backfill(
        &self,
        member_id: i64,
        health: &Health,
        now: i64,
    ) -> std::result::Result<(), String> {
        self.save(member_id, health)?;
        let connection = self.lock().map_err(text)?;
        connection
            .execute(
                "UPDATE member_health SET backfilled_at = ?2 WHERE member_id = ?1",
                params![member_id, now],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn trip_breaker(&self, now: i64) -> std::result::Result<(), String> {
        let connection = self.lock().map_err(text)?;
        connection
            .execute(
                "INSERT OR IGNORE INTO audit_breaker (id, tripped_at) VALUES (1, ?1)",
                [now],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}

/// The release a member row belongs to: its stored SAB name (WI-4486), or the
/// directory above the file for rows written before the name was stored.
fn release_of_row(path: &str, stored: Option<String>) -> String {
    match stored.filter(|name| !name.is_empty()) {
        Some(name) => name,
        None => crate::model::release_dir_name(path),
    }
}
