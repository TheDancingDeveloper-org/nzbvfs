//! The library import's mirror set (WI-4940, design library-import-2026-11-29
//! L2 and I2): the titles the import added to an nzb arr, which the ownership
//! planner skips, and the per-UTC-day search count that the daily cap reads.
//!
//! The tables exist only after [`Catalog::enable_sync_schema`], as for the
//! other sync state.

use std::collections::HashSet;

use rusqlite::{OptionalExtension, Row, params};

use crate::catalog::Catalog;
use crate::error::Result;

/// Which nzb arr holds the mirrored title.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MirrorArr {
    Sonarr,
    Radarr,
}

impl MirrorArr {
    pub fn as_str(self) -> &'static str {
        match self {
            MirrorArr::Sonarr => "sonarr",
            MirrorArr::Radarr => "radarr",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "sonarr" => Some(MirrorArr::Sonarr),
            "radarr" => Some(MirrorArr::Radarr),
            _ => None,
        }
    }
}

/// The id kind of a title: tvdb for Sonarr, tmdb for Radarr.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalSource {
    Tvdb,
    Tmdb,
}

impl ExternalSource {
    pub fn as_str(self) -> &'static str {
        match self {
            ExternalSource::Tvdb => "tvdb",
            ExternalSource::Tmdb => "tmdb",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "tvdb" => Some(ExternalSource::Tvdb),
            "tmdb" => Some(ExternalSource::Tmdb),
            _ => None,
        }
    }
}

/// Where a mirrored title stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MirrorState {
    /// Added to the nzb arr, not yet searched.
    Added,
    Searched,
    Blocked,
}

impl MirrorState {
    pub fn as_str(self) -> &'static str {
        match self {
            MirrorState::Added => "added",
            MirrorState::Searched => "searched",
            MirrorState::Blocked => "blocked",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "added" => Some(MirrorState::Added),
            "searched" => Some(MirrorState::Searched),
            "blocked" => Some(MirrorState::Blocked),
            _ => None,
        }
    }
}

/// One title in the mirror set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MirrorItem {
    pub arr: MirrorArr,
    pub external_source: ExternalSource,
    pub external_id: u32,
    pub nzb_arr_id: u32,
    pub state: MirrorState,
    pub block_reason: Option<String>,
    pub added_at: i64,
    pub searched_at: Option<i64>,
}

impl Catalog {
    /// Record a title the import has added to `arr` as `nzb_arr_id`. Idempotent
    /// on (arr, external id): an existing row is left as it is, including its
    /// state and its original `nzb_arr_id`. Returns true when a row was added.
    pub fn add_mirror_item(
        &self,
        arr: MirrorArr,
        source: ExternalSource,
        external_id: u32,
        nzb_arr_id: u32,
        now: i64,
    ) -> Result<bool> {
        let connection = self.lock()?;
        // `ON CONFLICT ... DO NOTHING`, not `OR IGNORE`: OR IGNORE would also
        // skip a row that fails the schema's CHECK (a tmdb id on Sonarr) without
        // an error.
        let changed = connection.execute(
            "INSERT INTO mirror_item
             (arr, external_source, external_id, nzb_arr_id, state, added_at)
             VALUES (?1, ?2, ?3, ?4, 'added', ?5)
             ON CONFLICT (arr, external_id) DO NOTHING",
            params![arr.as_str(), source.as_str(), external_id, nzb_arr_id, now],
        )?;
        Ok(changed > 0)
    }

    /// Titles of `arr` still waiting for their search, oldest first (by
    /// `added_at`, then insertion order), at most `limit`.
    pub fn pending_mirror_items(&self, arr: MirrorArr, limit: u32) -> Result<Vec<MirrorItem>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT arr, external_source, external_id, nzb_arr_id, state, block_reason,
                    added_at, searched_at
             FROM mirror_item
             WHERE arr = ?1 AND state = 'added'
             ORDER BY added_at, rowid
             LIMIT ?2",
        )?;
        let rows = statement
            .query_map(params![arr.as_str(), limit], read_item)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Mark a pending title as searched and count the search against its UTC
    /// day. Returns false, and counts nothing, when the title is not pending
    /// (unknown, already searched, or blocked).
    pub fn mark_mirror_searched(&self, arr: MirrorArr, external_id: u32, now: i64) -> Result<bool> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        let changed = tx.execute(
            "UPDATE mirror_item SET state = 'searched', searched_at = ?3
             WHERE arr = ?1 AND external_id = ?2 AND state = 'added'",
            params![arr.as_str(), external_id, now],
        )?;
        if changed > 0 {
            tx.execute(
                "INSERT INTO mirror_search_day (day, arr, count) VALUES (?1, ?2, 1)
                 ON CONFLICT (day, arr) DO UPDATE SET count = count + 1",
                params![now.div_euclid(86_400), arr.as_str()],
            )?;
        }
        tx.commit()?;
        Ok(changed > 0)
    }

    /// Drop a title from the mirror set. Its ownership goes back to the normal
    /// one-owner rule on the next cycle. The title gets a tombstone, so the
    /// import and follow-new never add it back (WI-4953). Returns true when a
    /// row was removed.
    pub fn remove_mirror_item(&self, arr: MirrorArr, external_id: u32) -> Result<bool> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        let changed = tx.execute(
            "DELETE FROM mirror_item WHERE arr = ?1 AND external_id = ?2",
            params![arr.as_str(), external_id],
        )?;
        if changed > 0 {
            tx.execute(
                "INSERT INTO mirror_tombstone (arr, external_id, removed_at)
                 VALUES (?1, ?2, CAST(strftime('%s', 'now') AS INTEGER))
                 ON CONFLICT (arr, external_id) DO NOTHING",
                params![arr.as_str(), external_id],
            )?;
        }
        tx.commit()?;
        Ok(changed > 0)
    }

    /// Whether the title was removed from the mirror set and must stay out.
    pub fn is_tombstoned(&self, arr: MirrorArr, external_id: u32) -> Result<bool> {
        let connection = self.lock()?;
        let found = connection
            .query_row(
                "SELECT 1 FROM mirror_tombstone WHERE arr = ?1 AND external_id = ?2",
                params![arr.as_str(), external_id],
                |_| Ok(()),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Record the import baseline for `arr`: the time and the external ids on
    /// disk. Only the first call stores it; later calls change nothing and
    /// return false. Follow-new reads it to tell titles that appeared later.
    pub fn establish_import_baseline(
        &self,
        arr: MirrorArr,
        disk_ids: &[u32],
        now: i64,
    ) -> Result<bool> {
        let mut connection = self.lock()?;
        let tx = connection.transaction()?;
        let changed = tx.execute(
            "INSERT INTO mirror_baseline (arr, run_at) VALUES (?1, ?2)
             ON CONFLICT (arr) DO NOTHING",
            params![arr.as_str(), now],
        )?;
        if changed > 0 {
            for id in disk_ids {
                tx.execute(
                    "INSERT INTO mirror_baseline_title (arr, external_id) VALUES (?1, ?2)
                     ON CONFLICT (arr, external_id) DO NOTHING",
                    params![arr.as_str(), id],
                )?;
            }
        }
        tx.commit()?;
        Ok(changed > 0)
    }

    /// The external ids on disk when the import baseline was set, or `None`
    /// when no import has run in apply mode for `arr` yet.
    pub fn import_baseline_ids(&self, arr: MirrorArr) -> Result<Option<HashSet<u32>>> {
        let connection = self.lock()?;
        let run = connection
            .query_row(
                "SELECT run_at FROM mirror_baseline WHERE arr = ?1",
                params![arr.as_str()],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        if run.is_none() {
            return Ok(None);
        }
        let mut statement =
            connection.prepare("SELECT external_id FROM mirror_baseline_title WHERE arr = ?1")?;
        let ids = statement
            .query_map(params![arr.as_str()], |row| row.get::<_, u32>(0))?
            .collect::<std::result::Result<HashSet<_>, _>>()?;
        Ok(Some(ids))
    }

    /// Whether the title is in the mirror set, whatever its state.
    pub fn is_mirrored(&self, arr: MirrorArr, external_id: u32) -> Result<bool> {
        let connection = self.lock()?;
        let found = connection
            .query_row(
                "SELECT 1 FROM mirror_item WHERE arr = ?1 AND external_id = ?2",
                params![arr.as_str(), external_id],
                |_| Ok(()),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Searches started for `arr` on the UTC day containing `now`.
    pub fn mirror_searches_today(&self, arr: MirrorArr, now: i64) -> Result<u32> {
        let connection = self.lock()?;
        let count = connection
            .query_row(
                "SELECT count FROM mirror_search_day WHERE day = ?1 AND arr = ?2",
                params![now.div_euclid(86_400), arr.as_str()],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        Ok(u32::try_from(count.unwrap_or(0)).unwrap_or(u32::MAX))
    }
}

fn read_item(row: &Row<'_>) -> rusqlite::Result<MirrorItem> {
    let arr: String = row.get(0)?;
    let source: String = row.get(1)?;
    let state: String = row.get(4)?;
    let invalid = |index: usize, text: &str| {
        rusqlite::Error::InvalidColumnType(index, text.to_owned(), rusqlite::types::Type::Text)
    };
    Ok(MirrorItem {
        arr: MirrorArr::parse(arr.as_str()).ok_or_else(|| invalid(0, arr.as_str()))?,
        external_source: ExternalSource::parse(source.as_str())
            .ok_or_else(|| invalid(1, source.as_str()))?,
        external_id: row.get(2)?,
        nzb_arr_id: row.get(3)?,
        state: MirrorState::parse(state.as_str()).ok_or_else(|| invalid(4, state.as_str()))?,
        block_reason: row.get(5)?,
        added_at: row.get(6)?,
        searched_at: row.get(7)?,
    })
}
