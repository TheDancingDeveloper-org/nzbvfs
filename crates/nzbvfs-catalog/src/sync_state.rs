//! Sync swap state (WI-4539). The tables exist only after
//! [`Catalog::enable_sync_schema`], which the app calls only when the sync
//! master flag is on: with the flag off no sync table is ever created.

use rusqlite::{OptionalExtension, params};

use crate::catalog::Catalog;
use crate::error::Result;

const SYNC_MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../migrations/sync/0001_swaps.sql")),
    (2, include_str!("../migrations/sync/0002_swap_context.sql")),
    (3, include_str!("../migrations/sync/0003_mirror_items.sql")),
    (
        4,
        include_str!("../migrations/sync/0004_import_baseline.sql"),
    ),
];

/// Where a swap stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwapState {
    Active,
    Done,
    Cancelled,
}

impl SwapState {
    pub fn as_str(self) -> &'static str {
        match self {
            SwapState::Active => "active",
            SwapState::Done => "done",
            SwapState::Cancelled => "cancelled",
        }
    }
    fn parse(text: &str) -> Self {
        match text {
            "done" => SwapState::Done,
            "cancelled" => SwapState::Cancelled,
            _ => SwapState::Active,
        }
    }
}

/// One episode's swap and the last step recorded for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwapRecord {
    pub series_key: String,
    pub season: u32,
    pub episode: u32,
    pub direction: String,
    /// The last step recorded as done; empty before the first step.
    pub step: String,
    pub state: SwapState,
    pub last_error: Option<String>,
    pub started_at: i64,
    pub updated_at: i64,
}

impl Catalog {
    /// Create the sync tables if they are not there. Call only with the sync
    /// master flag on.
    pub fn enable_sync_schema(&self) -> Result<()> {
        let mut connection = self.lock()?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS sync_schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at INTEGER NOT NULL
            );",
        )?;
        let found: i64 = connection.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM sync_schema_migrations",
            [],
            |row| row.get(0),
        )?;
        for (version, sql) in SYNC_MIGRATIONS
            .iter()
            .filter(|(v, _)| i64::from(*v) > found)
        {
            let tx = connection.transaction()?;
            tx.execute_batch(sql)?;
            tx.execute(
                "INSERT INTO sync_schema_migrations (version, applied_at)
                 VALUES (?1, CAST(strftime('%s', 'now') AS INTEGER))",
                [version],
            )?;
            tx.commit()?;
        }
        Ok(())
    }

    /// Names of the sync tables present, for tests and the status API.
    pub fn sync_tables(&self) -> Result<Vec<String>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'sync\\_%' ESCAPE '\\'
             ORDER BY name",
        )?;
        let names = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(names)
    }

    /// Record a new swap with no step done yet. A swap already recorded for
    /// the episode is left as it is, so a restart never rewinds it.
    pub fn start_swap(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        direction: &str,
        now: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT OR IGNORE INTO sync_swaps
             (series_key, season, episode, direction, step, state, started_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, '', 'active', ?5, ?5)",
            params![series_key, season, episode, direction, now],
        )?;
        Ok(())
    }

    /// Record `step` as done. Called after the step's effect and before the
    /// next step runs.
    pub fn record_swap_step(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        step: &str,
        now: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "UPDATE sync_swaps SET step = ?4, last_error = NULL, updated_at = ?5
             WHERE series_key = ?1 AND season = ?2 AND episode = ?3 AND state = 'active'",
            params![series_key, season, episode, step, now],
        )?;
        Ok(())
    }

    pub fn finish_swap(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        state: SwapState,
        now: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "UPDATE sync_swaps SET state = ?4, updated_at = ?5
             WHERE series_key = ?1 AND season = ?2 AND episode = ?3",
            params![series_key, season, episode, state.as_str(), now],
        )?;
        Ok(())
    }

    /// Record why the last attempt failed. The step stays where it was.
    pub fn record_swap_error(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        error: &str,
        now: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "UPDATE sync_swaps SET last_error = ?4, updated_at = ?5
             WHERE series_key = ?1 AND season = ?2 AND episode = ?3",
            params![
                series_key,
                season,
                episode,
                crate::redact::redact_secrets(error),
                now
            ],
        )?;
        Ok(())
    }

    pub fn swap(&self, series_key: &str, season: u32, episode: u32) -> Result<Option<SwapRecord>> {
        let connection = self.lock()?;
        let record = connection
            .query_row(
                "SELECT series_key, season, episode, direction, step, state, last_error,
                        started_at, updated_at
                 FROM sync_swaps WHERE series_key = ?1 AND season = ?2 AND episode = ?3",
                params![series_key, season, episode],
                read_swap,
            )
            .optional()?;
        Ok(record)
    }

    /// Begin a swap for an episode with no active swap, replacing a finished
    /// one. Returns false (and changes nothing) when a swap is still active.
    pub fn restart_swap(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        direction: &str,
        ctx: &str,
        now: i64,
    ) -> Result<bool> {
        let connection = self.lock()?;
        let changed = connection.execute(
            "INSERT INTO sync_swaps
             (series_key, season, episode, direction, step, state, started_at, updated_at, ctx)
             VALUES (?1, ?2, ?3, ?4, '', 'active', ?5, ?5, ?6)
             ON CONFLICT (series_key, season, episode) DO UPDATE SET
               direction = excluded.direction, step = '', state = 'active',
               last_error = NULL, started_at = excluded.started_at,
               updated_at = excluded.updated_at, ctx = excluded.ctx
             WHERE sync_swaps.state <> 'active'",
            params![series_key, season, episode, direction, now, ctx],
        )?;
        Ok(changed > 0)
    }

    /// The swap's saved context (a JSON object as text; `{}` when none).
    pub fn swap_ctx(&self, series_key: &str, season: u32, episode: u32) -> Result<String> {
        let connection = self.lock()?;
        let ctx = connection
            .query_row(
                "SELECT ctx FROM sync_swaps WHERE series_key = ?1 AND season = ?2 AND episode = ?3",
                params![series_key, season, episode],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        Ok(ctx.unwrap_or_else(|| "{}".into()))
    }

    pub fn set_swap_ctx(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        ctx: &str,
        now: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "UPDATE sync_swaps SET ctx = ?4, updated_at = ?5
             WHERE series_key = ?1 AND season = ?2 AND episode = ?3",
            params![series_key, season, episode, ctx, now],
        )?;
        Ok(())
    }

    /// Lock an episode against a new swap until `until` (unix seconds).
    pub fn lock_episode(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        until: i64,
    ) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT OR REPLACE INTO sync_locks (series_key, season, episode, locked_until)
             VALUES (?1, ?2, ?3, ?4)",
            params![series_key, season, episode, until],
        )?;
        Ok(())
    }

    pub fn episode_locked(
        &self,
        series_key: &str,
        season: u32,
        episode: u32,
        now: i64,
    ) -> Result<bool> {
        let connection = self.lock()?;
        let until = connection
            .query_row(
                "SELECT locked_until FROM sync_locks
                 WHERE series_key = ?1 AND season = ?2 AND episode = ?3",
                params![series_key, season, episode],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        Ok(until.is_some_and(|u| u > now))
    }

    /// Swaps of `direction` started on the UTC day containing `now`.
    pub fn swap_starts_today(&self, direction: &str, now: i64) -> Result<u32> {
        let connection = self.lock()?;
        let count = connection
            .query_row(
                "SELECT count FROM sync_swap_starts WHERE day = ?1 AND direction = ?2",
                params![now.div_euclid(86_400), direction],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        Ok(u32::try_from(count.unwrap_or(0)).unwrap_or(u32::MAX))
    }

    pub fn count_swap_start(&self, direction: &str, now: i64) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO sync_swap_starts (day, direction, count) VALUES (?1, ?2, 1)
             ON CONFLICT (day, direction) DO UPDATE SET count = count + 1",
            params![now.div_euclid(86_400), direction],
        )?;
        Ok(())
    }

    /// Swaps that are not finished, oldest first.
    pub fn active_swaps(&self) -> Result<Vec<SwapRecord>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT series_key, season, episode, direction, step, state, last_error,
                    started_at, updated_at
             FROM sync_swaps WHERE state = 'active'
             ORDER BY started_at, series_key, season, episode",
        )?;
        let rows = statement
            .query_map([], read_swap)?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

fn read_swap(row: &rusqlite::Row<'_>) -> rusqlite::Result<SwapRecord> {
    let state: String = row.get(5)?;
    Ok(SwapRecord {
        series_key: row.get(0)?,
        season: row.get(1)?,
        episode: row.get(2)?,
        direction: row.get(3)?,
        step: row.get(4)?,
        state: SwapState::parse(&state),
        last_error: row.get(6)?,
        started_at: row.get(7)?,
        updated_at: row.get(8)?,
    })
}
