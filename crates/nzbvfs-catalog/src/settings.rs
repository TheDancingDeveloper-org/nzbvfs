//! GUI-edited settings (WI-4552): a plain key/value table. Which source wins
//! is decided by the caller; the catalogue only stores what the GUI wrote.

use rusqlite::params;

use crate::catalog::Catalog;
use crate::error::Result;

impl Catalog {
    /// Every stored setting, by key.
    pub fn settings_all(&self) -> Result<Vec<(String, String)>> {
        let connection = self.lock()?;
        let mut stmt = connection.prepare("SELECT key, value FROM settings ORDER BY key")?;
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Store one setting, replacing any earlier value.
    pub fn setting_set(&self, key: &str, value: &str) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO settings (key, value, updated_at)
             VALUES (?1, ?2, CAST(strftime('%s', 'now') AS INTEGER))
             ON CONFLICT(key) DO UPDATE SET value = excluded.value,
                                            updated_at = excluded.updated_at",
            params![key, value],
        )?;
        Ok(())
    }

    /// Forget one setting, so its default applies again.
    pub fn setting_delete(&self, key: &str) -> Result<()> {
        let connection = self.lock()?;
        connection.execute("DELETE FROM settings WHERE key = ?1", params![key])?;
        Ok(())
    }
}

/// The settings key of the candidate-sets flag (WI-4576). Default off, and off
/// means absent: no candidate table exists until the app, seeing the flag on,
/// calls [`Catalog::enable_candidates_schema`].
pub const CANDIDATES_ENABLED_KEY: &str = "candidates.enabled";

impl Catalog {
    /// Whether the stored `candidates.enabled` setting is on. A missing or
    /// unrecognised value is off. Environment and config sources are the
    /// caller's business, as for every setting.
    pub fn candidates_flag(&self) -> Result<bool> {
        let connection = self.lock()?;
        let value: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![CANDIDATES_ENABLED_KEY],
                |row| row.get(0),
            )
            .map(Some)
            .or_else(|error| match error {
                rusqlite::Error::QueryReturnedNoRows => Ok(None),
                other => Err(other),
            })?;
        Ok(value.is_some_and(|v| matches!(v.trim(), "true" | "1" | "on" | "yes")))
    }
}
