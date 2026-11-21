//! Forward-only schema migrations, recorded one row per applied version.

use rusqlite::Connection;

use crate::error::{CatalogError, Result};

/// The schema this binary writes and understands.
pub const SCHEMA_VERSION: u32 = 3;

const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../migrations/0001_initial.sql")),
    (2, include_str!("../migrations/0002_sab.sql")),
    (3, include_str!("../migrations/0003_rebind_conflicts.sql")),
];

pub(crate) fn apply(conn: &mut Connection) -> Result<u32> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at INTEGER NOT NULL
        );",
    )?;

    let found: i64 = conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |row| row.get(0),
    )?;
    let found = u32::try_from(found)
        .map_err(|_| CatalogError::Corrupt("negative schema version".into()))?;
    if found > SCHEMA_VERSION {
        return Err(CatalogError::SchemaTooNew {
            found,
            supported: SCHEMA_VERSION,
        });
    }

    for (version, sql) in MIGRATIONS.iter().filter(|(version, _)| *version > found) {
        let tx = conn.transaction()?;
        tx.execute_batch(sql)?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at)
             VALUES (?1, CAST(strftime('%s', 'now') AS INTEGER))",
            [version],
        )?;
        tx.commit()?;
    }

    let found: i64 = conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |row| row.get(0),
    )?;
    u32::try_from(found).map_err(|_| CatalogError::Corrupt("negative schema version".into()))
}

pub(crate) fn version(conn: &Connection) -> Result<u32> {
    let found: i64 = conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |row| row.get(0),
    )?;
    u32::try_from(found).map_err(|_| CatalogError::Corrupt("negative schema version".into()))
}
