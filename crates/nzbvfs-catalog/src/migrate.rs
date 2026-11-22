//! Forward-only schema migrations, recorded one row per applied version.

use rusqlite::Connection;

use crate::error::{CatalogError, Result};

/// The schema this binary writes and understands.
pub const SCHEMA_VERSION: u32 = 5;

const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../migrations/0001_initial.sql")),
    (2, include_str!("../migrations/0002_sab.sql")),
    (3, include_str!("../migrations/0003_rebind_conflicts.sql")),
    (4, include_str!("../migrations/0004_member_health.sql")),
    (5, include_str!("../migrations/0005_release_name.sql")),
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

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::*;

    /// A catalogue written by the v3 binary, then opened by this one: the
    /// v4 migration runs on the existing rows and adds `member_health`.
    #[test]
    fn a_version_three_catalogue_gains_member_health() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);",
        )
        .unwrap();
        for (version, sql) in MIGRATIONS.iter().take(3) {
            conn.execute_batch(sql).unwrap();
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 0)",
                [version],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO members (path, nzb_blob, member_index, size, mtime, state)
             VALUES ('/tv/old.mkv', x'00', 0, 1, 1, 'pending')",
            [],
        )
        .unwrap();

        assert_eq!(apply(&mut conn).unwrap(), 5);
        let tables: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'member_health'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, 1);
        let kept: i64 = conn
            .query_row("SELECT COUNT(*) FROM members", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, 1, "existing members survive the migration");
    }
}
