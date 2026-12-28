//! Forward-only schema migrations, recorded one row per applied version.

use rusqlite::Connection;

use crate::error::{CatalogError, Result};

/// The schema this binary writes and understands.
pub const SCHEMA_VERSION: u32 = 13;

const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../migrations/0001_initial.sql")),
    (2, include_str!("../migrations/0002_sab.sql")),
    (3, include_str!("../migrations/0003_rebind_conflicts.sql")),
    (4, include_str!("../migrations/0004_member_health.sql")),
    (5, include_str!("../migrations/0005_release_name.sql")),
    (
        6,
        include_str!("../migrations/0006_unrecoverable_backfill.sql"),
    ),
    (7, include_str!("../migrations/0007_storage_dir.sql")),
    (8, include_str!("../migrations/0008_repair_jobs.sql")),
    (9, include_str!("../migrations/0009_settings.sql")),
    (10, include_str!("../migrations/0010_ready.sql")),
    (11, include_str!("../migrations/0011_ready_titles.sql")),
    (12, include_str!("../migrations/0012_ready_path_times.sql")),
    (13, include_str!("../migrations/0013_ready_title_dirs.sql")),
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

    backfill_release_names(conn)?;

    let found: i64 = conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |row| row.get(0),
    )?;
    u32::try_from(found).map_err(|_| CatalogError::Corrupt("negative schema version".into()))
}

/// Fill `release_name` on rows written before it existed (WI-4486). Idempotent:
/// copies a sibling's name within the same SAB job, else derives it from the
/// path, walking past `Season N` subfolders. Touches only NULL/empty rows.
fn backfill_release_names(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute(
        "UPDATE members SET release_name = (
             SELECT s.release_name FROM members s
             WHERE s.sab_nzo_id = members.sab_nzo_id
               AND s.release_name IS NOT NULL AND s.release_name != ''
             LIMIT 1)
         WHERE (release_name IS NULL OR release_name = '') AND sab_nzo_id IS NOT NULL",
        [],
    )?;
    let rows: Vec<(i64, String)> = {
        let mut stmt = tx.prepare(
            "SELECT id, path FROM members WHERE release_name IS NULL OR release_name = ''",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<std::result::Result<_, _>>()?
    };
    for (id, path) in rows {
        tx.execute(
            "UPDATE members SET release_name = ?1 WHERE id = ?2",
            rusqlite::params![crate::model::release_dir_name(&path), id],
        )?;
    }
    tx.commit()?;
    Ok(())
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
    fn season_pack_rows_are_backfilled_with_the_release_dir() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);",
        )
        .unwrap();
        for (version, sql) in MIGRATIONS.iter().take(4) {
            conn.execute_batch(sql).unwrap();
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 0)",
                [version],
            )
            .unwrap();
        }
        for (path, nzo) in [
            ("/tv/Show.S01.1080p/Season 1/e01.mkv", "n1"),
            ("/tv/Show.S01.1080p/Season 1/e02.mkv", "n1"),
            ("/tv/Other.S02/Season 2/e01.mkv", "n2"),
        ] {
            conn.execute(
                "INSERT INTO members (path, nzb_blob, member_index, size, mtime, state, sab_nzo_id)
                 VALUES (?1, x'00', 0, 1, 1, 'pending', ?2)",
                rusqlite::params![path, nzo],
            )
            .unwrap();
        }
        apply(&mut conn).unwrap();
        let names: Vec<String> = conn
            .prepare("SELECT release_name FROM members ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(names, ["Show.S01.1080p", "Show.S01.1080p", "Other.S02"]);
        // Idempotent.
        apply(&mut conn).unwrap();
    }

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

        assert_eq!(apply(&mut conn).unwrap(), SCHEMA_VERSION);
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

    /// GH-169: the folders already published are remembered, the one with the
    /// most files where a title has several.
    #[test]
    fn migration_13_remembers_the_published_folders() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);",
        )
        .unwrap();
        for (version, sql) in MIGRATIONS.iter().filter(|(version, _)| *version <= 12) {
            conn.execute_batch(sql).unwrap();
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 0)",
                [version],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO ready_nzbs (sha256, nzb_blob, layout_json, release_name, opened_at)
             VALUES ('s', x'00', '{}', 'r', 0)",
            [],
        )
        .unwrap();
        for (slot, path, key) in [
            (
                "m",
                "/Movies/Amélie (2001)/Amélie (2001).mkv",
                "movie:tmdb:194",
            ),
            ("a", "/TV/below deck/Season 01/x - S01E01.mkv", "tv:tvdb:1"),
            ("b", "/TV/Below Deck/Season 01/x - S01E02.mkv", "tv:tvdb:1"),
            ("c", "/TV/Below Deck/Season 02/x - S02E01.mkv", "tv:tvdb:1"),
        ] {
            conn.execute(
                "INSERT INTO ready_slots (slot, path, title_key, release_id, nzb_sha256,
                                          member_index, size, mtime, binding_rev)
                 VALUES (?1, ?2, ?3, 'r', 's', 0, 1, 1, 1)",
                [slot, path, key],
            )
            .unwrap();
        }

        assert_eq!(apply(&mut conn).unwrap(), SCHEMA_VERSION);
        let mut rows = conn
            .prepare("SELECT title_key, dir FROM ready_title_dirs ORDER BY title_key")
            .unwrap();
        let dirs: Vec<(String, String)> = rows
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            dirs,
            [
                ("movie:tmdb:194".into(), "/Movies/Amélie (2001)".into()),
                ("tv:tvdb:1".into(), "/TV/Below Deck".into()),
            ]
        );
    }
}
