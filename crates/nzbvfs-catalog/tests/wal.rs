//! WI-4509: the catalogue's WAL truncates when checkpointed, even with a
//! reader that came and went in between.

use nzbvfs_catalog::Catalog;
use rusqlite::Connection;

fn wal_len(path: &std::path::Path) -> u64 {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    std::fs::metadata(wal).map_or(0, |m| m.len())
}

#[test]
fn checkpoint_truncates_the_wal_after_a_concurrent_reader() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalogue.sqlite");
    let catalog = Catalog::open(&path).unwrap();
    {
        // Grow the WAL through the catalogue's own connection.
        let side = Connection::open(&path).unwrap();
        side.execute_batch(
            "PRAGMA wal_autocheckpoint = 0;
            CREATE TABLE IF NOT EXISTS wal_probe (id INTEGER PRIMARY KEY, b BLOB);",
        )
        .unwrap();
        for _ in 0..200 {
            side.execute("INSERT INTO wal_probe (b) VALUES (zeroblob(8192))", [])
                .unwrap();
        }
    }
    assert!(wal_len(&path) > 0, "writes must have grown the WAL");
    assert_eq!(catalog.wal_bytes(), wal_len(&path));

    // A reader holds a snapshot: the checkpoint cannot reset the WAL.
    let reader = Connection::open(&path).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM wal_probe;")
        .unwrap();
    let blocked = catalog.checkpoint_truncate().unwrap();
    assert!(blocked.busy || wal_len(&path) > 0);

    // The reader finishes; the next checkpoint truncates the file.
    reader.execute_batch("COMMIT;").unwrap();
    let done = catalog.checkpoint_truncate().unwrap();
    assert!(!done.busy);
    assert_eq!(wal_len(&path), 0);
    assert_eq!(catalog.wal_bytes(), 0);
}

#[test]
fn an_in_memory_catalogue_reports_no_wal() {
    let catalog = Catalog::open_in_memory().unwrap();
    assert_eq!(catalog.wal_bytes(), 0);
    catalog.checkpoint_truncate().unwrap();
}
