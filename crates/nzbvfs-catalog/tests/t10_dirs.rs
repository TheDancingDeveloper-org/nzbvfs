//! T10: every ancestor of every leaf is listable and stat-able, including
//! directories a rename introduces later.

mod common;

use nzbvfs_catalog::{Catalog, CatalogError, EntryKind, NewMember, State};

use common::insert_ready;

fn names(catalog: &Catalog, path: &str) -> Vec<(String, EntryKind)> {
    catalog
        .list_dir(path)
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|entry| (entry.name, entry.kind))
        .collect()
}

#[test]
fn every_ancestor_is_listable_and_stat_able() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(&catalog, "/tv/Show/S01/S01E01.mkv", 4096, 1_700_000_000);

    for directory in ["/", "/tv", "/tv/Show", "/tv/Show/S01"] {
        let stat = catalog
            .stat(directory)
            .unwrap()
            .unwrap_or_else(|| panic!("{directory} is a directory"));
        assert_eq!(stat.kind, EntryKind::Dir);
    }
    assert_eq!(names(&catalog, "/"), [("tv".to_string(), EntryKind::Dir)]);
    assert_eq!(
        names(&catalog, "/tv"),
        [("Show".to_string(), EntryKind::Dir)]
    );
    assert_eq!(
        names(&catalog, "/tv/Show"),
        [("S01".to_string(), EntryKind::Dir)]
    );
    assert_eq!(
        names(&catalog, "/tv/Show/S01"),
        [("S01E01.mkv".to_string(), EntryKind::File)]
    );
    let file = catalog.stat("/tv/Show/S01/S01E01.mkv").unwrap().unwrap();
    assert_eq!(file.kind, EntryKind::File);
    assert_eq!(file.size, 4096);
    assert_eq!(file.mtime, 1_700_000_000);
    assert_eq!(
        catalog
            .member("/tv/Show/S01/S01E01.mkv")
            .unwrap()
            .unwrap()
            .state,
        State::Ready
    );
}

#[test]
fn a_file_rename_derives_new_intermediate_directories() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(&catalog, "/tv/Show/S01E01.mkv", 512, 10);

    catalog
        .rename("/tv/Show/S01E01.mkv", "/tv/Show/Season 01/S01E01.mkv")
        .unwrap();

    assert!(catalog.stat("/tv/Show/S01E01.mkv").unwrap().is_none());
    assert_eq!(
        catalog.stat("/tv/Show/Season 01").unwrap().unwrap().kind,
        EntryKind::Dir
    );
    assert_eq!(
        names(&catalog, "/tv/Show"),
        [("Season 01".to_string(), EntryKind::Dir)]
    );
    assert_eq!(
        names(&catalog, "/tv/Show/Season 01"),
        [("S01E01.mkv".to_string(), EntryKind::File)]
    );
}

#[test]
fn a_directory_rename_rewrites_every_row_under_it() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(&catalog, "/tv/Show/a.mkv", 100, 1);
    insert_ready(&catalog, "/tv/Show/Sub/b.mkv", 200, 2);

    catalog.rename("/tv/Show", "/library/Series/Show").unwrap();

    assert!(catalog.stat("/tv/Show").unwrap().is_none());
    assert_eq!(
        catalog.stat("/library").unwrap().unwrap().kind,
        EntryKind::Dir
    );
    assert_eq!(
        catalog.stat("/library/Series").unwrap().unwrap().kind,
        EntryKind::Dir
    );
    assert_eq!(
        names(&catalog, "/library/Series/Show"),
        [
            ("Sub".to_string(), EntryKind::Dir),
            ("a.mkv".to_string(), EntryKind::File),
        ]
    );
    assert!(
        catalog
            .member("/library/Series/Show/Sub/b.mkv")
            .unwrap()
            .is_some()
    );
    assert!(catalog.member("/tv/Show/Sub/b.mkv").unwrap().is_none());
}

#[test]
fn mkdir_is_explicit_and_survives_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("catalog.sqlite");
    {
        let catalog = Catalog::open(&db).unwrap();
        catalog.mkdir("/downloads", 100).unwrap();
        catalog.mkdir("/downloads/complete", 200).unwrap();
        assert_eq!(
            names(&catalog, "/downloads"),
            [("complete".to_string(), EntryKind::Dir)]
        );
    }
    let catalog = Catalog::open(&db).unwrap();
    let stat = catalog.stat("/downloads/complete").unwrap().unwrap();
    assert_eq!(stat.kind, EntryKind::Dir);
    assert_eq!(stat.mtime, 200);
    assert!(
        catalog
            .list_dir("/downloads/complete")
            .unwrap()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn unlink_removes_the_row_and_derived_directories() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(&catalog, "/a/b/c.mkv", 10, 1);
    catalog.unlink("/a/b/c.mkv").unwrap();

    assert!(catalog.member("/a/b/c.mkv").unwrap().is_none());
    assert!(catalog.stat("/a").unwrap().is_none());
    assert!(catalog.list_dir("/").unwrap().unwrap().is_empty());
    assert!(matches!(
        catalog.unlink("/a/b/c.mkv"),
        Err(CatalogError::NotFound(_))
    ));
}

#[test]
fn uniqueness_is_enforced_by_the_schema_and_checked_before_it() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(&catalog, "/show/one.mkv", 10, 1);
    insert_ready(&catalog, "/show/two.mkv", 20, 2);

    assert!(matches!(
        catalog.insert(&NewMember::new("/show/one.mkv", b"n".to_vec(), 0, 1, 1)),
        Err(CatalogError::AlreadyExists(_))
    ));
    assert!(matches!(
        catalog.rename("/show/two.mkv", "/show/one.mkv"),
        Err(CatalogError::AlreadyExists(_))
    ));
    assert!(catalog.member("/show/one.mkv").unwrap().is_some());
    assert!(catalog.member("/show/two.mkv").unwrap().is_some());

    assert!(matches!(
        catalog.mkdir("/show", 3),
        Err(CatalogError::AlreadyExists(_))
    ));
    assert!(matches!(
        catalog.insert(&NewMember::new(
            "/show/one.mkv/child",
            b"n".to_vec(),
            0,
            1,
            1
        )),
        Err(CatalogError::NotADirectory(_))
    ));
    assert!(matches!(
        catalog.unlink("/show"),
        Err(CatalogError::IsADirectory(_))
    ));
}

#[test]
fn absent_lookups_are_none_or_typed_errors() {
    let catalog = Catalog::open_in_memory().unwrap();
    assert!(catalog.member("/no/such/file").unwrap().is_none());
    assert!(catalog.stat("/no/such/file").unwrap().is_none());
    assert!(catalog.list_dir("/no/such/file").unwrap().is_none());
    assert!(matches!(
        catalog.rename("/no/such/file", "/elsewhere"),
        Err(CatalogError::NotFound(_))
    ));
    assert!(matches!(
        catalog.unlink("/no/such/file"),
        Err(CatalogError::NotFound(_))
    ));
    assert!(matches!(
        catalog.mkdir("/no/such/parent", 1),
        Err(CatalogError::NotADirectory(_))
    ));
}

#[test]
fn paths_are_normalised_and_dotdot_is_refused() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(&catalog, "//tv/./Show/", 10, 1);
    assert!(catalog.member("/tv/Show").unwrap().is_some());
    assert!(matches!(
        catalog.member("/tv/../etc/passwd"),
        Err(CatalogError::InvalidPath(_))
    ));
}

/// A catalogue written before rows became mount-relative must be repaired on
/// the way in, or every file sits outside the namespace the mount serves.
#[test]
fn a_host_mount_prefix_is_stripped_from_members_and_directories() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(
        &catalog,
        "/mnt/nzbvfs/complete/tv/Show/S01E01.mkv",
        4096,
        1_700_000_000,
    );
    assert_eq!(catalog.list_dir("/complete").unwrap(), None);

    let rewritten = catalog.rebind_mount_prefix("/mnt/nzbvfs").unwrap();
    assert_eq!(rewritten, 1);

    assert!(
        catalog
            .stat("/complete/tv/Show/S01E01.mkv")
            .unwrap()
            .is_some()
    );
    assert_eq!(
        catalog
            .stat("/mnt/nzbvfs/complete/tv/Show/S01E01.mkv")
            .unwrap(),
        None
    );
    assert_eq!(
        names(&catalog, "/complete/tv"),
        [("Show".to_string(), EntryKind::Dir)]
    );

    // Idempotent: a second boot rewrites nothing.
    assert_eq!(catalog.rebind_mount_prefix("/mnt/nzbvfs").unwrap(), 0);
}

/// Two rows that are one path once the mount prefix is stripped must not abort
/// the rebind. The newer row (higher member id) keeps the path, in either
/// order; the loss is recorded once; the non-colliding row still rebinds.
#[test]
fn a_rebind_collision_keeps_the_newer_row_and_records_the_loss() {
    let catalog = Catalog::open_in_memory().unwrap();

    // Collision where the already-relative row is the newer one.
    let stale_a = insert_ready(
        &catalog,
        "/mnt/nzbvfs/complete/tv/Show/S01E01.mkv",
        4096,
        1_700_000_000,
    );
    let newer_a = insert_ready(
        &catalog,
        "/complete/tv/Show/S01E01.mkv",
        8192,
        1_700_000_100,
    );

    // Collision where the repaired (host-prefixed) row is the newer one.
    let older_b = insert_ready(
        &catalog,
        "/complete/tv/Show/S01E03.mkv",
        2048,
        1_700_000_000,
    );
    let newer_b = insert_ready(
        &catalog,
        "/mnt/nzbvfs/complete/tv/Show/S01E03.mkv",
        1024,
        1_700_000_200,
    );

    // No collision: this one must still be rebound.
    insert_ready(
        &catalog,
        "/mnt/nzbvfs/complete/tv/Show/S01E02.mkv",
        4096,
        1_700_000_000,
    );

    // Two renames (S01E02, and S01E03 whose newer row is kept); the two dropped
    // rows are not counted.
    let rewritten = catalog.rebind_mount_prefix("/mnt/nzbvfs").unwrap();
    assert_eq!(rewritten, 2);

    let winner_a = catalog
        .member("/complete/tv/Show/S01E01.mkv")
        .unwrap()
        .expect("collision keeps exactly one row at the path");
    assert_eq!(winner_a.id, newer_a);
    assert_eq!(winner_a.size, 8192);
    assert!(catalog.member_by_id(stale_a).unwrap().is_none());

    let winner_b = catalog
        .member("/complete/tv/Show/S01E03.mkv")
        .unwrap()
        .expect("collision keeps exactly one row at the path");
    assert_eq!(winner_b.id, newer_b);
    assert_eq!(winner_b.size, 1024);
    assert!(catalog.member_by_id(older_b).unwrap().is_none());

    assert!(
        catalog
            .member("/complete/tv/Show/S01E02.mkv")
            .unwrap()
            .is_some()
    );
    assert_eq!(
        catalog
            .stat("/mnt/nzbvfs/complete/tv/Show/S01E02.mkv")
            .unwrap(),
        None
    );

    // The marker records each loss, oldest first, and names the winner.
    let conflicts = catalog.rebind_conflicts().unwrap();
    assert_eq!(conflicts.len(), 2);
    assert_eq!(conflicts[0].path, "/complete/tv/Show/S01E01.mkv");
    assert_eq!(conflicts[0].kept_member_id, newer_a);
    assert_eq!(conflicts[0].dropped_member_id, stale_a);
    assert_eq!(conflicts[1].path, "/complete/tv/Show/S01E03.mkv");
    assert_eq!(conflicts[1].kept_member_id, newer_b);
    assert_eq!(conflicts[1].dropped_member_id, older_b);

    // One-shot: a later boot rewrites nothing and records nothing new.
    assert_eq!(catalog.rebind_mount_prefix("/mnt/nzbvfs").unwrap(), 0);
    assert_eq!(catalog.rebind_conflicts().unwrap().len(), 2);
}
