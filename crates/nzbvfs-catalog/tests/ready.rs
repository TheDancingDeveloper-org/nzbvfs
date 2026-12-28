//! The ready tree (WI-5512): slot -> nzb sha -> member, its own namespace,
//! atomic rebind, failures and the stored sequence.

mod common;

use common::{insert_ready, layout};
use nzbvfs_catalog::{
    Catalog, CatalogError, EntryKind, ReadyBinding, ReadyFailure, ReadyNzb, SCHEMA_VERSION,
};

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const HEAT: &str = "/Movies/Heat (1995)/Heat (1995).mkv";

fn binding(slot: &str, path: &str, sha: &str, size: u64, rev: i64) -> ReadyBinding {
    ReadyBinding {
        slot: slot.into(),
        path: path.into(),
        title_key: format!("title-{slot}"),
        release_id: format!("rel-{slot}"),
        nzb_sha256: sha.into(),
        member_index: 0,
        size,
        mtime: 1_700_000_000 + rev,
        binding_rev: rev,
    }
}

fn bind_new(catalog: &Catalog, b: &ReadyBinding) {
    let l = layout("inner.mkv", b.size);
    catalog
        .ready_bind(
            b,
            Some(ReadyNzb {
                sha256: &b.nzb_sha256,
                nzb_blob: b"<nzb/>",
                layout: &l,
                release_name: "inner.mkv",
            }),
        )
        .unwrap();
}

#[test]
fn the_ready_tree_lists_its_roots_and_bound_files() {
    let catalog = Catalog::open_in_memory().unwrap();
    assert_eq!(catalog.schema_version().unwrap(), SCHEMA_VERSION);
    let root = catalog.ready_list_dir("/").unwrap().unwrap();
    let names: Vec<&str> = root.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, ["Movies", "TV"], "the roots show even when empty");

    bind_new(&catalog, &binding("m1", HEAT, SHA_A, 1234, 1));
    let stat = catalog.ready_stat(HEAT).unwrap().unwrap();
    assert_eq!((stat.kind, stat.size), (EntryKind::File, 1234));
    let dir = catalog
        .ready_list_dir("/Movies/Heat (1995)")
        .unwrap()
        .unwrap();
    assert_eq!(dir.len(), 1);
    assert_eq!(dir[0].size, 1234);
    assert!(catalog.ready_list_dir(HEAT).unwrap().is_none(), "a file");
    assert!(catalog.ready_stat("/Movies/Nope").unwrap().is_none());

    let file = catalog.ready_file(HEAT).unwrap().unwrap();
    assert_eq!(file.binding.slot, "m1");
    assert_eq!(file.nzb_blob, b"<nzb/>");
    assert_eq!(file.engine_release_id(), format!("ready:{SHA_A}"));
    assert_eq!(file.layout().unwrap().members[0].size, 1234);
}

#[test]
fn the_ready_tree_and_the_sab_members_do_not_mix() {
    let catalog = Catalog::open_in_memory().unwrap();
    insert_ready(&catalog, "/complete/tv/Show/e01.mkv", 10, 1);
    bind_new(&catalog, &binding("m1", HEAT, SHA_A, 5, 1));
    assert!(catalog.stat("/Movies").unwrap().is_none());
    assert!(catalog.ready_stat("/complete").unwrap().is_none());
    assert_eq!(catalog.members_with_nzo().unwrap().len(), 0);
}

#[test]
fn a_rebind_replaces_the_slot_atomically_and_collects_the_old_nzb() {
    let catalog = Catalog::open_in_memory().unwrap();
    bind_new(&catalog, &binding("m1", HEAT, SHA_A, 100, 1));
    bind_new(&catalog, &binding("m1", HEAT, SHA_B, 200, 2));
    let now = catalog.ready_slot("m1").unwrap().unwrap();
    assert_eq!(
        (now.nzb_sha256.as_str(), now.size, now.binding_rev),
        (SHA_B, 200, 2)
    );
    assert_eq!(catalog.ready_stat(HEAT).unwrap().unwrap().size, 200);
    // The old NZB stays until the pass collects it.
    assert!(catalog.ready_nzb_layout(SHA_A).unwrap().is_some());
    assert_eq!(catalog.ready_collect_nzbs().unwrap(), 1);
    assert!(catalog.ready_nzb_layout(SHA_A).unwrap().is_none());

    // A second slot on a stored NZB needs no NZB of its own.
    catalog
        .ready_bind(
            &binding("m2", "/Movies/Other/Other.mkv", SHA_B, 200, 3),
            None,
        )
        .unwrap();
    assert!(catalog.ready_unbind("m1").unwrap());
    assert!(!catalog.ready_unbind("m1").unwrap());
    assert_eq!(catalog.ready_collect_nzbs().unwrap(), 0, "m2 still uses it");
}

#[test]
fn a_bind_is_refused_whole_on_a_wrong_size_or_a_taken_path() {
    let catalog = Catalog::open_in_memory().unwrap();
    bind_new(&catalog, &binding("m1", HEAT, SHA_A, 100, 1));

    // The advertised size must be the layout's.
    let wrong = binding("m2", "/Movies/X/X.mkv", SHA_A, 99, 2);
    assert!(matches!(
        catalog.ready_bind(&wrong, None),
        Err(CatalogError::Corrupt(_))
    ));
    // An NZB that was never stored.
    let unknown = binding("m2", "/Movies/X/X.mkv", SHA_B, 100, 2);
    assert!(matches!(
        catalog.ready_bind(&unknown, None),
        Err(CatalogError::NotFound(_))
    ));
    // Another slot's path, or a path under another slot's file.
    let taken = binding("m3", HEAT, SHA_A, 100, 3);
    assert!(matches!(
        catalog.ready_bind(&taken, None),
        Err(CatalogError::AlreadyExists(_))
    ));
    let under = binding("m3", &format!("{HEAT}/x.mkv"), SHA_A, 100, 3);
    assert!(matches!(
        catalog.ready_bind(&under, None),
        Err(CatalogError::NotADirectory(_))
    ));
    assert!(
        catalog
            .ready_bind(&binding("m3", "/Movies", SHA_A, 100, 3), None)
            .is_err()
    );
    assert_eq!(catalog.ready_slots().unwrap().len(), 1);
    assert_eq!(catalog.ready_slot("m1").unwrap().unwrap().binding_rev, 1);
}

#[test]
fn directory_ownership_is_checked_without_case() {
    let catalog = Catalog::open_in_memory().unwrap();
    bind_new(&catalog, &binding("m1", HEAT, SHA_A, 1, 1));
    assert!(
        catalog
            .ready_dir_owned_by_other("/movies/HEAT (1995)", "someone-else")
            .unwrap()
    );
    assert!(
        !catalog
            .ready_dir_owned_by_other("/Movies/Heat (1995)", "title-m1")
            .unwrap()
    );
    assert!(
        !catalog
            .ready_dir_owned_by_other("/Movies/Heat (1996)", "x")
            .unwrap()
    );
}

#[test]
fn failures_and_the_sequence_persist_across_a_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("c.sqlite");
    {
        let catalog = Catalog::open(&path).unwrap();
        assert_eq!(catalog.ready_seq().unwrap(), None);
        catalog.set_ready_seq(41, 1).unwrap();
        catalog.set_ready_seq(42, 2).unwrap();
        bind_new(&catalog, &binding("m1", HEAT, SHA_A, 7, 1));
        catalog
            .ready_record_failure(&ReadyFailure {
                slot: "m2".into(),
                nzb_sha256: SHA_B.into(),
                binding_rev: 3,
                error: "unrecoverable".into(),
                failed_at: 5,
                retry: true,
                item_json: Some("{}".into()),
            })
            .unwrap();
    }
    let catalog = Catalog::open(&path).unwrap();
    assert_eq!(catalog.ready_seq().unwrap(), Some(42));
    assert_eq!(catalog.ready_slots().unwrap().len(), 1);
    let failure = catalog.ready_failure("m2").unwrap().unwrap();
    assert!(failure.retry);
    assert_eq!(failure.item_json.as_deref(), Some("{}"));
    assert_eq!(catalog.ready_failures().unwrap().len(), 1);

    // Binding the slot clears its failure; forgetting is idempotent.
    let l = layout("inner.mkv", 9);
    catalog
        .ready_bind(
            &binding("m2", "/Movies/Two/Two.mkv", SHA_B, 9, 4),
            Some(ReadyNzb {
                sha256: SHA_B,
                nzb_blob: b"x",
                layout: &l,
                release_name: "two",
            }),
        )
        .unwrap();
    assert!(catalog.ready_failure("m2").unwrap().is_none());
    catalog.ready_forget_failure("m2").unwrap();
    catalog.clear_ready_seq().unwrap();
    assert_eq!(catalog.ready_seq().unwrap(), None);
}

#[test]
fn a_path_keeps_its_mtime_until_its_content_changes() {
    let catalog = Catalog::open_in_memory().unwrap();
    let first = binding("m1", HEAT, SHA_A, 1234, 1);
    bind_new(&catalog, &first);
    let stamp = catalog.ready_stat(HEAT).unwrap().unwrap().mtime;
    assert_eq!(stamp, first.mtime);

    // Same content, new revision and time: untouched. A new slot on the same
    // path (a failover to another release of the same NZB) too.
    let again = binding("m1", HEAT, SHA_A, 1234, 9);
    catalog.ready_bind(&again, None).unwrap();
    assert_eq!(catalog.ready_stat(HEAT).unwrap().unwrap().mtime, stamp);
    catalog.ready_unbind("m1").unwrap();
    catalog
        .ready_bind(&binding("m2", HEAT, SHA_A, 1234, 12), None)
        .unwrap();
    assert_eq!(catalog.ready_stat(HEAT).unwrap().unwrap().mtime, stamp);

    // Other content: changes once, and always forward.
    let other = binding("m2", HEAT, SHA_B, 99, 2);
    bind_new(&catalog, &other);
    let changed = catalog.ready_stat(HEAT).unwrap().unwrap().mtime;
    assert!(changed > stamp);
    catalog
        .ready_bind(&binding("m2", HEAT, SHA_B, 99, 40), None)
        .unwrap();
    assert_eq!(catalog.ready_stat(HEAT).unwrap().unwrap().mtime, changed);
}

#[test]
fn a_remembered_folder_outlives_its_binding_and_follows_a_rekey() {
    let catalog = Catalog::open_in_memory().unwrap();
    let bind = |slot: &str, key: &str, dir: &str| {
        let mut b = binding(slot, &format!("/Movies/{dir}/{dir}.mkv"), SHA_A, 1234, 1);
        b.title_key = key.into();
        bind_new(&catalog, &b);
    };
    let dir = |key: &str| catalog.ready_remembered_dir(key).unwrap();
    bind("a", "old", "A (2001)");
    catalog.ready_unbind("a").unwrap();
    assert_eq!(dir("old").as_deref(), Some("/Movies/A (2001)"));

    // The target has no folder: it takes the old key's, bound or not.
    catalog.ready_rekey_bindings("old", "new").unwrap();
    assert_eq!(dir("old"), None);
    assert_eq!(dir("new").as_deref(), Some("/Movies/A (2001)"));

    // Both have one and only the old key is published: that folder wins.
    bind("b", "old", "B (2001)");
    catalog.ready_rekey_bindings("old", "new").unwrap();
    assert_eq!(dir("new").as_deref(), Some("/Movies/B (2001)"));

    // Both are published: the target keeps its own.
    bind("c", "old", "C (2001)");
    catalog.ready_rekey_bindings("old", "new").unwrap();
    assert_eq!(dir("new").as_deref(), Some("/Movies/B (2001)"));
    assert_eq!(dir("old"), None);
}
