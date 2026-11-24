//! WI-4539: sync tables exist only after `enable_sync_schema`; a swap keeps
//! its recorded step across a reopen.

use nzbvfs_catalog::{Catalog, SwapState};

#[test]
fn a_plain_catalogue_has_no_sync_table() {
    let catalog = Catalog::open_in_memory().unwrap();
    assert!(catalog.sync_tables().unwrap().is_empty());
}

#[test]
fn enabling_creates_the_tables_once() {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    catalog.enable_sync_schema().unwrap();
    let tables = catalog.sync_tables().unwrap();
    assert!(tables.contains(&"sync_swaps".to_string()));
}

#[test]
fn swap_step_survives_reopen_and_start_never_rewinds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cat.sqlite");
    {
        let catalog = Catalog::open(&path).unwrap();
        catalog.enable_sync_schema().unwrap();
        catalog.start_swap("tvdb:1", 1, 2, "to_disk", 10).unwrap();
        catalog
            .record_swap_step("tvdb:1", 1, 2, "regrab", 11)
            .unwrap();
    }
    let catalog = Catalog::open(&path).unwrap();
    catalog.enable_sync_schema().unwrap();
    catalog.start_swap("tvdb:1", 1, 2, "to_disk", 99).unwrap();
    let swap = catalog.swap("tvdb:1", 1, 2).unwrap().unwrap();
    assert_eq!(swap.step, "regrab");
    assert_eq!(swap.started_at, 10);
    assert_eq!(catalog.active_swaps().unwrap().len(), 1);
    catalog
        .finish_swap("tvdb:1", 1, 2, SwapState::Done, 20)
        .unwrap();
    assert!(catalog.active_swaps().unwrap().is_empty());
}
