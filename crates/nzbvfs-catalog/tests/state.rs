//! State transitions, layout atomicity, schema migrations and stable mtime.

mod common;

use nzbvfs_catalog::{Catalog, CatalogError, NewMember, SCHEMA_VERSION, State};
use nzbvfs_engine::{Chunk, Container, Layout, MemberLayout, VolumeLayout};

use common::layout;

#[test]
fn a_bad_layout_leaves_the_row_pending() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(&NewMember::new("/tv/ep.mkv", b"nzb".to_vec(), 0, 7, 100))
        .unwrap();

    let mut invalid = layout("ep.mkv", 10);
    invalid.members[0].chunks[0].len = 5;
    assert!(matches!(
        catalog.mark_ready(id, &invalid, 200),
        Err(CatalogError::Layout(_))
    ));

    let row = catalog.member_by_id(id).unwrap().unwrap();
    assert_eq!(row.state, State::Pending);
    assert!(row.layout_json.is_none());
    assert_eq!(row.size, 7);
    assert_eq!(row.mtime, 100);

    catalog.mark_ready(id, &layout("ep.mkv", 10), 200).unwrap();
    let row = catalog.member_by_id(id).unwrap().unwrap();
    assert_eq!(row.state, State::Ready);
    assert_eq!(row.size, 10);
    assert_eq!(row.mtime, 200);
    let stored = row.layout().unwrap().unwrap();
    assert_eq!(stored.members[0].size, 10);
}

#[test]
fn only_pending_may_transition() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(&NewMember::new("/tv/ep.mkv", b"nzb".to_vec(), 0, 1, 1))
        .unwrap();
    catalog.mark_ready(id, &layout("ep.mkv", 1), 2).unwrap();

    assert!(matches!(
        catalog.mark_ready(id, &layout("ep.mkv", 1), 3),
        Err(CatalogError::InvalidTransition { .. })
    ));
    assert!(matches!(
        catalog.mark_failed(id, "too late"),
        Err(CatalogError::InvalidTransition { .. })
    ));
    let row = catalog.member_by_id(id).unwrap().unwrap();
    assert_eq!(row.state, State::Ready);
    assert_eq!(row.mtime, 2);
}

#[test]
fn a_failed_row_keeps_its_error_text() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(&NewMember::new("/tv/ep.mkv", b"nzb".to_vec(), 0, 3, 10))
        .unwrap();
    catalog
        .mark_failed(id, "unsupported: compressed member")
        .unwrap();

    let row = catalog.member_by_id(id).unwrap().unwrap();
    assert_eq!(row.state, State::Failed);
    assert_eq!(row.error.as_deref(), Some("unsupported: compressed member"));
    assert!(row.layout_json.is_none());
    assert!(matches!(
        catalog.mark_ready(id, &layout("ep.mkv", 3), 11),
        Err(CatalogError::InvalidTransition { .. })
    ));
    assert!(matches!(
        catalog.mark_failed(id, "twice"),
        Err(CatalogError::InvalidTransition { .. })
    ));
}

#[test]
fn a_failed_row_needs_a_reason() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(&NewMember::new("/tv/ep.mkv", b"nzb".to_vec(), 0, 3, 10))
        .unwrap();
    assert!(matches!(
        catalog.mark_failed(id, "  "),
        Err(CatalogError::InvalidPath(_))
    ));
    assert_eq!(
        catalog.member_by_id(id).unwrap().unwrap().state,
        State::Pending
    );
}

#[test]
fn mtime_is_stored_and_survives_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("catalog.sqlite");
    let mtime = 1_650_000_123;
    {
        let catalog = Catalog::open(&db).unwrap();
        common::insert_ready(&catalog, "/tv/ep.mkv", 99, mtime);
    }
    let catalog = Catalog::open(&db).unwrap();
    let stat = catalog.stat("/tv/ep.mkv").unwrap().unwrap();
    assert_eq!(stat.mtime, mtime);
    assert_eq!(stat.size, 99);
    let row = catalog.member("/tv/ep.mkv").unwrap().unwrap();
    assert_eq!(row.mtime, mtime);
}

#[test]
fn migrations_are_recorded_and_rerun_as_a_noop() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("catalog.sqlite");
    {
        let catalog = Catalog::open(&db).unwrap();
        assert_eq!(catalog.schema_version().unwrap(), SCHEMA_VERSION);
    }
    let catalog = Catalog::open(&db).unwrap();
    assert_eq!(catalog.schema_version().unwrap(), SCHEMA_VERSION);
}

#[test]
fn a_layout_with_too_few_members_is_refused() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(&NewMember::new("/tv/ep.mkv", b"nzb".to_vec(), 1, 1, 1))
        .unwrap();
    let one = Layout {
        version: nzbvfs_engine::LAYOUT_VERSION,
        container: Container::Plain,
        members: vec![MemberLayout {
            name: "ep.mkv".into(),
            size: 1,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: 1,
            }],
        }],
        volumes: vec![VolumeLayout {
            name: "ep.mkv".into(),
            length: 1,
            segments: vec![nzbvfs_engine::SegmentRef {
                message_id: "<a@b>".into(),
                number: 1,
                encoded_bytes: 1,
            }],
        }],
    };
    assert!(matches!(
        catalog.mark_ready(id, &one, 2),
        Err(CatalogError::Corrupt(_))
    ));
    assert_eq!(
        catalog.member_by_id(id).unwrap().unwrap().state,
        State::Pending
    );
}
