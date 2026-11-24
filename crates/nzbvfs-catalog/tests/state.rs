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
                iv: None,
            }],
        }],
        parity: None,
        crypt: None,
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

fn release_layout(sizes: &[u64]) -> Layout {
    Layout {
        version: nzbvfs_engine::LAYOUT_VERSION,
        container: Container::Plain,
        members: sizes
            .iter()
            .enumerate()
            .map(|(index, size)| MemberLayout {
                name: format!("member{index}.mkv"),
                size: *size,
                chunks: vec![Chunk {
                    volume: index,
                    data_start: 0,
                    len: *size,
                    iv: None,
                }],
            })
            .collect(),
        volumes: sizes
            .iter()
            .enumerate()
            .map(|(index, size)| VolumeLayout {
                name: format!("member{index}.mkv"),
                length: *size,
                segments: vec![nzbvfs_engine::SegmentRef {
                    message_id: format!("<member{index}@nzbvfs.invalid>"),
                    number: 1,
                    encoded_bytes: (*size).max(1),
                }],
            })
            .collect(),
        parity: None,
        crypt: None,
    }
}

#[test]
fn publish_release_moves_every_member_at_once() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(
            &NewMember::new("/tv/rel/.nzo-1", b"nzb".to_vec(), 0, 0, 100)
                .with_sab_nzo_id("1".to_string())
                .with_category("tv".to_string()),
        )
        .unwrap();
    let layout = release_layout(&[10, 20, 30]);
    let paths = vec![
        "/tv/rel/member0.mkv".to_string(),
        "/tv/rel/member1.mkv".to_string(),
        "/tv/rel/member2.mkv".to_string(),
    ];

    catalog
        .publish_release(
            id,
            nzbvfs_catalog::ReleaseOrigin {
                nzo_id: "1",
                nzb_blob: b"nzb",
                category: "tv",
                release_name: "rel",
                storage_dir: "",
            },
            &paths,
            &layout,
            200,
        )
        .unwrap();

    let rows = catalog.members_for_nzo("1").unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row.state == State::Ready));
    assert!(rows.iter().all(|row| row.mtime == 200));
    let mut sizes: Vec<u64> = rows.iter().map(|row| row.size).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, vec![10, 20, 30]);
    assert!(catalog.member("/tv/rel/.nzo-1").unwrap().is_none());
}

#[test]
fn a_failed_publish_rolls_the_whole_release_back() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(
            &NewMember::new("/tv/rel/.nzo-1", b"nzb".to_vec(), 0, 0, 100)
                .with_sab_nzo_id("1".to_string())
                .with_category("tv".to_string()),
        )
        .unwrap();
    // Two paths, one layout member: the second insert cannot resolve a size,
    // so the transaction must roll back the rename and the first ready row.
    let layout = release_layout(&[10]);
    let paths = vec![
        "/tv/rel/member0.mkv".to_string(),
        "/tv/rel/member1.mkv".to_string(),
    ];

    let error = catalog
        .publish_release(
            id,
            nzbvfs_catalog::ReleaseOrigin {
                nzo_id: "1",
                nzb_blob: b"nzb",
                category: "tv",
                release_name: "rel",
                storage_dir: "",
            },
            &paths,
            &layout,
            200,
        )
        .unwrap_err();
    assert!(matches!(error, CatalogError::Corrupt(_)), "{error:?}");

    let row = catalog.member_by_id(id).unwrap().unwrap();
    assert_eq!(row.state, State::Pending);
    assert_eq!(row.path, "/tv/rel/.nzo-1");
    assert!(row.layout_json.is_none());
    assert_eq!(catalog.members_for_nzo("1").unwrap().len(), 1);
    assert!(catalog.member("/tv/rel/member0.mkv").unwrap().is_none());
}

/// WI-4486: a season pack keeps its files under `Season 1/`, so the directory a
/// member sits in is not the release. The stored release name is.
#[test]
fn season_pack_members_keep_the_release_name() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = catalog
        .insert(
            &NewMember::new("/tv/Show.S01.Pack/.nzo-7", b"nzb".to_vec(), 0, 0, 100)
                .with_sab_nzo_id("7".to_string())
                .with_category("tv".to_string())
                .with_release_name("Show.S01.Pack"),
        )
        .unwrap();
    let layout = release_layout(&[10, 20]);
    let paths = vec![
        "/tv/Show.S01.Pack/Season 1/ep1.mkv".to_string(),
        "/tv/Show.S01.Pack/Season 1/ep2.mkv".to_string(),
    ];
    catalog
        .publish_release(
            id,
            nzbvfs_catalog::ReleaseOrigin {
                nzo_id: "7",
                nzb_blob: b"nzb",
                category: "tv",
                release_name: "Show.S01.Pack",
                storage_dir: "",
            },
            &paths,
            &layout,
            200,
        )
        .unwrap();

    for path in &paths {
        let member = catalog.member(path).unwrap().unwrap();
        assert_eq!(member.release_name.as_deref(), Some("Show.S01.Pack"));
        assert_eq!(member.release(), "Show.S01.Pack", "{path}");
    }
}

#[test]
fn settings_round_trip_and_reset() {
    let catalog = Catalog::open_in_memory().unwrap();
    assert!(catalog.settings_all().unwrap().is_empty());
    catalog.setting_set("a", "1").unwrap();
    catalog.setting_set("a", "2").unwrap();
    catalog.setting_set("b", "x").unwrap();
    assert_eq!(
        catalog.settings_all().unwrap(),
        vec![("a".into(), "2".into()), ("b".into(), "x".into())]
    );
    catalog.setting_delete("a").unwrap();
    assert_eq!(
        catalog.settings_all().unwrap(),
        vec![("b".into(), "x".into())]
    );
}
